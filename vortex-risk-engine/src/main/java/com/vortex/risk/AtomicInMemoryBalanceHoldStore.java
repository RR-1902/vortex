package com.vortex.risk;

import java.util.concurrent.ConcurrentHashMap;

/**
 * Thread-safe, exact semantic mirror of the Redis Lua scripts ({@code reserve_balance.lua},
 * {@code release_balance.lua}, {@code apply_trade.lua}, {@code credit_once.lua}).
 * One lock serialises every operation, so concurrent order bursts cannot double-spend.
 */
public final class AtomicInMemoryBalanceHoldStore implements BalanceHoldStore {
    private record AccountAsset(long accountId, String asset) {
    }

    /** {@code amount} shrinks as trades spend the hold; {@code original} is what was first reserved. */
    private record HoldRecord(AccountAsset key, long amount, long original) {
    }

    /** What an order id was first used for, and whether funds were reserved or refused. */
    private record Seen(AccountAsset key, long amount, boolean reserved) {
    }

    private final Object lock = new Object();
    private final ConcurrentHashMap<AccountAsset, Balance> balances = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Long, HoldRecord> holds = new ConcurrentHashMap<>();
    /** Highest trade id applied per symbol id: the mirror of the Redis {@code risk:last-trade} hash. */
    private final ConcurrentHashMap<Integer, Long> lastTradeBySymbol = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Integer, String> lastTradeFingerprint = new ConcurrentHashMap<>();
    private final java.util.Set<String> creditedEvents = ConcurrentHashMap.newKeySet();
    /**
     * Mirror of the Redis {@code ordseen:<orderId>} tombstones. Never pruned, so it grows by one entry per order
     * id for the life of the process: acceptable for the single-node demo store, not for a long-running service
     * (the Redis store expires them).
     */
    private final ConcurrentHashMap<Long, Seen> seenOrders = new ConcurrentHashMap<>();

    /** Mirror of the scripts' limit check: would {@code amount} take available + locked above the limit? */
    private boolean exceedsLimit(final long accountId, final String asset, final long amount) {
        final Balance cur = balances.getOrDefault(new AccountAsset(accountId, asset), new Balance(0L, 0L));
        return java.math.BigInteger.valueOf(cur.available()).add(java.math.BigInteger.valueOf(cur.locked()))
                .add(java.math.BigInteger.valueOf(amount))
                .compareTo(java.math.BigInteger.valueOf(com.vortex.contracts.AmountLimits.MAX_ACCOUNT_BALANCE)) > 0;
    }

    /** Caller holds {@link #lock}. */
    private void credit(final long accountId, final String asset, final long amount) {
        final AccountAsset key = new AccountAsset(accountId, asset);
        final Balance cur = balances.getOrDefault(key, new Balance(0L, 0L));
        balances.put(key, new Balance(Math.addExact(cur.available(), amount), cur.locked()));
    }

    @Override
    public boolean creditAvailableOnce(final String eventId, final long accountId, final String asset,
                                       final long amount) {
        if (amount <= 0L) {
            throw new IllegalArgumentException("credit amount must be positive: " + amount);
        }
        synchronized (lock) {
            if (creditedEvents.contains(eventId)) {
                return false;
            }
            if (exceedsLimit(accountId, asset, amount)) {
                throw new BalanceLimitExceededException("crediting " + amount + " " + asset + " to account "
                        + accountId + " (event " + eventId + ") would take its balance above "
                        + com.vortex.contracts.AmountLimits.MAX_ACCOUNT_BALANCE + ". Nothing was credited.");
            }
            creditedEvents.add(eventId);
            credit(accountId, asset, amount);
            return true;
        }
    }

    @Override
    public Balance getBalance(final long accountId, final String asset) {
        synchronized (lock) {
            return balances.getOrDefault(new AccountAsset(accountId, asset), new Balance(0L, 0L));
        }
    }

    @Override
    public ReserveResult reserve(final long orderId, final long accountId, final String asset, final long amount) {
        if (amount <= 0L) {
            return new ReserveResult(ReserveStatus.INVALID_AMOUNT, 0L, 0L);
        }
        synchronized (lock) {
            final AccountAsset key = new AccountAsset(accountId, asset);
            final Balance cur = balances.getOrDefault(key, new Balance(0L, 0L));
            final HoldRecord hold = holds.get(orderId);
            if (hold != null) {
                final boolean same = hold.key().equals(key) && hold.original() == amount;
                return new ReserveResult(same ? ReserveStatus.DUPLICATE_IDEMPOTENT : ReserveStatus.ORDER_ID_CONFLICT,
                        cur.available(), cur.locked());
            }
            final Seen seen = seenOrders.get(orderId);
            if (seen != null) {
                final ReserveStatus status;
                if (!seen.key().equals(key) || seen.amount() != amount) {
                    status = ReserveStatus.ORDER_ID_CONFLICT;
                } else {
                    status = seen.reserved() ? ReserveStatus.ALREADY_PROCESSED : ReserveStatus.INSUFFICIENT_FUNDS;
                }
                return new ReserveResult(status, cur.available(), cur.locked());
            }
            if (cur.available() < amount) {
                seenOrders.put(orderId, new Seen(key, amount, false));
                return new ReserveResult(ReserveStatus.INSUFFICIENT_FUNDS, cur.available(), cur.locked());
            }
            final Balance updated = new Balance(cur.available() - amount, Math.addExact(cur.locked(), amount));
            balances.put(key, updated);
            holds.put(orderId, new HoldRecord(key, amount, amount));
            seenOrders.put(orderId, new Seen(key, amount, true));
            return new ReserveResult(ReserveStatus.RESERVED, updated.available(), updated.locked());
        }
    }

    /**
     * A trade spent part of the order's hold: the funds leave the account, so {@code locked} drops and
     * {@code available} does not change. Takes at most what the hold has. Caller holds {@link #lock}.
     */
    /** Mirror of apply_trade.lua's check: the hold's account has at least what the hold will spend locked. */
    private boolean covered(final long orderId, final long amount) {
        final HoldRecord hold = holds.get(orderId);
        if (hold == null) {
            return true;
        }
        return balances.getOrDefault(hold.key(), new Balance(0L, 0L)).locked() >= Math.min(amount, hold.amount());
    }

    private void spend(final long orderId, final long amount) {
        final HoldRecord hold = holds.get(orderId);
        if (hold == null) {
            return;
        }
        final long toSpend = Math.min(amount, hold.amount());
        final Balance cur = balances.getOrDefault(hold.key(), new Balance(0L, 0L));
        if (cur.locked() < toSpend) {
            throw new IllegalStateException("Locked balance invariant violated for " + hold.key());
        }
        balances.put(hold.key(), new Balance(cur.available(), cur.locked() - toSpend));
        final long rem = hold.amount() - toSpend;
        if (rem == 0L) {
            holds.remove(orderId);
        } else {
            holds.put(orderId, new HoldRecord(hold.key(), rem, hold.original()));
        }
    }

    @Override
    public TradeResult applyTrade(final int symbolId, final long tradeId, final long buyOrderId, final long sellOrderId,
                              final long buyerAccountId, final long sellerAccountId, final String quoteAsset,
                              final String baseAsset, final long notional, final long qty) {
        if (tradeId <= 0L || notional <= 0L || qty <= 0L) {
            throw new IllegalArgumentException("trade id, notional and quantity must be positive");
        }
        synchronized (lock) {
            final Long last = lastTradeBySymbol.get(symbolId);
            final long mark = last == null ? 0L : last;
            final String fingerprint = BalanceHoldStore.tradeFingerprint(tradeId, buyOrderId, sellOrderId,
                    buyerAccountId, sellerAccountId, notional, qty);
            if (last != null && tradeId <= last) {
                final String seen = lastTradeFingerprint.get(symbolId);
                if (tradeId == last && seen != null && !seen.equals(fingerprint)) {
                    return new TradeResult(TradeStatus.MISMATCH, mark);
                }
                return new TradeResult(TradeStatus.ALREADY_APPLIED, mark);
            }
            if (last != null && tradeId != last + 1L) {
                return new TradeResult(TradeStatus.GAP, mark);
            }
            if (exceedsLimit(sellerAccountId, quoteAsset, notional) || exceedsLimit(buyerAccountId, baseAsset, qty)) {
                return new TradeResult(TradeStatus.BALANCE_LIMIT_EXCEEDED, mark);
            }
            if (!covered(buyOrderId, notional) || !covered(sellOrderId, qty)) {
                return new TradeResult(TradeStatus.INCONSISTENT, mark);
            }
            credit(sellerAccountId, quoteAsset, notional);
            credit(buyerAccountId, baseAsset, qty);
            spend(buyOrderId, notional);
            spend(sellOrderId, qty);
            lastTradeBySymbol.put(symbolId, tradeId);
            lastTradeFingerprint.put(symbolId, fingerprint);
            return new TradeResult(TradeStatus.APPLIED, tradeId);
        }
    }

    @Override
    public ReleaseResult release(final long orderId, final long amount) {
        if (amount < 0L) {
            return new ReleaseResult(false, 0L, 0L, 0L);
        }
        synchronized (lock) {
            final HoldRecord hold = holds.get(orderId);
            if (hold == null) {
                return new ReleaseResult(false, 0L, 0L, 0L);
            }
            final long toRelease = amount == 0L ? hold.amount() : Math.min(amount, hold.amount());
            final Balance cur = balances.getOrDefault(hold.key(), new Balance(0L, 0L));
            if (cur.locked() < toRelease) {
                throw new RiskStoreInconsistentException("RISK STORE INCONSISTENT: the hold of order " + orderId
                        + " holds " + hold.amount() + " but " + hold.key() + " has only " + cur.locked()
                        + " locked. Nothing was released.");
            }
            final Balance updated = new Balance(Math.addExact(cur.available(), toRelease), cur.locked() - toRelease);
            balances.put(hold.key(), updated);
            final long rem = hold.amount() - toRelease;
            if (rem == 0L) {
                holds.remove(orderId);
            } else {
                holds.put(orderId, new HoldRecord(hold.key(), rem, hold.original()));
            }
            return new ReleaseResult(true, toRelease, updated.available(), updated.locked());
        }
    }
}
