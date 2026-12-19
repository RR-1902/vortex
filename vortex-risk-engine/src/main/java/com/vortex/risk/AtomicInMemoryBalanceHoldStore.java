package com.vortex.risk;

import java.util.concurrent.ConcurrentHashMap;

/**
 * Thread-safe, exact semantic mirror of {@code reserve_balance.lua} and {@code release_balance.lua}.
 * Synchronizes per-account operations atomically so concurrent order bursts cannot double-spend.
 */
public final class AtomicInMemoryBalanceHoldStore implements BalanceHoldStore {
    private record AccountAsset(long accountId, String asset) {
    }

    private record HoldRecord(AccountAsset key, long amount) {
    }

    private final Object lock = new Object();
    private final ConcurrentHashMap<AccountAsset, Balance> balances = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Long, HoldRecord> holds = new ConcurrentHashMap<>();
    private final java.util.Set<String> appliedTrades = ConcurrentHashMap.newKeySet();

    @Override
    public void creditAvailable(final long accountId, final String asset, final long amount) {
        if (amount <= 0L) {
            throw new IllegalArgumentException("credit amount must be positive: " + amount);
        }
        synchronized (lock) {
            final AccountAsset key = new AccountAsset(accountId, asset);
            final Balance cur = balances.getOrDefault(key, new Balance(0L, 0L));
            balances.put(key, new Balance(Math.addExact(cur.available(), amount), cur.locked()));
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
            if (holds.containsKey(orderId)) {
                return new ReserveResult(ReserveStatus.DUPLICATE_IDEMPOTENT, cur.available(), cur.locked());
            }
            if (cur.available() < amount) {
                return new ReserveResult(ReserveStatus.INSUFFICIENT_FUNDS, cur.available(), cur.locked());
            }
            final Balance updated = new Balance(cur.available() - amount, Math.addExact(cur.locked(), amount));
            balances.put(key, updated);
            holds.put(orderId, new HoldRecord(key, amount));
            return new ReserveResult(ReserveStatus.RESERVED, updated.available(), updated.locked());
        }
    }

    @Override
    public ConsumeResult consume(final long orderId, final long amount) {
        if (amount <= 0L) {
            return new ConsumeResult(false, 0L, 0L, 0L);
        }
        synchronized (lock) {
            final HoldRecord hold = holds.get(orderId);
            if (hold == null) {
                return new ConsumeResult(false, 0L, 0L, 0L);
            }
            final long toConsume = Math.min(amount, hold.amount());
            final Balance cur = balances.getOrDefault(hold.key(), new Balance(0L, 0L));
            if (cur.locked() < toConsume) {
                throw new IllegalStateException("Locked balance invariant violated for " + hold.key());
            }
            final Balance updated = new Balance(cur.available(), cur.locked() - toConsume);
            balances.put(hold.key(), updated);
            final long rem = hold.amount() - toConsume;
            if (rem == 0L) {
                holds.remove(orderId);
            } else {
                holds.put(orderId, new HoldRecord(hold.key(), rem));
            }
            return new ConsumeResult(true, toConsume, updated.available(), updated.locked());
        }
    }

    @Override
    public boolean applyTrade(final String eventId, final long buyOrderId, final long sellOrderId,
                              final long buyerAccountId, final long sellerAccountId, final String quoteAsset,
                              final String baseAsset, final long notional, final long qty) {
        synchronized (lock) {
            if (!appliedTrades.add(eventId)) {
                return false;
            }
            consume(buyOrderId, notional);
            consume(sellOrderId, qty);
            creditAvailable(sellerAccountId, quoteAsset, notional);
            creditAvailable(buyerAccountId, baseAsset, qty);
            return true;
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
                throw new IllegalStateException("Locked balance invariant violated for " + hold.key());
            }
            final Balance updated = new Balance(Math.addExact(cur.available(), toRelease), cur.locked() - toRelease);
            balances.put(hold.key(), updated);
            final long rem = hold.amount() - toRelease;
            if (rem == 0L) {
                holds.remove(orderId);
            } else {
                holds.put(orderId, new HoldRecord(hold.key(), rem));
            }
            return new ReleaseResult(true, toRelease, updated.available(), updated.locked());
        }
    }
}
