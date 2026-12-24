package com.vortex.settlement;

import com.vortex.contracts.SymbolConfig;
import com.vortex.contracts.TradeExecutedMessage;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Transactional double-entry settlement ledger mirroring {@code schema.sql}.
 *
 * <p>Guarantees inside a single atomic commit boundary:
 * <ul>
 *   <li>Idempotent event consumption via {@code processedEvents} (duplicate Kafka deliveries are no-ops).</li>
 *   <li>Double-entry accounting: every trade creates balanced quote &amp; base legs summing to {@code 0}.</li>
 *   <li>Strict non-negative {@code available} and {@code locked} balance constraints.</li>
 * </ul>
 * There is no outbox: the risk store follows the same Kafka event stream the ledger does (docs/adr/0014).
 */
public final class DoubleEntryLedgerService {
    public enum Bucket {
        AVAILABLE,
        LOCKED
    }

    public record AccountKey(long accountId, String asset) {
    }

    public record AccountBalance(long available, long locked, long version) {
        public long total() {
            return Math.addExact(available, locked);
        }
    }

    public record LedgerEntry(
            long entryId,
            Long tradeId,
            long accountId,
            String asset,
            Bucket bucket,
            long delta,
            String reason,
            Instant createdAt
    ) {
    }

    public enum SettlementResult {
        SETTLED,
        DUPLICATE_IGNORED
    }

    public static final class InsufficientFundsException extends RuntimeException {
        public InsufficientFundsException(final String message) {
            super(message);
        }
    }

    private final Object txLock = new Object();
    private final Map<String, SymbolConfig> symbolsById = new HashMap<>();
    private final Map<AccountKey, AccountBalance> accounts = new HashMap<>();
    private final List<LedgerEntry> ledgerEntries = new ArrayList<>();
    private final Set<String> processedEvents = new HashSet<>();
    private final Set<Long> settledTradeIds = new HashSet<>();
    /** What each applied event was, so a redelivery can be compared with it (ADR 0018, third review H1, M1). */
    private final Map<String, String> appliedContent = new HashMap<>();
    private final AtomicLong entrySeq = new AtomicLong(1);

    public DoubleEntryLedgerService(final List<SymbolConfig> symbolConfigs) {
        Objects.requireNonNull(symbolConfigs, "symbolConfigs must not be null");
        for (final SymbolConfig cfg : symbolConfigs) {
            symbolsById.put(String.valueOf(cfg.symbolId()), cfg);
        }
    }

    public void deposit(final String eventId, final long accountId, final String asset, final long amount) {
        if (amount <= 0L) {
            throw new IllegalArgumentException("Deposit amount must be positive: " + amount);
        }
        // The same namespace as the PostgreSQL ledger: a deposit id can never be an engine event id.
        final String key0 = "deposit:" + eventId;
        final String content = accountId + "|" + asset + "|" + amount;
        synchronized (txLock) {
            if (!processedEvents.add(key0)) {
                requireSame(key0, content);
                return;
            }
            appliedContent.put(key0, content);
            final AccountKey key = new AccountKey(accountId, asset);
            final AccountBalance cur = accounts.getOrDefault(key, new AccountBalance(0L, 0L, 0L));
            if (java.math.BigInteger.valueOf(cur.available()).add(java.math.BigInteger.valueOf(cur.locked()))
                    .add(java.math.BigInteger.valueOf(amount))
                    .compareTo(java.math.BigInteger.valueOf(com.vortex.contracts.AmountLimits.MAX_ACCOUNT_BALANCE)) > 0) {
                processedEvents.remove(key0); // refused, not applied: the event stays deliverable
                appliedContent.remove(key0);
                throw new AccountLimitExceededException("deposit " + eventId + " of " + amount + " " + asset
                        + " to account " + accountId + " would exceed the account limit "
                        + com.vortex.contracts.AmountLimits.MAX_ACCOUNT_BALANCE + ". Nothing was written.");
            }
            accounts.put(key, new AccountBalance(Math.addExact(cur.available(), amount), cur.locked(), cur.version() + 1L));
            ledgerEntries.add(new LedgerEntry(entrySeq.getAndIncrement(), null, accountId, asset,
                    Bucket.AVAILABLE, amount, "DEPOSIT", Instant.now()));
        }
    }

    public void lockFunds(final String eventId, final long accountId, final String asset, final long amount) {
        if (amount <= 0L) {
            throw new IllegalArgumentException("Lock amount must be positive: " + amount);
        }
        final String content = accountId + "|" + asset + "|" + amount;
        synchronized (txLock) {
            if (!processedEvents.add(eventId)) {
                requireSame(eventId, content);
                return;
            }
            appliedContent.put(eventId, content);
            final AccountKey key = new AccountKey(accountId, asset);
            final AccountBalance cur = accounts.getOrDefault(key, new AccountBalance(0L, 0L, 0L));
            if (cur.available() < amount) {
                processedEvents.remove(eventId);
                throw new InsufficientFundsException("Insufficient available balance for lock: " + key);
            }
            accounts.put(key, new AccountBalance(cur.available() - amount,
                    Math.addExact(cur.locked(), amount), cur.version() + 1L));
            ledgerEntries.add(new LedgerEntry(entrySeq.getAndIncrement(), null, accountId, asset,
                    Bucket.AVAILABLE, -amount, "ORDER_HOLD", Instant.now()));
            ledgerEntries.add(new LedgerEntry(entrySeq.getAndIncrement(), null, accountId, asset,
                    Bucket.LOCKED, amount, "ORDER_HOLD", Instant.now()));
        }
    }

    /**
     * Returns the unspent part of an order's hold (cancel, reject, IOC remainder, price improvement)
     * from {@code locked} back to {@code available}. Idempotent per {@code eventId}.
     */
    public void releaseFunds(final String eventId, final long accountId, final String asset, final long amount) {
        if (amount <= 0L) {
            throw new IllegalArgumentException("Release amount must be positive: " + amount);
        }
        synchronized (txLock) {
            if (!processedEvents.add(eventId)) {
                return;
            }
            final AccountKey key = new AccountKey(accountId, asset);
            final AccountBalance cur = accounts.getOrDefault(key, new AccountBalance(0L, 0L, 0L));
            if (cur.locked() < amount) {
                processedEvents.remove(eventId);
                throw new InsufficientFundsException("Insufficient locked balance for release: " + key);
            }
            accounts.put(key, new AccountBalance(Math.addExact(cur.available(), amount),
                    cur.locked() - amount, cur.version() + 1L));
            ledgerEntries.add(new LedgerEntry(entrySeq.getAndIncrement(), null, accountId, asset,
                    Bucket.LOCKED, -amount, "ORDER_RELEASE", Instant.now()));
            ledgerEntries.add(new LedgerEntry(entrySeq.getAndIncrement(), null, accountId, asset,
                    Bucket.AVAILABLE, amount, "ORDER_RELEASE", Instant.now()));
        }
    }

    public SettlementResult settleTrade(final TradeExecutedMessage trade) {
        final SymbolConfig sym = symbolsById.get(String.valueOf(trade.symbolId()));
        if (sym == null) {
            throw new IllegalArgumentException("Unknown symbolId: " + trade.symbolId());
        }
        final long notional = Math.multiplyExact(trade.price(), trade.quantity());
        final long qty = trade.quantity();

        synchronized (txLock) {
            final String content = trade.tradeId() + "|" + trade.symbolId() + "|" + trade.buyOrderId() + "|"
                    + trade.sellOrderId() + "|" + trade.buyerAccountId() + "|" + trade.sellerAccountId() + "|"
                    + trade.price() + "|" + trade.quantity();
            if (processedEvents.contains(trade.eventId())) {
                requireSame(trade.eventId(), content);
                return SettlementResult.DUPLICATE_IGNORED;
            }
            if (settledTradeIds.contains(trade.tradeId())) {
                throw new LedgerEventMismatchException("trade id " + trade.tradeId() + " was settled before under "
                        + "another event id; " + trade.eventId() + " is refused");
            }

            final AccountKey buyerQuoteKey = new AccountKey(trade.buyerAccountId(), sym.quoteAsset());
            final AccountKey sellerQuoteKey = new AccountKey(trade.sellerAccountId(), sym.quoteAsset());
            final AccountKey sellerBaseKey = new AccountKey(trade.sellerAccountId(), sym.baseAsset());
            final AccountKey buyerBaseKey = new AccountKey(trade.buyerAccountId(), sym.baseAsset());

            final AccountBalance buyerQuote = getOrZero(buyerQuoteKey);
            final AccountBalance sellerBase = getOrZero(sellerBaseKey);

            // Validate before mutating so rollback is atomic.
            if (buyerQuote.locked() < notional) {
                throw new InsufficientFundsException("Buyer locked quote insufficient for trade " + trade.tradeId());
            }
            if (sellerBase.locked() < qty) {
                throw new InsufficientFundsException("Seller locked base insufficient for trade " + trade.tradeId());
            }

            // Apply quote asset transfer (buyer locked -> seller available)
            accounts.put(buyerQuoteKey, new AccountBalance(
                    buyerQuote.available(), buyerQuote.locked() - notional, buyerQuote.version() + 1L));
            final AccountBalance sellerQuote = getOrZero(sellerQuoteKey);
            accounts.put(sellerQuoteKey, new AccountBalance(
                    Math.addExact(sellerQuote.available(), notional), sellerQuote.locked(), sellerQuote.version() + 1L));

            // Apply base asset transfer (seller locked -> buyer available)
            accounts.put(sellerBaseKey, new AccountBalance(
                    sellerBase.available(), sellerBase.locked() - qty, sellerBase.version() + 1L));
            final AccountBalance buyerBase = getOrZero(buyerBaseKey);
            accounts.put(buyerBaseKey, new AccountBalance(
                    Math.addExact(buyerBase.available(), qty), buyerBase.locked(), buyerBase.version() + 1L));

            // Immutable balanced double-entry rows (sum per asset per trade == 0)
            final Instant now = Instant.now();
            ledgerEntries.add(new LedgerEntry(entrySeq.getAndIncrement(), trade.tradeId(),
                    trade.buyerAccountId(), sym.quoteAsset(), Bucket.LOCKED, -notional, "TRADE_SETTLE", now));
            ledgerEntries.add(new LedgerEntry(entrySeq.getAndIncrement(), trade.tradeId(),
                    trade.sellerAccountId(), sym.quoteAsset(), Bucket.AVAILABLE, notional, "TRADE_SETTLE", now));
            ledgerEntries.add(new LedgerEntry(entrySeq.getAndIncrement(), trade.tradeId(),
                    trade.sellerAccountId(), sym.baseAsset(), Bucket.LOCKED, -qty, "TRADE_SETTLE", now));
            ledgerEntries.add(new LedgerEntry(entrySeq.getAndIncrement(), trade.tradeId(),
                    trade.buyerAccountId(), sym.baseAsset(), Bucket.AVAILABLE, qty, "TRADE_SETTLE", now));

            processedEvents.add(trade.eventId());
            appliedContent.put(trade.eventId(), content);
            settledTradeIds.add(trade.tradeId());
            return SettlementResult.SETTLED;
        }
    }

    public AccountBalance getBalance(final long accountId, final String asset) {
        synchronized (txLock) {
            return getOrZero(new AccountKey(accountId, asset));
        }
    }

    public Map<AccountKey, AccountBalance> snapshotAccounts() {
        synchronized (txLock) {
            return Collections.unmodifiableMap(new HashMap<>(accounts));
        }
    }

    public List<LedgerEntry> snapshotLedgerEntries() {
        synchronized (txLock) {
            return List.copyOf(ledgerEntries);
        }
    }

    public int processedEventCount() {
        synchronized (txLock) {
            return processedEvents.size();
        }
    }

    /**
     * Test hook for proving {@link ReconciliationWorker} catches synthetic corruption.
     */
    void corruptBalanceForTest(final long accountId, final String asset, final long newAvailable) {
        synchronized (txLock) {
            final AccountKey key = new AccountKey(accountId, asset);
            final AccountBalance cur = getOrZero(key);
            accounts.put(key, new AccountBalance(newAvailable, cur.locked(), cur.version() + 1L));
        }
    }

    /** A redelivered event must be the event that was applied; anything else stops (see the PostgreSQL ledger). */
    private void requireSame(final String eventId, final String content) {
        final String applied = appliedContent.get(eventId);
        if (applied != null && !applied.equals(content)) {
            throw new LedgerEventMismatchException("event " + eventId + " was applied before as [" + applied
                    + "] and is now delivered as [" + content + "]. Nothing was written.");
        }
    }

    private AccountBalance getOrZero(final AccountKey key) {
        return accounts.getOrDefault(key, new AccountBalance(0L, 0L, 0L));
    }
}
