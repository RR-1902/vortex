package com.vortex.settlement;

import com.vortex.contracts.SymbolConfig;
import com.vortex.contracts.TradeExecutedMessage;
import com.vortex.settlement.DoubleEntryLedgerService.InsufficientFundsException;
import com.vortex.settlement.DoubleEntryLedgerService.SettlementResult;

import javax.sql.DataSource;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Production PostgreSQL 18.7 JDBC settlement repository: ACID transactions against {@code schema.sql}
 * using pessimistic row locking (see docs/adr/0009-live-infra-verification.md).
 *
 * <p>Isolation is READ COMMITTED + {@code SELECT ... FOR UPDATE} on exactly the rows being changed.
 * SERIALIZABLE (SSI) was run live and rejected: under 16 threads on 20 hot accounts, settlements kept
 * failing with 40001 even after 20 retries (false-positive conflicts from page-level read tracking). Row locks already rule out lost updates, and the
 * {@code processed_events} primary key rules out double-applying an event.
 *
 * <p>Guarantees inside one database transaction:
 * <ul>
 *   <li>Idempotency via {@code INSERT INTO processed_events ... ON CONFLICT DO NOTHING}.</li>
 *   <li>Deterministic row-lock ordering (ascending {@code account_id, asset}) to prevent deadlocks.</li>
 *   <li>4 balanced {@code ledger_entries} rows per trade ({@code SUM(delta) == 0} per asset).</li>
 *   <li>Atomic {@code outbox_events} insert for post-commit Redis balance sync.</li>
 * </ul>
 */
public final class PostgresSettlementRepository {
    private static final String INSERT_PROCESSED_SQL =
            "INSERT INTO processed_events (event_id, event_type) VALUES (?, 'TRADE_EXECUTED') ON CONFLICT DO NOTHING";
    private static final String INSERT_PROCESSED_TYPED_SQL =
            "INSERT INTO processed_events (event_id, event_type) VALUES (?, ?) ON CONFLICT DO NOTHING";
    private static final String INSERT_BALANCE_LEDGER_SQL =
            "INSERT INTO ledger_entries (trade_id, account_id, asset, bucket, delta, reason) "
                    + "VALUES (NULL, ?, ?, ?, ?, ?)";
    private static final String INSERT_ORDER_HOLD_SQL =
            "INSERT INTO order_holds (order_id, account_id, asset, remaining) VALUES (?, ?, ?, ?) "
                    + "ON CONFLICT (order_id) DO NOTHING";
    private static final String SPEND_ORDER_HOLD_SQL =
            "UPDATE order_holds SET remaining = GREATEST(remaining - ?, 0) WHERE order_id = ?";
    private static final String LOCK_ORDER_HOLD_SQL =
            "SELECT account_id, asset, remaining FROM order_holds WHERE order_id = ? FOR UPDATE";
    private static final String CLEAR_ORDER_HOLD_SQL =
            "UPDATE order_holds SET remaining = 0 WHERE order_id = ?";
    private static final String INSERT_TRADE_SQL =
            "INSERT INTO trades (trade_id, event_id, symbol_id, buy_order_id, sell_order_id, "
                    + "buyer_account_id, seller_account_id, price, quantity, base_asset, quote_asset) "
                    + "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";
    private static final String LOCK_ACCOUNT_SQL =
            "SELECT available, locked FROM accounts WHERE account_id = ? AND asset = ? FOR UPDATE";
    private static final String ENSURE_ACCOUNT_SQL =
            "INSERT INTO accounts (account_id, asset, available, locked) VALUES (?, ?, 0, 0) ON CONFLICT DO NOTHING";
    private static final String UPDATE_ACCOUNT_SQL =
            "UPDATE accounts SET available = ?, locked = ?, version = version + 1, updated_at = NOW() "
                    + "WHERE account_id = ? AND asset = ?";
    private static final String INSERT_LEDGER_SQL =
            "INSERT INTO ledger_entries (trade_id, account_id, asset, bucket, delta, reason) "
                    + "VALUES (?, ?, ?, ?, ?, 'TRADE_SETTLE')";
    private static final String INSERT_OUTBOX_SQL =
            "INSERT INTO outbox_events (aggregate_type, aggregate_id, event_type, payload) "
                    + "VALUES ('TRADE', ?, 'TRADE_SETTLED', ?::jsonb)";
    private static final String RECONCILE_DRIFT_SQL =
            "SELECT a.account_id, a.asset, (a.available + a.locked) AS actual_total, "
                    + "COALESCE(SUM(l.delta), 0) AS ledger_total "
                    + "FROM accounts a LEFT JOIN ledger_entries l "
                    + "ON a.account_id = l.account_id AND a.asset = l.asset "
                    + "GROUP BY a.account_id, a.asset, a.available, a.locked "
                    + "HAVING (a.available + a.locked) <> COALESCE(SUM(l.delta), 0)";

    private static final int ISOLATION = Connection.TRANSACTION_READ_COMMITTED;
    private static final int MAX_ATTEMPTS = 20;
    private static final long BASE_BACKOFF_MILLIS = 1L;

    /** Total row key used to give every transaction the same lock order. */
    private record AccountAsset(long accountId, String asset) implements Comparable<AccountAsset> {
        @Override
        public int compareTo(final AccountAsset o) {
            final int byAccount = Long.compare(accountId, o.accountId);
            return byAccount != 0 ? byAccount : asset.compareTo(o.asset);
        }
    }

    private final DataSource dataSource;
    private final AtomicLong attempts = new AtomicLong();
    private final AtomicLong transactions = new AtomicLong();

    public PostgresSettlementRepository(final DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource must not be null");
    }

    /**
     * Settles one trade. Postgres may still pick a transaction as a deadlock victim (40P01), e.g. two
     * concurrent redeliveries of the same event; that is safe to retry, so retrying lives here.
     */
    public SettlementResult settleTrade(final TradeExecutedMessage trade, final SymbolConfig symbol)
            throws SQLException {
        return withRetry(() -> settleTradeOnce(trade, symbol));
    }

    private SettlementResult settleTradeOnce(final TradeExecutedMessage trade, final SymbolConfig symbol)
            throws SQLException {
        final BigDecimal price = BigDecimal.valueOf(trade.price());
        final BigDecimal qty = BigDecimal.valueOf(trade.quantity());
        final BigDecimal notional = BigDecimal.valueOf(Math.multiplyExact(trade.price(), trade.quantity()));

        try (Connection conn = dataSource.getConnection()) {
            conn.setAutoCommit(false);
            conn.setTransactionIsolation(ISOLATION);
            try {
                if (!markEventProcessed(conn, trade.eventId())) {
                    conn.rollback();
                    return SettlementResult.DUPLICATE_IGNORED;
                }

                insertTrade(conn, trade, symbol, price, qty);

                // Lock all four rows in one global order (account_id, asset) so two trades touching the
                // same accounts in opposite directions can never wait on each other (deadlock).
                final Map<AccountAsset, BigDecimal[]> rows = new TreeMap<>();
                rows.put(new AccountAsset(trade.buyerAccountId(), symbol.quoteAsset()), null);
                rows.put(new AccountAsset(trade.sellerAccountId(), symbol.quoteAsset()), null);
                rows.put(new AccountAsset(trade.sellerAccountId(), symbol.baseAsset()), null);
                rows.put(new AccountAsset(trade.buyerAccountId(), symbol.baseAsset()), null);
                for (final AccountAsset key : rows.keySet()) {
                    ensureAccount(conn, key.accountId(), key.asset());
                }
                for (final Map.Entry<AccountAsset, BigDecimal[]> e : rows.entrySet()) {
                    e.setValue(lockAccount(conn, e.getKey().accountId(), e.getKey().asset()));
                }
                final BigDecimal[] buyerQuote = rows.get(new AccountAsset(trade.buyerAccountId(), symbol.quoteAsset()));
                final BigDecimal[] sellerBase = rows.get(new AccountAsset(trade.sellerAccountId(), symbol.baseAsset()));
                final BigDecimal[] sellerQuote = rows.get(new AccountAsset(trade.sellerAccountId(), symbol.quoteAsset()));
                final BigDecimal[] buyerBase = rows.get(new AccountAsset(trade.buyerAccountId(), symbol.baseAsset()));
                if (buyerQuote[1].compareTo(notional) < 0) {
                    throw new InsufficientFundsException("Buyer locked quote insufficient for trade " + trade.tradeId());
                }
                if (sellerBase[1].compareTo(qty) < 0) {
                    throw new InsufficientFundsException("Seller locked base insufficient for trade " + trade.tradeId());
                }

                updateAccount(conn, trade.buyerAccountId(), symbol.quoteAsset(),
                        buyerQuote[0], buyerQuote[1].subtract(notional));
                updateAccount(conn, trade.sellerAccountId(), symbol.quoteAsset(),
                        sellerQuote[0].add(notional), sellerQuote[1]);
                updateAccount(conn, trade.sellerAccountId(), symbol.baseAsset(),
                        sellerBase[0], sellerBase[1].subtract(qty));
                updateAccount(conn, trade.buyerAccountId(), symbol.baseAsset(),
                        buyerBase[0].add(qty), buyerBase[1]);

                insertLedgerEntry(conn, trade.tradeId(), trade.buyerAccountId(), symbol.quoteAsset(), "LOCKED", notional.negate());
                insertLedgerEntry(conn, trade.tradeId(), trade.sellerAccountId(), symbol.quoteAsset(), "AVAILABLE", notional);
                insertLedgerEntry(conn, trade.tradeId(), trade.sellerAccountId(), symbol.baseAsset(), "LOCKED", qty.negate());
                insertLedgerEntry(conn, trade.tradeId(), trade.buyerAccountId(), symbol.baseAsset(), "AVAILABLE", qty);

                // Both orders' unspent holds shrink by what this trade spent (no-op for orders without a row).
                spendOrderHold(conn, trade.buyOrderId(), notional);
                spendOrderHold(conn, trade.sellOrderId(), qty);

                try (PreparedStatement ps = conn.prepareStatement(INSERT_OUTBOX_SQL)) {
                    ps.setString(1, String.valueOf(trade.tradeId()));
                    ps.setString(2, "{\"tradeId\":" + trade.tradeId() + ",\"eventId\":\"" + trade.eventId() + "\"}");
                    ps.executeUpdate();
                }

                conn.commit();
                return SettlementResult.SETTLED;
            } catch (final RuntimeException | SQLException e) {
                conn.rollback();
                throw e;
            }
        }
    }

    /** Credits new funds to {@code available}. Returns {@code false} if {@code eventId} was already applied. */
    public boolean deposit(final String eventId, final long accountId, final String asset, final long amount)
            throws SQLException {
        return applyBalanceMove(eventId, "DEPOSIT", accountId, asset, amount, 0L);
    }

    /** Moves an order's hold from {@code available} to {@code locked}. Idempotent per {@code eventId}. */
    public boolean lockFunds(final String eventId, final long accountId, final String asset, final long amount)
            throws SQLException {
        return applyBalanceMove(eventId, "ORDER_HOLD", accountId, asset, -amount, amount);
    }

    /** Returns the unspent rest of an order's hold from {@code locked} to {@code available}. Idempotent. */
    public boolean releaseFunds(final String eventId, final long accountId, final String asset, final long amount)
            throws SQLException {
        return applyBalanceMove(eventId, "ORDER_RELEASE", accountId, asset, amount, -amount);
    }

    /**
     * One serializable transaction: dedupe on {@code eventId}, lock the account row, apply the deltas,
     * and write one ledger row per non-zero bucket delta so {@code SUM(delta) == available + locked} holds.
     */
    private boolean applyBalanceMove(final String eventId, final String reason, final long accountId,
                                     final String asset, final long availableDelta, final long lockedDelta)
            throws SQLException {
        return withRetry(() -> applyBalanceMoveOnce(eventId, reason, accountId, asset, availableDelta, lockedDelta));
    }

    private boolean applyBalanceMoveOnce(final String eventId, final String reason, final long accountId,
                                         final String asset, final long availableDelta, final long lockedDelta)
            throws SQLException {
        if (availableDelta == 0L && lockedDelta == 0L) {
            throw new IllegalArgumentException("balance move must change something");
        }
        try (Connection conn = dataSource.getConnection()) {
            conn.setAutoCommit(false);
            conn.setTransactionIsolation(ISOLATION);
            try {
                try (PreparedStatement ps = conn.prepareStatement(INSERT_PROCESSED_TYPED_SQL)) {
                    ps.setString(1, eventId);
                    ps.setString(2, reason);
                    if (ps.executeUpdate() == 0) {
                        conn.rollback();
                        return false;
                    }
                }
                ensureAccount(conn, accountId, asset);
                final BigDecimal[] cur = lockAccount(conn, accountId, asset);
                final BigDecimal newAvailable = cur[0].add(BigDecimal.valueOf(availableDelta));
                final BigDecimal newLocked = cur[1].add(BigDecimal.valueOf(lockedDelta));
                if (newAvailable.signum() < 0 || newLocked.signum() < 0) {
                    throw new InsufficientFundsException(reason + " would make " + accountId + "/" + asset + " negative");
                }
                updateAccount(conn, accountId, asset, newAvailable, newLocked);
                if (availableDelta != 0L) {
                    insertBalanceLedger(conn, accountId, asset, "AVAILABLE", availableDelta, reason);
                }
                if (lockedDelta != 0L) {
                    insertBalanceLedger(conn, accountId, asset, "LOCKED", lockedDelta, reason);
                }
                conn.commit();
                return true;
            } catch (final RuntimeException | SQLException e) {
                conn.rollback();
                throw e;
            }
        }
    }

    private static void insertBalanceLedger(final Connection conn, final long accountId, final String asset,
                                            final String bucket, final long delta, final String reason)
            throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(INSERT_BALANCE_LEDGER_SQL)) {
            ps.setLong(1, accountId);
            ps.setString(2, asset);
            ps.setString(3, bucket);
            ps.setBigDecimal(4, BigDecimal.valueOf(delta));
            ps.setString(5, reason);
            ps.executeUpdate();
        }
    }

    /**
     * The engine logged a new order holding {@code amount}: move it from available to locked and remember it
     * per order, in one transaction. Returns {@code false} if this event was already applied.
     */
    public boolean placeHold(final String eventId, final long orderId, final long accountId, final String asset,
                             final long amount) throws SQLException {
        if (amount <= 0L) {
            throw new IllegalArgumentException("hold amount must be positive: " + amount);
        }
        return withRetry(() -> {
            try (Connection conn = dataSource.getConnection()) {
                conn.setAutoCommit(false);
                conn.setTransactionIsolation(ISOLATION);
                try {
                    if (!markEvent(conn, eventId, "ORDER_HOLD")) {
                        conn.rollback();
                        return false;
                    }
                    ensureAccount(conn, accountId, asset);
                    final BigDecimal[] cur = lockAccount(conn, accountId, asset);
                    final BigDecimal amt = BigDecimal.valueOf(amount);
                    if (cur[0].compareTo(amt) < 0) {
                        throw new InsufficientFundsException("hold for order " + orderId + " exceeds available "
                                + accountId + "/" + asset);
                    }
                    updateAccount(conn, accountId, asset, cur[0].subtract(amt), cur[1].add(amt));
                    insertBalanceLedger(conn, accountId, asset, "AVAILABLE", -amount, "ORDER_HOLD");
                    insertBalanceLedger(conn, accountId, asset, "LOCKED", amount, "ORDER_HOLD");
                    try (PreparedStatement ps = conn.prepareStatement(INSERT_ORDER_HOLD_SQL)) {
                        ps.setLong(1, orderId);
                        ps.setLong(2, accountId);
                        ps.setString(3, asset);
                        ps.setBigDecimal(4, amt);
                        ps.executeUpdate();
                    }
                    conn.commit();
                    return true;
                } catch (final RuntimeException | SQLException e) {
                    conn.rollback();
                    throw e;
                }
            }
        });
    }

    /**
     * The order finished (filled, cancelled or rejected): return whatever of its hold no trade spent, in one
     * transaction. Returns the amount released (0 if nothing was left or the event was already applied).
     */
    public long releaseRemaining(final String eventId, final long orderId) throws SQLException {
        return withRetry(() -> {
            try (Connection conn = dataSource.getConnection()) {
                conn.setAutoCommit(false);
                conn.setTransactionIsolation(ISOLATION);
                try {
                    if (!markEvent(conn, eventId, "ORDER_RELEASE")) {
                        conn.rollback();
                        return 0L;
                    }
                    long accountId;
                    String asset;
                    BigDecimal remaining;
                    try (PreparedStatement ps = conn.prepareStatement(LOCK_ORDER_HOLD_SQL)) {
                        ps.setLong(1, orderId);
                        try (ResultSet rs = ps.executeQuery()) {
                            if (!rs.next()) {
                                conn.commit(); // no hold was ever placed (e.g. rejected before risk)
                                return 0L;
                            }
                            accountId = rs.getLong(1);
                            asset = rs.getString(2);
                            remaining = rs.getBigDecimal(3);
                        }
                    }
                    if (remaining.signum() == 0) {
                        conn.commit();
                        return 0L;
                    }
                    final BigDecimal[] cur = lockAccount(conn, accountId, asset);
                    if (cur[1].compareTo(remaining) < 0) {
                        throw new InsufficientFundsException("locked below remaining hold for order " + orderId);
                    }
                    updateAccount(conn, accountId, asset, cur[0].add(remaining), cur[1].subtract(remaining));
                    insertBalanceLedger(conn, accountId, asset, "LOCKED", -remaining.longValueExact(), "ORDER_RELEASE");
                    insertBalanceLedger(conn, accountId, asset, "AVAILABLE", remaining.longValueExact(), "ORDER_RELEASE");
                    try (PreparedStatement ps = conn.prepareStatement(CLEAR_ORDER_HOLD_SQL)) {
                        ps.setLong(1, orderId);
                        ps.executeUpdate();
                    }
                    conn.commit();
                    return remaining.longValueExact();
                } catch (final RuntimeException | SQLException e) {
                    conn.rollback();
                    throw e;
                }
            }
        });
    }

    private static boolean markEvent(final Connection conn, final String eventId, final String type)
            throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(INSERT_PROCESSED_TYPED_SQL)) {
            ps.setString(1, eventId);
            ps.setString(2, type);
            return ps.executeUpdate() == 1;
        }
    }

    private static void spendOrderHold(final Connection conn, final long orderId, final BigDecimal amount)
            throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(SPEND_ORDER_HOLD_SQL)) {
            ps.setBigDecimal(1, amount);
            ps.setLong(2, orderId);
            ps.executeUpdate();
        }
    }

    /** Transactions retried after a serialization failure or deadlock, since this repository was created. */
    public long retryCount() {
        return attempts.get() - transactions.get();
    }

    private <T> T withRetry(final SerializableRetry.SqlSupplier<T> action) throws SQLException {
        transactions.incrementAndGet();
        return SerializableRetry.runWithRetry(MAX_ATTEMPTS, BASE_BACKOFF_MILLIS, () -> {
            attempts.incrementAndGet();
            return action.execute();
        });
    }

    public List<ReconciliationWorker.DriftFinding> findAccountDrift() throws SQLException {
        final List<ReconciliationWorker.DriftFinding> findings = new ArrayList<>();
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(RECONCILE_DRIFT_SQL);
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                final long accountId = rs.getLong("account_id");
                final String asset = rs.getString("asset");
                final long actual = rs.getLong("actual_total");
                final long expected = rs.getLong("ledger_total");
                findings.add(new ReconciliationWorker.DriftFinding(
                        "ACCOUNT_DRIFT", "Account " + accountId + " asset " + asset, expected, actual));
            }
        }
        return findings;
    }

    private static boolean markEventProcessed(final Connection conn, final String eventId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(INSERT_PROCESSED_SQL)) {
            ps.setString(1, eventId);
            return ps.executeUpdate() == 1;
        }
    }

    private static void insertTrade(final Connection conn, final TradeExecutedMessage t, final SymbolConfig sym,
                                    final BigDecimal price, final BigDecimal qty) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(INSERT_TRADE_SQL)) {
            ps.setLong(1, t.tradeId());
            ps.setString(2, t.eventId());
            ps.setInt(3, t.symbolId());
            ps.setLong(4, t.buyOrderId());
            ps.setLong(5, t.sellOrderId());
            ps.setLong(6, t.buyerAccountId());
            ps.setLong(7, t.sellerAccountId());
            ps.setBigDecimal(8, price);
            ps.setBigDecimal(9, qty);
            ps.setString(10, sym.baseAsset());
            ps.setString(11, sym.quoteAsset());
            ps.executeUpdate();
        }
    }

    private static void ensureAccount(final Connection conn, final long accountId, final String asset) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(ENSURE_ACCOUNT_SQL)) {
            ps.setLong(1, accountId);
            ps.setString(2, asset);
            ps.executeUpdate();
        }
    }

    private static BigDecimal[] lockAccount(final Connection conn, final long accountId, final String asset) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(LOCK_ACCOUNT_SQL)) {
            ps.setLong(1, accountId);
            ps.setString(2, asset);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    throw new IllegalStateException("Missing account row: " + accountId + "/" + asset);
                }
                return new BigDecimal[]{rs.getBigDecimal("available"), rs.getBigDecimal("locked")};
            }
        }
    }

    private static void updateAccount(final Connection conn, final long accountId, final String asset,
                                      final BigDecimal available, final BigDecimal locked) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(UPDATE_ACCOUNT_SQL)) {
            ps.setBigDecimal(1, available);
            ps.setBigDecimal(2, locked);
            ps.setLong(3, accountId);
            ps.setString(4, asset);
            ps.executeUpdate();
        }
    }

    private static void insertLedgerEntry(final Connection conn, final long tradeId, final long accountId,
                                          final String asset, final String bucket, final BigDecimal delta) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(INSERT_LEDGER_SQL)) {
            ps.setLong(1, tradeId);
            ps.setLong(2, accountId);
            ps.setString(3, asset);
            ps.setString(4, bucket);
            ps.setBigDecimal(5, delta);
            ps.executeUpdate();
        }
    }
}
