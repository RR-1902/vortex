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
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Production PostgreSQL 18.7 JDBC settlement repository: ACID transactions against {@code schema.sql}
 * using pessimistic row locking (see docs/adr/0009-live-infra-verification.md and
 * docs/adr/0014-ledger-self-trades-deposits-and-outbox-removal.md).
 *
 * <p>Isolation is READ COMMITTED + {@code SELECT ... FOR UPDATE} on exactly the rows being changed.
 * SERIALIZABLE (SSI) was run live and rejected: under 16 threads on 20 hot accounts, settlements kept
 * failing with 40001 even after 20 retries (false-positive conflicts from page-level read tracking). Row locks already rule out lost updates, and the
 * {@code processed_events} primary key rules out double-applying an event. READ COMMITTED is PostgreSQL's
 * default and {@link PostgresDataSources} pins it on the pool; it is not set again per transaction, because
 * the driver spends a round trip on it every time.
 *
 * <p>Guarantees inside one database transaction:
 * <ul>
 *   <li>Idempotency via {@code INSERT INTO processed_events ... ON CONFLICT DO NOTHING}.</li>
 *   <li>Deterministic row-lock ordering (ascending {@code account_id, asset}) to prevent deadlocks.</li>
 *   <li>Each account row is locked once, read once and written once, however many legs touch it (a
 *       self-trade touches two rows, not four).</li>
 *   <li>4 balanced {@code ledger_entries} rows per trade ({@code SUM(delta) == 0} per asset).</li>
 * </ul>
 *
 * <p>Durability: by default every method returns after a synchronous commit. {@link #deferringDurability()}
 * trades that for one disk flush per batch, for callers that replay after a crash.
 *
 * <p>Round trips: every transaction is "read" (dedupe + lock, one round trip), "write" (one round trip) and
 * COMMIT. Statements that need nothing from each other's results are sent together, separated by {@code ;}:
 * the PostgreSQL driver sends them in one network exchange and returns one result per statement, and the
 * server still runs them one after another, each seeing the previous one's effects.
 */
public final class PostgresSettlementRepository implements SettlementLedger {
    private static final String MARK_EVENT_SQL =
            "INSERT INTO processed_events (event_id, event_type) VALUES (?, ?) ON CONFLICT DO NOTHING";
    /**
     * Dedupe and trade row in one statement: the trade is inserted only if the event id was new, and the update
     * count says which (1 = new, 0 = duplicate). A new event id carrying an already-used trade id still fails
     * on the {@code trades} primary key, as before.
     */
    private static final String MARK_AND_INSERT_TRADE_SQL =
            "WITH marked AS (INSERT INTO processed_events (event_id, event_type) VALUES (?, 'TRADE_EXECUTED') "
                    + "ON CONFLICT DO NOTHING RETURNING 1) "
                    + "INSERT INTO trades (trade_id, event_id, symbol_id, buy_order_id, sell_order_id, "
                    + "buyer_account_id, seller_account_id, price, quantity, base_asset, quote_asset) "
                    + "SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ? FROM marked";
    private static final String UPDATE_ACCOUNT_SQL =
            "UPDATE accounts SET available = available + ?, locked = locked + ?, version = version + 1, "
                    + "updated_at = NOW() WHERE account_id = ? AND asset = ?";
    private static final String INSERT_TRADE_LEDGER_SQL =
            "INSERT INTO ledger_entries (trade_id, account_id, asset, bucket, delta, reason) VALUES "
                    + "(?, ?, ?, ?, ?, 'TRADE_SETTLE'), (?, ?, ?, ?, ?, 'TRADE_SETTLE'), "
                    + "(?, ?, ?, ?, ?, 'TRADE_SETTLE'), (?, ?, ?, ?, ?, 'TRADE_SETTLE')";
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
    /** Runs after {@link #LOCK_ORDER_HOLD_SQL} in the same round trip, so the order "hold row, then account row" is kept. */
    private static final String LOCK_ACCOUNT_OF_HOLD_SQL =
            "SELECT a.available, a.locked FROM accounts a WHERE (a.account_id, a.asset) = "
                    + "(SELECT h.account_id, h.asset FROM order_holds h WHERE h.order_id = ?) FOR UPDATE OF a";
    private static final String CLEAR_ORDER_HOLD_SQL =
            "UPDATE order_holds SET remaining = 0 WHERE order_id = ?";
    private static final String RECONCILE_DRIFT_SQL =
            "SELECT a.account_id, a.asset, (a.available + a.locked) AS actual_total, "
                    + "COALESCE(SUM(l.delta), 0) AS ledger_total "
                    + "FROM accounts a LEFT JOIN ledger_entries l "
                    + "ON a.account_id = l.account_id AND a.asset = l.asset "
                    + "GROUP BY a.account_id, a.asset, a.available, a.locked "
                    + "HAVING (a.available + a.locked) <> COALESCE(SUM(l.delta), 0)";

    /** A trade touches at most four account rows (two when the buyer is the seller). */
    private static final int MAX_ROWS = 4;
    /** {@code [n]}: create the n rows if missing, then lock and read them in the global order. */
    private static final String[] ENSURE_AND_LOCK_SQL = new String[MAX_ROWS + 1];
    /** {@code [n]}: round trip 1 of a trade touching n distinct account rows. */
    private static final String[] TRADE_READ_SQL = new String[MAX_ROWS + 1];
    /** {@code [n]}: round trip 2 of a trade: n account updates, the four ledger legs, both orders' holds. */
    private static final String[] TRADE_WRITE_SQL = new String[MAX_ROWS + 1];

    static {
        for (int n = 1; n <= MAX_ROWS; n++) {
            ENSURE_AND_LOCK_SQL[n] = ensureAccountsSql(n) + "; " + lockAccountsSql(n);
            TRADE_READ_SQL[n] = MARK_AND_INSERT_TRADE_SQL + "; " + ENSURE_AND_LOCK_SQL[n];
            TRADE_WRITE_SQL[n] = (UPDATE_ACCOUNT_SQL + "; ").repeat(n) + INSERT_TRADE_LEDGER_SQL + "; "
                    + SPEND_ORDER_HOLD_SQL + "; " + SPEND_ORDER_HOLD_SQL;
        }
    }

    private static final String MARK_ENSURE_AND_LOCK_ONE_SQL = MARK_EVENT_SQL + "; " + ENSURE_AND_LOCK_SQL[1];
    private static final String MOVE_ONE_BUCKET_SQL = UPDATE_ACCOUNT_SQL + "; " + INSERT_BALANCE_LEDGER_SQL;
    private static final String MOVE_BOTH_BUCKETS_SQL = MOVE_ONE_BUCKET_SQL + "; " + INSERT_BALANCE_LEDGER_SQL;
    private static final String PLACE_HOLD_SQL = MOVE_BOTH_BUCKETS_SQL + "; " + INSERT_ORDER_HOLD_SQL;
    private static final String RELEASE_READ_SQL =
            MARK_EVENT_SQL + "; " + LOCK_ORDER_HOLD_SQL + "; " + LOCK_ACCOUNT_OF_HOLD_SQL;
    private static final String RELEASE_WRITE_SQL = MOVE_BOTH_BUCKETS_SQL + "; " + CLEAR_ORDER_HOLD_SQL;

    /**
     * First statement of every transaction of a {@link #deferringDurability()} repository: COMMIT returns once
     * the commit record is in the WAL buffer, without waiting for it to reach disk. SET LOCAL ends with the
     * transaction, so it never leaks into the pooled connection's next use.
     */
    private static final String DEFER_SQL = "SET LOCAL synchronous_commit TO off; ";
    /** Each transaction's first round trip, with {@link #DEFER_SQL} in front. */
    private static final Map<String, String> DEFERRED_SQL = new HashMap<>();

    static {
        for (int n = 1; n <= MAX_ROWS; n++) {
            DEFERRED_SQL.put(TRADE_READ_SQL[n], DEFER_SQL + TRADE_READ_SQL[n]);
        }
        DEFERRED_SQL.put(MARK_ENSURE_AND_LOCK_ONE_SQL, DEFER_SQL + MARK_ENSURE_AND_LOCK_ONE_SQL);
        DEFERRED_SQL.put(RELEASE_READ_SQL, DEFER_SQL + RELEASE_READ_SQL);
    }

    /**
     * A transaction that writes one WAL record and commits synchronously. A synchronous COMMIT returns only
     * after the WAL is on disk up to its own commit record, and every earlier commit, deferred or not, lies
     * before it in the WAL. {@code pg_logical_emit_message} writes that record without touching a table
     * (nothing reads the message; a transaction that writes no WAL would not be flushed at all).
     */
    private static final String FLUSH_SQL = "SET LOCAL synchronous_commit TO on; "
            + "SELECT pg_logical_emit_message(true, 'vortex.settlement', 'flush')";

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

    /** One locked account row: what the database holds, plus everything this transaction will add to it. */
    private static final class Row {
        private BigDecimal available;
        private BigDecimal locked;
        private long availableDelta;
        private long lockedDelta;
    }

    @FunctionalInterface
    private interface TxBody<T> {
        T run(Connection conn) throws SQLException;
    }

    private final DataSource dataSource;
    private final boolean deferDurability;
    private final AtomicBoolean unflushed = new AtomicBoolean();
    private final AtomicLong attempts = new AtomicLong();
    private final AtomicLong transactions = new AtomicLong();

    /** Every method returns only after its transaction is durable (PostgreSQL's synchronous commit). */
    public PostgresSettlementRepository(final DataSource dataSource) {
        this(dataSource, false);
    }

    private PostgresSettlementRepository(final DataSource dataSource, final boolean deferDurability) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource must not be null");
        this.deferDurability = deferDurability;
    }

    /**
     * A repository on the same database whose transactions are atomic, isolated and visible exactly as usual,
     * but whose COMMIT does not wait for the disk ({@code synchronous_commit = off}). They become durable
     * together at the next {@link #flush()} (or at any later synchronous commit, or within about three
     * {@code wal_writer_delay} on their own). After a database crash the last few of them may be gone, each
     * as a whole and always as a suffix of the commit order, never a transaction in the middle.
     *
     * <p>For callers that can replay: {@link SettlementEventConsumer} applies a poll batch this way, calls
     * {@code flush()}, and only then commits the Kafka offsets, so anything a crash could lose is delivered
     * again. One disk flush per batch instead of one per event is where most of the throughput comes from
     * (docs/adr/0014). Do not use it where something outside the database acts on the result before the flush.
     */
    public PostgresSettlementRepository deferringDurability() {
        return new PostgresSettlementRepository(dataSource, true);
    }

    /**
     * Returns once everything this repository has committed is on disk. A no-op unless this is a
     * {@link #deferringDurability()} repository with commits since the last flush.
     */
    @Override
    public void flush() throws SQLException {
        if (!unflushed.getAndSet(false)) {
            return;
        }
        try {
            inTransaction(conn -> {
                try (PreparedStatement ps = conn.prepareStatement(FLUSH_SQL)) {
                    ps.execute();
                }
                return null;
            }, false);
        } catch (final RuntimeException | SQLException e) {
            unflushed.set(true);
            throw e;
        }
    }

    /**
     * Settles one trade. Postgres may still pick a transaction as a deadlock victim (40P01), e.g. two
     * concurrent redeliveries of the same event; that is safe to retry, so retrying lives here.
     */
    @Override
    public SettlementResult settleTrade(final TradeExecutedMessage trade, final SymbolConfig symbol)
            throws SQLException {
        return withRetry(() -> inTransaction(conn -> settleTradeOnce(conn, trade, symbol)));
    }

    private SettlementResult settleTradeOnce(final Connection conn, final TradeExecutedMessage trade,
                                                    final SymbolConfig symbol) throws SQLException {
        final long qty = trade.quantity();
        final long notional = Math.multiplyExact(trade.price(), trade.quantity());

        final AccountAsset buyerQuote = new AccountAsset(trade.buyerAccountId(), symbol.quoteAsset());
        final AccountAsset sellerQuote = new AccountAsset(trade.sellerAccountId(), symbol.quoteAsset());
        final AccountAsset sellerBase = new AccountAsset(trade.sellerAccountId(), symbol.baseAsset());
        final AccountAsset buyerBase = new AccountAsset(trade.buyerAccountId(), symbol.baseAsset());

        // One entry per distinct row, sorted by (account_id, asset): every transaction locks in this order, so
        // two trades touching the same accounts in opposite directions can never wait on each other (deadlock).
        // In a self-trade the buyer's and seller's keys are equal and share one entry, so both legs of an asset
        // accumulate on the same Row instead of the second overwriting the first.
        final TreeMap<AccountAsset, Row> rows = new TreeMap<>();
        rows.putIfAbsent(buyerQuote, new Row());
        rows.putIfAbsent(sellerQuote, new Row());
        rows.putIfAbsent(sellerBase, new Row());
        rows.putIfAbsent(buyerBase, new Row());

        // Round trip 1: dedupe + trade row, create missing account rows, lock and read all of them.
        try (PreparedStatement ps = conn.prepareStatement(firstRoundTrip(TRADE_READ_SQL[rows.size()]))) {
            final Params p = new Params(ps);
            p.str(trade.eventId());
            p.int64(trade.tradeId()).str(trade.eventId()).int32(trade.symbolId())
                    .int64(trade.buyOrderId()).int64(trade.sellOrderId())
                    .int64(trade.buyerAccountId()).int64(trade.sellerAccountId())
                    .int64(trade.price()).int64(qty).str(symbol.baseAsset()).str(symbol.quoteAsset());
            bindKeysTwice(p, rows);
            final Results r = firstResults(ps);
            final boolean firstDelivery = r.updateCount() == 1;
            r.updateCount(); // account rows created
            readLockedRows(r.resultSet(), rows);
            if (!firstDelivery) {
                conn.rollback();
                return SettlementResult.DUPLICATE_IGNORED;
            }
        }

        // The CHECK constraints on accounts would also stop a negative balance; checking here names the cause.
        if (rows.get(buyerQuote).locked.compareTo(BigDecimal.valueOf(notional)) < 0) {
            throw new InsufficientFundsException("Buyer locked quote insufficient for trade " + trade.tradeId());
        }
        if (rows.get(sellerBase).locked.compareTo(BigDecimal.valueOf(qty)) < 0) {
            throw new InsufficientFundsException("Seller locked base insufficient for trade " + trade.tradeId());
        }
        rows.get(buyerQuote).lockedDelta -= notional;
        rows.get(sellerQuote).availableDelta += notional;
        rows.get(sellerBase).lockedDelta -= qty;
        rows.get(buyerBase).availableDelta += qty;

        // Round trip 2: one UPDATE per distinct account row, the four ledger legs, and both orders' unspent
        // holds shrink by what this trade spent (no-op for orders without a hold row).
        try (PreparedStatement ps = conn.prepareStatement(TRADE_WRITE_SQL[rows.size()])) {
            final Params p = new Params(ps);
            for (final Map.Entry<AccountAsset, Row> e : rows.entrySet()) {
                p.int64(e.getValue().availableDelta).int64(e.getValue().lockedDelta)
                        .int64(e.getKey().accountId()).str(e.getKey().asset());
            }
            p.int64(trade.tradeId()).int64(trade.buyerAccountId()).str(symbol.quoteAsset()).str("LOCKED").int64(-notional);
            p.int64(trade.tradeId()).int64(trade.sellerAccountId()).str(symbol.quoteAsset()).str("AVAILABLE").int64(notional);
            p.int64(trade.tradeId()).int64(trade.sellerAccountId()).str(symbol.baseAsset()).str("LOCKED").int64(-qty);
            p.int64(trade.tradeId()).int64(trade.buyerAccountId()).str(symbol.baseAsset()).str("AVAILABLE").int64(qty);
            p.int64(notional).int64(trade.buyOrderId());
            p.int64(qty).int64(trade.sellOrderId());
            final Results r = new Results(ps);
            for (final AccountAsset key : rows.keySet()) {
                requireOneRow(r.updateCount(), key.accountId(), key.asset());
            }
        }
        return SettlementResult.SETTLED;
    }

    /** Credits new funds to {@code available}. Returns {@code false} if {@code eventId} was already applied. */
    @Override
    public boolean deposit(final String eventId, final long accountId, final String asset, final long amount)
            throws SQLException {
        if (amount <= 0L) {
            throw new IllegalArgumentException("deposit amount must be positive: " + amount);
        }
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
     * One READ COMMITTED transaction: dedupe on {@code eventId}, lock the account row, apply the deltas,
     * and write one ledger row per non-zero bucket delta so {@code SUM(delta) == available + locked} holds.
     */
    private boolean applyBalanceMove(final String eventId, final String reason, final long accountId,
                                     final String asset, final long availableDelta, final long lockedDelta)
            throws SQLException {
        if (availableDelta == 0L && lockedDelta == 0L) {
            throw new IllegalArgumentException("balance move must change something");
        }
        return withRetry(() -> inTransaction(conn -> {
            final Row cur = markEventAndLockAccount(conn, eventId, reason, accountId, asset);
            if (cur == null) {
                return false;
            }
            if (cur.available.add(BigDecimal.valueOf(availableDelta)).signum() < 0
                    || cur.locked.add(BigDecimal.valueOf(lockedDelta)).signum() < 0) {
                throw new InsufficientFundsException(reason + " would make " + accountId + "/" + asset + " negative");
            }
            final boolean both = availableDelta != 0L && lockedDelta != 0L;
            try (PreparedStatement ps = conn.prepareStatement(both ? MOVE_BOTH_BUCKETS_SQL : MOVE_ONE_BUCKET_SQL)) {
                final Params p = new Params(ps);
                p.int64(availableDelta).int64(lockedDelta).int64(accountId).str(asset);
                if (availableDelta != 0L) {
                    p.int64(accountId).str(asset).str("AVAILABLE").int64(availableDelta).str(reason);
                }
                if (lockedDelta != 0L) {
                    p.int64(accountId).str(asset).str("LOCKED").int64(lockedDelta).str(reason);
                }
                requireOneRow(new Results(ps).updateCount(), accountId, asset);
            }
            return true;
        }));
    }

    /**
     * The engine logged a new order holding {@code amount}: move it from available to locked and remember it
     * per order, in one transaction. Returns {@code false} if this event was already applied.
     */
    @Override
    public boolean placeHold(final String eventId, final long orderId, final long accountId, final String asset,
                             final long amount) throws SQLException {
        if (amount <= 0L) {
            throw new IllegalArgumentException("hold amount must be positive: " + amount);
        }
        return withRetry(() -> inTransaction(conn -> {
            final Row cur = markEventAndLockAccount(conn, eventId, "ORDER_HOLD", accountId, asset);
            if (cur == null) {
                return false;
            }
            if (cur.available.compareTo(BigDecimal.valueOf(amount)) < 0) {
                throw new InsufficientFundsException("hold for order " + orderId + " exceeds available "
                        + accountId + "/" + asset);
            }
            try (PreparedStatement ps = conn.prepareStatement(PLACE_HOLD_SQL)) {
                final Params p = new Params(ps);
                p.int64(-amount).int64(amount).int64(accountId).str(asset);
                p.int64(accountId).str(asset).str("AVAILABLE").int64(-amount).str("ORDER_HOLD");
                p.int64(accountId).str(asset).str("LOCKED").int64(amount).str("ORDER_HOLD");
                p.int64(orderId).int64(accountId).str(asset).int64(amount);
                requireOneRow(new Results(ps).updateCount(), accountId, asset);
            }
            return true;
        }));
    }

    /**
     * The order finished (filled, cancelled or rejected): return whatever of its hold no trade spent, in one
     * transaction. Returns the amount released (0 if nothing was left or the event was already applied).
     */
    @Override
    public long releaseRemaining(final String eventId, final long orderId) throws SQLException {
        return withRetry(() -> inTransaction(conn -> {
            final long accountId;
            final String asset;
            final BigDecimal remaining;
            final Row cur = new Row();
            // Round trip 1: dedupe, lock the hold row, then lock the account row it names.
            try (PreparedStatement ps = conn.prepareStatement(firstRoundTrip(RELEASE_READ_SQL))) {
                new Params(ps).str(eventId).str("ORDER_RELEASE").int64(orderId).int64(orderId);
                final Results r = firstResults(ps);
                final boolean firstDelivery = r.updateCount() == 1;
                try (ResultSet rs = r.resultSet()) {
                    if (!firstDelivery) {
                        conn.rollback();
                        return 0L;
                    }
                    if (!rs.next()) {
                        return 0L; // no hold was ever placed (e.g. rejected before risk); the event stays marked
                    }
                    accountId = rs.getLong(1);
                    asset = rs.getString(2);
                    remaining = rs.getBigDecimal(3);
                }
                if (remaining.signum() == 0) {
                    return 0L;
                }
                try (ResultSet rs = r.resultSet()) {
                    if (!rs.next()) {
                        throw new IllegalStateException("Missing account row: " + accountId + "/" + asset);
                    }
                    cur.available = rs.getBigDecimal(1);
                    cur.locked = rs.getBigDecimal(2);
                }
            }
            if (cur.locked.compareTo(remaining) < 0) {
                throw new InsufficientFundsException("locked below remaining hold for order " + orderId);
            }
            final long amount = remaining.longValueExact();
            try (PreparedStatement ps = conn.prepareStatement(RELEASE_WRITE_SQL)) {
                final Params p = new Params(ps);
                p.int64(amount).int64(-amount).int64(accountId).str(asset);
                p.int64(accountId).str(asset).str("LOCKED").int64(-amount).str("ORDER_RELEASE");
                p.int64(accountId).str(asset).str("AVAILABLE").int64(amount).str("ORDER_RELEASE");
                p.int64(orderId);
                requireOneRow(new Results(ps).updateCount(), accountId, asset);
            }
            return amount;
        }));
    }

    /**
     * Round trip 1 of every single-account move: dedupe on the event id, create the account row if missing,
     * lock and read it. Returns {@code null} (after rolling back) if the event was already applied.
     */
    private Row markEventAndLockAccount(final Connection conn, final String eventId, final String type,
                                               final long accountId, final String asset) throws SQLException {
        final TreeMap<AccountAsset, Row> rows = new TreeMap<>();
        rows.put(new AccountAsset(accountId, asset), new Row());
        try (PreparedStatement ps = conn.prepareStatement(firstRoundTrip(MARK_ENSURE_AND_LOCK_ONE_SQL))) {
            final Params p = new Params(ps).str(eventId).str(type);
            bindKeysTwice(p, rows);
            final Results r = firstResults(ps);
            final boolean firstDelivery = r.updateCount() == 1;
            r.updateCount(); // account row created
            readLockedRows(r.resultSet(), rows);
            if (!firstDelivery) {
                conn.rollback();
                return null;
            }
        }
        return rows.firstEntry().getValue();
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

    /**
     * Runs {@code body} in one transaction: COMMIT when it returns, ROLLBACK when it throws. A body that
     * found nothing to do may roll back itself; the COMMIT that follows is then a no-op without a round trip.
     */
    private <T> T inTransaction(final TxBody<T> body) throws SQLException {
        return inTransaction(body, deferDurability);
    }

    private <T> T inTransaction(final TxBody<T> body, final boolean deferred) throws SQLException {
        try (Connection conn = dataSource.getConnection()) {
            conn.setAutoCommit(false);
            try {
                final T result = body.run(conn);
                if (deferred) {
                    unflushed.set(true); // before the commit: a flush too many is harmless, one too few is not
                }
                conn.commit();
                if (deferred) {
                    unflushed.set(true); // and after it, for a flush() that ran between the two
                }
                return result;
            } catch (final RuntimeException | SQLException e) {
                conn.rollback();
                throw e;
            }
        }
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

    private String firstRoundTrip(final String sql) {
        return deferDurability ? DEFERRED_SQL.get(sql) : sql;
    }

    /** Executes a transaction's first round trip and steps over the result of {@link #DEFER_SQL} if it is there. */
    private Results firstResults(final PreparedStatement ps) throws SQLException {
        final Results r = new Results(ps);
        if (deferDurability) {
            r.updateCount();
        }
        return r;
    }

    private static String ensureAccountsSql(final int n) {
        return "INSERT INTO accounts (account_id, asset, available, locked) VALUES "
                + String.join(", ", Collections.nCopies(n, "(?, ?, 0, 0)")) + " ON CONFLICT DO NOTHING";
    }

    /**
     * Locks the rows in ascending {@code (account_id, asset)} order. The plan is LockRows above Sort, so rows
     * are locked in sorted order (PostgreSQL SELECT docs, "The Locking Clause": ORDER BY is applied first, the
     * lock is taken afterwards). {@code COLLATE "C"} makes the server compare assets the way
     * {@link AccountAsset#compareTo} does, whatever the database's default collation is.
     */
    private static String lockAccountsSql(final int n) {
        return "SELECT account_id, asset, available, locked FROM accounts WHERE (account_id, asset) IN ("
                + String.join(", ", Collections.nCopies(n, "(?, ?)"))
                + ") ORDER BY account_id, asset COLLATE \"C\" FOR UPDATE";
    }

    /** Binds the keys once for the ensure statement and once for the lock statement, both in key order. */
    private static void bindKeysTwice(final Params p, final TreeMap<AccountAsset, Row> rows) throws SQLException {
        for (int pass = 0; pass < 2; pass++) {
            for (final AccountAsset key : rows.keySet()) {
                p.int64(key.accountId()).str(key.asset());
            }
        }
    }

    private static void readLockedRows(final ResultSet resultSet, final TreeMap<AccountAsset, Row> rows)
            throws SQLException {
        int found = 0;
        try (ResultSet rs = resultSet) {
            while (rs.next()) {
                final Row row = rows.get(new AccountAsset(rs.getLong(1), rs.getString(2)));
                if (row == null || row.available != null) {
                    throw new IllegalStateException("Unexpected account row: " + rs.getLong(1) + "/" + rs.getString(2));
                }
                row.available = rs.getBigDecimal(3);
                row.locked = rs.getBigDecimal(4);
                found++;
            }
        }
        if (found != rows.size()) {
            throw new IllegalStateException("Missing account row among " + rows.keySet());
        }
    }

    private static void requireOneRow(final int updated, final long accountId, final String asset) {
        if (updated != 1) {
            throw new IllegalStateException("Expected to update 1 account row for " + accountId + "/" + asset
                    + ", updated " + updated);
        }
    }

    /** Binds parameters left to right across all the statements of one round trip. */
    private static final class Params {
        private final PreparedStatement ps;
        private int index;

        Params(final PreparedStatement ps) {
            this.ps = ps;
        }

        Params int64(final long v) throws SQLException {
            ps.setLong(++index, v);
            return this;
        }

        Params int32(final int v) throws SQLException {
            ps.setInt(++index, v);
            return this;
        }

        Params str(final String v) throws SQLException {
            ps.setString(++index, v);
            return this;
        }
    }

    /** Executes a multi-statement round trip and hands out its results in statement order. */
    private static final class Results {
        private final PreparedStatement ps;
        private boolean first = true;
        private boolean isResultSet;

        Results(final PreparedStatement ps) throws SQLException {
            this.ps = ps;
            this.isResultSet = ps.execute();
        }

        int updateCount() throws SQLException {
            advance();
            final int count = isResultSet ? -1 : ps.getUpdateCount();
            if (count < 0) {
                throw new IllegalStateException("Expected an update count from the database");
            }
            return count;
        }

        ResultSet resultSet() throws SQLException {
            advance();
            if (!isResultSet) {
                throw new IllegalStateException("Expected a result set from the database");
            }
            return ps.getResultSet();
        }

        private void advance() throws SQLException {
            if (first) {
                first = false;
            } else {
                isResultSet = ps.getMoreResults();
            }
        }
    }
}
