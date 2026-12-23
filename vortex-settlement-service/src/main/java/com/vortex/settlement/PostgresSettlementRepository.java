package com.vortex.settlement;

import com.vortex.contracts.AmountLimits;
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
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.IntConsumer;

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
 *   <li>One lock order for every transaction, so no two can deadlock: first the {@code accounts} rows in
 *       ascending {@code (account_id, asset)}, then the {@code order_holds} rows in ascending {@code order_id}.
 *       A trade locks up to four account rows and both orders' holds; a hold or a release locks one account
 *       row and then its one hold row.</li>
 *   <li>A trade is paid out of its two orders' own holds or not at all ({@link OrderHoldException}); the
 *       account-level {@code locked} total alone is never taken as proof that an order is funded.</li>
 *   <li>Each account row is locked once, read once and written once, however many legs touch it (a
 *       self-trade touches two rows, not four).</li>
 *   <li>4 balanced {@code ledger_entries} rows per trade ({@code SUM(delta) == 0} per asset).</li>
 * </ul>
 *
 * <p>Durability: by default every method returns after a synchronous commit. {@link #deferringDurability()}
 * trades that for one disk flush per batch, for callers that replay after a crash; {@link #flush()} then
 * verifies that the batch is still there before it vouches for it ({@link DurabilityBarrier}).
 *
 * <p>Many events, one transaction: {@link #applyInOrder} settles a poll of new events together
 * ({@link LedgerBatch}, docs/adr/0021). It is only a faster way to the same rows: anything it cannot prove
 * ordinary is rolled back and decided by the single-event methods of this class.
 *
 * <p>Round trips: every transaction is "read" (dedupe + lock, one round trip), "write" (one round trip) and
 * COMMIT. Statements that need nothing from each other's results are sent together, separated by {@code ;}:
 * the PostgreSQL driver sends them in one network exchange and returns one result per statement, and the
 * server still runs them one after another, each seeing the previous one's effects.
 */
public final class PostgresSettlementRepository implements SettlementLedger {
    private static final BigDecimal MAX_ACCOUNT_BALANCE = BigDecimal.valueOf(AmountLimits.MAX_ACCOUNT_BALANCE);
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
            "INSERT INTO order_holds (order_id, account_id, asset, remaining, amount) VALUES (?, ?, ?, ?, ?) "
                    + "ON CONFLICT (order_id) DO NOTHING";
    /**
     * The processed_events key of a deposit: {@code deposit:<eventId>}. Engine events are {@code sym-...}; with the
     * prefix no deposit id can ever be one of them, whatever a producer of {@code funds.commands} chooses.
     */
    static final String DEPOSIT_KEY_PREFIX = "deposit:";
    /**
     * Marks a deposit, unless it was applied before under either key: the namespaced one, or (a deposit applied
     * before the namespace existed) the bare event id with type DEPOSIT.
     */
    private static final String MARK_DEPOSIT_SQL = "INSERT INTO processed_events (event_id, event_type) "
            + "SELECT ?, 'DEPOSIT' WHERE NOT EXISTS (SELECT 1 FROM processed_events WHERE event_id = ? "
            + "AND event_type = 'DEPOSIT') ON CONFLICT DO NOTHING";
    private static final String INSERT_DEPOSIT_SQL =
            "INSERT INTO deposits (event_id, account_id, asset, amount) VALUES (?, ?, ?, ?)";
    private static final String STORED_DEPOSIT_SQL =
            "SELECT account_id, asset, amount FROM deposits WHERE event_id = ?";
    private static final String STORED_HOLD_SQL =
            "SELECT account_id, asset, amount FROM order_holds WHERE order_id = ?";
    private static final String STORED_TRADE_SQL = "SELECT trade_id, symbol_id, buy_order_id, sell_order_id, "
            + "buyer_account_id, seller_account_id, price, quantity FROM trades WHERE event_id = ?";
    /** No clamp: the hold was locked and checked in the first round trip, and {@code CHECK (remaining >= 0)} backs it. */
    private static final String SPEND_ORDER_HOLD_SQL =
            "UPDATE order_holds SET remaining = remaining - ? WHERE order_id = ?";
    /** Both orders' holds of a trade, locked in ascending order id, after the account rows. */
    private static final String LOCK_TRADE_HOLDS_SQL =
            "SELECT order_id, account_id, asset, remaining FROM order_holds WHERE order_id IN (?, ?) "
                    + "ORDER BY order_id FOR UPDATE";
    /**
     * A release locks the account row first, like every other transaction. Which account that is comes from the
     * hold row, read here without a lock: {@code account_id} and {@code asset} of a hold never change (only
     * {@code remaining} does), so nothing can make this stale.
     */
    private static final String LOCK_ACCOUNT_OF_HOLD_SQL =
            "SELECT a.available, a.locked FROM accounts a WHERE (a.account_id, a.asset) = "
                    + "(SELECT h.account_id, h.asset FROM order_holds h WHERE h.order_id = ?) FOR UPDATE OF a";
    /** Runs after {@link #LOCK_ACCOUNT_OF_HOLD_SQL} in the same round trip: account row, then hold row. */
    private static final String LOCK_ORDER_HOLD_SQL =
            "SELECT account_id, asset, remaining FROM order_holds WHERE order_id = ? FOR UPDATE";
    private static final String CLEAR_ORDER_HOLD_SQL =
            "UPDATE order_holds SET remaining = 0 WHERE order_id = ?";
    private static final String RECONCILE_DRIFT_SQL =
            "SELECT a.account_id, a.asset, (a.available + a.locked) AS actual_total, "
                    + "COALESCE(SUM(l.delta), 0) AS ledger_total "
                    + "FROM accounts a LEFT JOIN ledger_entries l "
                    + "ON a.account_id = l.account_id AND a.asset = l.asset "
                    + "GROUP BY a.account_id, a.asset, a.available, a.locked "
                    + "HAVING (a.available + a.locked) <> COALESCE(SUM(l.delta), 0)";

    private static final String RECENT_DRIFT_SQL = "WITH recent AS (SELECT account_id, asset, available, locked "
            + "FROM accounts WHERE updated_at >= NOW() - make_interval(secs => ?) ORDER BY updated_at DESC LIMIT ?) "
            + "SELECT r.account_id, r.asset, (r.available + r.locked) AS actual_total, COALESCE(t.total, 0) AS ledger_total "
            + "FROM recent r LEFT JOIN LATERAL (SELECT SUM(e.delta) AS total FROM ledger_entries e "
            + "WHERE e.account_id = r.account_id AND e.asset = r.asset) t ON true "
            + "WHERE (r.available + r.locked) <> COALESCE(t.total, 0) ORDER BY r.account_id, r.asset";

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
            TRADE_READ_SQL[n] = MARK_AND_INSERT_TRADE_SQL + "; " + ENSURE_AND_LOCK_SQL[n] + "; "
                    + LOCK_TRADE_HOLDS_SQL;
            TRADE_WRITE_SQL[n] = (UPDATE_ACCOUNT_SQL + "; ").repeat(n) + INSERT_TRADE_LEDGER_SQL + "; "
                    + SPEND_ORDER_HOLD_SQL + "; " + SPEND_ORDER_HOLD_SQL;
        }
    }

    private static final String MARK_ENSURE_AND_LOCK_ONE_SQL = MARK_EVENT_SQL + "; " + ENSURE_AND_LOCK_SQL[1];
    private static final String MARK_DEPOSIT_ENSURE_AND_LOCK_SQL = MARK_DEPOSIT_SQL + "; " + ENSURE_AND_LOCK_SQL[1];
    private static final String MOVE_ONE_BUCKET_SQL = UPDATE_ACCOUNT_SQL + "; " + INSERT_BALANCE_LEDGER_SQL;
    private static final String MOVE_BOTH_BUCKETS_SQL = MOVE_ONE_BUCKET_SQL + "; " + INSERT_BALANCE_LEDGER_SQL;
    private static final String PLACE_HOLD_SQL = MOVE_BOTH_BUCKETS_SQL + "; " + INSERT_ORDER_HOLD_SQL;
    private static final String RELEASE_READ_SQL =
            MARK_EVENT_SQL + "; " + LOCK_ACCOUNT_OF_HOLD_SQL + "; " + LOCK_ORDER_HOLD_SQL;
    private static final String RELEASE_WRITE_SQL = MOVE_BOTH_BUCKETS_SQL + "; " + CLEAR_ORDER_HOLD_SQL;

    /** What identifies one run of the PostgreSQL server; it changes when the server is restarted. */
    private static final String SERVER_INCARNATION_SQL = "pg_postmaster_start_time()::text";
    /**
     * The first two statements of every transaction of a {@link #deferringDurability()} repository.
     * {@code SET LOCAL}: COMMIT returns once the commit record is in the WAL buffer, without waiting for it to
     * reach disk; it ends with the transaction, so it never leaks into the pooled connection's next use.
     * {@code SELECT}: the server's incarnation, for {@link DurabilityBarrier}, in the round trip the transaction
     * makes anyway.
     */
    private static final String DEFER_SQL = "SET LOCAL synchronous_commit TO off; SELECT %s; ";
    /**
     * A transaction that checks the batch and then writes one WAL record and commits synchronously. A
     * synchronous COMMIT returns only after the WAL is on disk up to its own commit record, and every earlier
     * commit of this server run, deferred or not, lies before it in the WAL. The SELECT is the check that they
     * are of this server run and still there: the incarnation, and how many of the batch's event ids are in
     * {@code processed_events}. {@code pg_logical_emit_message} writes the WAL record without touching a table
     * (nothing reads the message; a transaction that writes no WAL would not be flushed at all).
     */
    private static final String FLUSH_SQL = "SET LOCAL synchronous_commit TO on; "
            + "SELECT %s, (SELECT COUNT(*) FROM processed_events WHERE event_id = ANY (?)); "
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

    /** One order's hold row, locked for the trade being settled. */
    private record HoldRow(long accountId, String asset, BigDecimal remaining) {
    }

    @FunctionalInterface
    private interface TxBody<T> {
        T run(Connection conn) throws SQLException;
    }

    private final DataSource dataSource;
    private final boolean deferDurability;
    /** {@link #DEFER_SQL} and {@link #FLUSH_SQL} with the incarnation expression filled in. */
    private final String deferSql;
    private final String flushSql;
    /** Only fed by a {@link #deferringDurability()} repository; see {@link #flush()}. */
    private final DurabilityBarrier barrier = new DurabilityBarrier();
    /** Shared with every {@link #deferringDurability()} repository made from this one: one ledger, one set of numbers. */
    private final Counters counters;

    private record Counters(AtomicLong attempts, AtomicLong transactions, AtomicLong batches, AtomicLong batchesOneByOne) {
        Counters() {
            this(new AtomicLong(), new AtomicLong(), new AtomicLong(), new AtomicLong());
        }
    }

    /** Every method returns only after its transaction is durable (PostgreSQL's synchronous commit). */
    public PostgresSettlementRepository(final DataSource dataSource) {
        this(dataSource, false, SERVER_INCARNATION_SQL, new Counters());
    }

    private PostgresSettlementRepository(final DataSource dataSource, final boolean deferDurability,
                                         final String incarnationSql, final Counters counters) {
        this.counters = counters;
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource must not be null");
        this.deferDurability = deferDurability;
        this.deferSql = String.format(DEFER_SQL, incarnationSql);
        this.flushSql = String.format(FLUSH_SQL, incarnationSql);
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
     *
     * <p>Each call returns a repository with its own batch state. If its {@code flush()} ever fails a
     * durability check, that instance keeps failing: apply the batch again through a new one.
     */
    public PostgresSettlementRepository deferringDurability() {
        return new PostgresSettlementRepository(dataSource, true, SERVER_INCARNATION_SQL, counters);
    }

    /**
     * Test seam: a deferring repository that reads the server's incarnation with {@code incarnationSql} (an SQL
     * expression of type text) instead of the postmaster start time, so a live test can make it change without
     * restarting the shared server.
     */
    PostgresSettlementRepository deferringDurability(final String incarnationSql) {
        return new PostgresSettlementRepository(dataSource, true, incarnationSql, counters);
    }

    /**
     * Returns once everything this repository has committed is on disk, or throws. A no-op unless this is a
     * {@link #deferringDurability()} repository with commits since the last flush.
     *
     * <p>It throws, and nothing since the last successful flush may then be assumed durable, if
     * <ul>
     *   <li>the server is not the same run of PostgreSQL that the batch's first transaction saw (it crashed and
     *       recovered, or was restarted, in between: commits that had not reached the disk are gone);</li>
     *   <li>any event applied since the last flush is no longer recorded in {@code processed_events};</li>
     *   <li>a connection-level error occurred on this repository since the last flush; or</li>
     *   <li>the flush transaction itself fails.</li>
     * </ul>
     * The first three are final for this instance (see {@link DurabilityBarrier}).
     */
    @Override
    public void flush() throws SQLException {
        barrier.flush((eventIds, check) -> inTransaction(conn -> {
            try (PreparedStatement ps = conn.prepareStatement(flushSql)) {
                ps.setArray(1, conn.createArrayOf("varchar", eventIds));
                final Results r = new Results(ps);
                r.updateCount(); // SET LOCAL
                try (ResultSet rs = r.resultSet()) {
                    rs.next();
                    check.verify(rs.getString(1), rs.getLong(2)); // throws: no WAL record, no commit
                }
                r.resultSet().close(); // pg_logical_emit_message ran in the same round trip
            }
            return null;
        }, List.of()));
    }

    /**
     * Applies the events in one transaction per {@link LedgerBatch#MAX_EVENTS}, with the same result as one by one.
     *
     * <p>{@link LedgerBatch} takes the ordinary case only: every event id new, every hold present and sufficient,
     * every balance within its limits. For anything else (a redelivery, a refusal, a violated constraint) the
     * transaction is rolled back, nothing of it remains, and the same events go through the single-event methods,
     * which compare redeliveries, name the refused event and stop at it. There is therefore one place that decides
     * what is refused and why. A failure that says nothing about the events (the connection, a timeout, a restarted
     * server) is not retried one by one: it is thrown, as it would be there.
     */
    @Override
    public void applyInOrder(final List<? extends LedgerEvent> events, final IntConsumer starting)
            throws SQLException {
        for (int from = 0; from < events.size(); from += LedgerBatch.MAX_EVENTS) {
            final int first = from;
            final List<? extends LedgerEvent> chunk =
                    events.subList(from, Math.min(events.size(), from + LedgerBatch.MAX_EVENTS));
            starting.accept(first);
            if (chunk.size() > 1 && applyTogether(chunk)) {
                continue;
            }
            SettlementLedger.super.applyInOrder(chunk, i -> starting.accept(first + i));
        }
    }

    private boolean applyTogether(final List<? extends LedgerEvent> chunk) throws SQLException {
        final List<String> eventIds = new ArrayList<>(chunk.size());
        for (final LedgerEvent e : chunk) {
            eventIds.add(e.eventId());
        }
        try {
            withRetry(() -> inTransaction(conn -> {
                new LedgerBatch(chunk).apply(conn, deferDurability ? deferSql : null, barrier::observe);
                return null;
            }, eventIds));
            counters.batches().incrementAndGet();
            return true;
        } catch (final LedgerBatch.NotOrdinaryException | ArithmeticException e) {
            counters.batchesOneByOne().incrementAndGet();
            return false;
        } catch (final SQLException e) {
            // 22 (data exception) and 23 (constraint violation) are about the events; everything else is not.
            final String state = e.getSQLState();
            if (state != null && (state.startsWith("22") || state.startsWith("23"))) {
                counters.batchesOneByOne().incrementAndGet();
                return false;
            }
            throw e;
        }
    }

    /** Transactions that settled several events together. */
    public long batchCount() {
        return counters.batches().get();
    }

    /** Batches that were rolled back and applied one event at a time instead: see {@link #applyInOrder}. */
    public long batchesOneByOneCount() {
        return counters.batchesOneByOne().get();
    }

    /**
     * Settles one trade. Postgres may still pick a transaction as a deadlock victim (40P01), e.g. two
     * concurrent redeliveries of the same event; that is safe to retry, so retrying lives here.
     */
    @Override
    public SettlementResult settleTrade(final TradeExecutedMessage trade, final SymbolConfig symbol)
            throws SQLException {
        return withRetry(() -> inTransaction(conn -> settleTradeOnce(conn, trade, symbol), trade.eventId()));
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

        if (trade.buyOrderId() == trade.sellOrderId()) {
            throw new OrderHoldException("trade " + trade.tradeId() + " names order " + trade.buyOrderId()
                    + " on both sides");
        }
        final Map<Long, HoldRow> holds = new HashMap<>();

        // Round trip 1: dedupe + trade row, create missing account rows, lock and read all of them, then lock
        // and read both orders' holds (accounts first, holds second: the one lock order of this class).
        try (PreparedStatement ps = conn.prepareStatement(firstRoundTrip(TRADE_READ_SQL[rows.size()]))) {
            final Params p = new Params(ps);
            p.str(trade.eventId());
            p.int64(trade.tradeId()).str(trade.eventId()).int32(trade.symbolId())
                    .int64(trade.buyOrderId()).int64(trade.sellOrderId())
                    .int64(trade.buyerAccountId()).int64(trade.sellerAccountId())
                    .int64(trade.price()).int64(qty).str(symbol.baseAsset()).str(symbol.quoteAsset());
            bindKeysTwice(p, rows);
            p.int64(trade.buyOrderId()).int64(trade.sellOrderId());
            final Results r = firstResults(ps);
            final boolean firstDelivery = r.updateCount() == 1;
            r.updateCount(); // account rows created
            readLockedRows(r.resultSet(), rows);
            if (!firstDelivery) {
                conn.rollback();
                requireSameTrade(conn, trade);
                return SettlementResult.DUPLICATE_IGNORED;
            }
            try (ResultSet rs = r.resultSet()) {
                while (rs.next()) {
                    holds.put(rs.getLong(1), new HoldRow(rs.getLong(2), rs.getString(3), rs.getBigDecimal(4)));
                }
            }
        }

        // Each side pays out of its own order's hold. Every order's ORDER_HOLD precedes its trades and covers
        // all it can spend, so a hold that is missing or too small means the event stream is wrong; settling
        // anyway would be paid out of the account's other orders' locked funds.
        requireHold(trade, "buy", trade.buyOrderId(), holds, buyerQuote, notional);
        requireHold(trade, "sell", trade.sellOrderId(), holds, sellerBase, qty);

        // Implied by the holds if the ledger is consistent (locked = sum of remaining holds); kept because it is
        // free, and because the CHECK constraints on accounts would otherwise report it without naming a cause.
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
        // The same cap the risk store applies to a trade's credits (apply_trade.lua status 3), so that the two stores
        // refuse the same trade instead of the ledger holding what Redis cannot (ADR 0018, third review L4).
        for (final Map.Entry<AccountAsset, Row> e : rows.entrySet()) {
            final Row row = e.getValue();
            final BigDecimal after = row.available.add(row.locked).add(BigDecimal.valueOf(row.availableDelta))
                    .add(BigDecimal.valueOf(row.lockedDelta));
            if (row.availableDelta > 0L && after.compareTo(MAX_ACCOUNT_BALANCE) > 0) {
                throw new AccountLimitExceededException("trade " + trade.tradeId() + " (" + trade.eventId()
                        + ") would take account " + e.getKey().accountId() + " " + e.getKey().asset() + " to "
                        + after + ", above the account limit " + MAX_ACCOUNT_BALANCE + ". Nothing was written.");
            }
        }

        // Round trip 2: one UPDATE per distinct account row, the four ledger legs, and both orders' unspent
        // holds shrink by exactly what this trade spent.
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
            r.updateCount(); // the four ledger legs
            if (r.updateCount() != 1 || r.updateCount() != 1) {
                throw new IllegalStateException("Expected to shrink both order holds of trade " + trade.tradeId());
            }
        }
        return SettlementResult.SETTLED;
    }

    private static void requireHold(final TradeExecutedMessage trade, final String side, final long orderId,
                                    final Map<Long, HoldRow> holds, final AccountAsset payer, final long spends) {
        final HoldRow hold = holds.get(orderId);
        final String what = "trade " + trade.tradeId() + " (" + trade.eventId() + "): " + side + " order " + orderId;
        if (hold == null) {
            throw new OrderHoldException(what + " has no hold; its ORDER_HOLD must be applied before its trades");
        }
        if (hold.accountId() != payer.accountId() || !hold.asset().equals(payer.asset())) {
            throw new OrderHoldException(what + " holds " + hold.accountId() + "/" + hold.asset()
                    + " but the trade spends " + payer.accountId() + "/" + payer.asset());
        }
        if (hold.remaining().compareTo(BigDecimal.valueOf(spends)) < 0) {
            throw new OrderHoldException(what + " has " + hold.remaining().toPlainString()
                    + " left in its hold but the trade spends " + spends);
        }
    }

    /**
     * Credits new funds to {@code available}. Returns {@code false} if {@code eventId} was already applied.
     *
     * @throws AccountLimitExceededException if the account's {@code available + locked} would exceed
     *                                       {@link AmountLimits#MAX_ACCOUNT_BALANCE}; the transaction is rolled
     *                                       back, so the event is not marked as processed
     */
    @Override
    public boolean deposit(final String eventId, final long accountId, final String asset, final long amount)
            throws SQLException {
        if (amount <= 0L) {
            throw new IllegalArgumentException("deposit amount must be positive: " + amount);
        }
        final String key = DEPOSIT_KEY_PREFIX + eventId;
        return withRetry(() -> inTransaction(conn -> {
            final Row row = markEventAndLockAccount(conn, key, "DEPOSIT", accountId, asset, eventId);
            if (row == null) {
                requireSameDeposit(conn, eventId, accountId, asset, amount);
                return false;
            }
            // The columns are NUMERIC(20,0) and would take more; Redis and every Java reader hold a balance in
            // 64 bits. Checked on the locked row, before the write.
            final BigDecimal after = row.available.add(row.locked).add(BigDecimal.valueOf(amount));
            if (after.compareTo(MAX_ACCOUNT_BALANCE) > 0) {
                throw new AccountLimitExceededException("deposit " + eventId + " of " + amount + " " + asset
                        + " to account " + accountId + " refused: available " + row.available + " + locked "
                        + row.locked + " + " + amount + " = " + after + " exceeds the account limit "
                        + MAX_ACCOUNT_BALANCE + ". Nothing was written.");
            }
            try (PreparedStatement ps = conn.prepareStatement(MOVE_ONE_BUCKET_SQL + "; " + INSERT_DEPOSIT_SQL)) {
                final Params p = new Params(ps);
                p.int64(amount).int64(0L).int64(accountId).str(asset);
                p.int64(accountId).str(asset).str("AVAILABLE").int64(amount).str("DEPOSIT");
                p.str(eventId).int64(accountId).str(asset).int64(amount);
                requireOneRow(new Results(ps).updateCount(), accountId, asset);
            }
            return true;
        }, key));
    }

    /**
     * The engine logged a new order holding {@code amount}: move it from available to locked and remember it
     * per order, in one transaction. Returns {@code false} if this event was already applied.
     *
     * @throws OrderHoldException if the order already has a hold placed by a different event
     */
    @Override
    public boolean placeHold(final String eventId, final long orderId, final long accountId, final String asset,
                             final long amount) throws SQLException {
        if (amount <= 0L) {
            throw new IllegalArgumentException("hold amount must be positive: " + amount);
        }
        return withRetry(() -> inTransaction(conn -> {
            final Row cur = markEventAndLockAccount(conn, eventId, "ORDER_HOLD", accountId, asset, null);
            if (cur == null) {
                requireSameHold(conn, eventId, orderId, accountId, asset, amount);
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
                p.int64(orderId).int64(accountId).str(asset).int64(amount).int64(amount);
                final Results r = new Results(ps);
                requireOneRow(r.updateCount(), accountId, asset);
                r.updateCount(); // ledger row: available
                r.updateCount(); // ledger row: locked
                if (r.updateCount() != 1) {
                    // A second hold event for an order that already has one: the funds just locked would belong
                    // to no hold row and nothing could ever release them. Throwing rolls everything back.
                    throw new OrderHoldException("order " + orderId + " already has a hold; event " + eventId
                            + " would lock funds a second time");
                }
            }
            return true;
        }, eventId));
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
            // Round trip 1: dedupe, lock the account row the hold names, then lock the hold row. The same order
            // as a settlement (accounts, then holds), so a release and a trade of the same order cannot deadlock
            // whatever thread or stream they arrive on.
            try (PreparedStatement ps = conn.prepareStatement(firstRoundTrip(RELEASE_READ_SQL))) {
                new Params(ps).str(eventId).str("ORDER_RELEASE").int64(orderId).int64(orderId);
                final Results r = firstResults(ps);
                final boolean firstDelivery = r.updateCount() == 1;
                if (!firstDelivery) {
                    conn.rollback();
                    return 0L;
                }
                final boolean accountLocked;
                try (ResultSet rs = r.resultSet()) {
                    accountLocked = rs.next();
                    if (accountLocked) {
                        cur.available = rs.getBigDecimal(1);
                        cur.locked = rs.getBigDecimal(2);
                    }
                }
                try (ResultSet rs = r.resultSet()) {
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
                if (!accountLocked) {
                    // The hold row appeared between the two statements, or its account row is gone. Neither
                    // happens on an ordered stream; nothing has been changed, so failing is safe.
                    throw new IllegalStateException("Account row of hold " + orderId + " (" + accountId + "/" + asset
                            + ") was not locked");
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
        }, eventId));
    }

    /**
     * Round trip 1 of every single-account move: dedupe on the event id, create the account row if missing,
     * lock and read it. Returns {@code null} (after rolling back) if the event was already applied.
     */
    private Row markEventAndLockAccount(final Connection conn, final String eventId, final String type,
                                               final long accountId, final String asset,
                                               final String legacyDepositId) throws SQLException {
        final TreeMap<AccountAsset, Row> rows = new TreeMap<>();
        rows.put(new AccountAsset(accountId, asset), new Row());
        final boolean deposit = legacyDepositId != null;
        try (PreparedStatement ps = conn.prepareStatement(firstRoundTrip(
                deposit ? MARK_DEPOSIT_ENSURE_AND_LOCK_SQL : MARK_ENSURE_AND_LOCK_ONE_SQL))) {
            final Params p = deposit ? new Params(ps).str(eventId).str(legacyDepositId) : new Params(ps).str(eventId).str(type);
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

    /**
     * A trade whose event id was applied before must be that same trade. The engine's outputs are deterministic,
     * so a redelivery or a replay always is; anything else is a trade id used twice (an engine numbering a
     * symbol's trades from 1 again), which must stop the consumer instead of being skipped as a duplicate.
     */
    private static void requireSameTrade(final Connection conn, final TradeExecutedMessage t) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(STORED_TRADE_SQL)) {
            ps.setString(1, t.eventId());
            try (ResultSet rs = ps.executeQuery()) {
                final String delivered = "trade " + t.tradeId() + " symbol " + t.symbolId() + " orders "
                        + t.buyOrderId() + "/" + t.sellOrderId() + " accounts " + t.buyerAccountId() + "/"
                        + t.sellerAccountId() + " " + t.quantity() + " @ " + t.price();
                if (!rs.next()) {
                    throw new LedgerEventMismatchException("event " + t.eventId() + " was applied before but the "
                            + "ledger has no trade under it; delivered: " + delivered);
                }
                final String stored = "trade " + rs.getLong(1) + " symbol " + rs.getInt(2) + " orders "
                        + rs.getLong(3) + "/" + rs.getLong(4) + " accounts " + rs.getLong(5) + "/" + rs.getLong(6)
                        + " " + rs.getBigDecimal(8).toPlainString() + " @ " + rs.getBigDecimal(7).toPlainString();
                if (!stored.equals(delivered)) {
                    throw new LedgerEventMismatchException("TRADE ID REUSED: event " + t.eventId() + " was applied "
                            + "before as [" + stored + "] and is now delivered as [" + delivered + "]. A replay "
                            + "carries the same trade; this is a different one under a used trade id (an engine "
                            + "numbering its trades from 1 again: a lost input log, or a retired symbol id configured "
                            + "again). Nothing was written. See runbook 6.12.");
                }
            }
        }
    }

    /** A hold event applied before must be the same hold: same order, account, asset and amount. */
    private static void requireSameHold(final Connection conn, final String eventId, final long orderId,
                                        final long accountId, final String asset, final long amount)
            throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(STORED_HOLD_SQL)) {
            ps.setLong(1, orderId);
            try (ResultSet rs = ps.executeQuery()) {
                final String delivered = accountId + "/" + asset + " " + amount;
                if (!rs.next()) {
                    throw new LedgerEventMismatchException("ORDER_HOLD " + eventId + " was applied before but order "
                            + orderId + " has no hold row; delivered: " + delivered);
                }
                final BigDecimal stored = rs.getBigDecimal(3); // null: a row from before the column existed
                if (rs.getLong(1) != accountId || !asset.equals(rs.getString(2))
                        || (stored != null && stored.compareTo(BigDecimal.valueOf(amount)) != 0)) {
                    throw new LedgerEventMismatchException("ORDER_HOLD " + eventId + " was applied before as "
                            + rs.getLong(1) + "/" + rs.getString(2) + " " + (stored == null ? "?" : stored.toPlainString())
                            + " and is now delivered as " + delivered + ": an order id used twice. Nothing was written.");
                }
            }
        }
    }

    /**
     * A deposit applied before must be the same deposit. A deposit recorded before the deposits table existed
     * has no row to compare with and is accepted as before.
     */
    private static void requireSameDeposit(final Connection conn, final String eventId, final long accountId,
                                           final String asset, final long amount) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(STORED_DEPOSIT_SQL)) {
            ps.setString(1, eventId);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next() && (rs.getLong(1) != accountId || !asset.equals(rs.getString(2))
                        || rs.getBigDecimal(3).compareTo(BigDecimal.valueOf(amount)) != 0)) {
                    throw new LedgerEventMismatchException("DEPOSIT EVENT ID REUSED: deposit " + eventId + " was "
                            + "applied as " + rs.getBigDecimal(3).toPlainString() + " " + rs.getString(2) + " to account "
                            + rs.getLong(1) + " and is now delivered as " + amount + " " + asset + " to account "
                            + accountId + ". The first deposit stands; this one is neither recorded nor credited to "
                            + "the risk store.");
                }
            }
        }
    }

    /**
     * Transactions retried after a serialization failure or deadlock, by this repository and the
     * {@link #deferringDurability()} ones made from it.
     */
    public long retryCount() {
        return counters.attempts().get() - counters.transactions().get();
    }

    private <T> T withRetry(final SerializableRetry.SqlSupplier<T> action) throws SQLException {
        counters.transactions().incrementAndGet();
        return SerializableRetry.runWithRetry(MAX_ATTEMPTS, BASE_BACKOFF_MILLIS, () -> {
            counters.attempts().incrementAndGet();
            return action.execute();
        });
    }

    /**
     * Runs {@code body} in one transaction: COMMIT when it returns, ROLLBACK when it throws. A body that
     * found nothing to do may roll back itself; the COMMIT that follows is then a no-op without a round trip.
     *
     * @param eventId the event this transaction applies, or {@code null} for the flush transaction (which is
     *                always synchronous). On a deferring repository the event joins the batch that the next
     *                {@link #flush()} has to vouch for, once its commit has returned.
     */
    private <T> T inTransaction(final TxBody<T> body, final String eventId) throws SQLException {
        return inTransaction(body, eventId == null ? List.of() : List.of(eventId));
    }

    /** {@link #inTransaction(TxBody, String)} for a transaction that applies several events. */
    private <T> T inTransaction(final TxBody<T> body, final List<String> eventIds) throws SQLException {
        try (Connection conn = dataSource.getConnection()) {
            conn.setAutoCommit(false);
            try {
                final T result = body.run(conn);
                conn.commit();
                if (deferDurability) {
                    eventIds.forEach(barrier::committed);
                }
                return result;
            } catch (final RuntimeException | SQLException e) {
                conn.rollback();
                throw e;
            }
        } catch (final SQLException e) {
            if (deferDurability && isConnectionError(e)) {
                barrier.connectionError(e);
            }
            throw e;
        }
    }

    /**
     * SQLSTATE class 08 (connection exception) and 57P (the server is shutting down, crashed, or not accepting
     * connections), or one of JDBC's connection exception types (the pool reports "no connection" that way).
     */
    private static boolean isConnectionError(final SQLException e) {
        final String state = e.getSQLState();
        return e instanceof java.sql.SQLTransientConnectionException
                || e instanceof java.sql.SQLNonTransientConnectionException
                || e instanceof java.sql.SQLRecoverableException
                || (state != null && (state.startsWith("08") || state.startsWith("57P")));
    }

    public List<ReconciliationWorker.DriftFinding> findAccountDrift() throws SQLException {
        try (Connection conn = dataSource.getConnection()) {
            return findAccountDrift(conn);
        }
    }

    /**
     * The full drift check with its own limits, for a scan that is allowed to take long: a statement timeout of
     * {@code statementTimeout} for this transaction only, and a socket timeout above it on this connection (the
     * pool restores both when the connection is returned).
     */
    public List<ReconciliationWorker.DriftFinding> findAccountDrift(final java.time.Duration statementTimeout)
            throws SQLException {
        try (Connection conn = dataSource.getConnection()) {
            final long ms = Math.max(1L, statementTimeout.toMillis());
            conn.setNetworkTimeout(Runnable::run, (int) Math.min(Integer.MAX_VALUE, ms + 30_000L));
            conn.setAutoCommit(false);
            try {
                try (java.sql.Statement st = conn.createStatement()) {
                    st.execute("SET LOCAL statement_timeout = " + ms);
                }
                return findAccountDrift(conn);
            } finally {
                conn.rollback();
                conn.setAutoCommit(true);
            }
        }
    }

    /**
     * Drift of the accounts changed in the last {@code lookbackSeconds} (at most {@code maxAccounts} of them): for
     * each, the sum of its ledger entries through the (account, asset) index. Bounded by the number of recently
     * touched accounts, not by the size of the ledger, so it can run every pass (third review M4).
     */
    public List<ReconciliationWorker.DriftFinding> findRecentAccountDrift(final long lookbackSeconds,
                                                                         final int maxAccounts) throws SQLException {
        try (Connection conn = dataSource.getConnection()) {
            return findRecentAccountDrift(conn, lookbackSeconds, maxAccounts);
        }
    }

    static List<ReconciliationWorker.DriftFinding> findRecentAccountDrift(final Connection conn,
                                                                          final long lookbackSeconds,
                                                                          final int maxAccounts) throws SQLException {
        final List<ReconciliationWorker.DriftFinding> findings = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(RECENT_DRIFT_SQL)) {
            ps.setDouble(1, lookbackSeconds);
            ps.setInt(2, maxAccounts);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    findings.add(new ReconciliationWorker.DriftFinding("ACCOUNT_DRIFT", "Account " + rs.getLong(1)
                            + " asset " + rs.getString(2), rs.getBigDecimal(4), rs.getBigDecimal(3)));
                }
            }
        }
        return findings;
    }

    /** {@link #findAccountDrift()} on a given connection (a test runs it inside a transaction it rolls back). */
    static List<ReconciliationWorker.DriftFinding> findAccountDrift(final Connection conn) throws SQLException {
        final List<ReconciliationWorker.DriftFinding> findings = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(RECONCILE_DRIFT_SQL);
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                final long accountId = rs.getLong("account_id");
                final String asset = rs.getString("asset");
                // NUMERIC sums: read exactly. getLong would throw on a total beyond 64 bits, and the pass that
                // exists to report a broken balance would fail instead of reporting it.
                final BigDecimal actual = rs.getBigDecimal("actual_total");
                final BigDecimal expected = rs.getBigDecimal("ledger_total");
                findings.add(new ReconciliationWorker.DriftFinding(
                        "ACCOUNT_DRIFT", "Account " + accountId + " asset " + asset, expected, actual));
            }
        }
        return findings;
    }

    /** A transaction's first round trip, with {@link #DEFER_SQL} in front on a deferring repository. */
    private String firstRoundTrip(final String sql) {
        return deferDurability ? deferSql + sql : sql;
    }

    /**
     * Executes a transaction's first round trip. On a deferring repository it first consumes the two results of
     * {@link #DEFER_SQL} and shows the server's incarnation to the barrier, which throws if the server is no
     * longer the one this batch began on: the transaction then rolls back without having applied anything.
     */
    private Results firstResults(final PreparedStatement ps) throws SQLException {
        final Results r = new Results(ps);
        if (deferDurability) {
            r.updateCount(); // SET LOCAL
            try (ResultSet rs = r.resultSet()) {
                rs.next();
                barrier.observe(rs.getString(1));
            }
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
