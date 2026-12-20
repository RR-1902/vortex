package com.vortex.settlement;

import com.vortex.contracts.SymbolConfig;
import com.vortex.contracts.TradeExecutedMessage;
import com.vortex.settlement.DoubleEntryLedgerService.InsufficientFundsException;
import com.vortex.settlement.DoubleEntryLedgerService.SettlementResult;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Runs against the real PostgreSQL from docker-compose. Skipped unless {@code VORTEX_LIVE=1}.
 * Needs {@code VORTEX_DB_USER} / {@code VORTEX_DB_PASSWORD} (from .env); {@code VORTEX_DB_URL} optional.
 */
class PostgresSettlementLiveTest {
    private static final SymbolConfig BTC_USD = new SymbolConfig(1, "BTC-USD", "BTC", "USD", 100L, 1L);
    private static HikariDataSource ds;
    private static PostgresSettlementRepository repo;
    // Unique id space per run so reruns never collide with rows from earlier runs.
    private static final long RUN = System.currentTimeMillis() % 1_000_000L * 1_000L;

    @BeforeAll
    static void connect() {
        assumeTrue("1".equals(System.getenv("VORTEX_LIVE")), "live infra tests disabled");
        // VORTEX_DB_URL lets the same test run from inside the Docker network (jdbc:postgresql://postgres:5432/vortex).
        ds = PostgresDataSources.pooled(
                System.getenv().getOrDefault("VORTEX_DB_URL", "jdbc:postgresql://127.0.0.1:5432/vortex"),
                System.getenv().getOrDefault("VORTEX_DB_USER", "vortex"), System.getenv("VORTEX_DB_PASSWORD"), 16);
        repo = new PostgresSettlementRepository(ds);
    }

    @AfterAll
    static void closePool() {
        if (ds != null) {
            ds.close();
        }
    }

    @Test
    void fullOrderLifecycleSettlesExactlyOnceWithZeroDrift() throws SQLException {
        final long buyer = RUN + 1, seller = RUN + 2;
        assertTrue(repo.deposit("dep-" + buyer, buyer, "USD", 1_000L));
        assertFalse(repo.deposit("dep-" + buyer, buyer, "USD", 1_000L), "redelivered deposit must be a no-op");
        repo.deposit("dep-" + seller, seller, "BTC", 10L);
        repo.lockFunds("lock-b-" + RUN, buyer, "USD", 1_000L);  // BUY 10 @ 100
        repo.lockFunds("lock-s-" + RUN, seller, "BTC", 10L);    // SELL 10 @ 99

        final TradeExecutedMessage trade = trade(RUN + 1, buyer, seller, 99L, 10L);
        assertEquals(SettlementResult.SETTLED, repo.settleTrade(trade, BTC_USD));
        assertEquals(SettlementResult.DUPLICATE_IGNORED, repo.settleTrade(trade, BTC_USD), "Kafka redelivery");
        repo.releaseFunds("release-b-" + RUN, buyer, "USD", 10L); // price improvement: 1000 - 990

        assertBalance(buyer, "USD", 10, 0);
        assertBalance(buyer, "BTC", 10, 0);
        assertBalance(seller, "USD", 990, 0);
        assertBalance(seller, "BTC", 0, 0);
        assertTrue(repo.findAccountDrift().isEmpty(), "drift: " + repo.findAccountDrift());
    }

    /** Worst case: 20 accounts, so most concurrent trades queue on the same rows. */
    @Test
    void concurrentSettlementOnHotAccountsKeepsFundsConservedAndLedgerBalanced() throws Exception {
        runConcurrentSettlement(20, RUN + 100, RUN + 10_000);
    }

    /** Wider spread: 200 accounts, so throughput is bounded by round trips more than by row locks. */
    @Test
    void concurrentSettlementOnManyAccountsKeepsFundsConservedAndLedgerBalanced() throws Exception {
        runConcurrentSettlement(200, RUN + 300, RUN + 20_000);
    }

    /**
     * Diagnostic: every thread settles between its own two accounts, so no two transactions ever want
     * the same row. Comparing 1 thread with 16 separates transport/DB capacity from row-lock contention.
     */
    @Test
    void contentionFreeSettlementScaling() throws Exception {
        for (final int threads : new int[]{1, 16}) {
            final int perThread = threads == 1 ? 300 : 150;
            final long base = RUN + 50_000L + threads * 100L;
            for (int t = 0; t < threads; t++) {
                final long buyer = base + t * 2L, seller = buyer + 1;
                repo.deposit("p-u-" + buyer, buyer, "USD", 1_000_000_000L);
                repo.lockFunds("p-lu-" + buyer, buyer, "USD", 1_000_000_000L);
                repo.deposit("p-b-" + seller, seller, "BTC", 1_000_000L);
                repo.lockFunds("p-lb-" + seller, seller, "BTC", 1_000_000L);
            }
            final ExecutorService pool = Executors.newFixedThreadPool(threads);
            final double secs;
            try {
                final List<Future<?>> done = new ArrayList<>();
                final long start = System.nanoTime();
                for (int t = 0; t < threads; t++) {
                    final long buyer = base + t * 2L, seller = buyer + 1;
                    final long idBase = RUN + 100_000L + threads * 10_000L + t * 1_000L;
                    done.add(pool.submit(() -> {
                        for (int i = 0; i < perThread; i++) {
                            assertEquals(SettlementResult.SETTLED,
                                    repo.settleTrade(trade(idBase + i, buyer, seller, 100L, 1L), BTC_USD));
                        }
                        return null;
                    }));
                }
                for (final Future<?> f : done) {
                    f.get();
                }
                secs = (System.nanoTime() - start) / 1e9;
            } finally {
                pool.shutdownNow();
            }
            final int n = threads * perThread;
            System.out.printf("[LIVE postgres, pooled] no contention, %2d threads: %d trades in %.2fs = %.0f "
                    + "trades/s, %.1f ms per settlement%n", threads, n, secs, n / secs, secs * 1000 / perThread);
        }
        assertTrue(repo.findAccountDrift().isEmpty(), "drift: " + repo.findAccountDrift());
    }

    /**
     * STP mode NONE lets one account trade with itself. Buyer and seller rows are then the same two rows; the
     * quote must move locked -> available and the base locked -> available, with the totals unchanged.
     */
    @Test
    void selfTradeMovesLockedToAvailableWithoutChangingTotals() throws SQLException {
        final long acct = RUN + 7;
        final long tradeId = RUN + 7;
        final TradeExecutedMessage trade = trade(tradeId, acct, acct, 99L, 10L);
        repo.deposit("self-dep-u-" + acct, acct, "USD", 1_000L);
        repo.deposit("self-dep-b-" + acct, acct, "BTC", 10L);
        assertTrue(repo.placeHold("self-hold-b-" + acct, trade.buyOrderId(), acct, "USD", 990L));  // BUY 10 @ 99
        assertTrue(repo.placeHold("self-hold-s-" + acct, trade.sellOrderId(), acct, "BTC", 10L));  // SELL 10 @ 99
        assertBalance(acct, "USD", 10, 990);
        assertBalance(acct, "BTC", 0, 10);

        assertEquals(SettlementResult.SETTLED, repo.settleTrade(trade, BTC_USD));
        assertEquals(SettlementResult.DUPLICATE_IGNORED, repo.settleTrade(trade, BTC_USD), "Kafka redelivery");

        assertBalance(acct, "USD", 1_000, 0);
        assertBalance(acct, "BTC", 10, 0);
        assertEquals(0L, remainingHold(trade.buyOrderId()), "buy order hold must be spent");
        assertEquals(0L, remainingHold(trade.sellOrderId()), "sell order hold must be spent");
        assertEquals(4L, tradeLedgerRows(tradeId), "a self-trade still writes four ledger legs");
        assertEquals(0, unbalancedTradeLegs(), "every trade's ledger legs must sum to 0 per asset");
        assertTrue(repo.findAccountDrift().isEmpty(), "drift: " + repo.findAccountDrift());
        assertEquals(0L, repo.releaseRemaining("self-rel-b-" + acct, trade.buyOrderId()));
        assertEquals(0L, repo.releaseRemaining("self-rel-s-" + acct, trade.sellOrderId()));
        assertBalance(acct, "USD", 1_000, 0);
        assertBalance(acct, "BTC", 10, 0);
    }

    /** The explicit check must fire before the CHECK constraint does, and leave the event unapplied for a retry. */
    @Test
    void tradeWithoutEnoughLockedFundsChangesNothingAndCanBeRetried() throws SQLException {
        final long buyer = RUN + 11, seller = RUN + 12;
        final TradeExecutedMessage trade = trade(RUN + 11, buyer, seller, 100L, 5L);
        repo.deposit("short-dep-u-" + buyer, buyer, "USD", 1_000L);
        repo.deposit("short-dep-b-" + seller, seller, "BTC", 5L);
        repo.placeHold("short-hold-b-" + buyer, trade.buyOrderId(), buyer, "USD", 400L); // 100 short of 500
        repo.placeHold("short-hold-s-" + seller, trade.sellOrderId(), seller, "BTC", 5L);

        assertThrows(InsufficientFundsException.class, () -> repo.settleTrade(trade, BTC_USD));
        assertBalance(buyer, "USD", 600, 400);
        assertBalance(seller, "BTC", 0, 5);
        assertEquals(0L, tradeLedgerRows(trade.tradeId()));
        assertEquals(400L, remainingHold(trade.buyOrderId()));

        // the event was not marked processed, so once the funds are there the same event settles
        repo.lockFunds("short-lock-b-" + buyer, buyer, "USD", 100L);
        assertEquals(SettlementResult.SETTLED, repo.settleTrade(trade, BTC_USD));
        assertBalance(buyer, "USD", 500, 0);
        assertBalance(buyer, "BTC", 5, 0);
        assertBalance(seller, "USD", 500, 0);
        assertBalance(seller, "BTC", 0, 0);
        assertTrue(repo.findAccountDrift().isEmpty(), "drift: " + repo.findAccountDrift());
    }

    /** A second event claiming an already-settled trade id is an upstream bug: it must fail, not settle twice. */
    @Test
    void differentEventReusingASettledTradeIdFailsAndChangesNothing() throws SQLException {
        final long buyer = RUN + 21, seller = RUN + 22;
        final TradeExecutedMessage trade = trade(RUN + 21, buyer, seller, 100L, 1L);
        repo.deposit("reuse-dep-u-" + buyer, buyer, "USD", 200L);
        repo.deposit("reuse-dep-b-" + seller, seller, "BTC", 2L);
        repo.lockFunds("reuse-lock-u-" + buyer, buyer, "USD", 200L);
        repo.lockFunds("reuse-lock-b-" + seller, seller, "BTC", 2L);
        assertEquals(SettlementResult.SETTLED, repo.settleTrade(trade, BTC_USD));

        final TradeExecutedMessage sameTradeIdNewEvent = new TradeExecutedMessage("live-trade-reuse-" + trade.tradeId(),
                trade.tradeId(), trade.symbolId(), trade.buyOrderId(), trade.sellOrderId(), buyer, seller,
                trade.makerOrderId(), trade.takerOrderId(), 100L, 1L, "BUY", System.nanoTime(), trade.sequence());
        final SQLException e = assertThrows(SQLException.class, () -> repo.settleTrade(sameTradeIdNewEvent, BTC_USD));
        assertEquals("23505", e.getSQLState(), "unique violation on trades.trade_id");
        assertBalance(buyer, "USD", 0, 100);
        assertBalance(seller, "BTC", 0, 1);
        assertEquals(4L, tradeLedgerRows(trade.tradeId()));
        assertEquals(0L, queryLong("SELECT COUNT(*) FROM processed_events WHERE event_id = '"
                + sameTradeIdNewEvent.eventId() + "'"), "the failed event must not be marked processed");
    }

    @Test
    void depositRejectsNonPositiveAmounts() {
        assertThrows(IllegalArgumentException.class, () -> repo.deposit("neg-" + RUN, RUN + 31, "USD", -5L));
        assertThrows(IllegalArgumentException.class, () -> repo.deposit("zero-" + RUN, RUN + 31, "USD", 0L));
    }

    /**
     * Diagnostic for "should a poll batch share one connection?": the cost of borrowing a pooled connection
     * and returning it, with no statement in between.
     */
    @Test
    void pooledConnectionBorrowCost() throws SQLException {
        final int n = 20_000;
        final long start = System.nanoTime();
        for (int i = 0; i < n; i++) {
            try (Connection c = ds.getConnection()) {
                c.setAutoCommit(false);
            }
        }
        System.out.printf("[LIVE postgres, pooled] borrow + return of a pooled connection: %.2f us each (%d cycles)%n",
                (System.nanoTime() - start) / 1e3 / n, n);

        final int queries = 3_000;
        try (Connection c = ds.getConnection(); PreparedStatement ps = c.prepareStatement("SELECT 1")) {
            final long t0 = System.nanoTime();
            for (int i = 0; i < queries; i++) {
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                }
            }
            System.out.printf("[LIVE postgres, pooled] one round trip (SELECT 1): %.2f ms each (%d queries)%n",
                    (System.nanoTime() - t0) / 1e6 / queries, queries);
        }
    }

    /**
     * What the settlement consumer does for one matched pair of orders, on one thread: two holds, one trade,
     * two releases (the buy was held at 110 and filled at 100, so its release moves funds; the sell's is empty).
     * Once with a disk flush per event, as every caller got before ADR 0014, and once the way the consumer now
     * runs: deferred commits and one flush per 500 events (a full poll batch).
     */
    @Test
    void singleThreadedOrderLifecycleThroughput() throws SQLException {
        runOrderLifecycle(repo, "flush per event", 1, RUN + 70_001, RUN + 400_000L, 400);
        runOrderLifecycle(repo.deferringDurability(), "flush per 500 events", 500, RUN + 70_011, RUN + 410_000L, 2_000);
    }

    private void runOrderLifecycle(final PostgresSettlementRepository ledger, final String label, final int flushEvery,
                                   final long buyer, final long tradeIdBase, final int pairs) throws SQLException {
        final long seller = buyer + 1;
        repo.deposit("lc-dep-u-" + buyer, buyer, "USD", 1_000_000L);
        repo.deposit("lc-dep-b-" + seller, seller, "BTC", 1_000_000L);
        final long start = System.nanoTime();
        for (int i = 0; i < pairs; i++) {
            final TradeExecutedMessage t = trade(tradeIdBase + i, buyer, seller, 100L, 1L);
            assertTrue(ledger.placeHold("lc-hb-" + t.tradeId(), t.buyOrderId(), buyer, "USD", 110L));
            assertTrue(ledger.placeHold("lc-hs-" + t.tradeId(), t.sellOrderId(), seller, "BTC", 1L));
            assertEquals(SettlementResult.SETTLED, ledger.settleTrade(t, BTC_USD));
            assertEquals(10L, ledger.releaseRemaining("lc-rb-" + t.tradeId(), t.buyOrderId()));
            assertEquals(0L, ledger.releaseRemaining("lc-rs-" + t.tradeId(), t.sellOrderId()));
            if ((i + 1) * 5 % flushEvery == 0) {
                ledger.flush();
            }
        }
        ledger.flush();
        final double secs = (System.nanoTime() - start) / 1e9;
        System.out.printf("[LIVE postgres, pooled] order lifecycle, 1 thread, %s: %d order pairs (%d ledger events) "
                        + "in %.2fs = %.0f events/s, %.0f orders/s%n",
                label, pairs, pairs * 5, secs, pairs * 5 / secs, pairs * 2 / secs);
        assertBalance(buyer, "USD", 1_000_000L - 100L * pairs, 0);
        assertBalance(buyer, "BTC", pairs, 0);
        assertBalance(seller, "USD", 100L * pairs, 0);
        assertBalance(seller, "BTC", 1_000_000L - pairs, 0);
        assertTrue(repo.findAccountDrift().isEmpty(), "drift: " + repo.findAccountDrift());
    }

    /**
     * Deferred commits behave like normal ones (idempotent, visible at once), and {@code flush()} puts them on
     * disk: afterwards PostgreSQL's flushed WAL position is at or past where the WAL ended after the last one.
     */
    @Test
    void deferredCommitsAreIdempotentVisibleAndOnDiskAfterFlush() throws SQLException {
        final PostgresSettlementRepository deferred = repo.deferringDurability();
        final long buyer = RUN + 41, seller = RUN + 42;
        final TradeExecutedMessage trade = trade(RUN + 41, buyer, seller, 100L, 2L);
        repo.deposit("def-dep-u-" + buyer, buyer, "USD", 500L);
        repo.deposit("def-dep-b-" + seller, seller, "BTC", 2L);

        assertTrue(deferred.placeHold("def-hold-b-" + buyer, trade.buyOrderId(), buyer, "USD", 220L));
        assertFalse(deferred.placeHold("def-hold-b-" + buyer, trade.buyOrderId(), buyer, "USD", 220L), "redelivery");
        assertTrue(deferred.placeHold("def-hold-s-" + seller, trade.sellOrderId(), seller, "BTC", 2L));
        assertEquals(SettlementResult.SETTLED, deferred.settleTrade(trade, BTC_USD));
        assertEquals(SettlementResult.DUPLICATE_IGNORED, deferred.settleTrade(trade, BTC_USD), "redelivery");
        assertEquals(20L, deferred.releaseRemaining("def-rel-b-" + buyer, trade.buyOrderId()));
        assertEquals(0L, deferred.releaseRemaining("def-rel-b-" + buyer, trade.buyOrderId()), "redelivery");
        assertEquals(0L, deferred.releaseRemaining("def-rel-s-" + seller, trade.sellOrderId()));
        final String walEndAfterLastCommit = queryString("SELECT pg_current_wal_insert_lsn()::text");

        // visible to other connections before the flush
        assertBalance(buyer, "USD", 300, 0);
        assertBalance(buyer, "BTC", 2, 0);
        assertBalance(seller, "USD", 200, 0);
        assertBalance(seller, "BTC", 0, 0);

        deferred.flush();
        assertEquals("true", queryString("SELECT (pg_current_wal_flush_lsn() >= '" + walEndAfterLastCommit
                + "'::pg_lsn)::text"), "WAL must be flushed past the deferred commits");
        assertEquals("on", queryString("SHOW synchronous_commit"), "SET LOCAL must not leak into the pool");
        assertTrue(repo.findAccountDrift().isEmpty(), "drift: " + repo.findAccountDrift());
    }

    private void runConcurrentSettlement(final int accounts, final long base, final long tradeIdBase)
            throws Exception {
        final int trades = 2_000, threads = 16;
        for (int i = 0; i < accounts; i++) {
            final long acct = base + i;
            repo.deposit("cdep-u-" + acct, acct, "USD", 10_000_000L);
            repo.deposit("cdep-b-" + acct, acct, "BTC", 100_000L);
            repo.lockFunds("clock-u-" + acct, acct, "USD", 10_000_000L);
            repo.lockFunds("clock-b-" + acct, acct, "BTC", 100_000L);
        }
        final long usdBefore = sumAsset(base, accounts, "USD"), btcBefore = sumAsset(base, accounts, "BTC");

        final long retriesBefore = repo.retryCount();
        final ExecutorService pool = Executors.newFixedThreadPool(threads);
        final double secs;
        try {
            final List<Future<SettlementResult>> results = new ArrayList<>();
            final long start = System.nanoTime();
            for (int t = 0; t < trades; t++) {
                final int b = ThreadLocalRandom.current().nextInt(accounts);
                final int s = (b + 1 + ThreadLocalRandom.current().nextInt(accounts - 1)) % accounts;
                final TradeExecutedMessage msg = trade(tradeIdBase + t, base + b, base + s, 100L, 1L);
                results.add(pool.submit(() -> repo.settleTrade(msg, BTC_USD)));
            }
            for (final Future<SettlementResult> f : results) {
                assertEquals(SettlementResult.SETTLED, f.get());
            }
            secs = (System.nanoTime() - start) / 1e9;
        } finally {
            pool.shutdownNow(); // never leave workers running into the next test
        }

        System.out.printf("[LIVE postgres, pooled] %d trades, %d threads, %d accounts: %.2fs, %.0f trades/s, "
                        + "%d serialization/deadlock retries%n",
                trades, threads, accounts, secs, trades / secs, repo.retryCount() - retriesBefore);

        assertEquals(usdBefore, sumAsset(base, accounts, "USD"), "USD created or destroyed");
        assertEquals(btcBefore, sumAsset(base, accounts, "BTC"), "BTC created or destroyed");
        assertEquals(0, unbalancedTradeLegs(), "every trade's ledger legs must sum to 0 per asset");
        assertTrue(repo.findAccountDrift().isEmpty(), "drift: " + repo.findAccountDrift());
    }

    private static TradeExecutedMessage trade(final long tradeId, final long buyer, final long seller,
                                              final long price, final long qty) {
        return new TradeExecutedMessage("live-trade-" + tradeId, tradeId, BTC_USD.symbolId(), tradeId * 2,
                tradeId * 2 + 1, buyer, seller, tradeId * 2 + 1, tradeId * 2, price, qty, "BUY",
                System.nanoTime(), tradeId);
    }

    private static void assertBalance(final long acct, final String asset, final long available, final long locked)
            throws SQLException {
        try (Connection c = ds.getConnection();
             PreparedStatement ps = c.prepareStatement(
                     "SELECT available, locked FROM accounts WHERE account_id = ? AND asset = ?")) {
            ps.setLong(1, acct);
            ps.setString(2, asset);
            try (ResultSet rs = ps.executeQuery()) {
                assertTrue(rs.next(), "missing account " + acct + "/" + asset);
                assertEquals(available, rs.getLong(1), acct + " " + asset + " available");
                assertEquals(locked, rs.getLong(2), acct + " " + asset + " locked");
            }
        }
    }

    private static long sumAsset(final long base, final int n, final String asset) throws SQLException {
        try (Connection c = ds.getConnection();
             PreparedStatement ps = c.prepareStatement("SELECT COALESCE(SUM(available + locked), 0) FROM accounts "
                     + "WHERE account_id BETWEEN ? AND ? AND asset = ?")) {
            ps.setLong(1, base);
            ps.setLong(2, base + n - 1);
            ps.setString(3, asset);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getLong(1);
            }
        }
    }

    private static long remainingHold(final long orderId) throws SQLException {
        return queryLong("SELECT remaining FROM order_holds WHERE order_id = " + orderId);
    }

    private static long tradeLedgerRows(final long tradeId) throws SQLException {
        return queryLong("SELECT COUNT(*) FROM ledger_entries WHERE trade_id = " + tradeId);
    }

    private static String queryString(final String sql) throws SQLException {
        try (Connection c = ds.getConnection();
             PreparedStatement ps = c.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            assertTrue(rs.next(), "no row for: " + sql);
            return rs.getString(1);
        }
    }

    private static long queryLong(final String sql) throws SQLException {
        try (Connection c = ds.getConnection();
             PreparedStatement ps = c.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            assertTrue(rs.next(), "no row for: " + sql);
            return rs.getLong(1);
        }
    }

    private static long unbalancedTradeLegs() throws SQLException {
        try (Connection c = ds.getConnection();
             PreparedStatement ps = c.prepareStatement("SELECT COUNT(*) FROM (SELECT trade_id, asset FROM ledger_entries "
                     + "WHERE trade_id IS NOT NULL GROUP BY trade_id, asset HAVING SUM(delta) <> 0) x");
             ResultSet rs = ps.executeQuery()) {
            rs.next();
            return rs.getLong(1);
        }
    }
}
