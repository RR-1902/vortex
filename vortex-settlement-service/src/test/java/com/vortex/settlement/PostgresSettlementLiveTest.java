package com.vortex.settlement;

import com.vortex.contracts.SymbolConfig;
import com.vortex.contracts.TradeExecutedMessage;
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

    /**
     * What the settlement consumer does for one matched pair of orders, on one thread: two holds, one trade,
     * two releases (the buy was held at 110 and filled at 100, so its release moves funds; the sell's is empty).
     */
    @Test
    void singleThreadedOrderLifecycleThroughput() throws SQLException {
        final long buyer = RUN + 70_001, seller = RUN + 70_002;
        final int pairs = 400;
        repo.deposit("lc-dep-u-" + buyer, buyer, "USD", 1_000_000L);
        repo.deposit("lc-dep-b-" + seller, seller, "BTC", 1_000_000L);
        final long start = System.nanoTime();
        for (int i = 0; i < pairs; i++) {
            final TradeExecutedMessage t = trade(RUN + 400_000L + i, buyer, seller, 100L, 1L);
            assertTrue(repo.placeHold("lc-hb-" + t.tradeId(), t.buyOrderId(), buyer, "USD", 110L));
            assertTrue(repo.placeHold("lc-hs-" + t.tradeId(), t.sellOrderId(), seller, "BTC", 1L));
            assertEquals(SettlementResult.SETTLED, repo.settleTrade(t, BTC_USD));
            assertEquals(10L, repo.releaseRemaining("lc-rb-" + t.tradeId(), t.buyOrderId()));
            assertEquals(0L, repo.releaseRemaining("lc-rs-" + t.tradeId(), t.sellOrderId()));
        }
        final double secs = (System.nanoTime() - start) / 1e9;
        System.out.printf("[LIVE postgres, pooled] order lifecycle, 1 thread: %d order pairs (%d ledger events) in "
                        + "%.2fs = %.0f events/s, %.0f orders/s%n",
                pairs, pairs * 5, secs, pairs * 5 / secs, pairs * 2 / secs);
        assertBalance(buyer, "USD", 1_000_000L - 100L * pairs, 0);
        assertBalance(buyer, "BTC", pairs, 0);
        assertBalance(seller, "USD", 100L * pairs, 0);
        assertBalance(seller, "BTC", 1_000_000L - pairs, 0);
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
