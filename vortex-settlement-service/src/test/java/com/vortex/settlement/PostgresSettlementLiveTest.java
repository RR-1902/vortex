package com.vortex.settlement;

import com.vortex.contracts.SymbolConfig;
import com.vortex.contracts.TradeExecutedMessage;
import com.vortex.settlement.DoubleEntryLedgerService.SettlementResult;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;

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
 * Needs {@code VORTEX_DB_USER} / {@code VORTEX_DB_PASSWORD} (from .env).
 */
class PostgresSettlementLiveTest {
    private static final SymbolConfig BTC_USD = new SymbolConfig(1, "BTC-USD", "BTC", "USD", 100L, 1L);
    private static PGSimpleDataSource ds;
    private static PostgresSettlementRepository repo;
    // Unique id space per run so reruns never collide with rows from earlier runs.
    private static final long RUN = System.currentTimeMillis() % 1_000_000L * 1_000L;

    @BeforeAll
    static void connect() {
        assumeTrue("1".equals(System.getenv("VORTEX_LIVE")), "live infra tests disabled");
        ds = new PGSimpleDataSource();
        ds.setUrl("jdbc:postgresql://127.0.0.1:5432/vortex");
        ds.setUser(System.getenv().getOrDefault("VORTEX_DB_USER", "vortex"));
        ds.setPassword(System.getenv("VORTEX_DB_PASSWORD"));
        repo = new PostgresSettlementRepository(ds);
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

    @Test
    void concurrentSettlementOnHotAccountsKeepsFundsConservedAndLedgerBalanced() throws Exception {
        final int accounts = 20, trades = 2_000, threads = 16;
        final long base = RUN + 100;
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
                final TradeExecutedMessage msg = trade(RUN + 10_000 + t, base + b, base + s, 100L, 1L);
                results.add(pool.submit(() -> repo.settleTrade(msg, BTC_USD)));
            }
            for (final Future<SettlementResult> f : results) {
                assertEquals(SettlementResult.SETTLED, f.get());
            }
            secs = (System.nanoTime() - start) / 1e9;
        } finally {
            pool.shutdownNow(); // never leave workers running into the next test
        }

        System.out.printf("[LIVE postgres] %d trades, %d threads, %d hot accounts: %.2fs, %.0f trades/s, "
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
