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
        applySchema(); // re-runnable; the database may predate tables and columns this version needs
    }

    private static void applySchema() {
        try (java.io.InputStream in = PostgresSettlementRepository.class.getResourceAsStream("/schema.sql");
             Connection c = ds.getConnection(); java.sql.Statement st = c.createStatement()) {
            final String sql = new String(in.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
            for (final String stmt : sql.replaceAll("(?m)--.*$", "").split(";")) {
                if (!stmt.isBlank()) {
                    st.execute(stmt);
                }
            }
        } catch (final java.io.IOException | SQLException e) {
            throw new IllegalStateException("could not apply schema.sql", e);
        }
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
        final TradeExecutedMessage trade = trade(RUN + 1, buyer, seller, 99L, 10L);
        assertTrue(repo.placeHold("hold-b-" + RUN, trade.buyOrderId(), buyer, "USD", 1_000L)); // BUY 10 @ 100
        assertTrue(repo.placeHold("hold-s-" + RUN, trade.sellOrderId(), seller, "BTC", 10L));  // SELL 10 @ 99

        assertEquals(SettlementResult.SETTLED, repo.settleTrade(trade, BTC_USD));
        assertEquals(SettlementResult.DUPLICATE_IGNORED, repo.settleTrade(trade, BTC_USD), "Kafka redelivery");
        // price improvement: 1000 held, 990 spent
        assertEquals(10L, repo.releaseRemaining("release-b-" + RUN, trade.buyOrderId()));
        assertEquals(0L, repo.releaseRemaining("release-b-" + RUN, trade.buyOrderId()), "redelivered release");
        assertEquals(0L, repo.releaseRemaining("release-s-" + RUN, trade.sellOrderId()), "fully spent");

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
                repo.placeHold("p-hu-" + buyer, standingBuyOrder(buyer), buyer, "USD", 1_000_000_000L);
                repo.deposit("p-b-" + seller, seller, "BTC", 1_000_000L);
                repo.placeHold("p-hb-" + seller, standingSellOrder(seller), seller, "BTC", 1_000_000L);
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
                                    repo.settleTrade(tradeOfStandingOrders(idBase + i, buyer, seller), BTC_USD));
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

    /** A second event claiming an already-settled trade id is an upstream bug: it must fail, not settle twice. */
    @Test
    void differentEventReusingASettledTradeIdFailsAndChangesNothing() throws SQLException {
        final long buyer = RUN + 21, seller = RUN + 22;
        final TradeExecutedMessage trade = trade(RUN + 21, buyer, seller, 100L, 1L);
        repo.deposit("reuse-dep-u-" + buyer, buyer, "USD", 200L);
        repo.deposit("reuse-dep-b-" + seller, seller, "BTC", 2L);
        repo.placeHold("reuse-hold-u-" + buyer, trade.buyOrderId(), buyer, "USD", 200L);
        repo.placeHold("reuse-hold-b-" + seller, trade.sellOrderId(), seller, "BTC", 2L);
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

    /**
     * The account-level check alone is not enough: the buyer has 1,000 locked, all of it for a different order.
     * Settling a trade for an order that never placed a hold would be paid out of that other order's funds.
     */
    @Test
    void aTradeForAnOrderWithoutAHoldIsRefusedInsteadOfSpendingAnotherOrdersFunds() throws SQLException {
        final long buyer = RUN + 51, seller = RUN + 52;
        final TradeExecutedMessage trade = trade(RUN + 51, buyer, seller, 100L, 5L);
        final long otherOrder = (RUN + 53) * 2;
        repo.deposit("nohold-dep-u-" + buyer, buyer, "USD", 1_000L);
        repo.deposit("nohold-dep-b-" + seller, seller, "BTC", 5L);
        repo.placeHold("nohold-other-" + buyer, otherOrder, buyer, "USD", 1_000L);
        repo.placeHold("nohold-s-" + seller, trade.sellOrderId(), seller, "BTC", 5L);

        final OrderHoldException e = assertThrows(OrderHoldException.class, () -> repo.settleTrade(trade, BTC_USD));
        assertTrue(e.getMessage().contains("has no hold"), e.getMessage());
        assertBalance(buyer, "USD", 0, 1_000);
        assertBalance(seller, "BTC", 0, 5);
        assertEquals(1_000L, remainingHold(otherOrder), "the other order's hold is untouched");
        assertEquals(5L, remainingHold(trade.sellOrderId()));
        assertEquals(0L, tradeLedgerRows(trade.tradeId()));
        assertEquals(0L, queryLong("SELECT COUNT(*) FROM processed_events WHERE event_id = '" + trade.eventId() + "'"));

        // The event was not marked processed. Once the order's own hold exists, the same event settles, out of
        // that hold and nothing else.
        repo.deposit("nohold-dep-u2-" + buyer, buyer, "USD", 600L);
        assertTrue(repo.placeHold("nohold-own-" + buyer, trade.buyOrderId(), buyer, "USD", 600L));
        assertEquals(SettlementResult.SETTLED, repo.settleTrade(trade, BTC_USD));
        assertBalance(buyer, "USD", 0, 1_100);
        assertBalance(buyer, "BTC", 5, 0);
        assertBalance(seller, "USD", 500, 0);
        assertEquals(100L, remainingHold(trade.buyOrderId()));
        assertEquals(1_000L, remainingHold(otherOrder));
        assertTrue(repo.findAccountDrift().isEmpty(), "drift: " + repo.findAccountDrift());
    }

    /** The hold must be the paying account's, in the asset the trade spends. */
    @Test
    void aTradeWhoseOrdersHoldBelongsToSomeoneElseOrAnotherAssetIsRefused() throws SQLException {
        final long buyer = RUN + 58, seller = RUN + 59, stranger = RUN + 60;
        final TradeExecutedMessage trade = trade(RUN + 58, buyer, seller, 100L, 5L);
        repo.deposit("wrong-dep-u-" + buyer, buyer, "USD", 500L);
        repo.deposit("wrong-dep-u-" + stranger, stranger, "USD", 500L);
        repo.deposit("wrong-dep-u-" + seller, seller, "USD", 5L);
        repo.deposit("wrong-dep-b-" + seller, seller, "BTC", 5L);
        repo.placeHold("wrong-b-" + buyer, trade.buyOrderId(), stranger, "USD", 500L); // the buy order's hold: a stranger's
        repo.placeHold("wrong-s-" + seller, trade.sellOrderId(), seller, "USD", 5L);    // the sell order's hold: wrong asset

        final OrderHoldException e = assertThrows(OrderHoldException.class, () -> repo.settleTrade(trade, BTC_USD));
        assertTrue(e.getMessage().contains("buy order"), e.getMessage());
        assertBalance(stranger, "USD", 0, 500);
        assertEquals(0L, tradeLedgerRows(trade.tradeId()));

        final TradeExecutedMessage sameOrderTwice = new TradeExecutedMessage("live-trade-twice-" + trade.tradeId(),
                trade.tradeId() + 1, 1, trade.buyOrderId(), trade.buyOrderId(), buyer, seller, trade.buyOrderId(),
                trade.buyOrderId(), 100L, 5L, "BUY", System.nanoTime(), 1L);
        assertThrows(OrderHoldException.class, () -> repo.settleTrade(sameOrderTwice, BTC_USD));
    }

    /**
     * H1 (third review): an engine that numbers a symbol's trades from 1 again produces event ids the ledger has
     * already applied, for different trades. Skipping them as duplicates marked orders filled while no money
     * moved. A redelivery of the same trade is still a no-op; a different trade under the same event id stops.
     */
    @Test
    void aTradeEventIdAppliedBeforeForADifferentTradeStopsInsteadOfBeingSkipped() throws SQLException {
        final long buyer = RUN + 900_101, seller = RUN + 900_102, other = RUN + 900_103;
        final TradeExecutedMessage trade = trade(RUN + 900_101, buyer, seller, 100L, 2L);
        repo.deposit("reg-dep-u-" + buyer, buyer, "USD", 1_000L);
        repo.deposit("reg-dep-b-" + seller, seller, "BTC", 5L);
        repo.placeHold("reg-hold-u-" + buyer, trade.buyOrderId(), buyer, "USD", 200L);
        repo.placeHold("reg-hold-b-" + seller, trade.sellOrderId(), seller, "BTC", 2L);
        assertEquals(SettlementResult.SETTLED, repo.settleTrade(trade, BTC_USD));
        assertEquals(SettlementResult.DUPLICATE_IGNORED, repo.settleTrade(trade, BTC_USD), "the same trade again");

        for (final TradeExecutedMessage reused : List.of(
                new TradeExecutedMessage(trade.eventId(), trade.tradeId(), trade.symbolId(), trade.buyOrderId() + 7,
                        trade.sellOrderId() + 7, other, seller, 0L, 0L, 100L, 2L, "BUY", System.nanoTime(), 1L),
                new TradeExecutedMessage(trade.eventId(), trade.tradeId(), trade.symbolId(), trade.buyOrderId(),
                        trade.sellOrderId(), buyer, seller, 0L, 0L, 101L, 2L, "BUY", System.nanoTime(), 1L),
                new TradeExecutedMessage(trade.eventId(), trade.tradeId(), trade.symbolId(), trade.buyOrderId(),
                        trade.sellOrderId(), buyer, seller, 0L, 0L, 100L, 1L, "BUY", System.nanoTime(), 1L))) {
            final LedgerEventMismatchException e = assertThrows(LedgerEventMismatchException.class,
                    () -> repo.settleTrade(reused, BTC_USD));
            assertTrue(e.getMessage().contains("TRADE ID REUSED"), e.getMessage());
        }
        assertBalance(buyer, "USD", 800, 0);
        assertBalance(seller, "BTC", 3, 0);
        assertEquals(4L, tradeLedgerRows(trade.tradeId()), "nothing was written by the refused deliveries");
    }

    /** The same for an ORDER_HOLD: a redelivery is a no-op, another hold under the same event id stops. */
    @Test
    void aHoldEventAppliedBeforeForADifferentHoldStops() throws SQLException {
        final long acct = RUN + 900_104, order = (RUN + 900_104) * 2;
        repo.deposit("regh-dep-" + acct, acct, "USD", 1_000L);
        assertTrue(repo.placeHold("regh-" + acct, order, acct, "USD", 300L));
        assertFalse(repo.placeHold("regh-" + acct, order, acct, "USD", 300L));
        assertThrows(LedgerEventMismatchException.class, () -> repo.placeHold("regh-" + acct, order, acct, "USD", 301L));
        assertThrows(LedgerEventMismatchException.class, () -> repo.placeHold("regh-" + acct, order, acct, "BTC", 300L));
        assertThrows(LedgerEventMismatchException.class,
                () -> repo.placeHold("regh-" + acct, order, acct + 1, "USD", 300L));
        assertBalance(acct, "USD", 700, 300);
    }

    /**
     * M1 (third review): a deposit's ledger key is {@code deposit:<eventId>}, so a deposit cannot share a key with
     * an engine event; and a redelivered deposit id with different content stops instead of being credited.
     */
    @Test
    void depositIdsAreNamespacedAndARedeliveryIsComparedWithTheFirst() throws SQLException {
        final long buyer = RUN + 900_105, seller = RUN + 900_106;
        final TradeExecutedMessage trade = trade(RUN + 900_105, buyer, seller, 100L, 1L);
        repo.deposit("ns-dep-u-" + buyer, buyer, "USD", 100L);
        repo.deposit("ns-dep-b-" + seller, seller, "BTC", 1L);
        repo.placeHold("ns-hold-u-" + buyer, trade.buyOrderId(), buyer, "USD", 100L);
        repo.placeHold("ns-hold-b-" + seller, trade.sellOrderId(), seller, "BTC", 1L);
        // A deposit whose id is an engine event id: before, the ledger skipped it as already processed (or, sent
        // first, made the ledger skip the real trade later). Now both apply.
        assertTrue(repo.deposit(trade.eventId(), buyer, "USD", 50L));
        assertEquals(SettlementResult.SETTLED, repo.settleTrade(trade, BTC_USD));
        assertBalance(buyer, "USD", 50, 0);
        assertEquals(1L, queryLong("SELECT COUNT(*) FROM processed_events WHERE event_id = 'deposit:"
                + trade.eventId() + "'"));

        assertFalse(repo.deposit(trade.eventId(), buyer, "USD", 50L), "the same deposit again is a no-op");
        final LedgerEventMismatchException e = assertThrows(LedgerEventMismatchException.class,
                () -> repo.deposit(trade.eventId(), buyer, "USD", 51L));
        assertTrue(e.getMessage().contains("DEPOSIT EVENT ID REUSED"), e.getMessage());
        assertThrows(LedgerEventMismatchException.class, () -> repo.deposit(trade.eventId(), seller, "USD", 50L));
        assertBalance(buyer, "USD", 50, 0);

        // A deposit applied before the namespace existed (bare key) is still recognised as applied.
        final long legacy = RUN + 900_107;
        execute("INSERT INTO processed_events (event_id, event_type) VALUES ('legacy-dep-" + legacy + "', 'DEPOSIT')");
        assertFalse(repo.deposit("legacy-dep-" + legacy, legacy, "USD", 10L), "applied before, under the bare key");
    }

    /** L4 (third review): the ledger refuses a trade credit beyond the account limit, as the risk store does. */
    @Test
    void aTradeThatWouldTakeAnAccountAboveTheLimitIsRefusedAndWritesNothing() throws SQLException {
        final long max = com.vortex.contracts.AmountLimits.MAX_ACCOUNT_BALANCE;
        final long buyer = RUN + 900_108, seller = RUN + 900_109;
        final TradeExecutedMessage trade = trade(RUN + 900_108, buyer, seller, 100L, 1L);
        repo.deposit("cap-dep-u-" + buyer, buyer, "USD", 100L);
        repo.deposit("cap-dep-b-" + seller, seller, "BTC", 1L);
        repo.deposit("cap-dep-s-" + seller, seller, "USD", max - 50L); // the seller's USD cannot take 100 more
        repo.placeHold("cap-hold-u-" + buyer, trade.buyOrderId(), buyer, "USD", 100L);
        repo.placeHold("cap-hold-b-" + seller, trade.sellOrderId(), seller, "BTC", 1L);
        final AccountLimitExceededException e = assertThrows(AccountLimitExceededException.class,
                () -> repo.settleTrade(trade, BTC_USD));
        assertTrue(e.getMessage().contains("above the account limit"), e.getMessage());
        assertBalance(buyer, "USD", 0, 100);
        assertBalance(seller, "USD", max - 50L, 0);
        assertEquals(0L, tradeLedgerRows(trade.tradeId()));
    }

    /** A second ORDER_HOLD for an order that has one would lock funds no hold row accounts for. */
    @Test
    void aSecondHoldEventForTheSameOrderIsRefusedAndLocksNothing() throws SQLException {
        final long acct = RUN + 63, order = (RUN + 63) * 2;
        repo.deposit("twice-dep-" + acct, acct, "USD", 1_000L);
        assertTrue(repo.placeHold("twice-1-" + acct, order, acct, "USD", 300L));
        assertFalse(repo.placeHold("twice-1-" + acct, order, acct, "USD", 300L), "the same event again is a no-op");
        assertThrows(OrderHoldException.class, () -> repo.placeHold("twice-2-" + acct, order, acct, "USD", 300L));
        assertBalance(acct, "USD", 700, 300);
        assertEquals(300L, repo.releaseRemaining("twice-rel-" + acct, order));
        assertBalance(acct, "USD", 1_000, 0);
    }

    /** A hold of 400 cannot pay for a trade of 500, even though the account has 1,000 locked in total. */
    @Test
    void aTradeLargerThanItsOrdersRemainingHoldIsRefusedInsteadOfClamped() throws SQLException {
        final long buyer = RUN + 55, seller = RUN + 56;
        final TradeExecutedMessage trade = trade(RUN + 55, buyer, seller, 100L, 5L);
        final long otherOrder = (RUN + 57) * 2;
        repo.deposit("clamp-dep-u-" + buyer, buyer, "USD", 1_000L);
        repo.deposit("clamp-dep-b-" + seller, seller, "BTC", 5L);
        repo.placeHold("clamp-own-" + buyer, trade.buyOrderId(), buyer, "USD", 400L);
        repo.placeHold("clamp-other-" + buyer, otherOrder, buyer, "USD", 600L);
        repo.placeHold("clamp-s-" + seller, trade.sellOrderId(), seller, "BTC", 5L);

        final OrderHoldException e = assertThrows(OrderHoldException.class, () -> repo.settleTrade(trade, BTC_USD));
        assertTrue(e.getMessage().contains("400 left"), e.getMessage());
        assertBalance(buyer, "USD", 0, 1_000);
        assertEquals(400L, remainingHold(trade.buyOrderId()));
        assertEquals(600L, remainingHold(otherOrder));
        assertEquals(0L, tradeLedgerRows(trade.tradeId()));
    }

    /**
     * What a PostgreSQL crash between a deferred commit and the flush leaves behind: the commit is gone. The
     * test takes away the event's row by hand (and puts it back), since the shared server cannot be crashed.
     */
    @Test
    void flushRefusesABatchWhoseEffectsAreNoLongerInTheDatabase() throws SQLException {
        final PostgresSettlementRepository deferred = repo.deferringDurability();
        final long acct = RUN + 61, order = (RUN + 61) * 2;
        final String event = "lost-hold-" + acct;
        repo.deposit("lost-dep-" + acct, acct, "USD", 100L);
        assertTrue(deferred.placeHold(event, order, acct, "USD", 100L));
        execute("DELETE FROM processed_events WHERE event_id = '" + event + "'");
        try {
            final SQLException e = assertThrows(SQLException.class, deferred::flush);
            assertTrue(e.getMessage().contains("1 of the 1 events"), e.getMessage());
            assertThrows(SQLException.class, deferred::flush, "a failed barrier stays failed");
            assertThrows(SQLException.class,
                    () -> deferred.releaseRemaining("lost-rel-" + acct, order), "and applies nothing more");
            assertEquals(100L, remainingHold(order));
        } finally {
            execute("INSERT INTO processed_events (event_id, event_type) VALUES ('" + event + "', 'ORDER_HOLD') "
                    + "ON CONFLICT DO NOTHING");
        }
    }

    /**
     * The glue between the repository and the barrier, live: with an incarnation expression that differs from
     * one transaction to the next (the clock), the second deferred transaction and the flush both see "another
     * server" and refuse. The real expression, the postmaster start time, cannot be made to change here.
     */
    @Test
    void flushRefusesABatchThatSpansTwoServerIncarnations() throws SQLException {
        final long acct = RUN + 65, order = (RUN + 65) * 2;
        repo.deposit("inc-dep-" + acct, acct, "USD", 100L);

        final PostgresSettlementRepository changing = repo.deferringDurability("clock_timestamp()::text");
        assertTrue(changing.placeHold("inc-hold-" + acct, order, acct, "USD", 60L));
        final SQLException atFlush = assertThrows(SQLException.class, changing::flush);
        assertTrue(atFlush.getMessage().contains("restarted"), atFlush.getMessage());

        final PostgresSettlementRepository changing2 = repo.deferringDurability("clock_timestamp()::text");
        assertFalse(changing2.placeHold("inc-hold-" + acct, order, acct, "USD", 60L), "already applied: a no-op");
        final SQLException atNextEvent = assertThrows(SQLException.class,
                () -> changing2.releaseRemaining("inc-rel-" + acct, order));
        assertTrue(atNextEvent.getMessage().contains("restarted"), atNextEvent.getMessage());
        assertEquals(60L, remainingHold(order), "the transaction that saw the other incarnation applied nothing");
        assertEquals(0L, queryLong("SELECT COUNT(*) FROM processed_events WHERE event_id = 'inc-rel-" + acct + "'"));

        // With the real expression the same events flush normally.
        final PostgresSettlementRepository deferred = repo.deferringDurability();
        assertEquals(60L, deferred.releaseRemaining("inc-rel-" + acct, order));
        deferred.flush();
        deferred.flush();
        assertBalance(acct, "USD", 100, 0);
    }

    private static void execute(final String sql) throws SQLException {
        try (Connection c = ds.getConnection(); PreparedStatement ps = c.prepareStatement(sql)) {
            ps.executeUpdate();
        }
    }

    private static HikariDataSource pool(final int size, final PostgresDataSources.Timeouts timeouts) {
        return PostgresDataSources.pooled(
                System.getenv().getOrDefault("VORTEX_DB_URL", "jdbc:postgresql://127.0.0.1:5432/vortex"),
                System.getenv().getOrDefault("VORTEX_DB_USER", "vortex"), System.getenv("VORTEX_DB_PASSWORD"), size,
                timeouts);
    }

    /**
     * Somebody's open transaction holds a lock on an account row (a psql session that ran an UPDATE and never
     * committed). The ledger call must fail with "lock not available", so the consumer fail-stops where an
     * operator can see it. Without the timeout the very same call waits for as long as the lock is held: the
     * second half of the test shows that, on a pool without limits.
     */
    @Test
    void aRowLockHeldBySomeoneElseFailsTheLedgerCallInsteadOfStallingItForEver() throws Exception {
        final long acct = RUN + 71;
        assertTrue(repo.deposit("lock-dep-1-" + acct, acct, "USD", 100L));
        final java.time.Duration generous = java.time.Duration.ofMinutes(3);
        try (HikariDataSource limited = pool(1, new PostgresDataSources.Timeouts(java.time.Duration.ofSeconds(60),
                     java.time.Duration.ofSeconds(30), java.time.Duration.ofSeconds(1)));
             HikariDataSource unlimited = pool(1, PostgresDataSources.Timeouts.NONE);
             Connection blocker = ds.getConnection()) {
            blocker.setAutoCommit(false);
            try (PreparedStatement ps = blocker.prepareStatement(
                    "SELECT 1 FROM accounts WHERE account_id = ? AND asset = 'USD' FOR UPDATE")) {
                ps.setLong(1, acct);
                ps.executeQuery().close();
            }
            try (Connection c = limited.getConnection(); PreparedStatement ps = c.prepareStatement("SHOW lock_timeout");
                 ResultSet rs = ps.executeQuery()) {
                rs.next();
                assertEquals("1s", rs.getString(1), "the limit must be set on every pooled connection");
            }

            final PostgresSettlementRepository bounded = new PostgresSettlementRepository(limited);
            final SQLException refused = org.junit.jupiter.api.Assertions.assertTimeoutPreemptively(generous,
                    () -> assertThrows(SQLException.class, () -> bounded.deposit("lock-dep-2-" + acct, acct, "USD", 7L)),
                    "the call is still waiting for the row lock: there is no lock timeout on the connection");
            assertEquals("55P03", refused.getSQLState(), "lock_not_available, got: " + refused);
            assertBalance(acct, "USD", 100, 0);

            // What it looked like before: no limit, so the call does not come back while the lock is held ...
            final PostgresSettlementRepository unbounded = new PostgresSettlementRepository(unlimited);
            final java.util.concurrent.CompletableFuture<Boolean> stalled =
                    java.util.concurrent.CompletableFuture.supplyAsync(() -> {
                        try {
                            return unbounded.deposit("lock-dep-3-" + acct, acct, "USD", 5L);
                        } catch (final SQLException e) {
                            throw new IllegalStateException(e);
                        }
                    });
            assertThrows(java.util.concurrent.TimeoutException.class,
                    () -> stalled.get(3, java.util.concurrent.TimeUnit.SECONDS));
            // ... and only finishes once the other session lets go.
            blocker.rollback();
            assertTrue(stalled.get(generous.toSeconds(), java.util.concurrent.TimeUnit.SECONDS));
            assertBalance(acct, "USD", 105, 0);
            // The refused deposit left no trace and can be delivered again.
            assertTrue(bounded.deposit("lock-dep-2-" + acct, acct, "USD", 7L));
            assertBalance(acct, "USD", 112, 0);
        }
    }

    /** A statement that outlives the statement timeout is cancelled by the server, not waited for. */
    @Test
    void aStatementThatRunsTooLongIsCancelled() throws Exception {
        try (HikariDataSource limited = pool(1, new PostgresDataSources.Timeouts(java.time.Duration.ofSeconds(60),
                java.time.Duration.ofSeconds(1), java.time.Duration.ofSeconds(1)));
             Connection c = limited.getConnection(); PreparedStatement ps = c.prepareStatement("SELECT pg_sleep(600)")) {
            final SQLException e = org.junit.jupiter.api.Assertions.assertTimeoutPreemptively(
                    java.time.Duration.ofMinutes(3), () -> assertThrows(SQLException.class, ps::executeQuery));
            assertEquals("57014", e.getSQLState(), "query_canceled, got: " + e);
        }
    }

    @Test
    void aDepositThatWouldTakeAnAccountAboveTheLimitIsRefusedAndWritesNothing() throws SQLException {
        final long max = com.vortex.contracts.AmountLimits.MAX_ACCOUNT_BALANCE;
        final long acct = RUN + 81;
        assertTrue(repo.deposit("limit-dep-1-" + acct, acct, "USD", max - 10L));
        assertTrue(repo.placeHold("limit-hold-" + acct, RUN + 81, acct, "USD", max - 20L)); // locked counts too
        assertBalance(acct, "USD", 10, max - 20L);

        final AccountLimitExceededException e = assertThrows(AccountLimitExceededException.class,
                () -> repo.deposit("limit-dep-2-" + acct, acct, "USD", 11L));
        assertTrue(e.getMessage().contains(String.valueOf(acct)) && e.getMessage().contains("limit-dep-2-"),
                e.getMessage());
        assertBalance(acct, "USD", 10, max - 20L);
        assertEquals("0", queryString("SELECT COUNT(*)::text FROM processed_events WHERE event_id = 'deposit:limit-dep-2-"
                + acct + "'"), "a refused deposit must not be marked as processed");

        // Exactly up to the limit is accepted, and the refused event id is still usable.
        assertTrue(repo.deposit("limit-dep-2-" + acct, acct, "USD", 10L));
        assertBalance(acct, "USD", 20, max - 20L);
        assertThrows(AccountLimitExceededException.class, () -> repo.deposit("limit-dep-3-" + acct, acct, "USD", 1L));
        assertTrue(repo.findAccountDrift().stream().noneMatch(f -> f.description().contains(" " + acct + " ")));
    }

    /**
     * The balance columns are NUMERIC(20,0): a damaged balance can be larger than any long. Reconciliation
     * exists to report exactly that, so it must read the totals without overflowing. The damaged row is written
     * and read inside one transaction that is rolled back, so no other session ever sees it.
     */
    @Test
    void reconciliationReportsABalanceThatDoesNotFitSixtyFourBitsInsteadOfFailingToReadIt() throws SQLException {
        final long acct = RUN + 91;
        final java.math.BigDecimal huge = new java.math.BigDecimal("60000000000000000000"); // > 2^63, 20 digits
        try (Connection c = ds.getConnection()) {
            c.setAutoCommit(false);
            try (PreparedStatement ps = c.prepareStatement(
                    "INSERT INTO accounts (account_id, asset, available, locked) VALUES (?, 'USD', ?, 5)")) {
                ps.setLong(1, acct);
                ps.setBigDecimal(2, huge);
                ps.executeUpdate();
                final List<ReconciliationWorker.DriftFinding> mine =
                        PostgresSettlementRepository.findAccountDrift(c).stream()
                                .filter(f -> f.description().equals("Account " + acct + " asset USD")).toList();
                assertEquals(1, mine.size());
                assertEquals(0, huge.add(java.math.BigDecimal.valueOf(5)).compareTo(mine.get(0).actual()));
                assertEquals(0, java.math.BigDecimal.ZERO.compareTo(mine.get(0).expected()));
            } finally {
                c.rollback();
            }
        }
    }

    /** M4 (third review): the per-pass drift check finds a recently changed account that disagrees with its entries. */
    @Test
    void theRecentDriftCheckFindsAChangedAccountWithoutScanningTheLedger() throws SQLException {
        final long acct = RUN + 900_111;
        repo.deposit("recent-dep-" + acct, acct, "USD", 100L);
        assertTrue(repo.findRecentAccountDrift(900, 5_000).stream()
                .noneMatch(f -> f.description().equals("Account " + acct + " asset USD")), "a sound account");
        try (Connection c = ds.getConnection()) {
            c.setAutoCommit(false);
            try (PreparedStatement ps = c.prepareStatement(
                    "UPDATE accounts SET available = available + 1, updated_at = NOW() WHERE account_id = ? AND asset = 'USD'")) {
                ps.setLong(1, acct);
                ps.executeUpdate();
                final List<ReconciliationWorker.DriftFinding> mine =
                        PostgresSettlementRepository.findRecentAccountDrift(c, 900, 5_000).stream()
                                .filter(f -> f.description().equals("Account " + acct + " asset USD")).toList();
                assertEquals(1, mine.size());
                assertEquals(0, java.math.BigDecimal.valueOf(101).compareTo(mine.get(0).actual()));
                assertEquals(0, java.math.BigDecimal.valueOf(100).compareTo(mine.get(0).expected()));
            } finally {
                c.rollback();
            }
        }
        assertTrue(repo.findAccountDrift(java.time.Duration.ofMinutes(5)).stream()
                .noneMatch(f -> f.description().equals("Account " + acct + " asset USD")), "rolled back");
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
     * Deferred commits behave like normal ones (idempotent, visible at once), and it is {@code flush()} that puts
     * them on disk.
     *
     * <p>"On disk" is asserted two ways. The WAL flush position after {@code flush()} is at or past where the WAL
     * ended after the last deferred commit; that alone would also become true without any flush once the WAL
     * writer has run (about 200 ms). So the repository runs on a pool of one connection, i.e. one server
     * backend, and PostgreSQL's per-backend I/O statistics are read: the deferred commits must not have made
     * that backend fsync the WAL, and {@code flush()} must have. Neither depends on timing or on other sessions.
     */
    @Test
    void deferredCommitsAreIdempotentVisibleAndOnDiskAfterFlush() throws SQLException {
        final long buyer = RUN + 41, seller = RUN + 42;
        final TradeExecutedMessage trade = trade(RUN + 41, buyer, seller, 100L, 2L);
        repo.deposit("def-dep-u-" + buyer, buyer, "USD", 500L);
        repo.deposit("def-dep-b-" + seller, seller, "BTC", 2L);

        try (HikariDataSource one = PostgresDataSources.pooled(
                System.getenv().getOrDefault("VORTEX_DB_URL", "jdbc:postgresql://127.0.0.1:5432/vortex"),
                System.getenv().getOrDefault("VORTEX_DB_USER", "vortex"), System.getenv("VORTEX_DB_PASSWORD"), 1)) {
            final PostgresSettlementRepository deferred = new PostgresSettlementRepository(one).deferringDurability();
            final long fsyncsAtStart = walFsyncsOfTheOnlyBackend(one);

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

            final long fsyncsBeforeFlush = walFsyncsOfTheOnlyBackend(one);
            assertEquals(fsyncsAtStart, fsyncsBeforeFlush, "a deferred commit must not wait for (or cause) a WAL fsync");
            deferred.flush();
            assertTrue(walFsyncsOfTheOnlyBackend(one) > fsyncsBeforeFlush,
                    "flush() itself must have forced the WAL to disk from this backend");
            assertEquals("true", queryString("SELECT (pg_current_wal_flush_lsn() >= '" + walEndAfterLastCommit
                    + "'::pg_lsn)::text"), "WAL must be flushed past the deferred commits");
            try (Connection c = one.getConnection(); PreparedStatement ps = c.prepareStatement("SHOW synchronous_commit");
                 ResultSet rs = ps.executeQuery()) {
                rs.next();
                assertEquals("on", rs.getString(1), "SET LOCAL must not leak into the pooled connection");
            }
        }
        assertTrue(repo.findAccountDrift().isEmpty(), "drift: " + repo.findAccountDrift());
    }

    /**
     * WAL fsyncs issued so far by the single backend behind {@code one}. A backend publishes its counters when
     * it goes idle, at most once a second unless asked; the first statement asks, the second reads.
     */
    private static long walFsyncsOfTheOnlyBackend(final HikariDataSource one) throws SQLException {
        try (Connection c = one.getConnection()) {
            try (PreparedStatement ps = c.prepareStatement("SELECT pg_stat_force_next_flush()")) {
                ps.execute();
            }
            try (PreparedStatement ps = c.prepareStatement("SELECT COALESCE(SUM(fsyncs), 0) FROM "
                    + "pg_stat_get_backend_io(pg_backend_pid()) WHERE object = 'wal'");
                 ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getLong(1);
            }
        }
    }

    private void runConcurrentSettlement(final int accounts, final long base, final long tradeIdBase)
            throws Exception {
        final int trades = 2_000, threads = 16;
        for (int i = 0; i < accounts; i++) {
            final long acct = base + i;
            repo.deposit("cdep-u-" + acct, acct, "USD", 10_000_000L);
            repo.deposit("cdep-b-" + acct, acct, "BTC", 100_000L);
            // Every account has one resting buy order and one resting sell order, each holding everything.
            repo.placeHold("chold-u-" + acct, standingBuyOrder(acct), acct, "USD", 10_000_000L);
            repo.placeHold("chold-b-" + acct, standingSellOrder(acct), acct, "BTC", 100_000L);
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
                final TradeExecutedMessage msg = tradeOfStandingOrders(tradeIdBase + t, base + b, base + s);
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

    /** Order ids of an account's long-lived test orders, in a range the per-trade order ids never reach. */
    private static long standingBuyOrder(final long account) {
        return 1_000_000_000_000L + account * 2;
    }

    private static long standingSellOrder(final long account) {
        return standingBuyOrder(account) + 1;
    }

    /** 1 BTC at 100 between the buyer's standing buy order and the seller's standing sell order. */
    private static TradeExecutedMessage tradeOfStandingOrders(final long tradeId, final long buyer, final long seller) {
        return new TradeExecutedMessage("live-trade-" + tradeId, tradeId, BTC_USD.symbolId(), standingBuyOrder(buyer),
                standingSellOrder(seller), buyer, seller, standingSellOrder(seller), standingBuyOrder(buyer), 100L, 1L,
                "BUY", System.nanoTime(), tradeId);
    }

    /** A trade between two orders of its own: buy order {@code tradeId * 2}, sell order {@code tradeId * 2 + 1}. */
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
