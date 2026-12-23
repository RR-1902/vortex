package com.vortex.settlement;

import com.vortex.contracts.SymbolConfig;
import com.vortex.contracts.TradeExecutedMessage;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.TreeMap;
import java.util.function.LongFunction;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * A batch must leave the ledger exactly as the same events applied one by one leave it. Every test here applies one
 * event stream twice against the real PostgreSQL, in two disjoint id ranges ("worlds"), once through
 * {@link PostgresSettlementRepository#applyInOrder} and once through the single-event methods, and compares every
 * table the ledger writes, row by row. Skipped unless {@code VORTEX_LIVE=1}.
 */
class LedgerBatchLiveTest {
    private static final SymbolConfig BTC = new SymbolConfig(1, "BTC-USD", "BTC", "USD", 100L, 1L);
    private static final SymbolConfig ETH = new SymbolConfig(2, "ETH-USD", "ETH", "USD", 100L, 1L);
    /** Ids above every other test's; each world gets a million of them. */
    /**
     * Ids of this run: room for 1,000 worlds, and always below 2^53. The rebuild tool rightly refuses a ledger that
     * holds a larger order id, and CI runs its test against the same database.
     */
    private static long nextBase = 1_000_000_000_000_000L
            + System.currentTimeMillis() / 1_000L % 7_000_000L * 1_000_000_000L;
    private static HikariDataSource ds;
    private static PostgresSettlementRepository repo;

    @BeforeAll
    static void connect() throws Exception {
        assumeTrue("1".equals(System.getenv("VORTEX_LIVE")), "live infra tests disabled");
        ds = PostgresDataSources.pooled(
                System.getenv().getOrDefault("VORTEX_DB_URL", "jdbc:postgresql://127.0.0.1:5432/vortex"),
                System.getenv().getOrDefault("VORTEX_DB_USER", "vortex"), System.getenv("VORTEX_DB_PASSWORD"), 4);
        repo = new PostgresSettlementRepository(ds);
        try (java.io.InputStream in = PostgresSettlementRepository.class.getResourceAsStream("/schema.sql");
             Connection c = ds.getConnection(); java.sql.Statement st = c.createStatement()) {
            for (final String sql : new String(in.readAllBytes(), StandardCharsets.UTF_8)
                    .replaceAll("(?m)--.*$", "").split(";")) {
                if (!sql.isBlank()) {
                    st.execute(sql);
                }
            }
        }
    }

    @AfterAll
    static void closePool() {
        if (ds != null) {
            ds.close();
        }
    }

    // --- one stream, two worlds ------------------------------------------------------------------------------

    /** An event with ids relative to its world: the same step becomes the same event in either id range. */
    private interface Step extends LongFunction<LedgerEvent> {
    }

    private static Step hold(final long order, final long account, final String asset, final long amount) {
        return b -> new LedgerEvent.Hold("w" + b + "-hold-" + order, b + order, b + account, asset, amount);
    }

    private static Step release(final long order) {
        return b -> new LedgerEvent.Release("w" + b + "-release-" + order, b + order);
    }

    private static Step trade(final long id, final SymbolConfig symbol, final long buyOrder, final long sellOrder,
                              final long buyer, final long seller, final long price, final long qty) {
        return b -> new LedgerEvent.Trade(new TradeExecutedMessage("w" + b + "-trade-" + id, b + id, symbol.symbolId(),
                b + buyOrder, b + sellOrder, b + buyer, b + seller, b + sellOrder, b + buyOrder, price, qty, "BUY",
                0L, id), symbol);
    }

    private record World(long base) {
        static World funded(final int accounts, final long usd, final long coins) throws SQLException {
            final World w = new World(nextBase);
            nextBase += 1_000_000L;
            for (int a = 1; a <= accounts; a++) {
                repo.deposit("w" + w.base + "-dep-usd-" + a, w.base + a, "USD", usd);
                repo.deposit("w" + w.base + "-dep-btc-" + a, w.base + a, "BTC", coins);
                repo.deposit("w" + w.base + "-dep-eth-" + a, w.base + a, "ETH", coins);
            }
            return w;
        }

        List<LedgerEvent> events(final List<Step> steps) {
            return steps.stream().map(s -> s.apply(base)).toList();
        }
    }

    /** Where a stream stopped and why ({@code null}: it did not). */
    private record Stop(int at, String why) {
    }

    private static Stop oneByOne(final List<LedgerEvent> events) throws SQLException {
        final int[] at = {-1};
        try {
            for (int i = 0; i < events.size(); i++) {
                at[0] = i;
                switch (events.get(i)) {
                    case LedgerEvent.Hold h ->
                            repo.placeHold(h.eventId(), h.orderId(), h.accountId(), h.asset(), h.amount());
                    case LedgerEvent.Trade t -> repo.settleTrade(t.trade(), t.symbol());
                    case LedgerEvent.Release r -> repo.releaseRemaining(r.eventId(), r.orderId());
                }
            }
        } catch (final RuntimeException | SQLException e) {
            return new Stop(at[0], e.getClass().getSimpleName());
        }
        return new Stop(-1, null);
    }

    private static Stop batched(final SettlementLedger ledger, final List<LedgerEvent> events, final Random sizes) {
        final int[] at = {-1};
        int from = 0;
        try {
            while (from < events.size()) {
                final int first = from;
                final int to = Math.min(events.size(), from + 1 + sizes.nextInt(700));
                ledger.applyInOrder(events.subList(from, to), i -> at[0] = first + i);
                from = to;
            }
        } catch (final RuntimeException | SQLException e) {
            return new Stop(at[0], e.getClass().getSimpleName());
        }
        return new Stop(-1, null);
    }

    /** Every row the ledger keeps for a world, with ids relative to it. */
    private static TreeMap<String, List<String>> tables(final World w) throws SQLException {
        final TreeMap<String, List<String>> out = new TreeMap<>();
        final String in = " BETWEEN " + w.base + " AND " + (w.base + 999_999L);
        out.put("accounts", rows("SELECT account_id - " + w.base + ", asset, available, locked, version FROM accounts "
                + "WHERE account_id" + in + " ORDER BY 1, 2"));
        out.put("order_holds", rows("SELECT order_id - " + w.base + ", account_id - " + w.base
                + ", asset, remaining, amount FROM order_holds WHERE order_id" + in + " ORDER BY 1"));
        out.put("trades", rows("SELECT trade_id - " + w.base + ", replace(event_id, '" + w.base + "', ''), symbol_id, "
                + "buy_order_id - " + w.base + ", sell_order_id - " + w.base + ", buyer_account_id - " + w.base
                + ", seller_account_id - " + w.base + ", price, quantity, base_asset, quote_asset FROM trades "
                + "WHERE trade_id" + in + " ORDER BY 1"));
        out.put("ledger_entries", rows("SELECT trade_id - " + w.base + ", account_id - " + w.base
                + ", asset, bucket, delta, reason FROM ledger_entries WHERE account_id" + in + " ORDER BY entry_id"));
        out.put("processed_events", rows("SELECT replace(event_id, '" + w.base + "', ''), event_type FROM "
                + "processed_events WHERE event_id LIKE 'w" + w.base + "-%' OR event_id LIKE 'deposit:w" + w.base
                + "-%' ORDER BY 1"));
        return out;
    }

    private static List<String> rows(final String sql) throws SQLException {
        final List<String> out = new ArrayList<>();
        try (Connection c = ds.getConnection(); PreparedStatement ps = c.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                final StringBuilder row = new StringBuilder();
                for (int i = 1; i <= rs.getMetaData().getColumnCount(); i++) {
                    row.append(rs.getString(i)).append('|');
                }
                out.add(row.toString());
            }
        }
        return out;
    }

    // --- tests -----------------------------------------------------------------------------------------------

    /**
     * Random streams over five accounts and two symbols: holds, trades (self-trades and price improvement
     * included), releases (also of finished and unknown orders), redeliveries, and now and then an event the ledger
     * must refuse. Same stopping point, same reason, same rows.
     */
    @Test
    void aBatchIsIndistinguishableFromTheSameEventsOneByOne() throws SQLException {
        final long seed = System.nanoTime();
        final Random random = new Random(seed);
        int stopped = 0;
        int events = 0;
        final long batchesBefore = repo.batchCount();
        for (int stream = 0; stream < 16; stream++) {
            // Every other stream is ordinary throughout, so that whole batches are settled together.
            final List<Step> steps = randomStream(random, 300 + random.nextInt(700), stream % 2 == 1);
            final World single = World.funded(5, 1_000_000L, 5_000L);
            final World batch = World.funded(5, 1_000_000L, 5_000L);
            final Stop expected = oneByOne(single.events(steps));
            final PostgresSettlementRepository deferring = repo.deferringDurability();
            final Stop actual = batched(deferring, batch.events(steps), random);
            deferring.flush();
            final String which = "seed " + seed + " stream " + stream;
            assertEquals(expected, actual, which);
            final var singleTables = tables(single);
            final var batchTables = tables(batch);
            for (final String table : singleTables.keySet()) {
                assertEquals(singleTables.get(table), batchTables.get(table), which + ": " + table);
            }
            stopped += expected.at() >= 0 ? 1 : 0;
            events += expected.at() >= 0 ? expected.at() : steps.size();
        }
        System.out.printf("[LIVE postgres] batch = one by one over 16 random streams: %d events, %d streams stopped at a "
                + "refusal, %d batches settled together%n", events, stopped, repo.batchCount() - batchesBefore);
        assertTrue(repo.batchCount() - batchesBefore > 8, "the batch path must actually have been used");
        assertTrue(repo.findRecentAccountDrift(600L, 1_000).isEmpty(), "drift");
    }

    private static List<Step> randomStream(final Random random, final int length, final boolean withOddities) {
        final List<Step> steps = new ArrayList<>();
        final List<long[]> buys = new ArrayList<>();  // {order, account, price limit, qty left, symbol}
        final List<long[]> sells = new ArrayList<>();
        long next = 1_000L;
        while (steps.size() < length) {
            final int dice = random.nextInt(1_000);
            if (dice < 420) {
                final long order = next++;
                final long account = 1 + random.nextInt(5);
                final long symbol = 1 + random.nextInt(2);
                final long qty = 1 + random.nextInt(5);
                if (random.nextBoolean()) {
                    final long price = 100 + random.nextInt(20);
                    steps.add(hold(order, account, "USD", price * qty));
                    buys.add(new long[]{order, account, price, qty, symbol});
                } else {
                    steps.add(hold(order, account, symbol == 1 ? "BTC" : "ETH", qty));
                    sells.add(new long[]{order, account, 0, qty, symbol});
                }
            } else if (dice < 780 && !buys.isEmpty() && !sells.isEmpty()) {
                final long[] buy = buys.get(random.nextInt(buys.size()));
                final long[] sell = sells.stream().filter(s -> s[4] == buy[4] && s[3] > 0).findAny().orElse(null);
                if (sell == null || buy[3] == 0) {
                    continue;
                }
                final long qty = 1 + random.nextInt((int) Math.min(buy[3], sell[3]));
                final long price = buy[2] - random.nextInt(5); // at or below the limit: some of the hold is left over
                buy[3] -= qty;
                sell[3] -= qty;
                steps.add(trade(next++, buy[4] == 1 ? BTC : ETH, buy[0], sell[0], buy[1], sell[1], price, qty));
            } else if (dice < 985) {
                final List<long[]> side = random.nextBoolean() ? buys : sells;
                if (side.isEmpty() || random.nextInt(20) == 0) {
                    steps.add(release(next++)); // an order that never held anything
                } else {
                    steps.add(release(side.remove(random.nextInt(side.size()))[0]));
                }
            } else if (withOddities && !steps.isEmpty()) {
                switch (random.nextInt(12)) {
                    case 0 -> steps.add(hold(next++, 1, "USD", 5_000_000L));              // more than is available
                    case 1 -> steps.add(trade(next++, BTC, next, next + 1, 1, 2, 100, 1)); // orders without holds
                    default -> steps.add(steps.get(random.nextInt(steps.size())));        // a redelivery
                }
            }
        }
        return steps;
    }

    /** Each refusal in the middle of an otherwise ordinary batch: stopped there, the events before it applied. */
    @Test
    void aRefusalInsideABatchStopsExactlyThereForTheSameReason() throws SQLException {
        final Step h1 = hold(101, 1, "USD", 1_000L);
        final Step h2 = hold(102, 2, "BTC", 10L);
        final Step after = hold(103, 1, "USD", 5L);
        final long price = Long.MAX_VALUE / 4;
        final TreeMap<String, Step> refused = new TreeMap<>();
        refused.put("hold beyond the available funds", hold(110, 1, "USD", 10_000_000L));
        refused.put("second hold for one order", b -> new LedgerEvent.Hold("w" + b + "-other", b + 101, b + 1, "USD", 5L));
        refused.put("trade without holds", trade(120, BTC, 998, 999, 1, 2, 100, 1));
        refused.put("trade beyond its order's hold", trade(120, BTC, 101, 102, 1, 2, 100, 11));
        refused.put("trade spending another account's hold", trade(120, BTC, 101, 102, 3, 2, 100, 1));
        refused.put("trade with one order on both sides", trade(120, BTC, 101, 101, 1, 1, 100, 1));
        refused.put("trade whose notional overflows", trade(120, BTC, 101, 102, 1, 2, price, 9));
        for (final var refusal : refused.entrySet()) {
            final List<Step> steps = List.of(h1, h2, refusal.getValue(), after);
            final World single = World.funded(3, 5_000L, 100L);
            final World batch = World.funded(3, 5_000L, 100L);
            final Stop expected = oneByOne(single.events(steps));
            assertEquals(2, expected.at(), refusal.getKey());
            final int[] at = {-1};
            final Exception e = assertThrows(Exception.class,
                    () -> repo.applyInOrder(batch.events(steps), i -> at[0] = i), refusal.getKey());
            assertEquals(expected, new Stop(at[0], e.getClass().getSimpleName()), refusal.getKey());
            assertEquals(tables(single), tables(batch), refusal.getKey());
        }
    }

    /** A crash between the ledger commit and the offset commit delivers the whole poll again. */
    @Test
    void aBatchDeliveredAgainWholeOrInPartChangesNothing() throws SQLException {
        final World w = World.funded(5, 1_000_000L, 5_000L);
        final List<LedgerEvent> events = w.events(randomStream(new Random(7), 400, false));
        final PostgresSettlementRepository ledger = repo.deferringDurability();
        ledger.applyInOrder(events.subList(0, 300), i -> { });
        ledger.flush();
        final var first = tables(w);
        ledger.applyInOrder(events.subList(0, 300), i -> { });
        ledger.flush();
        assertEquals(first, tables(w), "the same poll again");

        ledger.applyInOrder(events.subList(200, 400), i -> { }); // 100 old events, 100 new ones
        ledger.flush();
        final World reference = World.funded(5, 1_000_000L, 5_000L);
        assertEquals(new Stop(-1, null), oneByOne(reference.events(randomStream(new Random(7), 400, false))));
        assertEquals(tables(reference), tables(w), "a poll that overlaps the last one");
    }

    /** The barrier must vouch for every event of a batch, not for the batch as one. */
    @Test
    void aFlushAfterABatchVerifiesEachOfItsEvents() throws SQLException {
        final World w = World.funded(2, 5_000L, 100L);
        final PostgresSettlementRepository ledger = repo.deferringDurability();
        ledger.applyInOrder(w.events(List.of(hold(1, 1, "USD", 10L), hold(2, 2, "BTC", 1L), release(1))), i -> { });
        try (Connection c = ds.getConnection(); PreparedStatement ps = c.prepareStatement(
                "DELETE FROM processed_events WHERE event_id = ?")) {
            ps.setString(1, "w" + w.base() + "-hold-2"); // as if a crash recovery had lost it
            assertEquals(1, ps.executeUpdate());
        }
        assertTrue(assertThrows(SQLException.class, ledger::flush).getMessage().contains("1 of the 3 events"));
    }

    /** What the batch is for: the consumer's work for order pairs (two holds, a trade, two releases), one thread. */
    @Test
    void throughputOfTheOrderLifecycleOneByOneAndBatched() throws SQLException {
        final int accounts = 40;
        for (final boolean together : new boolean[]{false, true}) {
            final int pairs = together ? 10_000 : 1_000;
            final World w = World.funded(accounts, 100_000_000L, 1_000_000L);
            final List<Step> steps = new ArrayList<>(pairs * 5);
            for (int i = 0; i < pairs; i++) {
                final long order = 1_000L + i * 3L;
                final long buyer = 1 + i % accounts;
                final long seller = 1 + (i * 7L + 3) % accounts;
                steps.add(hold(order, buyer, "USD", 110L));
                steps.add(hold(order + 1, seller, "BTC", 1L));
                steps.add(trade(order + 2, BTC, order, order + 1, buyer, seller, 100L, 1L));
                steps.add(release(order));
                steps.add(release(order + 1));
            }
            final List<LedgerEvent> events = w.events(steps);
            final PostgresSettlementRepository ledger = repo.deferringDurability();
            final long oneByOneBefore = repo.batchesOneByOneCount();
            final long start = System.nanoTime();
            for (int from = 0; from < events.size(); from += 500) {
                final List<LedgerEvent> poll = events.subList(from, Math.min(events.size(), from + 500));
                if (together) {
                    ledger.applyInOrder(poll, i -> { });
                } else {
                    for (final LedgerEvent e : poll) {
                        ledger.applyInOrder(List.of(e), i -> { });
                    }
                }
                ledger.flush();
            }
            final double secs = (System.nanoTime() - start) / 1e9;
            System.out.printf("[LIVE postgres] settlement, 1 thread, flush per 500, %s: %d events in %.2f s = %.0f "
                    + "events/s%n", together ? "one transaction per poll" : "one transaction per event",
                    events.size(), secs, events.size() / secs);
            assertEquals(oneByOneBefore, repo.batchesOneByOneCount(), "nothing here may fall back");
        }
        assertTrue(repo.findRecentAccountDrift(600L, 1_000).isEmpty(), "drift");
    }
}
