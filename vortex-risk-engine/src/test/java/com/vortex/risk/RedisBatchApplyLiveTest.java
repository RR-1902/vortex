package com.vortex.risk;

import com.vortex.contracts.AmountLimits;
import com.vortex.risk.BalanceHoldStore.SyncEvent;
import com.vortex.risk.BalanceHoldStore.SyncOutcome;
import com.vortex.risk.BalanceHoldStore.TradeStatus;
import io.lettuce.core.RedisClient;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * ADR 0020: risk sync applies a poll's events with one script call ({@code apply_batch.lua}, which runs the unchanged
 * {@code apply_trade.lua} and {@code release_balance.lua} as functions). It must be indistinguishable from applying
 * the same events one by one: event by event the same answers, at the end the same keys, and the same stop at the
 * first refusal with the events before it applied and the ones after it untouched.
 *
 * <p>Every scenario runs in three worlds that start equal: <b>batch</b> (this store's {@code applyInOrder}, one
 * script per 500 events), <b>one by one</b> (the per-event scripts on the same Redis, under ids of their own) and
 * <b>twin</b> ({@link AtomicInMemoryBalanceHoldStore}, the in-memory mirror of the scripts). Skipped unless
 * {@code VORTEX_LIVE=1}.
 */
class RedisBatchApplyLiveTest {
    private static final String REDIS_URL =
            System.getenv().getOrDefault("VORTEX_REDIS_URL", "redis://127.0.0.1:6379");
    /** Accounts and order ids of this run: far above anything the gateway hands out and other live tests use. */
    private static final long RUN = 5_000_000_000_000_000L + System.currentTimeMillis() % 100_000_000_000L * 10_000L;
    /** Symbol ids of this run, below 2^23 so that (symbolId << 40) | n is a positive trade id. */
    private static final int SYMBOL_BASE = 4_000_000 + (int) (System.currentTimeMillis() % 1_000_000L) * 4;
    private static final String[] ASSETS = {"USD", "BTC"};
    private static final int ACCOUNTS = 4;
    private static final int ORDERS = 12;

    private static RedisBalanceHoldStore store;
    private static RedisClient raw;
    private static StatefulRedisConnection<String, String> rawConnection;
    private static RedisCommands<String, String> redis;
    /** Every key and hash field a world created, removed again at the end. */
    private static final Set<String> keys = new HashSet<>();
    private static final Set<String> markFields = new HashSet<>();
    private static int worlds;

    @BeforeAll
    static void connect() {
        assumeTrue("1".equals(System.getenv("VORTEX_LIVE")), "live infra tests disabled");
        store = new RedisBalanceHoldStore(REDIS_URL);
        raw = RedisClient.create(REDIS_URL);
        rawConnection = raw.connect();
        redis = rawConnection.sync();
    }

    @AfterAll
    static void close() {
        if (store == null) {
            return;
        }
        for (final String key : keys) {
            redis.del(key);
        }
        for (final String field : markFields) {
            redis.hdel(RedisBalanceHoldStore.LAST_TRADE_KEY, field);
            redis.hdel(RedisBalanceHoldStore.LAST_TRADE_HASH_KEY, field);
        }
        rawConnection.close();
        raw.shutdown();
        store.close();
    }

    /** One copy of the scenario's accounts, orders and symbols, under ids no other world uses. */
    private static final class World {
        final BalanceHoldStore target;
        final long base;
        final int symbol;

        World(final BalanceHoldStore target) {
            this.target = target;
            final int n = worlds++;
            this.base = RUN + n * 1_000L;
            this.symbol = SYMBOL_BASE + n * 2;
            markFields.add(String.valueOf(symbol));
            markFields.add(String.valueOf(symbol + 1));
            if (target instanceof RedisBalanceHoldStore) {
                for (int a = 1; a <= ACCOUNTS + 2; a++) {
                    for (final String asset : ASSETS) {
                        keys.add("bal:" + account(a) + ":" + asset);
                    }
                }
                for (int o = 1; o <= ORDERS; o++) {
                    keys.add("hold:" + order(o));
                    keys.add("ordseen:" + order(o));
                }
            }
        }

        long account(final int a) {
            return base + a;
        }

        long order(final int o) {
            return o == 0 ? 0L : base + 100L + o;
        }

        int symbol(final int s) {
            return symbol + s;
        }

        long tradeId(final int s, final long n) {
            return ((long) symbol(s) << 40) | n;
        }

        void fund(final int a, final String asset, final long amount) {
            final String event = "batch-test-" + UUID.randomUUID();
            if (target instanceof RedisBalanceHoldStore) {
                keys.add("credited:" + event);
            }
            assertTrue(target.creditAvailableOnce(event, account(a), asset, amount));
        }

        /** The scenario's events, written in this world's ids. */
        List<SyncEvent> events(final List<Ev> scenario) {
            final List<SyncEvent> out = new ArrayList<>(scenario.size());
            for (final Ev e : scenario) {
                out.add(e.release
                        ? new SyncEvent.Release(order(e.buyOrder))
                        : new SyncEvent.Trade(symbol(e.symbol), tradeId(e.symbol, e.n), order(e.buyOrder),
                        order(e.sellOrder), account(e.buyer), account(e.seller), "USD", "BTC", e.notional, e.qty));
            }
            return out;
        }
    }

    /** An event of a scenario, independent of a world's ids. A release names its order in {@code buyOrder}. */
    private record Ev(boolean release, int symbol, long n, int buyOrder, int sellOrder, int buyer, int seller,
                      long notional, long qty) {
        static Ev release(final int order) {
            return new Ev(true, 0, 0L, order, 0, 0, 0, 0L, 0L);
        }

        static Ev trade(final int symbol, final long n, final int buyOrder, final int sellOrder, final int buyer,
                        final int seller, final long notional, final long qty) {
            return new Ev(false, symbol, n, buyOrder, sellOrder, buyer, seller, notional, qty);
        }
    }

    /** The order owners of a scenario: order o belongs to account owner[o]; buys hold USD, sells BTC. */
    private record Setup(int[] owner, boolean[] buy, long[] amount) {
    }

    private static Setup setup(final Random rnd) {
        final int[] owner = new int[ORDERS + 1];
        final boolean[] buy = new boolean[ORDERS + 1];
        final long[] amount = new long[ORDERS + 1];
        for (int o = 1; o <= ORDERS; o++) {
            owner[o] = 1 + rnd.nextInt(ACCOUNTS);
            buy[o] = rnd.nextBoolean();
            amount[o] = buy[o] ? 1L + rnd.nextInt(3_000) : 1L + rnd.nextInt(30);
        }
        return new Setup(owner, buy, amount);
    }

    private static void prepare(final World w, final Setup s) {
        for (int a = 1; a <= ACCOUNTS; a++) {
            w.fund(a, "USD", 5_000L);
            w.fund(a, "BTC", 50L);
        }
        for (int o = 1; o <= ORDERS; o++) {
            w.target.reserve(w.order(o), w.account(s.owner[o]), s.buy[o] ? "USD" : "BTC", s.amount[o]);
        }
    }

    /**
     * A random settlement stream: mostly the next trade of one of two symbols and releases, and, with
     * {@code faults}, now and then a redelivery (the mark's own trade again, or an older one), a trade id used
     * twice with other content, a gap or a credit beyond the balance limit. As on the real stream, a trade's buy
     * order is a buy of its buyer (or none) and its sell order a sell of its seller (or none). The generator
     * assumes every event is applied; a world stops at the first one that is not.
     */
    private static List<Ev> scenario(final Random rnd, final Setup s, final int length, final boolean faults) {
        final long[] next = {1L + rnd.nextInt(50), 1L + rnd.nextInt(50)};
        final Ev[] last = new Ev[2];
        final List<Integer> buys = new ArrayList<>();
        final List<Integer> sells = new ArrayList<>();
        for (int o = 1; o <= ORDERS; o++) {
            (s.buy[o] ? buys : sells).add(o);
        }
        final List<Ev> out = new ArrayList<>(length);
        for (int i = 0; i < length; i++) {
            final int roll = faults ? rnd.nextInt(1_000) : 500 + rnd.nextInt(500);
            if (roll >= 720) {
                out.add(Ev.release(rnd.nextInt(ORDERS + 1)));
                continue;
            }
            final int sym = rnd.nextInt(2);
            if (roll < 30 && last[sym] != null) {
                out.add(last[sym]); // the mark's own trade again: a redelivery
                continue;
            }
            final int buyOrder = buys.isEmpty() || rnd.nextInt(5) == 0 ? 0 : buys.get(rnd.nextInt(buys.size()));
            final int sellOrder = sells.isEmpty() || rnd.nextInt(5) == 0 ? 0 : sells.get(rnd.nextInt(sells.size()));
            final int buyer = buyOrder == 0 ? 1 + rnd.nextInt(ACCOUNTS) : s.owner[buyOrder];
            final int seller = sellOrder == 0 ? 1 + rnd.nextInt(ACCOUNTS + 2) : s.owner[sellOrder];
            long notional = 1L + rnd.nextInt(400);
            final long qty = 1L + rnd.nextInt(4);
            long n = next[sym];
            boolean advances = false;
            if (roll < 60 && next[sym] > 3L) {
                n = next[sym] - 2L - rnd.nextInt(2); // below the mark: an older trade replayed
            } else if (roll < 63 && last[sym] != null) {
                n = next[sym] - 1L; // the mark's id with other content: a trade id used twice
                notional = last[sym].notional() + 1L;
            } else if (roll < 66 && last[sym] != null) {
                n = next[sym] + 1L; // a gap
            } else if (roll < 69) {
                notional = AmountLimits.MAX_ACCOUNT_BALANCE; // a credit beyond the limit, unless the seller has nothing
                advances = true;
            } else {
                advances = true;
            }
            final Ev e = Ev.trade(sym, n, buyOrder, sellOrder, buyer, seller, notional, qty);
            if (advances) {
                next[sym]++;
                last[sym] = e;
            }
            out.add(e);
        }
        return out;
    }

    /** One world's outcome of an event, in the scenario's ids, for comparing worlds. */
    private static String describe(final World w, final SyncOutcome o) {
        if (o.refusal() != null) {
            return "refused:" + o.refusal().getClass().getSimpleName();
        }
        if (o.trade() != null) {
            final long mark = o.trade().lastAppliedTradeId();
            return "trade:" + o.trade().status() + ":mark=" + (mark == 0L ? 0L : mark & ((1L << 40) - 1L));
        }
        return "release:" + o.release().released() + ":" + o.release().releasedAmount() + ":"
                + o.release().available() + ":" + o.release().locked();
    }

    private static List<String> describe(final World w, final List<SyncOutcome> outcomes) {
        final List<String> out = new ArrayList<>();
        for (final SyncOutcome o : outcomes) {
            out.add(describe(w, o));
        }
        return out;
    }

    /** Every balance, hold and mark of a Redis world, in the scenario's ids. */
    private static Map<String, String> redisState(final World w) {
        final Map<String, String> out = new java.util.TreeMap<>();
        for (int a = 1; a <= ACCOUNTS + 2; a++) {
            for (final String asset : ASSETS) {
                out.put("bal:" + a + ":" + asset, String.valueOf(redis.hgetall("bal:" + w.account(a) + ":" + asset)));
            }
        }
        for (int o = 1; o <= ORDERS; o++) {
            final Map<String, String> hold = new java.util.TreeMap<>(redis.hgetall("hold:" + w.order(o)));
            if (hold.containsKey("accountId")) {
                hold.put("accountId", String.valueOf(Long.parseLong(hold.get("accountId")) - w.base));
            }
            out.put("hold:" + o, String.valueOf(hold));
        }
        for (int s = 0; s < 2; s++) {
            final String mark = redis.hget(RedisBalanceHoldStore.LAST_TRADE_KEY, String.valueOf(w.symbol(s)));
            out.put("mark:" + s, mark == null ? "none" : String.valueOf(Long.parseLong(mark) & ((1L << 40) - 1L)));
            out.put("fingerprint:" + s, String.valueOf(
                    redis.hget(RedisBalanceHoldStore.LAST_TRADE_HASH_KEY, String.valueOf(w.symbol(s))) != null));
        }
        return out;
    }

    private static Map<String, String> balances(final World w) {
        final Map<String, String> out = new java.util.TreeMap<>();
        for (int a = 1; a <= ACCOUNTS + 2; a++) {
            for (final String asset : ASSETS) {
                out.put(a + ":" + asset, String.valueOf(w.target.getBalance(w.account(a), asset)));
            }
        }
        return out;
    }

    /** The three worlds of one scenario, applied; returns the batch world's outcomes. */
    private record Run(World batch, World oneByOne, World twin, List<SyncOutcome> outcomes) {
    }

    private static Run runEverywhere(final Setup setup, final List<Ev> scenario,
                                     final java.util.function.Consumer<World> beforeApplying) {
        final World batch = new World(store);
        final World oneByOne = new World(store);
        final World twin = new World(new AtomicInMemoryBalanceHoldStore());
        for (final World w : List.of(batch, oneByOne, twin)) {
            prepare(w, setup);
            beforeApplying.accept(w);
        }
        final List<SyncOutcome> b = store.applyInOrder(batch.events(scenario));
        final List<SyncOutcome> o = BalanceHoldStore.applyOneByOne(store, oneByOne.events(scenario));
        final List<SyncOutcome> t = twin.target.applyInOrder(twin.events(scenario));

        assertEquals(describe(oneByOne, o), describe(batch, b), "batch vs one by one, event by event");
        assertEquals(redisState(oneByOne), redisState(batch), "batch vs one by one: every key");
        assertEquals(balances(oneByOne), balances(batch));
        if (twin.target instanceof AtomicInMemoryBalanceHoldStore) {
            assertEquals(describe(twin, t), describe(batch, b), "batch vs the in-memory twin, event by event");
            assertEquals(balances(twin), balances(batch), "batch vs the in-memory twin: balances");
        }
        return new Run(batch, oneByOne, twin, b);
    }

    @Test
    void aBatchIsIndistinguishableFromTheSameEventsOneByOne() {
        final long seed = Long.getLong("vortex.batch.seed", System.nanoTime());
        final Random rnd = new Random(seed);
        int refusals = 0;
        int events = 0;
        final Map<String, Integer> statuses = new java.util.TreeMap<>();
        for (int round = 0; round < 40; round++) {
            final Setup setup = setup(rnd);
            final List<Ev> scenario = scenario(rnd, setup, 1 + rnd.nextInt(round % 10 == 9 ? 700 : 160), true);
            final Run run;
            try {
                run = runEverywhere(setup, scenario, w -> { });
            } catch (final AssertionError e) {
                throw new AssertionError("seed " + seed + " round " + round + ": " + e.getMessage(), e);
            }
            events += run.outcomes().size();
            for (final SyncOutcome o : run.outcomes()) {
                statuses.merge(describe(run.batch(), o).replaceAll(":(mark=)?-?\\d+.*$", ""), 1, Integer::sum);
            }
            if (!run.outcomes().isEmpty() && !run.outcomes().get(run.outcomes().size() - 1).passed()) {
                refusals++;
                assertTrue(run.outcomes().size() <= scenario.size());
            } else {
                assertEquals(scenario.size(), run.outcomes().size(), "no refusal: every event was looked at");
            }
        }
        System.out.println("batch equivalence: seed " + seed + ", 40 scenarios, " + events + " events compared, "
                + refusals + " stopped at a refusal; outcomes " + statuses);
        assertTrue(refusals > 0 && refusals < 40, "the scenarios include both refused and complete runs: " + refusals);
    }

    /**
     * Each kind of refusal in the middle of a batch: the events before it are applied, it is refused with nothing
     * of it written, the events after it are not looked at, and the outcome list ends with it.
     */
    @Test
    void aRefusalInTheMiddleOfABatchStopsItThere() {
        final Random rnd = new Random(7L);
        final Setup s = setup(rnd);
        // orders 1 (buy) and 2 (sell) of accounts 1 and 2, whatever setup() drew
        s.owner[1] = 1;
        s.buy[1] = true;
        s.amount[1] = 1_000L;
        s.owner[2] = 2;
        s.buy[2] = false;
        s.amount[2] = 10L;
        final Ev t1 = Ev.trade(0, 1L, 1, 2, 1, 2, 100L, 1L);
        final Ev t2 = Ev.trade(0, 2L, 1, 2, 1, 2, 100L, 1L);
        final Ev t3 = Ev.trade(0, 3L, 1, 2, 1, 2, 100L, 1L);
        final Ev release3 = Ev.release(3);
        final Ev tail = Ev.release(1);

        record Case(String name, Ev refused, java.util.function.Consumer<World> damage, Class<?> refusal,
                    TradeStatus status) {
        }
        final List<Case> cases = List.of(
                new Case("gap", Ev.trade(0, 4L, 1, 2, 1, 2, 100L, 1L), w -> { }, null, TradeStatus.GAP),
                new Case("mismatch", Ev.trade(0, 2L, 1, 2, 1, 2, 101L, 1L), w -> { }, null, TradeStatus.MISMATCH),
                new Case("balance limit", Ev.trade(0, 3L, 0, 2, 1, 2, AmountLimits.MAX_ACCOUNT_BALANCE, 1L), w -> { },
                        null, TradeStatus.BALANCE_LIMIT_EXCEEDED),
                new Case("inconsistent trade", Ev.trade(0, 3L, 4, 2, 3, 2, 100L, 1L),
                        w -> damageLocked(w, 4, 3), null, TradeStatus.INCONSISTENT),
                new Case("inconsistent release", Ev.release(4), w -> damageLocked(w, 4, 3),
                        RiskStoreInconsistentException.class, null),
                new Case("corrupt hold", Ev.trade(0, 3L, 5, 2, 4, 2, 100L, 1L), w -> corruptHold(w, 5),
                        IllegalStateException.class, null));
        for (final Case c : cases) {
            s.owner[3] = 4;
            s.buy[3] = true;
            s.amount[3] = 500L;
            s.owner[4] = 3;
            s.buy[4] = true;
            s.amount[4] = 700L;
            s.owner[5] = 4;
            s.buy[5] = true;
            s.amount[5] = 200L;
            final List<Ev> scenario = List.of(t1, release3, t2, c.refused(), t3, tail);
            final boolean redisOnly = c.name().startsWith("inconsistent") || c.name().equals("corrupt hold");
            final Run run = redisOnly ? runRedisOnly(s, scenario, c.damage()) : runEverywhere(s, scenario, c.damage());
            final List<SyncOutcome> out = run.outcomes();
            assertEquals(4, out.size(), c.name() + ": stopped at the fourth event " + describe(run.batch(), out));
            for (int i = 0; i < 3; i++) {
                assertTrue(out.get(i).passed(), c.name() + ": event " + i + " was applied");
            }
            final SyncOutcome refused = out.get(3);
            assertFalse(refused.passed(), c.name());
            if (c.refusal() != null) {
                assertInstanceOf(c.refusal(), refused.refusal(), c.name());
            } else {
                assertNull(refused.refusal(), c.name());
                assertEquals(c.status(), refused.trade().status(), c.name());
            }
            assertEquals("2", String.valueOf(Long.parseLong(redis.hget(RedisBalanceHoldStore.LAST_TRADE_KEY,
                    String.valueOf(run.batch().symbol(0)))) & ((1L << 40) - 1L)), c.name() + ": the mark is trade 2's");
            assertNotNull(redis.hget("hold:" + run.batch().order(1), "amount"),
                    c.name() + ": the release after the refusal did not run");
        }
    }

    /** {@link #runEverywhere} without the twin: for damage only Redis can be given (a key written by hand). */
    private static Run runRedisOnly(final Setup setup, final List<Ev> scenario,
                                    final java.util.function.Consumer<World> damage) {
        final World batch = new World(store);
        final World oneByOne = new World(store);
        for (final World w : List.of(batch, oneByOne)) {
            prepare(w, setup);
            damage.accept(w);
        }
        final List<SyncOutcome> b = store.applyInOrder(batch.events(scenario));
        try {
            final List<SyncOutcome> o = BalanceHoldStore.applyOneByOne(store, oneByOne.events(scenario));
            assertEquals(describe(oneByOne, o), describe(batch, b), "batch vs one by one, event by event");
        } catch (final io.lettuce.core.RedisCommandExecutionException e) {
            // One by one, a corrupt hold is an error reply of the trade script, thrown at that event; the batch
            // reports the same reply as the event's refusal. Either way that event and the rest were not applied.
            assertTrue(e.getMessage().contains("corrupt amount"), e.getMessage());
            assertTrue(b.get(b.size() - 1).refusal().getMessage().contains("corrupt amount"));
        }
        assertEquals(redisState(oneByOne), redisState(batch), "batch vs one by one: every key");
        return new Run(batch, oneByOne, null, b);
    }

    /** The account of order {@code o}'s hold has only {@code locked} locked: a store written outside the scripts. */
    private static void damageLocked(final World w, final int o, final long locked) {
        if (w.target instanceof RedisBalanceHoldStore) {
            final Map<String, String> hold = redis.hgetall("hold:" + w.order(o));
            redis.hset("bal:" + hold.get("accountId") + ":" + hold.get("asset"), "locked", String.valueOf(locked));
        }
    }

    private static void corruptHold(final World w, final int o) {
        if (w.target instanceof RedisBalanceHoldStore) {
            redis.hset("hold:" + w.order(o), "amount", "12x");
        }
    }

    /**
     * A batch that stopped at a gap is delivered again from its start (risk sync after a restart whose last commit
     * was lost). (a) The same log again: every event before the refusal is found applied, the refusal comes at the
     * same event, and no key changes. (b) The log with the missing trade in place: batch and one by one end
     * identical, event by event and key by key.
     */
    @Test
    void aPartlyAppliedBatchDeliveredAgainIsAppliedOnce() {
        final Setup s = setup(new Random(11L));
        final List<Ev> log = scenario(new Random(12L), s, 400, false);
        int cut = -1;
        for (int i = log.size() / 3; i < log.size() && cut < 0; i++) {
            if (!log.get(i).release()) {
                for (int j = i + 1; j < log.size(); j++) {
                    if (!log.get(j).release() && log.get(j).symbol() == log.get(i).symbol()) {
                        cut = i;
                        break;
                    }
                }
            }
        }
        assertTrue(cut > 0, "a trade with a later trade of its symbol");
        final List<Ev> holed = new ArrayList<>(log);
        holed.remove(cut);

        final World batch = new World(store);
        final World oneByOne = new World(store);
        prepare(batch, s);
        prepare(oneByOne, s);
        final List<SyncOutcome> first = store.applyInOrder(batch.events(holed));
        assertEquals(TradeStatus.GAP, first.get(first.size() - 1).trade().status(), "the delivery with a hole stops");
        assertTrue(first.size() > cut, "it stops after the hole");

        // (a) the same log again
        final Map<String, String> afterFirst = redisState(batch);
        final List<SyncOutcome> repeat = store.applyInOrder(batch.events(holed));
        assertEquals(first.size(), repeat.size(), "the refusal comes at the same event");
        for (int i = 0; i < repeat.size() - 1; i++) {
            final SyncOutcome o = repeat.get(i);
            if (o.trade() != null) {
                assertEquals(TradeStatus.ALREADY_APPLIED, o.trade().status(), "event " + i + " was applied before");
            } else {
                assertFalse(o.release().released(), "event " + i + ": that hold was released before");
            }
        }
        assertEquals(TradeStatus.GAP, repeat.get(repeat.size() - 1).trade().status());
        assertEquals(afterFirst, redisState(batch), "delivering it again changed nothing");

        // (b) the log with the missing trade, delivered from the start
        final List<SyncOutcome> second = store.applyInOrder(batch.events(log));
        BalanceHoldStore.applyOneByOne(store, oneByOne.events(holed));
        final List<SyncOutcome> secondOneByOne = BalanceHoldStore.applyOneByOne(store, oneByOne.events(log));
        assertEquals(log.size(), second.size(), "nothing is refused once the trade is there");
        assertEquals(describe(oneByOne, secondOneByOne), describe(batch, second));
        assertEquals(redisState(oneByOne), redisState(batch));
        for (int i = 0; i < cut; i++) {
            final SyncOutcome o = second.get(i);
            if (o.trade() != null) {
                assertEquals(TradeStatus.ALREADY_APPLIED, o.trade().status(), "event " + i + " was applied before");
            }
        }
        assertEquals(TradeStatus.APPLIED, second.get(cut).trade().status(), "the missing trade is applied");
    }

    /**
     * What one script call per batch buys under appendfsync always, against the alternatives: the same 300 trades
     * as 300 script calls, and as one MULTI/EXEC of 300 script calls. Printed, not asserted (the machine is
     * shared); the batch and MULTI/EXEC each cost one write to the AOF and one fsync, the 300 calls cost 300.
     * MULTI/EXEC is not used: it cannot stop at the first refusal (every queued script runs).
     */
    @Test
    void timeOfThreeHundredTradesAsSeparateCallsMultiExecAndOneBatch() {
        final Setup s = setup(new Random(3L));
        final List<Ev> trades = new ArrayList<>();
        for (int n = 1; n <= 300; n++) {
            trades.add(Ev.trade(0, n, 0, 0, 1, 2, 10L, 1L));
        }
        final World separate = new World(store);
        final World multi = new World(store);
        final World batch = new World(store);
        for (final World w : List.of(separate, multi, batch)) {
            prepare(w, s);
        }
        long t0 = System.nanoTime();
        BalanceHoldStore.applyOneByOne(store, separate.events(trades));
        final long separateMs = (System.nanoTime() - t0) / 1_000_000L;

        final String sha = redis.scriptLoad(RedisBalanceHoldStore.loadClasspathResource("/redis/apply_trade.lua"));
        t0 = System.nanoTime();
        redis.multi();
        for (final SyncEvent e : multi.events(trades)) {
            final SyncEvent.Trade t = (SyncEvent.Trade) e;
            final String[][] ka = RedisBalanceHoldStore.tradeKeysAndArgs(t.symbolId(), t.tradeId(), t.buyOrderId(),
                    t.sellOrderId(), t.buyerAccountId(), t.sellerAccountId(), t.quoteAsset(), t.baseAsset(),
                    t.notional(), t.qty());
            redis.evalsha(sha, ScriptOutputType.MULTI, ka[0], ka[1]);
        }
        redis.exec();
        final long multiMs = (System.nanoTime() - t0) / 1_000_000L;

        t0 = System.nanoTime();
        store.applyInOrder(batch.events(trades));
        final long batchMs = (System.nanoTime() - t0) / 1_000_000L;

        assertEquals(redisState(separate), redisState(batch));
        assertEquals(redisState(separate), redisState(multi));
        System.out.println("300 trades: separate script calls " + separateMs + " ms, MULTI/EXEC of the calls "
                + multiMs + " ms, one batch call " + batchMs + " ms (appendfsync "
                + redis.configGet("appendfsync").get("appendfsync") + ")");
    }
}
