package com.vortex.risk;

import io.lettuce.core.LettuceFutures;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisFuture;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * ADR 0022: {@code apply_trade.lua} decides small amounts by comparing them (the short way) and all others by exact
 * writes that are undone (the long way). Both must give the same reply and leave the same keys. Each case runs the
 * script as shipped and the same script with the short way switched off, on two copies of one random state that is
 * drawn around the boundaries: empty and missing fields, a hold equal to, just below and just above the trade, too
 * little locked, 15 and 16 digits, amounts above 2^53. Skipped unless {@code VORTEX_LIVE=1}.
 */
class RedisTradeShortWayLiveTest {
    private static final String REDIS_URL =
            System.getenv().getOrDefault("VORTEX_REDIS_URL", "redis://127.0.0.1:6379");
    private static final String LIMIT = "2305843009213693951";
    private static final String SWITCH = "local EXACT_DIGITS = 15";

    private static RedisClient client;
    private static StatefulRedisConnection<String, String> connection;
    private static RedisCommands<String, String> redis;
    private static String shipped;
    private static String longWayOnly;

    @BeforeAll
    static void connect() {
        assumeTrue("1".equals(System.getenv("VORTEX_LIVE")), "live infra tests disabled");
        client = RedisClient.create(REDIS_URL);
        connection = client.connect();
        redis = connection.sync();
        final String source = RedisBalanceHoldStore.loadClasspathResource("/redis/apply_trade.lua");
        final String off = source.replace(SWITCH, "local EXACT_DIGITS = 0");
        assertNotEquals(source, off, "the switch this test turns off is gone from the script");
        shipped = redis.scriptLoad(source);
        longWayOnly = redis.scriptLoad(off);
    }

    @AfterAll
    static void close() {
        if (client != null) {
            connection.close();
            client.shutdown();
        }
    }

    @Test
    void theShortWayAnswersAndWritesExactlyWhatTheLongWayDoes() {
        final long seed = System.nanoTime();
        final Random rnd = new Random(seed);
        final Map<Long, Integer> statuses = new TreeMap<>();
        for (int from = 0; from < 4_000; from += 500) {
            final List<State> states = new ArrayList<>();
            for (int i = 0; i < 500; i++) {
                states.add(State.random(rnd));
            }
            final List<Outcome> a = runAll(shipped, states);
            final List<Outcome> b = runAll(longWayOnly, states);
            for (int i = 0; i < states.size(); i++) {
                assertEquals(b.get(i), a.get(i), "seed " + seed + ", case " + (from + i) + ": " + states.get(i));
                statuses.merge(a.get(i).status(), 1, Integer::sum);
            }
        }
        for (final long status : new long[]{1, 3, 5}) {
            assertTrue(statuses.getOrDefault(status, 0) > 20, "status " + status + " hardly occurred: " + statuses);
        }
    }

    @Test
    void anOrdinaryTradeTakesTheShortWay() {
        final Map<String, String> balance = Map.of("available", "1000", "locked", "500");
        final State s = new State("100", "3", "200", "3", balance, balance, balance, balance, false, LIMIT);
        assertTrue(calls(shipped, s) * 2 < calls(longWayOnly, s), "the short way no longer saves commands");
    }

    /** Commands one run of the script makes, counted by Redis; other clients can only add to a sample, so the minimum. */
    private static long calls(final String sha, final State state) {
        long least = Long.MAX_VALUE;
        for (int i = 0; i < 20; i++) {
            final String p = "shortway:" + UUID.randomUUID() + ":";
            final String[] keys = state.write(p);
            final long before = processed();
            redis.evalsha(sha, ScriptOutputType.MULTI, keys, state.args());
            least = Math.min(least, processed() - before);
            redis.del(keys);
        }
        return least;
    }

    private static long processed() {
        long sum = 0;
        for (final String line : redis.info("commandstats").split("\r?\n")) {
            if (line.matches("cmdstat_(h|del).*")) {
                sum += Long.parseLong(line.replaceAll("^[^:]*:calls=(\\d+),.*", "$1"));
            }
        }
        return sum;
    }

    private record Outcome(long status, List<String> reply, List<Map<String, String>> keysAfter) {
    }

    /**
     * Every state in keys of its own, all commands sent without waiting in between: one at a time, each write would
     * wait for its own fsync (appendfsync always) and the test would take many minutes.
     */
    private static List<Outcome> runAll(final String sha, final List<State> states) {
        final List<RedisFuture<List<Object>>> replies = new ArrayList<>();
        final List<List<RedisFuture<Map<String, String>>>> after = new ArrayList<>();
        for (final State state : states) {
            final String[] keys = state.write("shortway:" + UUID.randomUUID() + ":");
            replies.add(connection.async().evalsha(sha, ScriptOutputType.MULTI, keys, state.args()));
            final List<RedisFuture<Map<String, String>>> read = new ArrayList<>();
            for (final String key : keys) {
                read.add(connection.async().hgetall(key));
            }
            after.add(read);
            connection.async().del(keys);
        }
        final List<Outcome> out = new ArrayList<>();
        for (int i = 0; i < states.size(); i++) {
            final List<String> reply = await(replies.get(i)).stream().map(String::valueOf).toList();
            final List<Map<String, String>> left = new ArrayList<>();
            for (final RedisFuture<Map<String, String>> f : after.get(i)) {
                left.add(new TreeMap<>(await(f)));
            }
            out.add(new Outcome(Long.parseLong(reply.get(0)), reply, left));
        }
        return out;
    }

    private static <T> T await(final RedisFuture<T> future) {
        return LettuceFutures.awaitOrCancel(future, 30, TimeUnit.SECONDS);
    }

    /** Holds are null when missing; the four balances are the buyer's and seller's locked side, then the credited ones. */
    private record State(String notional, String qty, String buyHold, String sellHold, Map<String, String> buyerQuote,
                         Map<String, String> sellerBase, Map<String, String> sellerQuote,
                         Map<String, String> buyerBase, boolean selfTrade, String limit) {

        static State random(final Random rnd) {
            final int scale = rnd.nextInt(4);
            final long notional = amount(rnd, scale);
            final long qty = amount(rnd, rnd.nextInt(4) == 0 ? scale : 0);
            final String buyHold = hold(rnd, notional);
            final String sellHold = hold(rnd, qty);
            return new State(String.valueOf(notional), String.valueOf(qty), buyHold, sellHold,
                    balance(rnd, near(rnd, buyHold, notional)), balance(rnd, near(rnd, sellHold, qty)),
                    balance(rnd, amount(rnd, scale)), balance(rnd, amount(rnd, 0)), rnd.nextInt(8) == 0,
                    rnd.nextInt(6) == 0 ? String.valueOf(1L + rnd.nextInt(2_000)) : LIMIT);
        }

        private static long amount(final Random rnd, final int scale) {
            return switch (scale) {
                case 0, 1 -> 1L + rnd.nextInt(1_000);
                case 2 -> 999_999_999_999_990L + rnd.nextInt(20); // 15 digits, then 16
                default -> (1L << 53) - 5L + rnd.nextInt(10);
            };
        }

        private static String hold(final Random rnd, final long trade) {
            return switch (rnd.nextInt(6)) {
                case 0 -> null;
                case 1 -> String.valueOf(trade);
                case 2 -> String.valueOf(trade + 1L);
                case 3 -> String.valueOf(Math.max(1L, trade - 1L));
                default -> String.valueOf(1L + (rnd.nextLong() >>> 1) % (trade * 2L));
            };
        }

        /** What the account has locked: usually enough for the hold, sometimes one less than the trade takes. */
        private static long near(final Random rnd, final String hold, final long trade) {
            final long take = hold == null ? trade : Math.min(trade, Long.parseLong(hold));
            return rnd.nextInt(5) == 0 ? take - 1L : take + rnd.nextInt(3);
        }

        private static Map<String, String> balance(final Random rnd, final long locked) {
            final Map<String, String> out = new TreeMap<>();
            if (rnd.nextInt(10) != 0) {
                out.put("locked", String.valueOf(locked));
            }
            if (rnd.nextInt(10) != 0) {
                out.put("available", String.valueOf(rnd.nextInt(1_000)));
            }
            return out;
        }

        String[] write(final String p) {
            final String buyer = selfTrade ? "seller" : "buyer";
            final String[] keys = {p + "marks", p + "hold:buy", p + "hold:sell", p + buyer + ":q", p + "seller:b",
                    p + "seller:q", p + buyer + ":b", p + "hashes"};
            connection.async().hset(keys[0], "7", "0000000000000000041");
            put(keys[1], buyHold == null ? Map.of() : Map.of("amount", buyHold));
            put(keys[2], sellHold == null ? Map.of() : Map.of("amount", sellHold));
            put(keys[5], sellerQuote);
            put(keys[6], buyerBase);
            put(keys[3], buyerQuote);
            put(keys[4], sellerBase);
            return keys;
        }

        private static void put(final String key, final Map<String, String> fields) {
            if (!fields.isEmpty()) {
                connection.async().hset(key, fields);
            }
        }

        String[] args() {
            return new String[]{notional, qty, "7", "0000000000000000042", "0000000000000000041", limit, "print"};
        }
    }
}
