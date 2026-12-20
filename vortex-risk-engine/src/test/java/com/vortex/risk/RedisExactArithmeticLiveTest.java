package com.vortex.risk;

import com.vortex.risk.BalanceHoldStore.Balance;
import com.vortex.risk.BalanceHoldStore.ReserveStatus;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisCommandExecutionException;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * The Lua scripts at and beyond the point where a Lua number (a double) stops being exact: 2^53, just above
 * it, and near {@code Long.MAX_VALUE / 2}. Every one of the amount checks here failed against the scripts that
 * compared amounts with {@code tonumber()} (docs/adr/0016). Skipped unless {@code VORTEX_LIVE=1}.
 */
class RedisExactArithmeticLiveTest {
    private static final String REDIS_URL =
            System.getenv().getOrDefault("VORTEX_REDIS_URL", "redis://127.0.0.1:6379");
    private static final long RUN = 5_000_000_000_000_000L + System.currentTimeMillis() % 100_000_000_000L * 10_000L;
    private static final int SYMBOL = 4_000_000 + (int) (System.currentTimeMillis() % 2_000_000L);
    private static final long TWO_53 = 1L << 53;
    /** Balances whose "+ 1" is the same double as the balance itself, plus two below 2^53 as controls. */
    private static final long[] BALANCES = {1_000L, TWO_53 - 1, TWO_53, TWO_53 + 4, 1L << 60,
            Long.MAX_VALUE / 2, (Long.MAX_VALUE / 2) + 1};
    private static RedisBalanceHoldStore store;
    private static TestFunds funds;
    private static RedisClient rawClient;
    private static StatefulRedisConnection<String, String> raw;
    private static final List<String> scratchKeys = new ArrayList<>();

    @BeforeAll
    static void connect() {
        assumeTrue("1".equals(System.getenv("VORTEX_LIVE")), "live infra tests disabled");
        store = new RedisBalanceHoldStore(REDIS_URL);
        funds = new TestFunds(store, SYMBOL, RUN + 9_999L);
        rawClient = RedisClient.create(REDIS_URL);
        raw = rawClient.connect();
    }

    @AfterAll
    static void close() {
        if (store != null) {
            store.close();
            // Only what this run created: its permanent deposit markers, its trade mark and its scratch keys.
            for (final String event : funds.creditEvents()) {
                raw.sync().del("credited:" + event);
            }
            raw.sync().hdel(RedisBalanceHoldStore.LAST_TRADE_KEY, String.valueOf(SYMBOL), String.valueOf(SYMBOL + 1));
            if (!scratchKeys.isEmpty()) {
                raw.sync().del(scratchKeys.toArray(String[]::new));
            }
            raw.close();
            rawClient.shutdown();
        }
    }

    @Test
    void aHoldOneUnitAboveTheBalanceIsRefusedAndTheBalanceIsUntouched() {
        for (int i = 0; i < BALANCES.length; i++) {
            ReserveSemanticsChecks.aHoldOneUnitAboveTheBalanceIsRefused(store, funds, RUN + 100L * i, BALANCES[i]);
        }
    }

    @Test
    void releaseAndTradeLargerThanTheHoldTakeExactlyTheHoldAndDeleteIt() {
        for (int i = 0; i < BALANCES.length; i++) {
            final long base = RUN + 1_000L + 100L * i;
            ReserveSemanticsChecks.askingForMoreThanAHoldHasTakesExactlyTheHold(store, funds, base, BALANCES[i]);
            assertEquals(0L, raw.sync().exists("hold:" + (base + 61), "hold:" + (base + 62)),
                    "a hold spent or released to zero is deleted, not left at zero or below");
        }
    }

    @Test
    void aPartialReleaseTakesExactlyWhatWasAskedEvenWhenItIsTheSameDoubleAsTheHold() {
        // 2^53 and 2^53 + 1 are one double: compared as numbers the request "is not less than" the hold and the
        // whole hold used to be released.
        final long acct = RUN + 2_001L, order = RUN + 2_001L;
        funds.fund(acct, "USD", TWO_53 + 1);
        assertEquals(ReserveStatus.RESERVED, store.reserve(order, acct, "USD", TWO_53 + 1).status());
        final var part = store.release(order, TWO_53);
        assertEquals(TWO_53, part.releasedAmount());
        assertEquals(TWO_53, part.available());
        assertEquals(1L, part.locked());
        assertEquals(new Balance(TWO_53, 1L), store.getBalance(acct, "USD"));
        assertEquals("1", raw.sync().hget("hold:" + order, "amount"));
        assertEquals(1L, store.release(order, 0L).releasedAmount());
    }

    @Test
    void everyReturnedAmountIsExactAboveTwoToThe53() {
        final long acct = RUN + 3_001L, small = RUN + 3_001L, big = RUN + 3_002L;
        funds.fund(acct, "USD", TWO_53 + 2);
        final var one = store.reserve(small, acct, "USD", 1L);
        assertEquals(TWO_53 + 1, one.available(), "2^53 + 1 is not a double: it has to come back as a string");
        assertEquals(1L, one.locked());
        final var dup = store.reserve(small, acct, "USD", 1L);
        assertEquals(ReserveStatus.DUPLICATE_IDEMPOTENT, dup.status());
        assertEquals(TWO_53 + 1, dup.available());

        final var rest = store.reserve(big, acct, "USD", TWO_53 + 1);
        assertEquals(ReserveStatus.RESERVED, rest.status());
        assertEquals(0L, rest.available());
        assertEquals(TWO_53 + 2, rest.locked());

        final var back = store.release(big, 0L);
        assertEquals(TWO_53 + 1, back.releasedAmount());
        assertEquals(TWO_53 + 1, back.available());
        assertEquals(1L, back.locked());
        final var refused = store.reserve(RUN + 3_003L, acct, "USD", TWO_53 + 2);
        assertEquals(ReserveStatus.INSUFFICIENT_FUNDS, refused.status());
        assertEquals(TWO_53 + 1, refused.available());
    }

    @Test
    void aTradeLargerThanBothHoldsSpendsExactlyBothAndCreditsTheTradeAmounts() {
        final long buyer = RUN + 4_001L, seller = RUN + 4_002L, buyOrder = RUN + 4_001L, sellOrder = RUN + 4_002L;
        funds.fund(buyer, "USD", TWO_53);
        funds.fund(seller, "BTC", TWO_53 + 2);
        assertEquals(ReserveStatus.RESERVED, store.reserve(buyOrder, buyer, "USD", TWO_53).status());
        assertEquals(ReserveStatus.RESERVED, store.reserve(sellOrder, seller, "BTC", TWO_53 + 2).status());

        assertTrue(store.applyTrade(SYMBOL + 1, 1L, buyOrder, sellOrder, buyer, seller,
                "USD", "BTC", TWO_53 + 1, TWO_53 + 3));
        assertEquals(new Balance(0L, 0L), store.getBalance(buyer, "USD"), "the buy hold was 2^53, the trade 2^53 + 1");
        assertEquals(new Balance(0L, 0L), store.getBalance(seller, "BTC"));
        assertEquals(new Balance(TWO_53 + 1, 0L), store.getBalance(seller, "USD"));
        assertEquals(new Balance(TWO_53 + 3, 0L), store.getBalance(buyer, "BTC"));
        assertEquals(0L, raw.sync().exists("hold:" + buyOrder, "hold:" + sellOrder));
    }

    @Test
    void theTradeMarkAndTheDepositMarkerNeverExpire() {
        final long acct = RUN + 5_001L;
        final String deposit = "exact-dep-" + RUN;
        scratchKeys.add("credited:" + deposit);
        assertTrue(store.creditAvailableOnce(deposit, acct, "USD", 5L));
        assertEquals(-1L, raw.sync().ttl("credited:" + deposit), "a deposit marker with a TTL is a future re-credit");
        assertFalse(store.creditAvailableOnce(deposit, acct, "USD", 5L));

        // A marker written by the previous version still has a TTL; meeting it again makes it permanent.
        final String old = "exact-dep-old-" + RUN;
        scratchKeys.add("credited:" + old);
        raw.sync().setex("credited:" + old, 600L, "1");
        assertFalse(store.creditAvailableOnce(old, acct, "USD", 5L));
        assertEquals(-1L, raw.sync().ttl("credited:" + old));
        assertEquals(new Balance(5L, 0L), store.getBalance(acct, "USD"));

        funds.spend(TestFunds.NO_ORDER, acct, "USD", 1L);
        assertEquals(-1L, raw.sync().ttl(RedisBalanceHoldStore.LAST_TRADE_KEY));
        assertEquals(19, raw.sync().hget(RedisBalanceHoldStore.LAST_TRADE_KEY, String.valueOf(SYMBOL)).length());
        assertEquals(0L, raw.sync().exists("applied:sym-" + SYMBOL + "-trade-1"), "no per-event marker is written");
    }

    /** Java always sends {@code String.valueOf(long)}; the scripts still refuse anything else, changing nothing. */
    @Test
    void theScriptsRejectAmountsThatAreNotCanonicalIntegers() {
        final RedisCommands<String, String> redis = raw.sync();
        final String bal = "bal:" + (RUN + 6_001L) + ":USD", hold = "hold:" + (RUN + 6_001L),
                seen = "ordseen:" + (RUN + 6_001L), marker = "credited:exact-bad-" + RUN,
                marks = "risk:last-trade:test-" + RUN;
        scratchKeys.addAll(List.of(bal, hold, seen, marker, marks));
        redis.hset(bal, "available", "1000");
        final String reserve = RedisBalanceHoldStore.loadClasspathResource("/redis/reserve_balance.lua");
        final String release = RedisBalanceHoldStore.loadClasspathResource("/redis/release_balance.lua");
        final String credit = RedisBalanceHoldStore.loadClasspathResource("/redis/credit_once.lua");
        final String trade = RedisBalanceHoldStore.loadClasspathResource("/redis/apply_trade.lua");

        for (final String bad : new String[]{"0", "-5", "007", "1.0", "1e3", " 7", "7 ", "+7", "", "0x10",
                "12345678901234567890"}) {
            final List<Object> r = redis.eval(reserve, ScriptOutputType.MULTI, new String[]{bal, hold, seen},
                    bad, "USD", "1", "0", "60");
            assertEquals(-1L, r.get(0), "reserve of '" + bad + "'");
            final List<Object> c = redis.eval(credit, ScriptOutputType.MULTI, new String[]{marker, bal}, bad);
            assertEquals(-1L, c.get(0), "credit of '" + bad + "'");
            assertThrows(RedisCommandExecutionException.class, () -> redis.eval(trade, ScriptOutputType.MULTI,
                    new String[]{marks, hold, hold + "-s", bal, bal, bal, bal}, bad, "1", "1", "0000000000000000001"));
        }
        assertEquals(0L, redis.exists(hold, seen, marker, marks), "a refused call writes nothing");

        // release: "0" means everything, so it is valid there; the rest is refused before the hold is looked at
        redis.eval(reserve, ScriptOutputType.MULTI, new String[]{bal, hold, seen}, "400", "USD", "1", "0", "60");
        for (final String bad : new String[]{"-5", "007", "1.0", "1e3", "", "12345678901234567890"}) {
            final List<Object> r = redis.eval(release, ScriptOutputType.MULTI, new String[]{bal, hold}, bad);
            assertEquals(-1L, r.get(0), "release of '" + bad + "'");
        }
        // a trade id that is not 19 digits, or zero, is an error, not "already applied"
        for (final String badId : new String[]{"1", "00000000000000000001", "0000000000000000000", "000000000000000000x"}) {
            assertThrows(RedisCommandExecutionException.class, () -> redis.eval(trade, ScriptOutputType.MULTI,
                    new String[]{marks, hold, hold + "-s", bal, bal, bal, bal}, "1", "1", "1", badId));
        }
        assertEquals("600", redis.hget(bal, "available"));
        assertEquals("400", redis.hget(bal, "locked"));
        assertEquals("400", redis.hget(hold, "amount"));
        assertEquals(0L, redis.exists(marks));
    }

    /** An amount of 19 digits inside the pattern but outside 64 bits fails in HINCRBY before anything is written. */
    @Test
    void anAmountBeyondSixtyFourBitsFailsWithoutChangingAnything() {
        final RedisCommands<String, String> redis = raw.sync();
        final String bal = "bal:" + (RUN + 7_001L) + ":USD", hold = "hold:" + (RUN + 7_001L),
                seen = "ordseen:" + (RUN + 7_001L);
        scratchKeys.addAll(List.of(bal, hold, seen));
        redis.hset(bal, "available", "1000");
        final String reserve = RedisBalanceHoldStore.loadClasspathResource("/redis/reserve_balance.lua");
        assertThrows(RedisCommandExecutionException.class, () -> redis.eval(reserve, ScriptOutputType.MULTI,
                new String[]{bal, hold, seen}, "9999999999999999999", "USD", "1", "0", "60"));
        assertEquals("1000", redis.hget(bal, "available"));
        assertEquals(0L, redis.exists(hold, seen));
    }

    @Test
    void tradeIdsArePaddedToNineteenDigits() {
        assertEquals("0000000000000000001", RedisBalanceHoldStore.paddedTradeId(1L));
        assertEquals("0000001099511627777", RedisBalanceHoldStore.paddedTradeId((1L << 40) | 1L));
        assertEquals("9223372036854775807", RedisBalanceHoldStore.paddedTradeId(Long.MAX_VALUE));
    }
}
