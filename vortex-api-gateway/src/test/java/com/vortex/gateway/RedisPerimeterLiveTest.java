package com.vortex.gateway;

import com.vortex.contracts.OrderCommandMessage;
import com.vortex.contracts.SymbolConfig;
import com.vortex.contracts.VortexWireCodec;
import com.vortex.gateway.IdempotencyStore.ClaimResult;
import com.vortex.gateway.IdempotencyStore.PendingIntent;
import com.vortex.risk.BalanceHoldStore.Balance;
import com.vortex.risk.PreTradeRiskService;
import com.vortex.risk.RedisBalanceHoldStore;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * The gateway's shared state against the real Redis from docker-compose, always through two client instances
 * standing in for two gateway processes. Skipped unless {@code VORTEX_LIVE=1}.
 *
 * <p>Each run uses its own pending index and key prefix, so it neither sees nor disturbs other runs or a gateway
 * using the same Redis. The allocator tests use private order sequences; the end-to-end test must not use
 * one, because holds and their tombstones are keyed by order id for the whole Redis: an id from a private
 * sequence would repeat an id some earlier run already used (and the hold store would, rightly, refuse it).
 */
class RedisPerimeterLiveTest {
    private static final String REDIS_URL = System.getenv().getOrDefault("VORTEX_REDIS_URL", "redis://127.0.0.1:6379");
    private static final String RUN = "gwlive-" + System.currentTimeMillis();
    private static final byte[] SECRET = "vortex-redis-perimeter-live-test-32-b!".getBytes(StandardCharsets.UTF_8);
    private static final SymbolConfig BTC_USD = new SymbolConfig(1, "BTC-USD", "BTC", "USD", 100L, 1L);
    private static final Duration TTL = Duration.ofMinutes(2);

    private static RedisPerimeterClient gatewayA;
    private static RedisPerimeterClient gatewayB;

    @BeforeAll
    static void connect() {
        assumeTrue("1".equals(System.getenv("VORTEX_LIVE")), "live infra tests disabled");
        gatewayA = new RedisPerimeterClient(REDIS_URL, RUN + ":pending", RUN + ":order-seq");
        gatewayB = new RedisPerimeterClient(REDIS_URL, RUN + ":pending", RUN + ":order-seq");
    }

    @AfterAll
    static void close() {
        if (gatewayA != null) {
            gatewayA.close();
        }
        if (gatewayB != null) {
            gatewayB.close();
        }
        if (gatewayA != null) {
            // The idempotency and rate-limit keys expire by themselves; these would not.
            final io.lettuce.core.RedisClient client = io.lettuce.core.RedisClient.create(REDIS_URL);
            try (var connection = client.connect()) {
                connection.sync().del(RUN + ":pending", RUN + ":pending-claims", RUN + ":pending-nowait",
                        RUN + "-nowait", RUN + "-nowait-noscript", RUN + ":order-seq",
                        "credited:" + RUN + "-fund");
            } finally {
                client.shutdown();
            }
        }
    }

    @Test
    void rateLimitIsSharedAcrossGatewayInstances() {
        final int limit = 25;
        final RateLimiter a = new RedisRateLimiter(gatewayA, limit, 60_000L);
        final RateLimiter b = new RedisRateLimiter(gatewayB, limit, 60_000L);
        final String key = RUN + ":acct:1";
        final long now = System.currentTimeMillis();

        int allowed = 0;
        for (int i = 0; i < limit + 1; i++) {
            if ((i % 2 == 0 ? a : b).allow(key, now + i).allowed()) {
                allowed++;
            }
        }
        assertEquals(limit, allowed, "N+1 requests split over two gateways: exactly N pass");
        assertFalse(a.allow(key, now + 100).allowed());
        assertFalse(b.allow(key, now + 100).allowed());
        assertTrue(a.allow(RUN + ":acct:2", now).allowed(), "another account has its own window");
        assertTrue(b.allow(key, now + 60_001L + limit).allowed(), "the window slides");
    }

    @Test
    void rateLimitHoldsUnderConcurrencyFromTwoInstances() throws Exception {
        final int limit = 40, threads = 8, perThread = 50;
        final RateLimiter[] limiters = {new RedisRateLimiter(gatewayA, limit, 60_000L),
                new RedisRateLimiter(gatewayB, limit, 60_000L)};
        final String key = RUN + ":acct:burst";
        final long now = System.currentTimeMillis();
        final ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            final List<Future<Integer>> results = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                final RateLimiter limiter = limiters[t % 2];
                results.add(pool.submit(() -> {
                    int ok = 0;
                    for (int i = 0; i < perThread; i++) {
                        if (limiter.allow(key, now).allowed()) {
                            ok++;
                        }
                    }
                    return ok;
                }));
            }
            int allowed = 0;
            for (final Future<Integer> f : results) {
                allowed += f.get(30, TimeUnit.SECONDS);
            }
            assertEquals(limit, allowed, threads * perThread + " concurrent requests: exactly the limit pass");
        } finally {
            pool.shutdownNow();
        }
    }

    /** Two allocators on one key (two gateways), 16 threads: no id twice, and every caller sees ids increase. */
    @Test
    void orderIdsAreUniqueAndIncreasingAcrossGatewayInstancesUnderConcurrency() throws Exception {
        final OrderIdAllocator a = new RedisOrderIdAllocator(gatewayA);
        final OrderIdAllocator b = new RedisOrderIdAllocator(gatewayB);
        final long before = System.currentTimeMillis();
        final long first = a.next();
        assertTrue(first >= (before - 5_000L) * RedisOrderIdAllocator.IDS_PER_MILLISECOND,
                "a fresh sequence starts on the clock floor, not at 1: " + first);
        final long second = b.next();
        final long third = a.next();
        assertTrue(second > first && third > second, "alternating gateways still get increasing ids");

        final int threads = 16, perThread = 500;
        final Set<Long> seen = Collections.synchronizedSet(new HashSet<>());
        final ExecutorService pool = Executors.newFixedThreadPool(threads);
        final CountDownLatch go = new CountDownLatch(1);
        try {
            final List<Future<Boolean>> results = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                final OrderIdAllocator alloc = t % 2 == 0 ? a : b;
                results.add(pool.submit(() -> {
                    go.await();
                    long prev = third;
                    boolean increasing = true;
                    for (int i = 0; i < perThread; i++) {
                        final long id = alloc.next();
                        increasing &= id > prev;
                        prev = id;
                        seen.add(id);
                    }
                    return increasing;
                }));
            }
            go.countDown();
            for (final Future<Boolean> f : results) {
                assertTrue(f.get(60, TimeUnit.SECONDS), "each caller sees strictly increasing ids");
            }
        } finally {
            pool.shutdownNow();
        }
        assertEquals(threads * perThread, seen.size(), "no id was handed out twice");
    }

    /**
     * The sequence key is lost (Redis restored from an older backup, an AOF tail lost in a power cut, an
     * operator's DEL) or rolled back to an older value. With a plain INCR the ids start again at 1 and every id
     * ever issued is issued a second time. The time-based floor restarts the sequence above all of them.
     */
    @Test
    void losingOrRollingBackTheSequenceNeverReissuesAnId() throws Exception {
        final String key = RUN + ":order-seq-loss";
        try (RedisPerimeterClient gateway = new RedisPerimeterClient(REDIS_URL, RUN + ":pending", key)) {
            final OrderIdAllocator ids = new RedisOrderIdAllocator(gateway);
            final io.lettuce.core.RedisClient client = io.lettuce.core.RedisClient.create(REDIS_URL);
            try (var connection = client.connect()) {
                final var redis = connection.sync();
                final int issued = 400;
                final long first = ids.next();
                long last = first;
                for (int i = 1; i < issued; i++) {
                    final long id = ids.next();
                    assertTrue(id > last);
                    last = id;
                }
                // The guarantee is conditional (see RedisOrderIdAllocator): between the last id issued and the
                // first allocation after the loss, the clock must pass that id, i.e. at least one floor step
                // plus however far a fast loop pushed the sequence ahead. Any real loss takes far longer; a
                // test has to wait for it explicitly, by Redis' own clock, or it fails on a fast machine.
                awaitFloorAbove(redis, last);

                redis.del(key); // lost
                final long afterLoss = ids.next();
                assertTrue(afterLoss > last, "after losing the key: " + afterLoss + " must be above " + last);

                awaitFloorAbove(redis, afterLoss);
                redis.set(key, String.valueOf(first)); // rolled back to the first id ever issued
                final long afterRollback = ids.next();
                assertTrue(afterRollback > afterLoss, "after a rollback: " + afterRollback + " vs " + afterLoss);

                awaitFloorAbove(redis, afterRollback);
                redis.set(key, "0"); // reset
                final long afterReset = ids.next();
                assertTrue(afterReset > afterRollback, "after a reset: " + afterReset + " vs " + afterRollback);
                redis.del(key);
            } finally {
                client.shutdown();
            }
        }
    }

    /** Blocks until Redis' own clock has moved the floor above {@code id}: no reliance on this machine's speed. */
    private static void awaitFloorAbove(final io.lettuce.core.api.sync.RedisCommands<String, String> redis,
                                        final long id) {
        while (floorNow(redis) <= id) {
            Thread.onSpinWait();
        }
    }

    private static long floorNow(final io.lettuce.core.api.sync.RedisCommands<String, String> redis) {
        final List<String> time = redis.time();
        return RedisOrderIdAllocator.floorAt(Long.parseLong(time.get(0)), Long.parseLong(time.get(1)));
    }

    /**
     * The script's floor is the documented function of Redis TIME, and a sequence whose key is missing starts
     * exactly on it: the id lies between the floor just before the call and the floor just after it.
     */
    @Test
    void aLostSequenceRestartsExactlyOnTheFloorOfRedisTime() {
        final String key = RUN + ":order-seq-floor";
        try (RedisPerimeterClient gateway = new RedisPerimeterClient(REDIS_URL, RUN + ":pending", key)) {
            final io.lettuce.core.RedisClient client = io.lettuce.core.RedisClient.create(REDIS_URL);
            try (var connection = client.connect()) {
                final var redis = connection.sync();
                redis.del(key);
                final long before = floorNow(redis);
                final RedisPerimeterClient.SequenceValue v = gateway.nextOrderIdWithFloor();
                final long after = floorNow(redis);
                assertTrue(before <= v.floor() && v.floor() <= after, before + " <= " + v.floor() + " <= " + after);
                assertEquals(v.floor(), v.id(), "nothing to be ahead of: the first id is the floor");
                assertEquals(0L, v.lead());

                // While the key exists it is a counter that also follows the clock: never below floor or id + 1.
                final RedisPerimeterClient.SequenceValue next = gateway.nextOrderIdWithFloor();
                assertTrue(next.id() > v.id() && next.id() >= next.floor() && next.lead() >= 0L);

                // Pushed far ahead of the clock, it counts by one and reports how far ahead it is.
                redis.set(key, String.valueOf(after + 10_000_000L));
                final RedisPerimeterClient.SequenceValue ahead = gateway.nextOrderIdWithFloor();
                assertEquals(after + 10_000_001L, ahead.id());
                assertEquals(ahead.id() - ahead.floor(), ahead.lead());
                assertTrue(ahead.lead() > 0L);
                redis.del(key);
            } finally {
                client.shutdown();
            }
        }
    }

    /** The demo account sequence uses the same script at one id per millisecond: it survives a loss the same way. */
    @Test
    void aTimeFlooredSequenceAtOneIdPerMillisecondSurvivesLosingItsKey() {
        final String key = RUN + ":account-seq";
        final io.lettuce.core.RedisClient client = io.lettuce.core.RedisClient.create(REDIS_URL);
        try (var connection = client.connect()) {
            final var redis = connection.sync();
            redis.set(key, "5000000017"); // what the previous INCR-based counter left behind
            final long first = gatewayA.nextTimeFlooredId(key, 1).id();
            assertTrue(first > 5_000_000_017L, "jumps from the old counter to the clock: " + first);
            final long second = gatewayB.nextTimeFlooredId(key, 1).id();
            assertTrue(second > first);

            while (millisNow(redis) <= second) { // one floor step of this sequence is a millisecond
                Thread.onSpinWait();
            }
            redis.del(key);
            final long afterLoss = gatewayA.nextTimeFlooredId(key, 1).id();
            assertTrue(afterLoss > second, "after losing the key: " + afterLoss + " must be above " + second);
            assertThrows(io.lettuce.core.RedisCommandExecutionException.class, () -> gatewayA.nextTimeFlooredId(key, 0));
            assertThrows(io.lettuce.core.RedisCommandExecutionException.class,
                    () -> gatewayA.nextTimeFlooredId(key, 1_001));
            redis.del(key);
        } finally {
            client.shutdown();
        }
    }

    private static long millisNow(final io.lettuce.core.api.sync.RedisCommands<String, String> redis) {
        final List<String> time = redis.time();
        return Long.parseLong(time.get(0)) * 1_000L + Long.parseLong(time.get(1)) / 1_000L;
    }

    @Test
    void lookupReadsAKeyWithoutClaimingItAndBindOnceKeepsTheFirstValue() {
        final String idem = RUN + ":idem:lookup", bound = RUN + ":bind";
        assertEquals(java.util.Optional.empty(), gatewayA.lookup(idem, 1L));
        assertEquals(0, gatewayA.stalePending(Long.MAX_VALUE / 2, 5L, 10).stream()
                .filter(p -> p.key().equals(idem)).count(), "a lookup must not create or index the key");
        assertTrue(gatewayA.claim(idem, "I|lookup", TTL, 2L).claimed());
        assertEquals(java.util.Optional.of("I|lookup"), gatewayB.lookup(idem, 3L));
        gatewayB.complete(idem, "D|202|ACCEPTED:9", TTL, 4L);
        assertEquals(java.util.Optional.of("D|202|ACCEPTED:9"), gatewayA.lookup(idem, 5L));

        assertEquals("fp-1", gatewayA.bindOnce(bound, "fp-1"));
        assertEquals("fp-1", gatewayB.bindOnce(bound, "fp-1"), "the same value again");
        assertEquals("fp-1", gatewayB.bindOnce(bound, "fp-2"), "a different value does not replace the first");
        final io.lettuce.core.RedisClient client = io.lettuce.core.RedisClient.create(REDIS_URL);
        try (var connection = client.connect()) {
            assertEquals(-1L, connection.sync().ttl(bound), "permanent");
            connection.sync().del(bound, idem);
        } finally {
            client.shutdown();
        }
    }

    @Test
    void claimCompleteAndPendingIndexWorkAcrossInstances() {
        // Its own pending index, so the exact counts below cannot be disturbed by the other tests.
        try (RedisPerimeterClient a = new RedisPerimeterClient(REDIS_URL, RUN + ":pending-claims", RUN + ":order-seq");
             RedisPerimeterClient b = new RedisPerimeterClient(REDIS_URL, RUN + ":pending-claims", RUN + ":order-seq")) {
            claimCompleteAndPendingIndex(a, b);
        }
    }

    private static void claimCompleteAndPendingIndex(final RedisPerimeterClient gatewayA,
                                                     final RedisPerimeterClient gatewayB) {
        final String k1 = RUN + ":idem:1", k2 = RUN + ":idem:2", k3 = RUN + ":idem:3";
        final long t = 1_000_000L;
        assertEquals(new ClaimResult(true, "I|1"), gatewayA.claim(k1, "I|1", TTL, t));
        assertEquals(new ClaimResult(false, "I|1"), gatewayB.claim(k1, "I|other", TTL, t + 1),
                "the second gateway finds the first one's intent");
        assertTrue(gatewayB.claim(k2, "I|2", TTL, t + 10).claimed());
        assertTrue(gatewayA.claim(k3, "I|3", Duration.ofSeconds(1), t + 20).claimed());
        assertEquals(3, gatewayA.pendingCount());

        assertEquals(List.of(), gatewayB.stalePending(t - 1, t + 100, 10));
        assertEquals(List.of(new PendingIntent(k1, "I|1")), gatewayB.stalePending(t + 15, t + 100, 1));
        assertEquals(List.of(new PendingIntent(k2, "I|2")), gatewayA.stalePending(t + 15, t + 101, 10),
                "k1 was leased by the other sweeper a moment ago");

        gatewayB.complete(k2, "D|202|ACCEPTED:2", TTL, t + 200);
        assertEquals(new ClaimResult(false, "D|202|ACCEPTED:2"), gatewayA.claim(k2, "I|x", TTL, t + 201));
        assertEquals(2, gatewayA.pendingCount(), "completing removes the key from the pending index");

        // k3's intent expires (1 s TTL): the sweep drops its index entry instead of returning a dead key.
        sleep(1_500L);
        assertEquals(List.of(new PendingIntent(k1, "I|1")), gatewayA.stalePending(t + 10_000, t + 10_000, 10));
        assertEquals(1, gatewayB.pendingCount());
        gatewayA.complete(k1, "D|422|RISK_REJECTED:X", TTL, t + 10_001);
        assertEquals(0, gatewayB.pendingCount());
    }

    @Test
    void onlyOneOfManyConcurrentClaimsWinsAndAllSeeTheWinnersIntent() throws Exception {
        final String key = RUN + ":idem:race";
        final int threads = 16;
        final ExecutorService pool = Executors.newFixedThreadPool(threads);
        final CountDownLatch go = new CountDownLatch(1);
        try {
            final List<Future<ClaimResult>> results = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                final int n = t;
                results.add(pool.submit(() -> {
                    go.await();
                    return (n % 2 == 0 ? gatewayA : gatewayB).claim(key, "I|" + n, TTL, 5_000L);
                }));
            }
            go.countDown();
            int winners = 0;
            final Set<String> payloads = new HashSet<>();
            for (final Future<ClaimResult> f : results) {
                final ClaimResult r = f.get(30, TimeUnit.SECONDS);
                winners += r.claimed() ? 1 : 0;
                payloads.add(r.payload());
            }
            assertEquals(1, winners);
            assertEquals(1, payloads.size(), "every caller is handed the same intent");
        } finally {
            pool.shutdownNow();
            gatewayA.complete(key, "D|202|ACCEPTED:0", Duration.ofSeconds(1), 0L);
        }
    }

    /**
     * ADR 0020: a response stored without waiting is on the client's one connection, so the client's next command
     * (a retry of the same key) is executed after it; and it survives the script cache being gone (NOSCRIPT, then
     * EVAL), as the waited-for completion does.
     */
    @Test
    void aResponseStoredWithoutWaitingIsSeenByTheNextCommandOfTheSameClient() throws Exception {
        // A pending index of its own, so listing it below re-stamps nothing another test of this class is waiting on.
        try (RedisPerimeterClient client = new RedisPerimeterClient(REDIS_URL, RUN + ":pending-nowait",
                RUN + ":order-seq")) {
            final String key = RUN + "-nowait";
            final long now = System.currentTimeMillis();
            assertTrue(client.claim(key, "I2|1|0|x|y", TTL, now).claimed());
            client.completeWithoutWaiting(key, "D2|-|202|ACCEPTED:1", TTL, now);
            assertEquals("D2|-|202|ACCEPTED:1", client.lookup(key, now).orElseThrow(), "ordered before the lookup");

            final String other = RUN + "-nowait-noscript";
            assertTrue(client.claim(other, "I2|2|0|x|y", TTL, now).claimed());
            client.forgetCompletionScriptForTest();
            client.completeWithoutWaiting(other, "D2|-|202|ACCEPTED:2", TTL, now);
            final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (!client.lookup(other, now).orElseThrow().startsWith("D2|") && System.nanoTime() < deadline) {
                Thread.sleep(5L);
            }
            assertEquals("D2|-|202|ACCEPTED:2", client.lookup(other, now).orElseThrow(), "stored through EVAL");
            assertEquals(0L, client.completionFailures());
            assertTrue(client.stalePending(Long.MAX_VALUE, now, 100).stream()
                    .noneMatch(p -> p.key().equals(key) || p.key().equals(other)), "no longer pending");
        }
    }

    /**
     * The whole design end to end on Redis: gateway A reserves funds, fails to reach the order log and "dies";
     * the client never retries. Gateway B's sweeper finds the intent in the shared pending index and finishes
     * it with the same order id; a late client retry at gateway B replays that outcome.
     */
    @Test
    void anotherGatewaysSweeperFinishesAnAbandonedRequestWithTheSameOrderId() {
        final long acct = 7_000_000_000_000L + System.currentTimeMillis();
        final JwtVerifier jwt = new JwtVerifier(SECRET);
        final List<OrderCommandMessage> log = Collections.synchronizedList(new ArrayList<>());
        final AtomicBoolean logDown = new AtomicBoolean(true);
        // Real order ids: both gateways draw from the deployment's one sequence (see the class comment).
        try (RedisBalanceHoldStore holds = new RedisBalanceHoldStore(REDIS_URL);
             RedisPerimeterClient gatewayA = new RedisPerimeterClient(REDIS_URL, RUN + ":pending",
                     RedisPerimeterClient.DEFAULT_ORDER_SEQUENCE_KEY);
             RedisPerimeterClient gatewayB = new RedisPerimeterClient(REDIS_URL, RUN + ":pending",
                     RedisPerimeterClient.DEFAULT_ORDER_SEQUENCE_KEY)) {
            assertTrue(holds.creditAvailableOnce(RUN + "-fund", acct, "USD", 100_000L));
            final PreTradeRiskService risk = new PreTradeRiskService(holds, Map.of("BTC-USD", BTC_USD));
            final ApiGatewayPipeline a = new ApiGatewayPipeline(jwt, new RedisRateLimiter(gatewayA, 1_000, 1_000L),
                    gatewayA, new RedisOrderIdAllocator(gatewayA), risk, cmd -> {
                        if (logDown.get()) {
                            throw new IllegalStateException("Kafka unavailable");
                        }
                        log.add(cmd);
                    }, Duration.ofMinutes(2), Duration.ofMinutes(5));
            final ApiGatewayPipeline b = new ApiGatewayPipeline(jwt, new RedisRateLimiter(gatewayB, 1_000, 1_000L),
                    gatewayB, new RedisOrderIdAllocator(gatewayB), risk, log::add,
                    Duration.ofMinutes(2), Duration.ofMinutes(5));

            final Instant now = Instant.now();
            final String token = "Bearer " + jwt.issueToken(acct, now.plusSeconds(600));
            final OrderCommandMessage order = new OrderCommandMessage("e-live", "NEW_ORDER", 1, "BTC-USD", 123L, 0L,
                    "BUY", "LIMIT", "GTC", "CANCEL_RESTING", 10_000L, 2L, System.nanoTime(), 0L);
            final String key = RUN + "-abandoned";

            assertEquals(503, a.submitOrder(token, key, order, 0L, now).statusCode());
            assertEquals(new Balance(80_000L, 20_000L), holds.getBalance(acct, "USD"), "held, but not logged");
            assertTrue(log.isEmpty());

            logDown.set(false);
            final PendingIntentRecovery sweeperB = new PendingIntentRecovery(b, gatewayB, Duration.ofSeconds(30), 100,
                    Duration.ofSeconds(1));
            assertEquals(0, sweeperB.runOnce(now.toEpochMilli() + 1_000L), "not stale yet");
            final long later = now.toEpochMilli() + 31_000L;
            // Other tests in this class leave no stale intents behind, but count only what this one needs.
            assertTrue(sweeperB.runOnce(later) >= 1);
            assertEquals(1, log.size(), "the abandoned order is now in the log");
            final long id = log.get(0).orderId();
            assertTrue(id > 0 && id != 123L, "gateway-assigned id, not the client's 123");
            assertEquals(acct, log.get(0).accountId());
            assertEquals(new Balance(80_000L, 20_000L), holds.getBalance(acct, "USD"), "reserved exactly once");

            final var late = b.submitOrder(token, key, order, 0L, now.plusSeconds(40));
            assertEquals(202, late.statusCode(), late.body());
            assertEquals(id, late.acceptedOrderId().orElseThrow());
            assertEquals(1, log.size(), "the late retry is a replay, not a second order");

            // A different key is a different order with a newer id.
            final var other = b.submitOrder(token, key + "-2", order, 0L, now.plusSeconds(41));
            assertTrue(other.acceptedOrderId().orElseThrow() > id);
            assertArrayEquals(VortexWireCodec.encodeOrderCommand(log.get(0)),
                    VortexWireCodec.encodeOrderCommand(new OrderCommandMessage(order.eventId(), order.commandType(),
                            order.symbolId(), order.symbol(), id, acct, order.side(), order.orderType(),
                            order.timeInForce(), order.stpMode(), order.price(), order.quantity(),
                            order.submitTimeNanos(), order.clientSequence())),
                    "the logged command is the stored intent: the client's order with the gateway's id and account");

            // Leave the account as we found it.
            holds.release(id, 0L);
            holds.release(other.acceptedOrderId().orElseThrow(), 0L);
        }
    }

    private static void sleep(final long millis) {
        try {
            Thread.sleep(millis);
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
