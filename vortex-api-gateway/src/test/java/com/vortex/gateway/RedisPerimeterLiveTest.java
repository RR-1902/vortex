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
                connection.sync().del(RUN + ":pending", RUN + ":pending-claims", RUN + ":order-seq",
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
                final long started = System.currentTimeMillis();
                final int issued = 400;
                final long first = ids.next();
                long last = first;
                for (int i = 1; i < issued; i++) {
                    final long id = ids.next();
                    assertTrue(id > last);
                    last = id;
                }
                // The guarantee holds for a long-run rate below RedisOrderIdAllocator.IDS_PER_MILLISECOND; make
                // sure this loop, however fast the machine, stayed inside it before taking the key away.
                final long minElapsed = issued / 8 + 2;
                while (System.currentTimeMillis() - started < minElapsed) {
                    Thread.sleep(1L);
                }

                redis.del(key); // lost
                final long afterLoss = ids.next();
                assertTrue(afterLoss > last, "after losing the key: " + afterLoss + " must be above " + last);

                redis.set(key, String.valueOf(first)); // rolled back to the first id ever issued
                final long afterRollback = ids.next();
                assertTrue(afterRollback > afterLoss, "after a rollback: " + afterRollback + " vs " + afterLoss);

                redis.set(key, "0"); // reset
                assertTrue(ids.next() > afterRollback);
                redis.del(key);
            } finally {
                client.shutdown();
            }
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
