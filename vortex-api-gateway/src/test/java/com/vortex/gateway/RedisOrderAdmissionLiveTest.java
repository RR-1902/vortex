package com.vortex.gateway;

import com.vortex.contracts.OrderCommandMessage;
import com.vortex.contracts.SymbolConfig;
import com.vortex.gateway.OrderAdmission.Admitted;
import com.vortex.gateway.OrderAdmission.Outcome;
import com.vortex.risk.BalanceHoldStore.Balance;
import com.vortex.risk.BalanceHoldStore.ReserveStatus;
import com.vortex.risk.PreTradeRiskService;
import com.vortex.risk.PreTradeRiskService.HoldRequest;
import com.vortex.risk.RedisBalanceHoldStore;
import io.lettuce.core.RedisClient;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;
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
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * ADR 0020: {@code admit_order.lua}, the gateway's rate limit, key claim, order id and reserve as one script, on the
 * real Redis. Each property the separate calls had is checked on the combined call: the key is created holding the
 * complete command with its id; the reserve is made for that id and decides once; an existing key takes no id and
 * reserves nothing; a rate-limited request writes nothing else; of many first requests on one key exactly one takes
 * an id. Skipped unless {@code VORTEX_LIVE=1}.
 *
 * <p>Tests that reserve use the deployment's order sequence (holds and tombstones are keyed by order id across the
 * whole Redis, see {@link RedisPerimeterLiveTest}); tests that count ids use a private sequence and reserve nothing.
 */
class RedisOrderAdmissionLiveTest {
    private static final String REDIS_URL = System.getenv().getOrDefault("VORTEX_REDIS_URL", "redis://127.0.0.1:6379");
    private static final String RUN = "admitlive-" + System.currentTimeMillis();
    private static final byte[] SECRET = "vortex-redis-admission-live-test-32-b!".getBytes(StandardCharsets.UTF_8);
    private static final SymbolConfig BTC_USD = new SymbolConfig(1, "BTC-USD", "BTC", "USD", 100L, 1L);
    private static final AtomicLong NEXT_ACCOUNT = new AtomicLong(8_000_000_000_000L + System.currentTimeMillis() % 1_000_000_000L * 10L);
    private static final Set<String> CLEAN_UP = Collections.synchronizedSet(new HashSet<>());

    private static RedisPerimeterClient perimeter;
    private static RedisBalanceHoldStore holds;
    private static RedisClient raw;
    private static StatefulRedisConnection<String, String> rawConnection;
    private static RedisCommands<String, String> redis;

    @BeforeAll
    static void connect() {
        assumeTrue("1".equals(System.getenv("VORTEX_LIVE")), "live infra tests disabled");
        perimeter = new RedisPerimeterClient(REDIS_URL, RUN + ":pending", RedisPerimeterClient.DEFAULT_ORDER_SEQUENCE_KEY);
        holds = new RedisBalanceHoldStore(REDIS_URL);
        raw = RedisClient.create(REDIS_URL);
        rawConnection = raw.connect();
        redis = rawConnection.sync();
        CLEAN_UP.add(RUN + ":pending");
        CLEAN_UP.add(RUN + ":seq");
    }

    @AfterAll
    static void close() {
        if (perimeter == null) {
            return;
        }
        for (final String key : CLEAN_UP) {
            redis.del(key);
        }
        rawConnection.close();
        raw.shutdown();
        holds.close();
        perimeter.close();
    }

    private static long fundedAccount(final long usd) {
        final long acct = NEXT_ACCOUNT.incrementAndGet();
        CLEAN_UP.add("bal:" + acct + ":USD");
        CLEAN_UP.add("credited:" + RUN + "-" + acct);
        CLEAN_UP.add("rl:acct:" + acct);
        assertTrue(holds.creditAvailableOnce(RUN + "-" + acct, acct, "USD", usd));
        return acct;
    }

    private static String key(final long acct, final String name) {
        final String k = "idem:" + acct + ":" + RUN + "-" + name;
        CLEAN_UP.add(k);
        return k;
    }

    /** A LIMIT BUY of {@code qty} at 10,000, as the pipeline hands it to the admission: order id 0, account set. */
    private static OrderCommandMessage buy(final long acct, final long qty) {
        return new OrderCommandMessage("e-" + acct, "NEW_ORDER", 1, "BTC-USD", 0L, acct, "BUY", "LIMIT", "GTC",
                "CANCEL_RESTING", 10_000L, qty, 1L, 0L);
    }

    private static OrderAdmission.Request request(final long acct, final String key, final OrderCommandMessage command,
                                                  final boolean reserve) {
        return new OrderAdmission.Request("acct:" + acct, key, command, 0L, RequestFingerprint.of(command, 0L),
                reserve ? Optional.of(new HoldRequest("USD", command.price() * command.quantity())) : Optional.empty(),
                Duration.ofMinutes(5), System.currentTimeMillis());
    }

    private static RedisOrderAdmission admission(final RedisPerimeterClient client, final int perSecond) {
        return new RedisOrderAdmission(client, perSecond, 1_000L, new RedisOrderIdAllocator(client), holds.orderSeenTtl());
    }

    @Test
    void oneCallClaimsTheKeyWithTheCompleteCommandAndReservesForTheIdItAllocated() {
        final long acct = fundedAccount(100_000L);
        final String key = key(acct, "first");
        final OrderCommandMessage command = buy(acct, 2L);
        final Admitted a = admission(perimeter, 1_000).admit(request(acct, key, command, true));

        assertEquals(Outcome.CLAIMED, a.outcome());
        assertTrue(a.payload().startsWith("I3|"), a.payload());
        final ApiGatewayPipeline.Intent intent = ApiGatewayPipeline.Intent.decode(a.payload());
        final long id = intent.command().orderId();
        CLEAN_UP.add("hold:" + id);
        CLEAN_UP.add("ordseen:" + id);
        assertTrue(id > 0L);
        assertEquals(ApiGatewayPipeline.withOrderId(command, id), intent.command(), "the stored command, with its id");
        assertEquals(a.payload(), redis.get(key), "the key holds exactly that intent");
        assertNotNull(redis.zscore(RUN + ":pending", key), "indexed as pending in the same step");
        assertEquals(ReserveStatus.RESERVED, a.reserve().status());
        assertEquals(Map.of("accountId", String.valueOf(acct), "asset", "USD", "amount", "20000", "original", "20000"),
                redis.hgetall("hold:" + id), "the hold is the reserve_balance.lua hold for the allocated id");
        assertEquals("R|" + acct + "|USD|20000", redis.get("ordseen:" + id));
        assertTrue(redis.ttl("ordseen:" + id) > holds.orderSeenTtl().toSeconds() - 60L, "with the store's tombstone TTL");
        assertEquals(new Balance(80_000L, 20_000L), holds.getBalance(acct, "USD"));

        // The resume path decides the same way afterwards: the reserve finds its own hold.
        assertEquals(ReserveStatus.DUPLICATE_IDEMPOTENT, holds.reserve(id, acct, "USD", 20_000L).status());
        holds.release(id, 0L);
    }

    @Test
    void anExistingKeyTakesNoOrderIdAndReservesNothing() {
        final long acct = fundedAccount(100_000L);
        final String key = key(acct, "again");
        final RedisOrderAdmission admission = admission(perimeter, 1_000);
        final Admitted first = admission.admit(request(acct, key, buy(acct, 2L), true));
        final long id = ApiGatewayPipeline.Intent.decode(first.payload()).command().orderId();
        CLEAN_UP.add("hold:" + id);
        CLEAN_UP.add("ordseen:" + id);

        final Admitted again = admission.admit(request(acct, key, buy(acct, 3L), true));
        assertEquals(Outcome.EXISTING, again.outcome());
        assertEquals(first.payload(), again.payload(), "what the key holds, whatever this request says");
        assertNull(again.reserve());
        assertEquals(new Balance(80_000L, 20_000L), holds.getBalance(acct, "USD"), "reserved once");
        holds.release(id, 0L);
    }

    @Test
    void aRateLimitedRequestWritesNothingElse() {
        final long acct = fundedAccount(100_000L);
        final RedisPerimeterClient privateSeq = new RedisPerimeterClient(REDIS_URL, RUN + ":pending", RUN + ":seq");
        try {
            final RedisOrderAdmission admission = admission(privateSeq, 1);
            assertEquals(Outcome.CLAIMED, admission.admit(request(acct, key(acct, "rl-1"), buy(acct, 1L), false)).outcome());
            final String seq = redis.get(RUN + ":seq");
            final Admitted limited = admission.admit(request(acct, key(acct, "rl-2"), buy(acct, 1L), false));
            assertEquals(Outcome.RATE_LIMITED, limited.outcome());
            assertNull(redis.get(key(acct, "rl-2")), "no key");
            assertEquals(seq, redis.get(RUN + ":seq"), "no order id");
            assertEquals(new Balance(100_000L, 0L), holds.getBalance(acct, "USD"));
        } finally {
            privateSeq.close();
        }
    }

    @Test
    void insufficientFundsIsDecidedOnceAndTheIntentStands() {
        final long acct = fundedAccount(10_000L);
        final String key = key(acct, "poor");
        final Admitted a = admission(perimeter, 1_000).admit(request(acct, key, buy(acct, 2L), true));
        final long id = ApiGatewayPipeline.Intent.decode(a.payload()).command().orderId();
        CLEAN_UP.add("hold:" + id);
        CLEAN_UP.add("ordseen:" + id);

        assertEquals(Outcome.CLAIMED, a.outcome());
        assertEquals(ReserveStatus.INSUFFICIENT_FUNDS, a.reserve().status());
        assertEquals(a.payload(), redis.get(key), "the intent stands until the response is stored");
        assertEquals("X|" + acct + "|USD|20000", redis.get("ordseen:" + id), "the refusal is recorded for the id");
        // Funds arrive; a resume of the same intent is refused again (decided once per order id).
        assertTrue(holds.creditAvailableOnce(RUN + "-late-" + acct, acct, "USD", 1_000_000L));
        CLEAN_UP.add("credited:" + RUN + "-late-" + acct);
        assertEquals(ReserveStatus.INSUFFICIENT_FUNDS, holds.reserve(id, acct, "USD", 20_000L).status());
        assertEquals(new Balance(1_010_000L, 0L), holds.getBalance(acct, "USD"));
    }

    /** Of many first requests on one key, over two connections, exactly one takes an order id. */
    @Test
    void manyFirstRequestsOnOneKeyTakeOneOrderIdBetweenThem() throws Exception {
        final long acct = fundedAccount(100_000L);
        final String key = key(acct, "race");
        final RedisPerimeterClient a = new RedisPerimeterClient(REDIS_URL, RUN + ":pending", RUN + ":seq");
        final RedisPerimeterClient b = new RedisPerimeterClient(REDIS_URL, RUN + ":pending", RUN + ":seq");
        final ExecutorService pool = Executors.newFixedThreadPool(16);
        try {
            final RedisOrderAdmission viaA = admission(a, 1_000);
            final RedisOrderAdmission viaB = admission(b, 1_000);
            viaA.admit(request(acct, key(acct, "warm"), buy(acct, 1L), false)); // the private sequence exists
            final long before = Long.parseLong(redis.get(RUN + ":seq"));
            final CountDownLatch go = new CountDownLatch(1);
            final List<Future<Admitted>> results = new ArrayList<>();
            for (int i = 0; i < 16; i++) {
                final RedisOrderAdmission via = i % 2 == 0 ? viaA : viaB;
                results.add(pool.submit(() -> {
                    go.await();
                    return via.admit(request(acct, key, buy(acct, 1L), false));
                }));
            }
            go.countDown();
            int claimed = 0;
            final Set<String> payloads = new HashSet<>();
            for (final Future<Admitted> r : results) {
                final Admitted admitted = r.get(60, TimeUnit.SECONDS);
                claimed += admitted.outcome() == Outcome.CLAIMED ? 1 : 0;
                payloads.add(admitted.payload());
            }
            assertEquals(1, claimed, "one request created the key");
            assertEquals(1, payloads.size(), "every racer sees the winner's intent");
            final long id = ApiGatewayPipeline.Intent.decode(payloads.iterator().next()).command().orderId();
            final long after = Long.parseLong(redis.get(RUN + ":seq"));
            assertTrue(id > before && id == after, "exactly one id was taken: " + before + " -> " + after + ", id " + id);
        } finally {
            pool.shutdownNow();
            a.close();
            b.close();
        }
    }

    /**
     * The whole path through two gateways on Redis, one-step admission at gateway A: A admits (claim and reserve)
     * and cannot reach the order log; gateway B (the stepped admission, as a gateway of the previous version)
     * sweeps the I3 intent, publishes the order with A's id and reserves nothing more; a late retry at B replays it.
     */
    @Test
    void anOrderAdmittedInOneStepIsFinishedByAnotherGatewaysSweeper() {
        final long acct = fundedAccount(100_000L);
        final JwtVerifier jwt = new JwtVerifier(SECRET);
        final List<OrderCommandMessage> log = Collections.synchronizedList(new ArrayList<>());
        final AtomicBoolean logDown = new AtomicBoolean(true);
        final PreTradeRiskService risk = new PreTradeRiskService(holds, Map.of("BTC-USD", BTC_USD));
        // A pending index of its own: the other tests of this class leave intents pending in theirs on purpose.
        CLEAN_UP.add(RUN + ":pending-sweep");
        try (RedisPerimeterClient gatewayA = new RedisPerimeterClient(REDIS_URL, RUN + ":pending-sweep",
                RedisPerimeterClient.DEFAULT_ORDER_SEQUENCE_KEY);
             RedisPerimeterClient gatewayB = new RedisPerimeterClient(REDIS_URL, RUN + ":pending-sweep",
                RedisPerimeterClient.DEFAULT_ORDER_SEQUENCE_KEY)) {
            final ApiGatewayPipeline a = new ApiGatewayPipeline(jwt, admission(gatewayA, 1_000), gatewayA, risk,
                    cmd -> {
                        if (logDown.get()) {
                            throw new IllegalStateException("Kafka unavailable");
                        }
                        log.add(cmd);
                    }, Duration.ofMinutes(2), Duration.ofMinutes(5));
            final ApiGatewayPipeline b = new ApiGatewayPipeline(jwt, new RedisRateLimiter(gatewayB, 1_000, 1_000L),
                    gatewayB, new RedisOrderIdAllocator(gatewayB), risk, log::add, Duration.ofMinutes(2),
                    Duration.ofMinutes(5));
            final Instant now = Instant.now();
            final String token = "Bearer " + jwt.issueToken(acct, now.plusSeconds(600));
            final OrderCommandMessage order = new OrderCommandMessage("e-1step", "NEW_ORDER", 1, "BTC-USD", 999L, 0L,
                    "BUY", "LIMIT", "GTC", "CANCEL_RESTING", 10_000L, 2L, 5L, 0L);
            final String k = RUN + "-abandoned";
            CLEAN_UP.add("idem:" + acct + ":" + k);

            assertEquals(503, a.submitOrder(token, k, order, 0L, now).statusCode());
            assertEquals(new Balance(80_000L, 20_000L), holds.getBalance(acct, "USD"), "held, but not logged");

            logDown.set(false);
            final PendingIntentRecovery sweeperB = new PendingIntentRecovery(b, gatewayB, Duration.ofSeconds(30), 100,
                    Duration.ofSeconds(1));
            assertTrue(sweeperB.runOnce(now.toEpochMilli() + 31_000L) >= 1);
            assertEquals(1, log.size());
            final long id = log.get(0).orderId();
            CLEAN_UP.add("hold:" + id);
            CLEAN_UP.add("ordseen:" + id);
            assertTrue(id > 0L && id != 999L, "the id the admission allocated, not the client's");
            assertEquals(acct, log.get(0).accountId());
            assertEquals(new Balance(80_000L, 20_000L), holds.getBalance(acct, "USD"), "reserved exactly once");

            final var late = b.submitOrder(token, k, order, 0L, now.plusSeconds(40));
            assertEquals(202, late.statusCode(), late.body());
            assertEquals(id, late.acceptedOrderId().orElseThrow());
            final var lateAtA = a.submitOrder(token, k, order, 0L, now.plusSeconds(41));
            assertEquals(late, lateAtA, "and at A");
            assertEquals(1, log.size(), "replays, not second orders");
            holds.release(id, 0L);
        }
    }
}
