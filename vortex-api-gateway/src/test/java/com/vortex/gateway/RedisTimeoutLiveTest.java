package com.vortex.gateway;

import com.vortex.contracts.OrderCommandMessage;
import com.vortex.contracts.SymbolConfig;
import com.vortex.contracts.TopicNames;
import com.vortex.risk.BalanceHoldStore.Balance;
import com.vortex.risk.PreTradeRiskService;
import com.vortex.risk.RedisBalanceHoldStore;
import com.vortex.risk.RedisConnectionSettings;
import io.lettuce.core.RedisClient;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Short timeouts against the real Redis (ADR 0018, chaos finding F2), through a proxy that can hold Redis's
 * replies back while still passing commands on. Skipped unless {@code VORTEX_LIVE=1}.
 *
 * <p>Two properties:
 * <ul>
 *   <li><b>A timeout after the script ran breaks nothing.</b> The claim (or the reserve) runs in Redis, its
 *       reply is held until the client's command timeout has fired, the request is answered 503, and the resume
 *       path finishes the request exactly once, with the order id the intent was created with and one hold.</li>
 *   <li><b>The wait is bounded.</b> A Redis that answers nothing costs one command timeout; a Redis that is gone
 *       costs nothing (commands are refused while disconnected); a broker that cannot be reached costs at most
 *       the ack timeout.</li>
 * </ul>
 * Everything this test writes is under its own accounts and pending index and is removed afterwards.
 */
class RedisTimeoutLiveTest {
    private static final String REDIS_URL = System.getenv().getOrDefault("VORTEX_REDIS_URL", "redis://127.0.0.1:6379");
    private static final long RUN = System.currentTimeMillis();
    private static final String PENDING = "idem:pending:rtolive-" + RUN;

    /** Each test its own pending index, so one test's sweeper never sees another's intents. */
    private static String pending(final String test) {
        return PENDING + ":" + test;
    }
    private static final byte[] SECRET = "vortex-redis-timeout-live-test-32-bytes".getBytes(StandardCharsets.UTF_8);
    private static final SymbolConfig BTC_USD = new SymbolConfig(1, "BTC-USD", "BTC", "USD", 100L, 1L);
    /** Per command: long enough for a healthy local Redis, short enough to see the bound. */
    private static final RedisConnectionSettings FAST =
            new RedisConnectionSettings(Duration.ofSeconds(1), Duration.ofMillis(400), true);
    private static final long FUNDS = 1_000_000L;
    private static final AtomicLong NEXT_ACCOUNT = new AtomicLong(700_000_000L + RUN % 100_000L * 10L);
    private static final List<Long> ACCOUNTS = Collections.synchronizedList(new ArrayList<>());
    private static String host;
    private static int port;

    @BeforeAll
    static void live() {
        assumeTrue("1".equals(System.getenv("VORTEX_LIVE")), "live infra tests disabled");
        final URI uri = URI.create(REDIS_URL);
        host = uri.getHost();
        port = uri.getPort() < 0 ? 6379 : uri.getPort();
    }

    @AfterAll
    static void cleanUp() {
        if (host == null) {
            return;
        }
        final RedisClient client = RedisClient.create(REDIS_URL);
        try (var c = client.connect()) {
            final List<String> indexes = c.sync().keys(PENDING + "*");
            if (!indexes.isEmpty()) {
                c.sync().del(indexes.toArray(new String[0]));
            }
            for (final long acct : ACCOUNTS) {
                c.sync().del("bal:" + acct + ":USD", "credited:rtolive-" + RUN + "-" + acct);
                final List<String> keys = c.sync().keys("idem:" + acct + ":*");
                if (!keys.isEmpty()) {
                    c.sync().del(keys.toArray(new String[0]));
                }
            }
        } finally {
            client.shutdown();
        }
    }

    /** One gateway whose stores can each be direct or behind the proxy. */
    private static final class Gateway {
        final JwtVerifier jwt = new JwtVerifier(SECRET);
        final long account = NEXT_ACCOUNT.incrementAndGet();
        final String token = "Bearer " + jwt.issueToken(account, Instant.now().plusSeconds(600));
        final List<OrderCommandMessage> published = Collections.synchronizedList(new ArrayList<>());
        final ApiGatewayPipeline pipeline;
        final IdempotencyStore idempotency;

        Gateway(final RedisPerimeterClient limiterAndIds, final IdempotencyStore idempotency,
                final RedisBalanceHoldStore holds, final Consumer<OrderCommandMessage> log,
                final RedisBalanceHoldStore funding) {
            this(new SteppedAdmission(new RedisRateLimiter(limiterAndIds, 1_000, 1_000L), idempotency,
                    new RedisOrderIdAllocator(limiterAndIds)), idempotency, holds, log, funding);
        }

        /** With any admission, e.g. {@link RedisOrderAdmission} (ADR 0020). */
        Gateway(final OrderAdmission admission, final IdempotencyStore idempotency,
                final RedisBalanceHoldStore holds, final Consumer<OrderCommandMessage> log,
                final RedisBalanceHoldStore funding) {
            ACCOUNTS.add(account);
            assertTrue(funding.creditAvailableOnce("rtolive-" + RUN + "-" + account, account, "USD", FUNDS));
            this.idempotency = idempotency;
            this.pipeline = new ApiGatewayPipeline(jwt, admission, idempotency,
                    new PreTradeRiskService(holds, Map.of("BTC-USD", BTC_USD)),
                    cmd -> {
                        log.accept(cmd);
                        published.add(cmd);
                    }, Duration.ofMinutes(5), ApiGatewayPipeline.DEFAULT_INTENT_TTL);
        }

        /** A LIMIT BUY 2 @ 10,000: a hold of 20,000. */
        ApiGatewayPipeline.HttpResponse submit(final String key) {
            return pipeline.submitOrder(token, key, new OrderCommandMessage("e-" + key, "NEW_ORDER", 1, "BTC-USD", 0L,
                    account, "BUY", "LIMIT", "GTC", "CANCEL_RESTING", 10_000L, 2L, System.nanoTime(), 0L), 0L,
                    Instant.now());
        }

        String scoped(final String key) {
            return "idem:" + account + ":" + key;
        }
    }

    /** Lookup and completion go straight to Redis; only the claim goes through {@code claims}. */
    private static IdempotencyStore claimsThrough(final RedisPerimeterClient direct, final RedisPerimeterClient claims) {
        return new IdempotencyStore() {
            @Override
            public Optional<String> lookup(final String key, final long now) {
                return direct.lookup(key, now);
            }

            @Override
            public ClaimResult claim(final String key, final String intent, final Duration ttl, final long now) {
                return claims.claim(key, intent, ttl, now);
            }

            @Override
            public void complete(final String key, final String response, final Duration ttl, final long now) {
                direct.complete(key, response, ttl, now);
            }

            @Override
            public List<PendingIntent> stalePending(final long notAfter, final long now, final int limit) {
                return direct.stalePending(notAfter, now, limit);
            }
        };
    }

    private static long intentOrderId(final IdempotencyStore store, final String scopedKey) {
        final String stored = store.lookup(scopedKey, System.currentTimeMillis()).orElseThrow(
                () -> new AssertionError("the claim script did not run: no intent under " + scopedKey));
        assertTrue(stored.startsWith("I2|") || stored.startsWith("I3|"), "an intent, not a response: " + stored);
        return Long.parseLong(stored.split("\\|")[1]);
    }

    private static long timed(final Runnable r) {
        final long t0 = System.nanoTime();
        r.run();
        return (System.nanoTime() - t0) / 1_000_000L;
    }

    @Test
    void aClaimWhoseReplyCameAfterTheTimeoutIsFinishedOnceWithItsOwnOrderId() throws Exception {
        try (StallingProxy proxy = new StallingProxy(host, port);
             RedisPerimeterClient direct = new RedisPerimeterClient(REDIS_URL, pending("claim"),
                     RedisPerimeterClient.DEFAULT_ORDER_SEQUENCE_KEY);
             RedisPerimeterClient viaProxy = new RedisPerimeterClient(proxy.uri(), pending("claim"),
                     RedisPerimeterClient.DEFAULT_ORDER_SEQUENCE_KEY, FAST);
             RedisBalanceHoldStore holds = new RedisBalanceHoldStore(REDIS_URL)) {
            final Gateway g = new Gateway(direct, claimsThrough(direct, viaProxy), holds, cmd -> { }, holds);

            proxy.holdReplies();
            final ApiGatewayPipeline.HttpResponse[] first = new ApiGatewayPipeline.HttpResponse[1];
            final long ms = timed(() -> first[0] = g.submit("k-claim"));
            assertEquals(503, first[0].statusCode(), first[0].body());
            assertTrue(first[0].body().startsWith("GATEWAY_STATE_UNAVAILABLE"), first[0].body());
            assertTrue(ms >= 350L && ms < 400L + 1_500L, "answered after " + ms + " ms, command timeout 400 ms");

            // The script ran: the key holds the intent with the order id it was created with. Nothing reserved,
            // nothing published.
            final long orderId = intentOrderId(direct, g.scoped("k-claim"));
            assertTrue(g.published.isEmpty());
            assertEquals(new Balance(FUNDS, 0L), holds.getBalance(g.account, "USD"));

            // The late reply arrives and is discarded; the proxied connection is still in step: its next answer
            // is the answer to its next command.
            proxy.releaseReplies();
            assertEquals(direct.lookup(g.scoped("k-claim"), 0L), viaProxy.lookup(g.scoped("k-claim"), 0L));

            // Nobody retries: the sweeper finishes the request, with that order id.
            final PendingIntentRecovery recovery = new PendingIntentRecovery(g.pipeline, g.idempotency, Duration.ZERO,
                    10, Duration.ofSeconds(1));
            assertEquals(1, recovery.runOnce(System.currentTimeMillis()));
            assertEquals(1, recovery.completedCount());
            assertEquals(1, g.published.size());
            assertEquals(orderId, g.published.get(0).orderId());
            // The client's retry gets that order, not a second one.
            final ApiGatewayPipeline.HttpResponse retry = g.submit("k-claim");
            assertEquals(202, retry.statusCode(), retry.body());
            assertEquals(orderId, retry.acceptedOrderId().orElseThrow());
            assertEquals(1, g.published.size());
            assertEquals(new Balance(FUNDS - 20_000L, 20_000L), holds.getBalance(g.account, "USD"), "one hold");
            holds.release(orderId, 0L);
            System.out.printf("[F2] claim timed out after %d ms with its script run; finished once as order %d%n",
                    ms, orderId);
        }
    }

    @Test
    void aReserveWhoseReplyCameAfterTheTimeoutReservesOnce() throws Exception {
        try (StallingProxy proxy = new StallingProxy(host, port);
             RedisPerimeterClient direct = new RedisPerimeterClient(REDIS_URL, pending("reserve"),
                     RedisPerimeterClient.DEFAULT_ORDER_SEQUENCE_KEY);
             RedisBalanceHoldStore holds = new RedisBalanceHoldStore(REDIS_URL);
             RedisBalanceHoldStore holdsViaProxy = new RedisBalanceHoldStore(proxy.uri(), FAST)) {
            final Gateway g = new Gateway(direct, direct, holdsViaProxy, cmd -> { }, holds);

            proxy.holdReplies();
            final ApiGatewayPipeline.HttpResponse[] first = new ApiGatewayPipeline.HttpResponse[1];
            final long ms = timed(() -> first[0] = g.submit("k-reserve"));
            assertEquals(503, first[0].statusCode(), first[0].body());
            assertTrue(first[0].body().startsWith("RISK_STORE_UNAVAILABLE"), first[0].body());
            assertTrue(ms >= 350L && ms < 400L + 1_500L, "answered after " + ms + " ms, command timeout 400 ms");
            final long orderId = intentOrderId(direct, g.scoped("k-reserve"));
            // The script ran: the funds are on hold for that order id, and nothing was published.
            assertEquals(new Balance(FUNDS - 20_000L, 20_000L), holds.getBalance(g.account, "USD"));
            assertTrue(g.published.isEmpty());

            proxy.releaseReplies();
            // The client retries with the same key: the reserve finds its own hold, the order is published once.
            final ApiGatewayPipeline.HttpResponse retry = g.submit("k-reserve");
            assertEquals(202, retry.statusCode(), retry.body());
            assertEquals(orderId, retry.acceptedOrderId().orElseThrow());
            assertEquals(1, g.published.size());
            assertEquals(new Balance(FUNDS - 20_000L, 20_000L), holds.getBalance(g.account, "USD"), "reserved once");
            holds.release(orderId, 0L);
            System.out.printf("[F2] reserve timed out after %d ms with its script run; reserved once for order %d%n",
                    ms, orderId);
        }
    }

    /**
     * ADR 0020: the one-step admission (rate limit, claim, order id and reserve in one script) times out after its
     * script ran. The client is told 503 "outcome unknown"; the key holds the complete intent with the id the script
     * allocated and the funds are reserved for that id; the retry publishes that order once and reserves nothing
     * more. The same as a claim and a reserve that both timed out after running, in one step.
     */
    @Test
    void aOneStepAdmissionWhoseReplyCameAfterTheTimeoutIsFinishedOnceWithItsOwnOrderIdAndHold() throws Exception {
        try (StallingProxy proxy = new StallingProxy(host, port);
             RedisPerimeterClient direct = new RedisPerimeterClient(REDIS_URL, pending("admit"),
                     RedisPerimeterClient.DEFAULT_ORDER_SEQUENCE_KEY);
             RedisPerimeterClient viaProxy = new RedisPerimeterClient(proxy.uri(), pending("admit"),
                     RedisPerimeterClient.DEFAULT_ORDER_SEQUENCE_KEY, FAST);
             RedisBalanceHoldStore holds = new RedisBalanceHoldStore(REDIS_URL)) {
            final Gateway g = new Gateway(new RedisOrderAdmission(viaProxy, 1_000, 1_000L,
                    new RedisOrderIdAllocator(viaProxy), holds.orderSeenTtl()), direct, holds, cmd -> { }, holds);

            proxy.holdReplies();
            final ApiGatewayPipeline.HttpResponse[] first = new ApiGatewayPipeline.HttpResponse[1];
            final long ms = timed(() -> first[0] = g.submit("k-admit"));
            assertEquals(503, first[0].statusCode(), first[0].body());
            assertTrue(first[0].body().startsWith("GATEWAY_STATE_UNAVAILABLE"), first[0].body());
            assertTrue(ms >= 350L && ms < 400L + 1_500L, "answered after " + ms + " ms, command timeout 400 ms");

            // The script ran: the intent with its order id, and the hold for that id. Nothing published.
            final long orderId = intentOrderId(direct, g.scoped("k-admit"));
            assertTrue(direct.lookup(g.scoped("k-admit"), 0L).orElseThrow().startsWith("I3|" + orderId + "|"));
            assertEquals(new Balance(FUNDS - 20_000L, 20_000L), holds.getBalance(g.account, "USD"));
            assertTrue(g.published.isEmpty());

            proxy.releaseReplies();
            // Nobody retries at first: the sweeper finishes it. Then the client's retry replays that outcome.
            final PendingIntentRecovery recovery = new PendingIntentRecovery(g.pipeline, g.idempotency, Duration.ZERO,
                    10, Duration.ofSeconds(1));
            assertEquals(1, recovery.runOnce(System.currentTimeMillis()));
            assertEquals(1, recovery.completedCount());
            assertEquals(List.of(orderId), g.published.stream().map(OrderCommandMessage::orderId).toList());
            final ApiGatewayPipeline.HttpResponse retry = g.submit("k-admit");
            assertEquals(202, retry.statusCode(), retry.body());
            assertEquals(orderId, retry.acceptedOrderId().orElseThrow());
            assertEquals(1, g.published.size());
            assertEquals(new Balance(FUNDS - 20_000L, 20_000L), holds.getBalance(g.account, "USD"), "reserved once");
            holds.release(orderId, 0L);
            System.out.printf("[ADR 0020] one-step admission timed out after %d ms with its script run; finished "
                    + "once as order %d with one hold%n", ms, orderId);
        }
    }

    @Test
    void aRedisThatAnswersNothingCostsOneCommandTimeout() throws Exception {
        try (StallingProxy proxy = new StallingProxy(host, port);
             RedisPerimeterClient viaProxy = new RedisPerimeterClient(proxy.uri(), pending("silent"),
                     RedisPerimeterClient.DEFAULT_ORDER_SEQUENCE_KEY, FAST);
             RedisBalanceHoldStore holds = new RedisBalanceHoldStore(REDIS_URL);
             RedisBalanceHoldStore holdsViaProxy = new RedisBalanceHoldStore(proxy.uri(), FAST)) {
            final Gateway g = new Gateway(viaProxy, viaProxy, holdsViaProxy, cmd -> { }, holds);
            proxy.holdReplies();
            final ApiGatewayPipeline.HttpResponse[] r = new ApiGatewayPipeline.HttpResponse[1];
            final long ms = timed(() -> r[0] = g.submit("k-silent"));
            assertEquals(503, r[0].statusCode(), r[0].body());
            assertTrue(ms < 400L + 1_500L, "answered after " + ms + " ms, command timeout 400 ms");
            proxy.releaseReplies();
            System.out.printf("[F2] Redis answering nothing: 503 after %d ms (command timeout 400 ms)%n", ms);
        }
    }

    @Test
    void aRedisThatIsGoneCostsNothing() throws Exception {
        // A long command timeout, so that "refused at once" cannot be mistaken for "timed out quickly".
        final RedisConnectionSettings slow = FAST.withTimeouts(Duration.ofSeconds(1), Duration.ofSeconds(5));
        try (StallingProxy proxy = new StallingProxy(host, port);
             RedisPerimeterClient viaProxy = new RedisPerimeterClient(proxy.uri(), pending("gone"),
                     RedisPerimeterClient.DEFAULT_ORDER_SEQUENCE_KEY, slow);
             RedisBalanceHoldStore holds = new RedisBalanceHoldStore(REDIS_URL);
             RedisBalanceHoldStore holdsViaProxy = new RedisBalanceHoldStore(proxy.uri(), slow)) {
            final Gateway g = new Gateway(viaProxy, viaProxy, holdsViaProxy, cmd -> { }, holds);
            proxy.shutdown();
            Thread.sleep(300L); // let the client see the connection close
            final ApiGatewayPipeline.HttpResponse[] r = new ApiGatewayPipeline.HttpResponse[1];
            final long ms = timed(() -> r[0] = g.submit("k-gone"));
            assertEquals(503, r[0].statusCode(), r[0].body());
            assertTrue(ms < 1_500L, "answered after " + ms + " ms; a refused command must not wait for the 5 s timeout");
            System.out.printf("[F2] Redis gone: 503 after %d ms (command timeout 5 s, commands refused while "
                    + "disconnected)%n", ms);
        }
    }

    @Test
    void anUnreachableOrderLogCostsAtMostTheAckTimeoutAndTheIntentIsFinishedLater() throws Exception {
        final int deadPort;
        try (ServerSocket s = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            deadPort = s.getLocalPort();
        }
        final Duration ack = Duration.ofMillis(1_500);
        try (RedisPerimeterClient direct = new RedisPerimeterClient(REDIS_URL, pending("kafka"),
                     RedisPerimeterClient.DEFAULT_ORDER_SEQUENCE_KEY);
             RedisBalanceHoldStore holds = new RedisBalanceHoldStore(REDIS_URL);
             KafkaOrderPublisher deadLog = new KafkaOrderPublisher("127.0.0.1:" + deadPort,
                     TopicNames.withSuffix("rtolive-" + RUN), ack)) {
            final List<OrderCommandMessage> logged = Collections.synchronizedList(new ArrayList<>());
            final boolean[] logUp = {false};
            final Gateway g = new Gateway(direct, direct, holds, cmd -> {
                if (logUp[0]) {
                    logged.add(cmd);
                } else {
                    deadLog.accept(cmd);
                }
            }, holds);
            final ApiGatewayPipeline.HttpResponse[] r = new ApiGatewayPipeline.HttpResponse[1];
            final long ms = timed(() -> r[0] = g.submit("k-kafka"));
            assertEquals(503, r[0].statusCode(), r[0].body());
            assertTrue(r[0].body().startsWith("ORDER_LOG_UNAVAILABLE"), r[0].body());
            assertTrue(ms < ack.toMillis() + 1_500L, "answered after " + ms + " ms, ack timeout " + ack.toMillis());
            final long orderId = intentOrderId(direct, g.scoped("k-kafka"));
            assertEquals(new Balance(FUNDS - 20_000L, 20_000L), holds.getBalance(g.account, "USD"),
                    "the hold stays while the intent waits for the log");

            logUp[0] = true;
            final PendingIntentRecovery recovery = new PendingIntentRecovery(g.pipeline, direct, Duration.ZERO, 10,
                    Duration.ofSeconds(1));
            recovery.runOnce(System.currentTimeMillis());
            assertEquals(1, logged.size(), "the sweeper published the order once the log was back");
            assertEquals(orderId, logged.get(0).orderId());
            assertEquals(new Balance(FUNDS - 20_000L, 20_000L), holds.getBalance(g.account, "USD"));
            holds.release(orderId, 0L);
            System.out.printf("[F2] order log unreachable: 503 after %d ms (ack timeout %d ms)%n", ms, ack.toMillis());
        }
    }
}
