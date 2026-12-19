package com.vortex.gateway;

import com.vortex.contracts.OrderCommandMessage;
import com.vortex.contracts.SymbolConfig;
import com.vortex.risk.AtomicInMemoryBalanceHoldStore;
import com.vortex.risk.PreTradeRiskService;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ApiGatewayPipelineTest {
    private static final byte[] SECRET = "vortex-test-hs256-signing-key-32-bytes!".getBytes(StandardCharsets.UTF_8);
    private static final SymbolConfig BTC_USD = new SymbolConfig(1, "BTC-USD", "BTC", "USD", 100L, 1L);

    @Test
    void enforcesAuthIdempotencyRateLimitAndRiskPipeline() {
        final JwtVerifier jwt = new JwtVerifier(SECRET);
        final SlidingWindowRateLimiter limiter = new SlidingWindowRateLimiter(3, 1_000L);
        final InMemoryIdempotencyStore idem = new InMemoryIdempotencyStore();
        final AtomicInMemoryBalanceHoldStore holdStore = new AtomicInMemoryBalanceHoldStore();
        holdStore.creditAvailable(7L, "USD", 100_000L);

        final List<OrderCommandMessage> published = new ArrayList<>();
        final ApiGatewayPipeline gateway = new ApiGatewayPipeline(
                jwt,
                limiter,
                idem,
                new PreTradeRiskService(holdStore, Map.of("BTC-USD", BTC_USD)),
                published::add,
                Duration.ofMinutes(5));

        final Instant now = Instant.ofEpochSecond(1_700_000_000L);
        final String validToken = "Bearer " + jwt.issueToken(7L, now.plusSeconds(60));
        final String expiredToken = "Bearer " + jwt.issueToken(7L, now.minusSeconds(1));
        final OrderCommandMessage order1 = new OrderCommandMessage(
                "e1", "NEW_ORDER", 1, "BTC-USD", 1L, 7L, "BUY", "LIMIT", "GTC", "CANCEL_RESTING",
                10_000L, 2L, 1L, 1L);

        // Auth checks
        assertEquals(401, gateway.submitOrder(expiredToken, "k0", order1, 0L, now).statusCode());
        assertEquals(401, gateway.submitOrder(validToken + "tamper", "k0", order1, 0L, now).statusCode());

        // Missing idempotency key
        assertEquals(400, gateway.submitOrder(validToken, "", order1, 0L, now).statusCode());

        // Accepted once
        final var first = gateway.submitOrder(validToken, "idem-1", order1, 0L, now);
        assertEquals(202, first.statusCode());
        assertEquals(1, published.size());

        // Retry with same idempotency key replays cached result and NEVER double-publishes
        final var replay = gateway.submitOrder(validToken, "idem-1", order1, 0L, now.plusMillis(10));
        assertEquals(200, replay.statusCode());
        assertTrue(replay.body().contains("ACCEPTED:1"));
        assertEquals(1, published.size());

        // 4th request within 1s window hits sliding-window rate limiter (limit = 3)
        final var fourth = gateway.submitOrder(validToken, "idem-2", order1, 0L, now.plusMillis(20));
        assertEquals(429, fourth.statusCode());

        // After window slides, unfunded order is rejected by Pre-Trade Risk before Kafka publish
        final OrderCommandMessage hugeOrder = new OrderCommandMessage(
                "e2", "NEW_ORDER", 1, "BTC-USD", 2L, 7L, "BUY", "LIMIT", "GTC", "CANCEL_RESTING",
                90_000L, 2L, 2L, 2L);
        final var riskRej = gateway.submitOrder(validToken, "idem-3", hugeOrder, 0L, now.plusMillis(1_500));
        assertEquals(422, riskRej.statusCode());
        assertTrue(riskRej.body().contains("INSUFFICIENT_FUNDS"));
        assertEquals(1, published.size());
    }

    @Test
    void failedOrderLogPublishKeepsTheHoldAndLetsTheSameKeyRetrySafely() {
        final JwtVerifier jwt = new JwtVerifier(SECRET);
        final AtomicInMemoryBalanceHoldStore holdStore = new AtomicInMemoryBalanceHoldStore();
        holdStore.creditAvailable(7L, "USD", 100_000L);
        final boolean[] logDown = {true};
        final List<OrderCommandMessage> published = new ArrayList<>();
        final ApiGatewayPipeline gateway = new ApiGatewayPipeline(
                jwt,
                new SlidingWindowRateLimiter(100, 1_000L),
                new InMemoryIdempotencyStore(),
                new PreTradeRiskService(holdStore, Map.of("BTC-USD", BTC_USD)),
                order -> {
                    if (logDown[0]) {
                        throw new IllegalStateException("Kafka unavailable");
                    }
                    published.add(order);
                },
                Duration.ofMinutes(5));
        final Instant now = Instant.ofEpochSecond(1_700_000_000L);
        final String token = "Bearer " + jwt.issueToken(7L, now.plusSeconds(60));
        final OrderCommandMessage order = new OrderCommandMessage(
                "e1", "NEW_ORDER", 1, "BTC-USD", 1L, 7L, "BUY", "LIMIT", "GTC", "CANCEL_RESTING",
                10_000L, 2L, 1L, 1L);

        // Outcome unknown (the log may or may not have it): the hold must stay, the key must not stick.
        final var failed = gateway.submitOrder(token, "idem-1", order, 0L, now);
        assertEquals(503, failed.statusCode());
        assertEquals(20_000L, holdStore.getBalance(7L, "USD").locked());

        logDown[0] = false;
        final var retried = gateway.submitOrder(token, "idem-1", order, 0L, now.plusMillis(5));
        assertEquals(202, retried.statusCode());
        assertEquals(1, published.size());
        // The retry reused the existing hold instead of reserving a second time.
        assertEquals(20_000L, holdStore.getBalance(7L, "USD").locked());
        assertEquals(80_000L, holdStore.getBalance(7L, "USD").available());
    }

    @Test
    void rejectsWeakJwtSecret() {
        assertThrows(IllegalArgumentException.class, () -> new JwtVerifier("too-short".getBytes(StandardCharsets.UTF_8)));
    }
}
