package com.vortex.gateway;

import com.vortex.contracts.OrderCommandMessage;
import com.vortex.contracts.SymbolConfig;
import com.vortex.risk.AtomicInMemoryBalanceHoldStore;
import com.vortex.risk.BalanceHoldStore.Balance;
import com.vortex.risk.PreTradeRiskService;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The sweeper on its own schedule and the in-memory store's pending index. (Single sweeps: ApiGatewayPipelineTest.) */
class PendingIntentRecoveryTest {
    private static final byte[] SECRET = "vortex-recovery-test-signing-key-32-b!".getBytes(StandardCharsets.UTF_8);
    private static final SymbolConfig BTC_USD = new SymbolConfig(1, "BTC-USD", "BTC", "USD", 100L, 1L);

    @Test
    void theScheduledSweeperFinishesAnAbandonedRequestOnItsOwn() throws Exception {
        final JwtVerifier jwt = new JwtVerifier(SECRET);
        final AtomicInMemoryBalanceHoldStore holds = new AtomicInMemoryBalanceHoldStore();
        holds.creditAvailableOnce("test-dep-1", 7L, "USD", 100_000L);
        final InMemoryIdempotencyStore idem = new InMemoryIdempotencyStore();
        final AtomicBoolean logDown = new AtomicBoolean(true);
        final List<OrderCommandMessage> published = new CopyOnWriteArrayList<>();
        final ApiGatewayPipeline gateway = new ApiGatewayPipeline(jwt, new SlidingWindowRateLimiter(100, 1_000L), idem,
                new InMemoryOrderIdAllocator(), new PreTradeRiskService(holds, Map.of("BTC-USD", BTC_USD)),
                cmd -> {
                    if (logDown.get()) {
                        throw new IllegalStateException("Kafka unavailable");
                    }
                    published.add(cmd);
                }, Duration.ofMinutes(5));

        final Instant now = Instant.now();
        final var failed = gateway.submitOrder("Bearer " + jwt.issueToken(7L, now.plusSeconds(60)), "k-1",
                new OrderCommandMessage("e", "NEW_ORDER", 1, "BTC-USD", 0L, 7L, "BUY", "LIMIT", "GTC",
                        "CANCEL_RESTING", 10_000L, 2L, 1L, 0L), 0L, now);
        assertEquals(503, failed.statusCode());

        try (PendingIntentRecovery recovery = new PendingIntentRecovery(gateway, idem, Duration.ofMillis(50), 10,
                Duration.ofMillis(20))) {
            recovery.start();
            recovery.start(); // idempotent
            final long deadline = System.nanoTime() + Duration.ofSeconds(120).toNanos();
            while (recovery.failedCount() == 0 && System.nanoTime() < deadline) {
                Thread.sleep(10L);
            }
            assertTrue(recovery.failedCount() > 0, "the sweeper must have tried while the log was down");

            logDown.set(false);
            while (recovery.completedCount() == 0 && System.nanoTime() < deadline) {
                Thread.sleep(10L);
            }
            assertEquals(1, recovery.completedCount());
            recovery.stop();
            assertEquals(1, published.size());
            assertEquals(new Balance(80_000L, 20_000L), holds.getBalance(7L, "USD"));
            assertEquals(recovery.resumedCount(), recovery.completedCount() + recovery.failedCount());
        }
    }

    @Test
    void pendingIndexReturnsOldestFirstLeasesWhatItReturnsAndForgetsCompletedAndExpiredKeys() {
        final InMemoryIdempotencyStore store = new InMemoryIdempotencyStore();
        final Duration ttl = Duration.ofSeconds(100);
        assertTrue(store.claim("a", "I|a", ttl, 1_000L).claimed());
        assertTrue(store.claim("b", "I|b", ttl, 2_000L).claimed());
        assertTrue(store.claim("c", "I|c", ttl, 3_000L).claimed());
        final var again = store.claim("a", "I|other", ttl, 3_500L);
        assertEquals(new IdempotencyStore.ClaimResult(false, "I|a"), again);

        assertEquals(List.of(), store.stalePending(999L, 4_000L, 10));
        assertEquals(List.of(new IdempotencyStore.PendingIntent("a", "I|a")), store.stalePending(2_500L, 4_000L, 1),
                "oldest first, limited");
        // "a" was just leased at t=4000, so only "b" is still at or before 2500.
        assertEquals(List.of(new IdempotencyStore.PendingIntent("b", "I|b")), store.stalePending(2_500L, 4_100L, 10));

        store.complete("c", "D|202|ACCEPTED:3", ttl, 5_000L);
        assertEquals(new IdempotencyStore.ClaimResult(false, "D|202|ACCEPTED:3"), store.claim("c", "I|x", ttl, 5_001L));
        assertEquals(List.of("a", "b"), store.stalePending(10_000L, 10_000L, 10).stream()
                .map(IdempotencyStore.PendingIntent::key).toList(), "the completed key is not pending");

        // Past the intent TTL the keys are gone, pending or not, and can be claimed afresh.
        assertEquals(List.of(), store.stalePending(200_000L, 200_000L, 10));
        assertTrue(store.claim("a", "I|new", ttl, 200_000L).claimed());
    }

    @Test
    void rejectsNonsenseSchedules() {
        final InMemoryIdempotencyStore idem = new InMemoryIdempotencyStore();
        assertThrows(IllegalArgumentException.class,
                () -> new PendingIntentRecovery(null, idem, Duration.ofSeconds(1), 0, Duration.ofSeconds(1)));
        assertThrows(IllegalArgumentException.class,
                () -> new PendingIntentRecovery(null, idem, Duration.ofSeconds(1), 1, Duration.ZERO));
    }
}
