package com.vortex.gateway;

import com.vortex.contracts.OrderCommandMessage;
import com.vortex.contracts.SymbolConfig;
import com.vortex.contracts.VortexWireCodec;
import com.vortex.risk.AtomicInMemoryBalanceHoldStore;
import com.vortex.risk.BalanceHoldStore.Balance;
import com.vortex.risk.PreTradeRiskService;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ApiGatewayPipelineTest {
    private static final byte[] SECRET = "vortex-test-hs256-signing-key-32-bytes!".getBytes(StandardCharsets.UTF_8);
    private static final SymbolConfig BTC_USD = new SymbolConfig(1, "BTC-USD", "BTC", "USD", 100L, 1L);
    private static final Instant NOW = Instant.ofEpochSecond(1_700_000_000L);
    private static final long ACCT = 7L;

    /** One gateway over in-memory stores, with an order log that can be told to fail. */
    private static final class Fixture {
        final JwtVerifier jwt = new JwtVerifier(SECRET);
        final AtomicInMemoryBalanceHoldStore holds = new AtomicInMemoryBalanceHoldStore();
        final InMemoryIdempotencyStore idem = new InMemoryIdempotencyStore();
        final List<OrderCommandMessage> published = Collections.synchronizedList(new ArrayList<>());
        /** Replaced by tests that need the log to fail or block. Default: record the command. */
        volatile Consumer<OrderCommandMessage> log = published::add;
        final ApiGatewayPipeline gateway;
        final String token = "Bearer " + jwt.issueToken(ACCT, NOW.plusSeconds(3_600));

        Fixture() {
            this(new SlidingWindowRateLimiter(1_000, 1_000L));
        }

        Fixture(final RateLimiter limiter) {
            holds.creditAvailableOnce("test-dep-1", ACCT, "USD", 100_000L);
            gateway = new ApiGatewayPipeline(jwt, limiter, idem, new InMemoryOrderIdAllocator(),
                    new PreTradeRiskService(holds, Map.of("BTC-USD", BTC_USD)), cmd -> log.accept(cmd),
                    Duration.ofMinutes(5));
        }

        ApiGatewayPipeline.HttpResponse submit(final String key, final OrderCommandMessage order) {
            return gateway.submitOrder(token, key, order, 0L, NOW);
        }

        PendingIntentRecovery recovery(final Duration staleAfter) {
            return new PendingIntentRecovery(gateway, idem, staleAfter, 100, Duration.ofSeconds(1));
        }

        Balance usd() {
            return holds.getBalance(ACCT, "USD");
        }
    }

    /** A LIMIT BUY 2 @ 10,000 (hold 20,000) carrying whatever order id the client chose to send. */
    private static OrderCommandMessage buy(final long clientOrderId) {
        return buy(clientOrderId, 10_000L, 2L);
    }

    private static OrderCommandMessage buy(final long clientOrderId, final long price, final long qty) {
        return new OrderCommandMessage("e-" + clientOrderId, "NEW_ORDER", 1, "BTC-USD", clientOrderId, ACCT,
                "BUY", "LIMIT", "GTC", "CANCEL_RESTING", price, qty, System.nanoTime(), 0L);
    }

    private static OrderCommandMessage cancel(final long orderId) {
        return new OrderCommandMessage("c-" + orderId, "CANCEL_ORDER", 1, "BTC-USD", orderId, ACCT,
                "BUY", "LIMIT", "GTC", "CANCEL_RESTING", 0L, 0L, System.nanoTime(), 0L);
    }

    private static long orderId(final ApiGatewayPipeline.HttpResponse resp) {
        assertEquals(202, resp.statusCode(), resp.body());
        return resp.acceptedOrderId().orElseThrow();
    }

    @Test
    void enforcesAuthIdempotencyRateLimitAndRiskPipeline() {
        final Fixture f = new Fixture(new SlidingWindowRateLimiter(3, 1_000L));
        final String expiredToken = "Bearer " + f.jwt.issueToken(ACCT, NOW.minusSeconds(1));
        final OrderCommandMessage order1 = buy(1L);

        // Auth checks
        assertEquals(401, f.gateway.submitOrder(expiredToken, "k0", order1, 0L, NOW).statusCode());
        assertEquals(401, f.gateway.submitOrder(f.token + "tamper", "k0", order1, 0L, NOW).statusCode());

        // Missing idempotency key
        assertEquals(400, f.gateway.submitOrder(f.token, "", order1, 0L, NOW).statusCode());

        // Accepted once
        final var first = f.gateway.submitOrder(f.token, "idem-1", order1, 0L, NOW);
        assertEquals(202, first.statusCode());
        assertEquals(1, f.published.size());

        // Retry with the same idempotency key replays the stored response exactly and never publishes again
        final var replay = f.gateway.submitOrder(f.token, "idem-1", order1, 0L, NOW.plusMillis(10));
        assertEquals(first, replay);
        assertEquals(1, f.published.size());

        // 4th request within 1s window hits sliding-window rate limiter (limit = 3)
        final var fourth = f.gateway.submitOrder(f.token, "idem-2", order1, 0L, NOW.plusMillis(20));
        assertEquals(429, fourth.statusCode());

        // After window slides, unfunded order is rejected by Pre-Trade Risk before Kafka publish
        final var riskRej = f.gateway.submitOrder(f.token, "idem-3", buy(2L, 90_000L, 2L), 0L, NOW.plusMillis(1_500));
        assertEquals(422, riskRej.statusCode());
        assertTrue(riskRej.body().contains("INSUFFICIENT_FUNDS"));
        assertEquals(1, f.published.size());
    }

    @Test
    void clientSuppliedOrderIdIsIgnoredAndIdsAreNeverReused() {
        final Fixture f = new Fixture();
        // Two different requests both claim to be "order 999999": each gets its own gateway id and its own hold.
        final long a = orderId(f.submit("k-a", buy(999_999L)));
        final long b = orderId(f.submit("k-b", buy(999_999L, 10_000L, 5L)));

        assertNotEquals(999_999L, a);
        assertNotEquals(a, b);
        assertTrue(b > a, "ids increase");
        assertEquals(List.of(a, b), f.published.stream().map(OrderCommandMessage::orderId).toList());
        assertEquals(new Balance(30_000L, 70_000L), f.usd(), "both orders are fully funded: 20,000 + 50,000");
    }

    @Test
    void sameIdempotencyKeyTwiceIsOneOrderWithOneIdAndOneHold() {
        final Fixture f = new Fixture();
        final var first = f.submit("k-1", buy(0L));
        // The retry even carries a different body: the stored command wins, the new body is ignored.
        final var second = f.submit("k-1", buy(0L, 10_000L, 9L));

        assertEquals(202, first.statusCode());
        assertEquals(first, second, "the original response is replayed, status code included");
        assertEquals(1, f.published.size());
        assertEquals(2L, f.published.get(0).quantity());
        assertEquals(new Balance(80_000L, 20_000L), f.usd());
    }

    @Test
    void publishFailureThenRetryPublishesTheSameOrderIdAndBytesAndReservesOnce() {
        final Fixture f = new Fixture();
        // The worst case: the write reached the log but the acknowledgement was lost.
        f.log = cmd -> {
            f.published.add(cmd);
            throw new IllegalStateException("ack timed out");
        };
        final var failed = f.submit("k-1", buy(0L));
        assertEquals(503, failed.statusCode());
        assertTrue(failed.body().startsWith("ORDER_LOG_UNAVAILABLE"), failed.body());
        assertEquals(new Balance(80_000L, 20_000L), f.usd(), "the hold stays: the order may be in the log");

        f.log = f.published::add;
        // The client builds the retry afresh (new timestamp, and here even a different size).
        final long id = orderId(f.submit("k-1", buy(0L, 10_000L, 4L)));

        assertEquals(2, f.published.size());
        assertEquals(id, f.published.get(0).orderId());
        assertArrayEquals(VortexWireCodec.encodeOrderCommand(f.published.get(0)),
                VortexWireCodec.encodeOrderCommand(f.published.get(1)),
                "the retry must log the very same command so the engine can drop it as a duplicate");
        assertEquals(new Balance(80_000L, 20_000L), f.usd(), "reserved once, for the original size");
        assertEquals(0, f.recovery(Duration.ZERO).runOnce(NOW.toEpochMilli() + 60_000L), "nothing left pending");
    }

    @Test
    void retryAfterTheOrderAlreadyFinishedIsAcceptedWithoutPublishingAgain() {
        final Fixture f = new Fixture();
        f.log = cmd -> {
            f.published.add(cmd);
            throw new IllegalStateException("ack timed out");
        };
        assertEquals(503, f.submit("k-1", buy(0L)).statusCode());
        final long id = f.published.get(0).orderId();
        // Meanwhile the engine matched the order completely: the risk sync spent the whole hold.
        assertTrue(f.holds.applyTrade(BTC_USD.symbolId(), 1L, id, 0L, ACCT, ACCT + 1, "USD", "BTC", 20_000L, 2L));

        f.log = f.published::add;
        assertEquals(id, orderId(f.submit("k-1", buy(0L))));
        assertEquals(1, f.published.size(), "the first copy reached the engine; a second copy is not sent");
        assertEquals(new Balance(80_000L, 0L), f.usd(), "and nothing is reserved a second time");
    }

    @Test
    void anIntentLeftBehindIsCompletedByTheRecoverySweeper() {
        final Fixture f = new Fixture();
        f.log = cmd -> {
            throw new IllegalStateException("Kafka unavailable");
        };
        assertEquals(503, f.submit("k-1", buy(0L)).statusCode());
        assertEquals(new Balance(80_000L, 20_000L), f.usd(), "funds are held for an order that is not logged yet");

        final PendingIntentRecovery recovery = f.recovery(Duration.ofSeconds(30));
        final long t0 = NOW.toEpochMilli();
        assertEquals(0, recovery.runOnce(t0 + 29_000L), "younger than staleAfter: a live request may still finish it");

        // The log is still down: the sweeper tries, fails, and leaves the intent in place.
        assertEquals(1, recovery.runOnce(t0 + 31_000L));
        assertEquals(1, recovery.failedCount());
        assertEquals(0, recovery.runOnce(t0 + 32_000L), "a failed intent is not retried until it is stale again");

        // The log comes back; the client never retries. The sweeper finishes the request.
        f.log = f.published::add;
        assertEquals(1, recovery.runOnce(t0 + 62_000L));
        assertEquals(2, recovery.resumedCount());
        assertEquals(1, recovery.completedCount());
        assertEquals(1, f.published.size());
        assertEquals(new Balance(80_000L, 20_000L), f.usd(), "the hold now belongs to a logged order");
        assertEquals(0, recovery.runOnce(t0 + 120_000L), "completed intents are no longer pending");

        // And if the client does come back later, it gets the outcome with the same order id.
        final var late = f.gateway.submitOrder(f.token, "k-1", buy(0L), 0L, NOW.plusSeconds(70));
        assertEquals(f.published.get(0).orderId(), orderId(late));
        assertEquals(1, f.published.size());
    }

    @Test
    void anIntentWhoseGatewayDiedBeforeReservingIsCompletedByTheSweeper() {
        final Fixture f = new Fixture();
        // A gateway wrote the intent and died on the next line: no reserve, no publish, no response.
        final OrderCommandMessage command = buy(41L);
        f.idem.claim("idem:" + ACCT + ":k-dead", ApiGatewayPipeline.Intent.encode(command, 0L),
                Duration.ofHours(24), NOW.toEpochMilli());
        assertEquals(new Balance(100_000L, 0L), f.usd());

        final PendingIntentRecovery recovery = f.recovery(Duration.ofSeconds(30));
        assertEquals(1, recovery.runOnce(NOW.toEpochMilli() + 30_000L));
        assertEquals(1, recovery.completedCount());
        assertEquals(List.of(command), f.published);
        assertEquals(new Balance(80_000L, 20_000L), f.usd());
    }

    @Test
    void aRejectedOrderStaysRejectedForItsKeyEvenIfFundsArriveLater() {
        final Fixture f = new Fixture();
        final var rejected = f.submit("k-1", buy(0L, 60_000L, 2L)); // needs 120,000
        assertEquals(422, rejected.statusCode());
        assertEquals("RISK_REJECTED:INSUFFICIENT_FUNDS", rejected.body());

        f.holds.creditAvailableOnce("test-dep-2", ACCT, "USD", 1_000_000L);
        assertEquals(rejected, f.submit("k-1", buy(0L, 60_000L, 2L)), "the client was told 'rejected': that is final");
        assertTrue(f.published.isEmpty());
        assertEquals(202, f.submit("k-2", buy(0L, 60_000L, 2L)).statusCode(), "a new request is evaluated afresh");
    }

    @Test
    void racingRequestsWithTheSameKeyAllReturnTheSameOrderId() throws Exception {
        final int threads = 8;
        final ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            for (int round = 0; round < 100; round++) {
                final Fixture f = new Fixture();
                final CountDownLatch go = new CountDownLatch(1);
                final List<Future<ApiGatewayPipeline.HttpResponse>> results = new ArrayList<>();
                for (int t = 0; t < threads; t++) {
                    results.add(pool.submit(() -> {
                        go.await();
                        return f.submit("k-race", buy(0L));
                    }));
                }
                go.countDown();
                final long id = orderId(results.get(0).get(120, TimeUnit.SECONDS));
                for (final Future<ApiGatewayPipeline.HttpResponse> r : results) {
                    assertEquals(id, orderId(r.get(120, TimeUnit.SECONDS)), "every racer must see the one order id");
                }
                // Racers that found the intent still pending resumed it, so the command may be logged more than
                // once; every copy must be the same command, and the funds must be held exactly once.
                assertTrue(!f.published.isEmpty() && f.published.size() <= threads);
                final byte[] bytes = VortexWireCodec.encodeOrderCommand(f.published.get(0));
                for (final OrderCommandMessage copy : f.published) {
                    assertEquals(id, copy.orderId());
                    assertArrayEquals(bytes, VortexWireCodec.encodeOrderCommand(copy));
                }
                assertEquals(new Balance(80_000L, 20_000L), f.usd());
            }
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void sweeperAndClientRetryResumingTheSameIntentAtOncePublishTheSameCommandAndReserveOnce() throws Exception {
        final Fixture f = new Fixture();
        f.log = cmd -> {
            throw new IllegalStateException("Kafka unavailable");
        };
        assertEquals(503, f.submit("k-1", buy(0L)).statusCode());

        // Both resumers are held inside the log write until the other one is there too, so neither can finish
        // first and turn the other into a plain replay.
        final CyclicBarrier bothInsideTheLogWrite = new CyclicBarrier(2);
        f.log = cmd -> {
            try {
                bothInsideTheLogWrite.await(60, TimeUnit.SECONDS);
            } catch (final Exception e) {
                throw new IllegalStateException("the two resumers did not overlap", e);
            }
            f.published.add(cmd);
        };
        final PendingIntentRecovery recovery = f.recovery(Duration.ofSeconds(30));
        final ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            final Future<Integer> sweep = pool.submit(() -> recovery.runOnce(NOW.toEpochMilli() + 31_000L));
            final Future<ApiGatewayPipeline.HttpResponse> retry = pool.submit(() -> f.submit("k-1", buy(0L)));
            assertEquals(1, sweep.get(120, TimeUnit.SECONDS));
            final long id = orderId(retry.get(120, TimeUnit.SECONDS));

            assertEquals(1, recovery.completedCount());
            assertEquals(2, f.published.size(), "both resumers wrote to the log");
            assertEquals(id, f.published.get(0).orderId());
            assertEquals(id, f.published.get(1).orderId());
            assertArrayEquals(VortexWireCodec.encodeOrderCommand(f.published.get(0)),
                    VortexWireCodec.encodeOrderCommand(f.published.get(1)));
            assertEquals(new Balance(80_000L, 20_000L), f.usd(), "funds reserved once");
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void cancelUsesTheSameIntentPathAndReservesNothing() {
        final Fixture f = new Fixture();
        final long id = orderId(f.submit("k-new", buy(0L)));

        f.log = cmd -> {
            throw new IllegalStateException("Kafka unavailable");
        };
        assertEquals(503, f.submit("k-cancel", cancel(id)).statusCode());
        f.log = f.published::add;
        final var cancelled = f.submit("k-cancel", cancel(id + 500L)); // the stored cancel wins over this body
        assertEquals(id, orderId(cancelled));
        assertEquals(cancelled, f.submit("k-cancel", cancel(id)));

        assertEquals(2, f.published.size());
        final OrderCommandMessage logged = f.published.get(1);
        assertEquals("CANCEL_ORDER", logged.commandType());
        assertEquals(id, logged.orderId());
        assertEquals(ACCT, logged.accountId());
        assertEquals(new Balance(80_000L, 20_000L), f.usd(), "a cancel request itself moves no funds");
    }

    @Test
    void theOutcomeIsRealEvenIfRecordingItFailsAndTheSweeperRecordsItLater() {
        final JwtVerifier jwt = new JwtVerifier(SECRET);
        final AtomicInMemoryBalanceHoldStore holds = new AtomicInMemoryBalanceHoldStore();
        holds.creditAvailableOnce("test-dep-3", ACCT, "USD", 100_000L);
        final InMemoryIdempotencyStore real = new InMemoryIdempotencyStore();
        final boolean[] storeDown = {true};
        final IdempotencyStore flaky = new IdempotencyStore() {
            @Override
            public ClaimResult claim(final String key, final String intent, final Duration ttl, final long now) {
                return real.claim(key, intent, ttl, now);
            }

            @Override
            public void complete(final String key, final String response, final Duration ttl, final long now) {
                if (storeDown[0]) {
                    throw new IllegalStateException("Redis unavailable");
                }
                real.complete(key, response, ttl, now);
            }

            @Override
            public List<PendingIntent> stalePending(final long notAfter, final long now, final int limit) {
                return real.stalePending(notAfter, now, limit);
            }
        };
        final List<OrderCommandMessage> published = new ArrayList<>();
        final ApiGatewayPipeline gateway = new ApiGatewayPipeline(jwt, new SlidingWindowRateLimiter(100, 1_000L), flaky,
                new InMemoryOrderIdAllocator(), new PreTradeRiskService(holds, Map.of("BTC-USD", BTC_USD)),
                published::add, Duration.ofMinutes(5));
        final String token = "Bearer " + jwt.issueToken(ACCT, NOW.plusSeconds(600));

        final long id = orderId(gateway.submitOrder(token, "k-1", buy(0L), 0L, NOW));
        assertEquals(1, published.size());

        storeDown[0] = false;
        final PendingIntentRecovery recovery = new PendingIntentRecovery(gateway, flaky, Duration.ofSeconds(30), 10,
                Duration.ofSeconds(1));
        assertEquals(1, recovery.runOnce(NOW.toEpochMilli() + 31_000L));
        assertEquals(1, recovery.completedCount());
        assertEquals(2, published.size(), "the order is still resting, so the same command is logged again");
        assertEquals(id, published.get(1).orderId());
        assertEquals(new Balance(80_000L, 20_000L), holds.getBalance(ACCT, "USD"));
        assertEquals(0, recovery.runOnce(NOW.toEpochMilli() + 120_000L));
    }

    @Test
    void rejectsRequestsThatCouldNeverBecomeAValidCommand() {
        final Fixture f = new Fixture();
        final OrderCommandMessage o = buy(0L);
        final OrderCommandMessage othersAccount = new OrderCommandMessage(o.eventId(), o.commandType(), o.symbolId(),
                o.symbol(), 0L, ACCT + 1, o.side(), o.orderType(), o.timeInForce(), o.stpMode(), o.price(),
                o.quantity(), o.submitTimeNanos(), 0L);
        assertEquals(403, f.submit("k-1", othersAccount).statusCode());

        final OrderCommandMessage badType = new OrderCommandMessage(o.eventId(), o.commandType(), o.symbolId(),
                o.symbol(), 0L, ACCT, o.side(), "STOP", o.timeInForce(), o.stpMode(), o.price(), o.quantity(),
                o.submitTimeNanos(), 0L);
        final var bad = f.submit("k-2", badType);
        assertEquals(400, bad.statusCode());
        assertEquals("INVALID_ORDER:orderType", bad.body());

        final OrderCommandMessage badCommand = new OrderCommandMessage(o.eventId(), "AMEND_ORDER", o.symbolId(),
                o.symbol(), 0L, ACCT, o.side(), o.orderType(), o.timeInForce(), o.stpMode(), o.price(), o.quantity(),
                o.submitTimeNanos(), 0L);
        assertEquals(400, f.submit("k-3", badCommand).statusCode());
        assertEquals(400, f.submit("k".repeat(ApiGatewayPipeline.MAX_IDEMPOTENCY_KEY_LENGTH + 1), o).statusCode());

        assertTrue(f.published.isEmpty());
        assertEquals(new Balance(100_000L, 0L), f.usd());
        assertEquals(0, f.recovery(Duration.ZERO).runOnce(NOW.toEpochMilli() + 1L), "none of them left an intent");
    }

    @Test
    void accountIdZeroMeansTheTokensAccount() {
        final Fixture f = new Fixture();
        final OrderCommandMessage o = buy(0L);
        final OrderCommandMessage noAccount = new OrderCommandMessage(o.eventId(), o.commandType(), o.symbolId(),
                o.symbol(), 0L, 0L, o.side(), o.orderType(), o.timeInForce(), o.stpMode(), o.price(), o.quantity(),
                o.submitTimeNanos(), 0L);
        orderId(f.submit("k-1", noAccount));
        assertEquals(ACCT, f.published.get(0).accountId());
    }

    @Test
    void rejectsWeakJwtSecret() {
        assertThrows(IllegalArgumentException.class, () -> new JwtVerifier("too-short".getBytes(StandardCharsets.UTF_8)));
    }
}
