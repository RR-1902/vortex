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

    /**
     * True to run every test of this class through the one-step admission (rate limit, claim with the order id and
     * reserve as one atomic step, the in-memory twin of {@code admit_order.lua}): see
     * {@link ApiGatewayPipelineOneStepAdmissionTest}.
     */
    boolean oneStepAdmission() {
        return false;
    }

    /** One gateway over in-memory stores, with an order log that can be told to fail. */
    private final class Fixture {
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
            final PreTradeRiskService risk = new PreTradeRiskService(holds, Map.of("BTC-USD", BTC_USD));
            gateway = oneStepAdmission()
                    ? new ApiGatewayPipeline(jwt, new OneStepInMemoryAdmission(limiter, idem,
                    new InMemoryOrderIdAllocator(), holds), idem, risk, cmd -> log.accept(cmd), Duration.ofMinutes(5),
                    ApiGatewayPipeline.DEFAULT_INTENT_TTL)
                    : new ApiGatewayPipeline(jwt, limiter, idem, new InMemoryOrderIdAllocator(), risk,
                    cmd -> log.accept(cmd), Duration.ofMinutes(5));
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
        final var second = f.submit("k-1", buy(0L));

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
        // The client builds the retry afresh (new timestamp, and it even names an order id of its own).
        final long id = orderId(f.submit("k-1", buy(31_337L)));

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
        assertTrue(f.holds.applyTrade(BTC_USD.symbolId(), 1L, id, 0L, ACCT, ACCT + 1, "USD", "BTC", 20_000L, 2L).applied());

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
        f.idem.claim("idem:" + ACCT + ":k-dead",
                ApiGatewayPipeline.Intent.encode(command, 0L, RequestFingerprint.of(command, 0L)),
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
        // A cancel of a different order under the same key is a different request: it resumes nothing.
        assertEquals(422, f.submit("k-cancel", cancel(id + 500L)).statusCode());
        assertEquals(1, f.published.size());
        final var cancelled = f.submit("k-cancel", cancel(id));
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
    void aCancelSentWithAnOrdersKeyIsRefusedAndNoCancelIsPublished() {
        final Fixture f = new Fixture();
        final var accepted = f.submit("k-1", buy(0L));
        final long id = orderId(accepted);

        final var cancelUnderTheSameKey = f.submit("k-1", cancel(id));
        assertEquals(422, cancelUnderTheSameKey.statusCode(), "must not replay the order's 202 as if the cancel was accepted");
        assertTrue(cancelUnderTheSameKey.body().startsWith("IDEMPOTENCY_KEY_REUSED"), cancelUnderTheSameKey.body());
        assertTrue(cancelUnderTheSameKey.acceptedOrderId().isEmpty());
        assertEquals(1, f.published.size(), "nothing was published for the refused request");
        assertEquals("NEW_ORDER", f.published.get(0).commandType());
        assertEquals(new Balance(80_000L, 20_000L), f.usd());

        assertEquals(accepted, f.submit("k-1", buy(0L)), "the key still belongs to the order and still replays it");
        assertEquals(202, f.submit("k-2", cancel(id)).statusCode(), "the cancel goes through under its own key");
        assertEquals("CANCEL_ORDER", f.published.get(1).commandType());
    }

    @Test
    void aCancelRequestCannotResumeAPendingOrderIntent() {
        final Fixture f = new Fixture();
        f.log = cmd -> {
            throw new IllegalStateException("Kafka unavailable");
        };
        assertEquals(503, f.submit("k-1", buy(0L)).statusCode());
        f.log = f.published::add;

        // Before the fix this published the pending NEW_ORDER and answered the cancel with ACCEPTED:<its id>.
        final var cancelUnderTheSameKey = f.submit("k-1", cancel(5L));
        assertEquals(422, cancelUnderTheSameKey.statusCode());
        assertTrue(cancelUnderTheSameKey.body().startsWith("IDEMPOTENCY_KEY_REUSED"), cancelUnderTheSameKey.body());
        assertTrue(f.published.isEmpty(), "a mismatched request resumes nothing");

        // The intent is still there and still the order: the matching retry (or the sweeper) finishes it.
        final long id = orderId(f.submit("k-1", buy(0L)));
        assertEquals(1, f.published.size());
        assertEquals("NEW_ORDER", f.published.get(0).commandType());
        assertEquals(id, f.published.get(0).orderId());
        assertEquals(new Balance(80_000L, 20_000L), f.usd());
    }

    @Test
    void aDifferentOrderUnderTheSameKeyIsRefusedInsteadOfAnsweredWithTheFirstOrdersId() {
        final Fixture f = new Fixture();
        final OrderCommandMessage o = buy(0L);
        final var first = f.submit("k-1", o);
        assertEquals(202, first.statusCode());

        final List<OrderCommandMessage> different = List.of(
                buy(0L, 10_000L, 9L),
                buy(0L, 9_999L, 2L),
                with(o, "SELL", o.orderType(), o.timeInForce(), o.stpMode()),
                with(o, o.side(), "MARKET", o.timeInForce(), o.stpMode()),
                with(o, o.side(), o.orderType(), "IOC", o.stpMode()),
                with(o, o.side(), o.orderType(), o.timeInForce(), "CANCEL_BOTH"));
        for (final OrderCommandMessage other : different) {
            // Each of these is a valid order in its own right (the market buy has its cap): a request that is
            // refused for its own shape is told so before the key is even looked at.
            final var resp = f.gateway.submitOrder(f.token, "k-1", other,
                    "MARKET".equals(other.orderType()) ? 20_000L : 0L, NOW);
            assertEquals(422, resp.statusCode(), other.toString());
            assertTrue(resp.body().startsWith("IDEMPOTENCY_KEY_REUSED"), resp.body());
        }
        // The market-buy cap is part of the request too.
        assertEquals(422, f.gateway.submitOrder(f.token, "k-1", o, 5_000L, NOW).statusCode());

        assertEquals(1, f.published.size());
        assertEquals(new Balance(80_000L, 20_000L), f.usd(), "nothing was reserved for the refused requests");
        assertEquals(first, f.submit("k-1", o));
    }

    @Test
    void theSameRequestSentAgainReplaysEvenThoughTheClientRebuiltIt() {
        final Fixture f = new Fixture();
        final var first = f.submit("k-1", buy(0L));
        // What a client naturally changes when it builds the retry: event id, timestamps, its own sequence
        // number, whatever order id and symbol id it put in. None of that is the request.
        final OrderCommandMessage rebuilt = new OrderCommandMessage("another-event-id", "NEW_ORDER", 77, "BTC-USD",
                424_242L, 0L, "BUY", "LIMIT", "GTC", "CANCEL_RESTING", 10_000L, 2L, System.nanoTime() + 5_000L, 99L);
        assertEquals(first, f.submit("k-1", rebuilt));
        assertEquals(1, f.published.size());
        assertEquals(new Balance(80_000L, 20_000L), f.usd());

        final long id = orderId(first);
        final var cancelled = f.submit("k-c", cancel(id));
        final OrderCommandMessage cancelRebuilt = new OrderCommandMessage("c-again", "CANCEL_ORDER", 5, "BTC-USD", id,
                ACCT, "BUY", "LIMIT", "GTC", "CANCEL_RESTING", 0L, 0L, System.nanoTime() + 9_000L, 3L);
        assertEquals(cancelled, f.submit("k-c", cancelRebuilt));
        assertEquals(2, f.published.size());
    }

    @Test
    void theSymbolIdIsTakenFromTheServersConfigurationNeverFromTheClient() {
        final Fixture f = new Fixture();
        final OrderCommandMessage o = buy(0L);
        // symbol "BTC-USD" with a symbol id of the client's choosing: the engine would dead-letter the command
        // (symbol / id mismatch) with no lifecycle event, and the hold placed here would never be released.
        final OrderCommandMessage wrongId = new OrderCommandMessage(o.eventId(), o.commandType(), 999, "BTC-USD", 0L,
                ACCT, o.side(), o.orderType(), o.timeInForce(), o.stpMode(), o.price(), o.quantity(),
                o.submitTimeNanos(), 0L);
        final long id = orderId(f.submit("k-1", wrongId));
        assertEquals(BTC_USD.symbolId(), f.published.get(0).symbolId());

        final OrderCommandMessage c = cancel(id);
        final OrderCommandMessage cancelWrongId = new OrderCommandMessage(c.eventId(), c.commandType(), 999, "BTC-USD",
                id, ACCT, c.side(), c.orderType(), c.timeInForce(), c.stpMode(), 0L, 0L, c.submitTimeNanos(), 0L);
        assertEquals(202, f.submit("k-2", cancelWrongId).statusCode());
        assertEquals(BTC_USD.symbolId(), f.published.get(1).symbolId());
    }

    @Test
    void anUnknownSymbolIsRefusedBeforeAnythingIsClaimedOrReserved() {
        final Fixture f = new Fixture();
        final OrderCommandMessage o = buy(0L);
        final OrderCommandMessage unknown = new OrderCommandMessage(o.eventId(), o.commandType(), BTC_USD.symbolId(),
                "ETH-USD", 0L, ACCT, o.side(), o.orderType(), o.timeInForce(), o.stpMode(), o.price(), o.quantity(),
                o.submitTimeNanos(), 0L);
        final var resp = f.submit("k-1", unknown);
        assertEquals(400, resp.statusCode());
        assertEquals("UNKNOWN_SYMBOL", resp.body());
        assertTrue(f.published.isEmpty());
        assertEquals(new Balance(100_000L, 0L), f.usd());
        assertEquals(0, f.recovery(Duration.ZERO).runOnce(NOW.toEpochMilli() + 1L), "no intent was written");
        // the key was not consumed by the refused request
        assertEquals(1L, orderId(f.submit("k-1", o)), "and no order id was spent on it");
    }

    /**
     * Keys written by the previous gateway version carry no fingerprint. They must stay usable through an
     * upgrade: an old intent still holds funds that only resuming it can attach to an order.
     */
    @Test
    void intentsAndResponsesStoredBeforeFingerprintsExistedAreStillResumedAndReplayed() {
        final Fixture f = new Fixture();
        final OrderCommandMessage command = buy(41L);
        final String legacyIntent = "I|41|0|" + java.util.Base64.getEncoder()
                .encodeToString(VortexWireCodec.encodeOrderCommand(command));
        f.idem.claim("idem:" + ACCT + ":k-old", legacyIntent, Duration.ofHours(24), NOW.toEpochMilli());
        assertEquals(41L, orderId(f.submit("k-old", buy(0L))), "a client retry resumes it");
        assertEquals(List.of(command), f.published);
        assertEquals(41L, orderId(f.submit("k-old", buy(0L))), "and the response it produced replays");
        assertEquals(1, f.published.size());

        f.idem.claim("idem:" + ACCT + ":k-older", "D|202|ACCEPTED:17", Duration.ofHours(24), NOW.toEpochMilli());
        assertEquals(17L, orderId(f.submit("k-older", buy(0L))));
        f.idem.claim("idem:" + ACCT + ":k-bad", "garbage", Duration.ofHours(24), NOW.toEpochMilli());
        assertEquals(409, f.submit("k-bad", buy(0L)).statusCode());
        f.idem.claim("idem:" + ACCT + ":k-bad2", "I2|1|0|short|AAAA", Duration.ofHours(24), NOW.toEpochMilli());
        assertEquals(409, f.submit("k-bad2", buy(0L)).statusCode());
        assertEquals(1, f.published.size());
    }

    private static OrderCommandMessage with(final OrderCommandMessage o, final String side, final String orderType,
                                            final String timeInForce, final String stpMode) {
        return new OrderCommandMessage(o.eventId(), o.commandType(), o.symbolId(), o.symbol(), o.orderId(),
                o.accountId(), side, orderType, timeInForce, stpMode, o.price(), o.quantity(), o.submitTimeNanos(),
                o.clientSequence());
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
            public java.util.Optional<String> lookup(final String key, final long now) {
                return real.lookup(key, now);
            }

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

    /**
     * Every id taken from the sequence moves it forward, and ids taken faster than the clock shorten the time
     * the engine's replay window covers. A retry of a key that already exists must not take one.
     */
    @Test
    void aRetryOrReplayOfAnExistingKeyTakesNoNewOrderId() {
        final Fixture f = new Fixture();
        assertEquals(1L, orderId(f.submit("k-1", buy(0L))));
        for (int i = 0; i < 5; i++) {
            assertEquals(1L, orderId(f.submit("k-1", buy(0L)))); // replays of a finished request
        }
        // A pending intent (the log is down) retried by the client: resumed each time, still no new id.
        f.log = cmd -> {
            throw new IllegalStateException("kafka down");
        };
        for (int i = 0; i < 5; i++) {
            assertEquals(503, f.submit("k-2", buy(0L)).statusCode());
        }
        f.log = f.published::add;
        assertEquals(2L, orderId(f.submit("k-2", buy(0L))), "the pending order keeps the one id it was given");
        assertEquals(3L, orderId(f.submit("k-3", buy(0L))), "ten retries in between took no id from the sequence");
    }

    /** A request that is refused before it could ever be published must not take an order id or claim its key. */
    @Test
    void requestsRefusedBeforeTheyCanBePublishedTakeNoOrderIdAndClaimNoKey() {
        final Fixture f = new Fixture();
        final OrderCommandMessage o = buy(0L);
        final OrderCommandMessage marketBuy = new OrderCommandMessage(o.eventId(), o.commandType(), o.symbolId(),
                o.symbol(), 0L, ACCT, "BUY", "MARKET", "IOC", o.stpMode(), 0L, 1L, o.submitTimeNanos(), 0L);
        final OrderCommandMessage unknownSymbol = new OrderCommandMessage(o.eventId(), o.commandType(), 1,
                "DOGE-USD", 0L, ACCT, o.side(), o.orderType(), o.timeInForce(), o.stpMode(), o.price(), o.quantity(),
                o.submitTimeNanos(), 0L);

        assertEquals("RISK_REJECTED:INVALID_QUANTITY", f.submit("k-1", buy(0L, 10_000L, 0L)).body());
        assertEquals("RISK_REJECTED:INVALID_QUANTITY", f.submit("k-1", buy(0L, 10_000L, -3L)).body());
        assertEquals("RISK_REJECTED:INVALID_PRICE", f.submit("k-1", buy(0L, 0L, 2L)).body());
        assertEquals("RISK_REJECTED:NOTIONAL_OVERFLOW", f.submit("k-1", buy(0L, Long.MAX_VALUE, 2L)).body());
        assertEquals("RISK_REJECTED:MISSING_MARKET_BUY_CAP", f.gateway.submitOrder(f.token, "k-1", marketBuy, 0L, NOW).body());
        assertEquals(422, f.submit("k-1", buy(0L, 10_000L, 0L)).statusCode());
        assertEquals(400, f.submit("k-1", unknownSymbol).statusCode());

        // None of them left anything behind: no intent, no hold, and the key is still free for a real order,
        // which gets the first id of the sequence.
        assertEquals(0, f.recovery(Duration.ZERO).runOnce(NOW.toEpochMilli() + 1L));
        assertEquals(new Balance(100_000L, 0L), f.usd());
        assertEquals(1L, orderId(f.submit("k-1", buy(0L))), "seven refused requests took no order id");
        assertEquals(1, f.published.size());
    }

    /** Price, quantity and notional are bounded so no balance can be pushed towards the 64-bit edge. */
    @Test
    void ordersBeyondTheAmountBoundsAreRefused() {
        final Fixture f = new Fixture();
        final long max = com.vortex.contracts.AmountLimits.MAX_ORDER_AMOUNT;
        final OrderCommandMessage o = buy(0L);
        final OrderCommandMessage marketBuy = new OrderCommandMessage(o.eventId(), o.commandType(), o.symbolId(),
                o.symbol(), 0L, ACCT, "BUY", "MARKET", "IOC", o.stpMode(), 0L, 1L, o.submitTimeNanos(), 0L);
        final OrderCommandMessage hugeSell = new OrderCommandMessage(o.eventId(), o.commandType(), o.symbolId(),
                o.symbol(), 0L, ACCT, "SELL", "LIMIT", "GTC", o.stpMode(), 1L, max + 1, o.submitTimeNanos(), 0L);

        assertEquals("RISK_REJECTED:AMOUNT_TOO_LARGE", f.submit("k-1", buy(0L, max + 1, 1L)).body(), "price");
        assertEquals("RISK_REJECTED:AMOUNT_TOO_LARGE", f.submit("k-2", hugeSell).body(), "quantity");
        assertEquals("RISK_REJECTED:AMOUNT_TOO_LARGE",
                f.submit("k-3", buy(0L, 2_000_000_000L, 1_000_000_000L)).body(), "notional 2 x 10^18");
        assertEquals("RISK_REJECTED:AMOUNT_TOO_LARGE",
                f.gateway.submitOrder(f.token, "k-4", marketBuy, max + 1, NOW).body(), "market buy cap");
        assertTrue(f.published.isEmpty());

        // Exactly at the bound the order passes the static checks and reaches the funds decision.
        assertEquals("RISK_REJECTED:INSUFFICIENT_FUNDS",
                f.submit("k-5", buy(0L, 1_000_000_000L, 1_000_000_000L)).body(), "notional exactly 10^18");
        assertEquals("RISK_REJECTED:INSUFFICIENT_FUNDS",
                f.gateway.submitOrder(f.token, "k-6", marketBuy, max, NOW).body());
    }

    /**
     * The store accepts the claim but its reply is lost. Answering "nothing happened" would be false: the
     * intent exists and the sweeper will execute it. The answer has to say so.
     */
    @Test
    void whenTheStoreDoesNotAnswerTheReplySaysTheRequestMayStillBeExecuted() {
        final InMemoryIdempotencyStore real = new InMemoryIdempotencyStore();
        final java.util.concurrent.atomic.AtomicBoolean loseReply = new java.util.concurrent.atomic.AtomicBoolean(true);
        final IdempotencyStore lossy = new IdempotencyStore() {
            @Override
            public java.util.Optional<String> lookup(final String key, final long now) {
                return real.lookup(key, now);
            }

            @Override
            public ClaimResult claim(final String key, final String intent, final Duration ttl, final long now) {
                final ClaimResult result = real.claim(key, intent, ttl, now);
                if (loseReply.getAndSet(false)) {
                    throw new IllegalStateException("connection reset after the command was sent");
                }
                return result;
            }

            @Override
            public void complete(final String key, final String response, final Duration ttl, final long now) {
                real.complete(key, response, ttl, now);
            }

            @Override
            public List<PendingIntent> stalePending(final long notAfter, final long now, final int limit) {
                return real.stalePending(notAfter, now, limit);
            }
        };
        final Fixture f = new Fixture();
        final List<OrderCommandMessage> published = new ArrayList<>();
        final ApiGatewayPipeline gateway = new ApiGatewayPipeline(f.jwt, new SlidingWindowRateLimiter(100, 1_000L),
                lossy, new InMemoryOrderIdAllocator(), new PreTradeRiskService(f.holds, Map.of("BTC-USD", BTC_USD)),
                published::add, Duration.ofMinutes(5));

        final var unknown = gateway.submitOrder(f.token, "k-1", buy(0L), 0L, NOW);
        assertEquals(503, unknown.statusCode());
        assertTrue(unknown.body().startsWith("GATEWAY_STATE_UNAVAILABLE:"), unknown.body());
        assertTrue(unknown.body().contains("may still be executed"), unknown.body());
        assertTrue(unknown.body().contains("same Idempotency-Key"), unknown.body());
        assertTrue(published.isEmpty());

        // And it is: nobody retries, the sweeper finds the intent and publishes the order.
        final PendingIntentRecovery recovery =
                new PendingIntentRecovery(gateway, lossy, Duration.ZERO, 10, Duration.ofSeconds(1));
        assertEquals(1, recovery.runOnce(NOW.toEpochMilli() + 1L));
        assertEquals(1, published.size());
        // The client's retry with the same key gets that order, not a second one.
        assertEquals(published.get(0).orderId(), orderId(gateway.submitOrder(f.token, "k-1", buy(0L), 0L, NOW)));
        assertEquals(1, published.size());
    }

    /**
     * The reserve script ran (funds moved to the hold) and only its reply was lost: a command timeout. The
     * request is answered 503, the intent stays, and resuming it, by the client's retry or by the sweeper, finds
     * the hold it made (decided once per order id) instead of reserving a second time. This is what makes a short
     * Redis command timeout safe (ADR 0018); {@code RedisTimeoutLiveTest} shows the same against real Redis.
     */
    @Test
    void aReserveWhoseReplyIsLostIsResumedWithoutReservingTwice() {
        final AtomicInMemoryBalanceHoldStore real = new AtomicInMemoryBalanceHoldStore();
        real.creditAvailableOnce("test-dep-lost", ACCT, "USD", 100_000L);
        final java.util.concurrent.atomic.AtomicInteger lose = new java.util.concurrent.atomic.AtomicInteger(2);
        final com.vortex.risk.BalanceHoldStore lossy = new com.vortex.risk.BalanceHoldStore() {
            @Override
            public boolean creditAvailableOnce(final String eventId, final long accountId, final String asset,
                                               final long amount) {
                return real.creditAvailableOnce(eventId, accountId, asset, amount);
            }

            @Override
            public Balance getBalance(final long accountId, final String asset) {
                return real.getBalance(accountId, asset);
            }

            @Override
            public ReserveResult reserve(final long orderId, final long accountId, final String asset,
                                         final long amount) {
                final ReserveResult result = real.reserve(orderId, accountId, asset, amount);
                if (lose.getAndDecrement() > 0) {
                    throw new IllegalStateException("command timed out after 2 s (the script had run)");
                }
                return result;
            }

            @Override
            public ReleaseResult release(final long orderId, final long amount) {
                return real.release(orderId, amount);
            }

            @Override
            public TradeResult applyTrade(final int symbolId, final long tradeId, final long buyOrderId,
                                          final long sellOrderId, final long buyerAccountId,
                                          final long sellerAccountId, final String quoteAsset,
                                          final String baseAsset, final long notional, final long qty) {
                return real.applyTrade(symbolId, tradeId, buyOrderId, sellOrderId, buyerAccountId, sellerAccountId,
                        quoteAsset, baseAsset, notional, qty);
            }
        };
        final JwtVerifier jwt = new JwtVerifier(SECRET);
        final InMemoryIdempotencyStore idem = new InMemoryIdempotencyStore();
        final List<OrderCommandMessage> published = new ArrayList<>();
        final ApiGatewayPipeline gateway = new ApiGatewayPipeline(jwt, new SlidingWindowRateLimiter(100, 1_000L), idem,
                new InMemoryOrderIdAllocator(), new PreTradeRiskService(lossy, Map.of("BTC-USD", BTC_USD)),
                published::add, Duration.ofMinutes(5));
        final String token = "Bearer " + jwt.issueToken(ACCT, NOW.plusSeconds(600));

        final var first = gateway.submitOrder(token, "k-lost", buy(0L), 0L, NOW);
        assertEquals(503, first.statusCode(), first.body());
        assertTrue(first.body().startsWith("RISK_STORE_UNAVAILABLE"), first.body());
        assertTrue(published.isEmpty(), "nothing may be published before the reserve has answered");
        assertEquals(new Balance(80_000L, 20_000L), real.getBalance(ACCT, "USD"), "the script did run");

        // The sweeper's attempt loses its reply too: still one hold, still nothing published.
        final PendingIntentRecovery recovery =
                new PendingIntentRecovery(gateway, idem, Duration.ZERO, 10, Duration.ofSeconds(1));
        assertEquals(1, recovery.runOnce(NOW.toEpochMilli() + 1L));
        assertEquals(1, recovery.failedCount());
        assertEquals(new Balance(80_000L, 20_000L), real.getBalance(ACCT, "USD"));
        assertTrue(published.isEmpty());

        // The client retries with the same key: the reserve finds its own hold (DUPLICATE_IDEMPOTENT), the order
        // is published once, with the id the intent was created with, and reserved once.
        final long id = orderId(gateway.submitOrder(token, "k-lost", buy(0L), 0L, NOW.plusSeconds(1)));
        assertEquals(1, published.size());
        assertEquals(id, published.get(0).orderId());
        assertEquals(new Balance(80_000L, 20_000L), real.getBalance(ACCT, "USD"), "reserved exactly once");
        assertEquals(0, recovery.runOnce(NOW.toEpochMilli() + 120_000L), "nothing is left pending");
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
