package com.vortex.app;

import com.vortex.contracts.OrderCommandMessage;
import com.vortex.contracts.SymbolConfig;
import com.vortex.contracts.VortexWireCodec;
import com.vortex.gateway.ApiGatewayPipeline;
import com.vortex.settlement.DoubleEntryLedgerService.AccountBalance;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.UnaryOperator;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Every hold placed for an order must end up either consumed by trades or released when the order
 * finishes, never both and never neither. The hot risk store and the settlement ledger must agree.
 *
 * <p>Order ids are assigned by the gateway; tests take them from the accepted response.
 */
class HoldAccountingTest {
    private static final byte[] JWT_SECRET = "vortex-hold-accounting-test-secret-32+b".getBytes(StandardCharsets.UTF_8);
    private static final SymbolConfig BTC_USD = new SymbolConfig(1, "BTC-USD", "BTC", "USD", 100L, 1L);
    private static final long BUYER = 10L;
    private static final long SELLER = 20L;

    @Test
    void partialFillThenCancelSpendsOnlyWhatFilledAndUnlocksTheRest() {
        try (VortexExchangeNode node = new VortexExchangeNode(BTC_USD, JWT_SECRET, 1_000, 64)) {
            node.deposit("dep-buyer", BUYER, "USD", 1_000L);
            node.deposit("dep-seller", SELLER, "BTC", 4L);

            submit(node, SELLER, "k1", newOrder(SELLER, "SELL", 100L, 4L));
            final long buy = submit(node, BUYER, "k2", newOrder(BUYER, "BUY", 100L, 10L)); // 4 fill, 6 rest
            submit(node, BUYER, "k3", cancel(buy, BUYER));
            node.awaitDrained();

            // Buyer paid 4 x 100 = 400, got 4 BTC, nothing left locked.
            assertBalance(node, BUYER, "USD", 600L, 0L);
            assertBalance(node, BUYER, "BTC", 4L, 0L);
            assertBalance(node, SELLER, "USD", 400L, 0L);
            assertBalance(node, SELLER, "BTC", 0L, 0L);
        }
    }

    @Test
    void fullFillAtBetterPriceReturnsTheUnspentDifference() {
        try (VortexExchangeNode node = new VortexExchangeNode(BTC_USD, JWT_SECRET, 1_000, 64)) {
            node.deposit("dep-buyer", BUYER, "USD", 1_000L);
            node.deposit("dep-seller", SELLER, "BTC", 10L);

            submit(node, SELLER, "k1", newOrder(SELLER, "SELL", 99L, 10L));
            submit(node, BUYER, "k2", newOrder(BUYER, "BUY", 100L, 10L)); // locks 1000, fills at 99 -> spends 990

            assertBalance(node, BUYER, "USD", 10L, 0L);
            assertBalance(node, BUYER, "BTC", 10L, 0L);
            assertBalance(node, SELLER, "USD", 990L, 0L);
            assertBalance(node, SELLER, "BTC", 0L, 0L);
            assertTrue(node.reconcile().balanced(), "ledger must reconcile: " + node.reconcile().findings());
        }
    }

    /**
     * Guarantee 1. The old gateway let the client pick the order id, so a second request could name a live
     * order's id and be accepted with nothing reserved. Now the id belongs to the request's Idempotency-Key.
     */
    @Test
    void sameIdempotencyKeyTwiceIsOneOrderWithTheSameIdAndFundsReservedOnce() {
        try (VortexExchangeNode node = new VortexExchangeNode(BTC_USD, JWT_SECRET, 1_000, 64)) {
            node.deposit("dep-buyer", BUYER, "USD", 1_000L);

            final long first = submit(node, BUYER, "same-key", newOrder(BUYER, "BUY", 100L, 5L)); // rests, locks 500
            final long second = submit(node, BUYER, "same-key", newOrder(BUYER, "BUY", 100L, 5L));

            assertEquals(first, second);
            assertEquals(1, node.ordersProcessed(), "the engine saw one order");
            assertBalance(node, BUYER, "USD", 500L, 500L);
            assertEquals(List.of(new com.vortex.marketdata.L2OrderBookView.Level(100L, 5L, 1)),
                    node.depthSnapshot(5).bids(), "one resting order of 5, not two");
        }
    }

    /**
     * Guarantee 4, and the attack it closes: cancel order X, then at once submit a much larger order under the
     * same id X. The old risk store saw "hold:X exists" and accepted the big order with nothing reserved.
     */
    @Test
    void aClientSuppliedOrderIdIsIgnoredSoAnIdCanNeverBeReusedForABiggerOrder() {
        try (VortexExchangeNode node = new VortexExchangeNode(BTC_USD, JWT_SECRET, 1_000, 64)) {
            node.deposit("dep-buyer", BUYER, "USD", 1_000L);

            final long small = submit(node, BUYER, "k-small", withClientOrderId(newOrder(BUYER, "BUY", 100L, 1L), 7L));
            assertNotEquals(7L, small, "the gateway assigns the id");
            assertBalance(node, BUYER, "USD", 900L, 100L);

            // "Resubmit X much larger": the client names the id the gateway gave the small order.
            final var big = submitRaw(node, BUYER, "k-big", withClientOrderId(newOrder(BUYER, "BUY", 100L, 50L), small));
            assertEquals(422, big.statusCode(), "5,000 needed, 900 available: " + big.body());
            assertEquals("RISK_REJECTED:INSUFFICIENT_FUNDS", big.body());

            // A fundable one under the same claimed id is simply a second order with its own id and its own hold.
            final long second = submit(node, BUYER, "k-second",
                    withClientOrderId(newOrder(BUYER, "BUY", 100L, 4L), small));
            assertNotEquals(small, second);
            assertBalance(node, BUYER, "USD", 500L, 500L);

            submit(node, BUYER, "k-c1", cancel(small, BUYER));
            submit(node, BUYER, "k-c2", cancel(second, BUYER));
            assertBalance(node, BUYER, "USD", 1_000L, 0L);
            assertTrue(node.reconcile().balanced(), "ledger must reconcile: " + node.reconcile().findings());
        }
    }

    /**
     * Guarantee 2. The hand-off to the engine succeeds but reports failure (a lost acknowledgement). The retry
     * must send the very same command: same order id, same bytes, even though the client rebuilt its request.
     */
    @Test
    void aPublishFailureFollowedByARetryPublishesTheSameOrderIdAndBytesAndReservesOnce() {
        final List<OrderCommandMessage> logged = new ArrayList<>();
        final AtomicInteger failuresLeft = new AtomicInteger(1);
        final UnaryOperator<Consumer<OrderCommandMessage>> lostAck = real -> cmd -> {
            real.accept(cmd);
            logged.add(cmd);
            if (failuresLeft.getAndDecrement() > 0) {
                throw new IllegalStateException("acknowledgement lost");
            }
        };
        try (VortexExchangeNode node = new VortexExchangeNode(BTC_USD, JWT_SECRET, 1_000, 64, lostAck)) {
            node.deposit("dep-buyer", BUYER, "USD", 1_000L);

            final var failed = submitRaw(node, BUYER, "k1", newOrder(BUYER, "BUY", 100L, 5L));
            assertEquals(503, failed.statusCode(), failed.body());
            node.awaitDrained();
            assertBalance(node, BUYER, "USD", 500L, 500L); // the order is in fact resting

            // newOrder() stamps a fresh submit time, as a real client retry would. (The same key with a different
            // order, say another size, would be refused: 422 IDEMPOTENCY_KEY_REUSED.)
            assertEquals(422, submitRaw(node, BUYER, "k1", newOrder(BUYER, "BUY", 100L, 9L)).statusCode());
            final long id = submit(node, BUYER, "k1", newOrder(BUYER, "BUY", 100L, 5L));

            assertEquals(2, logged.size());
            assertEquals(id, logged.get(0).orderId());
            assertArrayEquals(VortexWireCodec.encodeOrderCommand(logged.get(0)),
                    VortexWireCodec.encodeOrderCommand(logged.get(1)), "the retry re-sent the stored command");
            // The engine dropped the second copy of a live order; one order of 5 rests, 500 is locked once.
            assertBalance(node, BUYER, "USD", 500L, 500L);
            assertEquals(List.of(new com.vortex.marketdata.L2OrderBookView.Level(100L, 5L, 1)),
                    node.depthSnapshot(5).bids());
            assertTrue(node.reconcile().balanced(), "ledger must reconcile: " + node.reconcile().findings());

            submit(node, BUYER, "k2", cancel(id, BUYER));
            assertBalance(node, BUYER, "USD", 1_000L, 0L);
        }
    }

    /**
     * Guarantee 3. Funds are reserved, the hand-off fails, and the client never comes back. Without recovery
     * the 500 would stay locked for ever with no order behind it.
     */
    @Test
    void anIntentLeftBehindIsCompletedByTheSweeperSoItsHoldBelongsToARealOrder() {
        final AtomicInteger failuresLeft = new AtomicInteger(1);
        final UnaryOperator<Consumer<OrderCommandMessage>> downOnce = real -> cmd -> {
            if (failuresLeft.getAndDecrement() > 0) {
                throw new IllegalStateException("order log unavailable");
            }
            real.accept(cmd);
        };
        try (VortexExchangeNode node = new VortexExchangeNode(BTC_USD, JWT_SECRET, 1_000, 64, downOnce)) {
            node.deposit("dep-buyer", BUYER, "USD", 1_000L);

            assertEquals(503, submitRaw(node, BUYER, "k1", newOrder(BUYER, "BUY", 100L, 5L)).statusCode());
            assertEquals(new com.vortex.risk.BalanceHoldStore.Balance(500L, 500L), node.riskBalance(BUYER, "USD"),
                    "risk holds 500 for an order the engine has never seen");
            assertEquals(0, node.ordersProcessed());

            // (The node's own background sweeper would do this after 30 s; the test does not wait for it.)
            node.recoverPendingIntentsNow();
            node.awaitDrained();

            assertEquals(1, node.intentRecovery().completedCount());
            assertEquals(1, node.ordersProcessed(), "the order reached the engine");
            assertBalance(node, BUYER, "USD", 500L, 500L); // ledger and risk agree again
            assertEquals(0, node.recoverPendingIntentsNow(), "nothing is pending any more");

            // The hold now follows the order's life like any other: cancelling returns it.
            final long id = submit(node, BUYER, "k1", newOrder(BUYER, "BUY", 100L, 5L)); // replay: learn the id
            submit(node, BUYER, "k2", cancel(id, BUYER));
            assertBalance(node, BUYER, "USD", 1_000L, 0L);
            assertTrue(node.reconcile().balanced(), "ledger must reconcile: " + node.reconcile().findings());
        }
    }

    @Test
    void aRepeatedDepositEventCreditsLedgerAndRiskStoreOnce() {
        try (VortexExchangeNode node = new VortexExchangeNode(BTC_USD, JWT_SECRET, 1_000, 64)) {
            node.deposit("dep-1", BUYER, "USD", 1_000L);
            node.deposit("dep-1", BUYER, "USD", 1_000L); // the same event delivered again
            assertBalance(node, BUYER, "USD", 1_000L, 0L);
        }
    }

    @Test
    void marketBuyLocksItsCapSpendsAtMostTheCapAndReturnsTheRest() {
        try (VortexExchangeNode node = new VortexExchangeNode(BTC_USD, JWT_SECRET, 1_000, 64)) {
            node.deposit("dep-buyer", BUYER, "USD", 1_000L);
            node.deposit("dep-seller", SELLER, "BTC", 10L);

            submit(node, SELLER, "k1", newOrder(SELLER, "SELL", 100L, 5L));
            submit(node, SELLER, "k2", newOrder(SELLER, "SELL", 110L, 5L));
            // MARKET BUY 10 with a 945 cap: 5 @ 100 + 4 @ 110 = 940; a 10th unit would need 1,050.
            submit(node, BUYER, "k3", new OrderCommandMessage("new-3", "NEW_ORDER", BTC_USD.symbolId(),
                    BTC_USD.symbol(), 0L, BUYER, "BUY", "MARKET", "IOC", "CANCEL_RESTING", 945L, 10L,
                    System.nanoTime(), 0L));

            assertBalance(node, BUYER, "USD", 60L, 0L);
            assertBalance(node, BUYER, "BTC", 9L, 0L);
            assertBalance(node, SELLER, "USD", 940L, 0L);
            assertBalance(node, SELLER, "BTC", 0L, 1L); // 1 BTC still resting @ 110
            assertTrue(node.reconcile().balanced(), "ledger must reconcile: " + node.reconcile().findings());
        }
    }

    @Test
    void rejectedCancelFromAnotherAccountDoesNotFreeTheRestingOrdersHold() {
        try (VortexExchangeNode node = new VortexExchangeNode(BTC_USD, JWT_SECRET, 1_000, 64)) {
            node.deposit("dep-buyer", BUYER, "USD", 1_000L);

            final long resting = submit(node, BUYER, "k1", newOrder(BUYER, "BUY", 100L, 5L)); // rests, locks 500
            // Another account tries to cancel it: the engine rejects the cancel (ORDER_NOT_FOUND)...
            submit(node, SELLER, "k2", cancel(resting, SELLER));

            // ...and the resting order must still own its 500.
            assertBalance(node, BUYER, "USD", 500L, 500L);
        }
    }

    /** Asserts both the ledger and the risk store hold exactly these numbers (zero drift). */
    private static void assertBalance(final VortexExchangeNode node, final long accountId, final String asset,
                                      final long available, final long locked) {
        final AccountBalance ledger = node.ledger().getBalance(accountId, asset);
        assertEquals(available, ledger.available(), "ledger available " + accountId + " " + asset);
        assertEquals(locked, ledger.locked(), "ledger locked " + accountId + " " + asset);
        final var risk = node.riskBalance(accountId, asset);
        assertEquals(available, risk.available(), "risk available " + accountId + " " + asset);
        assertEquals(locked, risk.locked(), "risk locked " + accountId + " " + asset);
    }

    /** Submits, requires 202, waits for the engine, and returns the order id the gateway assigned (or cancelled). */
    private static long submit(final VortexExchangeNode node, final long accountId, final String idempotencyKey,
                               final OrderCommandMessage msg) {
        final var resp = submitRaw(node, accountId, idempotencyKey, msg);
        assertEquals(202, resp.statusCode(), "request " + idempotencyKey + " not accepted: " + resp.body());
        node.awaitDrained();
        return resp.acceptedOrderId().orElseThrow();
    }

    private static ApiGatewayPipeline.HttpResponse submitRaw(final VortexExchangeNode node, final long accountId,
                                                             final String idempotencyKey,
                                                             final OrderCommandMessage msg) {
        final String token = "Bearer " + node.issueToken(accountId, Duration.ofMinutes(5));
        return node.submitOrder(token, idempotencyKey, msg, Instant.now());
    }

    /** A new LIMIT GTC order with no order id: the gateway assigns it. */
    private static OrderCommandMessage newOrder(final long accountId, final String side, final long price,
                                                final long qty) {
        return new OrderCommandMessage("new", "NEW_ORDER", BTC_USD.symbolId(), BTC_USD.symbol(),
                0L, accountId, side, "LIMIT", "GTC", "CANCEL_RESTING", price, qty, System.nanoTime(), 0L);
    }

    private static OrderCommandMessage withClientOrderId(final OrderCommandMessage o, final long clientOrderId) {
        return new OrderCommandMessage(o.eventId(), o.commandType(), o.symbolId(), o.symbol(), clientOrderId,
                o.accountId(), o.side(), o.orderType(), o.timeInForce(), o.stpMode(), o.price(), o.quantity(),
                o.submitTimeNanos(), o.clientSequence());
    }

    private static OrderCommandMessage cancel(final long orderId, final long accountId) {
        return new OrderCommandMessage("cancel-" + orderId + "-" + accountId, "CANCEL_ORDER", BTC_USD.symbolId(), BTC_USD.symbol(),
                orderId, accountId, "BUY", "LIMIT", "GTC", "CANCEL_RESTING", 0L, 0L, System.nanoTime(), 0L);
    }
}
