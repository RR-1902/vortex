package com.vortex.app;

import com.vortex.contracts.OrderCommandMessage;
import com.vortex.contracts.SymbolConfig;
import com.vortex.settlement.DoubleEntryLedgerService.AccountBalance;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Every hold placed for an order must end up either consumed by trades or released when the order
 * finishes, never both and never neither. The hot risk store and the settlement ledger must agree.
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

            submit(node, SELLER, newOrder(1L, SELLER, "SELL", 100L, 4L));
            submit(node, BUYER, newOrder(2L, BUYER, "BUY", 100L, 10L)); // 4 fill, 6 rest
            submit(node, BUYER, cancel(2L, BUYER));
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

            submit(node, SELLER, newOrder(1L, SELLER, "SELL", 99L, 10L));
            submit(node, BUYER, newOrder(2L, BUYER, "BUY", 100L, 10L)); // locks 1000, fills at 99 -> spends 990

            assertBalance(node, BUYER, "USD", 10L, 0L);
            assertBalance(node, BUYER, "BTC", 10L, 0L);
            assertBalance(node, SELLER, "USD", 990L, 0L);
            assertBalance(node, SELLER, "BTC", 0L, 0L);
            assertTrue(node.reconcile().balanced(), "ledger must reconcile: " + node.reconcile().findings());
        }
    }

    @Test
    void reusedOrderIdIsRejectedWithoutFreeingTheOriginalOrdersHold() {
        try (VortexExchangeNode node = new VortexExchangeNode(BTC_USD, JWT_SECRET, 1_000, 64)) {
            node.deposit("dep-buyer", BUYER, "USD", 1_000L);

            submit(node, BUYER, newOrder(7L, BUYER, "BUY", 100L, 5L)); // rests, locks 500
            final OrderCommandMessage again = newOrder(7L, BUYER, "BUY", 100L, 5L);
            final OrderCommandMessage sameIdNewKey = new OrderCommandMessage("new-7-retry", again.commandType(),
                    again.symbolId(), again.symbol(), again.orderId(), again.accountId(), again.side(),
                    again.orderType(), again.timeInForce(), again.stpMode(), again.price(), again.quantity(),
                    again.submitTimeNanos(), again.clientSequence());
            submit(node, BUYER, sameIdNewKey); // engine rejects DUPLICATE_ORDER_ID

            // The original resting order still owns its 500.
            assertBalance(node, BUYER, "USD", 500L, 500L);
        }
    }

    @Test
    void marketBuyLocksItsCapSpendsAtMostTheCapAndReturnsTheRest() {
        try (VortexExchangeNode node = new VortexExchangeNode(BTC_USD, JWT_SECRET, 1_000, 64)) {
            node.deposit("dep-buyer", BUYER, "USD", 1_000L);
            node.deposit("dep-seller", SELLER, "BTC", 10L);

            submit(node, SELLER, newOrder(1L, SELLER, "SELL", 100L, 5L));
            submit(node, SELLER, newOrder(2L, SELLER, "SELL", 110L, 5L));
            // MARKET BUY 10 with a 945 cap: 5 @ 100 + 4 @ 110 = 940; a 10th unit would need 1,050.
            submit(node, BUYER, new OrderCommandMessage("new-3", "NEW_ORDER", BTC_USD.symbolId(), BTC_USD.symbol(),
                    3L, BUYER, "BUY", "MARKET", "IOC", "CANCEL_RESTING", 945L, 10L, System.nanoTime(), 3L));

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

            submit(node, BUYER, newOrder(5L, BUYER, "BUY", 100L, 5L)); // rests, locks 500
            // Another account tries to cancel it: the engine rejects the cancel (ORDER_NOT_FOUND)...
            submit(node, SELLER, cancel(5L, SELLER));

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

    private static void submit(final VortexExchangeNode node, final long accountId, final OrderCommandMessage msg) {
        final String token = "Bearer " + node.issueToken(accountId, Duration.ofMinutes(5));
        final var resp = node.submitOrder(token, msg.eventId(), msg, Instant.now());
        assertEquals(202, resp.statusCode(), "order " + msg.eventId() + " not accepted: " + resp.body());
        node.awaitDrained();
    }

    private static OrderCommandMessage newOrder(final long orderId, final long accountId, final String side,
                                                final long price, final long qty) {
        return new OrderCommandMessage("new-" + orderId, "NEW_ORDER", BTC_USD.symbolId(), BTC_USD.symbol(),
                orderId, accountId, side, "LIMIT", "GTC", "CANCEL_RESTING", price, qty, System.nanoTime(), orderId);
    }

    private static OrderCommandMessage cancel(final long orderId, final long accountId) {
        return new OrderCommandMessage("cancel-" + orderId + "-" + accountId, "CANCEL_ORDER", BTC_USD.symbolId(), BTC_USD.symbol(),
                orderId, accountId, "BUY", "LIMIT", "GTC", "CANCEL_RESTING", 0L, 0L, System.nanoTime(), orderId);
    }
}
