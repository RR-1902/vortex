package com.vortex.app.service;

import com.vortex.app.service.OrderProjection.OrderView;
import com.vortex.contracts.OrderLifecycleMessage;
import com.vortex.contracts.SymbolCatalog;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OrderProjectionTest {
    private static final SymbolCatalog CATALOG =
            SymbolCatalog.parse("BTC-USD:1:BTC:USD:100:1,ETH-USD:2:ETH:USD:100:1");
    private static final long ALICE = 10L;
    private static final long MALLORY = 66L;

    private final OrderProjection view = new OrderProjection(CATALOG, 3, 2);

    private static OrderLifecycleMessage event(final long orderId, final long account, final String side,
                                               final String status, final String reason, final long price,
                                               final long qty, final long filled, final long seq) {
        return new OrderLifecycleMessage("sym-1-seq-" + seq + "-" + orderId, orderId, account, 1, side, status,
                reason, price, qty, filled, qty - filled, 0L, seq);
    }

    @Test
    void anOrderFollowsItsEvents() {
        assertTrue(view.apply(event(1001, ALICE, "BUY", "ACCEPTED", "NONE", 5_000, 10, 0, 7)));
        assertEquals(new OrderView(1001, "BTC-USD", "BUY", "ACCEPTED", "NONE", 5_000, 10, 0, 10, 7),
                view.recent(ALICE, 50).get(0));
        view.apply(event(1001, ALICE, "BUY", "PARTIALLY_FILLED", "NONE", 5_000, 10, 4, 9));
        view.apply(event(1001, ALICE, "BUY", "FILLED", "NONE", 5_000, 10, 10, 12));
        final OrderView o = view.recent(ALICE, 50).get(0);
        assertEquals("FILLED", o.status());
        assertEquals(10, o.filledQty());
        assertEquals(0, o.remainingQty());
        assertEquals(12, o.sequence());
        assertEquals(1, view.recent(ALICE, 50).size());
    }

    @Test
    void onlyTheCallersOwnOrdersAreReturnedNewestFirst() {
        view.apply(event(1001, ALICE, "BUY", "ACCEPTED", "NONE", 5_000, 10, 0, 1));
        view.apply(event(1002, MALLORY, "SELL", "ACCEPTED", "NONE", 5_100, 3, 0, 2));
        view.apply(event(1003, ALICE, "SELL", "ACCEPTED", "NONE", 5_200, 1, 0, 3));
        assertEquals(List.of(1003L, 1001L), view.recent(ALICE, 50).stream().map(OrderView::orderId).toList());
        assertEquals(List.of(1002L), view.recent(MALLORY, 50).stream().map(OrderView::orderId).toList());
        assertEquals(List.of(1003L), view.recent(ALICE, 1).stream().map(OrderView::orderId).toList());
        assertEquals(List.of(), view.recent(999L, 50));
    }

    /**
     * Mallory tries to cancel Alice's resting order. The engine answers with a REJECTED / ORDER_NOT_FOUND event
     * that carries Mallory's account next to Alice's order id.
     */
    @Test
    void aRejectedCancelOfSomeoneElsesOrderLeaksNothingAndChangesNothing() {
        view.apply(event(1001, ALICE, "BUY", "ACCEPTED", "NONE", 5_000, 10, 0, 1));
        final OrderView before = view.recent(ALICE, 50).get(0);

        assertFalse(view.apply(new OrderLifecycleMessage("sym-1-seq-2-1001", 1001, MALLORY, 1, "BUY", "REJECTED",
                "ORDER_NOT_FOUND", 0, 0, 0, 0, 0L, 2)));
        // the engine sends such an event without a side; whatever the wire turns that into must be ignored too
        assertFalse(view.apply(new OrderLifecycleMessage("sym-1-seq-3-1001", 1001, MALLORY, 1, "", "REJECTED",
                "ORDER_NOT_FOUND", 0, 0, 0, 0, 0L, 3)));
        assertFalse(view.apply(new OrderLifecycleMessage("sym-1-seq-4-1001", 1001, MALLORY, 1, null, "REJECTED",
                "ORDER_NOT_FOUND", 0, 0, 0, 0, 0L, 4)));

        assertEquals(List.of(), view.recent(MALLORY, 50), "Mallory's list must not mention order 1001");
        assertFalse(view.accounts().contains(MALLORY));
        assertEquals(before, view.recent(ALICE, 50).get(0), "Alice's order is untouched");
    }

    @Test
    void aFailedCancelOfYourOwnFinishedOrderDoesNotOverwriteItsRealState() {
        view.apply(event(1001, ALICE, "BUY", "FILLED", "NONE", 5_000, 10, 10, 5));
        assertFalse(view.apply(new OrderLifecycleMessage("sym-1-seq-6-1001", 1001, ALICE, 1, "BUY", "REJECTED",
                "ORDER_NOT_FOUND", 0, 0, 0, 0, 0L, 6)));
        assertEquals("FILLED", view.recent(ALICE, 50).get(0).status());
    }

    @Test
    void aDuplicateCopyOfALiveOrderIsNotShownAsARejection() {
        view.apply(event(1001, ALICE, "BUY", "ACCEPTED", "NONE", 5_000, 10, 0, 5));
        // the gateway published the same command twice after a timeout; the engine drops the second copy
        assertFalse(view.apply(event(1001, ALICE, "BUY", "REJECTED", "DUPLICATE_ORDER_ID", 5_000, 10, 0, 6)));
        assertFalse(view.apply(event(1001, ALICE, "BUY", "REJECTED", "INVALID_ORDER_ID", 5_000, 10, 0, 7)));
        assertEquals("ACCEPTED", view.recent(ALICE, 50).get(0).status());
    }

    @Test
    void realRejectionsAndCancelsAreShownWithTheirReason() {
        view.apply(event(1001, ALICE, "BUY", "REJECTED", "FOK_UNFILLABLE", 5_000, 10, 0, 5));
        view.apply(event(1002, ALICE, "SELL", "ACCEPTED", "NONE", 5_000, 10, 0, 6));
        view.apply(event(1002, ALICE, "SELL", "CANCELLED", "SELF_TRADE_PREVENTED", 5_000, 10, 0, 8));
        assertEquals("FOK_UNFILLABLE", view.ordersOf(ALICE).get(1001L).rejectReason());
        assertEquals("CANCELLED", view.ordersOf(ALICE).get(1002L).status());
        assertEquals("SELF_TRADE_PREVENTED", view.ordersOf(ALICE).get(1002L).rejectReason());
    }

    @Test
    void aReplayAfterAnEngineRestartCannotMoveAnOrderBackwards() {
        view.apply(event(1001, ALICE, "BUY", "ACCEPTED", "NONE", 5_000, 10, 0, 5));
        view.apply(event(1001, ALICE, "BUY", "PARTIALLY_FILLED", "NONE", 5_000, 10, 4, 9));
        view.apply(event(1001, ALICE, "BUY", "FILLED", "NONE", 5_000, 10, 10, 12));
        // the engine restarts from an older snapshot and publishes the same events again
        assertFalse(view.apply(event(1001, ALICE, "BUY", "ACCEPTED", "NONE", 5_000, 10, 0, 5)));
        assertFalse(view.apply(event(1001, ALICE, "BUY", "PARTIALLY_FILLED", "NONE", 5_000, 10, 4, 9)));
        assertFalse(view.apply(event(1001, ALICE, "BUY", "FILLED", "NONE", 5_000, 10, 10, 12)));
        assertEquals("FILLED", view.recent(ALICE, 50).get(0).status());
    }

    @Test
    void eventsOfOneInputCommandApplyInOrderButNotInReverse() {
        // a taker order: several events share the taker's input sequence
        view.apply(event(1001, ALICE, "BUY", "PARTIALLY_FILLED", "NONE", 5_000, 10, 4, 9));
        assertTrue(view.apply(event(1001, ALICE, "BUY", "PARTIALLY_FILLED", "NONE", 5_000, 10, 7, 9)));
        assertFalse(view.apply(event(1001, ALICE, "BUY", "PARTIALLY_FILLED", "NONE", 5_000, 10, 4, 9)));
        assertTrue(view.apply(event(1001, ALICE, "BUY", "FILLED", "NONE", 5_000, 10, 10, 9)));
        assertFalse(view.apply(event(1001, ALICE, "BUY", "PARTIALLY_FILLED", "NONE", 5_000, 10, 10, 9)));
        assertEquals("FILLED", view.recent(ALICE, 50).get(0).status());
    }

    @Test
    void eachAccountKeepsOnlyItsNewestOrders() {
        for (long id = 1; id <= 5; id++) {
            view.apply(event(id, ALICE, "BUY", "ACCEPTED", "NONE", 5_000, 1, 0, id));
        }
        assertEquals(List.of(5L, 4L, 3L), view.recent(ALICE, 50).stream().map(OrderView::orderId).toList());
        // a late event for an order that was already dropped does not push a newer one out
        view.apply(event(1, ALICE, "BUY", "FILLED", "NONE", 5_000, 1, 1, 9));
        assertEquals(List.of(5L, 4L, 3L), view.recent(ALICE, 50).stream().map(OrderView::orderId).toList());
    }

    @Test
    void theNumberOfAccountsIsCappedDroppingTheLeastRecentlyActive() {
        view.apply(event(1, 1L, "BUY", "ACCEPTED", "NONE", 5_000, 1, 0, 1));
        view.apply(event(2, 2L, "BUY", "ACCEPTED", "NONE", 5_000, 1, 0, 2));
        view.apply(event(3, 1L, "BUY", "ACCEPTED", "NONE", 5_000, 1, 0, 3)); // account 1 is active again
        view.apply(event(4, 3L, "BUY", "ACCEPTED", "NONE", 5_000, 1, 0, 4)); // pushes out account 2
        assertEquals(Set.of(1L, 3L), view.accounts());
        assertEquals(2, view.accountCount());
    }

    @Test
    void eventsThatCannotBeShownAreIgnored() {
        assertFalse(view.apply(
                new OrderLifecycleMessage("e", 1, ALICE, 99, "BUY", "ACCEPTED", "NONE", 1, 1, 0, 1, 0, 1)),
                "unknown symbol id");
        assertFalse(view.apply(
                new OrderLifecycleMessage("e", 0, ALICE, 1, "BUY", "REJECTED", "NONE", 1, 1, 0, 1, 0, 1)));
        assertFalse(view.apply(new OrderLifecycleMessage("e", 1, 0, 1, "BUY", "ACCEPTED", "NONE", 1, 1, 0, 1, 0, 1)));
        assertEquals(0, view.accountCount());
        assertEquals(3, view.ignoredCount());
        assertTrue(view.apply(new OrderLifecycleMessage("e", 5, ALICE, 2, "SELL", "ACCEPTED", "", 1, 1, 0, 1, 0, 1)));
        assertEquals("ETH-USD", view.recent(ALICE, 1).get(0).symbol());
        assertEquals("NONE", view.recent(ALICE, 1).get(0).rejectReason());
    }

    /**
     * The order filled. Minutes later a second copy of its command reaches the engine (a resumed intent, a
     * late retry) and is refused: DUPLICATE_ORDER_ID while the engine still remembers the id, STALE_ORDER_ID
     * once the id has left its replay window. Both are newer events with the order's own id and account, and
     * neither says anything about the order that already ran.
     */
    @Test
    void aLateDuplicateOfAFinishedOrderNeverOverwritesItsFinalState() {
        view.apply(event(1001, ALICE, "BUY", "ACCEPTED", "NONE", 5_000, 10, 0, 7));
        view.apply(event(1001, ALICE, "BUY", "FILLED", "NONE", 5_000, 10, 10, 9));
        view.apply(event(1002, ALICE, "SELL", "ACCEPTED", "NONE", 5_100, 4, 0, 10));
        view.apply(event(1002, ALICE, "SELL", "CANCELLED", "NONE", 5_100, 4, 1, 11));
        final List<OrderView> before = view.recent(ALICE, 50);

        assertFalse(view.apply(event(1001, ALICE, "BUY", "REJECTED", "STALE_ORDER_ID", 5_000, 10, 0, 900_000)));
        assertFalse(view.apply(event(1001, ALICE, "BUY", "REJECTED", "DUPLICATE_ORDER_ID", 5_000, 10, 0, 900_001)));
        assertFalse(view.apply(event(1002, ALICE, "SELL", "REJECTED", "STALE_ORDER_ID", 5_100, 4, 0, 900_002)));

        assertEquals(before, view.recent(ALICE, 50));
        assertEquals("FILLED", view.ordersOf(ALICE).get(1001L).status());
        assertEquals(10, view.ordersOf(ALICE).get(1001L).filledQty());
        assertEquals("CANCELLED", view.ordersOf(ALICE).get(1002L).status());
        // A real rejection that was the order's own outcome is not overwritten by a later stale copy either.
        view.apply(event(1003, ALICE, "BUY", "REJECTED", "FOK_NOT_FILLABLE", 5_000, 10, 0, 12));
        assertFalse(view.apply(event(1003, ALICE, "BUY", "REJECTED", "STALE_ORDER_ID", 5_000, 10, 0, 900_003)));
        assertEquals("FOK_NOT_FILLABLE", view.ordersOf(ALICE).get(1003L).rejectReason());
    }

    /**
     * The gateway answered 202 (a resumed intent published the order), but the command reached the log after
     * its id had left the engine's replay window, and the engine refused it. For this id that rejection is the
     * outcome: the client must be able to see that its accepted order never executed, and why.
     */
    @Test
    void anAcceptedOrderThatTheEngineTurnedAwayAsStaleIsShownRejectedWithThatReason() {
        assertTrue(view.apply(event(2001, ALICE, "BUY", "REJECTED", "STALE_ORDER_ID", 5_000, 10, 0, 50)));
        assertEquals(new OrderView(2001, "BTC-USD", "BUY", "REJECTED", "STALE_ORDER_ID", 5_000, 10, 0, 10, 50),
                view.recent(ALICE, 50).get(0));
        // Shown to the account named in the event only, like every order.
        assertEquals(List.of(), view.recent(MALLORY, 50));
    }

    /** The defaults are sized for the gateway's heap: see the class comment for the arithmetic. */
    @Test
    void theDefaultBoundsKeepTheWorstCaseWellInsideTheGatewayHeap() {
        final long worstCaseOrders =
                (long) OrderProjection.DEFAULT_ORDERS_PER_ACCOUNT * OrderProjection.DEFAULT_MAX_ACCOUNTS;
        assertEquals(200_000L, worstCaseOrders);
        final long bytes = worstCaseOrders * 200L;           // about 200 bytes an order
        final long gatewayHeap = 768L * 1024 * 1024 * 70 / 100; // 70% of the 768 MB container
        assertTrue(bytes * 10 <= gatewayHeap, bytes + " bytes is more than a tenth of " + gatewayHeap);
    }
}
