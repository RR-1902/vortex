package com.vortex.matching.book;

import com.vortex.matching.model.BookDiffEvent;
import com.vortex.matching.model.OrderBookSnapshot;
import com.vortex.matching.model.OrderCommand;
import com.vortex.matching.model.OrderEvent;
import com.vortex.matching.model.OrderStatus;
import com.vortex.matching.model.OrderType;
import com.vortex.matching.model.RejectReason;
import com.vortex.matching.model.Side;
import com.vortex.matching.model.StpMode;
import com.vortex.matching.model.TimeInForce;
import com.vortex.matching.model.TradeEvent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

/**
 * A NEW_ORDER command must take effect at most once, even when its first copy already left the book
 * (filled, cancelled, rejected by FOK...). See ADR 0011.
 */
class OrderBookReplayProtectionTest {
    private static final int SYM = 1;
    private static final int WINDOW = 64;

    private Recorder listener;
    private OrderBook book;
    private long seq;

    @BeforeEach
    void setUp() {
        listener = new Recorder();
        book = new OrderBook(SYM, listener, 128, 64, WINDOW);
        seq = 0L;
    }

    @Test
    void secondCopyOfAFullyFilledOrderIsRejectedAndDoesNotTradeAgain() {
        limit(1, 10, Side.SELL, 100_00, 5, TimeInForce.GTC);
        limit(2, 20, Side.BUY, 100_00, 5, TimeInForce.GTC);   // fills 1 and itself completely
        assertEquals(1, listener.trades);
        assertEquals(0, book.restingOrderCount());

        limit(3, 11, Side.SELL, 100_00, 5, TimeInForce.GTC);  // fresh liquidity a replayed buy could hit
        listener.clear();

        limit(2, 20, Side.BUY, 100_00, 5, TimeInForce.GTC);   // the gateway re-sent order 2

        assertEquals(0, listener.trades, "a re-sent order must not execute twice");
        assertRejected(2, RejectReason.DUPLICATE_ORDER_ID);
        assertEquals(5, book.bestAskQty());
        assertEquals(1, book.restingOrderCount());

        // The resting maker that filled is also remembered.
        listener.clear();
        limit(1, 10, Side.SELL, 100_00, 5, TimeInForce.GTC);
        assertRejected(1, RejectReason.DUPLICATE_ORDER_ID);
        assertEquals(5, book.bestAskQty());
    }

    @Test
    void secondCopyOfACancelledOrderIsRejected() {
        limit(1, 10, Side.BUY, 99_00, 5, TimeInForce.GTC);
        cancel(1, 10);
        assertEquals(0, book.restingOrderCount());
        listener.clear();

        limit(1, 10, Side.BUY, 99_00, 5, TimeInForce.GTC);

        assertRejected(1, RejectReason.DUPLICATE_ORDER_ID);
        assertEquals(0, book.restingOrderCount(), "a cancelled order must not come back");
        assertEquals(0, book.bestBidPrice());
    }

    @Test
    void secondCopyAfterAnIocRemainderCancelIsRejected() {
        limit(1, 10, Side.SELL, 100_00, 4, TimeInForce.GTC);
        limit(2, 20, Side.BUY, 100_00, 10, TimeInForce.IOC);  // fills 4, remainder 6 cancelled
        assertEquals(1, listener.trades);
        limit(3, 11, Side.SELL, 100_00, 6, TimeInForce.GTC);
        listener.clear();

        limit(2, 20, Side.BUY, 100_00, 10, TimeInForce.IOC);

        assertEquals(0, listener.trades);
        assertRejected(2, RejectReason.DUPLICATE_ORDER_ID);
        assertEquals(6, book.bestAskQty());
    }

    @Test
    void anIdIsConsumedEvenWhenTheOrderIsRejectedAfterValidation() {
        limit(1, 20, Side.BUY, 100_00, 5, TimeInForce.FOK);       // nothing to fill against: FOK_UNFILLABLE
        assertRejected(1, RejectReason.FOK_UNFILLABLE);
        market(2, 20, Side.SELL, 5);                              // empty book: NO_LIQUIDITY
        assertRejected(2, RejectReason.NO_LIQUIDITY);

        limit(3, 10, Side.SELL, 100_00, 5, TimeInForce.GTC);
        limit(4, 11, Side.BUY, 99_00, 5, TimeInForce.GTC);
        listener.clear();
        limit(1, 20, Side.BUY, 100_00, 5, TimeInForce.FOK);       // would now fill: must not
        market(2, 20, Side.SELL, 5);                              // would now fill: must not

        assertEquals(0, listener.trades);
        assertRejected(1, RejectReason.DUPLICATE_ORDER_ID);
        assertRejected(2, RejectReason.DUPLICATE_ORDER_ID);
    }

    @Test
    void commandsRejectedByFieldValidationDoNotConsumeTheirId() {
        limit(7, 10, Side.BUY, 0, 5, TimeInForce.GTC);            // INVALID_PRICE
        assertRejected(7, RejectReason.INVALID_PRICE);
        limit(7, 10, Side.BUY, 100_00, 0, TimeInForce.GTC);       // INVALID_QUANTITY
        assertRejected(7, RejectReason.INVALID_QUANTITY);
        assertEquals(0L, book.maxOrderIdSeen());

        limit(7, 10, Side.BUY, 100_00, 5, TimeInForce.GTC);
        assertEquals(OrderStatus.ACCEPTED, listener.last(7).status);
        assertEquals(7L, book.maxOrderIdSeen());
    }

    @Test
    void duplicateOfARestingOrderIsStillDuplicateEvenWhenItsIdHasLeftTheWindow() {
        limit(1, 10, Side.BUY, 99_00, 5, TimeInForce.GTC);        // rests for a long time
        limit(1 + WINDOW, 11, Side.BUY, 98_00, 1, TimeInForce.GTC);
        listener.clear();

        // Id 1 is now outside the window, but the order is resting: it must be DUPLICATE (which keeps the
        // original's funds hold), never STALE (which would release the hold of an order that is still live).
        limit(1, 10, Side.BUY, 99_00, 5, TimeInForce.GTC);

        assertRejected(1, RejectReason.DUPLICATE_ORDER_ID);
        assertEquals(2, book.restingOrderCount());
        assertEquals(5, book.bestBidQty());
    }

    @Test
    void anIdAWholeWindowBehindTheNewestIsStale() {
        limit(100, 10, Side.BUY, 99_00, 1, TimeInForce.GTC);
        listener.clear();

        limit(100 - WINDOW, 11, Side.SELL, 99_00, 1, TimeInForce.GTC);     // exactly W below the max: stale
        assertRejected(100 - WINDOW, RejectReason.STALE_ORDER_ID);
        limit(1, 11, Side.SELL, 99_00, 1, TimeInForce.GTC);                // far below
        assertRejected(1, RejectReason.STALE_ORDER_ID);
        assertEquals(0, listener.trades, "a stale order must not trade");
        assertEquals(1, book.bestBidQty());

        limit(100 - WINDOW + 1, 11, Side.SELL, 99_00, 1, TimeInForce.GTC); // oldest id still in the window
        assertEquals(1, listener.trades);
        assertEquals(OrderStatus.FILLED, listener.last(100 - WINDOW + 1).status);
    }

    @Test
    void idsArrivingOutOfOrderInsideTheWindowAreEachAcceptedExactlyOnce() {
        final long[] ids = {40, 12, 39, 1, 41, 13, 2, 38};
        for (final long id : ids) {
            limit(id, 10, Side.BUY, 90_00 + id, 1, TimeInForce.GTC);
            assertEquals(OrderStatus.ACCEPTED, listener.last(id).status, "id " + id);
        }
        assertEquals(ids.length, book.restingOrderCount());
        for (final long id : ids) {
            cancel(id, 10);
        }
        assertEquals(0, book.restingOrderCount());
        listener.clear();
        for (final long id : ids) {
            limit(id, 10, Side.BUY, 90_00 + id, 1, TimeInForce.GTC);
            assertRejected(id, RejectReason.DUPLICATE_ORDER_ID);
        }
        assertEquals(0, book.restingOrderCount());
    }

    @Test
    void cancelsAreNotWindowed() {
        limit(1, 10, Side.BUY, 99_00, 5, TimeInForce.GTC);
        limit(1 + 3 * WINDOW, 11, Side.BUY, 98_00, 1, TimeInForce.GTC);
        cancel(1, 10);                                            // far outside the window, still cancellable
        assertEquals(OrderStatus.CANCELLED, listener.last(1).status);
        assertEquals(RejectReason.NONE, listener.last(1).rejectReason);
        cancel(1, 10);                                            // and a repeated cancel is just not found
        assertRejected(1, RejectReason.ORDER_NOT_FOUND);
    }

    @Test
    void restoredBookStillRejectsDuplicatesSentBeforeTheSnapshot() {
        limit(1, 10, Side.SELL, 100_00, 5, TimeInForce.GTC);
        limit(2, 20, Side.BUY, 100_00, 5, TimeInForce.GTC);       // both filled, book empty
        limit(3, 11, Side.SELL, 101_00, 5, TimeInForce.GTC);
        final OrderBookSnapshot snap = book.snapshot();
        assertFalse(snap.replayWindow().isEmpty());
        assertEquals(3L, snap.replayWindow().maxSeen());

        final Recorder restoredListener = new Recorder();
        final OrderBook restored = new OrderBook(SYM, restoredListener, 128, 64, WINDOW);
        restored.restoreFrom(snap);
        assertEquals(snap, restored.snapshot());
        assertEquals(snap.replayWindow(), restored.snapshot().replayWindow());

        final OrderCommand cmd = new OrderCommand();
        cmd.setNewOrder(SYM, 2, 20, Side.BUY, OrderType.LIMIT, TimeInForce.GTC, StpMode.CANCEL_RESTING, 101_00, 5, 9, 9);
        restored.process(cmd, 9);

        assertEquals(0, restoredListener.trades, "a duplicate sent after a restart must not trade");
        assertEquals(RejectReason.DUPLICATE_ORDER_ID, restoredListener.last(2).rejectReason);
        assertEquals(5, restored.bestAskQty());
    }

    @Test
    void restoringASnapshotWithoutAWindowRemembersTheRestingOrders() {
        // What a format-1 snapshot file decodes to: resting orders, no window state.
        final OrderBookSnapshot legacy = new OrderBookSnapshot(SYM, 10L, 0L,
                List.of(new OrderBookSnapshot.RestingOrderSnapshot(40, 10, Side.BUY, 99_00, 5, 5, 1)),
                List.of(new OrderBookSnapshot.RestingOrderSnapshot(7, 11, Side.SELL, 101_00, 5, 5, 2),
                        new OrderBookSnapshot.RestingOrderSnapshot(45, 12, Side.SELL, 102_00, 5, 5, 3)));
        book.restoreFrom(legacy);
        assertEquals(45L, book.maxOrderIdSeen());
        seq = 11L;

        cancel(40, 10);
        cancel(7, 11);
        listener.clear();
        limit(40, 10, Side.BUY, 99_00, 5, TimeInForce.GTC);
        limit(7, 11, Side.SELL, 101_00, 5, TimeInForce.GTC);

        assertRejected(40, RejectReason.DUPLICATE_ORDER_ID);
        assertRejected(7, RejectReason.DUPLICATE_ORDER_ID);
        assertEquals(1, book.restingOrderCount());
    }

    @Test
    void clearForgetsTheWindowAndSnapshotsDifferWhenOnlyTheWindowDiffers() {
        limit(1, 10, Side.BUY, 99_00, 5, TimeInForce.GTC);
        cancel(1, 10);
        final OrderBookSnapshot afterCancel = book.snapshot();

        final OrderBook untouched = new OrderBook(SYM, new Recorder(), 128, 64, WINDOW);
        final OrderCommand noop = new OrderCommand();
        noop.setCancelOrder(SYM, 99, 10, 0, 0);
        untouched.process(noop, 0);
        untouched.process(noop, 1);
        // Same resting orders (none), same sequence, same trade id: only the consumed ids differ.
        assertNotEquals(untouched.snapshot(), afterCancel);

        book.clear();
        assertEquals(0L, book.maxOrderIdSeen());
        limit(1, 10, Side.BUY, 99_00, 5, TimeInForce.GTC);
        assertEquals(OrderStatus.ACCEPTED, listener.last(1).status);
    }

    private void limit(long id, long acct, Side side, long price, long qty, TimeInForce tif) {
        final OrderCommand cmd = new OrderCommand();
        cmd.setNewOrder(SYM, id, acct, side, OrderType.LIMIT, tif, StpMode.CANCEL_RESTING, price, qty, seq, seq);
        book.process(cmd, seq++);
    }

    private void market(long id, long acct, Side side, long qty) {
        final OrderCommand cmd = new OrderCommand();
        cmd.setNewOrder(SYM, id, acct, side, OrderType.MARKET, TimeInForce.IOC, StpMode.CANCEL_RESTING,
                side == Side.BUY ? Long.MAX_VALUE : 0L, qty, seq, seq);
        book.process(cmd, seq++);
    }

    private void cancel(long id, long acct) {
        final OrderCommand cmd = new OrderCommand();
        cmd.setCancelOrder(SYM, id, acct, seq, seq);
        book.process(cmd, seq++);
    }

    private void assertRejected(final long orderId, final RejectReason reason) {
        final OrderEvent e = listener.last(orderId);
        assertEquals(OrderStatus.REJECTED, e.status, "order " + orderId);
        assertEquals(reason, e.rejectReason, "order " + orderId);
    }

    private static final class Recorder implements OrderBookEventListener {
        final List<OrderEvent> events = new ArrayList<>();
        int trades;

        @Override
        public void onTrade(final TradeEvent trade) {
            trades++;
        }

        @Override
        public void onOrderEvent(final OrderEvent event) {
            final OrderEvent copy = new OrderEvent();
            copy.set(event.orderId, event.accountId, event.symbolId, event.side, event.status,
                    event.rejectReason, event.price, event.originalQty, event.filledQty,
                    event.remainingQty, event.timestampNanos, event.sequence);
            events.add(copy);
        }

        @Override
        public void onBookDiff(final BookDiffEvent diff) {
        }

        OrderEvent last(final long orderId) {
            for (int i = events.size() - 1; i >= 0; i--) {
                if (events.get(i).orderId == orderId) {
                    return events.get(i);
                }
            }
            throw new AssertionError("No OrderEvent recorded for orderId=" + orderId);
        }

        void clear() {
            events.clear();
            trades = 0;
        }
    }
}
