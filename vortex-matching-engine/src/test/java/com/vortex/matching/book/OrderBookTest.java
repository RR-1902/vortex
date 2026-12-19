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
import static org.junit.jupiter.api.Assertions.assertTrue;

class OrderBookTest {
    private static final int SYM = 1;

    private RecordingListener listener;
    private OrderBook book;
    private long seq;

    @BeforeEach
    void setUp() {
        listener = new RecordingListener();
        book = new OrderBook(SYM, listener, 128, 64);
        seq = 0L;
    }

    @Test
    void enforcesPriceTimePriorityAndExecutesAtMakerPrice() {
        submitLimit(1, 10, Side.SELL, 101_00, 5, TimeInForce.GTC);
        submitLimit(2, 11, Side.SELL, 100_00, 4, TimeInForce.GTC);
        submitLimit(3, 12, Side.SELL, 100_00, 6, TimeInForce.GTC);
        listener.clear();

        // Buy 7 @ 102.00 -> must fill order 2 (4 @ 100.00) first, then partial order 3 (3 @ 100.00).
        submitLimit(4, 20, Side.BUY, 102_00, 7, TimeInForce.GTC);

        assertEquals(2, listener.trades.size());
        assertTrade(listener.trades.get(0), 4, 2, 100_00, 4, Side.BUY);
        assertTrade(listener.trades.get(1), 4, 3, 100_00, 3, Side.BUY);

        assertEquals(100_00, book.bestAskPrice());
        assertEquals(3, book.bestAskQty());
        assertEquals(2, book.restingOrderCount());
        assertEquals(0, book.bestBidPrice());
    }

    @Test
    void partialFillRestsTakerRemainderOnBook() {
        submitLimit(1, 10, Side.SELL, 100_00, 5, TimeInForce.GTC);
        listener.clear();

        submitLimit(2, 20, Side.BUY, 100_00, 12, TimeInForce.GTC);

        assertEquals(1, listener.trades.size());
        assertTrade(listener.trades.get(0), 2, 1, 100_00, 5, Side.BUY);

        final OrderEvent takerEvent = lastEventFor(2);
        assertEquals(OrderStatus.PARTIALLY_FILLED, takerEvent.status);
        assertEquals(5, takerEvent.filledQty);
        assertEquals(7, takerEvent.remainingQty);

        assertEquals(100_00, book.bestBidPrice());
        assertEquals(7, book.bestBidQty());
        assertEquals(0, book.bestAskPrice());
        assertEquals(1, book.restingOrderCount());
    }

    @Test
    void multiLevelSweepExhaustsLevelsAndEmitsZeroDepthDiffs() {
        submitLimit(1, 10, Side.SELL, 100_00, 3, TimeInForce.GTC);
        submitLimit(2, 11, Side.SELL, 101_00, 4, TimeInForce.GTC);
        submitLimit(3, 12, Side.SELL, 102_00, 5, TimeInForce.GTC);
        listener.clear();

        submitLimit(4, 20, Side.BUY, 101_00, 10, TimeInForce.GTC);

        assertEquals(2, listener.trades.size());
        assertEquals(100_00, listener.trades.get(0).price);
        assertEquals(101_00, listener.trades.get(1).price);
        assertEquals(102_00, book.bestAskPrice());
        assertEquals(101_00, book.bestBidPrice());
        assertEquals(3, book.bestBidQty());

        assertTrue(listener.diffs.stream().anyMatch(d -> d.side == Side.SELL && d.price == 100_00 && d.newTotalQty == 0));
        assertTrue(listener.diffs.stream().anyMatch(d -> d.side == Side.SELL && d.price == 101_00 && d.newTotalQty == 0));
    }

    @Test
    void iocMatchesAvailableAndCancelsRemainderWithoutResting() {
        submitLimit(1, 10, Side.SELL, 100_00, 4, TimeInForce.GTC);
        listener.clear();

        submitLimit(2, 20, Side.BUY, 100_00, 10, TimeInForce.IOC);

        assertEquals(1, listener.trades.size());
        assertEquals(4, listener.trades.get(0).quantity);
        final OrderEvent taker = lastEventFor(2);
        assertEquals(OrderStatus.CANCELLED, taker.status);
        assertEquals(4, taker.filledQty);
        assertEquals(6, taker.remainingQty);
        assertEquals(0, book.restingOrderCount());
    }

    @Test
    void fokRejectsUnfillableWithoutMutatingBook() {
        submitLimit(1, 10, Side.SELL, 100_00, 4, TimeInForce.GTC);
        submitLimit(2, 11, Side.SELL, 101_00, 5, TimeInForce.GTC);
        listener.clear();

        // Wants 10 @ 101.00, only 9 available.
        submitLimit(3, 20, Side.BUY, 101_00, 10, TimeInForce.FOK);

        assertEquals(0, listener.trades.size());
        final OrderEvent rej = lastEventFor(3);
        assertEquals(OrderStatus.REJECTED, rej.status);
        assertEquals(RejectReason.FOK_UNFILLABLE, rej.rejectReason);
        assertEquals(2, book.restingOrderCount());
        assertEquals(100_00, book.bestAskPrice());
        assertEquals(4, book.bestAskQty());

        // Wants 9 @ 101.00 -> succeeds fully.
        listener.clear();
        submitLimit(4, 20, Side.BUY, 101_00, 9, TimeInForce.FOK);
        assertEquals(2, listener.trades.size());
        assertEquals(OrderStatus.FILLED, lastEventFor(4).status);
        assertEquals(0, book.restingOrderCount());
    }

    @Test
    void marketOrderBehaviorAndRejects() {
        submitMarket(1, 20, Side.BUY, 5, TimeInForce.IOC);
        assertEquals(OrderStatus.REJECTED, lastEventFor(1).status);
        assertEquals(RejectReason.NO_LIQUIDITY, lastEventFor(1).rejectReason);

        submitMarket(2, 20, Side.BUY, 5, TimeInForce.GTC);
        assertEquals(OrderStatus.REJECTED, lastEventFor(2).status);
        assertEquals(RejectReason.INVALID_TIME_IN_FORCE, lastEventFor(2).rejectReason);

        submitLimit(3, 10, Side.SELL, 100_00, 3, TimeInForce.GTC);
        submitLimit(4, 11, Side.SELL, 105_00, 2, TimeInForce.GTC);
        listener.clear();

        submitMarket(5, 20, Side.BUY, 8, TimeInForce.IOC);
        assertEquals(2, listener.trades.size());
        assertEquals(3, listener.trades.get(0).quantity);
        assertEquals(2, listener.trades.get(1).quantity);
        final OrderEvent taker = lastEventFor(5);
        assertEquals(OrderStatus.CANCELLED, taker.status);
        assertEquals(RejectReason.NO_LIQUIDITY, taker.rejectReason);
        assertEquals(5, taker.filledQty);
        assertEquals(3, taker.remainingQty);
        assertEquals(0, book.restingOrderCount());
    }

    @Test
    void marketBuyStopsFillingAtItsSpendingCap() {
        submitLimit(1, 10, Side.SELL, 100_00, 5, TimeInForce.GTC);
        submitLimit(2, 11, Side.SELL, 110_00, 5, TimeInForce.GTC);
        listener.clear();

        // Budget covers 5 @ 100.00 (500.00) + 4 @ 110.00 (440.00) + 0.50 spare, not a 10th unit.
        submitMarket(3, 20, Side.BUY, 10, TimeInForce.IOC, 94_050);

        assertEquals(2, listener.trades.size());
        assertTrade(listener.trades.get(0), 3, 1, 100_00, 5, Side.BUY);
        assertTrade(listener.trades.get(1), 3, 2, 110_00, 4, Side.BUY);
        final OrderEvent taker = lastEventFor(3);
        assertEquals(OrderStatus.CANCELLED, taker.status);
        assertEquals(RejectReason.MARKET_NOTIONAL_CAP, taker.rejectReason);
        assertEquals(9, taker.filledQty);
        assertEquals(1, taker.remainingQty);
        assertEquals(110_00, book.bestAskPrice());
        assertEquals(1, book.bestAskQty());
    }

    @Test
    void marketBuyWithoutSpendingCapIsRejected() {
        submitLimit(1, 10, Side.SELL, 100_00, 5, TimeInForce.GTC);
        listener.clear();

        submitMarket(2, 20, Side.BUY, 1, TimeInForce.IOC, 0L);

        assertEquals(0, listener.trades.size());
        assertEquals(OrderStatus.REJECTED, lastEventFor(2).status);
        assertEquals(RejectReason.INVALID_PRICE, lastEventFor(2).rejectReason);
        assertEquals(5, book.bestAskQty());
    }

    @Test
    void fillOrKillMarketBuyRespectsItsSpendingCap() {
        submitLimit(1, 10, Side.SELL, 100_00, 5, TimeInForce.GTC);
        listener.clear();

        submitMarket(2, 20, Side.BUY, 5, TimeInForce.FOK, 49_999); // one cent short of 5 @ 100.00
        assertEquals(0, listener.trades.size());
        assertEquals(RejectReason.FOK_UNFILLABLE, lastEventFor(2).rejectReason);
        assertEquals(5, book.bestAskQty());

        submitMarket(3, 20, Side.BUY, 5, TimeInForce.FOK, 50_000);
        assertEquals(1, listener.trades.size());
        assertEquals(OrderStatus.FILLED, lastEventFor(3).status);
    }

    @Test
    void cancelUnlinksHeadMiddleAndTailAndEnforcesOwnership() {
        submitLimit(1, 10, Side.BUY, 100_00, 2, TimeInForce.GTC);
        submitLimit(2, 11, Side.BUY, 100_00, 3, TimeInForce.GTC);
        submitLimit(3, 12, Side.BUY, 100_00, 4, TimeInForce.GTC);

        // Wrong owner cannot cancel order 2
        submitCancel(2, 999);
        assertEquals(OrderStatus.REJECTED, lastEventFor(2).status);
        assertEquals(RejectReason.ORDER_NOT_FOUND, lastEventFor(2).rejectReason);
        assertEquals(9, book.bestBidQty());

        // Cancel middle node (2)
        submitCancel(2, 11);
        assertEquals(OrderStatus.CANCELLED, lastEventFor(2).status);
        assertEquals(6, book.bestBidQty());

        // Cancel head (1)
        submitCancel(1, 10);
        assertEquals(4, book.bestBidQty());

        // Cancel tail (3) -> level removed
        submitCancel(3, 12);
        assertEquals(0, book.bestBidPrice());
        assertEquals(0, book.bestBidQty());
        assertEquals(0, book.restingOrderCount());
        assertEquals(0, book.bidLevelCount());
        assertEquals(128, book.availableOrderNodes());
        assertEquals(64, book.availablePriceLevels());
    }

    @Test
    void selfTradePreventionModesWorkIncludingFokPreCheck() {
        // CANCEL_RESTING: cancels own ask (order 1), fills against order 2 from another account.
        submitLimit(1, 50, Side.SELL, 100_00, 5, TimeInForce.GTC, StpMode.CANCEL_RESTING);
        submitLimit(2, 60, Side.SELL, 100_00, 5, TimeInForce.GTC, StpMode.CANCEL_RESTING);
        listener.clear();

        submitLimit(3, 50, Side.BUY, 100_00, 5, TimeInForce.GTC, StpMode.CANCEL_RESTING);
        assertEquals(1, listener.trades.size());
        assertEquals(2, listener.trades.get(0).sellOrderId);
        assertEquals(OrderStatus.CANCELLED, lastEventFor(1).status);
        assertEquals(RejectReason.SELF_TRADE_PREVENTED, lastEventFor(1).rejectReason);
        assertEquals(0, book.restingOrderCount());

        // CANCEL_RESTING + FOK: skips own resting qty (5), sees only 3 fillable -> rejects FOK!
        submitLimit(10, 50, Side.SELL, 100_00, 5, TimeInForce.GTC, StpMode.CANCEL_RESTING);
        submitLimit(11, 60, Side.SELL, 100_00, 3, TimeInForce.GTC, StpMode.CANCEL_RESTING);
        listener.clear();
        submitLimit(12, 50, Side.BUY, 100_00, 5, TimeInForce.FOK, StpMode.CANCEL_RESTING);
        assertEquals(0, listener.trades.size());
        assertEquals(RejectReason.FOK_UNFILLABLE, lastEventFor(12).rejectReason);
        assertEquals(2, book.restingOrderCount());

        // CANCEL_INCOMING: leaves resting order 10 intact, cancels incoming order 13.
        listener.clear();
        submitLimit(13, 50, Side.BUY, 100_00, 5, TimeInForce.GTC, StpMode.CANCEL_INCOMING);
        assertEquals(0, listener.trades.size());
        assertEquals(OrderStatus.CANCELLED, lastEventFor(13).status);
        assertEquals(RejectReason.SELF_TRADE_PREVENTED, lastEventFor(13).rejectReason);
        assertEquals(2, book.restingOrderCount());

        // CANCEL_BOTH: cancels both resting order 10 and incoming order 14.
        listener.clear();
        submitLimit(14, 50, Side.BUY, 100_00, 5, TimeInForce.GTC, StpMode.CANCEL_BOTH);
        assertEquals(0, listener.trades.size());
        assertEquals(OrderStatus.CANCELLED, lastEventFor(10).status);
        assertEquals(OrderStatus.CANCELLED, lastEventFor(14).status);
        assertEquals(1, book.restingOrderCount());
        assertEquals(3, book.bestAskQty());
    }

    @Test
    void rejectsInvalidAndDuplicateOrders() {
        submitLimit(0, 1, Side.BUY, 100_00, 1, TimeInForce.GTC);
        assertEquals(RejectReason.INVALID_ORDER_ID, lastEventFor(0).rejectReason);

        submitLimit(1, 1, Side.BUY, 0, 1, TimeInForce.GTC);
        assertEquals(RejectReason.INVALID_PRICE, lastEventFor(1).rejectReason);

        submitLimit(2, 1, Side.BUY, 100_00, 0, TimeInForce.GTC);
        assertEquals(RejectReason.INVALID_QUANTITY, lastEventFor(2).rejectReason);

        submitLimit(3, 1, Side.BUY, 100_00, 5, TimeInForce.GTC);
        submitLimit(3, 2, Side.SELL, 101_00, 5, TimeInForce.GTC);
        assertEquals(RejectReason.DUPLICATE_ORDER_ID, lastEventFor(3).rejectReason);
    }

    @Test
    void poolExhaustionRejectsCleanlyWithoutLeakingNodes() {
        final OrderBook tiny = new OrderBook(SYM, listener, 2, 2);
        final OrderCommand cmd = new OrderCommand();

        cmd.setNewOrder(SYM, 1, 1, Side.BUY, OrderType.LIMIT, TimeInForce.GTC, StpMode.NONE, 100, 1, 1, 1);
        tiny.process(cmd, 1);
        cmd.setNewOrder(SYM, 2, 1, Side.BUY, OrderType.LIMIT, TimeInForce.GTC, StpMode.NONE, 101, 1, 2, 2);
        tiny.process(cmd, 2);
        assertEquals(0, tiny.availableOrderNodes());
        assertEquals(0, tiny.availablePriceLevels());

        cmd.setNewOrder(SYM, 3, 1, Side.BUY, OrderType.LIMIT, TimeInForce.GTC, StpMode.NONE, 102, 1, 3, 3);
        tiny.process(cmd, 3);
        assertEquals(OrderStatus.CANCELLED, lastEventFor(3).status);
        assertEquals(RejectReason.POOL_EXHAUSTED, lastEventFor(3).rejectReason);
        assertEquals(2, tiny.restingOrderCount());

        // Cancel both -> full capacity restored.
        cmd.setCancelOrder(SYM, 1, 1, 4, 4);
        tiny.process(cmd, 4);
        cmd.setCancelOrder(SYM, 2, 1, 5, 5);
        tiny.process(cmd, 5);
        assertEquals(2, tiny.availableOrderNodes());
        assertEquals(2, tiny.availablePriceLevels());
    }

    @Test
    void snapshotRestoreAndDeterministicReplayProduceIdenticalState() {
        final List<OrderCommand> log = new ArrayList<>();
        log.add(newCmd(1, 10, Side.BUY, OrderType.LIMIT, TimeInForce.GTC, 99_00, 5));
        log.add(newCmd(2, 11, Side.BUY, OrderType.LIMIT, TimeInForce.GTC, 99_00, 7));
        log.add(newCmd(3, 12, Side.SELL, OrderType.LIMIT, TimeInForce.GTC, 101_00, 6));
        log.add(newCmd(4, 13, Side.SELL, OrderType.LIMIT, TimeInForce.GTC, 99_00, 4)); // partial fill order 1
        log.add(newCmd(5, 14, Side.SELL, OrderType.LIMIT, TimeInForce.GTC, 102_00, 3));

        for (int i = 0; i < log.size(); i++) {
            book.process(log.get(i), i);
        }
        final OrderBookSnapshot snap = book.snapshot();

        final RecordingListener replayListener = new RecordingListener();
        final OrderBook restored = new OrderBook(SYM, replayListener, 128, 64);
        restored.restoreFrom(snap);
        assertEquals(snap, restored.snapshot());

        // Feed one more crossing order to both -> identical trades and final snapshot.
        final OrderCommand next = newCmd(6, 20, Side.BUY, OrderType.LIMIT, TimeInForce.GTC, 102_00, 8);
        listener.clear();
        replayListener.clear();
        book.process(next, 5);
        restored.process(next, 5);

        assertEquals(listener.trades.size(), replayListener.trades.size());
        assertEquals(book.snapshot(), restored.snapshot());
    }

    private void submitLimit(long id, long acct, Side side, long price, long qty, TimeInForce tif) {
        submitLimit(id, acct, side, price, qty, tif, StpMode.CANCEL_RESTING);
    }

    private void submitLimit(long id, long acct, Side side, long price, long qty, TimeInForce tif, StpMode stp) {
        final OrderCommand cmd = new OrderCommand();
        cmd.setNewOrder(SYM, id, acct, side, OrderType.LIMIT, tif, stp, price, qty, seq, seq);
        book.process(cmd, seq++);
    }

    /** Effectively no spending cap, for tests about liquidity rather than the cap. */
    private static final long UNCAPPED = Long.MAX_VALUE;

    private void submitMarket(long id, long acct, Side side, long qty, TimeInForce tif) {
        submitMarket(id, acct, side, qty, tif, side == Side.BUY ? UNCAPPED : 0L);
    }

    /** For a MARKET BUY, {@code quoteBudget} is the most quote currency it may spend (the risk hold). */
    private void submitMarket(long id, long acct, Side side, long qty, TimeInForce tif, long quoteBudget) {
        final OrderCommand cmd = new OrderCommand();
        cmd.setNewOrder(SYM, id, acct, side, OrderType.MARKET, tif, StpMode.CANCEL_RESTING, quoteBudget, qty, seq, seq);
        book.process(cmd, seq++);
    }

    private void submitCancel(long id, long acct) {
        final OrderCommand cmd = new OrderCommand();
        cmd.setCancelOrder(SYM, id, acct, seq, seq);
        book.process(cmd, seq++);
    }

    private static OrderCommand newCmd(long id, long acct, Side side, OrderType type, TimeInForce tif, long price, long qty) {
        final OrderCommand cmd = new OrderCommand();
        cmd.setNewOrder(SYM, id, acct, side, type, tif, StpMode.CANCEL_RESTING, price, qty, id, id);
        return cmd;
    }

    private OrderEvent lastEventFor(final long orderId) {
        for (int i = listener.events.size() - 1; i >= 0; i--) {
            final OrderEvent e = listener.events.get(i);
            if (e.orderId == orderId) {
                return e;
            }
        }
        throw new AssertionError("No OrderEvent recorded for orderId=" + orderId);
    }

    private static void assertTrade(TradeEvent t, long takerId, long makerId, long price, long qty, Side aggressor) {
        assertEquals(takerId, t.takerOrderId);
        assertEquals(makerId, t.makerOrderId);
        assertEquals(price, t.price);
        assertEquals(qty, t.quantity);
        assertEquals(aggressor, t.aggressorSide);
    }

    private static final class RecordingListener implements OrderBookEventListener {
        final List<TradeEvent> trades = new ArrayList<>();
        final List<OrderEvent> events = new ArrayList<>();
        final List<BookDiffEvent> diffs = new ArrayList<>();

        @Override
        public void onTrade(final TradeEvent trade) {
            final TradeEvent copy = new TradeEvent();
            copy.set(trade.tradeId, trade.symbolId, trade.buyOrderId, trade.sellOrderId,
                    trade.buyerAccountId, trade.sellerAccountId, trade.makerOrderId, trade.takerOrderId,
                    trade.price, trade.quantity, trade.aggressorSide, trade.timestampNanos, trade.sequence);
            trades.add(copy);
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
            final BookDiffEvent copy = new BookDiffEvent();
            copy.set(diff.symbolId, diff.side, diff.price, diff.newTotalQty,
                    diff.orderCount, diff.timestampNanos, diff.sequence);
            diffs.add(copy);
        }

        void clear() {
            trades.clear();
            events.clear();
            diffs.clear();
        }
    }
}
