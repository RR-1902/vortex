package com.vortex.matching.book;

import com.vortex.matching.model.BookDiffEvent;
import com.vortex.matching.model.CommandType;
import com.vortex.matching.model.OrderBookSnapshot;
import com.vortex.matching.model.OrderBookSnapshot.RestingOrderSnapshot;
import com.vortex.matching.model.OrderCommand;
import com.vortex.matching.model.OrderEvent;
import com.vortex.matching.model.OrderNode;
import com.vortex.matching.model.OrderStatus;
import com.vortex.matching.model.OrderType;
import com.vortex.matching.model.PriceLevel;
import com.vortex.matching.model.RejectReason;
import com.vortex.matching.model.Side;
import com.vortex.matching.model.StpMode;
import com.vortex.matching.model.TimeInForce;
import com.vortex.matching.model.TradeEvent;
import com.vortex.matching.pool.OrderNodePool;
import com.vortex.matching.pool.PriceLevelPool;
import org.agrona.collections.Long2ObjectHashMap;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Single-threaded, price-time priority limit order book with fixed-point {@code long} prices/quantities.
 *
 * <p>Key design choices (see docs/adr/0002-matching-engine-core.md):
 * <ul>
 *   <li>No locks or synchronization: strictly owned by one Disruptor consumer thread per symbol.</li>
 *   <li>{@link Long2ObjectHashMap} (Agrona) eliminates {@code Long} boxing on O(1) orderId lookup/cancel.</li>
 *   <li>Intrusive doubly-linked list inside each {@link PriceLevel} guarantees O(1) FIFO append/cancel.</li>
 *   <li>Cached {@code bestBidLevel} / {@code bestAskLevel} avoid tree lookups on top-of-book matches.</li>
 *   <li>Pre-allocated {@link OrderNodePool}, {@link PriceLevelPool}, and flyweight event structs avoid hot-path GC.</li>
 * </ul>
 */
public final class OrderBook {
    public static final int DEFAULT_ORDER_CAPACITY = 1 << 18; // 262,144 resting orders
    public static final int DEFAULT_PRICE_LEVEL_CAPACITY = 1 << 16; // 65,536 price levels

    private final int symbolId;
    private final OrderBookEventListener listener;

    private final NavigableMap<Long, PriceLevel> bids = new TreeMap<>(Comparator.reverseOrder());
    private final NavigableMap<Long, PriceLevel> asks = new TreeMap<>();
    private final Long2ObjectHashMap<OrderNode> orderIndex;

    private final OrderNodePool orderNodePool;
    private final PriceLevelPool priceLevelPool;

    // Reusable outbound flyweight events (single-threaded only).
    private final TradeEvent tradeEvent = new TradeEvent();
    private final OrderEvent orderEvent = new OrderEvent();
    private final BookDiffEvent bookDiffEvent = new BookDiffEvent();

    // Cached top-of-book levels for O(1) access during crossing.
    private PriceLevel bestBidLevel;
    private PriceLevel bestAskLevel;

    private long nextTradeId = 1L;
    // Published with release semantics strictly after all mutations & callbacks complete
    // so cross-thread awaiters observe consistent book and listener state.
    private final AtomicLong lastProcessedSequence = new AtomicLong(-1L);

    public OrderBook(final int symbolId, final OrderBookEventListener listener) {
        this(symbolId, listener, DEFAULT_ORDER_CAPACITY, DEFAULT_PRICE_LEVEL_CAPACITY);
    }

    public OrderBook(
            final int symbolId,
            final OrderBookEventListener listener,
            final int orderCapacity,
            final int priceLevelCapacity) {
        if (listener == null) {
            throw new IllegalArgumentException("listener must not be null");
        }
        this.symbolId = symbolId;
        this.listener = listener;
        this.orderNodePool = new OrderNodePool(orderCapacity);
        this.priceLevelPool = new PriceLevelPool(priceLevelCapacity);
        this.orderIndex = new Long2ObjectHashMap<>(Math.min(orderCapacity, 1 << 16), 0.65f);
    }

    public void process(final OrderCommand cmd, final long sequence) {
        try {
            if (cmd.commandType == CommandType.NEW_ORDER) {
                processNewOrder(cmd, sequence);
            } else if (cmd.commandType == CommandType.CANCEL_ORDER) {
                processCancelOrder(cmd, sequence);
            } else {
                emitOrderEvent(
                        cmd.orderId,
                        cmd.accountId,
                        cmd.side,
                        OrderStatus.REJECTED,
                        RejectReason.INVALID_ORDER_ID,
                        cmd.price,
                        cmd.quantity,
                        0L,
                        0L,
                        cmd.submitTimeNanos,
                        sequence);
            }
        } finally {
            this.lastProcessedSequence.setRelease(sequence);
        }
    }

    private void processNewOrder(final OrderCommand cmd, final long sequence) {
        final long orderId = cmd.orderId;
        final long accountId = cmd.accountId;
        final Side side = cmd.side;
        final OrderType orderType = cmd.orderType;
        final TimeInForce tif = cmd.timeInForce != null
                ? cmd.timeInForce
                : (orderType == OrderType.MARKET ? TimeInForce.IOC : TimeInForce.GTC);
        final StpMode stpMode = cmd.stpMode != null ? cmd.stpMode : StpMode.CANCEL_RESTING;
        final long price = cmd.price;
        final long qty = cmd.quantity;
        final long ts = cmd.submitTimeNanos;

        if (orderId <= 0L) {
            emitOrderEvent(orderId, accountId, side, OrderStatus.REJECTED, RejectReason.INVALID_ORDER_ID,
                    price, qty, 0L, 0L, ts, sequence);
            return;
        }
        if (side == null || orderType == null || qty <= 0L) {
            emitOrderEvent(orderId, accountId, side, OrderStatus.REJECTED, RejectReason.INVALID_QUANTITY,
                    price, qty, 0L, 0L, ts, sequence);
            return;
        }
        if (orderType == OrderType.LIMIT && price <= 0L) {
            emitOrderEvent(orderId, accountId, side, OrderStatus.REJECTED, RejectReason.INVALID_PRICE,
                    price, qty, 0L, 0L, ts, sequence);
            return;
        }
        if (orderType == OrderType.MARKET && tif == TimeInForce.GTC) {
            emitOrderEvent(orderId, accountId, side, OrderStatus.REJECTED, RejectReason.INVALID_TIME_IN_FORCE,
                    price, qty, 0L, 0L, ts, sequence);
            return;
        }
        if (orderIndex.containsKey(orderId)) {
            emitOrderEvent(orderId, accountId, side, OrderStatus.REJECTED, RejectReason.DUPLICATE_ORDER_ID,
                    price, qty, 0L, 0L, ts, sequence);
            return;
        }

        // Pre-check Fill-Or-Kill before mutating the book so failed FOK leaves zero trace.
        if (tif == TimeInForce.FOK && !canFillCompletely(side, orderType, price, qty, accountId, stpMode)) {
            emitOrderEvent(orderId, accountId, side, OrderStatus.REJECTED, RejectReason.FOK_UNFILLABLE,
                    price, qty, 0L, 0L, ts, sequence);
            return;
        }

        // Reject zero-liquidity MARKET orders immediately without polluting trade/cancel streams.
        if (orderType == OrderType.MARKET && bestOppositeLevel(side) == null) {
            emitOrderEvent(orderId, accountId, side, OrderStatus.REJECTED, RejectReason.NO_LIQUIDITY,
                    price, qty, 0L, 0L, ts, sequence);
            return;
        }

        // Match aggressively against the opposite side of the book.
        long remaining = qty;
        boolean cancelledByStp = false;

        PriceLevel oppLevel = bestOppositeLevel(side);
        while (remaining > 0L && oppLevel != null && crosses(side, orderType, price, oppLevel.price)) {
            final long levelPrice = oppLevel.price;
            boolean levelModified = false;

            OrderNode maker = oppLevel.head;
            while (remaining > 0L && maker != null) {
                final OrderNode nextMaker = maker.next;

                if (isSelfTrade(accountId, maker.accountId, stpMode)) {
                    if (stpMode == StpMode.CANCEL_RESTING) {
                        cancelMakerNode(oppLevel, maker, RejectReason.SELF_TRADE_PREVENTED, ts, sequence);
                        levelModified = true;
                        maker = nextMaker;
                        continue;
                    } else if (stpMode == StpMode.CANCEL_INCOMING) {
                        cancelledByStp = true;
                        break;
                    } else if (stpMode == StpMode.CANCEL_BOTH) {
                        cancelMakerNode(oppLevel, maker, RejectReason.SELF_TRADE_PREVENTED, ts, sequence);
                        levelModified = true;
                        cancelledByStp = true;
                        break;
                    }
                }

                final long fillQty = Math.min(remaining, maker.remainingQty);
                remaining -= fillQty;
                maker.remainingQty -= fillQty;
                oppLevel.decreaseTotalQty(fillQty);
                levelModified = true;

                final long tradeId = nextTradeId++;
                final long buyOrderId = side == Side.BUY ? orderId : maker.orderId;
                final long sellOrderId = side == Side.SELL ? orderId : maker.orderId;
                final long buyerAccountId = side == Side.BUY ? accountId : maker.accountId;
                final long sellerAccountId = side == Side.SELL ? accountId : maker.accountId;

                tradeEvent.set(
                        tradeId,
                        symbolId,
                        buyOrderId,
                        sellOrderId,
                        buyerAccountId,
                        sellerAccountId,
                        maker.orderId,
                        orderId,
                        levelPrice,
                        fillQty,
                        side,
                        ts,
                        sequence);
                listener.onTrade(tradeEvent);

                if (maker.remainingQty == 0L) {
                    oppLevel.remove(maker);
                    orderIndex.remove(maker.orderId);
                    emitOrderEvent(
                            maker.orderId,
                            maker.accountId,
                            maker.side,
                            OrderStatus.FILLED,
                            RejectReason.NONE,
                            maker.price,
                            maker.originalQty,
                            maker.originalQty,
                            0L,
                            ts,
                            sequence);
                    orderNodePool.release(maker);
                } else {
                    emitOrderEvent(
                            maker.orderId,
                            maker.accountId,
                            maker.side,
                            OrderStatus.PARTIALLY_FILLED,
                            RejectReason.NONE,
                            maker.price,
                            maker.originalQty,
                            maker.filledQty(),
                            maker.remainingQty,
                            ts,
                            sequence);
                }

                maker = nextMaker;
            }

            if (oppLevel.isEmpty()) {
                removeEmptyLevel(side.opposite(), levelPrice, oppLevel);
                emitBookDiff(side.opposite(), levelPrice, 0L, 0, ts, sequence);
            } else if (levelModified) {
                emitBookDiff(side.opposite(), levelPrice, oppLevel.totalQty, oppLevel.orderCount, ts, sequence);
            }

            if (cancelledByStp) {
                break;
            }
            oppLevel = bestOppositeLevel(side);
        }

        final long filledQty = qty - remaining;

        if (remaining == 0L) {
            emitOrderEvent(orderId, accountId, side, OrderStatus.FILLED, RejectReason.NONE,
                    price, qty, filledQty, 0L, ts, sequence);
            return;
        }

        if (cancelledByStp) {
            emitOrderEvent(orderId, accountId, side, OrderStatus.CANCELLED, RejectReason.SELF_TRADE_PREVENTED,
                    price, qty, filledQty, remaining, ts, sequence);
            return;
        }

        if (orderType == OrderType.MARKET) {
            emitOrderEvent(orderId, accountId, side, OrderStatus.CANCELLED, RejectReason.NO_LIQUIDITY,
                    price, qty, filledQty, remaining, ts, sequence);
            return;
        }

        if (tif == TimeInForce.IOC) {
            emitOrderEvent(orderId, accountId, side, OrderStatus.CANCELLED, RejectReason.NONE,
                    price, qty, filledQty, remaining, ts, sequence);
            return;
        }

        // Rest unfilled GTC LIMIT remainder on the book.
        final boolean rested = addRestingOrder(orderId, accountId, side, price, qty, remaining, ts, sequence);
        if (!rested) {
            emitOrderEvent(orderId, accountId, side, OrderStatus.CANCELLED, RejectReason.POOL_EXHAUSTED,
                    price, qty, filledQty, remaining, ts, sequence);
            return;
        }

        final OrderStatus status = filledQty > 0L ? OrderStatus.PARTIALLY_FILLED : OrderStatus.ACCEPTED;
        emitOrderEvent(orderId, accountId, side, status, RejectReason.NONE,
                price, qty, filledQty, remaining, ts, sequence);
    }

    private void processCancelOrder(final OrderCommand cmd, final long sequence) {
        final long orderId = cmd.orderId;
        final long ts = cmd.submitTimeNanos;

        if (orderId <= 0L) {
            emitOrderEvent(orderId, cmd.accountId, null, OrderStatus.REJECTED, RejectReason.INVALID_ORDER_ID,
                    0L, 0L, 0L, 0L, ts, sequence);
            return;
        }

        final OrderNode node = orderIndex.get(orderId);
        if (node == null || (cmd.accountId > 0L && node.accountId != cmd.accountId)) {
            emitOrderEvent(orderId, cmd.accountId, null, OrderStatus.REJECTED, RejectReason.ORDER_NOT_FOUND,
                    0L, 0L, 0L, 0L, ts, sequence);
            return;
        }

        final PriceLevel level = node.level;
        final Side side = node.side;
        final long price = node.price;
        final long originalQty = node.originalQty;
        final long filledQty = node.filledQty();
        final long remainingQty = node.remainingQty;
        final long accountId = node.accountId;

        orderIndex.remove(orderId);
        level.remove(node);
        orderNodePool.release(node);

        if (level.isEmpty()) {
            removeEmptyLevel(side, price, level);
            emitBookDiff(side, price, 0L, 0, ts, sequence);
        } else {
            emitBookDiff(side, price, level.totalQty, level.orderCount, ts, sequence);
        }

        emitOrderEvent(orderId, accountId, side, OrderStatus.CANCELLED, RejectReason.NONE,
                price, originalQty, filledQty, remainingQty, ts, sequence);
    }

    private void cancelMakerNode(
            final PriceLevel level,
            final OrderNode maker,
            final RejectReason reason,
            final long ts,
            final long sequence) {
        final long makerId = maker.orderId;
        final long makerAccountId = maker.accountId;
        final Side makerSide = maker.side;
        final long makerPrice = maker.price;
        final long makerOrigQty = maker.originalQty;
        final long makerFilledQty = maker.filledQty();
        final long makerRemQty = maker.remainingQty;

        orderIndex.remove(makerId);
        level.remove(maker);
        orderNodePool.release(maker);

        emitOrderEvent(makerId, makerAccountId, makerSide, OrderStatus.CANCELLED, reason,
                makerPrice, makerOrigQty, makerFilledQty, makerRemQty, ts, sequence);
    }

    private boolean addRestingOrder(
            final long orderId,
            final long accountId,
            final Side side,
            final long price,
            final long originalQty,
            final long remainingQty,
            final long ts,
            final long sequence) {
        if (!orderNodePool.hasAvailable()) {
            return false;
        }

        final NavigableMap<Long, PriceLevel> bookSide = side == Side.BUY ? bids : asks;
        PriceLevel level = bookSide.get(price);
        if (level == null) {
            if (!priceLevelPool.hasAvailable()) {
                return false;
            }
            level = priceLevelPool.acquire();
            level.init(side, price);
            bookSide.put(price, level);
            if (side == Side.BUY) {
                if (bestBidLevel == null || price > bestBidLevel.price) {
                    bestBidLevel = level;
                }
            } else {
                if (bestAskLevel == null || price < bestAskLevel.price) {
                    bestAskLevel = level;
                }
            }
        }

        final OrderNode node = orderNodePool.acquire();
        node.init(orderId, accountId, side, price, originalQty, ts, level);
        node.remainingQty = remainingQty;
        level.append(node);
        orderIndex.put(orderId, node);

        emitBookDiff(side, price, level.totalQty, level.orderCount, ts, sequence);
        return true;
    }

    private void removeEmptyLevel(final Side side, final long price, final PriceLevel level) {
        if (side == Side.BUY) {
            bids.remove(price);
            if (bestBidLevel == level) {
                final Map.Entry<Long, PriceLevel> next = bids.firstEntry();
                bestBidLevel = next != null ? next.getValue() : null;
            }
        } else {
            asks.remove(price);
            if (bestAskLevel == level) {
                final Map.Entry<Long, PriceLevel> next = asks.firstEntry();
                bestAskLevel = next != null ? next.getValue() : null;
            }
        }
        priceLevelPool.release(level);
    }

    private boolean canFillCompletely(
            final Side side,
            final OrderType orderType,
            final long price,
            final long qty,
            final long accountId,
            final StpMode stpMode) {
        final NavigableMap<Long, PriceLevel> oppBook = side == Side.BUY ? asks : bids;
        long available = 0L;
        for (final PriceLevel level : oppBook.values()) {
            if (!crosses(side, orderType, price, level.price)) {
                break;
            }
            OrderNode node = level.head;
            while (node != null) {
                if (isSelfTrade(accountId, node.accountId, stpMode)) {
                    if (stpMode == StpMode.CANCEL_RESTING) {
                        node = node.next;
                        continue;
                    }
                    // CANCEL_INCOMING or CANCEL_BOTH terminates matching before full fill.
                    return false;
                }
                if (node.remainingQty >= qty - available) {
                    return true;
                }
                available += node.remainingQty;
                node = node.next;
            }
        }
        return false;
    }

    private static boolean crosses(
            final Side side,
            final OrderType orderType,
            final long orderPrice,
            final long restingPrice) {
        if (orderType == OrderType.MARKET) {
            return true;
        }
        return side == Side.BUY ? orderPrice >= restingPrice : orderPrice <= restingPrice;
    }

    private static boolean isSelfTrade(
            final long incomingAccountId,
            final long restingAccountId,
            final StpMode stpMode) {
        return stpMode != StpMode.NONE
                && incomingAccountId > 0L
                && incomingAccountId == restingAccountId;
    }

    private PriceLevel bestOppositeLevel(final Side side) {
        return side == Side.BUY ? bestAskLevel : bestBidLevel;
    }

    private void emitOrderEvent(
            final long orderId,
            final long accountId,
            final Side side,
            final OrderStatus status,
            final RejectReason rejectReason,
            final long price,
            final long originalQty,
            final long filledQty,
            final long remainingQty,
            final long ts,
            final long sequence) {
        orderEvent.set(
                orderId,
                accountId,
                symbolId,
                side,
                status,
                rejectReason,
                price,
                originalQty,
                filledQty,
                remainingQty,
                ts,
                sequence);
        listener.onOrderEvent(orderEvent);
    }

    private void emitBookDiff(
            final Side side,
            final long price,
            final long newTotalQty,
            final int orderCount,
            final long ts,
            final long sequence) {
        bookDiffEvent.set(symbolId, side, price, newTotalQty, orderCount, ts, sequence);
        listener.onBookDiff(bookDiffEvent);
    }

    public int symbolId() {
        return symbolId;
    }

    public long bestBidPrice() {
        return bestBidLevel != null ? bestBidLevel.price : 0L;
    }

    public long bestBidQty() {
        return bestBidLevel != null ? bestBidLevel.totalQty : 0L;
    }

    public long bestAskPrice() {
        return bestAskLevel != null ? bestAskLevel.price : 0L;
    }

    public long bestAskQty() {
        return bestAskLevel != null ? bestAskLevel.totalQty : 0L;
    }

    public int restingOrderCount() {
        return orderIndex.size();
    }

    public int bidLevelCount() {
        return bids.size();
    }

    public int askLevelCount() {
        return asks.size();
    }

    public long lastProcessedSequence() {
        return lastProcessedSequence.getAcquire();
    }

    public long nextTradeId() {
        return nextTradeId;
    }

    public int availableOrderNodes() {
        return orderNodePool.available();
    }

    public int availablePriceLevels() {
        return priceLevelPool.available();
    }

    /**
     * Produces an immutable snapshot of all resting orders (bids high-to-low, asks low-to-high, FIFO within each level).
     * Intended for off-hot-path periodic snapshotting and Phase 2 deterministic Kafka replay verification.
     */
    public OrderBookSnapshot snapshot() {
        final List<RestingOrderSnapshot> bidSnapshots = collectSideSnapshot(bids);
        final List<RestingOrderSnapshot> askSnapshots = collectSideSnapshot(asks);
        return new OrderBookSnapshot(symbolId, lastProcessedSequence.getAcquire(), nextTradeId - 1L, bidSnapshots, askSnapshots);
    }

    /**
     * Restores this book from an immutable snapshot produced by {@link #snapshot()}.
     */
    public void restoreFrom(final OrderBookSnapshot snapshot) {
        if (snapshot.symbolId() != this.symbolId) {
            throw new IllegalArgumentException("Snapshot symbolId mismatch: expected " + symbolId
                    + ", got " + snapshot.symbolId());
        }
        clear();
        this.lastProcessedSequence.setRelease(snapshot.lastSequence());
        this.nextTradeId = snapshot.lastTradeId() + 1L;
        for (final RestingOrderSnapshot o : snapshot.bids()) {
            if (!addRestingOrder(o.orderId(), o.accountId(), o.side(), o.price(),
                    o.originalQty(), o.remainingQty(), o.timestampNanos(), snapshot.lastSequence())) {
                throw new IllegalStateException("Pool exhausted restoring bid order " + o.orderId());
            }
        }
        for (final RestingOrderSnapshot o : snapshot.asks()) {
            if (!addRestingOrder(o.orderId(), o.accountId(), o.side(), o.price(),
                    o.originalQty(), o.remainingQty(), o.timestampNanos(), snapshot.lastSequence())) {
                throw new IllegalStateException("Pool exhausted restoring ask order " + o.orderId());
            }
        }
    }

    private List<RestingOrderSnapshot> collectSideSnapshot(final NavigableMap<Long, PriceLevel> sideMap) {
        final List<RestingOrderSnapshot> out = new ArrayList<>();
        for (final PriceLevel level : sideMap.values()) {
            OrderNode node = level.head;
            while (node != null) {
                out.add(new RestingOrderSnapshot(
                        node.orderId,
                        node.accountId,
                        node.side,
                        node.price,
                        node.originalQty,
                        node.remainingQty,
                        node.timestampNanos));
                node = node.next;
            }
        }
        return out;
    }

    public void clear() {
        for (final PriceLevel level : bids.values()) {
            releaseLevelNodes(level);
            priceLevelPool.release(level);
        }
        for (final PriceLevel level : asks.values()) {
            releaseLevelNodes(level);
            priceLevelPool.release(level);
        }
        bids.clear();
        asks.clear();
        orderIndex.clear();
        bestBidLevel = null;
        bestAskLevel = null;
        nextTradeId = 1L;
        lastProcessedSequence.setRelease(-1L);
    }

    private void releaseLevelNodes(final PriceLevel level) {
        OrderNode node = level.head;
        while (node != null) {
            final OrderNode next = node.next;
            orderNodePool.release(node);
            node = next;
        }
    }
}
