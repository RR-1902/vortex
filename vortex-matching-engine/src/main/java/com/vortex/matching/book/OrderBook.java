package com.vortex.matching.book;

import com.vortex.matching.model.BookDiffEvent;
import com.vortex.matching.model.CommandType;
import com.vortex.matching.model.OrderBookSnapshot;
import com.vortex.matching.model.OrderBookSnapshot.ReplayWindowState;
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
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Single-threaded, price-time priority limit order book with fixed-point {@code long} prices/quantities.
 *
 * <p>Key design choices (see docs/adr/0002-matching-engine-core.md):
 * <ul>
 *   <li>No locks or synchronization: strictly owned by one Disruptor consumer thread per symbol.</li>
 *   <li>{@link Long2ObjectHashMap} (Agrona) eliminates {@code Long} boxing on O(1) orderId lookup/cancel.</li>
 *   <li>{@link PrimitivePriceLadder} eliminates {@code TreeMap.Entry} and boxed {@code Long} price keys.</li>
 *   <li>Intrusive doubly-linked list inside each {@link PriceLevel} guarantees O(1) FIFO append/cancel.</li>
 *   <li>Pre-allocated {@link OrderNodePool}, {@link PriceLevelPool}, and flyweight event structs eliminate hot-path GC.</li>
 * </ul>
 */
public final class OrderBook {
    public static final int DEFAULT_ORDER_CAPACITY = 1 << 18; // 262,144 resting orders
    public static final int DEFAULT_PRICE_LEVEL_CAPACITY = 1 << 16; // 65,536 price levels

    private final int symbolId;
    private final OrderBookEventListener listener;

    private final PrimitivePriceLadder bids;
    private final PrimitivePriceLadder asks;
    private final Long2ObjectHashMap<OrderNode> orderIndex;
    /** Which order ids were already consumed, including orders that have since filled or been cancelled. */
    private final OrderIdReplayWindow replayWindow;

    private final OrderNodePool orderNodePool;
    private final PriceLevelPool priceLevelPool;

    // Reusable outbound flyweight events (single-threaded only).
    private final TradeEvent tradeEvent = new TradeEvent();
    private final OrderEvent orderEvent = new OrderEvent();
    private final BookDiffEvent bookDiffEvent = new BookDiffEvent();

    /** Bits below the symbol id in a trade id: 2^40 (about 1.1 trillion) trades per symbol. */
    public static final int TRADE_SEQUENCE_BITS = 40;

    private final long tradeIdBase;
    private long nextTradeId;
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
        this(symbolId, listener, orderCapacity, priceLevelCapacity, OrderIdReplayWindow.DEFAULT_WINDOW_SIZE);
    }

    /**
     * @param replayWindowSize how many of the most recent order ids the book remembers exactly (a power of two);
     *                         an id that far or further behind the newest is rejected as {@code STALE_ORDER_ID}
     */
    public OrderBook(
            final int symbolId,
            final OrderBookEventListener listener,
            final int orderCapacity,
            final int priceLevelCapacity,
            final int replayWindowSize) {
        if (listener == null) {
            throw new IllegalArgumentException("listener must not be null");
        }
        this.symbolId = symbolId;
        this.listener = listener;
        this.tradeIdBase = tradeIdBase(symbolId);
        this.nextTradeId = tradeIdBase + 1L;
        this.orderNodePool = new OrderNodePool(orderCapacity);
        this.priceLevelPool = new PriceLevelPool(priceLevelCapacity);
        this.bids = new PrimitivePriceLadder(true, priceLevelCapacity);
        this.asks = new PrimitivePriceLadder(false, priceLevelCapacity);
        // Pre-size with load factor headroom so steady-state inserts never trigger a rehash allocation.
        final int indexCapacity = Math.max(16, (int) Math.ceil(orderCapacity / 0.60));
        this.orderIndex = new Long2ObjectHashMap<>(indexCapacity, 0.65f);
        this.replayWindow = new OrderIdReplayWindow(replayWindowSize);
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
        // A MARKET BUY carries its quote spending cap in the price field (the amount risk reserved).
        final boolean cappedBuy = orderType == OrderType.MARKET && side == Side.BUY;
        if (cappedBuy && price <= 0L) {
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
        // The check above only sees orders still resting. The window also remembers ids whose order already
        // filled or was cancelled, so a re-sent command cannot execute a second time (ADR 0011). Keep the
        // order of these checks: a copy of a resting order must stay DUPLICATE_ORDER_ID, which does not end
        // the original's funds hold; STALE_ORDER_ID does end a hold, and is only reached when nothing rests.
        final OrderIdReplayWindow.Verdict verdict = replayWindow.check(orderId);
        if (verdict != OrderIdReplayWindow.Verdict.FRESH) {
            emitOrderEvent(orderId, accountId, side, OrderStatus.REJECTED,
                    verdict == OrderIdReplayWindow.Verdict.DUPLICATE
                            ? RejectReason.DUPLICATE_ORDER_ID
                            : RejectReason.STALE_ORDER_ID,
                    price, qty, 0L, 0L, ts, sequence);
            return;
        }
        // From here the id is consumed, whatever happens to the order next (FOK reject, no liquidity, fill, rest).
        replayWindow.record(orderId);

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
        long budgetLeft = cappedBuy ? price : Long.MAX_VALUE;
        boolean budgetExhausted = false;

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

                long fillQty = Math.min(remaining, maker.remainingQty);
                if (cappedBuy) {
                    final long affordable = budgetLeft / levelPrice;
                    if (affordable == 0L) {
                        budgetExhausted = true;
                        break;
                    }
                    fillQty = Math.min(fillQty, affordable);
                    budgetLeft -= levelPrice * fillQty; // cannot overflow: fillQty <= budgetLeft / levelPrice
                }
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

            if (cancelledByStp || budgetExhausted) {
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
            final RejectReason why = budgetExhausted ? RejectReason.MARKET_NOTIONAL_CAP : RejectReason.NO_LIQUIDITY;
            emitOrderEvent(orderId, accountId, side, OrderStatus.CANCELLED, why,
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

        final PrimitivePriceLadder bookSide = side == Side.BUY ? bids : asks;
        PriceLevel level = bookSide.get(price);
        if (level == null) {
            if (!priceLevelPool.hasAvailable()) {
                return false;
            }
            level = priceLevelPool.acquire();
            level.init(side, price);
            bookSide.insert(level);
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
        final PrimitivePriceLadder bookSide = side == Side.BUY ? bids : asks;
        bookSide.remove(level);
        priceLevelPool.release(level);
    }

    private boolean canFillCompletely(
            final Side side,
            final OrderType orderType,
            final long price,
            final long qty,
            final long accountId,
            final StpMode stpMode) {
        final PrimitivePriceLadder oppBook = side == Side.BUY ? asks : bids;
        final boolean cappedBuy = orderType == OrderType.MARKET && side == Side.BUY;
        long budgetLeft = cappedBuy ? price : Long.MAX_VALUE;
        long available = 0L;
        for (PriceLevel level = oppBook.best(); level != null; level = level.nextLevel) {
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
                long take = Math.min(node.remainingQty, qty - available);
                if (cappedBuy) {
                    final long affordable = budgetLeft / level.price;
                    if (affordable < take) {
                        return false; // the cap runs out before the order is complete
                    }
                    budgetLeft -= level.price * take;
                }
                available += take;
                if (available == qty) {
                    return true;
                }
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
        return side == Side.BUY ? asks.best() : bids.best();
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
        final PriceLevel best = bids.best();
        return best != null ? best.price : 0L;
    }

    public long bestBidQty() {
        final PriceLevel best = bids.best();
        return best != null ? best.totalQty : 0L;
    }

    public long bestAskPrice() {
        final PriceLevel best = asks.best();
        return best != null ? best.price : 0L;
    }

    public long bestAskQty() {
        final PriceLevel best = asks.best();
        return best != null ? best.totalQty : 0L;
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

    /**
     * Trade ids are {@code (symbolId << 40) | sequence}: unique across symbols, so one ledger can store every
     * symbol's trades under a single primary key without collisions.
     */
    public static long tradeIdBase(final int symbolId) {
        return ((long) symbolId) << TRADE_SEQUENCE_BITS;
    }

    /** Trades this book has executed since its id sequence started (survives snapshot + restore). */
    public long tradeCount() {
        return nextTradeId - 1L - tradeIdBase;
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
        final ReplayWindowState window = replayWindow.maxSeen() == 0L
                ? ReplayWindowState.EMPTY
                : new ReplayWindowState(replayWindow.maxSeen(), replayWindow.copyWords());
        return new OrderBookSnapshot(symbolId, lastProcessedSequence.getAcquire(), nextTradeId - 1L,
                bidSnapshots, askSnapshots, window);
    }

    /** Highest order id this book has consumed (0 if none); survives snapshot + restore. */
    public long maxOrderIdSeen() {
        return replayWindow.maxSeen();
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
        restoreSide(snapshot.bids(), snapshot.lastSequence());
        restoreSide(snapshot.asks(), snapshot.lastSequence());
        final ReplayWindowState window = snapshot.replayWindow();
        if (!window.isEmpty()) {
            replayWindow.restore(window.maxSeen(), window.words());
        } else {
            // A snapshot written before the window existed (file format 1). The ids of orders that finished
            // before it are unknown, but the resting ones are known: remember those, so each is still
            // refused as a duplicate after it later fills or is cancelled.
            recordRestingIds(snapshot.bids());
            recordRestingIds(snapshot.asks());
        }
    }

    private void recordRestingIds(final List<RestingOrderSnapshot> orders) {
        for (int i = 0; i < orders.size(); i++) {
            replayWindow.record(orders.get(i).orderId());
        }
    }

    /**
     * A snapshot lists one side best -> worst, FIFO within each price. Levels are re-created worst -> best, so
     * each one is the new best when it is inserted and the ladder appends it without moving any key; inserting
     * best -> worst would shift the whole key array for every level (quadratic in depth). Orders within a level
     * keep their snapshot order, which is their time priority.
     */
    private void restoreSide(final List<RestingOrderSnapshot> orders, final long sequence) {
        int levelEnd = orders.size();
        while (levelEnd > 0) {
            final long levelPrice = orders.get(levelEnd - 1).price();
            int levelStart = levelEnd - 1;
            while (levelStart > 0 && orders.get(levelStart - 1).price() == levelPrice) {
                levelStart--;
            }
            for (int i = levelStart; i < levelEnd; i++) {
                final RestingOrderSnapshot o = orders.get(i);
                if (!addRestingOrder(o.orderId(), o.accountId(), o.side(), o.price(),
                        o.originalQty(), o.remainingQty(), o.timestampNanos(), sequence)) {
                    throw new IllegalStateException("Pool exhausted restoring " + o.side() + " order " + o.orderId());
                }
            }
            levelEnd = levelStart;
        }
    }

    private List<RestingOrderSnapshot> collectSideSnapshot(final PrimitivePriceLadder ladder) {
        final List<RestingOrderSnapshot> out = new ArrayList<>();
        for (PriceLevel level = ladder.best(); level != null; level = level.nextLevel) {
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
        for (PriceLevel level = bids.best(); level != null; ) {
            final PriceLevel next = level.nextLevel;
            releaseLevelNodes(level);
            priceLevelPool.release(level);
            level = next;
        }
        for (PriceLevel level = asks.best(); level != null; ) {
            final PriceLevel next = level.nextLevel;
            releaseLevelNodes(level);
            priceLevelPool.release(level);
            level = next;
        }
        bids.clear();
        asks.clear();
        orderIndex.clear();
        replayWindow.reset();
        nextTradeId = tradeIdBase + 1L;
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
