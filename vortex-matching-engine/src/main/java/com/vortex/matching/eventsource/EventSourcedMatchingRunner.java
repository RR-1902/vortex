package com.vortex.matching.eventsource;

import com.vortex.contracts.BookDiffMessage;
import com.vortex.contracts.OrderCommandMessage;
import com.vortex.contracts.OrderHoldMessage;
import com.vortex.contracts.OrderLifecycleMessage;
import com.vortex.contracts.TradeExecutedMessage;
import com.vortex.contracts.VortexWireCodec;
import com.vortex.matching.book.OrderBook;
import com.vortex.matching.book.OrderBookEventListener;
import com.vortex.matching.model.BookDiffEvent;
import com.vortex.matching.model.CommandType;
import com.vortex.matching.model.OrderBookSnapshot;
import com.vortex.matching.model.OrderCommand;
import com.vortex.matching.model.OrderEvent;
import com.vortex.matching.model.OrderType;
import com.vortex.matching.model.Side;
import com.vortex.matching.model.StpMode;
import com.vortex.matching.model.TimeInForce;
import com.vortex.matching.model.TradeEvent;
import com.vortex.matching.snapshot.FileSnapshotStore;
import com.vortex.matching.snapshot.FileSnapshotStore.SnapshotCorruptedException;

import java.io.IOException;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.List;
import java.util.Optional;

/**
 * Deterministic event-sourced runner bridging raw log records, {@link OrderBook},
 * {@link FileSnapshotStore}, and {@link EventPublisher}.
 *
 * <p>Guarantees:
 * <ul>
 *   <li>Deterministic {@code eventId} values derived from {@code (symbolId, tradeId/sequence)} so
 *       at-least-once replay never produces duplicate settlement entries downstream.</li>
 *   <li>Idempotent offset skip: records with {@code offset <= snapshot.lastSequence()} are skipped.</li>
 *   <li>Corrupted snapshots fall back cleanly to full replay from offset 0.</li>
 *   <li>A snapshot is written only after every event produced so far has been flushed successfully.</li>
 *   <li>Poison-pill payloads are routed to DLQ without stalling subsequent valid orders.</li>
 * </ul>
 */
public final class EventSourcedMatchingRunner {
    private static final Logger LOG = System.getLogger(EventSourcedMatchingRunner.class.getName());

    public record InboundRecord(long offset, String key, byte[] payload) {
    }

    public record RecoveryReport(boolean loadedSnapshot, boolean snapshotCorrupted, long startOffset,
                                 long skippedRecords, long replayedRecords, long dlqRecords) {
    }

    private final int symbolId;
    private final String symbol;
    private final FileSnapshotStore snapshotStore;
    private final EventPublisher publisher;
    private final OrderBook orderBook;
    private final OrderCommand reusableCommand = new OrderCommand();

    private volatile boolean suppressPublishing;

    public EventSourcedMatchingRunner(
            final int symbolId,
            final String symbol,
            final FileSnapshotStore snapshotStore,
            final EventPublisher publisher,
            final int orderCapacity,
            final int priceLevelCapacity) {
        this.symbolId = symbolId;
        this.symbol = symbol;
        this.snapshotStore = snapshotStore;
        this.publisher = publisher;
        this.orderBook = new OrderBook(symbolId, new PublishingListener(), orderCapacity, priceLevelCapacity);
    }

    /** Result of loading the latest snapshot: where log replay must resume. */
    public record SnapshotRestore(boolean loaded, boolean corrupted, long checkpointOffset) {
        public long resumeOffset() {
            return checkpointOffset + 1L;
        }
    }

    public RecoveryReport recover(final List<InboundRecord> log) throws IOException {
        final SnapshotRestore restore = restoreFromSnapshot();
        final long checkpointOffset = restore.checkpointOffset();

        long skipped = 0L;
        long replayed = 0L;
        long dlq = 0L;

        for (final InboundRecord record : log) {
            if (record.offset() <= checkpointOffset) {
                skipped++;
                continue;
            }
            if (applyRecord(record)) {
                replayed++;
            } else {
                dlq++;
            }
        }

        return new RecoveryReport(restore.loaded(), restore.corrupted(), restore.resumeOffset(), skipped, replayed, dlq);
    }

    /**
     * Rebuilds the book from the latest valid snapshot (without republishing its events).
     * A corrupted snapshot falls back to an empty book, so replay must start from offset 0.
     */
    public SnapshotRestore restoreFromSnapshot() throws IOException {
        boolean loaded = false;
        boolean corrupted = false;
        long checkpointOffset = -1L;
        try {
            final Optional<OrderBookSnapshot> snap = snapshotStore.load(symbolId);
            if (snap.isPresent()) {
                this.suppressPublishing = true;
                try {
                    orderBook.restoreFrom(snap.get());
                } finally {
                    this.suppressPublishing = false;
                }
                checkpointOffset = snap.get().lastSequence();
                loaded = true;
            }
        } catch (final SnapshotCorruptedException e) {
            LOG.log(Level.WARNING, "Corrupted snapshot detected for symbol " + symbol
                    + "; falling back to full log replay", e);
            orderBook.clear();
            corrupted = true;
            checkpointOffset = -1L;
        }
        return new SnapshotRestore(loaded, corrupted, checkpointOffset);
    }

    public boolean applyRecord(final InboundRecord record) {
        final OrderCommandMessage msg;
        try {
            msg = VortexWireCodec.decodeOrderCommand(record.payload());
        } catch (final IllegalArgumentException e) {
            publisher.publishDlq(record.key(), record.payload(), "decode_error: " + e.getMessage());
            return false;
        }

        if (msg.symbolId() != symbolId) {
            publisher.publishDlq(record.key(), record.payload(),
                    "symbol_mismatch: expected " + symbolId + " got " + msg.symbolId());
            return false;
        }

        try {
            populateCommand(msg, reusableCommand);
        } catch (final IllegalArgumentException e) {
            publisher.publishDlq(String.valueOf(msg.orderId()), record.payload(),
                    "invalid_enum: " + e.getMessage());
            return false;
        }

        if (!suppressPublishing && reusableCommand.commandType == CommandType.NEW_ORDER) {
            publishHold(msg, record.offset());
        }
        orderBook.process(reusableCommand, record.offset());
        reusableCommand.reset();
        return true;
    }

    /**
     * Tells settlement how much this order holds before any of its trades exist, so the ledger always locks
     * before it settles. Same amount the pre-trade risk check reserved. The id is deterministic per order,
     * so a replayed or duplicate command cannot lock twice.
     */
    private void publishHold(final OrderCommandMessage msg, final long offset) {
        final long amount;
        try {
            if ("SELL".equals(msg.side())) {
                amount = msg.quantity();
            } else if ("BUY".equals(msg.side())) {
                amount = "MARKET".equals(msg.orderType()) ? msg.price() : Math.multiplyExact(msg.price(), msg.quantity());
            } else {
                return;
            }
        } catch (final ArithmeticException e) {
            return; // the engine rejects it anyway; nothing was reserved
        }
        if (amount <= 0L) {
            return;
        }
        publisher.publishOrderHold(symbol, new OrderHoldMessage("sym-" + symbolId + "-hold-" + msg.orderId(),
                msg.orderId(), msg.accountId(), symbolId, msg.side(), amount, offset));
    }

    /**
     * Flushes outbound events first: a snapshot claims "everything up to offset N is done", so the events
     * produced by those N records must already be durable, or a crash would lose them for good.
     * If the flush fails ({@link PublishFailedException}) nothing is written and the exception propagates:
     * the previous snapshot stays the recovery point.
     */
    public void saveSnapshot() throws IOException {
        publisher.flush();
        snapshotStore.save(orderBook.snapshot());
    }

    public OrderBook orderBook() {
        return orderBook;
    }

    private static void populateCommand(final OrderCommandMessage msg, final OrderCommand out) {
        final CommandType cmdType = CommandType.valueOf(msg.commandType());
        if (cmdType == CommandType.CANCEL_ORDER) {
            out.setCancelOrder(msg.symbolId(), msg.orderId(), msg.accountId(),
                    msg.submitTimeNanos(), msg.clientSequence());
            return;
        }
        final Side side = msg.side() != null ? Side.valueOf(msg.side()) : null;
        final OrderType orderType = msg.orderType() != null ? OrderType.valueOf(msg.orderType()) : null;
        final TimeInForce tif = msg.timeInForce() != null ? TimeInForce.valueOf(msg.timeInForce()) : null;
        final StpMode stp = msg.stpMode() != null ? StpMode.valueOf(msg.stpMode()) : StpMode.CANCEL_RESTING;
        out.setNewOrder(msg.symbolId(), msg.orderId(), msg.accountId(), side, orderType, tif, stp,
                msg.price(), msg.quantity(), msg.submitTimeNanos(), msg.clientSequence());
    }

    private final class PublishingListener implements OrderBookEventListener {
        @Override
        public void onTrade(final TradeEvent trade) {
            if (suppressPublishing) {
                return;
            }
            final String eventId = "sym-" + trade.symbolId + "-trade-" + trade.tradeId;
            publisher.publishTrade(symbol, new TradeExecutedMessage(
                    eventId,
                    trade.tradeId,
                    trade.symbolId,
                    trade.buyOrderId,
                    trade.sellOrderId,
                    trade.buyerAccountId,
                    trade.sellerAccountId,
                    trade.makerOrderId,
                    trade.takerOrderId,
                    trade.price,
                    trade.quantity,
                    trade.aggressorSide != null ? trade.aggressorSide.name() : null,
                    trade.timestampNanos,
                    trade.sequence));
        }

        @Override
        public void onOrderEvent(final OrderEvent event) {
            if (suppressPublishing) {
                return;
            }
            final String eventId = "sym-" + event.symbolId + "-seq-" + event.sequence
                    + "-ord-" + event.orderId + "-" + event.status.name();
            publisher.publishOrderLifecycle(symbol, new OrderLifecycleMessage(
                    eventId,
                    event.orderId,
                    event.accountId,
                    event.symbolId,
                    event.side != null ? event.side.name() : null,
                    event.status.name(),
                    event.rejectReason != null ? event.rejectReason.name() : null,
                    event.price,
                    event.originalQty,
                    event.filledQty,
                    event.remainingQty,
                    event.timestampNanos,
                    event.sequence));
        }

        @Override
        public void onBookDiff(final BookDiffEvent diff) {
            if (suppressPublishing) {
                return;
            }
            publisher.publishBookDiff(symbol, new BookDiffMessage(
                    diff.symbolId,
                    diff.side != null ? diff.side.name() : null,
                    diff.price,
                    diff.newTotalQty,
                    diff.orderCount,
                    diff.timestampNanos,
                    diff.sequence));
        }
    }
}
