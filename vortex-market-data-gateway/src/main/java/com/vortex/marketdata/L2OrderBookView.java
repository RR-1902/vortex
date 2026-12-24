package com.vortex.marketdata;

import com.vortex.contracts.BookDiffMessage;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.TreeMap;

/**
 * Materialized L2 order book depth view maintained from {@code orderbook.diffs}.
 *
 * <p><b>A snapshot is whole commands only.</b> One command (one input sequence number) can change several
 * price levels: a taker that sweeps two ask levels and rests its remainder as a bid produces three diffs with
 * the same sequence. They are separate records, so a reader can see the first without the others. A snapshot
 * taken at that moment and stamped with that sequence would claim to include a command it holds only part of,
 * and a client that then skipped "everything up to the snapshot's sequence" would keep a wrong level until
 * that price changed again.
 *
 * <p>So diffs of the newest sequence are held back ({@code pending}) and only folded into the visible book
 * when the command is known to be complete:
 * <ul>
 *   <li>a diff with a <em>different</em> sequence arrives (the engine never interleaves two commands), or</li>
 *   <li>the feeder calls {@link #settle()}: an explicit "nothing more is coming for now". The Kafka consumer
 *       does that for a view that received no diff in a whole poll; the in-process runtime does it when it
 *       takes a snapshot after its engine has finished the command.</li>
 * </ul>
 * {@link DepthSnapshot#lastSequence()} is therefore the last <em>completed</em> sequence, and the levels are
 * exactly the book after it. {@code settle()} after a quiet poll is a judgement, not a proof (the rest of a
 * command could still be on its way), which is why clients apply diffs with a sequence <em>at or above</em>
 * the snapshot's: a diff is an absolute level quantity, so applying one the snapshot already has is harmless.
 */
public final class L2OrderBookView {
    public record Level(long price, long totalQty, int orderCount) {
    }

    /** @param lastSequence the last sequence whose diffs are all included; {@code -1} for an empty view */
    public record DepthSnapshot(int symbolId, List<Level> bids, List<Level> asks, long lastSequence) {
    }

    private final int symbolId;
    private final NavigableMap<Long, Level> bids = new TreeMap<>(Comparator.reverseOrder());
    private final NavigableMap<Long, Level> asks = new TreeMap<>();
    private long lastSequence = -1L;
    /** Diffs of the command still arriving, all with sequence {@link #pendingSequence}; not yet visible. */
    private final List<BookDiffMessage> pending = new ArrayList<>();
    private long pendingSequence;

    public L2OrderBookView(final int symbolId) {
        this.symbolId = symbolId;
    }

    public synchronized void apply(final BookDiffMessage diff) {
        if (diff.symbolId() != symbolId) {
            throw new IllegalArgumentException("Symbol mismatch: expected " + symbolId + ", got " + diff.symbolId());
        }
        if (!pending.isEmpty() && diff.sequence() != pendingSequence) {
            settle(); // a diff of another command: the previous one is complete
        }
        pendingSequence = diff.sequence();
        pending.add(diff);
    }

    /**
     * Declares the command whose diffs are pending complete and makes it visible. No-op if nothing is pending.
     */
    public synchronized void settle() {
        if (pending.isEmpty()) {
            return;
        }
        for (final BookDiffMessage diff : pending) {
            final NavigableMap<Long, Level> side = "BUY".equals(diff.side()) ? bids : asks;
            if (diff.newTotalQty() <= 0L || diff.orderCount() <= 0) {
                side.remove(diff.price());
            } else {
                side.put(diff.price(), new Level(diff.price(), diff.newTotalQty(), diff.orderCount()));
            }
        }
        lastSequence = pendingSequence;
        pending.clear();
    }

    /**
     * Like {@link #settle()}, but only if the pending command is one of those known to be complete: its sequence is
     * at most {@code completedThrough}. A feeder that knows how far its engine has processed (the single-node
     * runtime) uses this, so a snapshot never shows a command whose diffs are still arriving.
     */
    public synchronized void settleThrough(final long completedThrough) {
        if (!pending.isEmpty() && pendingSequence <= completedThrough) {
            settle();
        }
    }

    /** The book after the last completed command, and that command's sequence. */
    public synchronized DepthSnapshot snapshot(final int maxDepth) {
        return new DepthSnapshot(symbolId, topN(bids, maxDepth), topN(asks, maxDepth), lastSequence);
    }

    /** Diffs received but not yet visible (the command still arriving). */
    public synchronized int pendingDiffCount() {
        return pending.size();
    }

    public synchronized int bidLevelCount() {
        return bids.size();
    }

    public synchronized int askLevelCount() {
        return asks.size();
    }

    private static List<Level> topN(final NavigableMap<Long, Level> map, final int maxDepth) {
        final List<Level> out = new ArrayList<>(Math.min(maxDepth, map.size()));
        for (final Map.Entry<Long, Level> entry : map.entrySet()) {
            if (out.size() >= maxDepth) {
                break;
            }
            out.add(entry.getValue());
        }
        return out;
    }
}
