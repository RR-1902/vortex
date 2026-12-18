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
 */
public final class L2OrderBookView {
    public record Level(long price, long totalQty, int orderCount) {
    }

    public record DepthSnapshot(int symbolId, List<Level> bids, List<Level> asks, long lastSequence) {
    }

    private final int symbolId;
    private final NavigableMap<Long, Level> bids = new TreeMap<>(Comparator.reverseOrder());
    private final NavigableMap<Long, Level> asks = new TreeMap<>();
    private long lastSequence = -1L;

    public L2OrderBookView(final int symbolId) {
        this.symbolId = symbolId;
    }

    public synchronized void apply(final BookDiffMessage diff) {
        if (diff.symbolId() != symbolId) {
            throw new IllegalArgumentException("Symbol mismatch: expected " + symbolId + ", got " + diff.symbolId());
        }
        final NavigableMap<Long, Level> side = "BUY".equals(diff.side()) ? bids : asks;
        if (diff.newTotalQty() <= 0L || diff.orderCount() <= 0) {
            side.remove(diff.price());
        } else {
            side.put(diff.price(), new Level(diff.price(), diff.newTotalQty(), diff.orderCount()));
        }
        this.lastSequence = diff.sequence();
    }

    public synchronized DepthSnapshot snapshot(final int maxDepth) {
        return new DepthSnapshot(symbolId, topN(bids, maxDepth), topN(asks, maxDepth), lastSequence);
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
