package com.vortex.matching.model;

/**
 * Reusable flyweight event emitted when the aggregate resting quantity at a price level changes.
 * A {@code newTotalQty} of {@code 0} signals that the price level should be removed from L2 depth.
 */
public final class BookDiffEvent {
    public int symbolId;
    public Side side;
    public long price;
    public long newTotalQty;
    public int orderCount;
    public long timestampNanos;
    public long sequence;

    public void set(
            final int symbolId,
            final Side side,
            final long price,
            final long newTotalQty,
            final int orderCount,
            final long timestampNanos,
            final long sequence) {
        this.symbolId = symbolId;
        this.side = side;
        this.price = price;
        this.newTotalQty = newTotalQty;
        this.orderCount = orderCount;
        this.timestampNanos = timestampNanos;
        this.sequence = sequence;
    }
}
