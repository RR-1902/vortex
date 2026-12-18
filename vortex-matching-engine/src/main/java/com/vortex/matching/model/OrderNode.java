package com.vortex.matching.model;

/**
 * Pre-allocated intrusive doubly-linked list node for a resting order inside a {@link PriceLevel}.
 */
public final class OrderNode {
    public long orderId;
    public long accountId;
    public Side side;
    public long price;
    public long originalQty;
    public long remainingQty;
    public long timestampNanos;

    public OrderNode prev;
    public OrderNode next;
    public PriceLevel level;

    public void init(
            final long orderId,
            final long accountId,
            final Side side,
            final long price,
            final long quantity,
            final long timestampNanos,
            final PriceLevel level) {
        this.orderId = orderId;
        this.accountId = accountId;
        this.side = side;
        this.price = price;
        this.originalQty = quantity;
        this.remainingQty = quantity;
        this.timestampNanos = timestampNanos;
        this.prev = null;
        this.next = null;
        this.level = level;
    }

    public void reset() {
        this.orderId = 0L;
        this.accountId = 0L;
        this.side = null;
        this.price = 0L;
        this.originalQty = 0L;
        this.remainingQty = 0L;
        this.timestampNanos = 0L;
        this.prev = null;
        this.next = null;
        this.level = null;
    }

    public long filledQty() {
        return originalQty - remainingQty;
    }
}
