package com.vortex.matching.model;

/**
 * Reusable flyweight event emitted on order state transitions.
 * Listeners must copy fields before returning if they retain them past the callback.
 */
public final class OrderEvent {
    public long orderId;
    public long accountId;
    public int symbolId;
    public Side side;
    public OrderStatus status;
    public RejectReason rejectReason;
    public long price;
    public long originalQty;
    public long filledQty;
    public long remainingQty;
    public long timestampNanos;
    public long sequence;

    public void set(
            final long orderId,
            final long accountId,
            final int symbolId,
            final Side side,
            final OrderStatus status,
            final RejectReason rejectReason,
            final long price,
            final long originalQty,
            final long filledQty,
            final long remainingQty,
            final long timestampNanos,
            final long sequence) {
        this.orderId = orderId;
        this.accountId = accountId;
        this.symbolId = symbolId;
        this.side = side;
        this.status = status;
        this.rejectReason = rejectReason;
        this.price = price;
        this.originalQty = originalQty;
        this.filledQty = filledQty;
        this.remainingQty = remainingQty;
        this.timestampNanos = timestampNanos;
        this.sequence = sequence;
    }
}
