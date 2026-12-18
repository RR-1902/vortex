package com.vortex.matching.model;

/**
 * Pre-allocated LMAX Disruptor ring-buffer slot representing an inbound matching command.
 * Mutated in-place by producers and read strictly by the single matching consumer thread.
 */
public final class OrderCommand {
    public CommandType commandType;
    public int symbolId;
    public long orderId;
    public long accountId;
    public Side side;
    public OrderType orderType;
    public TimeInForce timeInForce;
    public StpMode stpMode;
    public long price;
    public long quantity;
    public long submitTimeNanos;
    public long clientSequence;

    public void setNewOrder(
            final int symbolId,
            final long orderId,
            final long accountId,
            final Side side,
            final OrderType orderType,
            final TimeInForce timeInForce,
            final StpMode stpMode,
            final long price,
            final long quantity,
            final long submitTimeNanos,
            final long clientSequence) {
        this.commandType = CommandType.NEW_ORDER;
        this.symbolId = symbolId;
        this.orderId = orderId;
        this.accountId = accountId;
        this.side = side;
        this.orderType = orderType;
        this.timeInForce = timeInForce;
        this.stpMode = stpMode;
        this.price = price;
        this.quantity = quantity;
        this.submitTimeNanos = submitTimeNanos;
        this.clientSequence = clientSequence;
    }

    public void setCancelOrder(
            final int symbolId,
            final long orderId,
            final long accountId,
            final long submitTimeNanos,
            final long clientSequence) {
        this.commandType = CommandType.CANCEL_ORDER;
        this.symbolId = symbolId;
        this.orderId = orderId;
        this.accountId = accountId;
        this.side = null;
        this.orderType = null;
        this.timeInForce = null;
        this.stpMode = StpMode.NONE;
        this.price = 0L;
        this.quantity = 0L;
        this.submitTimeNanos = submitTimeNanos;
        this.clientSequence = clientSequence;
    }

    public void reset() {
        this.commandType = null;
        this.symbolId = 0;
        this.orderId = 0L;
        this.accountId = 0L;
        this.side = null;
        this.orderType = null;
        this.timeInForce = null;
        this.stpMode = StpMode.NONE;
        this.price = 0L;
        this.quantity = 0L;
        this.submitTimeNanos = 0L;
        this.clientSequence = 0L;
    }
}
