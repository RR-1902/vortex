package com.vortex.matching.model;

/**
 * Reusable flyweight event emitted whenever a taker order matches a resting maker order.
 * Listeners must copy fields before returning if they retain them past the callback.
 */
public final class TradeEvent {
    public long tradeId;
    public int symbolId;
    public long buyOrderId;
    public long sellOrderId;
    public long buyerAccountId;
    public long sellerAccountId;
    public long makerOrderId;
    public long takerOrderId;
    public long price;
    public long quantity;
    public Side aggressorSide;
    public long timestampNanos;
    public long sequence;

    public void set(
            final long tradeId,
            final int symbolId,
            final long buyOrderId,
            final long sellOrderId,
            final long buyerAccountId,
            final long sellerAccountId,
            final long makerOrderId,
            final long takerOrderId,
            final long price,
            final long quantity,
            final Side aggressorSide,
            final long timestampNanos,
            final long sequence) {
        this.tradeId = tradeId;
        this.symbolId = symbolId;
        this.buyOrderId = buyOrderId;
        this.sellOrderId = sellOrderId;
        this.buyerAccountId = buyerAccountId;
        this.sellerAccountId = sellerAccountId;
        this.makerOrderId = makerOrderId;
        this.takerOrderId = takerOrderId;
        this.price = price;
        this.quantity = quantity;
        this.aggressorSide = aggressorSide;
        this.timestampNanos = timestampNanos;
        this.sequence = sequence;
    }
}
