package com.vortex.contracts;

/**
 * Immutable matched trade event published to {@link VortexTopics#TRADES_EXECUTED}.
 */
public record TradeExecutedMessage(
        String eventId,
        long tradeId,
        int symbolId,
        long buyOrderId,
        long sellOrderId,
        long buyerAccountId,
        long sellerAccountId,
        long makerOrderId,
        long takerOrderId,
        long price,
        long quantity,
        String aggressorSide,
        long timestampNanos,
        long sequence
) {
}
