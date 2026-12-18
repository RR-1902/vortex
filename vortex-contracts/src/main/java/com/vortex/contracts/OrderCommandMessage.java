package com.vortex.contracts;

/**
 * Immutable wire command published to {@link VortexTopics#ORDERS_INBOUND}.
 * Uses fixed-point {@code long} price/quantity (scale defined by symbol configuration).
 */
public record OrderCommandMessage(
        String eventId,
        String commandType,
        int symbolId,
        String symbol,
        long orderId,
        long accountId,
        String side,
        String orderType,
        String timeInForce,
        String stpMode,
        long price,
        long quantity,
        long submitTimeNanos,
        long clientSequence
) {
}
