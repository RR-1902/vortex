package com.vortex.contracts;

/**
 * Immutable order lifecycle event published to {@link VortexTopics#ORDERS_EVENTS}.
 */
public record OrderLifecycleMessage(
        String eventId,
        long orderId,
        long accountId,
        int symbolId,
        String side,
        String status,
        String rejectReason,
        long price,
        long originalQty,
        long filledQty,
        long remainingQty,
        long timestampNanos,
        long sequence
) {
}
