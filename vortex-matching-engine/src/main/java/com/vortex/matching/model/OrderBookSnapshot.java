package com.vortex.matching.model;

import java.util.List;

/**
 * Immutable point-in-time snapshot of an order book, structured for Phase 2 Kafka offset recovery
 * and deterministic crash-restart state comparison.
 */
public record OrderBookSnapshot(
        int symbolId,
        long lastSequence,
        long lastTradeId,
        List<RestingOrderSnapshot> bids,
        List<RestingOrderSnapshot> asks
) {
    public record RestingOrderSnapshot(
            long orderId,
            long accountId,
            Side side,
            long price,
            long originalQty,
            long remainingQty,
            long timestampNanos
    ) {
    }
}
