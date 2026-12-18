package com.vortex.contracts;

/**
 * Immutable L2 depth update published to {@link VortexTopics#ORDERBOOK_DIFFS}.
 * {@code newTotalQty == 0} removes the price level from downstream views.
 */
public record BookDiffMessage(
        int symbolId,
        String side,
        long price,
        long newTotalQty,
        int orderCount,
        long timestampNanos,
        long sequence
) {
}
