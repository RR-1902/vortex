package com.vortex.matching.model;

import java.util.Arrays;
import java.util.List;

/**
 * Immutable point-in-time snapshot of an order book, structured for Phase 2 Kafka offset recovery
 * and deterministic crash-restart state comparison.
 *
 * <p>{@code replayWindow} is the order-id anti-replay state (ADR 0011): without it a restarted engine would
 * forget which ids were already consumed and execute a re-sent command a second time.
 */
public record OrderBookSnapshot(
        int symbolId,
        long lastSequence,
        long lastTradeId,
        List<RestingOrderSnapshot> bids,
        List<RestingOrderSnapshot> asks,
        ReplayWindowState replayWindow
) {
    /** A snapshot with no replay-window state (format version 1, or a book that has seen no orders). */
    public OrderBookSnapshot(
            final int symbolId,
            final long lastSequence,
            final long lastTradeId,
            final List<RestingOrderSnapshot> bids,
            final List<RestingOrderSnapshot> asks) {
        this(symbolId, lastSequence, lastTradeId, bids, asks, ReplayWindowState.EMPTY);
    }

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

    /**
     * Exported state of the order-id replay window: the highest id seen and the bitmap words.
     * A record would compare the array by identity, so equality is by content and the array is never shared.
     */
    public static final class ReplayWindowState {
        /** Nothing seen yet; also what a version 1 snapshot file decodes to. */
        public static final ReplayWindowState EMPTY = new ReplayWindowState(0L, new long[0]);

        private final long maxSeen;
        private final long[] words;

        public ReplayWindowState(final long maxSeen, final long[] words) {
            this.maxSeen = maxSeen;
            this.words = words.clone();
        }

        public long maxSeen() {
            return maxSeen;
        }

        /** A copy of the bitmap words. */
        public long[] words() {
            return words.clone();
        }

        public int wordCount() {
            return words.length;
        }

        public long word(final int index) {
            return words[index];
        }

        /** True if no id was ever recorded (regardless of how large the empty bitmap is). */
        public boolean isEmpty() {
            return maxSeen == 0L;
        }

        @Override
        public boolean equals(final Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof ReplayWindowState other)) {
                return false;
            }
            if (isEmpty() && other.isEmpty()) {
                return true;
            }
            return maxSeen == other.maxSeen && Arrays.equals(words, other.words);
        }

        @Override
        public int hashCode() {
            return isEmpty() ? 0 : 31 * Long.hashCode(maxSeen) + Arrays.hashCode(words);
        }

        @Override
        public String toString() {
            long bits = 0L;
            for (final long w : words) {
                bits += Long.bitCount(w);
            }
            return "ReplayWindowState[maxSeen=" + maxSeen + ", windowSize=" + ((long) words.length << 6)
                    + ", idsRecorded=" + bits + "]";
        }
    }
}
