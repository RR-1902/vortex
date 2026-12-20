package com.vortex.matching.eventsource;

/**
 * The snapshot says processing reached an offset the input log does not have yet: the engine is pointed at the
 * wrong topic or cluster, or the log was lost and recreated. Refusing to start is the only safe answer (ADR 0012).
 */
public final class SnapshotAheadOfLogException extends RuntimeException {
    public SnapshotAheadOfLogException(final String message) {
        super(message);
    }
}
