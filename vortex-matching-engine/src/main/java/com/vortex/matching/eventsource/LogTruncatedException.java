package com.vortex.matching.eventsource;

/**
 * The input log no longer contains the first offset the engine must replay (retention or an explicit delete
 * removed it). Replaying from the earliest remaining record would silently build a different book, so the
 * engine refuses to start (ADR 0012).
 */
public final class LogTruncatedException extends RuntimeException {
    public LogTruncatedException(final String message) {
        super(message);
    }
}
