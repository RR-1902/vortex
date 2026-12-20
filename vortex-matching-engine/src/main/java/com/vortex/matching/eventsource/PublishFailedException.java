package com.vortex.matching.eventsource;

/**
 * An outbound event was not durably written. The engine must stop without saving a snapshot or committing its
 * input offset: after a restart it replays from the last snapshot and publishes the same events again under the
 * same deterministic ids (ADR 0012).
 */
public final class PublishFailedException extends RuntimeException {
    public PublishFailedException(final String message, final Throwable cause) {
        super(message, cause);
    }
}
