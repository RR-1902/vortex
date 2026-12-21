package com.vortex.gateway;

import java.time.Duration;
import java.util.List;
import java.util.Optional;

/**
 * Per-request state for mutating endpoints, keyed by the client's Idempotency-Key. A key is always in one of
 * two states, and never claimed without a payload that says how to finish the request:
 * <ul>
 *   <li><b>pending</b>: holds the write-ahead intent (the exact command to execute). Anyone may resume it.</li>
 *   <li><b>completed</b>: holds the final response, replayed to every later request with the same key.</li>
 * </ul>
 * There is deliberately no way to release a key: a request whose outcome is unknown is resumed, not forgotten
 * by a caller's decision. A key does expire, though: a pending one at its intent TTL, a completed one at its
 * response TTL. A pending key that expires before anyone finished it can no longer be resumed (see
 * {@link ApiGatewayPipeline} for what that leaves behind and what bounds it).
 * Implemented in memory (single gateway) and in Redis (shared by many gateways).
 */
public interface IdempotencyStore {
    /** {@code claimed}: this call created the key. Otherwise {@code payload} is what the key already holds. */
    record ClaimResult(boolean claimed, String payload) {
    }

    record PendingIntent(String key, String payload) {
    }

    /**
     * What the key holds right now (an intent or a response), without creating or changing anything. The
     * pipeline asks this first so that a request whose key already exists (every retry, every replay) does not
     * take a new order id only to throw it away. It is a hint, not a decision: {@link #claim} still decides.
     */
    Optional<String> lookup(String key, long nowMillis);

    /** Atomically creates the key in the pending state with {@code intentPayload}, or returns what it holds. */
    ClaimResult claim(String key, String intentPayload, Duration intentTtl, long nowMillis);

    /** Moves the key to the completed state with the response to replay. Safe to call more than once. */
    void complete(String key, String responsePayload, Duration responseTtl, long nowMillis);

    /**
     * {@link #complete}, without the caller waiting for the store to confirm it (ADR 0020). Nothing depends on the
     * response being stored before the client hears it: until it is, the key still holds the intent, and a retry
     * or the recovery sweeper resuming that intent arrives at the same response (the reserve decides once per order
     * id, the engine drops a second copy of the command). That is also why a failed {@link #complete} has always
     * been ignored. A store may therefore send it and return; this default waits.
     */
    default void completeWithoutWaiting(final String key, final String responsePayload, final Duration responseTtl,
                                        final long nowMillis) {
        complete(key, responsePayload, responseTtl, nowMillis);
    }

    /**
     * Up to {@code limit} pending intents claimed (or last returned by this method) at or before
     * {@code notAfterMillis}, oldest first. Each returned intent is re-stamped with {@code nowMillis}, so it is
     * not handed out again until it has been stale for a full threshold once more: one stuck intent cannot
     * starve the rest, and several recovery workers do not all take the same batch.
     */
    List<PendingIntent> stalePending(long notAfterMillis, long nowMillis, int limit);
}
