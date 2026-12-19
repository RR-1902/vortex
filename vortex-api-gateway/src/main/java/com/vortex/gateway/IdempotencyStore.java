package com.vortex.gateway;

import java.time.Duration;

/**
 * Per-request idempotency for mutating endpoints: the first request with a key claims it, later ones replay
 * the stored response. Implemented in memory (single gateway) and in Redis (shared by many gateways).
 */
public interface IdempotencyStore {

    InMemoryIdempotencyStore.ClaimResult claim(String key, String initialPayload, Duration ttl, long nowMillis);

    void storeResponse(String key, String responsePayload, Duration ttl, long nowMillis);

    /** Forgets a claim so the same key can be retried, e.g. when the order log could not be reached. */
    void release(String key);
}
