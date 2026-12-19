package com.vortex.gateway;

import java.time.Duration;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Atomic idempotency store mirroring {@code redis/idempotency.lua} ({@code SET key val NX EX ttl}).
 */
public final class InMemoryIdempotencyStore implements IdempotencyStore {
    public record ClaimResult(boolean claimed, String payload) {
    }

    private record Entry(String payload, long expiresAtMillis) {
    }

    private final ConcurrentHashMap<String, Entry> entries = new ConcurrentHashMap<>();

    @Override
    public ClaimResult claim(final String key, final String initialPayload, final Duration ttl, final long nowMillis) {
        final long expiresAt = nowMillis + ttl.toMillis();
        final Entry[] existing = {null};
        final boolean[] claimed = {false};

        entries.compute(key, (k, cur) -> {
            if (cur == null || nowMillis >= cur.expiresAtMillis()) {
                claimed[0] = true;
                return new Entry(initialPayload, expiresAt);
            }
            existing[0] = cur;
            return cur;
        });

        return claimed[0]
                ? new ClaimResult(true, initialPayload)
                : new ClaimResult(false, existing[0].payload());
    }

    @Override
    public void storeResponse(final String key, final String responsePayload, final Duration ttl, final long nowMillis) {
        entries.put(key, new Entry(responsePayload, nowMillis + ttl.toMillis()));
    }

    @Override
    public void release(final String key) {
        entries.remove(key);
    }
}
