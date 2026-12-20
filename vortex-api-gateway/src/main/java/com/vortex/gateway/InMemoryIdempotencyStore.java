package com.vortex.gateway;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * In-process mirror of the Redis idempotency scripts ({@code idempotency.lua}, {@code idempotency_complete.lua},
 * {@code idempotency_stale.lua}). Expired entries are removed when they are next touched or swept.
 */
public final class InMemoryIdempotencyStore implements IdempotencyStore {
    private static final long COMPLETED = -1L;

    /** {@code pendingSinceMillis} is {@link #COMPLETED} once the response is stored. */
    private record Entry(String payload, long expiresAtMillis, long pendingSinceMillis) {
    }

    private final ConcurrentHashMap<String, Entry> entries = new ConcurrentHashMap<>();

    @Override
    public Optional<String> lookup(final String key, final long nowMillis) {
        final Entry e = entries.get(key);
        return e == null || nowMillis >= e.expiresAtMillis() ? Optional.empty() : Optional.of(e.payload());
    }

    @Override
    public ClaimResult claim(final String key, final String intentPayload, final Duration intentTtl,
                             final long nowMillis) {
        final boolean[] claimed = {false};
        final Entry entry = entries.compute(key, (k, cur) -> {
            if (cur == null || nowMillis >= cur.expiresAtMillis()) {
                claimed[0] = true;
                return new Entry(intentPayload, nowMillis + intentTtl.toMillis(), nowMillis);
            }
            return cur;
        });
        return new ClaimResult(claimed[0], entry.payload());
    }

    @Override
    public void complete(final String key, final String responsePayload, final Duration responseTtl,
                         final long nowMillis) {
        entries.put(key, new Entry(responsePayload, nowMillis + responseTtl.toMillis(), COMPLETED));
    }

    @Override
    public List<PendingIntent> stalePending(final long notAfterMillis, final long nowMillis, final int limit) {
        entries.values().removeIf(e -> nowMillis >= e.expiresAtMillis());
        final List<Map.Entry<String, Entry>> stale = new ArrayList<>();
        for (final Map.Entry<String, Entry> e : entries.entrySet()) {
            final long since = e.getValue().pendingSinceMillis();
            if (since != COMPLETED && since <= notAfterMillis) {
                stale.add(Map.entry(e.getKey(), e.getValue()));
            }
        }
        stale.sort(Comparator.comparingLong(e -> e.getValue().pendingSinceMillis()));
        final List<PendingIntent> out = new ArrayList<>();
        for (final Map.Entry<String, Entry> e : stale) {
            if (out.size() >= limit) {
                break;
            }
            // Re-stamp only if it is still the same pending entry (it may have completed since the scan).
            final Entry snapshot = e.getValue();
            final Entry now = entries.computeIfPresent(e.getKey(), (k, cur) -> cur.equals(snapshot)
                    ? new Entry(cur.payload(), cur.expiresAtMillis(), nowMillis)
                    : cur);
            if (now != null && now.pendingSinceMillis() == nowMillis && now.payload().equals(snapshot.payload())) {
                out.add(new PendingIntent(e.getKey(), snapshot.payload()));
            }
        }
        return out;
    }
}
