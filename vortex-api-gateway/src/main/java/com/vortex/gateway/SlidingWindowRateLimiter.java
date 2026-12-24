package com.vortex.gateway;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Thread-safe sliding-window rate limiter mirroring {@code redis/rate_limit.lua}.
 */
public final class SlidingWindowRateLimiter implements RateLimiter {
    public record Decision(boolean allowed, int remaining, int current) {
    }

    private final int maxRequests;
    private final long windowMillis;
    private final Map<String, Deque<Long>> buckets = new ConcurrentHashMap<>();

    public SlidingWindowRateLimiter(final int maxRequests, final long windowMillis) {
        if (maxRequests <= 0 || windowMillis <= 0L) {
            throw new IllegalArgumentException("maxRequests and windowMillis must be positive");
        }
        this.maxRequests = maxRequests;
        this.windowMillis = windowMillis;
    }

    @Override
    public Decision allow(final String key, final long nowMillis) {
        final Deque<Long> q = buckets.computeIfAbsent(key, ignored -> new ArrayDeque<>());
        final long cutoff = nowMillis - windowMillis;
        synchronized (q) {
            while (!q.isEmpty() && q.peekFirst() <= cutoff) {
                q.removeFirst();
            }
            if (q.size() >= maxRequests) {
                return new Decision(false, 0, q.size());
            }
            q.addLast(nowMillis);
            return new Decision(true, maxRequests - q.size(), q.size());
        }
    }
}
