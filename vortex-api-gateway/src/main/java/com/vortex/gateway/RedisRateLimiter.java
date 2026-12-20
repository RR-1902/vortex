package com.vortex.gateway;

/**
 * Shared sliding-window limiter backed by {@code redis/rate_limit.lua}: every gateway instance pointing at the
 * same Redis counts against the same window. The window is measured with the caller's clock ({@code nowMillis}),
 * so gateway clocks should be NTP-synchronised; skew shifts the window by the skew, it does not disable it.
 */
public final class RedisRateLimiter implements RateLimiter {
    private final RedisPerimeterClient redis;
    private final int maxRequests;
    private final long windowMillis;

    public RedisRateLimiter(final RedisPerimeterClient redis, final int maxRequests, final long windowMillis) {
        if (maxRequests <= 0 || windowMillis <= 0L) {
            throw new IllegalArgumentException("maxRequests and windowMillis must be positive");
        }
        this.redis = redis;
        this.maxRequests = maxRequests;
        this.windowMillis = windowMillis;
    }

    @Override
    public SlidingWindowRateLimiter.Decision allow(final String key, final long nowMillis) {
        return redis.allowRequest("rl:" + key, nowMillis, windowMillis, maxRequests);
    }
}
