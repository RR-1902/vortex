package com.vortex.gateway;

/**
 * Sliding-window request limiter. {@link SlidingWindowRateLimiter} counts inside one process;
 * {@link RedisRateLimiter} counts in Redis, so the limit holds across every gateway instance.
 */
public interface RateLimiter {
    SlidingWindowRateLimiter.Decision allow(String key, long nowMillis);
}
