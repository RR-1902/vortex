package com.vortex.gateway;

/**
 * Order ids from one Redis counter ({@code INCR vortex:order-seq}), shared by every gateway instance.
 * {@code INCR} is atomic, so ids are unique and increase in allocation order. The counter must survive for as
 * long as holds and ledger entries do: run Redis with AOF persistence, and never reset the key.
 */
public final class RedisOrderIdAllocator implements OrderIdAllocator {
    private final RedisPerimeterClient redis;

    public RedisOrderIdAllocator(final RedisPerimeterClient redis) {
        this.redis = redis;
    }

    @Override
    public long next() {
        return redis.nextOrderId();
    }
}
