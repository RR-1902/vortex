package com.vortex.gateway;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Process-local allocator for the single-node runtime and tests. Ids restart after a process restart, so it
 * must only be paired with stores that restart with it (the in-memory hold store and ledger).
 */
public final class InMemoryOrderIdAllocator implements OrderIdAllocator {
    private final AtomicLong last;

    public InMemoryOrderIdAllocator() {
        this(0L);
    }

    /** @param lastIssued the first id returned is {@code lastIssued + 1} */
    public InMemoryOrderIdAllocator(final long lastIssued) {
        if (lastIssued < 0L) {
            throw new IllegalArgumentException("lastIssued must not be negative: " + lastIssued);
        }
        this.last = new AtomicLong(lastIssued);
    }

    @Override
    public long next() {
        return last.incrementAndGet();
    }
}
