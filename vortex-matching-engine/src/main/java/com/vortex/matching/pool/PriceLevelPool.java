package com.vortex.matching.pool;

import com.vortex.matching.model.PriceLevel;

/**
 * Fixed-capacity, array-backed object pool for {@link PriceLevel} instances.
 * Avoids heap allocations when price levels are created and exhausted.
 */
public final class PriceLevelPool {
    private final PriceLevel[] stack;
    private final int capacity;
    private int top;

    public PriceLevelPool(final int capacity) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("capacity must be positive: " + capacity);
        }
        this.capacity = capacity;
        this.stack = new PriceLevel[capacity];
        for (int i = 0; i < capacity; i++) {
            this.stack[i] = new PriceLevel();
        }
        this.top = capacity;
    }

    public boolean hasAvailable() {
        return top > 0;
    }

    public PriceLevel acquire() {
        if (top == 0) {
            return null;
        }
        final PriceLevel level = stack[--top];
        stack[top] = null;
        return level;
    }

    public void release(final PriceLevel level) {
        if (level == null) {
            return;
        }
        level.reset();
        if (top >= capacity) {
            throw new IllegalStateException("PriceLevelPool overflow (double release detected)");
        }
        stack[top++] = level;
    }

    public int available() {
        return top;
    }

    public int capacity() {
        return capacity;
    }

    public int inUse() {
        return capacity - top;
    }
}
