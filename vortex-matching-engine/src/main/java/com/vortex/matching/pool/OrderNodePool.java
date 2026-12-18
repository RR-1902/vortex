package com.vortex.matching.pool;

import com.vortex.matching.model.OrderNode;

/**
 * Fixed-capacity, array-backed object pool for {@link OrderNode} instances.
 * Avoids heap allocations on the single-threaded matching hot path.
 */
public final class OrderNodePool {
    private final OrderNode[] stack;
    private final int capacity;
    private int top;

    public OrderNodePool(final int capacity) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("capacity must be positive: " + capacity);
        }
        this.capacity = capacity;
        this.stack = new OrderNode[capacity];
        for (int i = 0; i < capacity; i++) {
            this.stack[i] = new OrderNode();
        }
        this.top = capacity;
    }

    public boolean hasAvailable() {
        return top > 0;
    }

    public OrderNode acquire() {
        if (top == 0) {
            return null;
        }
        final OrderNode node = stack[--top];
        stack[top] = null;
        return node;
    }

    public void release(final OrderNode node) {
        if (node == null) {
            return;
        }
        node.reset();
        if (top >= capacity) {
            throw new IllegalStateException("OrderNodePool overflow (double release detected)");
        }
        stack[top++] = node;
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
