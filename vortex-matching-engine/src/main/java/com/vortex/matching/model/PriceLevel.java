package com.vortex.matching.model;

/**
 * Pre-allocated FIFO queue representing all resting orders at a single price tick.
 * Append and unlink operations run in strict O(1) time with zero allocations.
 */
public final class PriceLevel {
    public Side side;
    public long price;
    public OrderNode head;
    public OrderNode tail;
    public long totalQty;
    public int orderCount;

    // Intrusive doubly-linked pointers for sorted PrimitivePriceLadder traversal (best -> worst).
    public PriceLevel prevLevel;
    public PriceLevel nextLevel;

    public void init(final Side side, final long price) {
        this.side = side;
        this.price = price;
        this.head = null;
        this.tail = null;
        this.totalQty = 0L;
        this.orderCount = 0;
        this.prevLevel = null;
        this.nextLevel = null;
    }

    public void append(final OrderNode node) {
        node.prev = this.tail;
        node.next = null;
        node.level = this;
        if (this.tail != null) {
            this.tail.next = node;
        } else {
            this.head = node;
        }
        this.tail = node;
        this.totalQty += node.remainingQty;
        this.orderCount++;
    }

    public void remove(final OrderNode node) {
        final OrderNode prev = node.prev;
        final OrderNode next = node.next;
        if (prev != null) {
            prev.next = next;
        } else {
            this.head = next;
        }
        if (next != null) {
            next.prev = prev;
        } else {
            this.tail = prev;
        }
        node.prev = null;
        node.next = null;
        node.level = null;
        this.totalQty -= node.remainingQty;
        this.orderCount--;
    }

    public void decreaseTotalQty(final long fillQty) {
        this.totalQty -= fillQty;
    }

    public boolean isEmpty() {
        return this.orderCount == 0;
    }

    public void reset() {
        this.side = null;
        this.price = 0L;
        this.head = null;
        this.tail = null;
        this.totalQty = 0L;
        this.orderCount = 0;
        this.prevLevel = null;
        this.nextLevel = null;
    }
}
