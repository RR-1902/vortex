package com.vortex.matching.book;

import com.vortex.matching.model.PriceLevel;
import org.agrona.collections.Long2ObjectHashMap;

import java.util.Arrays;

/**
 * Zero-allocation, primitive {@code long}-keyed sorted price-level ladder.
 *
 * <p>Three structures, each doing one job:
 * <ul>
 *   <li>Agrona {@link Long2ObjectHashMap}: O(1) price → level lookup, no {@code Long} boxing.</li>
 *   <li>A pre-sized sorted {@code long[]} of rank keys ordered <em>worst → best</em>: binary search finds a new
 *       level's neighbours in O(log L). Best sits at the end, so the common case (a new level near the touch)
 *       shifts only a few slots; a level far from the touch shifts more, via one {@code System.arraycopy}.</li>
 *   <li>An intrusive doubly-linked list on {@link PriceLevel#prevLevel}/{@link PriceLevel#nextLevel}, best → worst,
 *       which matching walks with no iterator allocation.</li>
 * </ul>
 *
 * <p>The previous version found the insertion point by walking the linked list (O(L)); at 50,000 levels a
 * far-from-touch insert cost ~170 µs. See ADR 0010.
 */
public final class PrimitivePriceLadder {
    /** How many levels from the best price the fast path walks before falling back to binary search. */
    private static final int NEAR_TOUCH = 8;

    private final boolean descending;
    private final Long2ObjectHashMap<PriceLevel> byPrice;
    /** Rank keys, ascending = worst → best. Bids rank by price, asks by -price. */
    private long[] keys;
    private int count;
    private PriceLevel best;

    public PrimitivePriceLadder(final boolean descending, final int initialCapacity) {
        this.descending = descending;
        // Pre-size with load factor headroom so steady-state matching never triggers a rehash allocation.
        final int tableSize = Math.max(16, (int) Math.ceil(initialCapacity / 0.60));
        this.byPrice = new Long2ObjectHashMap<>(tableSize, 0.65f);
        this.keys = new long[Math.max(16, initialCapacity)];
    }

    public PriceLevel get(final long price) {
        return byPrice.get(price);
    }

    public PriceLevel best() {
        return best;
    }

    public int size() {
        return count;
    }

    public void insert(final PriceLevel level) {
        final long price = level.price;
        final long key = rank(price);
        byPrice.put(price, level);
        if (count == keys.length) {
            keys = Arrays.copyOf(keys, keys.length * 2); // only past the configured capacity
        }

        // Fast path (the common case): the new level lands within NEAR_TOUCH levels of the best price.
        // Walking the list finds both neighbours and the array slot with no search and no hash lookups.
        PriceLevel better = null;
        PriceLevel worse = best;
        int stepsFromBest = 0;
        while (stepsFromBest < NEAR_TOUCH && worse != null && comesBefore(worse.price, price)) {
            better = worse;
            worse = worse.nextLevel;
            stepsFromBest++;
        }
        final int idx;
        if (worse == null || !comesBefore(worse.price, price)) {
            idx = count - stepsFromBest; // the stepsFromBest better levels occupy the top slots
        } else {
            // Deep in the book: binary search for the slot, then look the neighbours up by price.
            idx = insertionPoint(key);
            worse = idx > 0 ? byPrice.get(price(keys[idx - 1])) : null;
            better = idx < count ? byPrice.get(price(keys[idx])) : null;
        }
        System.arraycopy(keys, idx, keys, idx + 1, count - idx);
        keys[idx] = key;
        count++;

        level.prevLevel = better;
        level.nextLevel = worse;
        if (better != null) {
            better.nextLevel = level;
        } else {
            best = level;
        }
        if (worse != null) {
            worse.prevLevel = level;
        }
    }

    public void remove(final PriceLevel level) {
        byPrice.remove(level.price);
        // Fast path: count steps to the best price via prev links (levels near the touch churn the most).
        int stepsFromBest = 0;
        PriceLevel cur = level.prevLevel;
        while (cur != null && stepsFromBest < NEAR_TOUCH) {
            cur = cur.prevLevel;
            stepsFromBest++;
        }
        final int idx = cur == null
                ? count - 1 - stepsFromBest
                : Arrays.binarySearch(keys, 0, count, rank(level.price));
        if (idx >= 0) {
            System.arraycopy(keys, idx + 1, keys, idx, count - idx - 1);
            count--;
        }
        final PriceLevel prev = level.prevLevel;
        final PriceLevel next = level.nextLevel;
        if (prev != null) {
            prev.nextLevel = next;
        } else {
            best = next;
        }
        if (next != null) {
            next.prevLevel = prev;
        }
        level.prevLevel = null;
        level.nextLevel = null;
    }

    public void clear() {
        byPrice.clear();
        count = 0;
        best = null;
    }

    /** True if price {@code a} is better (closer to the touch) than {@code b} on this side. */
    private boolean comesBefore(final long a, final long b) {
        return descending ? a > b : a < b;
    }

    private long rank(final long price) {
        return descending ? price : -price;
    }

    private long price(final long key) {
        return descending ? key : -key;
    }

    /** First index whose key is greater than {@code key} (keys are unique, and {@code key} is not present). */
    private int insertionPoint(final long key) {
        int lo = 0;
        int hi = count;
        while (lo < hi) {
            final int mid = (lo + hi) >>> 1;
            if (keys[mid] < key) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        return lo;
    }
}
