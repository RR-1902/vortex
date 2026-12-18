package com.vortex.matching.book;

import com.vortex.matching.model.PriceLevel;
import org.agrona.collections.Long2ObjectHashMap;

/**
 * Zero-allocation, primitive {@code long}-keyed sorted price-level ladder.
 *
 * <p>Combines:
 * <ul>
 *   <li>Agrona {@link Long2ObjectHashMap} for O(1) zero-boxing lookup and removal by {@code long price}.</li>
 *   <li>An intrusive sorted doubly-linked list on {@link PriceLevel#prevLevel}/{@link PriceLevel#nextLevel}
 *       ordered best-to-worst (descending for bids, ascending for asks), eliminating {@code TreeMap.Entry},
 *       {@code Long} boxing, and iterator allocations on the matching hot path.</li>
 * </ul>
 */
public final class PrimitivePriceLadder {
    private final boolean descending;
    private final Long2ObjectHashMap<PriceLevel> byPrice;
    private PriceLevel best;

    public PrimitivePriceLadder(final boolean descending, final int initialCapacity) {
        this.descending = descending;
        // Pre-size with load factor headroom so steady-state matching never triggers a rehash allocation.
        final int tableSize = Math.max(16, (int) Math.ceil(initialCapacity / 0.60));
        this.byPrice = new Long2ObjectHashMap<>(tableSize, 0.65f);
    }

    public PriceLevel get(final long price) {
        return byPrice.get(price);
    }

    public PriceLevel best() {
        return best;
    }

    public int size() {
        return byPrice.size();
    }

    public void insert(final PriceLevel level) {
        final long price = level.price;
        byPrice.put(price, level);

        if (best == null) {
            level.prevLevel = null;
            level.nextLevel = null;
            best = level;
            return;
        }

        if (comesBefore(price, best.price)) {
            level.prevLevel = null;
            level.nextLevel = best;
            best.prevLevel = level;
            best = level;
            return;
        }

        PriceLevel cur = best;
        while (cur.nextLevel != null && comesBefore(cur.nextLevel.price, price)) {
            cur = cur.nextLevel;
        }

        final PriceLevel next = cur.nextLevel;
        level.prevLevel = cur;
        level.nextLevel = next;
        cur.nextLevel = level;
        if (next != null) {
            next.prevLevel = level;
        }
    }

    public void remove(final PriceLevel level) {
        byPrice.remove(level.price);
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
        best = null;
    }

    private boolean comesBefore(final long a, final long b) {
        return descending ? a > b : a < b;
    }
}
