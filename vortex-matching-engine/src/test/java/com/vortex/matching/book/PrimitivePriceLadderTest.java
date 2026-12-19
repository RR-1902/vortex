package com.vortex.matching.book;

import com.vortex.matching.model.PriceLevel;
import com.vortex.matching.model.Side;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

/**
 * Property test: random inserts and removes must leave the ladder in exactly the order a TreeMap
 * (the trusted reference) gives, walking both forwards from best and backwards from worst.
 */
class PrimitivePriceLadderTest {

    @Test
    void bidsStayDescendingAndAsksAscendingUnderRandomChurn() {
        for (final boolean descending : new boolean[]{true, false}) {
            final Random rnd = new Random(descending ? 7 : 11);
            final PrimitivePriceLadder ladder = new PrimitivePriceLadder(descending, 4_096);
            final TreeMap<Long, PriceLevel> reference = new TreeMap<>();

            for (int step = 0; step < 20_000; step++) {
                final long price = 1 + rnd.nextInt(3_000);
                if (reference.containsKey(price) && rnd.nextInt(100) < 45) {
                    final PriceLevel level = reference.remove(price);
                    ladder.remove(level);
                } else if (!reference.containsKey(price) && reference.size() < 4_096) {
                    final PriceLevel level = new PriceLevel();
                    level.init(descending ? Side.BUY : Side.SELL, price);
                    ladder.insert(level);
                    reference.put(price, level);
                }
                if (step % 997 == 0) {
                    assertMatches(ladder, reference, descending);
                }
            }
            assertMatches(ladder, reference, descending);

            // Drain completely: the ladder must end empty and reusable.
            for (final PriceLevel level : new ArrayList<>(reference.values())) {
                ladder.remove(level);
            }
            assertNull(ladder.best());
            assertEquals(0, ladder.size());
        }
    }

    private static void assertMatches(final PrimitivePriceLadder ladder, final TreeMap<Long, PriceLevel> reference,
                                      final boolean descending) {
        final List<Long> expected = new ArrayList<>(reference.keySet());
        if (descending) {
            Collections.reverse(expected);
        }
        final List<Long> forward = new ArrayList<>();
        PriceLevel last = null;
        for (PriceLevel l = ladder.best(); l != null; l = l.nextLevel) {
            forward.add(l.price);
            last = l;
        }
        assertEquals(expected, forward, "walk from best");
        assertEquals(reference.size(), ladder.size());

        final List<Long> backward = new ArrayList<>();
        for (PriceLevel l = last; l != null; l = l.prevLevel) {
            backward.add(l.price);
        }
        Collections.reverse(backward);
        assertEquals(expected, backward, "walk back from worst (prev links)");
        for (final var e : reference.entrySet()) {
            assertSame(e.getValue(), ladder.get(e.getKey()));
        }
    }
}
