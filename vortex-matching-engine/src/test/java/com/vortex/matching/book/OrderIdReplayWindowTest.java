package com.vortex.matching.book;

import com.vortex.matching.book.OrderIdReplayWindow.Verdict;
import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.Set;
import java.util.SplittableRandom;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class OrderIdReplayWindowTest {

    @Test
    void freshThenDuplicateThenStaleAsTheWindowSlides() {
        final OrderIdReplayWindow w = new OrderIdReplayWindow(64);
        assertEquals(Verdict.FRESH, w.check(5));
        w.record(5);
        assertEquals(Verdict.DUPLICATE, w.check(5));
        assertEquals(5, w.maxSeen());

        // 3 arrives late but inside the window: accepted once, then a duplicate.
        assertEquals(Verdict.FRESH, w.check(3));
        w.record(3);
        assertEquals(Verdict.DUPLICATE, w.check(3));
        assertEquals(5, w.maxSeen());

        // Window is (max - 64, max]. With max = 68 it covers 5..68: 5 is still remembered, 4 is not.
        w.record(68);
        assertEquals(Verdict.DUPLICATE, w.check(5));
        assertEquals(Verdict.STALE, w.check(4));
        assertEquals(Verdict.STALE, w.check(3));
        assertEquals(Verdict.FRESH, w.check(6));

        // One more step and 5 leaves; its slot (5 & 63) now belongs to 69 and must have been cleared for it.
        w.record(69);
        assertEquals(Verdict.STALE, w.check(5));
        assertEquals(Verdict.DUPLICATE, w.check(69));
        assertEquals(Verdict.FRESH, w.check(70));
    }

    @Test
    void slidingForwardClearsTheSlotsOfIdsThatLeftTheWindow() {
        final OrderIdReplayWindow w = new OrderIdReplayWindow(64);
        for (long id = 1; id <= 64; id++) {
            w.record(id);
        }
        // Jump by 10: ids 65..74 reuse the slots of 1..10. 65..73 were never recorded and must read FRESH.
        w.record(74);
        for (long id = 65; id <= 73; id++) {
            assertEquals(Verdict.FRESH, w.check(id), "id " + id);
        }
        for (long id = 11; id <= 64; id++) {
            assertEquals(Verdict.DUPLICATE, w.check(id), "id " + id);
        }
        // A jump of a whole window or more forgets everything.
        w.record(74 + 64);
        for (long id = 75; id < 74 + 64; id++) {
            assertEquals(Verdict.FRESH, w.check(id), "id " + id);
        }
        assertEquals(Verdict.STALE, w.check(74));
    }

    @Test
    void agreesWithANaiveModelOnRandomSequences() {
        for (final int size : new int[]{64, 128, 1024}) {
            for (long seed = 1; seed <= 40; seed++) {
                final SplittableRandom rng = new SplittableRandom(seed * 31 + size);
                final OrderIdReplayWindow w = new OrderIdReplayWindow(size);
                final Set<Long> recorded = new HashSet<>();
                long max = 0L;
                for (int step = 0; step < 5_000; step++) {
                    final long id = nextId(rng, max, size);
                    final Verdict expected;
                    if (id > max) {
                        expected = Verdict.FRESH;
                    } else if (max - id >= size) {
                        expected = Verdict.STALE;
                    } else {
                        expected = recorded.contains(id) ? Verdict.DUPLICATE : Verdict.FRESH;
                    }
                    final Verdict actual = w.check(id);
                    if (expected != actual) {
                        assertEquals(expected, actual,
                                "size " + size + " seed " + seed + " step " + step + " id " + id + " max " + max);
                    }
                    if (actual == Verdict.FRESH || rng.nextInt(8) == 0) { // sometimes re-record: must be harmless
                        w.record(id);
                        if (id > max || max - id < size) {
                            recorded.add(id);
                            max = Math.max(max, id);
                        }
                    }
                    assertEquals(max, w.maxSeen());
                }
            }
        }
    }

    /** Mostly the next few ids, with out-of-order ids, duplicates, stale ids and jumps of up to several windows. */
    private static long nextId(final SplittableRandom rng, final long max, final int size) {
        final int kind = rng.nextInt(100);
        if (kind < 45) {
            return max + 1 + rng.nextInt(3);                          // next id, small gaps
        } else if (kind < 75) {
            return Math.max(1L, max - rng.nextInt(size));             // inside the window: late or duplicate
        } else if (kind < 85) {
            return Math.max(1L, max - size - rng.nextInt(2 * size));  // around and beyond the stale boundary
        } else if (kind < 95) {
            return max + 1 + rng.nextInt(size);                       // jump within one window
        } else {
            return max + size - 2 + rng.nextInt(3 * size);            // jump around or past a whole window
        }
    }

    @Test
    void handlesIdsUpToLongMaxValueWithoutOverflow() {
        final OrderIdReplayWindow w = new OrderIdReplayWindow(64);
        w.record(Long.MAX_VALUE - 70);
        w.record(Long.MAX_VALUE - 3);   // jump >= window from a huge base
        w.record(Long.MAX_VALUE - 1);
        w.record(Long.MAX_VALUE);       // slide to the very last id
        assertEquals(Long.MAX_VALUE, w.maxSeen());
        assertEquals(Verdict.DUPLICATE, w.check(Long.MAX_VALUE));
        assertEquals(Verdict.DUPLICATE, w.check(Long.MAX_VALUE - 1));
        assertEquals(Verdict.FRESH, w.check(Long.MAX_VALUE - 2));
        assertEquals(Verdict.DUPLICATE, w.check(Long.MAX_VALUE - 3));
        assertEquals(Verdict.FRESH, w.check(Long.MAX_VALUE - 63));
        assertEquals(Verdict.STALE, w.check(Long.MAX_VALUE - 64));
        assertEquals(Verdict.STALE, w.check(Long.MAX_VALUE - 70));
        assertEquals(Verdict.STALE, w.check(1));

        final OrderIdReplayWindow fromZero = new OrderIdReplayWindow(64);
        fromZero.record(Long.MAX_VALUE); // jump of Long.MAX_VALUE from the empty state
        assertEquals(Verdict.DUPLICATE, fromZero.check(Long.MAX_VALUE));
        assertEquals(Verdict.FRESH, fromZero.check(Long.MAX_VALUE - 1));
    }

    @Test
    void exportedStateRestoresAnIdenticalWindow() {
        final OrderIdReplayWindow w = new OrderIdReplayWindow(128);
        final SplittableRandom rng = new SplittableRandom(7);
        long id = 0;
        for (int i = 0; i < 1_000; i++) {
            id += 1 + rng.nextInt(3);
            w.record(id);
        }
        final long[] words = w.copyWords();
        final OrderIdReplayWindow copy = new OrderIdReplayWindow(128);
        copy.restore(w.maxSeen(), words);
        words[0] = ~words[0]; // the copy must not share the caller's array

        assertEquals(w.maxSeen(), copy.maxSeen());
        assertArrayEquals(w.copyWords(), copy.copyWords());
        for (long probe = Math.max(1, id - 300); probe <= id + 5; probe++) {
            assertEquals(w.check(probe), copy.check(probe), "id " + probe);
        }

        copy.reset();
        assertEquals(0L, copy.maxSeen());
        assertEquals(Verdict.FRESH, copy.check(id));
    }

    @Test
    void rejectsBadSizesBadIdsAndMismatchedState() {
        assertThrows(IllegalArgumentException.class, () -> new OrderIdReplayWindow(100));
        assertThrows(IllegalArgumentException.class, () -> new OrderIdReplayWindow(32));
        assertThrows(IllegalArgumentException.class, () -> new OrderIdReplayWindow(0));
        final OrderIdReplayWindow w = new OrderIdReplayWindow(64);
        assertThrows(IllegalArgumentException.class, () -> w.check(0));
        assertThrows(IllegalArgumentException.class, () -> w.record(-1));
        assertThrows(IllegalArgumentException.class, () -> w.restore(10, new long[2]));
        assertEquals(OrderIdReplayWindow.DEFAULT_WINDOW_SIZE, new OrderIdReplayWindow().windowSize());
    }
}
