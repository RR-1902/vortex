package com.vortex.matching.book;

import java.util.Arrays;

/**
 * Sliding bitmap over order ids: answers "has this id been consumed before?" exactly, forever, in fixed memory.
 * Same idea as the IPsec anti-replay window (RFC 4303 §3.4.3), sized for order ids instead of packet numbers.
 *
 * <p>State is the highest id seen ({@code maxSeen}, 0 = nothing yet) and one bit per id in
 * {@code (maxSeen - W, maxSeen]}; the bit for an id lives in slot {@code id & (W - 1)}. Ids above {@code maxSeen}
 * are new by definition; ids inside the window are looked up; ids at or below {@code maxSeen - W} can no longer
 * be told apart from ones already seen, so they are reported {@link Verdict#STALE} and must be refused.
 *
 * <p>This relies on the gateway allocating order ids from one monotonic counter and never reusing them
 * (ADR 0011). Single-threaded, no allocation after construction. Ids must be positive.
 */
public final class OrderIdReplayWindow {
    /** Default window: the last 1,048,576 ids, 128 KiB of bitmap. */
    public static final int DEFAULT_WINDOW_SIZE = 1 << 20;

    public enum Verdict {
        /** Never recorded: safe to process. */
        FRESH,
        /** Recorded before: a second copy of a command that was already consumed. */
        DUPLICATE,
        /** {@code W} or more ids behind the newest: too old to tell, refuse. */
        STALE
    }

    private final int windowSize;
    private final long slotMask;
    private final long[] words;
    private long maxSeen;

    public OrderIdReplayWindow() {
        this(DEFAULT_WINDOW_SIZE);
    }

    /** @param windowSize number of ids covered; a power of two, at least 64 */
    public OrderIdReplayWindow(final int windowSize) {
        if (windowSize < Long.SIZE || Integer.bitCount(windowSize) != 1) {
            throw new IllegalArgumentException("windowSize must be a power of two >= 64, got " + windowSize);
        }
        this.windowSize = windowSize;
        this.slotMask = windowSize - 1L;
        this.words = new long[windowSize >>> 6];
    }

    public Verdict check(final long id) {
        requirePositive(id);
        if (id > maxSeen) {
            return Verdict.FRESH;
        }
        if (maxSeen - id >= windowSize) { // both in [1, Long.MAX_VALUE] and id <= maxSeen: cannot overflow
            return Verdict.STALE;
        }
        return isSet(id & slotMask) ? Verdict.DUPLICATE : Verdict.FRESH;
    }

    /**
     * Marks {@code id} as consumed, sliding the window forward if it is the new maximum. Recording a
     * {@link Verdict#STALE} id does nothing: its slot now belongs to a newer id.
     */
    public void record(final long id) {
        requirePositive(id);
        if (id > maxSeen) {
            // The slots of (maxSeen, id] still hold the bits of ids that just left the window: clear them.
            final long jump = id - maxSeen; // maxSeen >= 0 and id <= Long.MAX_VALUE: cannot overflow
            // jump == 1 (ids arriving in order, the usual case) needs no clearing: the one slot is set below.
            if (jump >= windowSize) {
                Arrays.fill(words, 0L);
            } else if (jump > 1L) {
                final int from = (int) ((maxSeen + 1L) & slotMask); // maxSeen < id, so +1 cannot overflow
                final int to = from + (int) jump; // exclusive, may run past the end and wrap
                if (to <= windowSize) {
                    clearSlots(from, to);
                } else {
                    clearSlots(from, windowSize);
                    clearSlots(0, to - windowSize);
                }
            }
            maxSeen = id;
        } else if (maxSeen - id >= windowSize) {
            return;
        }
        final long slot = id & slotMask;
        words[(int) (slot >>> 6)] |= 1L << slot;
    }

    public int windowSize() {
        return windowSize;
    }

    /** Highest id recorded so far; 0 if none. */
    public long maxSeen() {
        return maxSeen;
    }

    /** A copy of the bitmap, for snapshots. Allocates: never call it on the matching path. */
    public long[] copyWords() {
        return words.clone();
    }

    /** Replaces the whole state with one exported by {@link #maxSeen()} and {@link #copyWords()}. */
    public void restore(final long restoredMaxSeen, final long[] restoredWords) {
        if (restoredMaxSeen < 0L) {
            throw new IllegalArgumentException("maxSeen must not be negative, got " + restoredMaxSeen);
        }
        if (restoredWords.length != words.length) {
            throw new IllegalArgumentException("Replay window size mismatch: this window covers " + windowSize
                    + " ids, the saved state covers " + ((long) restoredWords.length << 6));
        }
        System.arraycopy(restoredWords, 0, words, 0, words.length);
        this.maxSeen = restoredMaxSeen;
    }

    public void reset() {
        Arrays.fill(words, 0L);
        maxSeen = 0L;
    }

    private boolean isSet(final long slot) {
        return (words[(int) (slot >>> 6)] & (1L << slot)) != 0L;
    }

    /** Clears slots {@code [from, to)}, {@code 0 <= from < to <= windowSize}, a word at a time. */
    private void clearSlots(final int from, final int to) {
        final int firstWord = from >>> 6;
        final int lastWord = (to - 1) >>> 6;
        final long keepBelow = (1L << from) - 1L;          // bits under `from` in the first word (shift is mod 64)
        final long keepAbove = (to & 63) == 0 ? 0L : -1L << to; // bits at or over `to` in the last word
        if (firstWord == lastWord) {
            words[firstWord] &= keepBelow | keepAbove;
            return;
        }
        words[firstWord] &= keepBelow;
        for (int w = firstWord + 1; w < lastWord; w++) {
            words[w] = 0L;
        }
        words[lastWord] &= keepAbove;
    }

    private static void requirePositive(final long id) {
        if (id <= 0L) {
            throw new IllegalArgumentException("order id must be positive, got " + id);
        }
    }
}
