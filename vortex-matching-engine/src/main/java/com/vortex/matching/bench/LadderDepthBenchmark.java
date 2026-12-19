package com.vortex.matching.bench;

import com.vortex.matching.book.PrimitivePriceLadder;
import com.vortex.matching.model.PriceLevel;
import com.vortex.matching.model.Side;

/**
 * How does inserting a new price level scale with book depth?
 *
 * <p>Builds an ask ladder with {@code depth} levels (prices 1..depth), then repeatedly inserts and removes
 * one level right behind the best price, one in the middle and one at the far end, reporting the average
 * cost of an insert+remove pair. A linear-walk ladder grows with depth; a binary-search ladder should stay flat-ish.
 */
public final class LadderDepthBenchmark {
    private LadderDepthBenchmark() {
    }

    public static void main(final String[] args) {
        final int[] depths = {100, 1_000, 10_000, 50_000};
        final int ops = 200_000;
        // warm-up so the JIT compiles the hot methods before we measure
        for (int w = 0; w < 3; w++) {
            run(10_000, ops);
        }
        System.out.println("=== Price-ladder insert+remove cost vs book depth ===");
        for (final int depth : depths) {
            final double[] r = run(depth, ops);
            System.out.printf("  depth %,7d levels: near-touch %,7.1f ns | middle %,9.1f ns | far end %,9.1f ns%n",
                    depth, r[2], r[1], r[0]);
        }
    }

    private static double[] run(final int depth, final int ops) {
        final PrimitivePriceLadder ladder = new PrimitivePriceLadder(false, depth + 2);
        for (int p = 1; p <= depth; p++) {
            final PriceLevel level = new PriceLevel();
            level.init(Side.SELL, p * 2L); // even prices, so odd prices are free slots
            ladder.insert(level);
        }
        final PriceLevel probe = new PriceLevel();

        long start = System.nanoTime();
        for (int i = 0; i < ops; i++) {
            probe.init(Side.SELL, depth * 2L + 1); // worse than every resting level
            ladder.insert(probe);
            ladder.remove(probe);
        }
        final double worst = (System.nanoTime() - start) / (double) ops;

        start = System.nanoTime();
        for (int i = 0; i < ops; i++) {
            probe.init(Side.SELL, depth + 1L); // odd => free slot in the middle of the book
            ladder.insert(probe);
            ladder.remove(probe);
        }
        final double middle = (System.nanoTime() - start) / (double) ops;

        start = System.nanoTime();
        for (int i = 0; i < ops; i++) {
            probe.init(Side.SELL, 3L); // free slot right behind the best ask (2): the common case
            ladder.insert(probe);
            ladder.remove(probe);
        }
        final double nearTouch = (System.nanoTime() - start) / (double) ops;
        return new double[]{worst, middle, nearTouch};
    }
}
