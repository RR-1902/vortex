package com.vortex.matching.bench;

import com.vortex.matching.book.OrderBook;
import com.vortex.matching.engine.NoOpEventListener;
import com.vortex.matching.model.OrderBookSnapshot;
import com.vortex.matching.model.OrderCommand;
import com.vortex.matching.model.OrderType;
import com.vortex.matching.model.Side;
import com.vortex.matching.model.StpMode;
import com.vortex.matching.model.TimeInForce;

import java.util.Arrays;

/**
 * How long does {@link OrderBook#restoreFrom} take as the book gets deeper?
 *
 * <p>Builds a book with {@code depth} bid levels and {@code depth} ask levels (one order each), snapshots it and
 * times restoring that snapshot into a fresh book. Restore is the first thing a restarted engine does, so its
 * cost is part of recovery time.
 */
public final class RestoreDepthBenchmark {
    private RestoreDepthBenchmark() {
    }

    public static void main(final String[] args) {
        final int[] depths = {1_000, 10_000, 50_000};
        for (int w = 0; w < 5; w++) {
            run(10_000); // warm-up so the JIT compiles the hot methods before we measure
        }
        System.out.println("=== OrderBook.restoreFrom cost vs book depth (median of 5) ===");
        for (final int depth : depths) {
            final double[] ms = new double[5];
            for (int i = 0; i < ms.length; i++) {
                ms[i] = run(depth);
            }
            Arrays.sort(ms);
            System.out.printf("  %,7d levels per side (%,7d orders): %,9.2f ms (min %,.2f, max %,.2f)%n",
                    depth, 2 * depth, ms[2], ms[0], ms[4]);
        }
    }

    private static double run(final int depth) {
        final OrderBook source = new OrderBook(1, new NoOpEventListener(), 2 * depth + 16, 2 * depth + 16);
        final OrderCommand cmd = new OrderCommand();
        long id = 1L;
        // Build from the far end towards the touch: every new level is the new best, the ladder's cheap case.
        for (int i = depth - 1; i >= 0; i--) {
            cmd.setNewOrder(1, id, 10L, Side.BUY, OrderType.LIMIT, TimeInForce.GTC, StpMode.NONE,
                    1_000_000L - i, 1L, 0L, id);
            source.process(cmd, id++);
            cmd.setNewOrder(1, id, 11L, Side.SELL, OrderType.LIMIT, TimeInForce.GTC, StpMode.NONE,
                    1_000_001L + i, 1L, 0L, id);
            source.process(cmd, id++);
        }
        final OrderBookSnapshot snapshot = source.snapshot();
        final OrderBook target = new OrderBook(1, new NoOpEventListener(), 2 * depth + 16, 2 * depth + 16);

        final long start = System.nanoTime();
        target.restoreFrom(snapshot);
        final double millis = (System.nanoTime() - start) / 1e6;
        if (target.restingOrderCount() != 2 * depth) {
            throw new IllegalStateException("restore lost orders");
        }
        return millis;
    }
}
