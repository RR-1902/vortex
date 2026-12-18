package com.vortex.app;

import com.vortex.marketdata.MarketDataBroadcaster;
import com.vortex.matching.book.OrderBook;
import com.vortex.matching.engine.MatchingEngine;
import com.vortex.matching.engine.NoOpEventListener;
import com.vortex.matching.model.OrderType;
import com.vortex.matching.model.Side;
import com.vortex.matching.model.StpMode;
import com.vortex.matching.model.TimeInForce;
import com.lmax.disruptor.BusySpinWaitStrategy;
import com.lmax.disruptor.dsl.ProducerType;
import org.HdrHistogram.Histogram;

import java.util.SplittableRandom;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * Benchmarks paced 250k ops/sec Disruptor E2E latency (compare G1GC vs Generational ZGC)
 * and 10,000-subscriber backpressure-aware market-data fan-out.
 */
public final class ScaleBenchmark {
    private static final int WARMUP_OPS = 300_000;
    private static final int PACED_OPS = 500_000;
    private static final int TARGET_OPS_PER_SEC = 250_000;

    private ScaleBenchmark() {
    }

    public static void main(final String[] args) throws InterruptedException {
        System.out.printf("=== Vortex Scale Benchmark (Java %s | GC args in JVM) ===%n",
                System.getProperty("java.version"));
        runPacedMatchingBenchmark();
        System.out.println();
        runTenThousandSubscriberFanOut();
    }

    private static void runPacedMatchingBenchmark() throws InterruptedException {
        final int totalOps = WARMUP_OPS + PACED_OPS;
        final long intervalNanos = 1_000_000_000L / TARGET_OPS_PER_SEC;
        final OrderBook book = new OrderBook(1, new NoOpEventListener(), 1 << 20, 1 << 14);
        final Histogram latency = new Histogram(TimeUnit.SECONDS.toNanos(1), 3);
        final CountDownLatch done = new CountDownLatch(1);
        final boolean[] measuring = {false};

        final MatchingEngine engine = new MatchingEngine(
                book,
                1 << 16,
                ProducerType.SINGLE,
                new BusySpinWaitStrategy(),
                (cmd, seq, eob) -> {
                    if (measuring[0]) {
                        final long elapsed = System.nanoTime() - cmd.submitTimeNanos;
                        if (elapsed > 0L && elapsed < TimeUnit.SECONDS.toNanos(1)) {
                            latency.recordValue(elapsed);
                        }
                    }
                    if (seq == totalOps - 1L) {
                        done.countDown();
                    }
                });

        engine.start();
        try {
            final SplittableRandom rng = new SplittableRandom(123L);
            for (int i = 1; i <= WARMUP_OPS; i++) {
                submit(engine, i, rng, 0L);
            }
            engine.awaitProcessed(WARMUP_OPS - 1L);

            measuring[0] = true;
            final long start = System.nanoTime();
            long next = start;
            for (int i = WARMUP_OPS + 1; i <= totalOps; i++) {
                while (System.nanoTime() < next) {
                    Thread.onSpinWait();
                }
                submit(engine, i, rng, System.nanoTime());
                next += intervalNanos;
            }
            done.await();
            final double sec = (System.nanoTime() - start) / 1_000_000_000.0;

            System.out.println("[Paced Disruptor 4.0 @ 250k ops/sec]");
            System.out.printf("  Throughput: %,.0f ops/sec (%.3f s)%n", PACED_OPS / sec, sec);
            System.out.printf("  p50:        %.3f us%n", latency.getValueAtPercentile(50.0) / 1_000.0);
            System.out.printf("  p95:        %.3f us%n", latency.getValueAtPercentile(95.0) / 1_000.0);
            System.out.printf("  p99:        %.3f us (%.4f ms)%n",
                    latency.getValueAtPercentile(99.0) / 1_000.0, latency.getValueAtPercentile(99.0) / 1_000_000.0);
            System.out.printf("  p99.9:      %.3f us (%.4f ms)%n",
                    latency.getValueAtPercentile(99.9) / 1_000.0, latency.getValueAtPercentile(99.9) / 1_000_000.0);
            System.out.printf("  max:        %.3f us (%.4f ms)%n",
                    latency.getMaxValue() / 1_000.0, latency.getMaxValue() / 1_000_000.0);
        } finally {
            engine.shutdown();
        }
    }

    private static void runTenThousandSubscriberFanOut() {
        final int subscribers = 10_000;
        final int slowCount = 50;
        final int queueCap = 64;
        final int ticks = 200;

        final MarketDataBroadcaster broadcaster = new MarketDataBroadcaster(queueCap);
        final MarketDataBroadcaster.SubscriberSession[] sessions =
                new MarketDataBroadcaster.SubscriberSession[subscribers];

        for (int i = 0; i < subscribers; i++) {
            sessions[i] = broadcaster.subscribe("sub-" + i, ignored -> {});
        }

        final long start = System.nanoTime();
        for (int t = 1; t <= ticks; t++) {
            broadcaster.broadcast("{\"t\":" + t + ",\"p\":50000}");
            // Drain healthy subscribers; leave first `slowCount` completely stalled.
            for (int i = slowCount; i < subscribers; i++) {
                sessions[i].poll();
            }
        }
        final double sec = (System.nanoTime() - start) / 1_000_000_000.0;
        final long deliveries = (long) ticks * (subscribers - slowCount);

        System.out.println("[Market Data Fan-Out: 10,000 Subscribers, 50 Stalled Slow Consumers]");
        System.out.printf("  Elapsed:         %.3f s%n", sec);
        System.out.printf("  Deliveries:      %,d (%,.0f msgs/sec)%n", deliveries, deliveries / sec);
        System.out.printf("  Active left:     %,d (expected %,d)%n",
                broadcaster.activeSubscribers(), subscribers - slowCount);
        System.out.printf("  Slow dropped:    %,d (expected %,d)%n",
                broadcaster.slowConsumersDropped(), slowCount);
    }

    private static void submit(final MatchingEngine engine, final long id,
                               final SplittableRandom rng, final long ts) {
        final int b = rng.nextInt(100);
        if (b < 20 && id > 100) {
            engine.submitCancelOrder(id - 1L - rng.nextLong(Math.min(id - 1L, 50_000L)), 0L, ts, id);
            return;
        }
        final Side side = rng.nextBoolean() ? Side.BUY : Side.SELL;
        final long offset = b < 70
                ? rng.nextInt(-200, 201)
                : (side == Side.BUY ? rng.nextInt(0, 25) : -rng.nextInt(0, 25));
        engine.submitNewOrder(id, rng.nextLong(1, 10_000), side, OrderType.LIMIT, TimeInForce.GTC,
                StpMode.CANCEL_RESTING, 50_000_00L + offset, rng.nextLong(1, 20), ts, id);
    }
}
