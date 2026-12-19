package com.vortex.matching.bench;

import com.lmax.disruptor.BusySpinWaitStrategy;
import com.lmax.disruptor.dsl.ProducerType;
import com.vortex.matching.book.OrderBook;
import com.vortex.matching.engine.MatchingEngine;
import com.vortex.matching.engine.NoOpEventListener;
import com.vortex.matching.model.OrderCommand;
import com.vortex.matching.model.OrderType;
import com.vortex.matching.model.Side;
import com.vortex.matching.model.StpMode;
import com.vortex.matching.model.TimeInForce;
import org.HdrHistogram.Histogram;

import java.util.SplittableRandom;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * Repeatable micro-benchmark for Vortex Phase 1 matching core.
 *
 * <p>Reports two independent measurements:
 * <ol>
 *   <li>Raw single-threaded {@link OrderBook} throughput and per-command service latency.</li>
 *   <li>End-to-end LMAX Disruptor pipeline throughput and publish-to-processed latency using
 *       {@link BusySpinWaitStrategy} and pre-warmed JIT.</li>
 * </ol>
 */
public final class MatchingEngineBenchmark {
    private static final int SYMBOL_ID = 1;
    private static final int WARMUP_OPS = 300_000;
    private static final int MEASURE_OPS = 1_000_000;
    private static final long BASE_PRICE = 50_000_00L; // $50,000.00 in cents
    private static final int PRICE_SPREAD = 200;

    private MatchingEngineBenchmark() {
    }

    public static void main(final String[] args) throws InterruptedException {
        System.out.println("=== Vortex Phase 1 Matching Engine Benchmark ===");
        System.out.printf("Java: %s | Warmup: %,d | Measured: %,d%n%n",
                System.getProperty("java.version"), WARMUP_OPS, MEASURE_OPS);

        runRawOrderBookBenchmark();
        System.out.println();
        runDisruptorPeakThroughputBenchmark();
        System.out.println();
        runDisruptorPacedLatencyBenchmark(250_000);
    }

    private static void runRawOrderBookBenchmark() {
        final NoOpEventListener listener = new NoOpEventListener();
        final OrderBook book = new OrderBook(SYMBOL_ID, listener, 1 << 20, 1 << 14);
        final OrderCommand cmd = new OrderCommand();
        final SplittableRandom rng = new SplittableRandom(42L);

        // Warmup
        for (int i = 1; i <= WARMUP_OPS; i++) {
            populateMixedCommand(cmd, i, rng);
            book.process(cmd, i);
        }
        book.clear();
        listener.reset();

        final Histogram latency = new Histogram(TimeUnit.SECONDS.toNanos(1), 3);
        final long startHeap = usedHeapBytes();
        final long wallStart = System.nanoTime();

        for (int i = 1; i <= MEASURE_OPS; i++) {
            populateMixedCommand(cmd, WARMUP_OPS + i, rng);
            final long t0 = System.nanoTime();
            book.process(cmd, i);
            final long t1 = System.nanoTime();
            latency.recordValue(Math.max(1L, t1 - t0));
        }

        final long wallEnd = System.nanoTime();
        final long endHeap = usedHeapBytes();
        final double seconds = (wallEnd - wallStart) / 1_000_000_000.0;
        final double throughput = MEASURE_OPS / seconds;

        printReport("Raw OrderBook (Single Thread, Mixed Workload)",
                throughput, seconds, latency, listener, book, endHeap - startHeap);
    }

    private static void runDisruptorPeakThroughputBenchmark() throws InterruptedException {
        final NoOpEventListener listener = new NoOpEventListener();
        final OrderBook book = new OrderBook(SYMBOL_ID, listener, 1 << 20, 1 << 14);
        final Histogram e2eLatency = new Histogram(TimeUnit.SECONDS.toNanos(1), 3);

        final int totalOps = WARMUP_OPS + MEASURE_OPS;
        final CountDownLatch done = new CountDownLatch(1);
        final boolean[] measuring = {false};

        final MatchingEngine engine = new MatchingEngine(
                book,
                1 << 16,
                ProducerType.SINGLE,
                new BusySpinWaitStrategy(),
                (cmd, sequence, endOfBatch) -> {
                    if (measuring[0]) {
                        final long elapsed = System.nanoTime() - cmd.submitTimeNanos;
                        if (elapsed > 0L && elapsed < TimeUnit.SECONDS.toNanos(1)) {
                            e2eLatency.recordValue(elapsed);
                        }
                    }
                    if (sequence == totalOps - 1L) {
                        done.countDown();
                    }
                });

        engine.start();
        try {
            final SplittableRandom rng = new SplittableRandom(99L);

            for (int i = 1; i <= WARMUP_OPS; i++) {
                submitMixedOrder(engine, i, rng, 0L);
            }
            engine.awaitProcessed(WARMUP_OPS - 1L);

            final long startHeap = usedHeapBytes();
            measuring[0] = true;
            final long wallStart = System.nanoTime();

            for (int i = WARMUP_OPS + 1; i <= totalOps; i++) {
                submitMixedOrder(engine, i, rng, System.nanoTime());
            }
            done.await();
            final long wallEnd = System.nanoTime();
            final long endHeap = usedHeapBytes();

            final double seconds = (wallEnd - wallStart) / 1_000_000_000.0;
            final double throughput = MEASURE_OPS / seconds;

            printReport("Disruptor 4.0 Peak Saturated Throughput (SINGLE + BusySpin, full-ring queue delay)",
                    throughput, seconds, e2eLatency, listener, book, endHeap - startHeap);
        } finally {
            engine.shutdown();
        }
    }

    private static void runDisruptorPacedLatencyBenchmark(final int targetOpsPerSec) throws InterruptedException {
        final int pacedOps = 500_000;
        final int totalOps = WARMUP_OPS + pacedOps;
        final long intervalNanos = 1_000_000_000L / targetOpsPerSec;

        final NoOpEventListener listener = new NoOpEventListener();
        final OrderBook book = new OrderBook(SYMBOL_ID, listener, 1 << 20, 1 << 14);
        final Histogram e2eLatency = new Histogram(TimeUnit.SECONDS.toNanos(1), 3);

        final CountDownLatch done = new CountDownLatch(1);
        final boolean[] measuring = {false};

        final MatchingEngine engine = new MatchingEngine(
                book,
                1 << 16,
                ProducerType.SINGLE,
                new BusySpinWaitStrategy(),
                (cmd, sequence, endOfBatch) -> {
                    if (measuring[0]) {
                        final long elapsed = System.nanoTime() - cmd.submitTimeNanos;
                        if (elapsed > 0L && elapsed < TimeUnit.SECONDS.toNanos(1)) {
                            e2eLatency.recordValue(elapsed);
                        }
                    }
                    if (sequence == totalOps - 1L) {
                        done.countDown();
                    }
                });

        engine.start();
        try {
            final SplittableRandom rng = new SplittableRandom(123L);

            for (int i = 1; i <= WARMUP_OPS; i++) {
                submitMixedOrder(engine, i, rng, 0L);
            }
            engine.awaitProcessed(WARMUP_OPS - 1L);

            final long startHeap = usedHeapBytes();
            measuring[0] = true;
            final long wallStart = System.nanoTime();
            long nextSendTime = wallStart;

            for (int i = WARMUP_OPS + 1; i <= totalOps; i++) {
                while (System.nanoTime() < nextSendTime) {
                    Thread.onSpinWait();
                }
                final long sendTs = System.nanoTime();
                submitMixedOrder(engine, i, rng, sendTs);
                nextSendTime += intervalNanos;
            }
            done.await();
            final long wallEnd = System.nanoTime();
            final long endHeap = usedHeapBytes();

            final double seconds = (wallEnd - wallStart) / 1_000_000_000.0;
            final double throughput = pacedOps / seconds;

            printReport(String.format("Disruptor 4.0 Paced E2E Latency (target %,d ops/sec, SINGLE + BusySpin)",
                    targetOpsPerSec),
                    throughput, seconds, e2eLatency, listener, book, endHeap - startHeap);
        } finally {
            engine.shutdown();
        }
    }

    private static void populateMixedCommand(final OrderCommand cmd, final long id, final SplittableRandom rng) {
        final int bucket = rng.nextInt(100);
        if (bucket < 20 && id > 100) {
            final long cancelId = id - 1L - rng.nextLong(Math.min(id - 1L, 50_000L));
            cmd.setCancelOrder(SYMBOL_ID, cancelId, 0L, 0L, id);
            return;
        }
        final Side side = rng.nextBoolean() ? Side.BUY : Side.SELL;
        final long accountId = rng.nextLong(1, 10_000);
        final long qty = rng.nextLong(1, 20);

        if (bucket < 70) {
            // Resting / near-touch limit GTC
            final long offset = rng.nextInt(-PRICE_SPREAD, PRICE_SPREAD + 1);
            cmd.setNewOrder(SYMBOL_ID, id, accountId, side, OrderType.LIMIT, TimeInForce.GTC,
                    StpMode.CANCEL_RESTING, BASE_PRICE + offset, qty, 0L, id);
        } else if (bucket < 95) {
            // Aggressive crossing limit GTC
            final long offset = side == Side.BUY ? rng.nextInt(0, 25) : -rng.nextInt(0, 25);
            cmd.setNewOrder(SYMBOL_ID, id, accountId, side, OrderType.LIMIT, TimeInForce.GTC,
                    StpMode.CANCEL_RESTING, BASE_PRICE + offset, qty, 0L, id);
        } else if (bucket < 98) {
            // IOC limit
            final long offset = side == Side.BUY ? 10 : -10;
            cmd.setNewOrder(SYMBOL_ID, id, accountId, side, OrderType.LIMIT, TimeInForce.IOC,
                    StpMode.CANCEL_RESTING, BASE_PRICE + offset, qty, 0L, id);
        } else {
            // Market order
            // MARKET BUY carries a spending cap; 2x the reference price never binds, so the mix matches earlier runs.
            cmd.setNewOrder(SYMBOL_ID, id, accountId, side, OrderType.MARKET, TimeInForce.IOC,
                    StpMode.CANCEL_RESTING, marketCap(side, qty), qty, 0L, id);
        }
    }

    private static void submitMixedOrder(
            final MatchingEngine engine,
            final long id,
            final SplittableRandom rng,
            final long submitNanos) {
        final int bucket = rng.nextInt(100);
        if (bucket < 20 && id > 100) {
            final long cancelId = id - 1L - rng.nextLong(Math.min(id - 1L, 50_000L));
            engine.submitCancelOrder(cancelId, 0L, submitNanos, id);
            return;
        }
        final Side side = rng.nextBoolean() ? Side.BUY : Side.SELL;
        final long accountId = rng.nextLong(1, 10_000);
        final long qty = rng.nextLong(1, 20);

        if (bucket < 70) {
            final long offset = rng.nextInt(-PRICE_SPREAD, PRICE_SPREAD + 1);
            engine.submitNewOrder(id, accountId, side, OrderType.LIMIT, TimeInForce.GTC,
                    StpMode.CANCEL_RESTING, BASE_PRICE + offset, qty, submitNanos, id);
        } else if (bucket < 95) {
            final long offset = side == Side.BUY ? rng.nextInt(0, 25) : -rng.nextInt(0, 25);
            engine.submitNewOrder(id, accountId, side, OrderType.LIMIT, TimeInForce.GTC,
                    StpMode.CANCEL_RESTING, BASE_PRICE + offset, qty, submitNanos, id);
        } else if (bucket < 98) {
            final long offset = side == Side.BUY ? 10 : -10;
            engine.submitNewOrder(id, accountId, side, OrderType.LIMIT, TimeInForce.IOC,
                    StpMode.CANCEL_RESTING, BASE_PRICE + offset, qty, submitNanos, id);
        } else {
            engine.submitNewOrder(id, accountId, side, OrderType.MARKET, TimeInForce.IOC,
                    StpMode.CANCEL_RESTING, marketCap(side, qty), qty, submitNanos, id);
        }
    }

    private static long marketCap(final Side side, final long qty) {
        return side == Side.BUY ? 2L * BASE_PRICE * qty : 0L;
    }

    private static void printReport(
            final String label,
            final double throughput,
            final double seconds,
            final Histogram histogram,
            final NoOpEventListener listener,
            final OrderBook book,
            final long heapDeltaBytes) {
        System.out.println("[" + label + "]");
        System.out.printf("  Elapsed:     %.3f s%n", seconds);
        System.out.printf("  Throughput:  %,.0f ops/sec%n", throughput);
        System.out.printf("  p50:         %.3f us%n", histogram.getValueAtPercentile(50.0) / 1_000.0);
        System.out.printf("  p95:         %.3f us%n", histogram.getValueAtPercentile(95.0) / 1_000.0);
        System.out.printf("  p99:         %.3f us (%.4f ms)%n",
                histogram.getValueAtPercentile(99.0) / 1_000.0,
                histogram.getValueAtPercentile(99.0) / 1_000_000.0);
        System.out.printf("  p99.9:       %.3f us (%.4f ms)%n",
                histogram.getValueAtPercentile(99.9) / 1_000.0,
                histogram.getValueAtPercentile(99.9) / 1_000_000.0);
        System.out.printf("  p99.99:      %.3f us%n", histogram.getValueAtPercentile(99.99) / 1_000.0);
        System.out.printf("  max:         %.3f us (%.4f ms)%n",
                histogram.getMaxValue() / 1_000.0,
                histogram.getMaxValue() / 1_000_000.0);
        System.out.printf("  Trades:      %,d | OrderEvents: %,d | BookDiffs: %,d%n",
                listener.tradeCount(), listener.orderEventCount(), listener.bookDiffCount());
        System.out.printf("  Resting:     %,d orders | BidLvls: %,d | AskLvls: %,d | Heap delta: %,.2f MB%n",
                book.restingOrderCount(), book.bidLevelCount(), book.askLevelCount(),
                heapDeltaBytes / (1024.0 * 1024.0));
    }

    private static long usedHeapBytes() {
        final Runtime rt = Runtime.getRuntime();
        return rt.totalMemory() - rt.freeMemory();
    }
}
