package com.vortex.matching.engine;

import com.lmax.disruptor.ExceptionHandler;
import com.lmax.disruptor.RingBuffer;
import com.lmax.disruptor.WaitStrategy;
import com.lmax.disruptor.YieldingWaitStrategy;
import com.lmax.disruptor.dsl.Disruptor;
import com.lmax.disruptor.dsl.ProducerType;
import com.vortex.matching.book.OrderBook;
import com.vortex.matching.engine.MatchingEngineEventHandler.CommandCompletionHook;
import com.vortex.matching.model.OrderCommand;
import com.vortex.matching.model.OrderType;
import com.vortex.matching.model.Side;
import com.vortex.matching.model.StpMode;
import com.vortex.matching.model.TimeInForce;

import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.Objects;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Single-threaded, lock-free matching engine pipeline backed by LMAX Disruptor 4.0.0.
 *
 * <p>All {@link OrderCommand} slots are pre-allocated at startup inside the ring buffer.
 * Exactly one dedicated non-daemon thread executes {@link MatchingEngineEventHandler#onEvent},
 * eliminating locks, context switches, and cache-line bouncing on the order book hot path.
 */
public final class MatchingEngine implements AutoCloseable {
    public static final int DEFAULT_RING_BUFFER_SIZE = 1 << 16; // 65,536 slots

    private static final Logger LOG = System.getLogger(MatchingEngine.class.getName());
    private static final AtomicInteger THREAD_COUNTER = new AtomicInteger(1);

    private final OrderBook orderBook;
    private final Disruptor<OrderCommand> disruptor;
    private RingBuffer<OrderCommand> ringBuffer;
    private volatile boolean started;

    public MatchingEngine(final OrderBook orderBook) {
        this(orderBook, DEFAULT_RING_BUFFER_SIZE, ProducerType.SINGLE, new YieldingWaitStrategy(), null);
    }

    public MatchingEngine(
            final OrderBook orderBook,
            final int ringBufferSize,
            final ProducerType producerType,
            final WaitStrategy waitStrategy,
            final CommandCompletionHook completionHook) {
        this.orderBook = Objects.requireNonNull(orderBook, "orderBook must not be null");
        if (Integer.bitCount(ringBufferSize) != 1 || ringBufferSize <= 0) {
            throw new IllegalArgumentException("ringBufferSize must be a positive power of 2: " + ringBufferSize);
        }

        final ThreadFactory threadFactory = runnable -> {
            final Thread t = new Thread(runnable, "vortex-matcher-sym-" + orderBook.symbolId()
                    + "-" + THREAD_COUNTER.getAndIncrement());
            t.setDaemon(true);
            return t;
        };

        this.disruptor = new Disruptor<>(
                OrderCommand::new,
                ringBufferSize,
                threadFactory,
                Objects.requireNonNull(producerType, "producerType must not be null"),
                Objects.requireNonNull(waitStrategy, "waitStrategy must not be null"));

        this.disruptor.setDefaultExceptionHandler(new LoggingExceptionHandler());
        this.disruptor.handleEventsWith(new MatchingEngineEventHandler(orderBook, completionHook));
    }

    public synchronized void start() {
        if (started) {
            return;
        }
        this.ringBuffer = disruptor.start();
        this.started = true;
    }

    public long submitNewOrder(
            final long orderId,
            final long accountId,
            final Side side,
            final OrderType orderType,
            final TimeInForce timeInForce,
            final StpMode stpMode,
            final long price,
            final long quantity,
            final long submitTimeNanos,
            final long clientSequence) {
        ensureStarted();
        final long sequence = ringBuffer.next();
        try {
            final OrderCommand slot = ringBuffer.get(sequence);
            slot.setNewOrder(
                    orderBook.symbolId(),
                    orderId,
                    accountId,
                    side,
                    orderType,
                    timeInForce,
                    stpMode,
                    price,
                    quantity,
                    submitTimeNanos,
                    clientSequence);
        } finally {
            ringBuffer.publish(sequence);
        }
        return sequence;
    }

    public long submitCancelOrder(
            final long orderId,
            final long accountId,
            final long submitTimeNanos,
            final long clientSequence) {
        ensureStarted();
        final long sequence = ringBuffer.next();
        try {
            final OrderCommand slot = ringBuffer.get(sequence);
            slot.setCancelOrder(
                    orderBook.symbolId(),
                    orderId,
                    accountId,
                    submitTimeNanos,
                    clientSequence);
        } finally {
            ringBuffer.publish(sequence);
        }
        return sequence;
    }

    /**
     * Blocks until the consumer has processed at least {@code targetSequence}.
     * Used by tests, benchmarks, and graceful shutdown checks — never on the hot submit path.
     */
    public void awaitProcessed(final long targetSequence) {
        while (orderBook.lastProcessedSequence() < targetSequence) {
            Thread.onSpinWait();
        }
    }

    public OrderBook orderBook() {
        return orderBook;
    }

    public RingBuffer<OrderCommand> ringBuffer() {
        ensureStarted();
        return ringBuffer;
    }

    public void shutdown() {
        if (!started) {
            return;
        }
        started = false;
        try {
            disruptor.shutdown(5, TimeUnit.SECONDS);
        } catch (final com.lmax.disruptor.TimeoutException e) {
            LOG.log(Level.WARNING, "Timed out waiting for Disruptor shutdown; forcing halt", e);
            disruptor.halt();
        }
    }

    @Override
    public void close() {
        shutdown();
    }

    private void ensureStarted() {
        if (!started) {
            throw new IllegalStateException("MatchingEngine has not been started");
        }
    }

    private static final class LoggingExceptionHandler implements ExceptionHandler<OrderCommand> {
        @Override
        public void handleEventException(final Throwable ex, final long sequence, final OrderCommand event) {
            LOG.log(Level.ERROR, "Error processing command at sequence " + sequence, ex);
        }

        @Override
        public void handleOnStartException(final Throwable ex) {
            LOG.log(Level.ERROR, "Error starting matching engine consumer", ex);
        }

        @Override
        public void handleOnShutdownException(final Throwable ex) {
            LOG.log(Level.ERROR, "Error shutting down matching engine consumer", ex);
        }
    }
}
