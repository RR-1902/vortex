package com.vortex.app.service;

import com.vortex.contracts.OrderCommandMessage;

import java.time.Duration;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

/**
 * Whether the gateway can currently write to the order log, for its {@code /ready} endpoint.
 *
 * <p>A gateway whose Kafka connection is gone answers every order with 503 while its process is perfectly
 * alive, so readiness has to be about the log, not about the process. Two sources, the first one wins:
 * <ol>
 *   <li><b>The last real write</b>, if there was one within {@code window}: ready if it succeeded, not ready
 *       if it failed. This is the truth about the exact path orders take, and it costs nothing.</li>
 *   <li><b>A cheap probe</b> (a topic metadata request), when no order was written lately: an idle gateway
 *       must not be "ready" on the strength of a write that succeeded an hour ago. The probe's answer is kept
 *       for {@code probeEvery}, so a readiness check costs at most one broker round trip in that time.</li>
 * </ol>
 * It wraps the publisher the pipeline uses; it never swallows a failure, it only takes note of it.
 */
public final class OrderLogReadiness implements Consumer<OrderCommandMessage> {
    private final Consumer<OrderCommandMessage> delegate;
    private final BooleanSupplier probe;
    private final long windowNanos;
    private final long probeEveryNanos;
    private final LongSupplier nanoClock;

    private volatile boolean everWritten;
    private volatile boolean lastWriteOk;
    private volatile long lastWriteNanos;
    private final Object probeLock = new Object();
    private boolean everProbed;
    private boolean lastProbeOk;
    private long lastProbeNanos;

    /**
     * @param delegate   the real order-log publisher
     * @param probe      true if the order log's metadata can be read right now; must return within a couple of
     *                   seconds and must not throw
     * @param window     for how long a real write's outcome stands for the log's state
     * @param probeEvery for how long a probe's answer is reused
     */
    public OrderLogReadiness(final Consumer<OrderCommandMessage> delegate, final BooleanSupplier probe,
                             final Duration window, final Duration probeEvery) {
        this(delegate, probe, window, probeEvery, System::nanoTime);
    }

    OrderLogReadiness(final Consumer<OrderCommandMessage> delegate, final BooleanSupplier probe,
                      final Duration window, final Duration probeEvery, final LongSupplier nanoClock) {
        this.delegate = delegate;
        this.probe = probe;
        this.windowNanos = window.toNanos();
        this.probeEveryNanos = probeEvery.toNanos();
        this.nanoClock = nanoClock;
    }

    @Override
    public void accept(final OrderCommandMessage order) {
        try {
            delegate.accept(order);
        } catch (final RuntimeException e) {
            note(false);
            throw e;
        }
        note(true);
    }

    private void note(final boolean ok) {
        lastWriteOk = ok;
        lastWriteNanos = nanoClock.getAsLong();
        everWritten = true;
    }

    /** True if the order log took the last recent write, or, with no recent write, answers the probe. */
    public boolean ready() {
        final long now = nanoClock.getAsLong();
        if (everWritten && now - lastWriteNanos <= windowNanos) {
            return lastWriteOk;
        }
        synchronized (probeLock) {
            if (!everProbed || now - lastProbeNanos > probeEveryNanos) {
                boolean ok;
                try {
                    ok = probe.getAsBoolean();
                } catch (final RuntimeException e) {
                    ok = false;
                }
                lastProbeOk = ok;
                lastProbeNanos = nanoClock.getAsLong();
                everProbed = true;
            }
            return lastProbeOk;
        }
    }
}
