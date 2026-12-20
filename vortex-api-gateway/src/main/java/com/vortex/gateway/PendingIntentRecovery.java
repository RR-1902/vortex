package com.vortex.gateway;

import com.vortex.gateway.IdempotencyStore.PendingIntent;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Finishes requests nobody came back for. A gateway can die after reserving funds but before the order is
 * logged, and a client may never retry a 503; without this sweeper such an order's funds would stay locked for
 * ever. On a schedule it asks the store for intents that have been pending longer than {@code staleAfter} and
 * resumes each through the same path a client retry takes ({@link ApiGatewayPipeline#resume}), so the outcome
 * is the one the original request would have had: the order is logged (and its hold then follows the order's
 * life), or it is rejected and holds nothing.
 *
 * <p>Any number of sweepers may run against the same store; resuming an intent twice is safe.
 * {@code staleAfter} should exceed the longest a healthy request takes (the order-log ack timeout), so the
 * sweeper does not routinely duplicate work a live request is about to finish.
 */
public final class PendingIntentRecovery implements AutoCloseable {
    private final ApiGatewayPipeline pipeline;
    private final IdempotencyStore store;
    private final long staleAfterMillis;
    private final int batchSize;
    private final long periodMillis;
    private final AtomicLong resumed = new AtomicLong();
    private final AtomicLong completed = new AtomicLong();
    private final AtomicLong failed = new AtomicLong();
    private final AtomicLong sweepErrors = new AtomicLong();
    private ScheduledExecutorService scheduler;

    public PendingIntentRecovery(final ApiGatewayPipeline pipeline, final IdempotencyStore store,
                                 final Duration staleAfter, final int batchSize, final Duration period) {
        if (staleAfter.isNegative() || batchSize <= 0 || period.isZero() || period.isNegative()) {
            throw new IllegalArgumentException("staleAfter must be >= 0, batchSize and period must be positive");
        }
        this.pipeline = pipeline;
        this.store = store;
        this.staleAfterMillis = staleAfter.toMillis();
        this.batchSize = batchSize;
        this.periodMillis = period.toMillis();
    }

    public synchronized void start() {
        if (scheduler != null) {
            return;
        }
        scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            final Thread t = new Thread(r, "vortex-intent-recovery");
            t.setDaemon(true);
            return t;
        });
        scheduler.scheduleWithFixedDelay(() -> {
            try {
                runOnce(System.currentTimeMillis());
            } catch (final RuntimeException e) {
                // e.g. the store is unreachable: count it and try again next period.
                sweepErrors.incrementAndGet();
            }
        }, periodMillis, periodMillis, TimeUnit.MILLISECONDS);
    }

    /**
     * One sweep at the given time: resumes up to {@code batchSize} stale intents.
     *
     * @return how many were resumed
     */
    public int runOnce(final long nowMillis) {
        final List<PendingIntent> stale = store.stalePending(nowMillis - staleAfterMillis, nowMillis, batchSize);
        final Instant now = Instant.ofEpochMilli(nowMillis);
        for (final PendingIntent intent : stale) {
            resumed.incrementAndGet();
            try {
                final int status = pipeline.resume(intent, now).statusCode();
                // 202 and 422 are final outcomes; anything else (503, unreadable) leaves the intent pending.
                if (status == 202 || status == 422) {
                    completed.incrementAndGet();
                } else {
                    failed.incrementAndGet();
                }
            } catch (final RuntimeException e) {
                failed.incrementAndGet();
            }
        }
        return stale.size();
    }

    /** Intents picked up for resumption (each attempt counts). */
    public long resumedCount() {
        return resumed.get();
    }

    /** Resumptions that reached a final outcome (accepted or rejected). */
    public long completedCount() {
        return completed.get();
    }

    /** Resumptions that could not finish and will be retried once the intent goes stale again. */
    public long failedCount() {
        return failed.get();
    }

    /** Sweeps that failed before resuming anything (the store could not be read). */
    public long sweepErrorCount() {
        return sweepErrors.get();
    }

    public synchronized void stop() {
        if (scheduler == null) {
            return;
        }
        scheduler.shutdown();
        try {
            if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                scheduler.shutdownNow();
            }
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            scheduler.shutdownNow();
        }
        scheduler = null;
    }

    @Override
    public void close() {
        stop();
    }
}
