package com.vortex.app.service;

import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** What a metrics scrape can cost: see the class comment of {@link KafkaLag}. No broker involved. */
class KafkaLagTest {
    private final AtomicLong nanos = new AtomicLong(1L);
    private final KafkaLag lag = new KafkaLag(null, nanos::get);

    @Test
    void aFigureIsReadOncePerSecond() {
        final AtomicInteger reads = new AtomicInteger();
        final KafkaLag.Read read = deadline -> reads.incrementAndGet();
        assertEquals(1.0, lag.cached("k", read));
        assertEquals(1.0, lag.cached("k", read));
        nanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(999));
        assertEquals(1.0, lag.cached("k", read));
        nanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(2));
        assertEquals(2.0, lag.cached("k", read));
        assertEquals(1.0, lag.cached("other", deadline -> 1.0), "figures are cached separately");
    }

    /**
     * One scrape is asking a broker that does not answer. A second scrape for the same figure must come back
     * at once with the previous value instead of queueing behind the first for the length of its timeout.
     */
    @Test
    void aScrapeNeverWaitsForAnotherScrapesRead() throws Exception {
        assertEquals(7.0, lag.cached("k", deadline -> 7.0));
        nanos.addAndGet(TimeUnit.SECONDS.toNanos(5)); // stale: the next caller reads

        final CountDownLatch reading = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final Thread slow = new Thread(() -> lag.cached("k", deadline -> {
            reading.countDown();
            release.await();
            return 9.0;
        }), "slow-scrape");
        slow.start();
        assertTrue(reading.await(2, TimeUnit.MINUTES));
        try {
            // While that read hangs: the old value, immediately, and no second read is started.
            final double second = assertTimeoutPreemptively(java.time.Duration.ofMinutes(2),
                    () -> lag.cached("k", deadline -> {
                        throw new AssertionError("a second read must not start while one is in flight");
                    }));
            assertEquals(7.0, second);
            // Another figure is not held up either.
            assertEquals(3.0, assertTimeoutPreemptively(java.time.Duration.ofMinutes(2),
                    () -> lag.cached("unrelated", deadline -> 3.0)));
        } finally {
            release.countDown();
            slow.join();
        }
        assertEquals(9.0, lag.cached("k", deadline -> 0.0), "the slow read's value, cached");
    }

    /** All the broker calls of one read share one two-second budget; they do not get two seconds each. */
    @Test
    void theBrokerCallsOfOneReadShareOneDeadline() {
        final double value = lag.cached("k", deadline -> {
            final long first = deadline.remainingNanos();
            assertEquals(KafkaLag.DEADLINE_NANOS, first);
            nanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(1_500)); // the first call took 1.5 s
            assertEquals(TimeUnit.MILLISECONDS.toNanos(500), deadline.remainingNanos());
            nanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(600));   // the second one overran
            deadline.remainingNanos();                             // throws: no third call is started
            return 1.0;
        });
        assertTrue(Double.isNaN(value), "past the deadline the figure is NaN, not a late answer");
    }

    @Test
    void aFailedReadIsNaNAndIsCachedLikeAnyOther() {
        final AtomicInteger reads = new AtomicInteger();
        final KafkaLag.Read failing = deadline -> {
            reads.incrementAndGet();
            throw new IllegalStateException("broker unreachable");
        };
        assertTrue(Double.isNaN(lag.cached("k", failing)));
        assertTrue(Double.isNaN(lag.cached("k", failing)));
        assertEquals(1, reads.get());
    }
}
