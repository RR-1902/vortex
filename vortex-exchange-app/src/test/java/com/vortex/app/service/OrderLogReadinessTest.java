package com.vortex.app.service;

import com.vortex.contracts.OrderCommandMessage;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The gateway's readiness follows the order log: the last recent write, or a probe when there was none. */
class OrderLogReadinessTest {
    private static final OrderCommandMessage ORDER = new OrderCommandMessage("e", "NEW_ORDER", 1, "BTC-USD", 1L, 1L,
            "BUY", "LIMIT", "GTC", "CANCEL_RESTING", 1L, 1L, 1L, 0L);

    private final AtomicLong nanos = new AtomicLong(1L);
    private final AtomicBoolean logUp = new AtomicBoolean(true);
    private final AtomicBoolean probeOk = new AtomicBoolean(true);
    private final AtomicInteger probes = new AtomicInteger();
    private final AtomicInteger written = new AtomicInteger();
    private final OrderLogReadiness readiness = new OrderLogReadiness(order -> {
        if (!logUp.get()) {
            throw new IllegalStateException("order log write failed");
        }
        written.incrementAndGet();
    }, symbol -> {
        probes.incrementAndGet();
        return probeOk.get();
    }, java.util.List.of("BTC-USD"), Duration.ofSeconds(10), Duration.ofSeconds(5), nanos::get);

    private void advance(final Duration d) {
        nanos.addAndGet(d.toNanos());
    }

    @Test
    void aFailedWriteMakesTheGatewayNotReadyAndASuccessfulOneReadyAgain() {
        readiness.accept(ORDER);
        assertTrue(readiness.ready());
        assertEquals(0, probes.get(), "a recent write needs no probe");

        logUp.set(false);
        assertThrows(IllegalStateException.class, () -> readiness.accept(ORDER), "the failure is never swallowed");
        assertFalse(readiness.ready(), "the last write failed: not ready, whatever a probe would say");
        assertEquals(0, probes.get());

        logUp.set(true);
        readiness.accept(ORDER);
        assertTrue(readiness.ready());
        assertEquals(2, written.get());
    }

    @Test
    void withoutARecentWriteAProbeDecidesAndIsAskedAtMostOncePerInterval() {
        assertTrue(readiness.ready(), "no write yet: the probe says the log is reachable");
        assertTrue(readiness.ready());
        assertEquals(1, probes.get());

        probeOk.set(false);
        advance(Duration.ofSeconds(4));
        assertTrue(readiness.ready(), "the answer is reused for five seconds");
        advance(Duration.ofSeconds(2));
        assertFalse(readiness.ready());
        assertEquals(2, probes.get());
    }

    /** An idle gateway must not stay "ready" (or "not ready") on the strength of a write from long ago. */
    @Test
    void anOldWriteNoLongerCounts() {
        readiness.accept(ORDER);
        probeOk.set(false);
        advance(Duration.ofSeconds(11));
        assertFalse(readiness.ready(), "the write is 11 s old; the probe says the log is gone");

        logUp.set(false);
        assertThrows(IllegalStateException.class, () -> readiness.accept(ORDER));
        probeOk.set(true);
        advance(Duration.ofSeconds(11));
        assertTrue(readiness.ready(), "the failure is 11 s old; the probe says the log is back");
    }

    @Test
    void aProbeThatThrowsIsNotReady() {
        final OrderLogReadiness r = new OrderLogReadiness(order -> {
        }, symbol -> {
            throw new IllegalStateException("admin client closed");
        }, java.util.List.of("BTC-USD"), Duration.ofSeconds(10), Duration.ofSeconds(5), nanos::get);
        assertFalse(r.ready());
    }

    /**
     * L1 (third review): each symbol's partition is judged on its own writes and its own probe. A failed write for
     * one symbol does not hide that another was just written; the gateway is ready when every partition is.
     */
    @Test
    void eachSymbolsPartitionIsJudgedOnItsOwnWritesAndProbe() {
        final java.util.Set<String> probed = new java.util.HashSet<>();
        final java.util.Set<String> down = new java.util.HashSet<>();
        final OrderLogReadiness r = new OrderLogReadiness(order -> {
            if (down.contains(order.symbol())) {
                throw new IllegalStateException("partition leader unavailable");
            }
        }, symbol -> {
            probed.add(symbol);
            return !down.contains(symbol);
        }, java.util.List.of("BTC-USD", "ETH-USD"), Duration.ofSeconds(10), Duration.ofSeconds(5), nanos::get);
        final OrderCommandMessage eth = new OrderCommandMessage("e", "NEW_ORDER", 2, "ETH-USD", 2L, 1L,
                "BUY", "LIMIT", "GTC", "CANCEL_RESTING", 1L, 1L, 1L, 0L);
        assertTrue(r.ready());
        assertEquals(java.util.Set.of("BTC-USD", "ETH-USD"), probed, "every symbol's own partition is probed");

        down.add("ETH-USD");
        assertThrows(IllegalStateException.class, () -> r.accept(eth));
        r.accept(ORDER); // BTC-USD written after the ETH-USD failure: under a single "last write" this looked ready
        assertFalse(r.ready(), "ETH-USD's partition is not writable");
        assertEquals(java.util.List.of("ETH-USD"), r.notWritable());

        down.clear();
        r.accept(eth);
        assertTrue(r.ready());
    }
}
