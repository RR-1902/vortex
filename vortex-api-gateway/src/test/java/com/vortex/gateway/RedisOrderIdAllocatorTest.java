package com.vortex.gateway;

import com.vortex.gateway.RedisPerimeterClient.SequenceValue;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The arithmetic that ties the time-based id floor to the engine's replay window (no Redis needed). */
class RedisOrderIdAllocatorTest {
    private static final long WINDOW = 1L << 20; // the engine's default
    private static final Duration ACK = Duration.ofSeconds(5), STALE = Duration.ofSeconds(30), PERIOD = Duration.ofSeconds(1);

    /** A minimum id rate gives a MAXIMUM span: 2^20 ids last at most 131 s, and less under load. */
    @Test
    void theReplayWindowSpansAtMostAboutTwoMinutesAndLessWhenIdsAreAllocatedFasterThanTheClock() {
        assertEquals(Duration.ofMillis(131_072L), RedisOrderIdAllocator.replayWindowSpan(WINDOW));
        assertEquals(Duration.ofMillis(131_072L), RedisOrderIdAllocator.replayWindowSpan(WINDOW, 8_000L));
        // Below the floor rate the clock consumes the ids, so the span does not grow.
        assertEquals(Duration.ofMillis(131_072L), RedisOrderIdAllocator.replayWindowSpan(WINDOW, 100L));
        // Above it the allocations do: twice the rate, half the time.
        assertEquals(Duration.ofMillis(65_536L), RedisOrderIdAllocator.replayWindowSpan(WINDOW, 16_000L));
        assertEquals(Duration.ofNanos(26_214_400_000L), RedisOrderIdAllocator.replayWindowSpan(WINDOW, 40_000L));
        assertThrows(IllegalArgumentException.class, () -> RedisOrderIdAllocator.replayWindowSpan(0L));
        assertThrows(IllegalArgumentException.class, () -> RedisOrderIdAllocator.replayWindowSpan(WINDOW, 0L));
    }

    @Test
    void aSequenceAheadOfTheClockLeavesLessOfTheWindow() {
        assertEquals(Duration.ofMillis(131_072L), RedisOrderIdAllocator.remainingWindow(WINDOW, 0L));
        assertEquals(Duration.ofMillis(65_536L), RedisOrderIdAllocator.remainingWindow(WINDOW, WINDOW / 2));
        assertEquals(Duration.ofMillis(1L), RedisOrderIdAllocator.remainingWindow(WINDOW, WINDOW - 8));
        assertEquals(Duration.ZERO, RedisOrderIdAllocator.remainingWindow(WINDOW, WINDOW));
        assertEquals(Duration.ZERO, RedisOrderIdAllocator.remainingWindow(WINDOW, WINDOW * 3));
    }

    @Test
    void theDefaultTimeoutsFitTheWindowAtTheDefaultMaximumRate() {
        assertEquals(Duration.ofSeconds(36), RedisOrderIdAllocator.requirePublishWithinReplayWindow(
                ACK, STALE, PERIOD, WINDOW, 8_000L));
    }

    @Test
    void timeoutsThatLetAnOrderBePublishedAfterItsIdLeftTheWindowAreRefused() {
        // The sweeper alone is too late.
        final IllegalArgumentException stale = assertThrows(IllegalArgumentException.class,
                () -> RedisOrderIdAllocator.requirePublishWithinReplayWindow(ACK, Duration.ofSeconds(126), PERIOD,
                        WINDOW, 8_000L));
        assertTrue(stale.getMessage().contains("STALE_ORDER_ID"), stale.getMessage());
        // The ack timeout counts too: a publish may take that long. (The previous check left it out.)
        assertThrows(IllegalArgumentException.class, () -> RedisOrderIdAllocator.requirePublishWithinReplayWindow(
                Duration.ofSeconds(101), STALE, PERIOD, WINDOW, 8_000L));
        assertDoesNotThrow(() -> RedisOrderIdAllocator.requirePublishWithinReplayWindow(
                Duration.ofSeconds(100), STALE, PERIOD, WINDOW, 8_000L));
        // The same timeouts that fit at 8,000 ids/s do not fit at 40,000: the window then spans 26.2 s.
        final IllegalArgumentException fast = assertThrows(IllegalArgumentException.class,
                () -> RedisOrderIdAllocator.requirePublishWithinReplayWindow(ACK, STALE, PERIOD, WINDOW, 40_000L));
        assertTrue(fast.getMessage().contains("40000 ids per second"), fast.getMessage());
        assertDoesNotThrow(() -> RedisOrderIdAllocator.requirePublishWithinReplayWindow(
                Duration.ofSeconds(2), Duration.ofSeconds(10), PERIOD, WINDOW, 40_000L));
        // A small window spans 128 ms.
        assertThrows(IllegalArgumentException.class, () -> RedisOrderIdAllocator.requirePublishWithinReplayWindow(
                ACK, STALE, PERIOD, 1L << 10, 8_000L));
    }

    /** The floor in Java is the floor in order_id.lua (the live test compares them against a real Redis). */
    @Test
    void theFloorAdvancesByOneIdEvery125Microseconds() {
        assertEquals(Duration.ofNanos(125_000L), RedisOrderIdAllocator.FLOOR_STEP);
        assertEquals(8_000L, RedisOrderIdAllocator.floorAt(1L, 0L));
        assertEquals(8_001L, RedisOrderIdAllocator.floorAt(1L, 125L));
        assertEquals(15_999L, RedisOrderIdAllocator.floorAt(1L, 999_999L));
        assertEquals(16_000L, RedisOrderIdAllocator.floorAt(2L, 0L));
        // The same number of ids per second as "milliseconds x 8", which the sequence used before.
        assertEquals(1_700_000_000_123L * 8, RedisOrderIdAllocator.floorAt(1_700_000_000L, 123_000L));
        assertThrows(IllegalArgumentException.class, () -> RedisOrderIdAllocator.floorAt(1L, 1_000_000L));
    }

    /**
     * The limit of the self-healing guarantee, stated as a fact rather than discovered by a flaky test: inside
     * one floor step the floor does not move. If the key is lost while the sequence sits exactly on the floor
     * and the next allocation happens within the same step, max(0 + 1, floor) is the id that was issued before.
     * One step later it is not.
     */
    @Test
    void aLossAndAReallocationInsideOneFloorStepRepeatTheIdAndOneStepLaterTheyDoNot() {
        final long seconds = 1_800_000_000L;
        final long issuedOnTheFloor = RedisOrderIdAllocator.floorAt(seconds, 500L);     // step [500, 625) us
        final long afterLossSameStep = Math.max(0L + 1L, RedisOrderIdAllocator.floorAt(seconds, 624L));
        final long afterLossNextStep = Math.max(0L + 1L, RedisOrderIdAllocator.floorAt(seconds, 625L));
        assertEquals(issuedOnTheFloor, afterLossSameStep, "the documented hole: the same id again");
        assertEquals(issuedOnTheFloor + 1L, afterLossNextStep, "one floor step later the id is new");

        // If the sequence was ahead of the clock by L ids, it takes L more steps: that is the other condition.
        final long lead = 40L;
        final long issuedAhead = issuedOnTheFloor + lead;
        assertTrue(RedisOrderIdAllocator.floorAt(seconds, 500L + 125L * lead) <= issuedAhead);
        assertTrue(RedisOrderIdAllocator.floorAt(seconds, 500L + 125L * (lead + 1)) > issuedAhead);
    }

    @Test
    void theRateIsMeasuredAgainstRedisTimeAndTheLeadIsWhatTheSequenceGainedOnTheClock() {
        final AtomicLong nanos = new AtomicLong();
        final RedisOrderIdAllocator ids = new RedisOrderIdAllocator(null, 8_000L, Duration.ofSeconds(36), WINDOW,
                nanos::get);
        final long start = RedisOrderIdAllocator.floorAt(1_800_000_000L, 0L);

        // On the floor at both ends of a 10 s stretch: exactly the floor rate, no lead, no warning.
        ids.observe(new SequenceValue(start, start));
        assertTrue(Double.isNaN(ids.observedIdsPerSecond()));
        ids.observe(new SequenceValue(start + 80_000L, start + 80_000L));
        assertEquals(8_000.0, ids.observedIdsPerSecond());
        assertEquals(0L, ids.lead());
        assertEquals(0L, ids.warningCount());

        // The next 10 s: 200,000 ids were taken while the clock advanced 80,000. 20,000 ids/s, lead 120,000.
        ids.observe(new SequenceValue(start + 280_000L, start + 160_000L));
        assertEquals(20_000.0, ids.observedIdsPerSecond());
        assertEquals(120_000L, ids.lead());
        assertEquals(1L, ids.warningCount(), "above VORTEX_MAX_ORDER_RATE: warned");

        // Not again within the minute, however many allocations follow.
        nanos.addAndGet(Duration.ofSeconds(30).toNanos());
        ids.observe(new SequenceValue(start + 280_001L, start + 160_100L));
        assertEquals(1L, ids.warningCount());
        nanos.addAndGet(Duration.ofSeconds(31).toNanos());
        ids.observe(new SequenceValue(start + 280_002L, start + 160_200L));
        assertEquals(2L, ids.warningCount());
    }

    @Test
    void aLeadThatLeavesNoRoomForALatePublishIsWarnedAboutWhateverTheRate() {
        final AtomicLong nanos = new AtomicLong();
        final RedisOrderIdAllocator ids = new RedisOrderIdAllocator(null, 1_000_000L, Duration.ofSeconds(36), WINDOW,
                nanos::get);
        final long start = RedisOrderIdAllocator.floorAt(1_800_000_000L, 0L);
        ids.observe(new SequenceValue(start, start));
        // 36 s of late publishing needs 288,000 ids of room; a lead of 2^20 - 288,000 leaves exactly none.
        ids.observe(new SequenceValue(start + 100L + WINDOW - 288_001L, start + 100L));
        assertEquals(0L, ids.warningCount(), "one id of room is still room");
        ids.observe(new SequenceValue(start + 200L + WINDOW - 288_000L, start + 200L));
        assertEquals(1L, ids.warningCount());
    }
}
