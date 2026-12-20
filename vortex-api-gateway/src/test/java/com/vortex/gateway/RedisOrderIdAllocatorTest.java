package com.vortex.gateway;

import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** The arithmetic that ties the time-based id floor to the engine's replay window (no Redis needed). */
class RedisOrderIdAllocatorTest {
    private static final long ENGINE_DEFAULT_WINDOW = 1L << 20;

    @Test
    void theDefaultReplayWindowSpansAboutTwoMinutesOfWallTime() {
        assertEquals(Duration.ofMillis(131_072L), RedisOrderIdAllocator.replayWindowSpan(ENGINE_DEFAULT_WINDOW));
        assertThrows(IllegalArgumentException.class, () -> RedisOrderIdAllocator.replayWindowSpan(0L));
    }

    @Test
    void aSweeperThatResumesInsideTheSpanIsAcceptedAndOneThatCannotIsRefused() {
        assertDoesNotThrow(() -> RedisOrderIdAllocator.requireRecoveryWithinReplayWindow(
                Duration.ofSeconds(30), Duration.ofSeconds(1), ENGINE_DEFAULT_WINDOW));
        assertThrows(IllegalArgumentException.class, () -> RedisOrderIdAllocator.requireRecoveryWithinReplayWindow(
                Duration.ofSeconds(131), Duration.ofSeconds(1), ENGINE_DEFAULT_WINDOW));
        assertThrows(IllegalArgumentException.class, () -> RedisOrderIdAllocator.requireRecoveryWithinReplayWindow(
                Duration.ofSeconds(30), Duration.ofSeconds(1), 1L << 10), "a small window spans 128 ms");
    }
}
