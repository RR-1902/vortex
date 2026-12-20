package com.vortex.contracts.kafka;

import com.vortex.contracts.kafka.StrictOffsets.LogTruncatedException;
import com.vortex.contracts.kafka.StrictOffsets.OffsetAheadOfLogException;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class StrictOffsetsTest {
    private static final TopicPartition TP = new TopicPartition("settlement.events", 0);

    private final MockConsumer<String, byte[]> consumer = new MockConsumer<>("none");
    private final StrictOffsets offsets = new StrictOffsets(consumer, "settlement consumer");

    private void log(final long begin, final long end) {
        consumer.assign(List.of(TP));
        consumer.updateBeginningOffsets(Map.of(TP, begin));
        consumer.updateEndOffsets(Map.of(TP, end));
    }

    @Test
    void aFirstStartBeginsAtOffsetZero() {
        log(0L, 500L);
        offsets.onPartitionsAssigned(List.of(TP));
        assertEquals(0L, consumer.position(TP));
        assertTrue(offsets.assigned());
    }

    @Test
    void aFirstStartOnALogWhoseBeginningWasDeletedIsRefused() {
        log(120L, 500L);
        final LogTruncatedException e =
                assertThrows(LogTruncatedException.class, () -> offsets.onPartitionsAssigned(List.of(TP)));
        assertTrue(e.getMessage().contains("settlement.events-0"), e.getMessage());
        assertTrue(e.getMessage().contains("offsets 0..119 (120 records) were deleted"), e.getMessage());
        assertFalse(offsets.assigned());
    }

    @Test
    void aCommittedOffsetIsResumedWithoutSeeking() {
        log(0L, 500L);
        consumer.commitSync(Map.of(TP, new OffsetAndMetadata(321L)));
        offsets.onPartitionsAssigned(List.of(TP));
        assertTrue(offsets.assigned());
        assertEquals(321L, StrictOffsets.decideStart("x", TP, 321L, 0L, 500L));
        // Caught up exactly at the end, and resuming exactly at a truncation point, are both fine.
        assertEquals(500L, StrictOffsets.decideStart("x", TP, 500L, 0L, 500L));
        assertEquals(120L, StrictOffsets.decideStart("x", TP, 120L, 120L, 500L));
    }

    @Test
    void aCommittedOffsetInsideTheDeletedRangeIsRefused() {
        log(400L, 500L);
        consumer.commitSync(Map.of(TP, new OffsetAndMetadata(321L)));
        final LogTruncatedException e =
                assertThrows(LogTruncatedException.class, () -> offsets.onPartitionsAssigned(List.of(TP)));
        assertTrue(e.getMessage().contains("offsets 321..399 (79 records) were deleted"), e.getMessage());
        assertFalse(offsets.assigned());
    }

    @Test
    void aCommittedOffsetBeyondTheEndOfTheLogIsRefused() {
        log(0L, 10L);
        consumer.commitSync(Map.of(TP, new OffsetAndMetadata(321L)));
        assertThrows(OffsetAheadOfLogException.class, () -> offsets.onPartitionsAssigned(List.of(TP)));
    }

    @Test
    void losingTheAssignmentIsNotReady() {
        log(0L, 5L);
        offsets.onPartitionsAssigned(List.of(TP));
        offsets.onPartitionsRevoked(List.of(TP));
        assertFalse(offsets.assigned());
        offsets.onPartitionsAssigned(List.of(TP));
        assertTrue(offsets.assigned());
        offsets.onPartitionsLost(List.of(TP));
        assertFalse(offsets.assigned());
    }
}
