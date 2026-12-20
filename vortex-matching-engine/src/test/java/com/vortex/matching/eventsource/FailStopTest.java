package com.vortex.matching.eventsource;

import com.vortex.contracts.BookDiffMessage;
import com.vortex.contracts.OrderCommandMessage;
import com.vortex.contracts.OrderLifecycleMessage;
import com.vortex.contracts.TradeExecutedMessage;
import com.vortex.contracts.VortexWireCodec;
import com.vortex.matching.eventsource.EventSourcedMatchingRunner.InboundRecord;
import com.vortex.matching.model.OrderBookSnapshot;
import com.vortex.matching.snapshot.FileSnapshotStore;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.clients.consumer.OffsetOutOfRangeException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ADR 0012: the engine never snapshots or commits past an event it failed to publish, and never starts
 * replaying from a log that does not contain the offset it must resume from.
 */
@Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD) // a loop that wrongly keeps polling must fail, not hang
class FailStopTest {
    private static final int SYM_ID = 1;
    private static final String SYMBOL = "BTC-USD";
    private static final String TOPIC = "orders.inbound";
    private static final TopicPartition TP = new TopicPartition(TOPIC, 0);

    @TempDir
    Path tempDir;

    // ---- runner level -------------------------------------------------------------------------------------

    @Test
    void saveSnapshotFlushesFirstAndWritesNothingWhenTheFlushFails() throws Exception {
        final FileSnapshotStore store = new FileSnapshotStore(tempDir);
        final TestPublisher publisher = new TestPublisher(store.snapshotPath(SYM_ID));
        final EventSourcedMatchingRunner runner = new EventSourcedMatchingRunner(
                SYM_ID, SYMBOL, store, publisher, 1024, 256);
        runner.applyRecord(new InboundRecord(0, SYMBOL, order(1, "SELL", 5)));
        runner.applyRecord(new InboundRecord(1, SYMBOL, order(2, "BUY", 5)));
        assertEquals(1, publisher.trades);

        publisher.failFlush = true;
        assertThrows(PublishFailedException.class, runner::saveSnapshot);
        assertThrows(PublishFailedException.class, runner::saveSnapshot);
        assertFalse(Files.exists(store.snapshotPath(SYM_ID)), "no snapshot may claim events that were not written");
        assertTrue(store.load(SYM_ID).isEmpty());

        // Control: with a healthy publisher the same call flushes, then writes.
        publisher.failFlush = false;
        runner.saveSnapshot();
        assertEquals(3, publisher.flushCalls);
        assertFalse(publisher.snapshotExistedAtAnyFlush, "flush must happen before the snapshot file appears");
        assertEquals(1L, store.load(SYM_ID).orElseThrow().lastSequence());
    }

    // ---- loop level ---------------------------------------------------------------------------------------

    @Test
    void failedFlushAfterABatchStopsTheLoopWithoutSnapshotOrCommit() throws Exception {
        final FileSnapshotStore store = new FileSnapshotStore(tempDir);
        final TestPublisher publisher = new TestPublisher(store.snapshotPath(SYM_ID));
        publisher.failFlush = true;
        final MockConsumer<String, byte[]> consumer = consumerWithLog(0L, 3L);
        consumer.schedulePollTask(() -> addOrders(consumer, 0, 3));
        final KafkaMatchingConsumerLoop loop = loop(consumer, store, publisher, 1_000);

        assertThrows(PublishFailedException.class, loop::run);

        assertEquals(2L, loop.lastProcessedOffset(), "the batch was matched in memory");
        assertEquals(1, publisher.flushCalls, "stopped at the first failed flush; no final snapshot attempt");
        assertFalse(Files.exists(store.snapshotPath(SYM_ID)));
        assertNull(consumer.committed(Set.of(TP)).get(TP), "offset must not be committed past unpublished events");

        loop.close();
        assertTrue(consumer.closed());
    }

    @Test
    void failedFlushAtASnapshotPointStopsTheLoopWithoutSnapshotOrCommit() throws Exception {
        final FileSnapshotStore store = new FileSnapshotStore(tempDir);
        final TestPublisher publisher = new TestPublisher(store.snapshotPath(SYM_ID));
        publisher.failFlush = true;
        final MockConsumer<String, byte[]> consumer = consumerWithLog(0L, 3L);
        consumer.schedulePollTask(() -> addOrders(consumer, 0, 3));
        final KafkaMatchingConsumerLoop loop = loop(consumer, store, publisher, 2); // snapshot due after 2 records

        assertThrows(PublishFailedException.class, loop::run);

        assertEquals(1L, loop.lastProcessedOffset(), "stopped at the snapshot point, mid-batch");
        assertFalse(Files.exists(store.snapshotPath(SYM_ID)));
        assertNull(consumer.committed(Set.of(TP)).get(TP));
        loop.close();
    }

    @Test
    void cleanStopStillSnapshotsAndCommits() throws Exception {
        final FileSnapshotStore store = new FileSnapshotStore(tempDir);
        final TestPublisher publisher = new TestPublisher(store.snapshotPath(SYM_ID));
        final MockConsumer<String, byte[]> consumer = consumerWithLog(0L, 3L);
        final KafkaMatchingConsumerLoop loop = loop(consumer, store, publisher, 1_000);
        consumer.schedulePollTask(() -> addOrders(consumer, 0, 3));
        consumer.schedulePollTask(loop::stop);

        loop.run();

        assertEquals(0L, loop.startOffset());
        assertEquals(2L, store.load(SYM_ID).orElseThrow().lastSequence());
        assertEquals(3L, consumer.committed(Set.of(TP)).get(TP).offset());
        loop.close();
    }

    @Test
    void refusesToStartWhenTheLogNoLongerHoldsTheResumeOffset() throws Exception {
        final FileSnapshotStore store = new FileSnapshotStore(tempDir);
        final TestPublisher publisher = new TestPublisher(store.snapshotPath(SYM_ID));
        final MockConsumer<String, byte[]> consumer = consumerWithLog(5L, 9L); // offsets 0..4 deleted by retention
        final KafkaMatchingConsumerLoop loop = loop(consumer, store, publisher, 1_000);
        consumer.schedulePollTask(() -> addOrders(consumer, 5, 9)); // what a silent reset to "earliest" would replay
        consumer.schedulePollTask(loop::stop);                      // so a wrongly started loop ends, and fails here

        final LogTruncatedException e = assertThrows(LogTruncatedException.class, loop::run);

        assertTrue(e.getMessage().contains("offsets 0..4"), e.getMessage());
        assertEquals(-1L, loop.lastProcessedOffset(), "not a single record may be applied");
        assertEquals(0, publisher.published, "nothing may be published from a book built on a truncated log");
        assertFalse(Files.exists(store.snapshotPath(SYM_ID)));
        loop.close();
    }

    @Test
    void startsFromASnapshotThatCoversTheDeletedPrefix() throws Exception {
        final FileSnapshotStore store = new FileSnapshotStore(tempDir);
        store.save(new OrderBookSnapshot(SYM_ID, 4L, 0L, List.of(), List.of())); // processed through offset 4
        final TestPublisher publisher = new TestPublisher(store.snapshotPath(SYM_ID));
        final MockConsumer<String, byte[]> consumer = consumerWithLog(5L, 9L);
        final KafkaMatchingConsumerLoop loop = loop(consumer, store, publisher, 1_000);
        consumer.schedulePollTask(() -> addOrders(consumer, 5, 9));
        consumer.schedulePollTask(loop::stop);

        loop.run();

        assertEquals(5L, loop.startOffset());
        assertEquals(8L, loop.lastProcessedOffset());
        loop.close();
    }

    @Test
    void refusesToStartWhenTheSnapshotIsAheadOfTheLog() throws Exception {
        final FileSnapshotStore store = new FileSnapshotStore(tempDir);
        store.save(new OrderBookSnapshot(SYM_ID, 99L, 0L, List.of(), List.of())); // resume offset 100
        final byte[] snapshotBefore = Files.readAllBytes(store.snapshotPath(SYM_ID));
        final TestPublisher publisher = new TestPublisher(tempDir.resolve("unused"));
        final MockConsumer<String, byte[]> consumer = consumerWithLog(0L, 10L);
        final KafkaMatchingConsumerLoop loop = loop(consumer, store, publisher, 1_000);
        consumer.schedulePollTask(loop::stop); // so a wrongly started loop ends, and fails here

        final SnapshotAheadOfLogException e = assertThrows(SnapshotAheadOfLogException.class, loop::run);

        assertTrue(e.getMessage().contains("offset 100") && e.getMessage().contains("ends at offset 10"), e.getMessage());
        assertEquals(0, publisher.published);
        assertArrayEquals(snapshotBefore, Files.readAllBytes(store.snapshotPath(SYM_ID)), "snapshot left untouched");
        loop.close();
    }

    @Test
    void anOutOfRangePositionDuringTheRunStopsTheLoopWithoutSnapshot() throws Exception {
        final FileSnapshotStore store = new FileSnapshotStore(tempDir);
        final TestPublisher publisher = new TestPublisher(store.snapshotPath(SYM_ID));
        final MockConsumer<String, byte[]> consumer = consumerWithLog(0L, 3L);
        // What a real consumer with auto.offset.reset=none throws when its position was deleted under it.
        consumer.setPollException(new OffsetOutOfRangeException(Map.of(TP, 0L)));
        final KafkaMatchingConsumerLoop loop = loop(consumer, store, publisher, 1_000);

        assertThrows(OffsetOutOfRangeException.class, loop::run);

        assertFalse(Files.exists(store.snapshotPath(SYM_ID)));
        assertEquals(0, publisher.flushCalls);
        loop.close();
    }

    // ---- the pure decision --------------------------------------------------------------------------------

    @Test
    void validateResumeAcceptsAnyOffsetTheLogHoldsIncludingItsEnd() {
        KafkaMatchingConsumerLoop.validateResume(TP, 0L, 0L, 0L);     // brand-new empty topic
        KafkaMatchingConsumerLoop.validateResume(TP, 0L, 0L, 500L);   // no snapshot, full log
        KafkaMatchingConsumerLoop.validateResume(TP, 120L, 100L, 500L);
        KafkaMatchingConsumerLoop.validateResume(TP, 100L, 100L, 500L); // first retained record
        KafkaMatchingConsumerLoop.validateResume(TP, 500L, 100L, 500L); // fully caught up
    }

    @Test
    void validateResumeRejectsATruncatedLog() {
        final LogTruncatedException e = assertThrows(LogTruncatedException.class,
                () -> KafkaMatchingConsumerLoop.validateResume(TP, 41L, 100L, 500L));
        assertTrue(e.getMessage().contains("offsets 41..99"), e.getMessage());
        assertTrue(e.getMessage().contains("59 records"), e.getMessage());
        assertTrue(e.getMessage().contains(TP.toString()), e.getMessage());
        assertThrows(LogTruncatedException.class, () -> KafkaMatchingConsumerLoop.validateResume(TP, 0L, 1L, 1L));
    }

    @Test
    void validateResumeRejectsASnapshotAheadOfTheLog() {
        final SnapshotAheadOfLogException e = assertThrows(SnapshotAheadOfLogException.class,
                () -> KafkaMatchingConsumerLoop.validateResume(TP, 501L, 100L, 500L));
        assertTrue(e.getMessage().contains("501") && e.getMessage().contains("500"), e.getMessage());
    }

    // ---- helpers ------------------------------------------------------------------------------------------

    private static MockConsumer<String, byte[]> consumerWithLog(final long begin, final long end) {
        final MockConsumer<String, byte[]> consumer = new MockConsumer<>("none");
        consumer.updateBeginningOffsets(Map.of(TP, begin));
        consumer.updateEndOffsets(Map.of(TP, end));
        return consumer;
    }

    /** Alternating SELL/BUY limit orders at one price, ids = offset + 1, so every second record trades. */
    private static void addOrders(final MockConsumer<String, byte[]> consumer, final long from, final long to) {
        for (long offset = from; offset < to; offset++) {
            consumer.addRecord(new ConsumerRecord<>(TOPIC, 0, offset, SYMBOL,
                    order(offset + 1, offset % 2 == 0 ? "SELL" : "BUY", 5)));
        }
    }

    private static byte[] order(final long id, final String side, final long qty) {
        return VortexWireCodec.encodeOrderCommand(new OrderCommandMessage("e" + id, "NEW_ORDER", SYM_ID, SYMBOL,
                id, "SELL".equals(side) ? 10L : 20L, side, "LIMIT", "GTC", "CANCEL_RESTING", 100_00L, qty, id, id));
    }

    private static KafkaMatchingConsumerLoop loop(
            final MockConsumer<String, byte[]> consumer,
            final FileSnapshotStore store,
            final EventPublisher publisher,
            final int snapshotInterval) {
        return new KafkaMatchingConsumerLoop(consumer, TOPIC, 0, SYM_ID, SYMBOL, store, publisher,
                snapshotInterval, 1024, 256);
    }

    /** Publisher whose flush can be made to fail the way {@link KafkaEventPublisher} fails: stickily. */
    private static final class TestPublisher implements EventPublisher {
        private final Path snapshotFile;
        boolean failFlush;
        boolean snapshotExistedAtAnyFlush;
        int flushCalls;
        int published;
        int trades;

        TestPublisher(final Path snapshotFile) {
            this.snapshotFile = snapshotFile;
        }

        @Override
        public void publishTrade(final String symbol, final TradeExecutedMessage trade) {
            published++;
            trades++;
        }

        @Override
        public void publishOrderLifecycle(final String symbol, final OrderLifecycleMessage event) {
            published++;
        }

        @Override
        public void publishBookDiff(final String symbol, final BookDiffMessage diff) {
            published++;
        }

        @Override
        public void publishDlq(final String key, final byte[] rawPayload, final String reason) {
            published++;
        }

        @Override
        public void flush() {
            flushCalls++;
            snapshotExistedAtAnyFlush |= Files.exists(snapshotFile);
            if (failFlush) {
                throw new PublishFailedException("injected", new RuntimeException("broker gone"));
            }
        }
    }
}
