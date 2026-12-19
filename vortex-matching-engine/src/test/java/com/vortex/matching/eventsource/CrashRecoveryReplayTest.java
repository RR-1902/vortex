package com.vortex.matching.eventsource;

import com.vortex.contracts.BookDiffMessage;
import com.vortex.contracts.OrderCommandMessage;
import com.vortex.contracts.OrderLifecycleMessage;
import com.vortex.contracts.TradeExecutedMessage;
import com.vortex.contracts.VortexWireCodec;
import com.vortex.matching.eventsource.EventSourcedMatchingRunner.InboundRecord;
import com.vortex.matching.eventsource.EventSourcedMatchingRunner.RecoveryReport;
import com.vortex.matching.model.OrderBookSnapshot;
import com.vortex.matching.snapshot.FileSnapshotStore;
import com.vortex.matching.snapshot.FileSnapshotStore.SnapshotCorruptedException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.SplittableRandom;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CrashRecoveryReplayTest {
    private static final int SYM_ID = 1;
    private static final String SYMBOL = "BTC-USD";

    @TempDir
    Path tempDir;

    @Test
    void crashMidLoadRecoversIdenticalStateViaSnapshotPlusDeltaReplay() throws Exception {
        final FileSnapshotStore store = new FileSnapshotStore(tempDir);
        final List<InboundRecord> log = generateWorkloadLog(10_000, 777L);

        // Run live instance, snapshot halfway at offset 4,999, continue through offset 9,999.
        final InMemoryPublisher livePub = new InMemoryPublisher();
        final EventSourcedMatchingRunner live = new EventSourcedMatchingRunner(
                SYM_ID, SYMBOL, store, livePub, 1 << 16, 1 << 12);

        for (int i = 0; i < log.size(); i++) {
            live.applyRecord(log.get(i));
            if (i == 4_999) {
                live.saveSnapshot();
            }
        }
        final OrderBookSnapshot liveFinalState = live.orderBook().snapshot();
        final List<TradeExecutedMessage> expectedDeltaTrades = livePub.trades.stream()
                .filter(t -> t.sequence() >= 5_000L)
                .toList();

        // Simulate hard crash: discard `live` completely, boot a fresh instance from disk snapshot + Kafka log.
        final InMemoryPublisher recoveredPub = new InMemoryPublisher();
        final EventSourcedMatchingRunner recovered = new EventSourcedMatchingRunner(
                SYM_ID, SYMBOL, store, recoveredPub, 1 << 16, 1 << 12);

        final RecoveryReport report = recovered.recover(log);

        assertTrue(report.loadedSnapshot());
        assertFalse(report.snapshotCorrupted());
        assertEquals(5_000L, report.skippedRecords());
        assertEquals(5_000L, report.replayedRecords());
        assertEquals(0L, report.dlqRecords());

        assertEquals(liveFinalState, recovered.orderBook().snapshot(),
                "Recovered order book state must match pre-crash state 100%");
        assertEquals(expectedDeltaTrades, recoveredPub.trades,
                "Delta replay must emit the exact same trades with identical deterministic eventIds");
    }

    @Test
    void corruptedSnapshotFallsBackCleanlyToFullReplay() throws Exception {
        final FileSnapshotStore store = new FileSnapshotStore(tempDir);
        final List<InboundRecord> log = generateWorkloadLog(500, 123L);

        final InMemoryPublisher livePub = new InMemoryPublisher();
        final EventSourcedMatchingRunner live = new EventSourcedMatchingRunner(
                SYM_ID, SYMBOL, store, livePub, 4096, 1024);
        for (final InboundRecord r : log) {
            live.applyRecord(r);
        }
        live.saveSnapshot();
        final OrderBookSnapshot expected = live.orderBook().snapshot();

        // Flip a single byte in the persisted snapshot file.
        final Path snapFile = store.snapshotPath(SYM_ID);
        final byte[] bytes = Files.readAllBytes(snapFile);
        bytes[bytes.length / 2] ^= 0x01;
        Files.write(snapFile, bytes);

        assertThrows(SnapshotCorruptedException.class, () -> store.load(SYM_ID));

        final InMemoryPublisher recoveredPub = new InMemoryPublisher();
        final EventSourcedMatchingRunner recovered = new EventSourcedMatchingRunner(
                SYM_ID, SYMBOL, store, recoveredPub, 4096, 1024);
        final RecoveryReport report = recovered.recover(log);

        assertFalse(report.loadedSnapshot());
        assertTrue(report.snapshotCorrupted());
        assertEquals(0L, report.skippedRecords());
        assertEquals(500L, report.replayedRecords());
        assertEquals(expected, recovered.orderBook().snapshot());
        assertEquals(livePub.trades, recoveredPub.trades);
    }

    @Test
    void malformedPayloadsRouteToDlqWithoutHaltingOrderBook() throws Exception {
        final FileSnapshotStore store = new FileSnapshotStore(tempDir);
        final InMemoryPublisher pub = new InMemoryPublisher();
        final EventSourcedMatchingRunner runner = new EventSourcedMatchingRunner(
                SYM_ID, SYMBOL, store, pub, 1024, 256);

        final byte[] poison = new byte[]{1, 2, 3, 4, 5};
        final byte[] validSell = VortexWireCodec.encodeOrderCommand(new OrderCommandMessage(
                "e1", "NEW_ORDER", SYM_ID, SYMBOL, 1L, 10L, "SELL", "LIMIT", "GTC", "CANCEL_RESTING",
                100_00L, 5L, 1L, 1L));
        final byte[] wrongSymbol = VortexWireCodec.encodeOrderCommand(new OrderCommandMessage(
                "e2", "NEW_ORDER", 99, "ETH-USD", 2L, 10L, "SELL", "LIMIT", "GTC", "CANCEL_RESTING",
                100_00L, 5L, 2L, 2L));
        final byte[] validBuy = VortexWireCodec.encodeOrderCommand(new OrderCommandMessage(
                "e3", "NEW_ORDER", SYM_ID, SYMBOL, 3L, 20L, "BUY", "LIMIT", "GTC", "CANCEL_RESTING",
                100_00L, 5L, 3L, 3L));

        assertFalse(runner.applyRecord(new InboundRecord(0, "bad-1", poison)));
        assertTrue(runner.applyRecord(new InboundRecord(1, SYMBOL, validSell)));
        assertFalse(runner.applyRecord(new InboundRecord(2, "ETH-USD", wrongSymbol)));
        assertTrue(runner.applyRecord(new InboundRecord(3, SYMBOL, validBuy)));

        assertEquals(2, pub.dlqCount);
        assertEquals(1, pub.trades.size());
        assertEquals(0, runner.orderBook().restingOrderCount());
    }

    private static List<InboundRecord> generateWorkloadLog(final int count, final long seed) {
        final SplittableRandom rng = new SplittableRandom(seed);
        final List<InboundRecord> log = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            final long id = i + 1L;
            final int b = rng.nextInt(100);
            final OrderCommandMessage msg;
            if (b < 20 && i > 20) {
                final long cancelId = id - 1L - rng.nextLong(Math.min(id - 1L, 500L));
                msg = new OrderCommandMessage("evt-" + id, "CANCEL_ORDER", SYM_ID, SYMBOL,
                        cancelId, 0L, null, null, null, "NONE", 0L, 0L, id, id);
            } else {
                final String side = rng.nextBoolean() ? "BUY" : "SELL";
                final long acct = rng.nextLong(1, 500);
                final long price = 50_000_00L + rng.nextInt(-100, 101);
                final long qty = rng.nextLong(1, 15);
                final String type = b >= 97 ? "MARKET" : "LIMIT";
                final String tif = b >= 97 ? "IOC" : (b >= 94 ? "IOC" : "GTC");
                msg = new OrderCommandMessage("evt-" + id, "NEW_ORDER", SYM_ID, SYMBOL,
                        id, acct, side, type, tif, "CANCEL_RESTING",
                        type.equals("MARKET") ? ("BUY".equals(side) ? 2L * price * qty : 0L) : price, qty, id, id);
            }
            log.add(new InboundRecord(i, SYMBOL, VortexWireCodec.encodeOrderCommand(msg)));
        }
        return log;
    }

    private static final class InMemoryPublisher implements EventPublisher {
        final List<TradeExecutedMessage> trades = new ArrayList<>();
        final List<OrderLifecycleMessage> events = new ArrayList<>();
        final List<BookDiffMessage> diffs = new ArrayList<>();
        int dlqCount;

        @Override
        public void publishTrade(final String symbol, final TradeExecutedMessage trade) {
            trades.add(trade);
        }

        @Override
        public void publishOrderLifecycle(final String symbol, final OrderLifecycleMessage event) {
            events.add(event);
        }

        @Override
        public void publishBookDiff(final String symbol, final BookDiffMessage diff) {
            diffs.add(diff);
        }

        @Override
        public void publishDlq(final String key, final byte[] rawPayload, final String reason) {
            dlqCount++;
        }
    }
}
