package com.vortex.matching.snapshot;

import com.vortex.matching.model.OrderBookSnapshot;
import com.vortex.matching.model.OrderBookSnapshot.ReplayWindowState;
import com.vortex.matching.model.OrderBookSnapshot.RestingOrderSnapshot;
import com.vortex.matching.model.Side;
import com.vortex.matching.snapshot.FileSnapshotStore.SnapshotCorruptedException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class FileSnapshotStoreTest {
    private static final int SYM = 7;
    private static final int ENTRY_BYTES = 49;
    private static final int CHECKSUM_BYTES = 32;

    @TempDir
    Path dir;

    private static final List<RestingOrderSnapshot> BIDS = List.of(
            new RestingOrderSnapshot(11, 100, Side.BUY, 99_00, 5, 5, 1_000),
            new RestingOrderSnapshot(12, 101, Side.BUY, 98_00, 7, 3, 2_000));
    private static final List<RestingOrderSnapshot> ASKS = List.of(
            new RestingOrderSnapshot(13, 102, Side.SELL, 101_00, 6, 6, 3_000));

    @Test
    void versionTwoRoundTripsTheReplayWindow() throws Exception {
        final long[] words = {0x8000_0000_0000_0001L, 0L, -1L, 0x00FF_00FF_00FF_00FFL};
        final OrderBookSnapshot saved = new OrderBookSnapshot(SYM, 41L, 9L, BIDS, ASKS,
                new ReplayWindowState(123_456_789L, words));
        final FileSnapshotStore store = new FileSnapshotStore(dir);

        store.save(saved);
        final OrderBookSnapshot loaded = store.load(SYM).orElseThrow();

        assertEquals(saved, loaded);
        assertEquals(123_456_789L, loaded.replayWindow().maxSeen());
        assertArrayEquals(words, loaded.replayWindow().words());
        assertEquals(2, versionOf(store.snapshotPath(SYM)));
        assertFalse(Files.exists(dir.resolve("orderbook-sym-" + SYM + ".snap.tmp")), "temp file must be renamed away");
    }

    @Test
    void emptyWindowRoundTrips() throws Exception {
        final OrderBookSnapshot saved = new OrderBookSnapshot(SYM, 41L, 9L, BIDS, ASKS);
        final FileSnapshotStore store = new FileSnapshotStore(dir);
        store.save(saved);
        final OrderBookSnapshot loaded = store.load(SYM).orElseThrow();
        assertEquals(saved, loaded);
        assertTrue(loaded.replayWindow().isEmpty());
    }

    @Test
    void savingAgainReplacesThePreviousSnapshot() throws Exception {
        final FileSnapshotStore store = new FileSnapshotStore(dir);
        store.save(new OrderBookSnapshot(SYM, 1L, 0L, BIDS, List.of(), new ReplayWindowState(12L, new long[]{1L})));
        final OrderBookSnapshot second = new OrderBookSnapshot(SYM, 2L, 1L, List.of(), ASKS,
                new ReplayWindowState(13L, new long[]{3L}));
        store.save(second);
        assertEquals(second, store.load(SYM).orElseThrow());
    }

    @Test
    void versionOneFileWithoutAWindowSectionStillLoads() throws Exception {
        // Exactly what the previous release wrote: header, orders, checksum. No window section.
        final ByteBuffer buf = ByteBuffer.allocate(4 + 4 + 4 + 8 + 8 + 4 + 4 + 3 * ENTRY_BYTES);
        buf.put(new byte[]{'V', 'X', 'S', 'N'});
        buf.putInt(1);
        buf.putInt(SYM);
        buf.putLong(41L);
        buf.putLong(9L);
        buf.putInt(BIDS.size());
        buf.putInt(ASKS.size());
        for (final RestingOrderSnapshot o : BIDS) {
            putOrder(buf, o);
        }
        for (final RestingOrderSnapshot o : ASKS) {
            putOrder(buf, o);
        }
        final byte[] payload = buf.array();
        final FileSnapshotStore store = new FileSnapshotStore(dir);
        Files.write(store.snapshotPath(SYM), concat(payload, MessageDigest.getInstance("SHA-256").digest(payload)));

        final OrderBookSnapshot loaded = store.load(SYM).orElseThrow();

        assertEquals(new OrderBookSnapshot(SYM, 41L, 9L, BIDS, ASKS, ReplayWindowState.EMPTY), loaded);
        assertTrue(loaded.replayWindow().isEmpty());
    }

    @Test
    void aFlippedBitInTheWindowSectionFailsTheChecksum() throws Exception {
        final long[] words = new long[16];
        words[3] = 0x10L;
        final FileSnapshotStore store = new FileSnapshotStore(dir);
        store.save(new OrderBookSnapshot(SYM, 41L, 9L, BIDS, ASKS, new ReplayWindowState(1_000L, words)));

        final Path file = store.snapshotPath(SYM);
        final byte[] bytes = Files.readAllBytes(file);
        final int windowWordsStart = bytes.length - CHECKSUM_BYTES - words.length * Long.BYTES;
        bytes[windowWordsStart + 5 * Long.BYTES] ^= 0x01; // would silently mark one more id as "already seen"
        Files.write(file, bytes);

        assertThrows(SnapshotCorruptedException.class, () -> store.load(SYM));
    }

    @Test
    void aWindowSectionWhoseLengthDoesNotMatchItsWordCountIsRejected() throws Exception {
        final FileSnapshotStore store = new FileSnapshotStore(dir);
        store.save(new OrderBookSnapshot(SYM, 41L, 9L, BIDS, ASKS, new ReplayWindowState(1_000L, new long[16])));
        final Path file = store.snapshotPath(SYM);
        final byte[] bytes = Files.readAllBytes(file);

        // Drop the last window word and re-checksum: the checksum is valid, the structure is not.
        final byte[] payload = java.util.Arrays.copyOf(bytes, bytes.length - CHECKSUM_BYTES - Long.BYTES);
        Files.write(file, concat(payload, MessageDigest.getInstance("SHA-256").digest(payload)));

        assertThrows(SnapshotCorruptedException.class, () -> store.load(SYM));
    }

    @Test
    void replayWindowStateComparesByContentAndNeverSharesItsArray() {
        final long[] words = {1L, 2L};
        final ReplayWindowState a = new ReplayWindowState(5L, words);
        words[0] = 99L;
        assertEquals(1L, a.word(0));
        a.words()[1] = 99L;
        assertEquals(2L, a.word(1));

        assertEquals(new ReplayWindowState(5L, new long[]{1L, 2L}), a);
        assertEquals(new ReplayWindowState(5L, new long[]{1L, 2L}).hashCode(), a.hashCode());
        assertFalse(a.equals(new ReplayWindowState(5L, new long[]{1L, 3L})));
        assertFalse(a.equals(new ReplayWindowState(6L, new long[]{1L, 2L})));
        // "Nothing seen" is one state however big the (all-zero) bitmap is.
        assertEquals(ReplayWindowState.EMPTY, new ReplayWindowState(0L, new long[4]));
        assertEquals(ReplayWindowState.EMPTY.hashCode(), new ReplayWindowState(0L, new long[4]).hashCode());
    }

    private static int versionOf(final Path file) throws Exception {
        return ByteBuffer.wrap(Files.readAllBytes(file)).getInt(4);
    }

    private static void putOrder(final ByteBuffer buf, final RestingOrderSnapshot o) {
        buf.putLong(o.orderId());
        buf.putLong(o.accountId());
        buf.put((byte) (o.side() == Side.BUY ? 0 : 1));
        buf.putLong(o.price());
        buf.putLong(o.originalQty());
        buf.putLong(o.remainingQty());
        buf.putLong(o.timestampNanos());
    }

    private static byte[] concat(final byte[] a, final byte[] b) {
        final byte[] out = java.util.Arrays.copyOf(a, a.length + b.length);
        System.arraycopy(b, 0, out, a.length, b.length);
        return out;
    }
}
