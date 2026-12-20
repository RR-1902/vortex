package com.vortex.matching.snapshot;

import com.vortex.matching.model.OrderBookSnapshot;
import com.vortex.matching.model.OrderBookSnapshot.ReplayWindowState;
import com.vortex.matching.model.OrderBookSnapshot.RestingOrderSnapshot;
import com.vortex.matching.model.Side;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;

/**
 * Crash-safe, SHA-256 checksummed binary snapshot store for {@link OrderBookSnapshot}.
 * Writes to a temporary file, calls {@code fsync} ({@link FileChannel#force(boolean)}),
 * atomically renames over the target snapshot file and then fsyncs the directory, so a crash at any point
 * leaves either the previous snapshot or the new one, never a torn or missing file.
 *
 * <p>Format version 2 appends the order-id replay window (ADR 0011) inside the checksummed payload:
 * <pre>
 *   magic "VXSN" | version | symbolId | lastSequence | lastTradeId | bidCount | askCount
 *   | (bidCount + askCount) x 49-byte order | windowMaxSeen (8) | windowWordCount (4) | words (8 each)
 *   | SHA-256 of everything before it
 * </pre>
 * Version 1 files (no window section) are still read; their window comes back empty.
 */
public final class FileSnapshotStore {
    private static final byte[] MAGIC = {'V', 'X', 'S', 'N'};
    private static final int VERSION_1 = 1;
    private static final int VERSION = 2;
    private static final int HEADER_BYTES = 4 + 4 + 4 + 8 + 8 + 4 + 4; // magic .. askCount
    private static final int WINDOW_HEADER_BYTES = 8 + 4; // maxSeen + word count
    private static final int CHECKSUM_BYTES = 32; // SHA-256
    private static final int ENTRY_BYTES = 8 + 8 + 1 + 8 + 8 + 8 + 8; // 49 bytes per resting order

    private final Path directory;

    public FileSnapshotStore(final Path directory) {
        this.directory = directory;
    }

    public Path snapshotPath(final int symbolId) {
        return directory.resolve("orderbook-sym-" + symbolId + ".snap");
    }

    public void save(final OrderBookSnapshot snapshot) throws IOException {
        Files.createDirectories(directory);
        final byte[] payload = encode(snapshot);
        final byte[] checksum = sha256(payload);

        final Path target = snapshotPath(snapshot.symbolId());
        final Path temp = directory.resolve("orderbook-sym-" + snapshot.symbolId() + ".snap.tmp");

        try (FileChannel ch = FileChannel.open(temp,
                StandardOpenOption.CREATE,
                StandardOpenOption.WRITE,
                StandardOpenOption.TRUNCATE_EXISTING)) {
            writeFully(ch, ByteBuffer.wrap(payload));
            writeFully(ch, ByteBuffer.wrap(checksum));
            ch.force(true);
        }

        try {
            Files.move(temp, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (final AtomicMoveNotSupportedException e) {
            Files.move(temp, target, StandardCopyOption.REPLACE_EXISTING);
        }
        syncDirectory();
    }

    /**
     * The rename is only durable once the directory entry is on disk; without this a power failure can bring
     * back the previous snapshot (or none) although {@code save} returned. Windows cannot open a directory as
     * a channel (and NTFS journals the rename itself), so the failure is ignored there and nowhere else.
     */
    private void syncDirectory() throws IOException {
        try (FileChannel dir = FileChannel.open(directory, StandardOpenOption.READ)) {
            dir.force(true);
        } catch (final IOException e) {
            if (!IS_WINDOWS) {
                throw e;
            }
        }
    }

    private static final boolean IS_WINDOWS =
            System.getProperty("os.name", "").toLowerCase(java.util.Locale.ROOT).startsWith("windows");

    public Optional<OrderBookSnapshot> load(final int symbolId) throws IOException {
        final Path target = snapshotPath(symbolId);
        if (!Files.exists(target)) {
            return Optional.empty();
        }
        final byte[] all = Files.readAllBytes(target);
        if (all.length < HEADER_BYTES + CHECKSUM_BYTES) {
            throw new SnapshotCorruptedException("Snapshot file truncated: " + target);
        }
        final int payloadLen = all.length - CHECKSUM_BYTES;
        final byte[] payload = Arrays.copyOf(all, payloadLen);
        final byte[] storedChecksum = Arrays.copyOfRange(all, payloadLen, all.length);
        final byte[] computedChecksum = sha256(payload);
        if (!MessageDigest.isEqual(storedChecksum, computedChecksum)) {
            throw new SnapshotCorruptedException("Snapshot SHA-256 checksum mismatch: " + target);
        }
        return Optional.of(decode(payload, symbolId));
    }

    private static byte[] encode(final OrderBookSnapshot s) {
        final int totalOrders = s.bids().size() + s.asks().size();
        final ReplayWindowState window = s.replayWindow();
        final ByteBuffer buf = ByteBuffer.allocate(Math.addExact(
                Math.addExact(HEADER_BYTES, Math.multiplyExact(totalOrders, ENTRY_BYTES)),
                Math.addExact(WINDOW_HEADER_BYTES, Math.multiplyExact(window.wordCount(), Long.BYTES))));
        buf.put(MAGIC);
        buf.putInt(VERSION);
        buf.putInt(s.symbolId());
        buf.putLong(s.lastSequence());
        buf.putLong(s.lastTradeId());
        buf.putInt(s.bids().size());
        buf.putInt(s.asks().size());
        for (final RestingOrderSnapshot o : s.bids()) {
            writeOrder(buf, o);
        }
        for (final RestingOrderSnapshot o : s.asks()) {
            writeOrder(buf, o);
        }
        buf.putLong(window.maxSeen());
        buf.putInt(window.wordCount());
        for (int i = 0; i < window.wordCount(); i++) {
            buf.putLong(window.word(i));
        }
        return buf.array();
    }

    private static OrderBookSnapshot decode(final byte[] payload, final int expectedSymbolId) {
        final ByteBuffer buf = ByteBuffer.wrap(payload);
        final byte[] magic = new byte[4];
        buf.get(magic);
        if (!Arrays.equals(magic, MAGIC)) {
            throw new SnapshotCorruptedException("Invalid snapshot magic header");
        }
        final int version = buf.getInt();
        if (version != VERSION && version != VERSION_1) {
            throw new SnapshotCorruptedException("Unsupported snapshot version: " + version);
        }
        final int symbolId = buf.getInt();
        if (symbolId != expectedSymbolId) {
            throw new SnapshotCorruptedException("Symbol mismatch: expected " + expectedSymbolId + ", got " + symbolId);
        }
        final long lastSequence = buf.getLong();
        final long lastTradeId = buf.getLong();
        final int bidCount = buf.getInt();
        final int askCount = buf.getInt();
        if (bidCount < 0 || askCount < 0) {
            throw new SnapshotCorruptedException("Negative order count in snapshot");
        }
        final long orderBytes = ((long) bidCount + askCount) * ENTRY_BYTES;
        if (version == VERSION_1) {
            if (buf.remaining() != orderBytes) {
                throw new SnapshotCorruptedException("Snapshot body length mismatch");
            }
            final List<RestingOrderSnapshot> bids = readOrders(buf, bidCount);
            final List<RestingOrderSnapshot> asks = readOrders(buf, askCount);
            return new OrderBookSnapshot(symbolId, lastSequence, lastTradeId, bids, asks, ReplayWindowState.EMPTY);
        }
        if (buf.remaining() < orderBytes + WINDOW_HEADER_BYTES) {
            throw new SnapshotCorruptedException("Snapshot body length mismatch");
        }
        final List<RestingOrderSnapshot> bids = readOrders(buf, bidCount);
        final List<RestingOrderSnapshot> asks = readOrders(buf, askCount);
        final long windowMaxSeen = buf.getLong();
        final int wordCount = buf.getInt();
        if (windowMaxSeen < 0L || wordCount < 0 || buf.remaining() != (long) wordCount * Long.BYTES) {
            throw new SnapshotCorruptedException("Snapshot replay-window section malformed");
        }
        final long[] words = new long[wordCount];
        buf.asLongBuffer().get(words);
        return new OrderBookSnapshot(symbolId, lastSequence, lastTradeId, bids, asks,
                new ReplayWindowState(windowMaxSeen, words));
    }

    private static void writeOrder(final ByteBuffer buf, final RestingOrderSnapshot o) {
        buf.putLong(o.orderId());
        buf.putLong(o.accountId());
        buf.put((byte) (o.side() == Side.BUY ? 0 : 1));
        buf.putLong(o.price());
        buf.putLong(o.originalQty());
        buf.putLong(o.remainingQty());
        buf.putLong(o.timestampNanos());
    }

    private static List<RestingOrderSnapshot> readOrders(final ByteBuffer buf, final int count) {
        final List<RestingOrderSnapshot> out = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            final long orderId = buf.getLong();
            final long accountId = buf.getLong();
            final byte sideByte = buf.get();
            if (sideByte != 0 && sideByte != 1) {
                throw new SnapshotCorruptedException("Invalid side byte: " + sideByte);
            }
            final Side side = sideByte == 0 ? Side.BUY : Side.SELL;
            final long price = buf.getLong();
            final long origQty = buf.getLong();
            final long remQty = buf.getLong();
            final long ts = buf.getLong();
            out.add(new RestingOrderSnapshot(orderId, accountId, side, price, origQty, remQty, ts));
        }
        return out;
    }

    private static void writeFully(final FileChannel ch, final ByteBuffer buf) throws IOException {
        while (buf.hasRemaining()) {
            ch.write(buf);
        }
    }

    private static byte[] sha256(final byte[] data) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(data);
        } catch (final NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 not available", e);
        }
    }

    public static final class SnapshotCorruptedException extends RuntimeException {
        public SnapshotCorruptedException(final String message) {
            super(message);
        }
    }
}
