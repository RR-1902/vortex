package com.vortex.matching.eventsource;

import com.vortex.contracts.VortexTopics;
import com.vortex.matching.eventsource.EventSourcedMatchingRunner.InboundRecord;
import com.vortex.matching.snapshot.FileSnapshotStore;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.utils.Utils;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Production Kafka 4.4.0 consumer loop for one symbol partition.
 *
 * <p>Recovery contract: the snapshot is the source of truth for where processing stands. On start the
 * book is restored from the latest snapshot and the consumer seeks to {@code snapshot offset + 1}
 * (offset 0 if there is none), ignoring the group's committed offset, which can be ahead of the snapshot
 * after a crash. Records between the snapshot and the crash are replayed; their events are published
 * again with the same deterministic ids, which downstream consumers dedupe ({@code processed_events}).
 * Outbound events are flushed before every snapshot and every offset commit.
 *
 * <p>Fail-stop (ADR 0012): {@link #run()} throws, without saving a snapshot or committing, when
 * <ul>
 *   <li>an outbound event could not be written ({@link PublishFailedException});</li>
 *   <li>the log no longer holds the offset to resume from ({@link LogTruncatedException}), or ends before it
 *       ({@link SnapshotAheadOfLogException});</li>
 *   <li>the position falls out of range later ({@code auto.offset.reset=none} makes Kafka throw instead of
 *       silently jumping to the earliest or latest record).</li>
 * </ul>
 * The process must then exit and be restarted by its supervisor.
 */
public final class KafkaMatchingConsumerLoop implements AutoCloseable {
    private final Consumer<String, byte[]> consumer;
    private final TopicPartition partition;
    private final EventSourcedMatchingRunner runner;
    private final int snapshotInterval;
    private final EventPublisher publisher;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private volatile long startOffset = -1L;
    private static final Duration OFFSET_LOOKUP_TIMEOUT = Duration.ofSeconds(30);

    public KafkaMatchingConsumerLoop(
            final String bootstrapServers,
            final String groupId,
            final int partitionNumber,
            final int symbolId,
            final String symbol,
            final FileSnapshotStore snapshotStore,
            final EventPublisher publisher,
            final int snapshotInterval,
            final int orderCapacity,
            final int priceLevelCapacity) {
        this(bootstrapServers, groupId, VortexTopics.ORDERS_INBOUND, partitionNumber, symbolId, symbol,
                snapshotStore, publisher, snapshotInterval, orderCapacity, priceLevelCapacity);
    }

    public KafkaMatchingConsumerLoop(
            final String bootstrapServers,
            final String groupId,
            final String inboundTopic,
            final int partitionNumber,
            final int symbolId,
            final String symbol,
            final FileSnapshotStore snapshotStore,
            final EventPublisher publisher,
            final int snapshotInterval,
            final int orderCapacity,
            final int priceLevelCapacity) {
        this(newConsumer(bootstrapServers, groupId), inboundTopic, partitionNumber, symbolId, symbol,
                snapshotStore, publisher, snapshotInterval, orderCapacity, priceLevelCapacity);
    }

    /** For tests: any {@link Consumer}, e.g. Kafka's {@code MockConsumer}. */
    KafkaMatchingConsumerLoop(
            final Consumer<String, byte[]> consumer,
            final String inboundTopic,
            final int partitionNumber,
            final int symbolId,
            final String symbol,
            final FileSnapshotStore snapshotStore,
            final EventPublisher publisher,
            final int snapshotInterval,
            final int orderCapacity,
            final int priceLevelCapacity) {
        this.consumer = consumer;
        final int resolved = partitionNumber >= 0
                ? partitionNumber
                : partitionFor(symbol, consumer.partitionsFor(inboundTopic, Duration.ofSeconds(30)).size());
        this.partition = new TopicPartition(inboundTopic, resolved);
        this.publisher = publisher;
        this.runner = new EventSourcedMatchingRunner(
                symbolId, symbol, snapshotStore, publisher, orderCapacity, priceLevelCapacity);
        this.snapshotInterval = snapshotInterval;
    }

    private static Consumer<String, byte[]> newConsumer(final String bootstrapServers, final String groupId) {
        final Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        // "none": if the position ever falls outside the log (records deleted under us), poll() throws
        // instead of silently jumping to the earliest remaining record and building a wrong book.
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "512");
        return new KafkaConsumer<>(props);
    }

    public void run() throws IOException {
        running.set(true);
        final EventSourcedMatchingRunner.SnapshotRestore restore = runner.restoreFromSnapshot();
        final List<TopicPartition> assigned = List.of(partition);
        consumer.assign(assigned);
        validateResume(partition, restore.resumeOffset(),
                consumer.beginningOffsets(assigned, OFFSET_LOOKUP_TIMEOUT).get(partition),
                consumer.endOffsets(assigned, OFFSET_LOOKUP_TIMEOUT).get(partition));
        // Seek explicitly: the group's committed offset may be past the snapshot, and trusting it
        // would silently skip records whose effects exist in no snapshot (lost resting orders).
        consumer.seek(partition, restore.resumeOffset());
        this.startOffset = restore.resumeOffset();

        long processedSinceSnapshot = 0L;
        try {
            while (running.get()) {
                final ConsumerRecords<String, byte[]> records = consumer.poll(Duration.ofMillis(50));
                if (records.isEmpty()) {
                    continue;
                }
                for (final ConsumerRecord<String, byte[]> rec : records) {
                    runner.applyRecord(new InboundRecord(rec.offset(), rec.key(), rec.value()));
                    processedSinceSnapshot++;
                    if (processedSinceSnapshot >= snapshotInterval) {
                        runner.saveSnapshot();
                        processedSinceSnapshot = 0L;
                    }
                }
                publisher.flush(); // outputs durable before the offset says these inputs are done
                consumer.commitSync();
            }
        } catch (final WakeupException e) {
            if (running.get()) {
                throw e; // woken up by someone other than stop()
            }
        }
        // Reached only after a clean stop(). Any other exception (a failed publish above all) has already left
        // this method, so no snapshot can claim records whose events were not written.
        runner.saveSnapshot();
    }

    /**
     * Decides whether replay may start at {@code resumeOffset} given the offsets the partition really holds
     * ({@code beginOffset} = first retained record, {@code endOffset} = offset the next record will get).
     *
     * @throws LogTruncatedException       the records {@code [resumeOffset, beginOffset)} were deleted
     * @throws SnapshotAheadOfLogException the snapshot is past the end of the log
     */
    static void validateResume(
            final TopicPartition partition,
            final long resumeOffset,
            final long beginOffset,
            final long endOffset) {
        if (resumeOffset < beginOffset) {
            throw new LogTruncatedException("Cannot rebuild the order book for " + partition + ": replay must "
                    + "start at offset " + resumeOffset + " but the log now begins at offset " + beginOffset
                    + "; offsets " + resumeOffset + ".." + (beginOffset - 1L) + " (" + (beginOffset - resumeOffset)
                    + " records) were deleted. Refusing to start: restore a snapshot taken at offset "
                    + (beginOffset - 1L) + " or later, or restore the retained log.");
        }
        if (resumeOffset > endOffset) {
            throw new SnapshotAheadOfLogException("Snapshot for " + partition + " is ahead of the log: replay "
                    + "must start at offset " + resumeOffset + " but the log ends at offset " + endOffset
                    + ". Wrong topic or cluster, or the log was lost and recreated. Refusing to start.");
        }
    }

    /**
     * The partition Kafka's default partitioner picks for a record keyed by {@code symbol}: the gateway sends
     * orders keyed by symbol, so the engine for that symbol must read exactly this partition.
     */
    public static int partitionFor(final String symbol, final int partitionCount) {
        return Utils.toPositive(Utils.murmur2(symbol.getBytes(StandardCharsets.UTF_8))) % partitionCount;
    }

    public int partition() {
        return partition.partition();
    }

    /** Offset this run resumed from (snapshot offset + 1, or 0); -1 before {@link #run()} starts. */
    public long startOffset() {
        return startOffset;
    }

    /** Last input offset fully applied to the book; safe to read from any thread. */
    public long lastProcessedOffset() {
        return runner.orderBook().lastProcessedSequence();
    }

    /** The live book; only read it after {@link #run()} has returned. */
    public com.vortex.matching.book.OrderBook orderBook() {
        return runner.orderBook();
    }

    public void stop() {
        running.set(false);
        consumer.wakeup();
    }

    @Override
    public void close() {
        running.set(false);
        consumer.close(Duration.ofSeconds(5));
    }
}
