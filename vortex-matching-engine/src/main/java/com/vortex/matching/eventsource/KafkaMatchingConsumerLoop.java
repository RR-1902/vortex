package com.vortex.matching.eventsource;

import com.vortex.contracts.VortexTopics;
import com.vortex.matching.eventsource.EventSourcedMatchingRunner.InboundRecord;
import com.vortex.matching.snapshot.FileSnapshotStore;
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
 */
public final class KafkaMatchingConsumerLoop implements AutoCloseable {
    private final KafkaConsumer<String, byte[]> consumer;
    private final TopicPartition partition;
    private final EventSourcedMatchingRunner runner;
    private final int snapshotInterval;
    private final EventPublisher publisher;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private volatile long startOffset = -1L;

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
        final Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "512");

        this.consumer = new KafkaConsumer<>(props);
        final int resolved = partitionNumber >= 0
                ? partitionNumber
                : partitionFor(symbol, consumer.partitionsFor(inboundTopic, Duration.ofSeconds(30)).size());
        this.partition = new TopicPartition(inboundTopic, resolved);
        this.publisher = publisher;
        this.runner = new EventSourcedMatchingRunner(
                symbolId, symbol, snapshotStore, publisher, orderCapacity, priceLevelCapacity);
        this.snapshotInterval = snapshotInterval;
    }

    public void run() throws IOException {
        running.set(true);
        final EventSourcedMatchingRunner.SnapshotRestore restore = runner.restoreFromSnapshot();
        consumer.assign(List.of(partition));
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
        runner.saveSnapshot();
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
