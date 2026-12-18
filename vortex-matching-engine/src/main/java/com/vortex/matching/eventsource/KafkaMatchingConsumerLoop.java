package com.vortex.matching.eventsource;

import com.vortex.contracts.VortexTopics;
import com.vortex.matching.eventsource.EventSourcedMatchingRunner.InboundRecord;
import com.vortex.matching.snapshot.FileSnapshotStore;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Production Kafka 4.4.0 consumer loop assigning a single symbol partition, disabling auto-commit,
 * applying records sequentially to {@link EventSourcedMatchingRunner}, writing periodic checksummed
 * snapshots, and committing offsets only after state and outbound events are durably published.
 */
public final class KafkaMatchingConsumerLoop implements AutoCloseable {
    private final KafkaConsumer<String, byte[]> consumer;
    private final TopicPartition partition;
    private final EventSourcedMatchingRunner runner;
    private final int snapshotInterval;
    private final AtomicBoolean running = new AtomicBoolean(false);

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
        final Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "512");

        this.consumer = new KafkaConsumer<>(props);
        this.partition = new TopicPartition(VortexTopics.ORDERS_INBOUND, partitionNumber);
        this.runner = new EventSourcedMatchingRunner(
                symbolId, symbol, snapshotStore, publisher, orderCapacity, priceLevelCapacity);
        this.snapshotInterval = snapshotInterval;
    }

    public void run() throws IOException {
        running.set(true);
        consumer.assign(List.of(partition));
        final long checkpoint = runner.orderBook().lastProcessedSequence();
        if (checkpoint >= 0L) {
            consumer.seek(partition, checkpoint + 1L);
        }

        long processedSinceSnapshot = 0L;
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
            consumer.commitSync();
        }
        runner.saveSnapshot();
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
