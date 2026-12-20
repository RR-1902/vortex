package com.vortex.app.service;

import com.vortex.contracts.VortexWireCodec;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Feeds {@link OrderProjection} from the {@code orders.events} topic. It assigns every partition itself and
 * starts at the end of each (no consumer group, no committed offsets): the view is rebuilt from "now" on
 * every gateway start, and any number of gateways can follow the topic independently.
 */
public final class OrderEventsFollower implements Runnable, AutoCloseable {
    private final KafkaConsumer<String, byte[]> consumer;
    private final String topic;
    private final OrderProjection projection;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private volatile boolean following;
    private volatile Throwable failure;

    public OrderEventsFollower(final String bootstrapServers, final String topic, final OrderProjection projection) {
        final Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        // Only reached if the position falls out of range (records deleted under us): carry on from the end.
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
        this.consumer = new KafkaConsumer<>(props);
        this.topic = topic;
        this.projection = projection;
    }

    @Override
    public void run() {
        running.set(true);
        try {
            final List<TopicPartition> partitions = new ArrayList<>();
            for (final PartitionInfo p : consumer.partitionsFor(topic, Duration.ofSeconds(30))) {
                partitions.add(new TopicPartition(topic, p.partition()));
            }
            consumer.assign(partitions);
            consumer.seekToEnd(partitions);
            for (final TopicPartition tp : partitions) {
                consumer.position(tp, Duration.ofSeconds(30)); // seekToEnd is lazy: resolve it before "ready"
            }
            following = true;
            while (running.get()) {
                final ConsumerRecords<String, byte[]> records = consumer.poll(Duration.ofMillis(100));
                for (final ConsumerRecord<String, byte[]> rec : records) {
                    if (VortexWireCodec.messageType(rec.value()) == VortexWireCodec.MessageType.ORDER_LIFECYCLE) {
                        projection.apply(VortexWireCodec.decodeOrderLifecycle(rec.value()));
                    }
                }
            }
        } catch (final WakeupException e) {
            if (running.get()) {
                failure = e;
            }
        } catch (final RuntimeException e) {
            failure = e;
        } finally {
            following = false;
        }
    }

    /** True once positioned at the end of every partition and polling. */
    public boolean following() {
        return following;
    }

    public Throwable failure() {
        return failure;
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
