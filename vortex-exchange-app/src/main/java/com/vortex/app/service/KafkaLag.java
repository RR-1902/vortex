package com.vortex.app.service;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Reads "how far behind" figures from the broker for the {@code /metrics} endpoints. Each answer is cached
 * for a second, so a scrape (or several at once) costs at most one broker round trip per figure, and a broker
 * that does not answer within two seconds yields {@code NaN} instead of a hung scrape.
 */
public final class KafkaLag {
    private static final long CACHE_NANOS = TimeUnit.SECONDS.toNanos(1);
    private static final long TIMEOUT_SECONDS = 2L;

    private final Admin admin;
    private final Map<String, Cached> cache = new HashMap<>();

    private record Cached(double value, long readAtNanos) {
    }

    public KafkaLag(final Admin admin) {
        this.admin = admin;
    }

    /**
     * Records the consumer group has not committed yet, summed over the topics' partitions: log end minus the
     * committed offset (the whole partition if the group has committed nothing there).
     */
    public synchronized double groupLag(final String groupId, final Collection<String> topics) {
        return cached("group:" + groupId, () -> {
            final Map<TopicPartition, OffsetAndMetadata> committed = admin.listConsumerGroupOffsets(groupId)
                    .partitionsToOffsetAndMetadata().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            final Map<TopicPartition, OffsetSpec> wanted = new HashMap<>();
            for (final var d : admin.describeTopics(topics).allTopicNames()
                    .get(TIMEOUT_SECONDS, TimeUnit.SECONDS).values()) {
                d.partitions().forEach(p -> wanted.put(new TopicPartition(d.name(), p.partition()), OffsetSpec.latest()));
            }
            final var ends = admin.listOffsets(wanted).all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            long lag = 0L;
            for (final var e : ends.entrySet()) {
                final OffsetAndMetadata c = committed.get(e.getKey());
                lag += Math.max(0L, e.getValue().offset() - (c == null ? 0L : c.offset()));
            }
            return (double) lag;
        });
    }

    /** The offset the next record written to the partition will get. */
    public synchronized double endOffset(final String topic, final int partition) {
        return cached("end:" + topic + "-" + partition, () -> {
            final TopicPartition tp = new TopicPartition(topic, partition);
            return (double) admin.listOffsets(Map.of(tp, OffsetSpec.latest())).partitionResult(tp)
                    .get(TIMEOUT_SECONDS, TimeUnit.SECONDS).offset();
        });
    }

    private interface Read {
        double read() throws Exception;
    }

    private double cached(final String key, final Read read) {
        final long now = System.nanoTime();
        final Cached hit = cache.get(key);
        if (hit != null && now - hit.readAtNanos() < CACHE_NANOS) {
            return hit.value();
        }
        double value;
        try {
            value = read.read();
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            value = Double.NaN;
        } catch (final Exception e) {
            value = Double.NaN;
        }
        cache.put(key, new Cached(value, now));
        return value;
    }
}
