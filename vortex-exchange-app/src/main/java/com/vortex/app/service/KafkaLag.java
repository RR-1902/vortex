package com.vortex.app.service;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.LongSupplier;

/**
 * Reads "how far behind" figures from the broker for the {@code /metrics} endpoints.
 *
 * <p>What a scrape can cost, exactly:
 * <ul>
 *   <li>Each figure is cached for one second, so scrapes arriving together share one read.</li>
 *   <li>One read has <b>one deadline of two seconds for all of its broker calls together</b> (a group lag
 *       needs three: committed offsets, the topics' partitions, their end offsets). A broker that does not
 *       answer in that time yields {@code NaN}.</li>
 *   <li><b>No scrape waits for another scrape's read.</b> Only one thread reads a figure at a time; a scrape
 *       that arrives meanwhile gets the previous value at once ({@code NaN} if there is none yet). Nothing is
 *       held locked while the broker is being asked.</li>
 * </ul>
 * So a scrape takes at most two seconds, whatever the broker does and however many scrapes overlap. (Before,
 * each of the three calls had its own two seconds and the object's lock was held throughout, so a scrape could
 * take six seconds and every other scrape queued behind it for that long.)
 */
public final class KafkaLag {
    private static final long CACHE_NANOS = TimeUnit.SECONDS.toNanos(1);
    static final long DEADLINE_NANOS = TimeUnit.SECONDS.toNanos(2);

    private final Admin admin;
    private final LongSupplier nanoClock;
    private final Map<String, Entry> cache = new ConcurrentHashMap<>();

    /** One figure: its last value, when it was read, and whether somebody is reading it right now. */
    private static final class Entry {
        private double value = Double.NaN;
        private long readAtNanos;
        private boolean everRead;
        private boolean reading;
    }

    public KafkaLag(final Admin admin) {
        this(admin, System::nanoTime);
    }

    KafkaLag(final Admin admin, final LongSupplier nanoClock) {
        this.admin = admin;
        this.nanoClock = nanoClock;
    }

    /** The time left of one read's budget; a call that would start after it throws instead of waiting. */
    static final class Deadline {
        private final long endNanos;
        private final LongSupplier clock;

        Deadline(final LongSupplier clock) {
            this.clock = clock;
            this.endNanos = clock.getAsLong() + DEADLINE_NANOS;
        }

        long remainingNanos() throws TimeoutException {
            final long left = endNanos - clock.getAsLong();
            if (left <= 0L) {
                throw new TimeoutException("the broker did not answer within the read's deadline");
            }
            return left;
        }
    }

    /**
     * Records the consumer group has not committed yet, summed over the topics' partitions: log end minus the
     * committed offset (the whole partition if the group has committed nothing there).
     */
    public double groupLag(final String groupId, final Collection<String> topics) {
        return cached("group:" + groupId, deadline -> {
            final Map<TopicPartition, OffsetAndMetadata> committed = admin.listConsumerGroupOffsets(groupId)
                    .partitionsToOffsetAndMetadata().get(deadline.remainingNanos(), TimeUnit.NANOSECONDS);
            final Map<TopicPartition, OffsetSpec> wanted = new HashMap<>();
            for (final var d : admin.describeTopics(topics).allTopicNames()
                    .get(deadline.remainingNanos(), TimeUnit.NANOSECONDS).values()) {
                d.partitions().forEach(p -> wanted.put(new TopicPartition(d.name(), p.partition()), OffsetSpec.latest()));
            }
            final var ends = admin.listOffsets(wanted).all().get(deadline.remainingNanos(), TimeUnit.NANOSECONDS);
            long lag = 0L;
            for (final var e : ends.entrySet()) {
                final OffsetAndMetadata c = committed.get(e.getKey());
                lag += Math.max(0L, e.getValue().offset() - (c == null ? 0L : c.offset()));
            }
            return (double) lag;
        });
    }

    /** The offset the next record written to the partition will get. */
    public double endOffset(final String topic, final int partition) {
        return cached("end:" + topic + "-" + partition, deadline -> {
            final TopicPartition tp = new TopicPartition(topic, partition);
            return (double) admin.listOffsets(Map.of(tp, OffsetSpec.latest())).partitionResult(tp)
                    .get(deadline.remainingNanos(), TimeUnit.NANOSECONDS).offset();
        });
    }

    interface Read {
        double read(Deadline deadline) throws Exception;
    }

    double cached(final String key, final Read read) {
        final Entry entry = cache.computeIfAbsent(key, k -> new Entry());
        synchronized (entry) {
            final boolean fresh = entry.everRead && nanoClock.getAsLong() - entry.readAtNanos < CACHE_NANOS;
            if (fresh || entry.reading) {
                return entry.value; // fresh enough, or someone is asking the broker right now: do not queue
            }
            entry.reading = true;
        }
        double value = Double.NaN;
        try {
            value = read.read(new Deadline(nanoClock));
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (final Exception e) {
            // unreachable broker, timeout, deadline passed: the figure is NaN until the next read
        } finally {
            synchronized (entry) {
                entry.value = value;
                entry.readAtNanos = nanoClock.getAsLong();
                entry.everRead = true;
                entry.reading = false;
            }
        }
        return value;
    }
}
