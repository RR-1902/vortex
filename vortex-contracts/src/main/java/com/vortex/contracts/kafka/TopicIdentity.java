package com.vortex.contracts.kafka;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.TopicDescription;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;

/**
 * Detects that a topic a consumer of the system of record reads was deleted and created again.
 *
 * <p>{@link StrictOffsets} refuses a committed offset beyond the end of the log, but that cannot fire after a
 * recreate: Kafka deletes a group's committed offsets together with the topic, so the group looks like it is
 * starting for the first time and begins at offset 0 of the new, unrelated log. Its store (the ledger, the risk
 * store) still reflects the old one. Every topic has an id that changes when it is recreated, so the consumer
 * records the id it read from, in its own store, and refuses to start when the topic's id is no longer the one
 * recorded (ADR 0018, third review M2).
 *
 * <p>The first start of a consumer with this check records the ids it finds (trust on first use): an upgrade of a
 * running deployment, or a store rebuilt without the record.
 */
public final class TopicIdentity {
    private static final long TIMEOUT_SECONDS = 30L;

    /** Where a consumer keeps the topic ids it read from: PostgreSQL for settlement, Redis for risk sync. */
    public interface Store {
        Optional<String> recorded(String topic) throws Exception;

        void record(String topic, String topicId) throws Exception;
    }

    /** The topic is not the one this consumer's store was built from. */
    public static final class TopicRecreatedException extends IllegalStateException {
        private static final long serialVersionUID = 1L;

        public TopicRecreatedException(final String message) {
            super(message);
        }
    }

    private TopicIdentity() {
    }

    /**
     * Compares each topic's id with the recorded one; records the ids of topics that have none yet.
     *
     * @param actual topic name to its current id ({@link #ids})
     * @return the topics recorded now for the first time
     * @throws TopicRecreatedException if a topic's id differs from the recorded one; nothing is recorded then
     */
    public static List<String> verify(final String who, final Map<String, String> actual, final Store store)
            throws Exception {
        final Map<String, String> sorted = new TreeMap<>(actual);
        final List<String> unrecorded = new ArrayList<>();
        for (final Map.Entry<String, String> e : sorted.entrySet()) {
            final Optional<String> recorded = store.recorded(e.getKey());
            if (recorded.isEmpty()) {
                unrecorded.add(e.getKey());
            } else if (!recorded.get().equals(e.getValue())) {
                throw new TopicRecreatedException("Refusing to start the " + who + ": topic " + e.getKey()
                        + " has id " + e.getValue() + " but this consumer's store was built from the topic with id "
                        + recorded.get() + ". The topic was deleted and created again (or this points at another "
                        + "cluster): Kafka deleted the group's offsets with it, so the consumer would start at offset "
                        + "0 of a log its store has never seen. See runbook 6.13.");
            }
        }
        for (final String topic : unrecorded) {
            store.record(topic, sorted.get(topic));
        }
        return unrecorded;
    }

    /** The current id of each topic. */
    public static Map<String, String> ids(final Admin admin, final Collection<String> topics) throws Exception {
        final Map<String, String> out = new TreeMap<>();
        for (final TopicDescription d : admin.describeTopics(topics).allTopicNames()
                .get(TIMEOUT_SECONDS, TimeUnit.SECONDS).values()) {
            out.put(d.name(), d.topicId().toString());
        }
        return out;
    }
}
