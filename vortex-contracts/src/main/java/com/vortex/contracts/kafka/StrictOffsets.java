package com.vortex.contracts.kafka;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

import java.time.Duration;
import java.util.Collection;
import java.util.Map;
import java.util.Set;

/**
 * Where a consumer of a system-of-record topic may start, decided explicitly instead of by
 * {@code auto.offset.reset}. Use it as the rebalance listener of a consumer configured with
 * {@code auto.offset.reset=none}.
 *
 * <p>{@code earliest} and {@code latest} both hide data loss. If the start of the topic was deleted (retention
 * misconfigured, records deleted by hand), {@code earliest} silently begins at the first record that is left;
 * if a group's committed offset points into the deleted range, the consumer silently jumps. For the ledger and
 * the risk store every skipped event is a wrong balance, so the rule here is the engine's (ADR 0012): refuse.
 * <ul>
 *   <li><b>No committed offset</b> (the group's first start): begin at the first offset, which must be 0. If
 *       the log begins later, records this consumer has never applied are gone: {@link LogTruncatedException}.</li>
 *   <li><b>A committed offset below the log's first offset</b>: the records in between were deleted before this
 *       consumer applied them: {@link LogTruncatedException}.</li>
 *   <li><b>A committed offset beyond the log's end</b>: the topic was lost and recreated, or this is the wrong
 *       cluster: {@link OffsetAheadOfLogException}.</li>
 *   <li>Otherwise the consumer resumes at its committed offset.</li>
 * </ul>
 * The exceptions leave {@code poll()} (Kafka rethrows what a rebalance listener throws), so the consumer's
 * loop fail-stops like on any other error. With {@code none}, a position that later falls out of range makes
 * {@code poll()} throw as well, instead of resetting.
 *
 * <p>{@link #assigned()} is for readiness probes: true while the consumer holds an assignment that passed
 * these checks.
 */
public final class StrictOffsets implements ConsumerRebalanceListener {
    private static final Duration TIMEOUT = Duration.ofSeconds(30);

    /** Records the consumer still had to apply are no longer in the log. */
    public static final class LogTruncatedException extends IllegalStateException {
        private static final long serialVersionUID = 1L;

        public LogTruncatedException(final String message) {
            super(message);
        }
    }

    /** The consumer's committed offset is past the end of the log. */
    public static final class OffsetAheadOfLogException extends IllegalStateException {
        private static final long serialVersionUID = 1L;

        public OffsetAheadOfLogException(final String message) {
            super(message);
        }
    }

    private final Consumer<?, ?> consumer;
    private final String who;
    private volatile boolean assigned;

    /** @param who names the consumer in error messages, e.g. {@code "settlement consumer"} */
    public StrictOffsets(final Consumer<?, ?> consumer, final String who) {
        this.consumer = consumer;
        this.who = who;
    }

    @Override
    public void onPartitionsAssigned(final Collection<TopicPartition> partitions) {
        if (partitions.isEmpty()) {
            return;
        }
        final Set<TopicPartition> set = Set.copyOf(partitions);
        final Map<TopicPartition, OffsetAndMetadata> committed = consumer.committed(set, TIMEOUT);
        final Map<TopicPartition, Long> begin = consumer.beginningOffsets(set, TIMEOUT);
        final Map<TopicPartition, Long> end = consumer.endOffsets(set, TIMEOUT);
        for (final TopicPartition tp : set) {
            final OffsetAndMetadata c = committed.get(tp);
            final long start = decideStart(who, tp, c == null ? -1L : c.offset(), begin.get(tp), end.get(tp));
            if (c == null) {
                consumer.seek(tp, start);
            }
        }
        assigned = true;
    }

    /**
     * The offset to start at, or an exception.
     *
     * @param committed   the group's committed offset, or {@code -1} if it has none
     * @param beginOffset the first offset the partition still holds
     * @param endOffset   the offset the next record will get
     */
    public static long decideStart(final String who, final TopicPartition tp, final long committed,
                                   final long beginOffset, final long endOffset) {
        if (committed < 0L) {
            if (beginOffset != 0L) {
                throw new LogTruncatedException("Refusing to start the " + who + " on " + tp + ": it has no "
                        + "committed offset, so it must apply the log from offset 0, but the log now begins at "
                        + "offset " + beginOffset + "; offsets 0.." + (beginOffset - 1L) + " (" + beginOffset
                        + " records) were deleted and their effects would be missing. Restore the topic, or "
                        + "rebuild this consumer's store from a source that includes those records and then set "
                        + "the group's offset deliberately.");
            }
            return 0L;
        }
        if (committed < beginOffset) {
            throw new LogTruncatedException("Refusing to start the " + who + " on " + tp + ": it must resume at "
                    + "offset " + committed + " but the log now begins at offset " + beginOffset + "; offsets "
                    + committed + ".." + (beginOffset - 1L) + " (" + (beginOffset - committed) + " records) were "
                    + "deleted before they were applied. Restore the topic; do not move the offset past them.");
        }
        if (committed > endOffset) {
            throw new OffsetAheadOfLogException("Refusing to start the " + who + " on " + tp + ": its committed "
                    + "offset " + committed + " is beyond the end of the log (" + endOffset + "). Wrong topic or "
                    + "cluster, or the topic was lost and recreated.");
        }
        return committed;
    }

    @Override
    public void onPartitionsRevoked(final Collection<TopicPartition> partitions) {
        assigned = false;
    }

    @Override
    public void onPartitionsLost(final Collection<TopicPartition> partitions) {
        assigned = false;
    }

    /** True while the consumer holds an assignment whose start offsets passed the checks. */
    public boolean assigned() {
        return assigned;
    }
}
