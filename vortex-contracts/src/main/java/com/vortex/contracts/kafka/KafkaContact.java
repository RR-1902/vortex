package com.vortex.contracts.kafka;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.common.errors.TimeoutException;

import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * Whether a consumer has heard from the broker lately, for its {@code /ready}. A poll that returns nothing says
 * nothing: it returns empty the same way when the topic is quiet and when the broker is unreachable (third review
 * L2). So when polls come back empty, the consumer asks the broker for its partitions' end offsets every
 * {@link #PROBE_EVERY} (a metadata request, on the consumer's own thread, as {@code KafkaConsumer} requires), and
 * it counts as in contact while a poll returned records or a probe was answered within {@link #WINDOW}.
 */
public final class KafkaContact {
    public static final Duration PROBE_EVERY = Duration.ofSeconds(5);
    public static final Duration PROBE_TIMEOUT = Duration.ofSeconds(2);
    public static final Duration WINDOW = Duration.ofSeconds(15);

    private final Consumer<?, ?> consumer;
    private final LongSupplier nanoClock;
    private volatile long lastContactNanos;
    private volatile boolean everContacted;
    private long lastProbeNanos;

    public KafkaContact(final Consumer<?, ?> consumer, final LongSupplier nanoClock) {
        this.consumer = consumer;
        this.nanoClock = nanoClock;
    }

    /**
     * Call on the consumer thread after each poll.
     *
     * @param assigned    the consumer holds its (checked) assignment
     * @param gotRecords  the poll returned records
     */
    public void afterPoll(final boolean assigned, final boolean gotRecords) {
        final long now = nanoClock.getAsLong();
        if (!assigned) {
            return;
        }
        if (gotRecords || !everContacted) {
            // Records, or the assignment just made: its offset checks were answered by the broker.
            contacted(now);
            lastProbeNanos = now;
            return;
        }
        if (now - lastProbeNanos >= PROBE_EVERY.toNanos()) {
            lastProbeNanos = now;
            try {
                consumer.endOffsets(consumer.assignment(), PROBE_TIMEOUT);
                contacted(nanoClock.getAsLong());
            } catch (final TimeoutException e) {
                // unreachable: no contact; readiness lapses after WINDOW
            }
        }
    }

    private void contacted(final long now) {
        lastContactNanos = now;
        everContacted = true;
    }

    /** True if the broker was heard from within {@link #WINDOW}. */
    public boolean recent() {
        return everContacted && nanoClock.getAsLong() - lastContactNanos <= TimeUnit.NANOSECONDS.convert(WINDOW);
    }
}
