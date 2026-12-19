package com.vortex.matching.eventsource;

import com.vortex.contracts.TopicNames;
import com.vortex.matching.snapshot.FileSnapshotStore;

import java.nio.file.Path;

/**
 * Standalone matching-engine process: one symbol partition from Kafka, snapshots on local disk.
 *
 * <pre>
 *   java ... com.vortex.matching.eventsource.MatchingNodeMain \
 *        &lt;bootstrap&gt; &lt;topicSuffix|default&gt; &lt;snapshotDir&gt; &lt;symbolId&gt; &lt;symbol&gt; &lt;snapshotInterval&gt;
 * </pre>
 *
 * Reads the symbol's partition of {@code orders.inbound} (the one Kafka's default partitioner picks for the
 * symbol key) and publishes trades, order events, holds and book diffs to the same topic set.
 * Prints {@code STARTED <resumeOffset>} once recovered, then {@code PROGRESS <lastOffset>} every 50 ms,
 * so a supervisor (or the crash test) can watch it and kill it mid-load.
 */
public final class MatchingNodeMain {
    private MatchingNodeMain() {
    }

    public static void main(final String[] args) throws Exception {
        if (args.length != 6) {
            System.err.println("usage: <bootstrap> <topicSuffix|default> <snapshotDir> <symbolId> <symbol> <snapshotInterval>");
            System.exit(2);
        }
        final String bootstrap = args[0];
        final TopicNames topics = "default".equals(args[1]) ? TopicNames.defaults() : TopicNames.withSuffix(args[1]);
        final Path snapshotDir = Path.of(args[2]);
        final int symbolId = Integer.parseInt(args[3]);
        final String symbol = args[4];
        final int snapshotInterval = Integer.parseInt(args[5]);

        try (KafkaEventPublisher publisher = new KafkaEventPublisher(bootstrap, topics);
             KafkaMatchingConsumerLoop loop = new KafkaMatchingConsumerLoop(
                     bootstrap, "vortex-matching-" + topics.ordersInbound(), topics.ordersInbound(), -1, symbolId, symbol,
                     new FileSnapshotStore(snapshotDir), publisher, snapshotInterval, 1 << 20, 1 << 14)) {
            Runtime.getRuntime().addShutdownHook(new Thread(loop::stop));
            final Thread reporter = Thread.ofPlatform().daemon().start(() -> {
                try {
                    while (loop.startOffset() < 0L) {
                        Thread.sleep(5L); // sleep, don't spin: never steal a core from the matching thread
                    }
                    System.out.println("STARTED " + loop.startOffset());
                    while (true) {
                        System.out.println("PROGRESS " + loop.lastProcessedOffset());
                        System.out.flush();
                        Thread.sleep(50L);
                    }
                } catch (final InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            loop.run();
            reporter.interrupt();
        }
    }
}
