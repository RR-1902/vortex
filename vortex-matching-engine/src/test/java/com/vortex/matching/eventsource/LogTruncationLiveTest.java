package com.vortex.matching.eventsource;

import com.vortex.contracts.BookDiffMessage;
import com.vortex.contracts.OrderCommandMessage;
import com.vortex.contracts.OrderLifecycleMessage;
import com.vortex.contracts.TopicNames;
import com.vortex.contracts.TradeExecutedMessage;
import com.vortex.contracts.VortexWireCodec;
import com.vortex.matching.model.OrderBookSnapshot;
import com.vortex.matching.snapshot.FileSnapshotStore;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Deletes the head of a real Kafka partition (what retention does) and checks the engine refuses to rebuild
 * its book from what is left, both in-process and as the standalone node (exit status 1).
 * Runs against Kafka from docker-compose; skipped unless {@code VORTEX_LIVE=1}.
 */
class LogTruncationLiveTest {
    private static final String BOOTSTRAP = System.getenv().getOrDefault("VORTEX_KAFKA_BOOTSTRAP", "localhost:9092");
    private static final int SYMBOL_ID = 1;
    private static final String SYMBOL = "BTC-USD";
    private static final int RECORDS = 200;
    private static final int DELETED = 50;

    @Test
    void engineRefusesToStartOnATruncatedLogAndStartsAgainOnceASnapshotCoversTheGap(@TempDir final Path dir)
            throws Exception {
        assumeTrue("1".equals(System.getenv("VORTEX_LIVE")), "live infra tests disabled");
        final String suffix = "trunctest-" + System.currentTimeMillis();
        final String topic = TopicNames.withSuffix(suffix).ordersInbound();
        final TopicPartition tp = new TopicPartition(topic, 0);
        try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP))) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get(30, TimeUnit.SECONDS);
            produce(topic);
            final long lowWatermark = admin.deleteRecords(Map.of(tp, RecordsToDelete.beforeOffset(DELETED)))
                    .lowWatermarks().get(tp).get(30, TimeUnit.SECONDS).lowWatermark();
            assertEquals(DELETED, lowWatermark);
        }

        // 1. In-process, no snapshot: must resume at 0, the log starts at 50.
        final Path noSnapshot = dir.resolve("no-snapshot");
        final CountingPublisher publisher = new CountingPublisher();
        try (KafkaMatchingConsumerLoop loop = new KafkaMatchingConsumerLoop(BOOTSTRAP, "vortex-matching-" + topic,
                topic, 0, SYMBOL_ID, SYMBOL, new FileSnapshotStore(noSnapshot), publisher, 1_000, 1 << 12, 1 << 10)) {
            // run() on its own thread: if the guard is missing the loop does not throw, it starts consuming
            // from the earliest remaining record and never returns. That must be a failure, not a hang.
            final AtomicReference<Throwable> thrown = new AtomicReference<>();
            final Thread run = Thread.ofPlatform().start(() -> {
                try {
                    loop.run();
                } catch (final Throwable t) {
                    thrown.set(t);
                }
            });
            run.join(60_000);
            final boolean stillRunning = run.isAlive();
            if (stillRunning) {
                loop.stop();
                run.join(30_000);
            }
            assertFalse(stillRunning, "engine started on a truncated log and replayed up to offset "
                    + loop.lastProcessedOffset() + " as if nothing were missing");
            final LogTruncatedException e = assertInstanceOf(LogTruncatedException.class, thrown.get());
            assertTrue(e.getMessage().contains("offsets 0.." + (DELETED - 1)), e.getMessage());
            assertEquals(-1L, loop.lastProcessedOffset());
        }
        assertEquals(0, publisher.published, "nothing may be published from a truncated log");
        assertFalse(Files.exists(new FileSnapshotStore(noSnapshot).snapshotPath(SYMBOL_ID)));

        // 2. The standalone node: exits with status 1 and says why.
        final Path nodeDir = dir.resolve("node");
        final String classpath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        final String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        final Process node = new ProcessBuilder(java, "-Xmx256m", "-cp", classpath,
                MatchingNodeMain.class.getName(), BOOTSTRAP, suffix, nodeDir.toString(),
                String.valueOf(SYMBOL_ID), SYMBOL, "1000")
                .redirectErrorStream(true)
                .start();
        final AtomicReference<String> output = new AtomicReference<>("");
        final Thread reader = Thread.ofPlatform().daemon().start(() -> {
            try {
                output.set(new String(node.getInputStream().readAllBytes(), StandardCharsets.UTF_8));
            } catch (final Exception ignored) {
                // process gone
            }
        });
        final boolean exited = node.waitFor(90, TimeUnit.SECONDS);
        if (!exited) {
            node.destroyForcibly();
        }
        reader.join(10_000);
        assertTrue(exited, "node must stop by itself on a truncated log; output:\n" + output.get());
        assertEquals(1, node.exitValue(), output.get());
        assertTrue(output.get().contains("FATAL") && output.get().contains("LogTruncatedException"), output.get());
        assertFalse(output.get().contains("STARTED"), "node must not have started consuming: " + output.get());
        assertFalse(Files.exists(new FileSnapshotStore(nodeDir).snapshotPath(SYMBOL_ID)));
        System.out.printf("[LIVE kafka] truncated log (%d of %d records deleted): loop threw LogTruncatedException, "
                + "node exited with status %d%n", DELETED, RECORDS, node.exitValue());

        // 3. The documented way out: a snapshot at or after the last deleted offset. Replay resumes at 50.
        final Path withSnapshot = dir.resolve("with-snapshot");
        new FileSnapshotStore(withSnapshot).save(
                new OrderBookSnapshot(SYMBOL_ID, DELETED - 1L, 0L, List.of(), List.of()));
        final KafkaMatchingConsumerLoop loop = new KafkaMatchingConsumerLoop(BOOTSTRAP, "vortex-matching-" + topic,
                topic, 0, SYMBOL_ID, SYMBOL, new FileSnapshotStore(withSnapshot), new CountingPublisher(),
                1_000, 1 << 12, 1 << 10);
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        final Thread runner = Thread.ofPlatform().start(() -> {
            try {
                loop.run();
            } catch (final Throwable t) {
                failure.set(t);
            }
        });
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (loop.lastProcessedOffset() < RECORDS - 1 && failure.get() == null && System.nanoTime() < deadline) {
            Thread.sleep(5L);
        }
        loop.stop();
        runner.join(30_000);
        loop.close();
        assertNull(failure.get());
        assertEquals(DELETED, loop.startOffset());
        assertEquals(RECORDS - 1L, loop.lastProcessedOffset());
    }

    private static void produce(final String topic) {
        final Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP);
        p.put(ProducerConfig.ACKS_CONFIG, "all");
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        try (KafkaProducer<String, byte[]> producer = new KafkaProducer<>(p)) {
            for (int i = 0; i < RECORDS; i++) {
                final long id = i + 1L;
                producer.send(new ProducerRecord<>(topic, 0, SYMBOL, VortexWireCodec.encodeOrderCommand(
                        new OrderCommandMessage("e" + i, "NEW_ORDER", SYMBOL_ID, SYMBOL, id, 1 + (i % 7),
                                i % 2 == 0 ? "SELL" : "BUY", "LIMIT", "GTC", "CANCEL_RESTING",
                                10_000L + (i % 5), 1 + (i % 3), i, i))));
            }
            producer.flush();
        }
    }

    private static final class CountingPublisher implements EventPublisher {
        volatile int published;

        @Override
        public void publishTrade(final String symbol, final TradeExecutedMessage trade) {
            published++;
        }

        @Override
        public void publishOrderLifecycle(final String symbol, final OrderLifecycleMessage event) {
            published++;
        }

        @Override
        public void publishBookDiff(final String symbol, final BookDiffMessage diff) {
            published++;
        }

        @Override
        public void publishDlq(final String key, final byte[] rawPayload, final String reason) {
            published++;
        }
    }
}
