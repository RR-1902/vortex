package com.vortex.matching.eventsource;

import com.vortex.contracts.BookDiffMessage;
import com.vortex.contracts.OrderCommandMessage;
import com.vortex.contracts.OrderLifecycleMessage;
import com.vortex.contracts.TopicNames;
import com.vortex.contracts.TradeExecutedMessage;
import com.vortex.contracts.VortexWireCodec;
import com.vortex.matching.eventsource.EventSourcedMatchingRunner.InboundRecord;
import com.vortex.matching.model.OrderBookSnapshot;
import com.vortex.matching.snapshot.FileSnapshotStore;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Kills a real matching-engine process mid-load (no shutdown hooks, no final snapshot), restarts it
 * from its last snapshot plus Kafka replay, and checks the rebuilt book equals a crash-free reference.
 * Runs against Kafka from docker-compose; skipped unless {@code VORTEX_LIVE=1}.
 */
class KafkaCrashRecoveryLiveTest {
    /** In the build container Kafka is reached by service name; the spawned engine process gets the same address. */
    private static final String BOOTSTRAP = System.getenv().getOrDefault("VORTEX_KAFKA_BOOTSTRAP", "localhost:9092");
    private static final int SYMBOL_ID = 1;
    private static final String SYMBOL = "BTC-USD";
    private static final int ORDERS = 300_000;
    private static final int SNAPSHOT_INTERVAL = 10_000;

    @Test
    void killedEngineRecoversToTheExactSameOrderBook(@TempDir final Path snapshotDir) throws Exception {
        assumeTrue("1".equals(System.getenv("VORTEX_LIVE")), "live infra tests disabled");
        final String suffix = "crashtest-" + System.currentTimeMillis();
        final TopicNames names = TopicNames.withSuffix(suffix);
        final String topic = names.ordersInbound();
        createTopic(topic);
        // The engine's output topics exist before it starts. Left to auto-creation, its first flush waits for
        // the broker to create six topics, which on a busy machine can outlast the kill window below; the engine
        // was then killed at offset 511 (one poll batch) and the test reported a snapshot problem that was not one.
        for (final String out : List.of(names.tradesExecuted(), names.ordersEvents(), names.orderbookDiffs(),
                names.ordersDlq(), names.settlementEvents())) {
            createTopic(out);
        }
        final List<byte[]> log = generateOrders(ORDERS, 42L);
        produce(topic, log);

        // 1. Run the engine as its own OS process and kill it hard halfway through.
        final AtomicLong progress = new AtomicLong(-1L);
        final Process engine = startEngine(suffix, snapshotDir, progress);
        final long killDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(300);
        while (progress.get() < ORDERS / 2 && System.nanoTime() < killDeadline && engine.isAlive()) {
            Thread.sleep(2L);
        }
        assertTrue(engine.isAlive(), "engine died on its own before the kill");
        assertTrue(progress.get() >= ORDERS / 2, "engine only reached offset " + progress.get()
                + " in 300 s; the machine is too slow for this test to mean anything, so it stops here");
        engine.destroyForcibly(); // TerminateProcess / SIGKILL: no hooks, no final snapshot, no flush
        engine.waitFor(30, TimeUnit.SECONDS);
        final long killedAt = progress.get();
        assertTrue(killedAt > 0 && killedAt < ORDERS - 1, "kill must land mid-load, was at " + killedAt);

        // 2. Restart from the same snapshot directory and let it catch up.
        final long restartStart = System.nanoTime();
        final KafkaMatchingConsumerLoop restarted = new KafkaMatchingConsumerLoop(
                BOOTSTRAP, "vortex-matching-" + topic, topic, 0, SYMBOL_ID, SYMBOL,
                new FileSnapshotStore(snapshotDir), new NoOpPublisher(), SNAPSHOT_INTERVAL, 1 << 20, 1 << 14);
        final Thread runner = Thread.ofPlatform().start(() -> {
            try {
                restarted.run();
            } catch (final Exception e) {
                throw new RuntimeException(e);
            }
        });
        final long catchUpDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(120);
        while (restarted.lastProcessedOffset() < ORDERS - 1 && System.nanoTime() < catchUpDeadline) {
            Thread.sleep(1L);
        }
        final double recoverySecs = (System.nanoTime() - restartStart) / 1e9;
        restarted.stop();
        runner.join(30_000);
        restarted.close();

        final long resumedFrom = restarted.startOffset();
        final long replayed = ORDERS - resumedFrom;
        System.out.printf("[LIVE kafka] %,d orders; engine killed at offset %,d; restarted from snapshot at "
                        + "offset %,d; replayed %,d records in %.2fs (incl. JVM-local consumer start)%n",
                ORDERS, killedAt, resumedFrom, replayed, recoverySecs);

        assertTrue(resumedFrom > 0, "restart must use a snapshot, not replay from zero");
        assertTrue(resumedFrom <= killedAt + 1, "snapshot cannot be ahead of what was processed");

        // 3. Reference: the same log, processed once with no crash.
        final EventSourcedMatchingRunner reference = new EventSourcedMatchingRunner(SYMBOL_ID, SYMBOL,
                new FileSnapshotStore(snapshotDir.resolve("reference")), new NoOpPublisher(), 1 << 20, 1 << 14);
        for (int i = 0; i < log.size(); i++) {
            reference.applyRecord(new InboundRecord(i, SYMBOL, log.get(i)));
        }
        final OrderBookSnapshot expected = reference.orderBook().snapshot();
        final OrderBookSnapshot actual = restarted.orderBook().snapshot();

        assertEquals(ORDERS - 1, actual.lastSequence());
        assertEquals(expected.lastTradeId(), actual.lastTradeId(), "trade count / trade ids diverged");
        assertEquals(expected.bids(), actual.bids(), "bids diverged (price, FIFO order, quantities)");
        assertEquals(expected.asks(), actual.asks(), "asks diverged (price, FIFO order, quantities)");
        assertFalse(expected.replayWindow().isEmpty());
        assertEquals(expected.replayWindow(), actual.replayWindow(), "order-id replay window diverged");
        System.out.printf("[LIVE kafka] book identical: %,d resting bids, %,d resting asks, %,d trades%n",
                actual.bids().size(), actual.asks().size(), restarted.orderBook().tradeCount());
    }

    /** Deterministic mixed flow: limit orders near the touch, some IOC, ~20% cancels of earlier orders. */
    private static List<byte[]> generateOrders(final int n, final long seed) {
        final Random rnd = new Random(seed);
        final List<byte[]> out = new ArrayList<>(n);
        long nextOrderId = 1L;
        for (int i = 0; i < n; i++) {
            final OrderCommandMessage msg;
            if (nextOrderId > 10 && rnd.nextInt(100) < 20) {
                final long target = 1 + (long) (rnd.nextDouble() * (nextOrderId - 1));
                msg = new OrderCommandMessage("e" + i, "CANCEL_ORDER", SYMBOL_ID, SYMBOL, target, 0L,
                        null, null, null, null, 0L, 0L, i, i);
            } else {
                final boolean buy = rnd.nextBoolean();
                final long price = 10_000L + (buy ? -1 : 1) * rnd.nextInt(40) - (buy ? 0 : 5);
                final String tif = rnd.nextInt(100) < 10 ? "IOC" : "GTC";
                msg = new OrderCommandMessage("e" + i, "NEW_ORDER", SYMBOL_ID, SYMBOL, nextOrderId++,
                        1 + rnd.nextInt(500), buy ? "BUY" : "SELL", "LIMIT", tif, "CANCEL_RESTING",
                        price, 1 + rnd.nextInt(100), i, i);
            }
            out.add(VortexWireCodec.encodeOrderCommand(msg));
        }
        return out;
    }

    private static void createTopic(final String topic) throws Exception {
        try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP))) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get(30, TimeUnit.SECONDS);
        }
    }

    private static void produce(final String topic, final List<byte[]> log) {
        final Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP);
        p.put(ProducerConfig.ACKS_CONFIG, "all");
        p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        p.put(ProducerConfig.LINGER_MS_CONFIG, "5");
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        try (KafkaProducer<String, byte[]> producer = new KafkaProducer<>(p)) {
            for (final byte[] payload : log) {
                producer.send(new ProducerRecord<>(topic, 0, SYMBOL, payload));
            }
            producer.flush();
        }
    }

    private static Process startEngine(final String topicSuffix, final Path snapshotDir, final AtomicLong progress)
            throws Exception {
        final String classpath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        final String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        final Process p = new ProcessBuilder(java, "-Xmx1g", "-cp", classpath,
                MatchingNodeMain.class.getName(), BOOTSTRAP, topicSuffix, snapshotDir.toString(),
                String.valueOf(SYMBOL_ID), SYMBOL, String.valueOf(SNAPSHOT_INTERVAL))
                .redirectErrorStream(true)
                .start();
        Thread.ofPlatform().daemon().start(() -> {
            try (BufferedReader r = new BufferedReader(new InputStreamReader(p.getInputStream(), StandardCharsets.UTF_8))) {
                String line;
                while ((line = r.readLine()) != null) {
                    if (line.startsWith("PROGRESS ")) {
                        progress.set(Long.parseLong(line.substring(9).trim()));
                    }
                }
            } catch (final Exception ignored) {
                // process was killed
            }
        });
        return p;
    }

    private static final class NoOpPublisher implements EventPublisher {
        @Override
        public void publishTrade(final String symbol, final TradeExecutedMessage trade) {
        }

        @Override
        public void publishOrderLifecycle(final String symbol, final OrderLifecycleMessage event) {
        }

        @Override
        public void publishBookDiff(final String symbol, final BookDiffMessage diff) {
        }

        @Override
        public void publishDlq(final String key, final byte[] rawPayload, final String reason) {
        }
    }
}
