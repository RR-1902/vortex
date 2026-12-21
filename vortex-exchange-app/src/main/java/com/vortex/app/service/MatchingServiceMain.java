package com.vortex.app.service;

import com.vortex.contracts.SymbolCatalog;
import com.vortex.contracts.SymbolConfig;
import com.vortex.contracts.TopicNames;
import com.vortex.contracts.config.Env;
import com.vortex.matching.eventsource.KafkaEventPublisher;
import com.vortex.matching.eventsource.KafkaMatchingConsumerLoop;
import com.vortex.matching.snapshot.FileSnapshotStore;
import org.apache.kafka.clients.admin.Admin;

import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * The matching engine as a service: one single-threaded {@link KafkaMatchingConsumerLoop} per configured
 * symbol, each on its own platform thread with its own {@link KafkaEventPublisher}, all snapshotting into one
 * directory (one file per symbol id).
 *
 * <p><b>Fail-stop.</b> If any symbol's loop throws (an outbound event could not be written, the input log was
 * truncated, the snapshot is unreadable; ADR 0012), the service logs it, stops the other symbols cleanly and
 * exits 1. It never keeps running with some books dead: a supervisor restarts the process and every symbol
 * replays from its last snapshot.
 *
 * <p><b>Retention check.</b> The book is rebuilt by replaying {@code orders.inbound} from the last snapshot,
 * so the service refuses to start if that topic can delete records (finite {@code retention.ms} or
 * {@code retention.bytes}, or compaction). {@code VORTEX_ALLOW_FINITE_RETENTION=true} overrides the refusal.
 *
 * <p><b>One partition per symbol.</b> Each engine reads the whole partition its symbol hashes to and
 * dead-letters commands for any other symbol, so the service refuses to start when two configured symbols
 * hash to the same partition of {@code orders.inbound} ({@link TopicProvisioner#requireOnePartitionPerSymbol}).
 *
 * <p><b>A failed publisher is aborted, not flushed.</b> When a loop stops because an event could not be
 * written, closing its {@link KafkaEventPublisher} discards what is still buffered
 * ({@link KafkaEventPublisher#close()}): sending it would put records into the log that come after the one
 * that was lost.
 *
 * <p>Environment: {@code VORTEX_KAFKA_BOOTSTRAP}, {@code VORTEX_SYMBOLS}, {@code VORTEX_TOPIC_SUFFIX},
 * {@code VORTEX_SNAPSHOT_DIR} (default {@code /var/lib/vortex/snapshots}), {@code VORTEX_SNAPSHOT_INTERVAL}
 * (commands between snapshots, default 10000), {@code VORTEX_ENGINE_ORDER_CAPACITY} (default 1048576),
 * {@code VORTEX_ENGINE_PRICE_LEVELS} (default 16384), {@code VORTEX_ALLOW_FINITE_RETENTION},
 * {@code VORTEX_OPS_HOST} / {@code VORTEX_OPS_PORT}.
 */
public final class MatchingServiceMain {
    private static final Logger LOG = System.getLogger(MatchingServiceMain.class.getName());
    private static final Duration STOP_GRACE = Duration.ofSeconds(25);

    private MatchingServiceMain() {
    }

    /**
     * The consumer group a symbol's engine commits its progress under. The engine resumes from its snapshot, not
     * from this offset; the offset says how far it has applied the log with its outputs flushed (the risk-store
     * rebuild requires it to be at the end).
     */
    static String groupId(final TopicNames topics, final SymbolConfig symbol) {
        return "vortex-matching-" + topics.ordersInbound() + "-" + symbol.symbolId();
    }

    /** One symbol's engine and the thread it runs on. */
    private static final class SymbolEngine {
        final SymbolConfig symbol;
        final KafkaEventPublisher publisher;
        final KafkaMatchingConsumerLoop loop;
        volatile Thread thread;

        SymbolEngine(final SymbolConfig symbol, final KafkaEventPublisher publisher,
                     final KafkaMatchingConsumerLoop loop) {
            this.symbol = symbol;
            this.publisher = publisher;
            this.loop = loop;
        }
    }

    public static void main(final String[] args) {
        final Startup lifecycle = new Startup();
        int status;
        try {
            status = run(lifecycle);
        } catch (final Throwable t) {
            LOG.log(Level.ERROR, "matching service could not start", t);
            status = 1;
        }
        // Explicit exit: a non-daemon thread (a Kafka client) must not keep a dead engine process alive.
        lifecycle.exit(status);
    }

    private static int run(final Startup lifecycle) throws Exception {
        final Env env = Env.system();
        final String bootstrap = ServiceConfig.kafkaBootstrap(env);
        final SymbolCatalog catalog = ServiceConfig.symbols(env);
        final TopicNames topics = ServiceConfig.topics(env);
        final Path snapshotDir = Path.of(env.get("VORTEX_SNAPSHOT_DIR", "/var/lib/vortex/snapshots"));
        final int snapshotInterval = ServiceConfig.positiveInt(env, "VORTEX_SNAPSHOT_INTERVAL", 10_000);
        final int orderCapacity = ServiceConfig.positiveInt(env, "VORTEX_ENGINE_ORDER_CAPACITY", 1 << 20);
        final int priceLevels = ServiceConfig.positiveInt(env, "VORTEX_ENGINE_PRICE_LEVELS", 1 << 14);
        final boolean allowFiniteRetention = env.getBoolean("VORTEX_ALLOW_FINITE_RETENTION", false);
        final String opsHost = env.get(OpsServer.HOST_VAR, "0.0.0.0");
        final int opsPort = ServiceConfig.port(env, OpsServer.PORT_VAR, OpsServer.DEFAULT_PORT, true);
        Files.createDirectories(snapshotDir);
        if (!Files.isWritable(snapshotDir)) {
            throw new IllegalStateException("VORTEX_SNAPSHOT_DIR is not writable: " + snapshotDir);
        }

        final List<SymbolEngine> engines = new ArrayList<>();
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        final CountDownLatch firstExit = new CountDownLatch(1);
        try (Admin admin = TopicProvisionerMain.admin(bootstrap)) {
            TopicProvisionerMain.awaitTopics(admin, List.of(topics.ordersInbound(), topics.settlementEvents(),
                    topics.tradesExecuted(), topics.ordersEvents(), topics.orderbookDiffs(), topics.ordersDlq()));
            requireReplayableLog(admin, topics.ordersInbound(), allowFiniteRetention);
            // Two symbols on one partition: each engine would dead-letter the other's orders. Refuse to start.
            TopicProvisioner.requireOnePartitionPerSymbol(catalog, topics.ordersInbound(),
                    Startup.connect("partitions of " + topics.ordersInbound(),
                            () -> TopicProvisioner.partitionCount(admin, topics.ordersInbound())));

            final FileSnapshotStore snapshots = new FileSnapshotStore(snapshotDir);
            for (final SymbolConfig symbol : catalog.all()) {
                final KafkaEventPublisher publisher = new KafkaEventPublisher(bootstrap, topics);
                final KafkaMatchingConsumerLoop loop = Startup.connect("matching consumer for " + symbol.symbol(),
                        () -> new KafkaMatchingConsumerLoop(bootstrap, groupId(topics, symbol),
                                topics.ordersInbound(), -1, symbol.symbolId(), symbol.symbol(), snapshots, publisher,
                                snapshotInterval, orderCapacity, priceLevels));
                engines.add(new SymbolEngine(symbol, publisher, loop));
            }

            final KafkaLag lag = new KafkaLag(admin);
            try (OpsServer ops = new OpsServer(opsHost, opsPort,
                    () -> failure.get() == null && engines.stream().allMatch(e -> e.thread != null && e.thread.isAlive()),
                    () -> engines.stream().allMatch(e -> e.loop.startOffset() >= 0L),
                    () -> metrics(engines, topics, lag, failure.get() != null)).start()) {
                lifecycle.onShutdown("matching", STOP_GRACE, () -> engines.forEach(e -> e.loop.stop()));
                for (final SymbolEngine e : engines) {
                    e.thread = Thread.ofPlatform().name("matching-" + e.symbol.symbol()).start(() -> {
                        try {
                            e.loop.run();
                            if (!lifecycle.stopping() && failure.get() == null) {
                                failure.compareAndSet(null, new IllegalStateException(
                                        "matching loop for " + e.symbol.symbol() + " returned without being stopped"));
                            }
                        } catch (final Throwable t) {
                            if (failure.compareAndSet(null, t)) {
                                LOG.log(Level.ERROR, "FATAL matching loop for " + e.symbol.symbol() + " stopped without "
                                        + "saving a snapshot or committing offsets; the service exits so a supervisor "
                                        + "restarts it and every symbol replays from its last snapshot", t);
                            }
                        } finally {
                            firstExit.countDown();
                        }
                    });
                }
                LOG.log(Level.INFO, "matching service started: symbols {0}, snapshots in {1} every {2} commands, "
                        + "ops on port {3}", catalog.asNameMap().keySet(), snapshotDir, String.valueOf(snapshotInterval),
                        String.valueOf(ops.port()));

                firstExit.await();
                // One loop is gone (stop requested, or it failed): stop the rest. A cleanly stopped loop saves a
                // snapshot of its own book; the failed one saves nothing.
                engines.forEach(e -> e.loop.stop());
                for (final SymbolEngine e : engines) {
                    e.thread.join(TimeUnit.SECONDS.toMillis(15));
                }
            }
        } finally {
            if (failure.get() != null) {
                Startup.haltIfStillAlive(Duration.ofSeconds(15), 1);
            }
            for (final SymbolEngine e : engines) {
                closeQuietly(e.loop, "consumer " + e.symbol.symbol());
                closeQuietly(e.publisher, "publisher " + e.symbol.symbol());
            }
        }
        if (failure.get() != null) {
            return 1;
        }
        LOG.log(Level.INFO, "matching service stopped cleanly");
        return 0;
    }

    static void requireReplayableLog(final Admin admin, final String topic, final boolean allowFiniteRetention)
            throws Exception {
        final List<String> problems = Startup.connect("retention of " + topic,
                () -> TopicProvisioner.retentionProblems(admin, topic));
        if (problems.isEmpty()) {
            return;
        }
        if (!allowFiniteRetention) {
            throw new IllegalStateException("Refusing to start: the order book is rebuilt by replaying " + topic
                    + ", but the broker may delete its records: " + problems + ". Run TopicProvisionerMain to fix "
                    + "the topic, or set VORTEX_ALLOW_FINITE_RETENTION=true to start anyway.");
        }
        LOG.log(Level.ERROR, "VORTEX_ALLOW_FINITE_RETENTION=true: STARTING ALTHOUGH {0} CAN LOSE RECORDS: {1}. "
                + "If records newer than the last snapshot are deleted the engine will refuse to start (ADR 0012); "
                + "do not run production like this.", topic, problems);
    }

    private static String metrics(final List<SymbolEngine> engines, final TopicNames topics, final KafkaLag lag,
                                  final boolean failed) {
        final PrometheusText m = new PrometheusText();
        for (final SymbolEngine e : engines) {
            final Map<String, String> labels = Map.of("symbol", e.symbol.symbol());
            final long start = e.loop.startOffset();
            final long last = e.loop.lastProcessedOffset();
            m.gauge("vortex_matching_start_offset",
                    "Offset of orders.inbound this run resumed from (snapshot offset + 1); -1 before recovery.",
                    labels, start);
            m.gauge("vortex_matching_last_processed_offset",
                    "Last orders.inbound offset fully applied to the book.", labels, last);
            m.counter("vortex_matching_commands_processed_total",
                    "Commands applied since this process started (replayed ones included).", labels,
                    start < 0L ? 0L : Math.max(0L, last - start + 1L));
            final double end = lag.endOffset(topics.ordersInbound(), e.loop.partition());
            m.gauge("vortex_matching_input_lag",
                    "Commands in the symbol's partition the engine has not applied yet.", labels,
                    Double.isNaN(end) ? Double.NaN : Math.max(0d, end - 1d - last));
        }
        m.counter("vortex_matching_failures_total",
                "1 once a matching loop has failed (the process then exits).", failed ? 1 : 0);
        return m.render();
    }

    private static void closeQuietly(final AutoCloseable c, final String what) {
        try {
            c.close();
        } catch (final Exception e) {
            LOG.log(Level.WARNING, "closing " + what + " failed", e);
        }
    }
}
