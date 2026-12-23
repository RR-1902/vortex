package com.vortex.app.service;

import com.vortex.app.service.CrossStoreReconciler.Balances;
import com.vortex.app.service.CrossStoreReconciler.Key;
import com.vortex.contracts.SymbolCatalog;
import com.vortex.contracts.TopicNames;
import com.vortex.contracts.config.Env;
import com.vortex.risk.BalanceHoldStore;
import com.vortex.risk.RedisBalanceHoldStore;
import com.vortex.risk.RedisConnectionSettings;
import com.vortex.settlement.PostgresDataSources;
import com.vortex.settlement.PostgresSettlementRepository;
import com.vortex.settlement.ReconciliationWorker.DriftFinding;
import com.vortex.settlement.SettlementEventConsumer;
import com.vortex.contracts.kafka.TopicIdentity;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;
import java.util.concurrent.TimeUnit;
import com.zaxxer.hikari.HikariDataSource;
import org.apache.kafka.clients.admin.Admin;

import javax.sql.DataSource;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * The settlement service: applies the engine's ordered event stream and deposit commands to the PostgreSQL
 * ledger ({@link SettlementEventConsumer}), credits each deposit to the Redis risk store after the ledger has
 * committed it, and reconciles the two stores on a schedule ({@link ReconciliationLoop}).
 *
 * <p><b>Fail-stop.</b> An event that cannot be applied is never skipped: the consumer stops without committing
 * its offset, this process exits 1, and after the restart the same event is delivered again. If it can never
 * be applied the service crash-loops on purpose; see the runbook ("settlement crash-looping on a poison event").
 *
 * <p><b>{@code /ready}</b> is 200 only while the consumer holds its partitions and has polled since it got
 * them ({@link SettlementEventConsumer#ready()}); it refuses to start on a truncated topic rather than skip
 * into it.
 *
 * <p>Environment: {@code VORTEX_KAFKA_BOOTSTRAP}, {@code VORTEX_SYMBOLS}, {@code VORTEX_TOPIC_SUFFIX},
 * {@code VORTEX_DB_URL} / {@code VORTEX_DB_USER} / {@code VORTEX_DB_PASSWORD}, {@code VORTEX_DB_POOL_SIZE}
 * (default 4), {@code VORTEX_DB_SOCKET_TIMEOUT_SECONDS} (default 60), {@code VORTEX_DB_STATEMENT_TIMEOUT_MS}
 * (default 30000), {@code VORTEX_DB_LOCK_TIMEOUT_MS} (default 10000; a hung connection or a row lock held by
 * someone else's open transaction then fails the event instead of stalling the consumer for ever),
 * {@code VORTEX_REDIS_URL}, {@code VORTEX_REDIS_COMMAND_TIMEOUT_MS} / {@code VORTEX_REDIS_CONNECT_TIMEOUT_MS}
 * (default 60000 / 10000), {@code VORTEX_RECONCILE_SECONDS} (default 30),
 * {@code VORTEX_RECONCILE_LOOKBACK_SECONDS} (accounts changed within this window are compared with Redis,
 * default 900), {@code VORTEX_RECONCILE_MAX_ACCOUNTS} (default 5000), {@code VORTEX_OPS_HOST} /
 * {@code VORTEX_OPS_PORT}.
 */
public final class SettlementServiceMain {
    private static final Logger LOG = System.getLogger(SettlementServiceMain.class.getName());

    private SettlementServiceMain() {
    }

    /** The settlement consumer group of a deployment (the rebuild checks that it is stopped and caught up). */
    static String groupId(final TopicNames topics) {
        return "vortex-settlement-" + topics.settlementEvents();
    }

    public static void main(final String[] args) {
        final Startup lifecycle = new Startup();
        int status;
        try {
            status = run(lifecycle);
        } catch (final Throwable t) {
            LOG.log(Level.ERROR, "settlement service could not start", t);
            status = 1;
        }
        lifecycle.exit(status);
    }

    private static int run(final Startup lifecycle) throws Exception {
        final Env env = Env.system();
        final String bootstrap = ServiceConfig.kafkaBootstrap(env);
        final SymbolCatalog catalog = ServiceConfig.symbols(env);
        final TopicNames topics = ServiceConfig.topics(env);
        final ServiceConfig.Db db = ServiceConfig.db(env);
        final int poolSize = ServiceConfig.positiveInt(env, "VORTEX_DB_POOL_SIZE", 4);
        final PostgresDataSources.Timeouts dbTimeouts = ServiceConfig.dbTimeouts(env);
        final String redisUrl = ServiceConfig.redisUrl(env);
        // Nobody waits on these commands: ride out a short Redis restart instead of fail-stopping on it.
        final RedisConnectionSettings redisSettings =
                ServiceConfig.redisConnection(env, RedisConnectionSettings.BACKGROUND);
        final long reconcileSeconds = ServiceConfig.positiveLong(env, "VORTEX_RECONCILE_SECONDS", 30L);
        final long fullScanSeconds = ServiceConfig.positiveLong(env, "VORTEX_RECONCILE_FULL_SCAN_SECONDS", 3_600L);
        final Duration fullScanTimeout = Duration.ofSeconds(
                ServiceConfig.positiveLong(env, "VORTEX_RECONCILE_FULL_SCAN_TIMEOUT_SECONDS", 1_800L));
        final long lookbackSeconds = ServiceConfig.positiveLong(env, "VORTEX_RECONCILE_LOOKBACK_SECONDS", 900L);
        final int maxAccounts = ServiceConfig.positiveInt(env, "VORTEX_RECONCILE_MAX_ACCOUNTS", 5_000);
        final String opsHost = env.get(OpsServer.HOST_VAR, "0.0.0.0");
        final int opsPort = ServiceConfig.port(env, OpsServer.PORT_VAR, OpsServer.DEFAULT_PORT, true);
        final String group = groupId(topics);

        final AtomicBoolean failed = new AtomicBoolean();
        final long startedEpochSeconds = System.currentTimeMillis() / 1000L;
        try (HikariDataSource ds = Startup.connect("postgres at " + db.url(),
                () -> PostgresDataSources.pooled(db.url(), db.user(), db.password(), poolSize, dbTimeouts));
             RedisBalanceHoldStore risk = Startup.connect("redis", () -> new RedisBalanceHoldStore(redisUrl, redisSettings));
             Admin admin = TopicProvisionerMain.admin(bootstrap)) {
            final List<String> created = Startup.connect("ledger schema", () -> LedgerSchema.ensure(ds));
            if (!created.isEmpty()) {
                LOG.log(Level.WARNING, "ledger tables were missing and have been created: {0}", created);
            }
            TopicProvisionerMain.awaitTopics(admin, List.of(topics.settlementEvents(), topics.fundsCommands(),
                    topics.ordersInbound()));
            TopicProvisioner.requireSinglePartition(admin, TopicProvisioner.singlePartitionTopics(topics));
            // The topics must be the ones this ledger was built from (third review M2).
            final List<String> firstSeen = TopicIdentity.verify("settlement consumer", Startup.connect("topic ids",
                    () -> TopicIdentity.ids(admin, List.of(topics.settlementEvents(), topics.fundsCommands()))),
                    new JdbcTopicIds(ds, group));
            if (!firstSeen.isEmpty()) {
                LOG.log(Level.WARNING, "recorded the ids of {0} for group {1} (first start with this check)", firstSeen,
                        group);
            }
            // No symbol may start numbering its trades from 1 again over a ledger that has them (third review H1).
            final List<String> renumbering = TradeNumberingCheck.problems(catalog.all(), ledgerTradeCounts(ds, catalog),
                    inboundOffsets(admin, topics, catalog));
            if (!renumbering.isEmpty()) {
                throw new IllegalStateException("Refusing to start: " + String.join(" | ", renumbering));
            }

            final PostgresSettlementRepository ledger = new PostgresSettlementRepository(ds);
            // onFailure runs on the consumer thread as soon as the loop gives up: mark the service unhealthy and
            // make sure the process really ends even if closing a client hangs. run() below then returns and
            // the normal exit path reports status 1.
            final SettlementEventConsumer consumer = new SettlementEventConsumer(bootstrap, group, topics, ledger,
                    catalog.asIdMap(),
                    (eventId, accountId, asset, amount) -> risk.creditAvailableOnce(eventId, accountId, asset, amount),
                    () -> {
                        failed.set(true);
                        Startup.haltIfStillAlive(Duration.ofSeconds(15), 1);
                    });
            final KafkaLag lag = new KafkaLag(admin);
            final List<String> consumed = List.of(topics.settlementEvents(), topics.fundsCommands());
            try (ReconciliationLoop reconciliation = new ReconciliationLoop(
                         new JdbcRedisStores(ds, ledger, risk, lookbackSeconds, maxAccounts, fullScanTimeout));
                 OpsServer ops = new OpsServer(opsHost, opsPort, () -> !failed.get(),
                         () -> ready(consumer.ready(), risk.ping(Duration.ofSeconds(2)),
                                 reconciliation.lastPassEpochSeconds(), System.currentTimeMillis() / 1000L,
                                 reconcileSeconds, startedEpochSeconds),
                         () -> metrics(consumer, ledger, reconciliation, lag.groupLag(group, consumed), failed.get()))
                         .route("/reconciliation",
                                 () -> new OpsServer.Reply(200, "application/json", reconciliation.toJson()))
                         .start()) {
                reconciliation.start(reconcileSeconds, fullScanSeconds);
                lifecycle.onShutdown("settlement", Duration.ofSeconds(20), consumer::stop);
                LOG.log(Level.INFO, "settlement service started: group {0}, reconciling every {1} s, ops on port {2}",
                        group, reconcileSeconds, String.valueOf(ops.port()));
                consumer.run();
            } finally {
                consumer.close();
            }
            if (consumer.failure() != null) {
                LOG.log(Level.ERROR, "settlement consumer stopped on an error (logged above with the event); "
                        + "exiting 1 so the supervisor restarts the service and the event is delivered again");
                return 1;
            }
        }
        LOG.log(Level.INFO, "settlement service stopped cleanly");
        return 0;
    }

    /**
     * {@code /ready} (third review M3): the consumer holds its partitions and hears from Kafka, Redis answers (every
     * deposit is credited there), and reconciliation is running: a pass completed within three periods, or the
     * service started less than three periods ago. Stale reconciliation means the two drift gauges are stale too.
     */
    static boolean ready(final boolean consumerReady, final boolean redisAnswers, final long lastPassEpochSeconds,
                         final long nowEpochSeconds, final long periodSeconds, final long startedEpochSeconds) {
        final long allowed = 3L * periodSeconds;
        final boolean reconciling = lastPassEpochSeconds > 0L
                ? nowEpochSeconds - lastPassEpochSeconds <= allowed
                : nowEpochSeconds - startedEpochSeconds <= allowed;
        return consumerReady && redisAnswers && reconciling;
    }

    /** Per configured symbol, the ledger's trades of the engine's id form. */
    private static Map<Integer, Long> ledgerTradeCounts(final DataSource ds, final SymbolCatalog catalog)
            throws SQLException {
        final Map<Integer, Long> out = new HashMap<>();
        try (Connection c = ds.getConnection(); PreparedStatement ps = c.prepareStatement("SELECT symbol_id, "
                + "COUNT(*) FROM trades WHERE symbol_id = ANY (?) AND (trade_id >> 40) = symbol_id GROUP BY symbol_id")) {
            ps.setArray(1, c.createArrayOf("integer", catalog.all().stream().map(s -> s.symbolId()).toArray()));
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    out.put(rs.getInt(1), rs.getLong(2));
                }
            }
        }
        return out;
    }

    /** Per configured symbol, {begin, end} of its partition of orders.inbound. */
    private static Map<Integer, long[]> inboundOffsets(final Admin admin, final TopicNames topics,
                                                       final SymbolCatalog catalog) throws Exception {
        final int partitions = TopicProvisioner.partitionCount(admin, topics.ordersInbound());
        final Map<Integer, long[]> out = new HashMap<>();
        for (final com.vortex.contracts.SymbolConfig s : catalog.all()) {
            final TopicPartition tp = new TopicPartition(topics.ordersInbound(),
                    com.vortex.matching.eventsource.KafkaMatchingConsumerLoop.partitionFor(s.symbol(), partitions));
            final long begin = admin.listOffsets(Map.of(tp, OffsetSpec.earliest())).partitionResult(tp)
                    .get(30, TimeUnit.SECONDS).offset();
            final long end = admin.listOffsets(Map.of(tp, OffsetSpec.latest())).partitionResult(tp)
                    .get(30, TimeUnit.SECONDS).offset();
            out.put(s.symbolId(), new long[]{begin, end});
        }
        return out;
    }

    /** The topic ids this group's ledger was built from, in {@code consumer_topics}. */
    static final class JdbcTopicIds implements TopicIdentity.Store {
        private final DataSource ds;
        private final String group;

        JdbcTopicIds(final DataSource ds, final String group) {
            this.ds = ds;
            this.group = group;
        }

        @Override
        public java.util.Optional<String> recorded(final String topic) throws SQLException {
            try (Connection c = ds.getConnection(); PreparedStatement ps = c.prepareStatement(
                    "SELECT topic_id FROM consumer_topics WHERE group_id = ? AND topic = ?")) {
                ps.setString(1, group);
                ps.setString(2, topic);
                try (ResultSet rs = ps.executeQuery()) {
                    return rs.next() ? java.util.Optional.of(rs.getString(1)) : java.util.Optional.empty();
                }
            }
        }

        @Override
        public void record(final String topic, final String topicId) throws SQLException {
            try (Connection c = ds.getConnection(); PreparedStatement ps = c.prepareStatement(
                    "INSERT INTO consumer_topics (group_id, topic, topic_id) VALUES (?, ?, ?) ON CONFLICT DO NOTHING")) {
                ps.setString(1, group);
                ps.setString(2, topic);
                ps.setString(3, topicId);
                ps.executeUpdate();
            }
        }
    }

    private static String metrics(final SettlementEventConsumer consumer, final PostgresSettlementRepository ledger,
                                  final ReconciliationLoop reconciliation, final double lag, final boolean failed) {
        return new PrometheusText()
                .counter("vortex_settlement_events_applied_total",
                        "Events applied to the ledger since start (redelivered ones included; they are no-ops).",
                        consumer.appliedCount())
                .gauge("vortex_settlement_consumer_lag",
                        "Records in settlement.events and funds.commands not yet committed by the settlement group.",
                        lag)
                .counter("vortex_settlement_failures_total",
                        "1 once the consumer has stopped on an event it could not apply (the process then exits).",
                        failed ? 1 : 0)
                .counter("vortex_settlement_tx_retries_total",
                        "Ledger transactions retried after a serialization failure or deadlock.", ledger.retryCount())
                .counter("vortex_settlement_batches_total",
                        "Transactions that settled several events together.", ledger.batchCount())
                .counter("vortex_settlement_batches_one_by_one_total",
                        "Batches rolled back and applied one event at a time (a redelivery, or an event the ledger "
                                + "refused). Rises after a restart; a steady rise means a replayed stream.",
                        ledger.batchesOneByOneCount())
                .gauge("vortex_ledger_drift_accounts",
                        "Account balances that do not equal the sum of their ledger entries (must be 0).",
                        reconciliation.drift().size())
                .gauge("vortex_risk_ledger_mismatch_accounts",
                        "Account balances that differ between PostgreSQL and Redis, unchanged for 3 passes (must be 0).",
                        reconciliation.mismatches().size())
                .counter("vortex_reconcile_passes_total", "Completed reconciliation passes.",
                        reconciliation.passCount())
                .counter("vortex_reconcile_errors_total", "Reconciliation passes that could not run.",
                        reconciliation.errorCount())
                .gauge("vortex_reconcile_last_pass_timestamp_seconds",
                        "Unix time of the last completed reconciliation pass (0 before the first).",
                        reconciliation.lastPassEpochSeconds())
                .gauge("vortex_ledger_full_scan_last_success_timestamp_seconds",
                        "Unix time of the last full ledger drift scan that completed (0 before the first). Drift outside "
                                + "the recently touched accounts is only seen by it.",
                        reconciliation.lastFullScanEpochSeconds())
                .counter("vortex_ledger_full_scan_errors_total", "Full ledger drift scans that failed.",
                        reconciliation.fullScanErrorCount())
                .render();
    }

    /** The reconciliation loop's view of PostgreSQL and Redis. */
    private static final class JdbcRedisStores implements ReconciliationLoop.Stores {
        private static final String RECENT_SQL =
                "SELECT account_id, asset, available, locked FROM accounts "
                        + "WHERE updated_at >= NOW() - make_interval(secs => ?) ORDER BY updated_at DESC LIMIT ?";
        private static final String ONE_SQL =
                "SELECT available, locked FROM accounts WHERE account_id = ? AND asset = ?";

        private final DataSource ds;
        private final PostgresSettlementRepository ledger;
        private final BalanceHoldStore risk;
        private final long lookbackSeconds;
        private final int maxAccounts;
        private final Duration fullScanTimeout;

        JdbcRedisStores(final DataSource ds, final PostgresSettlementRepository ledger, final BalanceHoldStore risk,
                        final long lookbackSeconds, final int maxAccounts, final Duration fullScanTimeout) {
            this.ds = ds;
            this.ledger = ledger;
            this.risk = risk;
            this.lookbackSeconds = lookbackSeconds;
            this.maxAccounts = maxAccounts;
            this.fullScanTimeout = fullScanTimeout;
        }

        @Override
        public List<DriftFinding> recentLedgerDrift() throws SQLException {
            return ledger.findRecentAccountDrift(lookbackSeconds, maxAccounts);
        }

        @Override
        public List<DriftFinding> fullLedgerDrift() throws SQLException {
            return ledger.findAccountDrift(fullScanTimeout);
        }

        @Override
        public Map<Key, Balances> recentlyTouchedLedgerBalances() throws SQLException {
            final Map<Key, Balances> out = new HashMap<>();
            try (Connection c = ds.getConnection(); PreparedStatement ps = c.prepareStatement(RECENT_SQL)) {
                ps.setDouble(1, lookbackSeconds);
                ps.setInt(2, maxAccounts);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        // NUMERIC columns, read exactly: getLong throws on a balance beyond 64 bits.
                        out.put(new Key(rs.getLong(1), rs.getString(2)),
                                new Balances(rs.getBigDecimal(3), rs.getBigDecimal(4)));
                    }
                }
            }
            return out;
        }

        @Override
        public Map<Key, Balances> ledgerBalances(final Collection<Key> keys) throws SQLException {
            final Map<Key, Balances> out = new HashMap<>();
            try (Connection c = ds.getConnection(); PreparedStatement ps = c.prepareStatement(ONE_SQL)) {
                for (final Key key : keys) {
                    ps.setLong(1, key.accountId());
                    ps.setString(2, key.asset());
                    try (ResultSet rs = ps.executeQuery()) {
                        if (rs.next()) {
                            out.put(key, new Balances(rs.getBigDecimal(1), rs.getBigDecimal(2)));
                        }
                    }
                }
            }
            return out;
        }

        @Override
        public Balances riskBalance(final Key key) {
            final BalanceHoldStore.Balance b = risk.getBalance(key.accountId(), key.asset());
            return new Balances(b.available(), b.locked());
        }
    }
}
