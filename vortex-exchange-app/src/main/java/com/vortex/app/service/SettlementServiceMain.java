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
        final long lookbackSeconds = ServiceConfig.positiveLong(env, "VORTEX_RECONCILE_LOOKBACK_SECONDS", 900L);
        final int maxAccounts = ServiceConfig.positiveInt(env, "VORTEX_RECONCILE_MAX_ACCOUNTS", 5_000);
        final String opsHost = env.get(OpsServer.HOST_VAR, "0.0.0.0");
        final int opsPort = ServiceConfig.port(env, OpsServer.PORT_VAR, OpsServer.DEFAULT_PORT, true);
        final String group = groupId(topics);

        final AtomicBoolean failed = new AtomicBoolean();
        try (HikariDataSource ds = Startup.connect("postgres at " + db.url(),
                () -> PostgresDataSources.pooled(db.url(), db.user(), db.password(), poolSize, dbTimeouts));
             RedisBalanceHoldStore risk = Startup.connect("redis", () -> new RedisBalanceHoldStore(redisUrl, redisSettings));
             Admin admin = TopicProvisionerMain.admin(bootstrap)) {
            final List<String> created = Startup.connect("ledger schema", () -> LedgerSchema.ensure(ds));
            if (!created.isEmpty()) {
                LOG.log(Level.WARNING, "ledger tables were missing and have been created: {0}", created);
            }
            TopicProvisionerMain.awaitTopics(admin, List.of(topics.settlementEvents(), topics.fundsCommands()));
            TopicProvisioner.requireSinglePartition(admin, TopicProvisioner.singlePartitionTopics(topics));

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
                         new JdbcRedisStores(ds, ledger, risk, lookbackSeconds, maxAccounts));
                 OpsServer ops = new OpsServer(opsHost, opsPort, () -> !failed.get(),
                         consumer::ready,
                         () -> metrics(consumer, ledger, reconciliation, lag.groupLag(group, consumed), failed.get()))
                         .route("/reconciliation",
                                 () -> new OpsServer.Reply(200, "application/json", reconciliation.toJson()))
                         .start()) {
                reconciliation.start(reconcileSeconds);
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

        JdbcRedisStores(final DataSource ds, final PostgresSettlementRepository ledger, final BalanceHoldStore risk,
                        final long lookbackSeconds, final int maxAccounts) {
            this.ds = ds;
            this.ledger = ledger;
            this.risk = risk;
            this.lookbackSeconds = lookbackSeconds;
            this.maxAccounts = maxAccounts;
        }

        @Override
        public List<DriftFinding> ledgerDrift() throws SQLException {
            return ledger.findAccountDrift();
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
