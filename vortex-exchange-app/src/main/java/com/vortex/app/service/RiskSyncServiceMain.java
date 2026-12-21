package com.vortex.app.service;

import com.vortex.contracts.SymbolCatalog;
import com.vortex.contracts.TopicNames;
import com.vortex.contracts.config.Env;
import com.vortex.contracts.kafka.TopicIdentity;
import com.vortex.risk.RedisBalanceHoldStore;
import com.vortex.risk.RedisConnectionSettings;
import com.vortex.risk.RiskHoldSyncConsumer;
import org.apache.kafka.clients.admin.Admin;

import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.time.Duration;
import java.util.List;

/**
 * Keeps the Redis risk store (the balances the gateway checks) in step with the engine: applies trades and
 * releases finished orders' holds from {@code settlement.events} ({@link RiskHoldSyncConsumer}).
 *
 * <p>Fail-stop like the settlement service: on any error the consumer stops without committing, the process
 * exits 1 and the event is applied again after the restart (every operation is idempotent on its event id).
 * That includes the store's own refusals, each logged at ERROR with what it means: a trade more than one id
 * ahead of the last one applied (a gap: {@code TradeGapException}), a credit beyond the balance limit, and a
 * hold that contradicts its account.
 *
 * <p>{@code /ready} is 200 only while the consumer holds its partition and has polled since it got it.
 *
 * <p>Environment: {@code VORTEX_KAFKA_BOOTSTRAP}, {@code VORTEX_SYMBOLS}, {@code VORTEX_TOPIC_SUFFIX},
 * {@code VORTEX_REDIS_URL}, {@code VORTEX_REDIS_COMMAND_TIMEOUT_MS} / {@code VORTEX_REDIS_CONNECT_TIMEOUT_MS}
 * (default 60000 / 10000), {@code VORTEX_OPS_HOST} / {@code VORTEX_OPS_PORT}.
 */
public final class RiskSyncServiceMain {
    private static final Logger LOG = System.getLogger(RiskSyncServiceMain.class.getName());

    private RiskSyncServiceMain() {
    }

    /** Topic ids recorded in Redis under {@code risk:topic-id:<group>:<topic>}. */
    static final class RedisTopicIds implements TopicIdentity.Store, AutoCloseable {
        private final io.lettuce.core.RedisClient client;
        private final io.lettuce.core.api.StatefulRedisConnection<String, String> connection;
        private final String group;

        RedisTopicIds(final String redisUrl, final RedisConnectionSettings settings, final String group) {
            this.client = settings.newClient(redisUrl);
            try {
                this.connection = client.connect();
            } catch (final RuntimeException e) {
                client.shutdown();
                throw e;
            }
            this.group = group;
        }

        static String key(final String group, final String topic) {
            return "risk:topic-id:" + group + ":" + topic;
        }

        @Override
        public java.util.Optional<String> recorded(final String topic) {
            return java.util.Optional.ofNullable(connection.sync().get(key(group, topic)));
        }

        @Override
        public void record(final String topic, final String topicId) {
            connection.sync().set(key(group, topic), topicId, io.lettuce.core.SetArgs.Builder.nx());
        }

        @Override
        public void close() {
            connection.close();
            client.shutdown();
        }
    }

    /** The risk-sync consumer group of a deployment (the rebuild checks that it is stopped and caught up). */
    static String groupId(final TopicNames topics) {
        return "vortex-risk-sync-" + topics.settlementEvents();
    }

    public static void main(final String[] args) {
        final Startup lifecycle = new Startup();
        int status;
        try {
            status = run(lifecycle);
        } catch (final Throwable t) {
            LOG.log(Level.ERROR, "risk sync service could not start", t);
            status = 1;
        }
        lifecycle.exit(status);
    }

    private static int run(final Startup lifecycle) throws Exception {
        final Env env = Env.system();
        final String bootstrap = ServiceConfig.kafkaBootstrap(env);
        final SymbolCatalog catalog = ServiceConfig.symbols(env);
        final TopicNames topics = ServiceConfig.topics(env);
        final String redisUrl = ServiceConfig.redisUrl(env);
        // Nobody waits on these commands: ride out a short Redis restart instead of fail-stopping on it. A command
        // that times out stops the consumer uncommitted; every script it runs is idempotent on redelivery.
        final RedisConnectionSettings redisSettings =
                ServiceConfig.redisConnection(env, RedisConnectionSettings.BACKGROUND);
        final String opsHost = env.get(OpsServer.HOST_VAR, "0.0.0.0");
        final int opsPort = ServiceConfig.port(env, OpsServer.PORT_VAR, OpsServer.DEFAULT_PORT, true);
        final String group = groupId(topics);

        try (RedisBalanceHoldStore risk = Startup.connect("redis", () -> new RedisBalanceHoldStore(redisUrl, redisSettings));
             Admin admin = TopicProvisionerMain.admin(bootstrap)) {
            TopicProvisionerMain.awaitTopics(admin, List.of(topics.settlementEvents()));
            TopicProvisioner.requireSinglePartition(admin, List.of(topics.settlementEvents()));
            // settlement.events must be the topic this store was built from (third review M2). The record lives in
            // Redis, beside what it vouches for: a Redis rebuilt from the ledger records the current id again.
            try (RedisTopicIds ids = new RedisTopicIds(redisUrl, redisSettings, group)) {
                final List<String> firstSeen = TopicIdentity.verify("risk sync consumer", Startup.connect("topic ids",
                        () -> TopicIdentity.ids(admin, List.of(topics.settlementEvents()))), ids);
                if (!firstSeen.isEmpty()) {
                    LOG.log(Level.WARNING, "recorded the id of {0} for group {1} (first start with this check, or "
                            + "a rebuilt Redis)", firstSeen, group);
                }
            }
            final RiskHoldSyncConsumer consumer = new RiskHoldSyncConsumer(bootstrap, group, topics, risk,
                    catalog.asIdMap());
            final KafkaLag lag = new KafkaLag(admin);
            // Ready: the consumer holds its partition and hears from Kafka, and Redis answers (third review M3).
            try (OpsServer ops = new OpsServer(opsHost, opsPort, () -> consumer.failure() == null,
                    () -> consumer.ready() && risk.ping(Duration.ofSeconds(2)),
                    () -> new PrometheusText()
                            .counter("vortex_risk_sync_events_applied_total",
                                    "Events read from settlement.events since start (trades and releases are applied, "
                                            + "holds are skipped).", consumer.appliedCount())
                            .gauge("vortex_risk_sync_consumer_lag",
                                    "Records in settlement.events not yet committed by the risk sync group.",
                                    lag.groupLag(group, List.of(topics.settlementEvents())))
                            .counter("vortex_risk_sync_trades_already_applied_total",
                                    "Trades the risk store had applied before (redeliveries and engine replays); "
                                            + "they are skipped.", consumer.tradesAlreadyAppliedCount())
                            .counter("vortex_risk_sync_trades_below_mark_total",
                                    "Of those, trades whose id was below the symbol's last applied trade (a replay after "
                                            + "an engine restart, or trade ids issued again: runbook 6.12).",
                                    consumer.tradesBelowMarkCount())
                            .counter("vortex_risk_sync_failures_total",
                                    "1 once the consumer has stopped on an error (the process then exits).",
                                    consumer.failure() == null ? 0 : 1)
                            .render()).start()) {
                lifecycle.onShutdown("risk-sync", Duration.ofSeconds(20), consumer::stop);
                LOG.log(Level.INFO, "risk sync service started: group {0}, ops on port {1}", group, String.valueOf(ops.port()));
                consumer.run();
            } finally {
                if (consumer.failure() != null) {
                    Startup.haltIfStillAlive(Duration.ofSeconds(15), 1);
                }
                consumer.close();
            }
            if (consumer.failure() != null) {
                LOG.log(Level.ERROR, "risk sync consumer stopped on an error; exiting 1 so the supervisor restarts "
                        + "the service and the event is applied again", consumer.failure());
                return 1;
            }
        }
        LOG.log(Level.INFO, "risk sync service stopped cleanly");
        return 0;
    }
}
