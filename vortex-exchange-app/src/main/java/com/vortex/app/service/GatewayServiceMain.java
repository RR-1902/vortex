package com.vortex.app.service;

import com.vortex.contracts.AmountLimits;
import com.vortex.contracts.SymbolCatalog;
import com.vortex.contracts.SymbolConfig;
import com.vortex.contracts.TopicNames;
import com.vortex.contracts.config.Env;
import com.vortex.gateway.ApiGatewayPipeline;
import com.vortex.gateway.JwtVerifier;
import com.vortex.gateway.KafkaOrderPublisher;
import com.vortex.gateway.PendingIntentRecovery;
import com.vortex.gateway.RedisOrderAdmission;
import com.vortex.gateway.RedisOrderIdAllocator;
import com.vortex.gateway.RedisPerimeterClient;
import com.vortex.gateway.RedisRateLimiter;
import com.vortex.gateway.VortexGrpcServer;
import com.vortex.gateway.VortexTracer;
import com.vortex.risk.PreTradeRiskService;
import com.vortex.risk.RedisBalanceHoldStore;
import com.vortex.risk.RedisConnectionSettings;
import io.lettuce.core.RedisClient;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.api.StatefulRedisConnection;
import io.opentelemetry.api.GlobalOpenTelemetry;
import org.apache.kafka.clients.admin.Admin;

import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;

/**
 * The gateway as a service: the public HTTP API ({@link GatewayHttpApi}) and the gRPC order endpoint, both in
 * front of one {@link ApiGatewayPipeline} whose state is entirely in Redis and Kafka, so any number of
 * gateway processes behave as one (shared rate limit, idempotency keys with write-ahead intents, order id
 * sequence, fund holds). It also runs {@link PendingIntentRecovery}, which finishes requests another gateway
 * (or this one, before a crash) left half done.
 *
 * <p><b>Fail-stop.</b> The only loop here is the consumer behind {@code GET /v1/orders}; if it stops on an
 * error the process exits 1 and is restarted. Redis or Kafka being unreachable does not stop the gateway:
 * requests answer 503 until the dependency is back.
 *
 * <p>Environment: {@code VORTEX_KAFKA_BOOTSTRAP}, {@code VORTEX_REDIS_URL}, {@code VORTEX_SYMBOLS},
 * {@code VORTEX_TOPIC_SUFFIX}, {@code VORTEX_JWT_SECRET} (required, at least 32 bytes),
 * {@code VORTEX_GATEWAY_HOST} (default 0.0.0.0), {@code VORTEX_GATEWAY_PORT} (default 8080),
 * {@code VORTEX_GRPC_PORT} (default 9000; 0 = no gRPC), {@code VORTEX_DEMO_MODE} (default false),
 * {@code VORTEX_DEMO_FUNDS}, {@code VORTEX_DEMO_TOKEN_TTL_SECONDS} (default 3600),
 * {@code VORTEX_DEMO_FUNDING_TIMEOUT_MS} (default 5000), {@code VORTEX_DEMO_SESSIONS_PER_MINUTE} (per client
 * address, default 30), {@code VORTEX_ADMIN_TOKEN} (unset = no admin endpoint; refused together with demo mode
 * unless {@code VORTEX_ALLOW_DEMO_WITH_ADMIN=true}), {@code VORTEX_MAX_DEPOSIT_AMOUNT} (default 10^15),
 * {@code VORTEX_TRUSTED_PROXIES} (CIDR blocks whose {@code X-Real-IP} is believed; default none),
 * {@code VORTEX_RATE_LIMIT_PER_SECOND} (order requests per account, default 200),
 * {@code VORTEX_READ_RATE_LIMIT_PER_SECOND} (default 50), {@code VORTEX_ORDER_ACK_TIMEOUT_MS} (default 5000),
 * {@code VORTEX_INTENT_STALE_SECONDS} (default 30) and {@code VORTEX_MAX_ORDER_RATE} (order ids per second the
 * deployment is sized for, default 8000): the three are checked together against the engine's replay window
 * ({@link #timing}), {@code VORTEX_IDEMPOTENCY_TTL_SECONDS} (default 86400),
 * {@code VORTEX_ORDER_VIEW_PER_ACCOUNT} (default 100), {@code VORTEX_ORDER_VIEW_MAX_ACCOUNTS} (default 2000),
 * {@code VORTEX_ORDER_ID_FLOOR} (default 0: leave the order id sequence alone),
 * {@code VORTEX_REDIS_COMMAND_TIMEOUT_MS} / {@code VORTEX_REDIS_CONNECT_TIMEOUT_MS} (default 2000 / 2000).
 *
 * <p><b>Bounded waits.</b> No request waits for an unbounded time on a dependency: every Redis command at most
 * the command timeout (commands are refused at once while the connection is down), every Kafka write at most
 * the ack timeout ({@link KafkaOrderPublisher}, {@link FundsCommandPublisher}), a demo session's wait for its
 * funding at most {@code VORTEX_DEMO_FUNDING_TIMEOUT_MS}, the readiness probe two seconds ({@link KafkaLag}).
 *
 * <p>{@code /ready} is 200 when the order view follows Kafka, Redis answers and the order log is writable
 * ({@link OrderLogReadiness}).
 */
public final class GatewayServiceMain {
    /** Demo accounts are numbered from here up, far above any id a test or a real account would use. */
    static final long DEMO_ACCOUNT_BASE = 5_000_000_000L;
    static final String DEMO_ACCOUNT_SEQUENCE_KEY = "vortex:demo-account-seq";
    private static final Logger LOG = System.getLogger(GatewayServiceMain.class.getName());

    /**
     * Demo account ids come from the same kind of sequence as order ids ({@code order_id.lua}), at one id per
     * millisecond of Redis time: {@code max(last + 1, now in ms)}. A plain counter restarted below ids it had
     * already issued whenever its key was lost or rolled back, and the next visitor was then handed an account
     * that already existed, with its balances and orders and a deposit id ({@code demo-<account>-<asset>})
     * that the ledger had already applied. Milliseconds since 1970 are far above {@link #DEMO_ACCOUNT_BASE}
     * and far below 2^53, so the ids stay exact in JSON. The same limit applies as for order ids: a loss and a
     * new allocation inside one step (here a millisecond) can repeat an id.
     */
    static final int DEMO_ACCOUNT_IDS_PER_MILLISECOND = 1;
    static final String DEPOSIT_ID_PREFIX = "deposit-id:";
    private static final Duration SWEEP_PERIOD = Duration.ofSeconds(1);
    /** Raises the order id sequence to ARGV[1] if it is lower; never lowers it. Returns 1 if it was raised. */
    private static final String RAISE_SEQUENCE_LUA =
            "local cur = tonumber(redis.call('GET', KEYS[1]) or '0') "
                    + "if cur < tonumber(ARGV[1]) then redis.call('SET', KEYS[1], ARGV[1]) return 1 end return 0";

    private GatewayServiceMain() {
    }

    public static void main(final String[] args) {
        final Startup lifecycle = new Startup();
        int status;
        try {
            status = run(lifecycle);
        } catch (final Throwable t) {
            LOG.log(Level.ERROR, "gateway could not start", t);
            status = 1;
        }
        lifecycle.exit(status);
    }

    private static int run(final Startup lifecycle) throws Exception {
        final Env env = Env.system();
        final String bootstrap = ServiceConfig.kafkaBootstrap(env);
        final String redisUrl = ServiceConfig.redisUrl(env);
        final SymbolCatalog catalog = ServiceConfig.symbols(env);
        final TopicNames topics = ServiceConfig.topics(env);
        final JwtVerifier jwt = new JwtVerifier(ServiceConfig.jwtSecret(env));
        final int grpcPort = ServiceConfig.port(env, "VORTEX_GRPC_PORT", 9000, true);
        final GatewayHttpApi.Settings settings = settings(env, catalog);
        final int ordersPerSecond = ServiceConfig.positiveInt(env, "VORTEX_RATE_LIMIT_PER_SECOND", 200);
        final int readsPerSecond = ServiceConfig.positiveInt(env, "VORTEX_READ_RATE_LIMIT_PER_SECOND", 50);
        final int demoPerMinute = ServiceConfig.positiveInt(env, "VORTEX_DEMO_SESSIONS_PER_MINUTE", 30);
        // Refuses to start with timeouts under which an order could be published after its id has left the
        // engine's replay window (it would be rejected STALE_ORDER_ID after the client was told 202).
        final Timing timing = timing(env);
        final Duration ackTimeout = timing.ackTimeout();
        final Duration responseTtl = Duration.ofSeconds(
                ServiceConfig.positiveLong(env, "VORTEX_IDEMPOTENCY_TTL_SECONDS", 86_400L));
        final Duration intentStale = timing.intentStale();
        final int viewPerAccount = ServiceConfig.positiveInt(env, "VORTEX_ORDER_VIEW_PER_ACCOUNT",
                OrderProjection.DEFAULT_ORDERS_PER_ACCOUNT);
        final int viewMaxAccounts = ServiceConfig.positiveInt(env, "VORTEX_ORDER_VIEW_MAX_ACCOUNTS",
                OrderProjection.DEFAULT_MAX_ACCOUNTS);
        final long orderIdFloor = env.getLong("VORTEX_ORDER_ID_FLOOR", 0L);
        if (orderIdFloor < 0L) {
            throw new IllegalStateException("VORTEX_ORDER_ID_FLOOR must not be negative, got: " + orderIdFloor);
        }
        if (settings.demoMode()) {
            LOG.log(Level.ERROR, demoBanner(settings));
        }
        LOG.log(Level.INFO, "client addresses: X-Real-IP is believed from {0}; every other peer is counted under "
                + "its own address (IPv6 by /64)", settings.trustedProxies());
        for (final SymbolConfig s : catalog.all()) {
            if (s.qtyScale() != 1L) {
                LOG.log(Level.WARNING, "{0}: qtyScale is {1}, so {2} balances and holds are counted in units of "
                                + "1/(priceScale x qtyScale) = 1/({3} x {1}) {2}: the engine holds price x quantity "
                                + "without rescaling. A client that formats {2} balances with priceScale alone is "
                                + "off by a factor of {1}.",
                        s.symbol(), String.valueOf(s.qtyScale()), s.quoteAsset(), String.valueOf(s.priceScale()));
            }
        }

        // A client waits on every Redis command here: short timeouts, and nothing queued while disconnected, so
        // an outage is answered 503 at once instead of after a minute (ADR 0018).
        final RedisConnectionSettings redisSettings =
                ServiceConfig.redisConnection(env, RedisConnectionSettings.REQUEST_PATH);
        LOG.log(Level.INFO, "redis: command timeout {0} ms, connect timeout {1} ms, commands refused while "
                        + "disconnected; order log: every write answered within {2} ms",
                String.valueOf(redisSettings.commandTimeout().toMillis()),
                String.valueOf(redisSettings.connectTimeout().toMillis()),
                String.valueOf(Math.max(1_000L, ackTimeout.toMillis())));

        final CountDownLatch done = new CountDownLatch(1);
        try (RedisPerimeterClient perimeter = Startup.connect("redis (perimeter)",
                     () -> new RedisPerimeterClient(redisUrl, redisSettings));
             RedisBalanceHoldStore holds = Startup.connect("redis (risk store)",
                     () -> new RedisBalanceHoldStore(redisUrl, redisSettings));
             RedisScripts redis = Startup.connect("redis (counters)", () -> new RedisScripts(redisUrl, redisSettings));
             Admin admin = TopicProvisionerMain.admin(bootstrap)) {
            TopicProvisionerMain.awaitTopics(admin,
                    List.of(topics.ordersInbound(), topics.fundsCommands(), topics.ordersEvents()));
            if (orderIdFloor > 0L
                    && redis.raiseSequence(RedisPerimeterClient.DEFAULT_ORDER_SEQUENCE_KEY, orderIdFloor)) {
                LOG.log(Level.WARNING, "VORTEX_ORDER_ID_FLOOR: the order id sequence was below {0} and has been "
                        + "raised to it", String.valueOf(orderIdFloor));
            }

            final OrderProjection projection = new OrderProjection(catalog, viewPerAccount, viewMaxAccounts);
            try (KafkaOrderPublisher orderLog = new KafkaOrderPublisher(bootstrap, topics, ackTimeout);
                 FundsCommandPublisher fundsLog = new FundsCommandPublisher(bootstrap, topics, ackTimeout);
                 OrderEventsFollower follower =
                         new OrderEventsFollower(bootstrap, topics.ordersEvents(), projection)) {
                // Readiness follows the order log: the last real write if there was one in the last 10 s,
                // otherwise a metadata probe (at most one broker round trip every 5 s).
                final KafkaLag broker = new KafkaLag(admin);
                // Each symbol's own partition: the one its orders are written to and its engine reads.
                final int inboundPartitions = Startup.connect("partitions of " + topics.ordersInbound(),
                        () -> TopicProvisioner.partitionCount(admin, topics.ordersInbound()));
                final OrderLogReadiness orderLogReady = new OrderLogReadiness(orderLog,
                        symbol -> !Double.isNaN(broker.endOffset(topics.ordersInbound(),
                                com.vortex.matching.eventsource.KafkaMatchingConsumerLoop.partitionFor(symbol,
                                        inboundPartitions))),
                        catalog.asNameMap().keySet(), Duration.ofSeconds(10), Duration.ofSeconds(5));
                final RedisOrderIdAllocator orderIds = new RedisOrderIdAllocator(perimeter, timing.maxOrderRate(),
                        timing.latestPublish(), REPLAY_WINDOW_IDS);
                // Rate limit, key claim with the intent, order id and reserve in one Redis script: one fsync per
                // request where the separate calls were four writes and a read in turn (ADR 0020).
                final ApiGatewayPipeline pipeline = new ApiGatewayPipeline(jwt,
                        new RedisOrderAdmission(perimeter, ordersPerSecond, 1_000L, orderIds, holds.orderSeenTtl()),
                        perimeter, new PreTradeRiskService(holds, catalog.asNameMap()), orderLogReady, responseTtl,
                        ApiGatewayPipeline.DEFAULT_INTENT_TTL);
                final PendingIntentRecovery recovery = new PendingIntentRecovery(pipeline, perimeter, intentStale,
                        100, SWEEP_PERIOD);

                final Thread followerThread = Thread.ofPlatform().name("gateway-order-view").start(() -> {
                    try {
                        follower.run();
                    } finally {
                        done.countDown();
                    }
                });
                final GatewayHttpApi http = new GatewayHttpApi(settings, catalog, jwt, pipeline, holds, projection,
                        fundsLog::publish,
                        (eventId, fingerprint) -> perimeter.bindOnce(DEPOSIT_ID_PREFIX + eventId, fingerprint),
                        () -> perimeter.nextTimeFlooredId(DEMO_ACCOUNT_SEQUENCE_KEY,
                                DEMO_ACCOUNT_IDS_PER_MILLISECOND).id(),
                        new RedisRateLimiter(perimeter, demoPerMinute, 60_000L),
                        new RedisRateLimiter(perimeter, readsPerSecond, 1_000L),
                        () -> follower.failure() == null && followerThread.isAlive(),
                        () -> follower.following() && redis.ping() && orderLogReady.ready(),
                        () -> metrics(perimeter, recovery, follower, orderIds, orderLogReady, timing));
                final VortexGrpcServer grpc = grpcPort == 0 ? null
                        : new VortexGrpcServer(grpcPort, pipeline, new VortexTracer(GlobalOpenTelemetry.get()));
                try {
                    recovery.start();
                    http.start();
                    if (grpc != null) {
                        grpc.start();
                    }
                    lifecycle.onShutdown("gateway", Duration.ofSeconds(20), () -> {
                        follower.stop();
                        done.countDown();
                    });
                    LOG.log(Level.INFO, "gateway started: HTTP {0}:{1}, gRPC {2}, symbols {3}, demo mode {4}, admin "
                                    + "endpoint {5}", settings.host(), String.valueOf(http.port()),
                            grpc == null ? "off" : String.valueOf(grpc.port()), catalog.asNameMap().keySet(),
                            settings.demoMode(), settings.adminToken() != null);
                    done.await();
                } finally {
                    if (follower.failure() != null) {
                        Startup.haltIfStillAlive(Duration.ofSeconds(15), 1);
                    }
                    // Stop taking requests first, then let the sweeper and the follower finish.
                    http.close();
                    if (grpc != null) {
                        grpc.close();
                    }
                    recovery.stop();
                    follower.stop();
                    followerThread.join(10_000L);
                }
                if (follower.failure() != null || !lifecycle.stopping()) {
                    LOG.log(Level.ERROR, "the order-view consumer stopped; exiting 1 so the supervisor restarts the "
                            + "gateway", follower.failure());
                    return 1;
                }
            }
        }
        LOG.log(Level.INFO, "gateway stopped cleanly");
        return 0;
    }

    static GatewayHttpApi.Settings settings(final Env env, final SymbolCatalog catalog) {
        final boolean demoMode = env.getBoolean("VORTEX_DEMO_MODE", false);
        final Map<String, Long> demoFunds = ServiceConfig.assetAmounts(env, "VORTEX_DEMO_FUNDS", catalog);
        if (demoMode && demoFunds.isEmpty()) {
            throw new IllegalStateException("VORTEX_DEMO_FUNDS must be set when VORTEX_DEMO_MODE=true, "
                    + "e.g. USD:100000000,BTC:1000");
        }
        final String adminToken = ServiceConfig.adminToken(env);
        // Demo mode hands out funded accounts to anyone; an admin token means deposits here are meant to be
        // real. The two together are almost always a production stack that kept its demo switch on.
        if (demoMode && adminToken != null && !env.getBoolean("VORTEX_ALLOW_DEMO_WITH_ADMIN", false)) {
            throw new IllegalStateException("VORTEX_DEMO_MODE=true and VORTEX_ADMIN_TOKEN are both set: demo mode "
                    + "gives a funded account to anyone who asks, which makes no sense where an operator deposits "
                    + "real funds. Unset one of them, or set VORTEX_ALLOW_DEMO_WITH_ADMIN=true if this stack "
                    + "really is a test stack that needs both (the load generator's admin mode, for example).");
        }
        if (env.getBoolean("VORTEX_TRUST_FORWARDED_FOR", false)) {
            throw new IllegalStateException("VORTEX_TRUST_FORWARDED_FOR=true is no longer supported: it believed "
                    + "X-Real-IP from every peer, so a direct client could choose its own address. Set "
                    + "VORTEX_TRUSTED_PROXIES to the address(es) of your reverse proxy instead, as CIDR blocks, "
                    + "e.g. 172.28.0.10/32");
        }
        final long maxDeposit = ServiceConfig.positiveLong(env, "VORTEX_MAX_DEPOSIT_AMOUNT",
                AmountLimits.DEFAULT_MAX_DEPOSIT);
        if (maxDeposit > AmountLimits.MAX_ACCOUNT_BALANCE) {
            throw new IllegalStateException("VORTEX_MAX_DEPOSIT_AMOUNT must be at most "
                    + AmountLimits.MAX_ACCOUNT_BALANCE + " (the most one account may hold), got: " + maxDeposit);
        }
        for (final Map.Entry<String, Long> e : demoFunds.entrySet()) {
            if (e.getValue() > maxDeposit) {
                throw new IllegalStateException("VORTEX_DEMO_FUNDS amount for " + e.getKey() + " exceeds "
                        + "VORTEX_MAX_DEPOSIT_AMOUNT (" + maxDeposit + ")");
            }
        }
        return new GatewayHttpApi.Settings(
                env.get("VORTEX_GATEWAY_HOST", "0.0.0.0"),
                ServiceConfig.port(env, "VORTEX_GATEWAY_PORT", 8080, true),
                demoMode, demoFunds,
                Duration.ofSeconds(ServiceConfig.positiveLong(env, "VORTEX_DEMO_TOKEN_TTL_SECONDS", 3_600L)),
                Duration.ofMillis(ServiceConfig.positiveLong(env, "VORTEX_DEMO_FUNDING_TIMEOUT_MS", 5_000L)),
                adminToken,
                ServiceConfig.trustedProxies(env),
                ServiceConfig.positiveInt(env, "VORTEX_ORDER_VIEW_PER_ACCOUNT",
                        OrderProjection.DEFAULT_ORDERS_PER_ACCOUNT),
                maxDeposit);
    }

    /** The engine's replay window, in order ids. */
    static final long REPLAY_WINDOW_IDS = com.vortex.matching.book.OrderIdReplayWindow.DEFAULT_WINDOW_SIZE;

    /**
     * The settings that decide how late an order can be published, checked against the replay window.
     *
     * @param latestPublish stale threshold + sweep period + ack timeout: the latest an order of a healthy
     *                      gateway is published after its id was allocated
     */
    record Timing(Duration ackTimeout, Duration intentStale, long maxOrderRate, Duration latestPublish) {
    }

    /**
     * Reads {@code VORTEX_ORDER_ACK_TIMEOUT_MS} (default 5000), {@code VORTEX_INTENT_STALE_SECONDS} (default
     * 30) and {@code VORTEX_MAX_ORDER_RATE} (order ids per second the deployment is sized for, default 8000,
     * the rate at which ids follow the clock) and refuses them if an order could be published after its id has
     * left the engine's replay window at that rate: the window of 2^20 ids spans 2^20 / max(rate, 8000)
     * seconds, and stale threshold + sweep period + ack timeout must be shorter.
     */
    static Timing timing(final Env env) {
        final Duration ack = Duration.ofMillis(ServiceConfig.positiveLong(env, "VORTEX_ORDER_ACK_TIMEOUT_MS", 5_000L));
        final Duration stale =
                Duration.ofSeconds(ServiceConfig.positiveLong(env, "VORTEX_INTENT_STALE_SECONDS", 30L));
        final long maxRate =
                ServiceConfig.positiveLong(env, "VORTEX_MAX_ORDER_RATE", RedisOrderIdAllocator.IDS_PER_SECOND);
        try {
            return new Timing(ack, stale, maxRate, RedisOrderIdAllocator.requirePublishWithinReplayWindow(
                    ack, stale, SWEEP_PERIOD, REPLAY_WINDOW_IDS, maxRate));
        } catch (final IllegalArgumentException e) {
            throw new IllegalStateException("VORTEX_ORDER_ACK_TIMEOUT_MS, VORTEX_INTENT_STALE_SECONDS and "
                    + "VORTEX_MAX_ORDER_RATE do not fit together: " + e.getMessage() + ". Lower the timeouts or "
                    + "the rate (a deployment that really needs both needs a larger replay window in the engine).", e);
        }
    }

    /** One block that cannot be mistaken for a routine line, logged at ERROR when demo mode is on. */
    static String demoBanner(final GatewayHttpApi.Settings settings) {
        final String bar = "#".repeat(100);
        return "\n" + bar + "\n"
                + "##\n"
                + "##   VORTEX_DEMO_MODE=true : THIS GATEWAY GIVES AWAY FUNDED ACCOUNTS\n"
                + "##\n"
                + "##   Anyone who can reach it can POST /v1/demo/session and receive a new account credited with\n"
                + "##   " + settings.demoFunds() + " and a token for it. No login, no limit other than the\n"
                + "##   per-address rate limit.\n"
                + "##\n"
                + "##   That is right for a demonstration stack and nowhere else. If balances on this deployment\n"
                + "##   mean anything, stop it and unset VORTEX_DEMO_MODE.\n"
                + (settings.adminToken() != null
                ? "##\n##   VORTEX_ADMIN_TOKEN is set too (allowed by VORTEX_ALLOW_DEMO_WITH_ADMIN=true): admin deposits\n"
                + "##   and free demo funds share one ledger here.\n" : "")
                + "##\n" + bar;
    }

    private static String metrics(final RedisPerimeterClient perimeter, final PendingIntentRecovery recovery,
                                  final OrderEventsFollower follower, final RedisOrderIdAllocator orderIds,
                                  final OrderLogReadiness orderLog, final Timing timing) {
        double pending;
        try {
            pending = perimeter.pendingCount();
        } catch (final RuntimeException e) {
            pending = Double.NaN;
        }
        return new PrometheusText()
                .gauge("vortex_gateway_pending_intents",
                        "Requests accepted into the idempotency store but not finished yet (should return to 0).",
                        pending)
                .counter("vortex_gateway_response_store_failures_total",
                        "Responses sent to Redis without waiting that Redis did not confirm; their intents stay "
                                + "pending until a retry or the sweeper finishes them.", perimeter.completionFailures())
                .counter("vortex_gateway_intents_resumed_total",
                        "Unfinished requests the recovery sweeper picked up (each attempt counts).",
                        recovery.resumedCount())
                .counter("vortex_gateway_intents_recovered_total",
                        "Resumed requests that reached a final outcome.", recovery.completedCount())
                .counter("vortex_gateway_intent_resume_failures_total",
                        "Resumed requests that could not finish yet and will be retried.", recovery.failedCount())
                .counter("vortex_gateway_intent_sweep_errors_total",
                        "Recovery sweeps that could not read the store.", recovery.sweepErrorCount())
                .gauge("vortex_gateway_order_id_rate_per_second",
                        "Order ids consumed per second of Redis time over the last ~10 s, all gateways together "
                                + "(8000 = the clock's own rate; NaN until measured). Above "
                                + "vortex_gateway_order_id_max_rate_per_second the replay window is shorter than "
                                + "the timeouts were checked against.", orderIds.observedIdsPerSecond())
                .gauge("vortex_gateway_order_id_max_rate_per_second",
                        "VORTEX_MAX_ORDER_RATE: the allocation rate the timeouts were checked against.",
                        timing.maxOrderRate())
                .gauge("vortex_gateway_order_id_lead",
                        "How many ids the order id sequence is ahead of the clock (0 = on the clock).",
                        orderIds.lead())
                .gauge("vortex_gateway_replay_window_remaining_seconds",
                        "How long an order id allocated now stays inside the engine's replay window; must stay "
                                + "above vortex_gateway_latest_publish_seconds.",
                        RedisOrderIdAllocator.remainingWindow(REPLAY_WINDOW_IDS, orderIds.lead()).toMillis() / 1000.0)
                .gauge("vortex_gateway_latest_publish_seconds",
                        "Sweeper stale threshold + sweep period + order-log ack timeout: the latest an order is "
                                + "published after its id was allocated.", timing.latestPublish().toMillis() / 1000.0)
                .counter("vortex_gateway_order_id_warnings_total",
                        "Warnings logged about the order id rate or the remaining replay window.",
                        orderIds.warningCount())
                .gauge("vortex_gateway_order_log_ready",
                        "1 if the last recent order-log write succeeded (or, without one, the metadata probe).",
                        orderLog.ready() ? 1 : 0)
                .counter("vortex_gateway_failures_total",
                        "1 once the order-view consumer has failed (the process then exits).",
                        follower.failure() == null ? 0 : 1)
                .render();
    }

    /** The two small Redis scripts the gateway service itself needs, on their own connection. */
    private static final class RedisScripts implements AutoCloseable {
        private final RedisClient client;
        private final StatefulRedisConnection<String, String> connection;

        RedisScripts(final String redisUrl, final RedisConnectionSettings settings) {
            // The same timeouts as the request path: /ready pings through this connection and must not hang.
            this.client = settings.newClient(redisUrl);
            try {
                this.connection = client.connect();
            } catch (final RuntimeException e) {
                client.shutdown();
                throw e;
            }
        }

        boolean raiseSequence(final String key, final long floor) {
            final Long raised = connection.sync().eval(RAISE_SEQUENCE_LUA, ScriptOutputType.INTEGER,
                    new String[]{key}, String.valueOf(floor));
            return raised != null && raised == 1L;
        }

        boolean ping() {
            try {
                return "PONG".equals(connection.sync().ping());
            } catch (final RuntimeException e) {
                return false;
            }
        }

        @Override
        public void close() {
            connection.close();
            client.shutdown();
        }
    }
}
