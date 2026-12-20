package com.vortex.app.service;

import com.vortex.contracts.SymbolCatalog;
import com.vortex.contracts.SymbolConfig;
import com.vortex.contracts.TopicNames;
import com.vortex.contracts.config.Env;
import com.vortex.gateway.ApiGatewayPipeline;
import com.vortex.gateway.JwtVerifier;
import com.vortex.gateway.KafkaOrderPublisher;
import com.vortex.gateway.PendingIntentRecovery;
import com.vortex.gateway.RedisOrderIdAllocator;
import com.vortex.gateway.RedisPerimeterClient;
import com.vortex.gateway.RedisRateLimiter;
import com.vortex.gateway.VortexGrpcServer;
import com.vortex.gateway.VortexTracer;
import com.vortex.risk.PreTradeRiskService;
import com.vortex.risk.RedisBalanceHoldStore;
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
 * address, default 30), {@code VORTEX_ADMIN_TOKEN} (unset = no admin endpoint),
 * {@code VORTEX_TRUST_FORWARDED_FOR} (default false), {@code VORTEX_RATE_LIMIT_PER_SECOND} (order requests per
 * account, default 200), {@code VORTEX_READ_RATE_LIMIT_PER_SECOND} (default 50),
 * {@code VORTEX_ORDER_ACK_TIMEOUT_MS} (default 5000), {@code VORTEX_IDEMPOTENCY_TTL_SECONDS} (default 86400),
 * {@code VORTEX_INTENT_STALE_SECONDS} (default 30), {@code VORTEX_ORDER_VIEW_PER_ACCOUNT} (default 200),
 * {@code VORTEX_ORDER_VIEW_MAX_ACCOUNTS} (default 10000), {@code VORTEX_ORDER_ID_FLOOR} (default 0: leave the
 * order id sequence alone).
 */
public final class GatewayServiceMain {
    /** Demo accounts are numbered from here up, far above any id a test or a real account would use. */
    static final long DEMO_ACCOUNT_BASE = 5_000_000_000L;
    static final String DEMO_ACCOUNT_SEQUENCE_KEY = "vortex:demo-account-seq";
    private static final Logger LOG = System.getLogger(GatewayServiceMain.class.getName());

    /** Creates the counter at the base if Redis has never seen it, then increments. */
    private static final String NEXT_DEMO_ACCOUNT_LUA =
            "if redis.call('EXISTS', KEYS[1]) == 0 then redis.call('SET', KEYS[1], ARGV[1]) end "
                    + "return redis.call('INCR', KEYS[1])";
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
        final Duration ackTimeout =
                Duration.ofMillis(ServiceConfig.positiveLong(env, "VORTEX_ORDER_ACK_TIMEOUT_MS", 5_000L));
        final Duration responseTtl = Duration.ofSeconds(
                ServiceConfig.positiveLong(env, "VORTEX_IDEMPOTENCY_TTL_SECONDS", 86_400L));
        final Duration intentStale =
                Duration.ofSeconds(ServiceConfig.positiveLong(env, "VORTEX_INTENT_STALE_SECONDS", 30L));
        final int viewPerAccount = ServiceConfig.positiveInt(env, "VORTEX_ORDER_VIEW_PER_ACCOUNT", 200);
        final int viewMaxAccounts = ServiceConfig.positiveInt(env, "VORTEX_ORDER_VIEW_MAX_ACCOUNTS", 10_000);
        final long orderIdFloor = env.getLong("VORTEX_ORDER_ID_FLOOR", 0L);
        if (orderIdFloor < 0L) {
            throw new IllegalStateException("VORTEX_ORDER_ID_FLOOR must not be negative, got: " + orderIdFloor);
        }
        if (settings.demoMode()) {
            LOG.log(Level.WARNING, "VORTEX_DEMO_MODE=true: anyone who can reach this gateway can create funded "
                    + "accounts ({0} each). Never enable this where balances mean anything.", settings.demoFunds());
        }
        for (final SymbolConfig s : catalog.all()) {
            if (s.qtyScale() != 1L) {
                LOG.log(Level.WARNING, "{0}: qtyScale is {1}, so {2} balances and holds are counted in units of "
                                + "1/(priceScale x qtyScale) = 1/({3} x {1}) {2}: the engine holds price x quantity "
                                + "without rescaling. A client that formats {2} balances with priceScale alone is "
                                + "off by a factor of {1}.",
                        s.symbol(), String.valueOf(s.qtyScale()), s.quoteAsset(), String.valueOf(s.priceScale()));
            }
        }

        final CountDownLatch done = new CountDownLatch(1);
        try (RedisPerimeterClient perimeter =
                     Startup.connect("redis (perimeter)", () -> new RedisPerimeterClient(redisUrl));
             RedisBalanceHoldStore holds =
                     Startup.connect("redis (risk store)", () -> new RedisBalanceHoldStore(redisUrl));
             RedisScripts redis = Startup.connect("redis (counters)", () -> new RedisScripts(redisUrl));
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
                final ApiGatewayPipeline pipeline = new ApiGatewayPipeline(jwt,
                        new RedisRateLimiter(perimeter, ordersPerSecond, 1_000L), perimeter,
                        new RedisOrderIdAllocator(perimeter), new PreTradeRiskService(holds, catalog.asNameMap()),
                        orderLog, responseTtl);
                // An intent the sweeper re-publishes must still be inside the engine's replay window, or the
                // engine rejects it as stale. Refuse to start with settings that guarantee that outcome.
                RedisOrderIdAllocator.requireRecoveryWithinReplayWindow(intentStale, Duration.ofSeconds(1),
                        com.vortex.matching.book.OrderIdReplayWindow.DEFAULT_WINDOW_SIZE);
                final PendingIntentRecovery recovery = new PendingIntentRecovery(pipeline, perimeter, intentStale,
                        100, Duration.ofSeconds(1));

                final Thread followerThread = Thread.ofPlatform().name("gateway-order-view").start(() -> {
                    try {
                        follower.run();
                    } finally {
                        done.countDown();
                    }
                });
                final GatewayHttpApi http = new GatewayHttpApi(settings, catalog, jwt, pipeline, holds, projection,
                        fundsLog::publish, redis::nextDemoAccountId,
                        new RedisRateLimiter(perimeter, demoPerMinute, 60_000L),
                        new RedisRateLimiter(perimeter, readsPerSecond, 1_000L),
                        () -> follower.failure() == null && followerThread.isAlive(),
                        () -> follower.following() && redis.ping(),
                        () -> metrics(perimeter, recovery, follower));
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
        final String adminToken = env.get("VORTEX_ADMIN_TOKEN", null);
        if (adminToken != null && adminToken.length() < 16) {
            throw new IllegalStateException("VORTEX_ADMIN_TOKEN must be at least 16 characters");
        }
        return new GatewayHttpApi.Settings(
                env.get("VORTEX_GATEWAY_HOST", "0.0.0.0"),
                ServiceConfig.port(env, "VORTEX_GATEWAY_PORT", 8080, true),
                demoMode, demoFunds,
                Duration.ofSeconds(ServiceConfig.positiveLong(env, "VORTEX_DEMO_TOKEN_TTL_SECONDS", 3_600L)),
                Duration.ofMillis(ServiceConfig.positiveLong(env, "VORTEX_DEMO_FUNDING_TIMEOUT_MS", 5_000L)),
                adminToken,
                env.getBoolean("VORTEX_TRUST_FORWARDED_FOR", false),
                ServiceConfig.positiveInt(env, "VORTEX_ORDER_VIEW_PER_ACCOUNT", 200));
    }

    private static String metrics(final RedisPerimeterClient perimeter, final PendingIntentRecovery recovery,
                                  final OrderEventsFollower follower) {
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
                .counter("vortex_gateway_intents_resumed_total",
                        "Unfinished requests the recovery sweeper picked up (each attempt counts).",
                        recovery.resumedCount())
                .counter("vortex_gateway_intents_recovered_total",
                        "Resumed requests that reached a final outcome.", recovery.completedCount())
                .counter("vortex_gateway_intent_resume_failures_total",
                        "Resumed requests that could not finish yet and will be retried.", recovery.failedCount())
                .counter("vortex_gateway_intent_sweep_errors_total",
                        "Recovery sweeps that could not read the store.", recovery.sweepErrorCount())
                .counter("vortex_gateway_failures_total",
                        "1 once the order-view consumer has failed (the process then exits).",
                        follower.failure() == null ? 0 : 1)
                .render();
    }

    /** The two small Redis scripts the gateway service itself needs, on their own connection. */
    private static final class RedisScripts implements AutoCloseable {
        private final RedisClient client;
        private final StatefulRedisConnection<String, String> connection;

        RedisScripts(final String redisUrl) {
            this.client = RedisClient.create(redisUrl);
            try {
                this.connection = client.connect();
            } catch (final RuntimeException e) {
                client.shutdown();
                throw e;
            }
        }

        long nextDemoAccountId() {
            final Long id = connection.sync().eval(NEXT_DEMO_ACCOUNT_LUA, ScriptOutputType.INTEGER,
                    new String[]{DEMO_ACCOUNT_SEQUENCE_KEY}, String.valueOf(DEMO_ACCOUNT_BASE));
            return id;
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
