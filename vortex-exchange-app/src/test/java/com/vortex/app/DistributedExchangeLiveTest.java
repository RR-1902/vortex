package com.vortex.app;

import com.vortex.contracts.OrderCommandMessage;
import com.vortex.contracts.SymbolConfig;
import com.vortex.contracts.TopicNames;
import com.vortex.gateway.ApiGatewayPipeline;
import com.vortex.gateway.JwtVerifier;
import com.vortex.gateway.KafkaOrderPublisher;
import com.vortex.gateway.PendingIntentRecovery;
import com.vortex.gateway.RedisOrderAdmission;
import com.vortex.gateway.RedisOrderIdAllocator;
import com.vortex.gateway.RedisPerimeterClient;
import com.vortex.marketdata.L2OrderBookView;
import com.vortex.marketdata.MarketDataKafkaConsumer;
import com.vortex.matching.book.OrderIdReplayWindow;
import com.vortex.matching.eventsource.KafkaEventPublisher;
import com.vortex.matching.eventsource.KafkaMatchingConsumerLoop;
import com.vortex.matching.model.OrderBookSnapshot;
import com.vortex.matching.snapshot.FileSnapshotStore;
import com.vortex.risk.PreTradeRiskService;
import com.vortex.risk.RedisBalanceHoldStore;
import com.vortex.risk.RiskHoldSyncConsumer;
import com.vortex.settlement.PostgresDataSources;
import com.vortex.settlement.PostgresSettlementRepository;
import com.vortex.settlement.SettlementEventConsumer;
import com.zaxxer.hikari.HikariDataSource;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * The whole distributed exchange against real Kafka, PostgreSQL and Redis, every component talking only
 * through Kafka: gateway (JWT, Redis rate limit, Redis idempotency with write-ahead intents, Redis order id
 * sequence, Redis Lua risk holds, intent recovery sweeper) -> orders.inbound -> matching engine ->
 * settlement.events -> PostgreSQL ledger and Redis risk sync; orderbook.diffs -> market-data L2 view.
 *
 * <p>After a random order flow and then a cancel of every order, it checks the properties that matter:
 * the ledger and the risk store agree for every account, nothing is left locked, no money was created or
 * destroyed, the ledger reconciles, and the L2 view built from Kafka equals the engine's own book.
 * Skipped unless {@code VORTEX_LIVE=1}.
 */
class DistributedExchangeLiveTest {
    private static final String BOOTSTRAP = System.getenv().getOrDefault("VORTEX_KAFKA_BOOTSTRAP", "localhost:9092");
    private static final String REDIS_URL = System.getenv().getOrDefault("VORTEX_REDIS_URL", "redis://127.0.0.1:6379");
    /** A fresh symbol id per run, so this run's trade ids ((symbolId << 40) | n) never meet an earlier run's. */
    private static SymbolConfig BTC_USD;
    private static final byte[] JWT_SECRET = "vortex-distributed-live-test-secret-32b!".getBytes(StandardCharsets.UTF_8);
    private static final int ACCOUNTS = 40;
    private static final int ORDERS = 3_000;
    private static final long USD_DEPOSIT = 50_000_000L;
    private static final long BTC_DEPOSIT = 50_000L;

    @Test
    void distributedExchangeSettlesConsistentlyAcrossKafkaPostgresAndRedis(@TempDir final Path snapshots)
            throws Exception {
        assumeTrue("1".equals(System.getenv("VORTEX_LIVE")), "live infra tests disabled");
        final long run = System.currentTimeMillis();
        BTC_USD = new SymbolConfig((int) (run % 1_000_000L) + 2, "BTC-USD", "BTC", "USD", 100L, 1L);
        final String suffix = "e2e-" + run;
        final TopicNames topics = TopicNames.withSuffix(suffix);
        createTopics(topics);
        final long acctBase = run % 100_000L * 1_000L + 900_000_000L;

        try (HikariDataSource ds = PostgresDataSources.pooled(
                System.getenv().getOrDefault("VORTEX_DB_URL", "jdbc:postgresql://127.0.0.1:5432/vortex"),
                System.getenv().getOrDefault("VORTEX_DB_USER", "vortex"), System.getenv("VORTEX_DB_PASSWORD"), 8);
             RedisBalanceHoldStore redis = new RedisBalanceHoldStore(REDIS_URL);
             // The order id sequence is the deployment-wide default key on purpose: holds and their tombstones
             // are keyed by order id in this same Redis, so every run must draw from the one sequence. The
             // pending-intent index is per run, so this run's sweeper only sees this run's requests.
             RedisPerimeterClient perimeter = new RedisPerimeterClient(REDIS_URL, "idem:pending:" + suffix,
                     RedisPerimeterClient.DEFAULT_ORDER_SEQUENCE_KEY);
             KafkaEventPublisher enginePublisher = new KafkaEventPublisher(BOOTSTRAP, topics);
             KafkaOrderPublisher orderLog = new KafkaOrderPublisher(BOOTSTRAP, topics, Duration.ofSeconds(10))) {
            applySchema(ds);
            final PostgresSettlementRepository ledger = new PostgresSettlementRepository(ds);
            final Map<Integer, SymbolConfig> symbols = Map.of(BTC_USD.symbolId(), BTC_USD);

            // Fund every account identically in the ledger and the hot risk store.
            for (int i = 0; i < ACCOUNTS; i++) {
                final long acct = acctBase + i;
                ledger.deposit("e2e-dep-u-" + acct, acct, "USD", USD_DEPOSIT);
                ledger.deposit("e2e-dep-b-" + acct, acct, "BTC", BTC_DEPOSIT);
                assertTrue(redis.creditAvailableOnce("e2e-dep-u-" + acct, acct, "USD", USD_DEPOSIT));
                assertTrue(redis.creditAvailableOnce("e2e-dep-b-" + acct, acct, "BTC", BTC_DEPOSIT));
            }

            final KafkaMatchingConsumerLoop engine = new KafkaMatchingConsumerLoop(BOOTSTRAP, "engine-" + suffix,
                    topics.ordersInbound(), -1, BTC_USD.symbolId(), BTC_USD.symbol(), new FileSnapshotStore(snapshots),
                    enginePublisher, 5_000, 1 << 16, 1 << 12);
            final SettlementEventConsumer settlement = new SettlementEventConsumer(BOOTSTRAP, "settle-" + suffix,
                    topics, ledger, symbols);
            final RiskHoldSyncConsumer riskSync = new RiskHoldSyncConsumer(BOOTSTRAP, "risk-" + suffix, topics,
                    redis, symbols);
            final L2OrderBookView l2 = new L2OrderBookView(BTC_USD.symbolId());
            final MarketDataKafkaConsumer marketData = new MarketDataKafkaConsumer(BOOTSTRAP, "md-" + suffix, topics,
                    l2, json -> { });
            final List<Thread> threads = new ArrayList<>();
            threads.add(Thread.ofPlatform().name("engine").start(() -> {
                try {
                    engine.run();
                } catch (final Exception e) {
                    throw new RuntimeException(e);
                }
            }));
            threads.add(Thread.ofPlatform().name("settlement").start(settlement));
            threads.add(Thread.ofPlatform().name("risk-sync").start(riskSync));
            threads.add(Thread.ofPlatform().name("market-data").start(marketData));

            final JwtVerifier jwt = new JwtVerifier(JWT_SECRET);
            // Every NEW_ORDER exactly as it went onto the log, so a second copy can be put there later.
            final List<OrderCommandMessage> loggedNewOrders = java.util.Collections.synchronizedList(new ArrayList<>());
            // The deployed admission: rate limit, claim, order id and reserve in one script (ADR 0020).
            final ApiGatewayPipeline gateway = new ApiGatewayPipeline(jwt,
                    new RedisOrderAdmission(perimeter, 1_000_000, 1_000L, new RedisOrderIdAllocator(perimeter),
                            redis.orderSeenTtl()), perimeter,
                    new PreTradeRiskService(redis, Map.of(BTC_USD.symbol(), BTC_USD)), cmd -> {
                        orderLog.accept(cmd);
                        if ("NEW_ORDER".equals(cmd.commandType())) {
                            loggedNewOrders.add(cmd);
                        }
                    }, Duration.ofMinutes(5), ApiGatewayPipeline.DEFAULT_INTENT_TTL);
            // Order ids advance with the clock (8 per millisecond), so the engine's replay window is also a span
            // of wall time; the sweeper must be able to re-publish an abandoned order well inside it.
            final Duration staleAfter = Duration.ofSeconds(30), sweepPeriod = Duration.ofSeconds(1);
            RedisOrderIdAllocator.requireRecoveryWithinReplayWindow(staleAfter, sweepPeriod,
                    OrderIdReplayWindow.DEFAULT_WINDOW_SIZE);
            final PendingIntentRecovery intentRecovery = new PendingIntentRecovery(gateway, perimeter,
                    staleAfter, 100, sweepPeriod);
            intentRecovery.start();
            final Map<Long, String> tokens = new HashMap<>();
            for (int i = 0; i < ACCOUNTS; i++) {
                tokens.put(acctBase + i, "Bearer " + jwt.issueToken(acctBase + i, Instant.now().plusSeconds(3_600)));
            }

            // 1. Random flow through the real gateway: limit GTC/IOC both sides, capped market buys, cancels.
            final Random rnd = new Random(run);
            final List<long[]> accepted = new ArrayList<>(); // {orderId, accountId}
            final long[] submitNanos = new long[ORDERS];
            int submitted = 0;
            for (int i = 0; i < ORDERS; i++) {
                final long acct = acctBase + rnd.nextInt(ACCOUNTS);
                final int kind = rnd.nextInt(100);
                final OrderCommandMessage msg;
                if (kind < 15 && !accepted.isEmpty()) {
                    final long[] target = accepted.get(rnd.nextInt(accepted.size()));
                    // Mostly the owner cancels; sometimes another account tries (must be rejected harmlessly).
                    final long canceller = rnd.nextInt(5) == 0 ? acctBase + rnd.nextInt(ACCOUNTS) : target[1];
                    msg = cancel(target[0], canceller, "c" + i);
                    final var resp = gateway.submitOrder(tokens.get(canceller), "k" + i, msg, 0L, Instant.now());
                    assertEquals(202, resp.statusCode(), resp.body());
                    continue;
                }
                final boolean buy = rnd.nextBoolean();
                final long qty = 1 + rnd.nextInt(20);
                final long price = 10_000L + (buy ? -1 : 1) * rnd.nextInt(30) - (buy ? 0 : 10);
                if (kind < 20 && buy) {
                    final long cap = 10_050L * qty * (50 + rnd.nextInt(60)) / 100; // sometimes binds
                    msg = newOrder(acct, "BUY", "MARKET", "IOC", cap, qty, "n" + i);
                } else {
                    msg = newOrder(acct, buy ? "BUY" : "SELL", "LIMIT", kind < 30 ? "IOC" : "GTC",
                            price, qty, "n" + i);
                }
                final long t0 = System.nanoTime();
                final var resp = gateway.submitOrder(tokens.get(acct), "k" + i, msg,
                        "MARKET".equals(msg.orderType()) ? msg.price() : 0L, Instant.now());
                submitNanos[submitted++] = System.nanoTime() - t0;
                assertTrue(resp.statusCode() == 202 || resp.statusCode() == 422, resp.statusCode() + " " + resp.body());
                if (resp.statusCode() == 202) {
                    // The gateway assigned the order id; cancels below refer to it.
                    final long orderId = resp.acceptedOrderId().orElseThrow();
                    assertTrue(accepted.isEmpty() || orderId > accepted.get(accepted.size() - 1)[0],
                            "order ids must increase");
                    accepted.add(new long[]{orderId, acct});
                }
            }

            // 1b. Put a second copy of every 5th order command on the log, byte for byte, as a gateway does when
            // it re-publishes after a lost acknowledgement. By now some originals have filled, some were cancelled
            // and some still rest. None may execute again: no new trade, and every balance check below still holds.
            final long endBeforeReplay = logEnd(topics);
            waitFor("engine to drain before the replay", () -> engine.lastProcessedOffset() >= endBeforeReplay - 1);
            waitFor("consumers to go idle before the replay", () -> quiet(settlement, riskSync));
            final long tradesBeforeReplay = countTrades(ds, acctBase, ACCOUNTS);
            int replayed = 0;
            final List<OrderCommandMessage> firstCopies = new ArrayList<>(loggedNewOrders);
            for (int i = 0; i < firstCopies.size(); i += 5) {
                orderLog.accept(firstCopies.get(i));
                replayed++;
            }
            assertTrue(replayed > 100, "the replay must cover a meaningful number of orders, was " + replayed);
            final long endAfterReplay = logEnd(topics);
            waitFor("engine to drain the replayed copies", () -> engine.lastProcessedOffset() >= endAfterReplay - 1);
            waitFor("consumers to go idle after the replay", () -> quiet(settlement, riskSync));
            assertNull(settlement.failure(), () -> "settlement failed on a replayed command: " + settlement.failure());
            assertEquals(tradesBeforeReplay, countTrades(ds, acctBase, ACCOUNTS),
                    "a re-published order command must never execute a second time");
            System.out.printf("[LIVE e2e] re-published %,d order commands: 0 new trades%n", replayed);

            // 2. Cancel everything still resting, so every hold must end released.
            int cancelIdx = 0;
            for (final long[] o : accepted) {
                final var resp = gateway.submitOrder(tokens.get(o[1]), "final-" + cancelIdx,
                        cancel(o[0], o[1], "final-" + cancelIdx), 0L, Instant.now());
                assertEquals(202, resp.statusCode(), resp.body());
                cancelIdx++;
            }

            // 3. Wait until the engine has processed the whole log and both consumers have caught up.
            final long inboundEnd = logEnd(topics);
            waitFor("engine to drain orders.inbound", () -> engine.lastProcessedOffset() >= inboundEnd - 1);
            waitFor("settlement and risk sync to go idle", () -> quiet(settlement, riskSync));

            intentRecovery.stop();
            assertEquals(0L, perimeter.pendingCount(), "every request was finished: no intent may stay pending");
            assertEquals(0L, intentRecovery.resumedCount(), "nothing failed, so the sweeper had nothing to resume");
            engine.stop();
            settlement.stop();
            riskSync.stop();
            marketData.stop();
            for (final Thread t : threads) {
                t.join(30_000);
            }
            engine.close();
            settlement.close();
            riskSync.close();
            marketData.close();
            assertNull(settlement.failure(), () -> "settlement failed: " + settlement.failure());
            assertNull(riskSync.failure(), () -> "risk sync failed: " + riskSync.failure());
            assertNull(marketData.failure(), () -> "market data failed: " + marketData.failure());

            // 4. Every property that matters.
            final OrderBookSnapshot book = engine.orderBook().snapshot();
            assertEquals(0, book.bids().size() + book.asks().size(), "every order was cancelled or filled");
            long usd = 0;
            long btc = 0;
            for (int i = 0; i < ACCOUNTS; i++) {
                final long acct = acctBase + i;
                for (final String asset : List.of("USD", "BTC")) {
                    final long[] pg = pgBalance(ds, acct, asset);
                    final var rd = redis.getBalance(acct, asset);
                    assertEquals(pg[0], rd.available(), "available differs: ledger vs risk, " + acct + " " + asset);
                    assertEquals(pg[1], rd.locked(), "locked differs: ledger vs risk, " + acct + " " + asset);
                    assertEquals(0L, pg[1], "nothing may stay locked: " + acct + " " + asset);
                    if ("USD".equals(asset)) {
                        usd += pg[0];
                    } else {
                        btc += pg[0];
                    }
                }
            }
            assertEquals(USD_DEPOSIT * ACCOUNTS, usd, "USD created or destroyed");
            assertEquals(BTC_DEPOSIT * ACCOUNTS, btc, "BTC created or destroyed");
            assertTrue(ledger.findAccountDrift().isEmpty(), () -> "ledger drift: " + safeDrift(ledger));
            assertEquals(0, l2.bidLevelCount() + l2.askLevelCount(), "L2 view from Kafka must match the empty book");

            final long trades = countTrades(ds, acctBase, ACCOUNTS);
            final long[] lat = Arrays.copyOf(submitNanos, submitted);
            Arrays.sort(lat);
            System.out.printf("[LIVE e2e] %,d new orders through gateway (+%,d final cancels), %,d accepted, %,d trades settled; "
                            + "gateway submit incl. Kafka ack: p50 %.2f ms, p99 %.2f ms; %,d settlement events, "
                            + "%,d book diffs%n",
                    submitted, accepted.size(), accepted.size(), trades,
                    lat[lat.length / 2] / 1e6, lat[(int) (lat.length * 0.99)] / 1e6,
                    settlement.appliedCount(), marketData.diffCount());
            assertTrue(trades > 0, "the flow must produce trades");
        } finally {
            removePermanentRedisMarkersOfThisRun(acctBase);
        }
    }

    /**
     * Deposit markers and the per-symbol trade mark are permanent by design. This run's accounts and symbol id
     * are never used again, so its markers are removed (exactly those) rather than left in the shared Redis.
     */
    private static void removePermanentRedisMarkersOfThisRun(final long acctBase) {
        final io.lettuce.core.RedisClient client = io.lettuce.core.RedisClient.create(REDIS_URL);
        try (var connection = client.connect()) {
            for (int i = 0; i < ACCOUNTS; i++) {
                connection.sync().del("credited:e2e-dep-u-" + (acctBase + i), "credited:e2e-dep-b-" + (acctBase + i));
            }
            connection.sync().hdel(RedisBalanceHoldStore.LAST_TRADE_KEY, String.valueOf(BTC_USD.symbolId()));
        } finally {
            client.shutdown();
        }
    }

    private static long logEnd(final TopicNames topics) throws Exception {
        try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP))) {
            final int partition = KafkaMatchingConsumerLoop.partitionFor(BTC_USD.symbol(), 3);
            final var tp = new org.apache.kafka.common.TopicPartition(topics.ordersInbound(), partition);
            return admin.listOffsets(Map.of(tp, org.apache.kafka.clients.admin.OffsetSpec.latest()))
                    .partitionResult(tp).get(10, TimeUnit.SECONDS).offset();
        }
    }

    private static boolean quiet(final SettlementEventConsumer s, final RiskHoldSyncConsumer r) {
        final long a = s.appliedCount();
        final long b = r.appliedCount();
        try {
            Thread.sleep(1_500L);
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        return a > 0 && a == s.appliedCount() && b == r.appliedCount() && a == b;
    }

    private static void waitFor(final String what, final BooleanSupplier condition) throws InterruptedException {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(180);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("timed out waiting for " + what);
            }
            Thread.sleep(50L);
        }
    }

    /** No order id: the gateway assigns it and returns it in the accepted response. */
    private static OrderCommandMessage newOrder(final long acct, final String side, final String type,
                                                final String tif, final long price, final long qty, final String evt) {
        return new OrderCommandMessage(evt, "NEW_ORDER", BTC_USD.symbolId(), BTC_USD.symbol(), 0L, acct, side, type,
                tif, "CANCEL_RESTING", price, qty, System.nanoTime(), 0L);
    }

    private static OrderCommandMessage cancel(final long orderId, final long acct, final String evt) {
        return new OrderCommandMessage(evt, "CANCEL_ORDER", BTC_USD.symbolId(), BTC_USD.symbol(), orderId, acct,
                "BUY", "LIMIT", "GTC", "CANCEL_RESTING", 0L, 0L, System.nanoTime(), orderId);
    }

    private static void createTopics(final TopicNames t) throws Exception {
        try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP))) {
            final List<NewTopic> list = new ArrayList<>();
            for (final String name : List.of(t.ordersInbound(), t.tradesExecuted(), t.ordersEvents(), t.orderbookDiffs(),
                    t.ordersDlq(), t.settlementEvents(), t.fundsCommands())) {
                list.add(new NewTopic(name, 3, (short) 1));
            }
            // Generous: on a shared broker that already carries hundreds of partitions, creating 21 more has been
            // seen to take longer than 30 s. This is a set-up step, not something the test measures.
            admin.createTopics(list).all().get(5, TimeUnit.MINUTES);
        }
    }

    private static void applySchema(final HikariDataSource ds) throws Exception {
        final String sql;
        try (InputStream in = PostgresSettlementRepository.class.getResourceAsStream("/schema.sql")) {
            sql = new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
        try (Connection c = ds.getConnection(); Statement st = c.createStatement()) {
            for (final String stmt : sql.replaceAll("(?m)^--.*$", "").split(";")) {
                if (!stmt.isBlank()) {
                    st.execute(stmt);
                }
            }
        }
    }

    private static long[] pgBalance(final HikariDataSource ds, final long acct, final String asset) throws Exception {
        try (Connection c = ds.getConnection();
             PreparedStatement ps = c.prepareStatement(
                     "SELECT available, locked FROM accounts WHERE account_id = ? AND asset = ?")) {
            ps.setLong(1, acct);
            ps.setString(2, asset);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? new long[]{rs.getLong(1), rs.getLong(2)} : new long[]{0L, 0L};
            }
        }
    }

    private static long countTrades(final HikariDataSource ds, final long acctBase, final int n) throws Exception {
        try (Connection c = ds.getConnection();
             PreparedStatement ps = c.prepareStatement(
                     "SELECT COUNT(*) FROM trades WHERE buyer_account_id BETWEEN ? AND ?")) {
            ps.setLong(1, acctBase);
            ps.setLong(2, acctBase + n - 1);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getLong(1);
            }
        }
    }

    private static String safeDrift(final PostgresSettlementRepository ledger) {
        try {
            return String.valueOf(ledger.findAccountDrift());
        } catch (final Exception e) {
            return e.toString();
        }
    }
}
