package com.vortex.app.service;

import com.vortex.contracts.FundsDepositMessage;
import com.vortex.contracts.OrderCommandMessage;
import com.vortex.contracts.SymbolCatalog;
import com.vortex.contracts.SymbolConfig;
import com.vortex.contracts.TopicNames;
import com.vortex.gateway.ApiGatewayPipeline;
import com.vortex.gateway.JwtVerifier;
import com.vortex.gateway.KafkaOrderPublisher;
import com.vortex.gateway.RedisOrderIdAllocator;
import com.vortex.gateway.RedisPerimeterClient;
import com.vortex.gateway.RedisRateLimiter;
import com.vortex.matching.eventsource.KafkaEventPublisher;
import com.vortex.matching.eventsource.KafkaMatchingConsumerLoop;
import com.vortex.matching.snapshot.FileSnapshotStore;
import com.vortex.risk.PreTradeRiskService;
import com.vortex.risk.RedisBalanceHoldStore;
import com.vortex.risk.RiskHoldSyncConsumer;
import com.vortex.risk.rebuild.LedgerReader;
import com.vortex.risk.rebuild.LedgerState;
import com.vortex.risk.rebuild.RebuildPlan;
import com.vortex.risk.rebuild.RedisRebuildTarget;
import com.vortex.risk.rebuild.RiskStoreRebuild;
import com.vortex.settlement.PostgresDataSources;
import com.vortex.settlement.PostgresSettlementRepository;
import com.vortex.settlement.SettlementEventConsumer;
import com.zaxxer.hikari.HikariDataSource;
import io.lettuce.core.RedisClient;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;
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
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * The risk store rebuilt from the ledger equals the one that was lost, key by key (ADR 0018, runbook 6.3).
 * Skipped unless {@code VORTEX_LIVE=1}.
 *
 * <p>The state is built through the real path, against real Kafka, PostgreSQL and Redis: deposits through
 * {@code funds.commands} and the settlement consumer (ledger first, then the Redis credit), orders through the
 * gateway pipeline (rate limit, intent, Lua reserve), the engine, {@code settlement.events}, the ledger and risk
 * sync. Orders are left resting on purpose, so the store has live holds. Then the consumers are stopped, the
 * Redis keys of this run's accounts, orders, deposits and symbol are captured and deleted (only those: the Redis
 * is shared), the store is rebuilt from the ledger for exactly that scope, and every key is compared with what
 * was captured. Last, the rebuilt store is used: risk sync and settlement are started again, a trade crosses a
 * rebuilt hold (the trade mark must accept it as the next trade), every order is cancelled (every rebuilt hold
 * must release), and the two stores must agree to the unit with nothing locked and nothing created or lost.
 */
class RiskStoreRebuildLiveTest {
    private static final String BOOTSTRAP = System.getenv().getOrDefault("VORTEX_KAFKA_BOOTSTRAP", "localhost:9092");
    private static final String REDIS_URL = System.getenv().getOrDefault("VORTEX_REDIS_URL", "redis://127.0.0.1:6379");
    private static final byte[] JWT_SECRET = "vortex-risk-store-rebuild-live-test-32b".getBytes(StandardCharsets.UTF_8);
    private static final int ACCOUNTS = 12;
    private static final int ORDERS = 500;
    private static final long USD = 20_000_000L;
    private static final long BTC = 20_000L;

    @Test
    void aRiskStoreRebuiltFromTheLedgerEqualsTheOneThatWasLost(@TempDir final Path snapshots) throws Exception {
        assumeTrue("1".equals(System.getenv("VORTEX_LIVE")), "live infra tests disabled");
        final long run = System.currentTimeMillis();
        // A symbol id no other run uses, so its trade mark and trade ids are this run's alone (and < 2^23).
        final SymbolConfig sym = new SymbolConfig((int) (run % 1_000_000L) + 3_000_000, "BTC-USD", "BTC", "USD", 100L, 1L);
        final SymbolCatalog catalog = SymbolCatalog.of(List.of(sym));
        final TopicNames topics = TopicNames.withSuffix("rebuild-" + run);
        createTopics(topics);
        final long acctBase = 3_000_000_000L + run % 100_000L * 100L;
        final List<Long> accounts = new ArrayList<>();
        for (int i = 0; i < ACCOUNTS; i++) {
            accounts.add(acctBase + i);
        }
        final String depositPrefix = "rb-" + run + "-";
        final Map<Integer, SymbolConfig> symbols = Map.of(sym.symbolId(), sym);
        final List<Long> acceptedOrders = new ArrayList<>();

        final RedisClient rawClient = RedisClient.create(REDIS_URL);
        try (HikariDataSource ds = PostgresDataSources.pooled(
                System.getenv().getOrDefault("VORTEX_DB_URL", "jdbc:postgresql://127.0.0.1:5432/vortex"),
                System.getenv().getOrDefault("VORTEX_DB_USER", "vortex"), System.getenv("VORTEX_DB_PASSWORD"), 6);
             StatefulRedisConnection<String, String> rawConnection = rawClient.connect();
             RedisBalanceHoldStore redis = new RedisBalanceHoldStore(REDIS_URL);
             RedisPerimeterClient perimeter = new RedisPerimeterClient(REDIS_URL, "idem:pending:rebuild-" + run,
                     RedisPerimeterClient.DEFAULT_ORDER_SEQUENCE_KEY);
             KafkaEventPublisher enginePublisher = new KafkaEventPublisher(BOOTSTRAP, topics);
             KafkaOrderPublisher orderLog = new KafkaOrderPublisher(BOOTSTRAP, topics, Duration.ofSeconds(10));
             FundsCommandPublisher fundsLog = new FundsCommandPublisher(BOOTSTRAP, topics, Duration.ofSeconds(10));
             Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP))) {
            final RedisCommands<String, String> raw = rawConnection.sync();
            try {
                applySchema(ds);
                final PostgresSettlementRepository ledger = new PostgresSettlementRepository(ds);

                // The services' own group names, so the quiet check below reads exactly what it reads in production.
                final KafkaMatchingConsumerLoop engine = new KafkaMatchingConsumerLoop(BOOTSTRAP,
                        MatchingServiceMain.groupId(topics, sym), topics.ordersInbound(), -1, sym.symbolId(),
                        sym.symbol(), new FileSnapshotStore(snapshots), enginePublisher, 5_000, 1 << 16, 1 << 12);
                final Thread engineThread = Thread.ofPlatform().name("engine").start(() -> {
                    try {
                        engine.run();
                    } catch (final Exception e) {
                        throw new RuntimeException(e);
                    }
                });
                final Consumers before = Consumers.start(topics, ledger, redis, symbols);

                // 1. Deposits through the funds log: ledger first, then the Redis credit.
                for (final long acct : accounts) {
                    fundsLog.publish(new FundsDepositMessage(depositPrefix + "dep-u-" + acct, acct, "USD", USD, 0L));
                    fundsLog.publish(new FundsDepositMessage(depositPrefix + "dep-b-" + acct, acct, "BTC", BTC, 0L));
                }
                waitFor("deposits to reach Redis", () -> accounts.stream().allMatch(a ->
                        redis.getBalance(a, "USD").available() == USD && redis.getBalance(a, "BTC").available() == BTC));

                // 2. Orders through the gateway pipeline. Many are left resting, so holds are live.
                final JwtVerifier jwt = new JwtVerifier(JWT_SECRET);
                final ApiGatewayPipeline gateway = new ApiGatewayPipeline(jwt,
                        new RedisRateLimiter(perimeter, 1_000_000, 1_000L), perimeter, new RedisOrderIdAllocator(perimeter),
                        new PreTradeRiskService(redis, Map.of(sym.symbol(), sym)), orderLog, Duration.ofMinutes(5));
                final Map<Long, String> tokens = new HashMap<>();
                accounts.forEach(a -> tokens.put(a, "Bearer " + jwt.issueToken(a, Instant.now().plusSeconds(3_600))));
                final Random rnd = new Random(run);
                for (int i = 0; i < ORDERS; i++) {
                    final long acct = accounts.get(rnd.nextInt(ACCOUNTS));
                    final int kind = rnd.nextInt(100);
                    if (kind < 8 && !acceptedOrders.isEmpty()) {
                        final long target = acceptedOrders.get(rnd.nextInt(acceptedOrders.size()));
                        final long owner = ownerOf(ds, target, acct);
                        final var r = gateway.submitOrder(tokens.get(owner), "rb-c-" + i,
                                cancel(sym, target, owner, "c" + i), 0L, Instant.now());
                        assertEquals(202, r.statusCode(), r.body());
                        continue;
                    }
                    final boolean buy = rnd.nextBoolean();
                    final long qty = 1 + rnd.nextInt(10);
                    final OrderCommandMessage msg;
                    if (kind < 15 && buy) {
                        msg = newOrder(sym, acct, "BUY", "MARKET", "IOC", 10_040L * qty, qty, "m" + i);
                    } else {
                        final boolean cross = kind < 45;
                        final long off = 1 + rnd.nextInt(30);
                        final long price = 10_000L + (buy == cross ? off : -off);
                        msg = newOrder(sym, acct, buy ? "BUY" : "SELL", "LIMIT", kind < 20 ? "IOC" : "GTC", price, qty,
                                "n" + i);
                    }
                    final var r = gateway.submitOrder(tokens.get(acct), "rb-n-" + i, msg,
                            "MARKET".equals(msg.orderType()) ? msg.price() : 0L, Instant.now());
                    assertTrue(r.statusCode() == 202 || r.statusCode() == 422, r.statusCode() + " " + r.body());
                    r.acceptedOrderId().ifPresent(acceptedOrders::add);
                }
                drain(engine, topics, sym, before);
                final long openHolds = count(ds, "SELECT COUNT(*) FROM order_holds WHERE remaining > 0 AND account_id "
                        + "BETWEEN " + acctBase + " AND " + (acctBase + ACCOUNTS - 1));
                final long trades = count(ds, "SELECT COUNT(*) FROM trades WHERE symbol_id = " + sym.symbolId());
                assertTrue(openHolds > 20 && trades > 20, "the state must have live holds and trades: " + openHolds
                        + " open holds, " + trades + " trades");

                // 3. The rebuild refuses while the consumers run, and agrees once they are stopped.
                final List<QuietSystemCheck.Requirement> required = QuietSystemCheck.requirements(topics, catalog, 3);
                final List<String> whileRunning = quietProblems(admin, required, topics);
                assertTrue(whileRunning.stream().anyMatch(p -> p.startsWith("settlement is running"))
                        && whileRunning.stream().anyMatch(p -> p.startsWith("risk sync is running")), whileRunning.toString());
                before.stop();
                assertEquals(List.of(), quietProblems(admin, required, topics), "stopped and caught up is quiet");

                // 4. Capture what Redis holds for this run, then lose it.
                final Map<String, Map<String, String>> balances = new TreeMap<>();
                for (final long a : accounts) {
                    for (final String asset : List.of("USD", "BTC")) {
                        balances.put("bal:" + a + ":" + asset, normalised(raw.hgetall("bal:" + a + ":" + asset)));
                    }
                }
                final Map<Long, Map<String, String>> holds = new TreeMap<>();
                final Map<Long, String> tombstones = new TreeMap<>();
                final Map<Long, Long> tombstoneTtl = new TreeMap<>();
                for (final long o : acceptedOrders) {
                    final Map<String, String> h = raw.hgetall("hold:" + o);
                    if (!h.isEmpty()) {
                        holds.put(o, new TreeMap<>(h));
                    }
                    final String t = raw.get("ordseen:" + o);
                    if (t != null) {
                        tombstones.put(o, t);
                        tombstoneTtl.put(o, raw.ttl("ordseen:" + o));
                    }
                }
                final List<String> depositIds = new ArrayList<>();
                for (final long a : accounts) {
                    depositIds.add(depositPrefix + "dep-u-" + a);
                    depositIds.add(depositPrefix + "dep-b-" + a);
                }
                for (final String d : depositIds) {
                    assertEquals("1", raw.get("credited:" + d), d);
                }
                final String mark = raw.hget(RedisBalanceHoldStore.LAST_TRADE_KEY, String.valueOf(sym.symbolId()));
                final String markFingerprint = raw.hget(RedisBalanceHoldStore.LAST_TRADE_HASH_KEY,
                        String.valueOf(sym.symbolId()));
                assertTrue(markFingerprint != null, "risk sync stores the last trade's fingerprint beside the mark");
                assertTrue(mark != null && !holds.isEmpty(), "mark " + mark + ", " + holds.size() + " live holds");
                for (final long a : accounts) {
                    final long[] pg = ledgerBalance(ds, a, "USD");
                    assertEquals(Map.of("available", String.valueOf(pg[0]), "locked", String.valueOf(pg[1])),
                            balances.get("bal:" + a + ":USD"), "before the loss Redis must equal the ledger");
                }

                final List<String> lost = new ArrayList<>(balances.keySet());
                acceptedOrders.forEach(o -> {
                    lost.add("hold:" + o);
                    lost.add("ordseen:" + o);
                });
                depositIds.forEach(d -> lost.add("credited:" + d));
                raw.del(lost.toArray(new String[0]));
                raw.hdel(RedisBalanceHoldStore.LAST_TRADE_KEY, String.valueOf(sym.symbolId()));
                raw.hdel(RedisBalanceHoldStore.LAST_TRADE_HASH_KEY, String.valueOf(sym.symbolId()));
                // A real loss takes the idempotency keys too, and the rebuild refuses while any of this scope's exist.
                final List<String> idem = raw.keys("idem:*");
                final List<String> ours = idem.stream().filter(k -> accounts.stream()
                        .anyMatch(a -> k.startsWith("idem:" + a + ":"))).toList();
                if (!ours.isEmpty()) {
                    raw.del(ours.toArray(new String[0]));
                }

                // 5. Rebuild exactly this run's scope from the ledger. The floor goes to a private key: the shared
                // order-id sequence must not be touched by a test.
                final String privateSequence = "rbtest:" + run + ":order-seq";
                final RebuildPlan.Settings settings = new RebuildPlan.Settings(Instant.now(),
                        RedisBalanceHoldStore.DEFAULT_ORDER_SEEN_TTL, privateSequence, null, 0L);
                final LedgerState state;
                try (Connection c = ds.getConnection()) {
                    state = LedgerReader.read(c, new LedgerReader.Scope(Set.copyOf(accounts), Set.of(sym.symbolId()),
                            depositPrefix));
                }
                assertEquals(depositIds.size(), state.depositEventIds().size());
                final RiskStoreRebuild.Report report;
                try (RedisRebuildTarget target = new RedisRebuildTarget(REDIS_URL, Duration.ofSeconds(60))) {
                    report = RiskStoreRebuild.run(state, settings, target, new RiskStoreRebuild.Options(false, false, 7), accounts::contains);
                    assertEquals(RiskStoreRebuild.Status.WRITTEN, report.status(), report.inconsistencies().toString());
                    assertTrue(report.present().isEmpty(), "nothing of this scope was left in Redis");

                    // Run again: refused without --force, and with it changes nothing.
                    final RiskStoreRebuild.Report again = RiskStoreRebuild.run(state, settings, target,
                            new RiskStoreRebuild.Options(false, false, 7), accounts::contains);
                    assertEquals(RiskStoreRebuild.Status.TARGET_NOT_EMPTY, again.status());
                    final RiskStoreRebuild.Report forced = RiskStoreRebuild.run(state, settings, target,
                            new RiskStoreRebuild.Options(true, false, 7), accounts::contains);
                    assertEquals(RiskStoreRebuild.Status.WRITTEN, forced.status());
                    assertEquals(report.counts().total() - report.counts().floors(), forced.present().size());
                    assertEquals(0, forced.changed(), "a second rebuild over the first changes nothing: "
                            + forced.present());
                }
                System.out.printf("[LIVE rebuild] %d balances, %d holds, %d tombstones, %d marks, %d deposits rebuilt "
                                + "in %d batches; %d trades, %d accepted orders%n", report.counts().balances(),
                        report.counts().holds(), report.counts().tombstones(), report.counts().marks(),
                        report.counts().deposits(), report.batches(), trades, acceptedOrders.size());

                // 6. Key by key.
                for (final Map.Entry<String, Map<String, String>> b : balances.entrySet()) {
                    assertEquals(b.getValue(), normalised(raw.hgetall(b.getKey())), b.getKey());
                }
                for (final long o : acceptedOrders) {
                    final Map<String, String> rebuilt = raw.hgetall("hold:" + o);
                    assertEquals(holds.getOrDefault(o, Map.of()), rebuilt.isEmpty() ? Map.of() : new TreeMap<>(rebuilt),
                            "hold:" + o);
                    final String t = raw.get("ordseen:" + o);
                    if (holds.containsKey(o)) {
                        assertEquals(tombstones.get(o), t, "ordseen:" + o + " of an open order");
                        final long ttl = raw.ttl("ordseen:" + o);
                        assertTrue(ttl > 0 && ttl <= RedisBalanceHoldStore.DEFAULT_ORDER_SEEN_TTL.toSeconds()
                                && Math.abs(ttl - tombstoneTtl.get(o)) < 600, "ordseen:" + o + " ttl " + ttl
                                + " vs " + tombstoneTtl.get(o));
                    } else {
                        // Not rebuilt, by design: no intent survives a loss, so nothing can reserve a finished id.
                        assertNull(t, "ordseen:" + o + " of a finished order is not brought back");
                    }
                }
                for (final String d : depositIds) {
                    assertEquals("1", raw.get("credited:" + d), d);
                    assertEquals(-1L, raw.ttl("credited:" + d), "deposit markers are permanent");
                }
                assertEquals(mark, raw.hget(RedisBalanceHoldStore.LAST_TRADE_KEY, String.valueOf(sym.symbolId())));
                assertEquals(markFingerprint, raw.hget(RedisBalanceHoldStore.LAST_TRADE_HASH_KEY,
                        String.valueOf(sym.symbolId())), "the rebuilt fingerprint is the one risk sync computed");
                assertTrue(Long.parseLong(raw.get(privateSequence)) >= acceptedOrders.stream().mapToLong(x -> x).max()
                        .orElseThrow(), "the order-id floor is above every id this run's orders got");

                // 7. The rebuilt store works: a trade against a rebuilt hold, then every order cancelled.
                final Consumers after = Consumers.start(topics, ledger, redis, symbols);
                final long buyer = accounts.get(0);
                final var crossing = gateway.submitOrder(tokens.get(buyer), "rb-after-1",
                        newOrder(sym, buyer, "BUY", "LIMIT", "IOC", 10_100L, 15L, "after-1"), 0L, Instant.now());
                assertEquals(202, crossing.statusCode(), crossing.body());
                int k = 0;
                for (final long o : acceptedOrders) {
                    final long owner = ownerOf(ds, o, -1L);
                    if (owner > 0L) {
                        assertEquals(202, gateway.submitOrder(tokens.get(owner), "rb-final-" + k++,
                                cancel(sym, o, owner, "f" + k), 0L, Instant.now()).statusCode());
                    }
                }
                drain(engine, topics, sym, after);
                assertTrue(count(ds, "SELECT COUNT(*) FROM trades WHERE symbol_id = " + sym.symbolId()) > trades,
                        "the crossing order traded against a rebuilt hold");
                after.stop();
                assertNull(after.risk.failure(), () -> "risk sync failed on the rebuilt store: " + after.risk.failure());
                assertNull(after.settlement.failure(), () -> "settlement failed: " + after.settlement.failure());
                long usd = 0;
                long btc = 0;
                for (final long a : accounts) {
                    for (final String asset : List.of("USD", "BTC")) {
                        final long[] pg = ledgerBalance(ds, a, asset);
                        final var rd = redis.getBalance(a, asset);
                        assertEquals(pg[0], rd.available(), "available, " + a + " " + asset);
                        assertEquals(pg[1], rd.locked(), "locked, " + a + " " + asset);
                        assertEquals(0L, pg[1], "nothing may stay locked: " + a + " " + asset);
                        if ("USD".equals(asset)) {
                            usd += pg[0];
                        } else {
                            btc += pg[0];
                        }
                    }
                }
                assertEquals(USD * ACCOUNTS, usd, "USD created or destroyed");
                assertEquals(BTC * ACCOUNTS, btc, "BTC created or destroyed");
                assertFalse(raw.exists(acceptedOrders.stream().map(o -> "hold:" + o).toArray(String[]::new)) > 0,
                        "no hold is left");

                engine.stop();
                engineThread.join(30_000L);
                engine.close();
            } finally {
                final List<String> markers = new ArrayList<>();
                for (final long a : accounts) {
                    markers.add("credited:" + depositPrefix + "dep-u-" + a);
                    markers.add("credited:" + depositPrefix + "dep-b-" + a);
                }
                markers.add("rbtest:" + run + ":order-seq");
                raw.del(markers.toArray(new String[0]));
                raw.hdel(RedisBalanceHoldStore.LAST_TRADE_KEY, String.valueOf(sym.symbolId()));
                raw.hdel(RedisBalanceHoldStore.LAST_TRADE_HASH_KEY, String.valueOf(sym.symbolId()));
            }
        } finally {
            rawClient.shutdown();
        }
    }

    /** Settlement (with the Redis credit for deposits) and risk sync, each on its own thread, under the services' group names. */
    private static final class Consumers {
        final SettlementEventConsumer settlement;
        final RiskHoldSyncConsumer risk;
        final List<Thread> threads = new ArrayList<>();

        private Consumers(final SettlementEventConsumer settlement, final RiskHoldSyncConsumer risk) {
            this.settlement = settlement;
            this.risk = risk;
        }

        static Consumers start(final TopicNames topics, final PostgresSettlementRepository ledger,
                               final RedisBalanceHoldStore redis, final Map<Integer, SymbolConfig> symbols) {
            final Consumers c = new Consumers(new SettlementEventConsumer(BOOTSTRAP, SettlementServiceMain.groupId(topics),
                    topics, ledger, symbols, redis::creditAvailableOnce, () -> { }),
                    new RiskHoldSyncConsumer(BOOTSTRAP, RiskSyncServiceMain.groupId(topics), topics, redis, symbols));
            c.threads.add(Thread.ofPlatform().name("settlement").start(c.settlement));
            c.threads.add(Thread.ofPlatform().name("risk-sync").start(c.risk));
            return c;
        }

        void stop() throws InterruptedException {
            settlement.stop();
            risk.stop();
            for (final Thread t : threads) {
                t.join(30_000L);
            }
            settlement.close();
            risk.close();
        }
    }

    private static List<String> quietProblems(final Admin admin, final List<QuietSystemCheck.Requirement> required,
                                              final TopicNames topics) throws Exception {
        final List<String> watched = List.of(topics.ordersInbound(), topics.settlementEvents(), topics.fundsCommands());
        // Group membership settles a moment after a consumer leaves: ask a few times.
        List<String> p = List.of();
        for (int i = 0; i < 20; i++) {
            p = QuietSystemCheck.problems(required, QuietSystemCheck.groups(admin, required),
                    QuietSystemCheck.endOffsets(admin, watched));
            if (p.isEmpty()) {
                return p;
            }
            Thread.sleep(500L);
        }
        return p;
    }

    /** Waits until the engine has applied the whole order log and both consumers have gone quiet. */
    private static void drain(final KafkaMatchingConsumerLoop engine, final TopicNames topics, final SymbolConfig sym,
                              final Consumers c) throws Exception {
        final long end;
        try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP))) {
            final var tp = new TopicPartition(topics.ordersInbound(), KafkaMatchingConsumerLoop.partitionFor(sym.symbol(), 3));
            end = admin.listOffsets(Map.of(tp, OffsetSpec.latest())).partitionResult(tp).get(30, TimeUnit.SECONDS).offset();
        }
        waitFor("the engine to apply the order log", () -> engine.lastProcessedOffset() >= end - 1);
        waitFor("settlement and risk sync to go quiet", () -> {
            final long a = c.settlement.appliedCount();
            final long b = c.risk.appliedCount();
            try {
                Thread.sleep(2_000L);
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return a > 0 && a == c.settlement.appliedCount() && b == c.risk.appliedCount();
        });
        assertNull(c.settlement.failure(), () -> "settlement failed: " + c.settlement.failure());
        assertNull(c.risk.failure(), () -> "risk sync failed: " + c.risk.failure());
    }

    /** A balance hash as the scripts read it: a missing field is zero, and nothing else is in it. */
    private static Map<String, String> normalised(final Map<String, String> hash) {
        final Map<String, String> out = new TreeMap<>();
        out.put("available", hash.getOrDefault("available", "0"));
        out.put("locked", hash.getOrDefault("locked", "0"));
        final Set<String> extra = new LinkedHashSet<>(hash.keySet());
        extra.removeAll(Set.of("available", "locked"));
        assertTrue(extra.isEmpty(), "unexpected fields in a balance: " + extra);
        return out;
    }

    private static OrderCommandMessage newOrder(final SymbolConfig sym, final long acct, final String side,
                                                final String type, final String tif, final long price, final long qty,
                                                final String evt) {
        return new OrderCommandMessage(evt, "NEW_ORDER", sym.symbolId(), sym.symbol(), 0L, acct, side, type, tif,
                "CANCEL_RESTING", price, qty, System.nanoTime(), 0L);
    }

    private static OrderCommandMessage cancel(final SymbolConfig sym, final long orderId, final long acct,
                                              final String evt) {
        return new OrderCommandMessage(evt, "CANCEL_ORDER", sym.symbolId(), sym.symbol(), orderId, acct, "BUY", "LIMIT",
                "GTC", "CANCEL_RESTING", 0L, 0L, System.nanoTime(), orderId);
    }

    /** The account that owns an order according to the ledger, or {@code fallback} if it has no hold row (yet). */
    private static long ownerOf(final HikariDataSource ds, final long orderId, final long fallback) throws Exception {
        try (Connection c = ds.getConnection();
             PreparedStatement ps = c.prepareStatement("SELECT account_id FROM order_holds WHERE order_id = ?")) {
            ps.setLong(1, orderId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getLong(1) : fallback;
            }
        }
    }

    private static long[] ledgerBalance(final HikariDataSource ds, final long acct, final String asset) throws Exception {
        try (Connection c = ds.getConnection();
             PreparedStatement ps = c.prepareStatement("SELECT available, locked FROM accounts WHERE account_id = ? "
                     + "AND asset = ?")) {
            ps.setLong(1, acct);
            ps.setString(2, asset);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? new long[]{rs.getLong(1), rs.getLong(2)} : new long[]{0L, 0L};
            }
        }
    }

    private static long count(final HikariDataSource ds, final String sql) throws Exception {
        try (Connection c = ds.getConnection(); Statement st = c.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            rs.next();
            return rs.getLong(1);
        }
    }

    private static void waitFor(final String what, final BooleanSupplier condition) throws InterruptedException {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(180);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("timed out waiting for " + what);
            }
            Thread.sleep(100L);
        }
    }

    private static void createTopics(final TopicNames t) throws Exception {
        try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP))) {
            final List<NewTopic> list = new ArrayList<>();
            for (final String name : List.of(t.ordersInbound(), t.tradesExecuted(), t.ordersEvents(), t.orderbookDiffs(),
                    t.ordersDlq())) {
                list.add(new NewTopic(name, 3, (short) 1));
            }
            // One partition each, as the provisioner makes them: the ledger applies them as one ordered stream.
            list.add(new NewTopic(t.settlementEvents(), 1, (short) 1));
            list.add(new NewTopic(t.fundsCommands(), 1, (short) 1));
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
}
