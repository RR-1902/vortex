package com.vortex.app.service;

import com.vortex.contracts.SymbolCatalog;
import com.vortex.contracts.config.Env;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** A bad environment must stop a service at start-up with a message that names the variable. */
class ServiceConfigTest {
    private static final SymbolCatalog CATALOG =
            SymbolCatalog.parse("BTC-USD:1:BTC:USD:100:1,ETH-USD:2:ETH:USD:100:1");

    private static String failure(final Runnable r) {
        return assertThrows(IllegalStateException.class, r::run).getMessage();
    }

    @Test
    void defaultsApplyWhenNothingIsSet() {
        final Env env = Env.of(Map.of());
        assertEquals("localhost:9092", ServiceConfig.kafkaBootstrap(env));
        assertEquals("redis://127.0.0.1:6379", ServiceConfig.redisUrl(env));
        assertEquals("orders.inbound", ServiceConfig.topics(env).ordersInbound());
        assertEquals(List.of("BTC-USD"), List.copyOf(ServiceConfig.symbols(env).asNameMap().keySet()));
        assertEquals(Map.of(), ServiceConfig.assetAmounts(env, "VORTEX_DEMO_FUNDS", CATALOG));
    }

    @Test
    void symbolErrorsNameTheVariable() {
        assertTrue(failure(() -> ServiceConfig.symbols(Env.of(Map.of("VORTEX_SYMBOLS", "BTC-USD:1:BTC"))))
                .startsWith("VORTEX_SYMBOLS is invalid"));
        assertTrue(failure(() -> ServiceConfig.symbols(Env.of(Map.of("VORTEX_SYMBOLS", "A:x:B:C:1:1"))))
                .contains("VORTEX_SYMBOLS"));
        assertTrue(failure(() -> ServiceConfig.symbols(Env.of(Map.of("VORTEX_SYMBOLS", "A:1:B:C:1:1,D:1:E:F:1:1"))))
                .contains("duplicate symbolId"));
    }

    @Test
    void topicSuffixIsValidated() {
        assertEquals("orders.inbound.run-7",
                ServiceConfig.topics(Env.of(Map.of("VORTEX_TOPIC_SUFFIX", "run-7"))).ordersInbound());
        assertTrue(failure(() -> ServiceConfig.topics(Env.of(Map.of("VORTEX_TOPIC_SUFFIX", "bad suffix!"))))
                .startsWith("VORTEX_TOPIC_SUFFIX"));
    }

    @Test
    void jwtSecretIsRequiredLongEnoughAndNeverPrinted() {
        assertTrue(failure(() -> ServiceConfig.jwtSecret(Env.of(Map.of()))).contains("VORTEX_JWT_SECRET"));
        final String shortSecret = "too-short-secret";
        final String message =
                failure(() -> ServiceConfig.jwtSecret(Env.of(Map.of("VORTEX_JWT_SECRET", shortSecret))));
        assertTrue(message.contains("VORTEX_JWT_SECRET") && message.contains("32 bytes"), message);
        assertFalse(message.contains(shortSecret), "the secret must not appear in the error");
        assertEquals(40, ServiceConfig.jwtSecret(
                Env.of(Map.of("VORTEX_JWT_SECRET", "k7#Qw9!zR2@pL5$vN8^mB3&xT6*cY1(dF4)gH0-j"))).length);
    }

    /** The value in .env.example, and anything else that still says "change-me", is public knowledge. */
    @Test
    void placeholderSecretsAreRefusedAndNeverPrinted() {
        for (final String placeholder : List.of(
                "change-me-at-least-32-bytes-random-secret",          // .env.example, VORTEX_JWT_SECRET
                "CHANGE-ME-at-least-32-bytes-random-secret",
                "prod-change-me-0123456789abcdefghijklmnop",
                "0123456789abcdefghijklmnop-changeme-xyz",
                "change-me-strong-postgres-password-and-more")) {
            final String jwt = failure(() -> ServiceConfig.jwtSecret(Env.of(Map.of("VORTEX_JWT_SECRET", placeholder))));
            assertTrue(jwt.startsWith("VORTEX_JWT_SECRET") && jwt.contains("placeholder"), jwt);
            assertFalse(jwt.contains(placeholder), "the value must not appear in the error");
            final String admin = failure(() -> ServiceConfig.adminToken(Env.of(Map.of("VORTEX_ADMIN_TOKEN", placeholder))));
            assertTrue(admin.startsWith("VORTEX_ADMIN_TOKEN") && admin.contains("placeholder"), admin);
            assertFalse(admin.contains(placeholder));
        }
    }

    /** Long is not the same as unpredictable: a repeated character or a short repeated pattern is refused. */
    @Test
    void aJwtSecretMadeOfAFewRepeatedCharactersIsRefused() {
        for (final String weak : List.of("x".repeat(40), "ab".repeat(20), "0123456".repeat(6), "aaaaaaaabbbbbbbbccccccccdddddddd")) {
            final String message = failure(() -> ServiceConfig.jwtSecret(Env.of(Map.of("VORTEX_JWT_SECRET", weak))));
            assertTrue(message.startsWith("VORTEX_JWT_SECRET") && message.contains("distinct"), message);
            assertFalse(message.contains(weak));
        }
        // Hex from a random generator has only 16 possible characters and must pass: it is what CI uses.
        assertEquals(64, ServiceConfig.jwtSecret(Env.of(Map.of("VORTEX_JWT_SECRET",
                "9f2c4e7a1b8d0356c7e9a2f41d6b80359e2c7f4a1b0d8356a7c9e2f41d6b8035"))).length);
        assertEquals(32, ServiceConfig.jwtSecret(Env.of(Map.of("VORTEX_JWT_SECRET",
                "3a7f9c1e5b2d8046f1c3e7a9b5d20846"))).length);
    }

    @Test
    void theAdminTokenIsOptionalLongEnoughAndNotAPlaceholder() {
        assertEquals(null, ServiceConfig.adminToken(Env.of(Map.of())));
        assertEquals(null, ServiceConfig.adminToken(Env.of(Map.of("VORTEX_ADMIN_TOKEN", "  "))));
        assertEquals("0123456789abcdef-secret",
                ServiceConfig.adminToken(Env.of(Map.of("VORTEX_ADMIN_TOKEN", "0123456789abcdef-secret"))));
        assertTrue(failure(() -> ServiceConfig.adminToken(Env.of(Map.of("VORTEX_ADMIN_TOKEN", "short"))))
                .startsWith("VORTEX_ADMIN_TOKEN"));
    }

    @Test
    void demoModeTogetherWithAnAdminTokenNeedsAnExplicitOverride() {
        final Map<String, String> both = Map.of("VORTEX_DEMO_MODE", "true", "VORTEX_DEMO_FUNDS", "USD:5",
                "VORTEX_ADMIN_TOKEN", "0123456789abcdef-secret");
        final String message = failure(() -> GatewayServiceMain.settings(Env.of(both), CATALOG));
        assertTrue(message.contains("VORTEX_DEMO_MODE") && message.contains("VORTEX_ADMIN_TOKEN")
                && message.contains("VORTEX_ALLOW_DEMO_WITH_ADMIN"), message);
        assertFalse(message.contains("0123456789abcdef"));

        final Map<String, String> allowed = new java.util.HashMap<>(both);
        allowed.put("VORTEX_ALLOW_DEMO_WITH_ADMIN", "true");
        final GatewayHttpApi.Settings s = GatewayServiceMain.settings(Env.of(allowed), CATALOG);
        assertTrue(s.demoMode() && s.adminToken() != null);
        // Each one alone is fine.
        assertTrue(GatewayServiceMain.settings(Env.of(Map.of("VORTEX_DEMO_MODE", "true", "VORTEX_DEMO_FUNDS", "USD:5")),
                CATALOG).demoMode());
        assertFalse(GatewayServiceMain.settings(Env.of(Map.of("VORTEX_ADMIN_TOKEN", "0123456789abcdef-secret")),
                CATALOG).demoMode());
    }

    /** The warning has to be impossible to scroll past: one multi-line block, naming what is given away. */
    @Test
    void theDemoModeBannerIsOneUnmissableBlock() {
        final GatewayHttpApi.Settings s = GatewayServiceMain.settings(
                Env.of(Map.of("VORTEX_DEMO_MODE", "true", "VORTEX_DEMO_FUNDS", "USD:100000000,BTC:1000")), CATALOG);
        final String banner = GatewayServiceMain.demoBanner(s);
        assertTrue(banner.lines().count() >= 10, banner);
        assertTrue(banner.contains("#".repeat(100)), banner);
        assertTrue(banner.contains("VORTEX_DEMO_MODE=true") && banner.contains("GIVES AWAY FUNDED ACCOUNTS"), banner);
        assertTrue(banner.contains("USD=100000000") && banner.contains("BTC=1000"), banner);
    }

    @Test
    void trustedProxiesAreCidrBlocksAndTheOldBooleanIsRefusedWithItsReplacement() {
        assertTrue(ServiceConfig.trustedProxies(Env.of(Map.of())).isEmpty());
        assertEquals("172.28.0.10/32,10.0.0.0/8", ServiceConfig.trustedProxies(
                Env.of(Map.of("VORTEX_TRUSTED_PROXIES", "172.28.0.10, 10.0.0.0/8"))).toString());
        for (final String bad : List.of("web", "10.0.0.0/33", "10.0.0/8", "::1/129", "1.2.3.4/x", "1.2.3.4/-1")) {
            assertTrue(failure(() -> ServiceConfig.trustedProxies(Env.of(Map.of("VORTEX_TRUSTED_PROXIES", bad))))
                    .startsWith("VORTEX_TRUSTED_PROXIES is invalid"), bad);
        }
        final String legacy = failure(() -> GatewayServiceMain.settings(
                Env.of(Map.of("VORTEX_TRUST_FORWARDED_FOR", "true")), CATALOG));
        assertTrue(legacy.contains("VORTEX_TRUST_FORWARDED_FOR") && legacy.contains("VORTEX_TRUSTED_PROXIES"), legacy);
        assertTrue(GatewayServiceMain.settings(Env.of(Map.of("VORTEX_TRUST_FORWARDED_FOR", "false")), CATALOG)
                .trustedProxies().isEmpty());
    }

    /**
     * The gateway refuses to start with timeouts under which an order could be published after its id has left
     * the engine's replay window: it would be rejected STALE_ORDER_ID after the client was told 202.
     */
    @Test
    void timeoutsThatDoNotFitTheReplayWindowAtTheConfiguredRateStopTheGateway() {
        final GatewayServiceMain.Timing defaults = GatewayServiceMain.timing(Env.of(Map.of()));
        assertEquals(java.time.Duration.ofSeconds(5), defaults.ackTimeout());
        assertEquals(java.time.Duration.ofSeconds(30), defaults.intentStale());
        assertEquals(8_000L, defaults.maxOrderRate());
        assertEquals(java.time.Duration.ofSeconds(36), defaults.latestPublish(), "30 s stale + 1 s sweep + 5 s ack");

        // 2^20 ids at 8,000/s are 131.072 s. 126 + 1 + 5 = 132 s is too late; so is a 2-minute ack timeout.
        for (final Map<String, String> bad : List.of(
                Map.of("VORTEX_INTENT_STALE_SECONDS", "126"),
                Map.of("VORTEX_ORDER_ACK_TIMEOUT_MS", "120000"),
                // The defaults fit at 8,000 ids/s but not at 40,000, where the window spans 26.2 s.
                Map.of("VORTEX_MAX_ORDER_RATE", "40000"))) {
            final String message = failure(() -> GatewayServiceMain.timing(Env.of(bad)));
            assertTrue(message.contains("VORTEX_ORDER_ACK_TIMEOUT_MS") && message.contains("VORTEX_INTENT_STALE_SECONDS")
                    && message.contains("VORTEX_MAX_ORDER_RATE") && message.contains("STALE_ORDER_ID"), message);
        }
        // A deployment sized for 40,000 ids/s starts once its timeouts are short enough for 26.2 s.
        final GatewayServiceMain.Timing fast = GatewayServiceMain.timing(Env.of(Map.of("VORTEX_MAX_ORDER_RATE", "40000",
                "VORTEX_INTENT_STALE_SECONDS", "15", "VORTEX_ORDER_ACK_TIMEOUT_MS", "3000")));
        assertEquals(java.time.Duration.ofSeconds(19), fast.latestPublish());
        assertTrue(failure(() -> GatewayServiceMain.timing(Env.of(Map.of("VORTEX_MAX_ORDER_RATE", "0"))))
                .startsWith("VORTEX_MAX_ORDER_RATE"));
    }

    @Test
    void theDepositMaximumAndTheDatabaseTimeoutsAreValidated() {
        assertEquals(1_000_000_000_000_000L, GatewayServiceMain.settings(Env.of(Map.of()), CATALOG).maxDepositAmount());
        assertTrue(failure(() -> GatewayServiceMain.settings(
                Env.of(Map.of("VORTEX_MAX_DEPOSIT_AMOUNT", "9223372036854775807")), CATALOG))
                .startsWith("VORTEX_MAX_DEPOSIT_AMOUNT"));
        assertTrue(failure(() -> GatewayServiceMain.settings(Env.of(Map.of("VORTEX_DEMO_MODE", "true",
                "VORTEX_DEMO_FUNDS", "USD:5000", "VORTEX_MAX_DEPOSIT_AMOUNT", "100")), CATALOG))
                .startsWith("VORTEX_DEMO_FUNDS"));

        assertEquals(com.vortex.settlement.PostgresDataSources.Timeouts.DEFAULT, ServiceConfig.dbTimeouts(Env.of(Map.of())));
        assertEquals(java.time.Duration.ofMillis(250), ServiceConfig.dbTimeouts(
                Env.of(Map.of("VORTEX_DB_LOCK_TIMEOUT_MS", "250"))).lock());
        assertTrue(failure(() -> ServiceConfig.dbTimeouts(Env.of(Map.of("VORTEX_DB_LOCK_TIMEOUT_MS", "-1"))))
                .startsWith("VORTEX_DB_LOCK_TIMEOUT_MS"));
        assertTrue(failure(() -> ServiceConfig.dbTimeouts(Env.of(Map.of("VORTEX_DB_LOCK_TIMEOUT_MS", "60000"))))
                .contains("VORTEX_DB_LOCK_TIMEOUT_MS"));
    }

    @Test
    void databaseSettingsNeedAPasswordAndHideIt() {
        assertTrue(failure(() -> ServiceConfig.db(Env.of(Map.of()))).contains("VORTEX_DB_PASSWORD"));
        assertTrue(failure(() -> ServiceConfig.db(
                Env.of(Map.of("VORTEX_DB_URL", "mysql://x", "VORTEX_DB_PASSWORD", "p")))).startsWith("VORTEX_DB_URL"));
        final ServiceConfig.Db db = ServiceConfig.db(Env.of(Map.of("VORTEX_DB_PASSWORD", "hunter2-hunter2")));
        assertEquals("vortex", db.user());
        assertFalse(db.toString().contains("hunter2"), db.toString());
    }

    @Test
    void redisUrlMustBeARedisUrl() {
        assertTrue(failure(() -> ServiceConfig.redisUrl(Env.of(Map.of("VORTEX_REDIS_URL", "http://redis:6379"))))
                .startsWith("VORTEX_REDIS_URL"));
    }

    @Test
    void portsAndPositiveNumbersAreRangeChecked() {
        assertEquals(8080, ServiceConfig.port(Env.of(Map.of()), "VORTEX_GATEWAY_PORT", 8080, false));
        assertEquals(0, ServiceConfig.port(Env.of(Map.of("VORTEX_GRPC_PORT", "0")), "VORTEX_GRPC_PORT", 9000, true));
        assertTrue(failure(() -> ServiceConfig.port(Env.of(Map.of("P", "0")), "P", 1, false))
                .startsWith("P must be a port"));
        assertTrue(failure(() -> ServiceConfig.port(Env.of(Map.of("P", "70000")), "P", 1, true)).startsWith("P "));
        assertTrue(failure(() -> ServiceConfig.port(Env.of(Map.of("P", "http")), "P", 1, true)).startsWith("P "));
        assertTrue(failure(() -> ServiceConfig.positiveInt(Env.of(Map.of("N", "0")), "N", 1)).startsWith("N must be"));
        assertTrue(failure(() -> ServiceConfig.positiveLong(Env.of(Map.of("N", "-3")), "N", 1))
                .startsWith("N must be"));
        assertTrue(failure(() -> ServiceConfig.positiveInt(Env.of(Map.of("N", "ten")), "N", 1))
                .startsWith("N must be"));
    }

    @Test
    void assetAmountsAreParsedAndEveryMistakeNamesTheVariable() {
        assertEquals(Map.of("USD", 100_000_000L, "BTC", 1_000L), ServiceConfig.assetAmounts(
                Env.of(Map.of("F", " USD:100000000 , BTC:1000 ")), "F", CATALOG));
        for (final String bad : List.of("USD", "USD:", ":5", "USD:abc", "USD:0", "USD:-1", "DOGE:5", "USD:1,USD:2")) {
            assertTrue(failure(() -> ServiceConfig.assetAmounts(Env.of(Map.of("F", bad)), "F", CATALOG))
                    .startsWith("F "), bad);
        }
    }

    @Test
    void gatewaySettingsRejectDemoModeWithoutFundsAndAShortAdminToken() {
        assertTrue(failure(() -> GatewayServiceMain.settings(Env.of(Map.of("VORTEX_DEMO_MODE", "true")), CATALOG))
                .startsWith("VORTEX_DEMO_FUNDS"));
        assertTrue(failure(() -> GatewayServiceMain.settings(Env.of(Map.of("VORTEX_DEMO_MODE", "yes")), CATALOG))
                .startsWith("VORTEX_DEMO_MODE"));
        final String msg =
                failure(() -> GatewayServiceMain.settings(Env.of(Map.of("VORTEX_ADMIN_TOKEN", "short")), CATALOG));
        assertTrue(msg.startsWith("VORTEX_ADMIN_TOKEN") && !msg.contains("short"), msg);

        final GatewayHttpApi.Settings s = GatewayServiceMain.settings(Env.of(Map.of(
                "VORTEX_DEMO_MODE", "true", "VORTEX_DEMO_FUNDS", "USD:5",
                "VORTEX_ADMIN_TOKEN", "0123456789abcdef-secret", "VORTEX_ALLOW_DEMO_WITH_ADMIN", "true")), CATALOG);
        assertTrue(s.demoMode());
        assertEquals(8080, s.port());
        assertFalse(s.toString().contains("0123456789abcdef"), "settings must not print the admin token");
        assertFalse(GatewayServiceMain.settings(Env.of(Map.of()), CATALOG).demoMode(), "demo mode is off by default");
    }

    /** F2: explicit Redis timeouts, short on the request path, overridable, and refused when not positive. */
    @Test
    void redisTimeoutsDefaultPerServiceAndAreValidated() {
        final var gateway = ServiceConfig.redisConnection(Env.of(Map.of()),
                com.vortex.risk.RedisConnectionSettings.REQUEST_PATH);
        assertEquals(java.time.Duration.ofSeconds(2), gateway.commandTimeout());
        assertTrue(gateway.rejectWhileDisconnected());
        final var consumer = ServiceConfig.redisConnection(Env.of(Map.of()),
                com.vortex.risk.RedisConnectionSettings.BACKGROUND);
        assertEquals(java.time.Duration.ofSeconds(60), consumer.commandTimeout());
        assertFalse(consumer.rejectWhileDisconnected());

        final var set = ServiceConfig.redisConnection(Env.of(Map.of("VORTEX_REDIS_COMMAND_TIMEOUT_MS", "750",
                "VORTEX_REDIS_CONNECT_TIMEOUT_MS", "1500")), com.vortex.risk.RedisConnectionSettings.REQUEST_PATH);
        assertEquals(java.time.Duration.ofMillis(750), set.commandTimeout());
        assertEquals(java.time.Duration.ofMillis(1500), set.connectTimeout());
        assertTrue(set.rejectWhileDisconnected(), "refusing while disconnected is the service's choice");
        assertTrue(failure(() -> ServiceConfig.redisConnection(Env.of(Map.of("VORTEX_REDIS_COMMAND_TIMEOUT_MS", "0")),
                com.vortex.risk.RedisConnectionSettings.REQUEST_PATH)).startsWith("VORTEX_REDIS_COMMAND_TIMEOUT_MS"));
    }

    /** Third review: the .env.example database password is refused like the other placeholders, and never printed. */
    @Test
    void thePlaceholderDatabasePasswordIsRefused() {
        final String msg = failure(() -> ServiceConfig.db(Env.of(Map.of("VORTEX_DB_PASSWORD",
                "change-me-strong-postgres-password"))));
        assertTrue(msg.startsWith("VORTEX_DB_PASSWORD") && !msg.contains("strong-postgres"), msg);
        assertEquals("vortex", ServiceConfig.db(Env.of(Map.of("VORTEX_DB_PASSWORD", "s3cr3t-Xq9-pw"))).user());
    }

    @Test
    void topicPlanSettingsAreValidated() {
        assertTrue(failure(() -> TopicProvisionerMain.plan(Env.of(Map.of("VORTEX_TOPIC_PARTITIONS", "0"))))
                .startsWith("VORTEX_TOPIC_PARTITIONS"));
        assertTrue(failure(() -> TopicProvisionerMain.plan(Env.of(Map.of("VORTEX_TOPIC_REPLICATION", "x"))))
                .startsWith("VORTEX_TOPIC_REPLICATION"));
        assertEquals(7, TopicProvisionerMain.plan(Env.of(Map.of())).size());
    }
}
