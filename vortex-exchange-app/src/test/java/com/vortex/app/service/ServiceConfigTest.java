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
        assertEquals(40, ServiceConfig.jwtSecret(Env.of(Map.of("VORTEX_JWT_SECRET", "x".repeat(40)))).length);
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
                "VORTEX_ADMIN_TOKEN", "0123456789abcdef-secret")), CATALOG);
        assertTrue(s.demoMode());
        assertEquals(8080, s.port());
        assertFalse(s.toString().contains("0123456789abcdef"), "settings must not print the admin token");
        assertFalse(GatewayServiceMain.settings(Env.of(Map.of()), CATALOG).demoMode(), "demo mode is off by default");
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
