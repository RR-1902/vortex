package com.vortex.app.service;

import com.vortex.app.http.OrderHttp;
import com.vortex.gateway.ApiGatewayPipeline;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The small shared pieces: connect-with-backoff, the ops endpoints, metrics text, error mapping, schema split. */
class ServicePlumbingTest {
    @Test
    void connectRetriesWithBackoffUntilTheDependencyAnswers() {
        final List<Long> waits = new ArrayList<>();
        final AtomicInteger calls = new AtomicInteger();
        final String value = Startup.connect("db", Duration.ofMinutes(2), () -> {
            if (calls.incrementAndGet() < 7) {
                throw new IllegalStateException("connection refused");
            }
            return "connected";
        }, waits::add);
        assertEquals("connected", value);
        assertEquals(List.of(500L, 1_000L, 2_000L, 4_000L, 8_000L, 10_000L), waits, "doubling, capped at 10 s");
    }

    @Test
    void connectGivesUpAfterTheBudgetNamingTheDependencyAndKeepingTheCause() {
        final List<Long> waits = new ArrayList<>();
        final IllegalStateException cause = new IllegalStateException("connection refused");
        final Startup.DependencyUnavailableException e = assertThrows(Startup.DependencyUnavailableException.class,
                () -> Startup.connect("kafka at broker:9092", Duration.ofSeconds(120), () -> {
                    throw cause;
                }, waits::add));
        assertTrue(e.getMessage().startsWith("kafka at broker:9092: still failing"), e.getMessage());
        assertEquals(cause, e.getCause());
        final long total = waits.stream().mapToLong(Long::longValue).sum();
        assertTrue(total > 100_000L && total <= 120_000L, "kept trying for about the budget, waited " + total);
    }

    @Test
    void connectReturnsAtOnceWhenTheFirstAttemptWorks() {
        final List<Long> waits = new ArrayList<>();
        assertEquals(42, Startup.connect("redis", Duration.ofSeconds(1), () -> 42, waits::add));
        assertTrue(waits.isEmpty());
    }

    @Test
    void opsServerReportsHealthReadinessAndMetrics() throws Exception {
        final AtomicBoolean healthy = new AtomicBoolean(true);
        final AtomicBoolean ready = new AtomicBoolean(false);
        try (OpsServer ops = new OpsServer("127.0.0.1", 0, healthy::get, ready::get, () -> "m 1\n")
                .route("/extra", () -> new OpsServer.Reply(200, "application/json", "{}")).start()) {
            final HttpClient client = HttpClient.newHttpClient();
            final String base = "http://127.0.0.1:" + ops.port();
            assertEquals("200 {\"status\":\"ok\"}", get(client, base + "/health"));
            assertEquals("503 {\"status\":\"not_ready\"}", get(client, base + "/ready"));
            ready.set(true);
            assertEquals("200 {\"status\":\"ready\"}", get(client, base + "/ready"));
            assertEquals("200 m 1\n", get(client, base + "/metrics"));
            assertEquals("200 {}", get(client, base + "/extra"));
            assertTrue(get(client, base + "/healthz").startsWith("404 "));
            assertTrue(get(client, base + "/nothing").startsWith("404 "));

            healthy.set(false);
            assertEquals("503 {\"status\":\"failed\"}", get(client, base + "/health"));
            assertEquals("503 {\"status\":\"not_ready\"}", get(client, base + "/ready"), "a failed service is not ready");

            final HttpResponse<String> post = client.send(HttpRequest.newBuilder(URI.create(base + "/health"))
                    .POST(HttpRequest.BodyPublishers.noBody()).build(), HttpResponse.BodyHandlers.ofString());
            assertEquals(405, post.statusCode());
        }
    }

    private static String get(final HttpClient client, final String url) throws Exception {
        final HttpResponse<String> r = client.send(HttpRequest.newBuilder(URI.create(url)).build(),
                HttpResponse.BodyHandlers.ofString());
        return r.statusCode() + " " + r.body();
    }

    /**
     * The JDK HttpServer has no request timeout and no connection limit unless these system properties are set
     * before the first server is created. Loading OpsServer (or GatewayHttpApi) sets them; a value given on the
     * command line is left alone.
     */
    @Test
    void theJdkHttpServerGetsARequestTimeoutAndAConnectionLimit() throws Exception {
        try (OpsServer ops = new OpsServer("127.0.0.1", 0, () -> true, () -> true, () -> "").start()) {
            assertTrue(ops.port() > 0);
        }
        assertEquals("30", System.getProperty("sun.net.httpserver.maxReqTime"));
        assertEquals("120", System.getProperty("sun.net.httpserver.maxRspTime"));
        assertEquals("4096", System.getProperty("jdk.httpserver.maxConnections"));
        assertEquals("30", System.getProperty("sun.net.httpserver.idleInterval"));
        assertEquals("200", System.getProperty("sun.net.httpserver.maxIdleConnections"));

        final String name = "sun.net.httpserver.maxRspTime";
        System.setProperty(name, "7");
        try {
            OpsServer.applyConnectionLimits();
            assertEquals("7", System.getProperty(name), "an explicit setting wins");
        } finally {
            System.setProperty(name, "120");
        }
    }

    @Test
    void prometheusTextDeclaresEachMetricOnceAndWritesWholeNumbersPlainly() {
        final String text = new PrometheusText()
                .gauge("vortex_offset", "Last offset.", Map.of("symbol", "BTC-USD"), 12_345_678_901L)
                .gauge("vortex_offset", "Last offset.", Map.of("symbol", "ETH\"USD"), -1)
                .counter("vortex_total", "A total.", 3)
                .gauge("vortex_lag", "Lag.", Double.NaN)
                .render();
        assertEquals("# HELP vortex_offset Last offset.\n# TYPE vortex_offset gauge\n"
                + "vortex_offset{symbol=\"BTC-USD\"} 12345678901\n"
                + "vortex_offset{symbol=\"ETH\\\"USD\"} -1\n"
                + "# HELP vortex_total A total.\n# TYPE vortex_total counter\nvortex_total 3\n"
                + "# HELP vortex_lag Lag.\n# TYPE vortex_lag gauge\nvortex_lag NaN\n", text);
        assertEquals("0.5", PrometheusText.format(0.5));
    }

    @Test
    void pipelineOutcomesMapToTheContractsErrorCodes() {
        assertEquals("{\"orderId\":77,\"status\":\"ACCEPTED\"}",
                OrderHttp.fromPipeline(new ApiGatewayPipeline.HttpResponse(202, "ACCEPTED:77"), "ACCEPTED").body());
        assertEquals("{\"orderId\":77,\"status\":\"CANCEL_ACCEPTED\"}",
                OrderHttp.fromPipeline(new ApiGatewayPipeline.HttpResponse(202, "ACCEPTED:77"), "CANCEL_ACCEPTED").body());

        assertMapped(422, "RISK_REJECTED:INSUFFICIENT_FUNDS", "INSUFFICIENT_FUNDS");
        assertMapped(422, "RISK_REJECTED:UNKNOWN_SYMBOL", "UNKNOWN_SYMBOL");
        assertMapped(422, "RISK_REJECTED:SOMETHING_NEW", "SOMETHING_NEW");
        assertMapped(422, "IDEMPOTENCY_KEY_REUSED", "IDEMPOTENCY_KEY_REUSED");
        assertMapped(422, "IDEMPOTENCY_KEY_REUSED: body differs", "IDEMPOTENCY_KEY_REUSED");
        assertMapped(401, "UNAUTHORIZED", "UNAUTHORIZED");
        assertMapped(403, "ACCOUNT_MISMATCH", "ACCOUNT_MISMATCH");
        assertMapped(429, "RATE_LIMIT_EXCEEDED", "RATE_LIMIT_EXCEEDED");
        assertMapped(400, "INVALID_ORDER:side", "INVALID_ORDER");
        assertMapped(503, "ORDER_LOG_UNAVAILABLE: retry with the same Idempotency-Key", "ORDER_LOG_UNAVAILABLE");
        assertMapped(503, "RISK_STORE_UNAVAILABLE: retry with the same Idempotency-Key", "RISK_STORE_UNAVAILABLE");
        assertMapped(409, "IDEMPOTENCY_KEY_UNREADABLE: use a new Idempotency-Key", "IDEMPOTENCY_KEY_UNREADABLE");
        assertMapped(500, null, "HTTP_500");

        final OrderHttp.Reply reused =
                OrderHttp.fromPipeline(new ApiGatewayPipeline.HttpResponse(422, "IDEMPOTENCY_KEY_REUSED"), "ACCEPTED");
        assertTrue(reused.body().contains("different request"), reused.body());
        assertEquals("{\"error\":\"BAD\\\"CODE\",\"message\":\"line\\nbreak\"}",
                OrderHttp.error(400, "BAD\"CODE", "line\nbreak").body(), "codes and messages are JSON-escaped");
    }

    private static void assertMapped(final int status, final String pipelineBody, final String code) {
        final OrderHttp.Reply reply =
                OrderHttp.fromPipeline(new ApiGatewayPipeline.HttpResponse(status, pipelineBody), "ACCEPTED");
        assertEquals(status, reply.status());
        assertTrue(reply.body().startsWith("{\"error\":\"" + code + "\",\"message\":\""), reply.body());
    }

    @Test
    void loadGeneratorReadsMetricsFromPrometheusText() {
        final String text = "# HELP vortex_matching_input_lag Lag.\n# TYPE vortex_matching_input_lag gauge\n"
                + "vortex_matching_input_lag{symbol=\"BTC-USD\"} 3\nvortex_matching_input_lag{symbol=\"ETH-USD\"} 4\n"
                + "vortex_matching_input_lag_other 100\nvortex_settlement_consumer_lag 0\nvortex_broken NaN\n";
        assertEquals(7d, LoadGeneratorMain.sumMetric(text, "vortex_matching_input_lag"));
        assertEquals(0d, LoadGeneratorMain.sumMetric(text, "vortex_settlement_consumer_lag"));
        assertEquals(null, LoadGeneratorMain.sumMetric(text, "vortex_missing"), "absent is unknown, not zero");
        assertEquals(null, LoadGeneratorMain.sumMetric(text, "vortex_broken"), "NaN is unknown, not zero");
    }

    @Test
    void schemaScriptIsSplitIntoStatementsWithCommentsRemoved() {
        final List<String> statements = LedgerSchema.statements(
                "-- header; with a semicolon\nCREATE TABLE a (x INT);\n\n-- note\nCREATE INDEX i ON a (x); -- trailing; note\n");
        assertEquals(List.of("CREATE TABLE a (x INT)", "CREATE INDEX i ON a (x)"), statements);

        final List<String> real = LedgerSchema.statements(LedgerSchema.loadSchema());
        assertFalse(real.isEmpty());
        for (final String table : LedgerSchema.TABLES) {
            assertTrue(real.stream().anyMatch(s -> s.startsWith("CREATE TABLE IF NOT EXISTS " + table + " ")), table);
        }
        assertTrue(real.stream().allMatch(s -> s.startsWith("CREATE TABLE IF NOT EXISTS ")
                        || s.startsWith("CREATE INDEX IF NOT EXISTS ") || s.startsWith("DROP TABLE IF EXISTS ")
                        || s.matches("(?s)ALTER TABLE \\w+ ADD COLUMN IF NOT EXISTS .*")),
                "every statement must be re-runnable: " + real);
    }
}
