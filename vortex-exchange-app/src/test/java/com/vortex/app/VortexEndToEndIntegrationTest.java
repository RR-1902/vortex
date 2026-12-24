package com.vortex.app;

import com.vortex.contracts.SymbolConfig;
import com.vortex.settlement.DoubleEntryLedgerService.AccountBalance;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class VortexEndToEndIntegrationTest {
    private static long acceptedOrderId(final String body) {
        final java.util.regex.Matcher m = java.util.regex.Pattern
                .compile("\\{\"orderId\":(\\d+),\"status\":\"ACCEPTED\"}").matcher(body);
        assertTrue(m.matches(), "unexpected accepted body: " + body);
        return Long.parseLong(m.group(1));
    }

    private static final byte[] JWT_SECRET = "vortex-integration-test-secret-32+bytes!".getBytes(StandardCharsets.UTF_8);
    private static final SymbolConfig BTC_USD = new SymbolConfig(1, "BTC-USD", "BTC", "USD", 100L, 1L);

    @Test
    void fullExchangeLifecycleFromHttpToSettlementAndMetrics() throws Exception {
        try (VortexExchangeNode node = new VortexExchangeNode(BTC_USD, JWT_SECRET, 100, 64);
             VortexHttpServer http = new VortexHttpServer(node, 0)) {
            node.deposit("dep-buyer", 10L, "USD", 500_000L);
            node.deposit("dep-seller", 20L, "BTC", 5L);

            final var sub = node.broadcaster().subscribe("ws-client-1", ignored -> {});
            http.start();

            final String baseUrl = "http://127.0.0.1:" + http.port();
            final HttpClient client = HttpClient.newHttpClient();

            // 1. Health check
            final HttpResponse<String> health = client.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/health")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(200, health.statusCode());
            assertEquals("OK", health.body());

            // 2. Unauthorized order rejected
            // No orderId and no accountId: the gateway assigns the id, the account comes from the token.
            final String sellJson = "{\"side\":\"SELL\",\"orderType\":\"LIMIT\","
                    + "\"timeInForce\":\"GTC\",\"price\":50000,\"quantity\":3}";
            final HttpResponse<String> unauth = client.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/v1/orders"))
                            .header("Idempotency-Key", "k-sell-1")
                            .POST(HttpRequest.BodyPublishers.ofString(sellJson))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(401, unauth.statusCode());
            assertTrue(unauth.body().startsWith("{\"error\":\"UNAUTHORIZED\",\"message\":\""), unauth.body());

            // 3. Seller places resting LIMIT SELL 3 @ 50000
            final String sellerToken = "Bearer " + node.issueToken(20L, Duration.ofMinutes(5));
            final HttpResponse<String> sellResp = client.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/v1/orders"))
                            .header("Authorization", sellerToken)
                            .header("Idempotency-Key", "k-sell-1")
                            .POST(HttpRequest.BodyPublishers.ofString(sellJson))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(202, sellResp.statusCode());
            final long sellId = acceptedOrderId(sellResp.body());
            node.awaitDrained();

            // Verify live L2 depth shows ask level
            final HttpResponse<String> bookBefore = client.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/v1/orderbook/BTC-USD")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(200, bookBefore.statusCode());
            assertTrue(bookBefore.body().contains("[50000,3]"), "Expected resting ask: " + bookBefore.body());

            // 4. Buyer places crossing LIMIT BUY 3 @ 50000
            final String buyerToken = "Bearer " + node.issueToken(10L, Duration.ofMinutes(5));
            final String buyJson = "{\"side\":\"BUY\",\"orderType\":\"LIMIT\","
                    + "\"timeInForce\":\"GTC\",\"price\":50000,\"quantity\":3}";
            final HttpResponse<String> buyResp = client.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/v1/orders"))
                            .header("Authorization", buyerToken)
                            .header("Idempotency-Key", "k-buy-1")
                            .POST(HttpRequest.BodyPublishers.ofString(buyJson))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(202, buyResp.statusCode());
            final long buyId = acceptedOrderId(buyResp.body());
            assertTrue(buyId > sellId, "gateway order ids increase: " + sellId + " then " + buyId);
            node.awaitDrained();

            // 5. Idempotent retry replays the original response (same status, same order id) without double-executing
            final HttpResponse<String> buyRetry = client.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/v1/orders"))
                            .header("Authorization", buyerToken)
                            .header("Idempotency-Key", "k-buy-1")
                            .POST(HttpRequest.BodyPublishers.ofString(buyJson))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(202, buyRetry.statusCode());
            assertEquals(buyResp.body(), buyRetry.body());

            // 6. Verify double-entry settlement balances & 0% drift
            assertEquals(new AccountBalance(350_000L, 0L, 3L), node.ledger().getBalance(10L, "USD"));
            assertEquals(new AccountBalance(3L, 0L, 1L), node.ledger().getBalance(10L, "BTC"));
            assertEquals(new AccountBalance(150_000L, 0L, 1L), node.ledger().getBalance(20L, "USD"));
            assertEquals(new AccountBalance(2L, 0L, 3L), node.ledger().getBalance(20L, "BTC"));

            final var reconciliation = node.reconcile();
            assertTrue(reconciliation.balanced(), "Expected 0 drift: " + reconciliation.findings());

            // 7. Verify market-data subscriber received trade + diffs
            final List<String> wsMsgs = new ArrayList<>();
            String msg;
            while ((msg = sub.poll()) != null) {
                wsMsgs.add(msg);
            }
            assertTrue(wsMsgs.stream().anyMatch(m -> m.contains("\"type\":\"trade\"")));
            assertTrue(wsMsgs.stream().anyMatch(m -> m.contains("\"type\":\"diff\"")));

            // 8. Verify Prometheus metrics endpoint
            final HttpResponse<String> metrics = client.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/metrics")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(200, metrics.statusCode());
            assertTrue(metrics.body().contains("vortex_settlement_drift_findings 0"));
            assertTrue(metrics.body().contains("vortex_matching_orders_processed_total 2"));
        }
    }
}
