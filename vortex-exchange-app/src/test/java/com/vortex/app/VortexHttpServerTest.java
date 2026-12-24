package com.vortex.app;

import com.vortex.contracts.SymbolConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The HTTP edge: what is refused before the pipeline, and the JSON it answers with. */
class VortexHttpServerTest {
    private static final byte[] JWT_SECRET = "vortex-http-server-test-secret-32-byte!".getBytes(StandardCharsets.UTF_8);
    private static final SymbolConfig BTC_USD = new SymbolConfig(1, "BTC-USD", "BTC", "USD", 100L, 1L);
    private static final long ACCT = 10L;
    private static final String VALID =
            "{\"side\":\"BUY\",\"orderType\":\"LIMIT\",\"timeInForce\":\"GTC\",\"price\":100,\"quantity\":5}";

    private VortexExchangeNode node;
    private VortexHttpServer http;
    private HttpClient client;
    private String token;
    private int keys;

    @BeforeEach
    void start() throws Exception {
        node = new VortexExchangeNode(BTC_USD, JWT_SECRET, 1_000, 64);
        node.deposit("dep", ACCT, "USD", 10_000L);
        http = new VortexHttpServer(node, 0);
        http.start();
        client = HttpClient.newHttpClient();
        token = "Bearer " + node.issueToken(ACCT, Duration.ofMinutes(5));
    }

    @AfterEach
    void stop() {
        http.close();
        node.close();
    }

    private HttpResponse<String> post(final String key, final String body) throws Exception {
        return client.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + http.port() + "/v1/orders"))
                .header("Authorization", token).header("Idempotency-Key", key)
                .POST(HttpRequest.BodyPublishers.ofString(body)).build(), HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> delete(final String key, final String idSegment) throws Exception {
        return client.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + http.port() + "/v1/orders/" + idSegment))
                .header("Authorization", token).header("Idempotency-Key", key)
                .DELETE().build(), HttpResponse.BodyHandlers.ofString());
    }

    private static long orderId(final HttpResponse<String> resp, final String status) {
        assertEquals(202, resp.statusCode(), resp.body());
        assertEquals("application/json", resp.headers().firstValue("Content-Type").orElse(""));
        final Matcher m = Pattern.compile("\\{\"orderId\":(\\d+),\"status\":\"" + status + "\"}").matcher(resp.body());
        assertTrue(m.matches(), resp.body());
        return Long.parseLong(m.group(1));
    }

    private void assertBadRequest(final String body, final String messagePart) throws Exception {
        final HttpResponse<String> resp = post("bad-" + (keys++), body);
        assertEquals(400, resp.statusCode(), body + " -> " + resp.body());
        assertTrue(resp.body().startsWith("{\"error\":\"BAD_REQUEST\",\"message\":\""), resp.body());
        assertTrue(resp.body().contains(messagePart), "expected '" + messagePart + "' in " + resp.body());
    }

    @Test
    void acceptsAnOrderAssignsItsIdAndTakesTheAccountFromTheToken() throws Exception {
        // The body names somebody else's account and an order id of its own; both are ignored.
        final long id = orderId(post("k1", "{\"orderId\":424242,\"accountId\":999,\"side\":\"BUY\","
                + "\"orderType\":\"LIMIT\",\"price\":100,\"quantity\":5}"), "ACCEPTED");
        node.awaitDrained();
        assertNotEquals(424_242L, id);
        assertEquals(500L, node.riskBalance(ACCT, "USD").locked(), "the token's account paid for it");
        assertEquals(0L, node.riskBalance(999L, "USD").locked());

        assertEquals(id, orderId(post("k1", VALID), "ACCEPTED"), "same key: same order, original response");
        assertEquals(1, node.ordersProcessed());
    }

    @Test
    void cancelByTheIdTheGatewayReturnedReleasesTheHold() throws Exception {
        final long id = orderId(post("k1", VALID), "ACCEPTED");
        node.awaitDrained();
        assertEquals(500L, node.riskBalance(ACCT, "USD").locked());

        assertEquals(id, orderId(delete("k2", String.valueOf(id)), "CANCEL_ACCEPTED"));
        node.awaitDrained();
        assertEquals(0L, node.riskBalance(ACCT, "USD").locked());
        assertEquals(10_000L, node.ledger().getBalance(ACCT, "USD").available());

        assertEquals(400, delete("k3", "abc").statusCode());
        assertEquals(400, delete("k4", "0").statusCode());
        assertEquals(400, delete("k5", "+5").statusCode());
        assertEquals(400, delete("k6", "99999999999999999999").statusCode());
    }

    @Test
    void rejectsUnknownEnumValuesBeforeThePipeline() throws Exception {
        assertBadRequest(VALID.replace("\"BUY\"", "\"buy\""), "side must be one of [BUY, SELL]");
        assertBadRequest(VALID.replace("\"BUY\"", "\"HOLD\""), "side");
        assertBadRequest(VALID.replace("\"LIMIT\"", "\"STOP\""), "orderType must be one of [LIMIT, MARKET]");
        assertBadRequest(VALID.replace("\"GTC\"", "\"DAY\""), "timeInForce");
        assertBadRequest(VALID.replace("}", ",\"stpMode\":\"WHATEVER\"}"), "stpMode");
        assertBadRequest(VALID.replace("\"BUY\"", "1"), "side");
        assertBadRequest(VALID.replace("\"side\":\"BUY\",", ""), "missing field side");
        assertBadRequest(VALID.replace("\"LIMIT\"", "\"MARKET\""), "MARKET order cannot be GTC");
        assertNothingHappened();
    }

    @Test
    void rejectsNonIntegralAndOutOfRangeNumbers() throws Exception {
        assertBadRequest(VALID.replace("\"price\":100", "\"price\":100.5"), "price must be an integer");
        assertBadRequest(VALID.replace("\"price\":100", "\"price\":100.0"), "price must be an integer");
        assertBadRequest(VALID.replace("\"price\":100", "\"price\":1e2"), "price must be an integer");
        assertBadRequest(VALID.replace("\"price\":100", "\"price\":\"100\""), "price must be an integer");
        assertBadRequest(VALID.replace("\"price\":100", "\"price\":9223372036854775808"), "fits 64 bits");
        assertBadRequest(VALID.replace("\"price\":100", "\"price\":0"), "price must be >= 1");
        assertBadRequest(VALID.replace("\"price\":100", "\"price\":-100"), "price must be >= 1");
        assertBadRequest(VALID.replace("\"quantity\":5", "\"quantity\":0"), "quantity must be >= 1");
        assertBadRequest(VALID.replace("\"quantity\":5", "\"quantity\":-5"), "quantity must be >= 1");
        assertBadRequest(VALID.replace("\"quantity\":5", "\"quantity\":null"), "quantity must be an integer");
        assertBadRequest(VALID.replace(",\"quantity\":5", ""), "missing field quantity");
        assertNothingHappened();
    }

    @Test
    void rejectsBodiesThatAreNotExactlyOneJsonObject() throws Exception {
        assertBadRequest("", "single JSON object");
        assertBadRequest("not json", "single JSON object");
        assertBadRequest("[" + VALID + "]", "single JSON object");
        assertBadRequest(VALID + VALID, "single JSON object");
        assertBadRequest(VALID.replace("}", ",\"quantity\":500}"), "single JSON object"); // duplicate key
        // The regex parser this replaces would have read side=SELL out of the comment string below.
        final long id = orderId(post("k-nested", "{\"note\":\"\\\"side\\\":\\\"SELL\\\"\",\"meta\":{\"quantity\":99},"
                + "\"side\":\"BUY\",\"orderType\":\"LIMIT\",\"price\":100,\"quantity\":5}"), "ACCEPTED");
        node.awaitDrained();
        assertTrue(id > 0);
        assertEquals(500L, node.riskBalance(ACCT, "USD").locked(), "BUY 5 @ 100, read from the top level only");
    }

    @Test
    void capsTheRequestBodySize() throws Exception {
        final String padding = "x".repeat(VortexHttpServer.MAX_BODY_BYTES);
        final HttpResponse<String> tooBig = post("k-big", VALID.replace("}", ",\"pad\":\"" + padding + "\"}"));
        assertEquals(413, tooBig.statusCode());
        assertTrue(tooBig.body().startsWith("{\"error\":\"PAYLOAD_TOO_LARGE\""), tooBig.body());
        assertNothingHappened();

        // Just under the cap is still parsed (and accepted: unknown fields are ignored).
        final String fits = VALID.replace("}", ",\"pad\":\"" + "x".repeat(VortexHttpServer.MAX_BODY_BYTES - 200) + "\"}");
        assertTrue(fits.length() <= VortexHttpServer.MAX_BODY_BYTES);
        orderId(post("k-fits", fits), "ACCEPTED");
    }

    @Test
    void pipelineErrorsComeBackAsJsonWithACode() throws Exception {
        final HttpResponse<String> noKey = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + http.port() + "/v1/orders"))
                        .header("Authorization", token).POST(HttpRequest.BodyPublishers.ofString(VALID)).build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(400, noKey.statusCode());
        assertEquals("{\"error\":\"MISSING_IDEMPOTENCY_KEY\",\"message\":\"send an Idempotency-Key header\"}",
                noKey.body());

        final HttpResponse<String> broke = post("k-broke", VALID.replace("\"quantity\":5", "\"quantity\":5000"));
        assertEquals(422, broke.statusCode());
        // The risk reason itself is the error code, so a client can switch on it.
        assertTrue(broke.body().startsWith("{\"error\":\"INSUFFICIENT_FUNDS\",\"message\":\""), broke.body());
        assertEquals(broke.body(), post("k-broke", VALID.replace("\"quantity\":5", "\"quantity\":5000")).body(),
                "a rejection is replayed for its key too");
        // The same key with a different order is a different request: neither replayed nor executed.
        final HttpResponse<String> reused = post("k-broke", VALID);
        assertEquals(422, reused.statusCode());
        assertTrue(reused.body().startsWith("{\"error\":\"IDEMPOTENCY_KEY_REUSED\""), reused.body());

        final HttpResponse<String> get = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + http.port() + "/v1/orders")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(405, get.statusCode());
        assertNothingHappened();
    }

    private void assertNothingHappened() {
        assertEquals(0, node.ordersProcessed());
        assertEquals(new com.vortex.risk.BalanceHoldStore.Balance(10_000L, 0L), node.riskBalance(ACCT, "USD"));
    }
}
