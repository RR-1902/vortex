package com.vortex.app.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.vortex.contracts.FundsDepositMessage;
import com.vortex.contracts.OrderCommandMessage;
import com.vortex.contracts.OrderLifecycleMessage;
import com.vortex.contracts.SymbolCatalog;
import com.vortex.gateway.ApiGatewayPipeline;
import com.vortex.gateway.InMemoryIdempotencyStore;
import com.vortex.gateway.InMemoryOrderIdAllocator;
import com.vortex.gateway.JwtVerifier;
import com.vortex.gateway.SlidingWindowRateLimiter;
import com.vortex.risk.AtomicInMemoryBalanceHoldStore;
import com.vortex.risk.PreTradeRiskService;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The gateway's HTTP contract, over a real socket, with the stores in memory: what each route answers, what is
 * refused before the pipeline, and how pipeline outcomes become error codes.
 */
class GatewayHttpApiTest {
    private static final byte[] JWT_SECRET = "gateway-http-api-test-secret-32-bytes!!".getBytes(StandardCharsets.UTF_8);
    private static final SymbolCatalog CATALOG =
            // Two symbols quoting USD must agree on USD's unit: 100 x 10^8 = 10^10 x 1.
            SymbolCatalog.parse("BTC-USD:1:BTC:USD:100:100000000,ETH-USD:2:ETH:USD:10000000000:1");
    private static final String ADMIN_TOKEN = "test-admin-token-0123456789";
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String BUY =
            "{\"symbol\":\"BTC-USD\",\"side\":\"BUY\",\"orderType\":\"LIMIT\",\"timeInForce\":\"GTC\","
                    + "\"stpMode\":\"CANCEL_RESTING\",\"price\":100,\"quantity\":5}";

    private final JwtVerifier jwt = new JwtVerifier(JWT_SECRET);
    private final AtomicInMemoryBalanceHoldStore balances = new AtomicInMemoryBalanceHoldStore();
    private final OrderProjection projection = new OrderProjection(CATALOG, 200, 100);
    private final List<OrderCommandMessage> orderLog = new CopyOnWriteArrayList<>();
    private final List<FundsDepositMessage> fundsLog = new CopyOnWriteArrayList<>();
    private final AtomicBoolean orderLogDown = new AtomicBoolean();
    private final AtomicBoolean fundsLogDown = new AtomicBoolean();
    /** When false the fake "settlement service" never credits a published deposit. */
    private final AtomicBoolean settlementRunning = new AtomicBoolean(true);
    private final AtomicLong demoAccounts = new AtomicLong(5_000_000_000L);
    private final HttpClient client = HttpClient.newHttpClient();
    private GatewayHttpApi api;
    private TrustedProxies trustedProxies = TrustedProxies.NONE;
    private int keys;

    private void start(final boolean demoMode, final String adminToken, final int demoPerMinute) throws Exception {
        final ApiGatewayPipeline pipeline = new ApiGatewayPipeline(jwt, new SlidingWindowRateLimiter(1_000, 1_000L),
                new InMemoryIdempotencyStore(), new InMemoryOrderIdAllocator(1_000L),
                new PreTradeRiskService(balances, CATALOG.asNameMap()), cmd -> {
                    if (orderLogDown.get()) {
                        throw new IllegalStateException("broker unreachable");
                    }
                    orderLog.add(cmd);
                }, Duration.ofMinutes(5));
        final GatewayHttpApi.Settings settings = new GatewayHttpApi.Settings("127.0.0.1", 0, demoMode,
                demoMode ? Map.of("USD", 1_000_000L, "BTC", 50L) : Map.of(), Duration.ofMinutes(10),
                Duration.ofMillis(300), adminToken, trustedProxies, 200, 1_000_000_000_000_000L);
        api = new GatewayHttpApi(settings, CATALOG, jwt, pipeline, balances, projection, deposit -> {
            if (fundsLogDown.get()) {
                throw new IllegalStateException("broker unreachable");
            }
            fundsLog.add(deposit);
            if (settlementRunning.get()) {
                balances.creditAvailableOnce(deposit.eventId(), deposit.accountId(), deposit.asset(), deposit.amount());
            }
        }, GatewayHttpApi.DepositIds.inMemory(), demoAccounts::incrementAndGet,
                new SlidingWindowRateLimiter(demoPerMinute, 60_000L),
                new SlidingWindowRateLimiter(1_000, 1_000L), () -> true, () -> true, () -> "extra_metric 1\n");
        api.start();
    }

    @AfterEach
    void stop() {
        if (api != null) {
            api.close();
        }
    }

    private String token(final long account) {
        return "Bearer " + jwt.issueToken(account, Instant.now().plusSeconds(300));
    }

    private HttpResponse<String> send(final String method, final String path, final String body,
                                      final String... headers) throws Exception {
        final HttpRequest.Builder b = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + api.port() + path))
                .method(method, body == null ? HttpRequest.BodyPublishers.noBody()
                        : HttpRequest.BodyPublishers.ofString(body));
        for (int i = 0; i < headers.length; i += 2) {
            if (headers[i + 1] != null) {
                b.header(headers[i], headers[i + 1]);
            }
        }
        return client.send(b.build(), HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> placeOrder(final long account, final String key, final String body) throws Exception {
        return send("POST", "/v1/orders", body, "Authorization", token(account), "Idempotency-Key", key);
    }

    private static JsonNode json(final HttpResponse<String> resp) throws Exception {
        assertEquals("application/json", resp.headers().firstValue("Content-Type").orElse(""), resp.body());
        return JSON.readTree(resp.body());
    }

    private static void assertError(final HttpResponse<String> resp, final int status, final String code)
            throws Exception {
        assertEquals(status, resp.statusCode(), resp.body());
        final JsonNode body = json(resp);
        assertEquals(code, body.path("error").asText(), resp.body());
        assertTrue(body.has("message"), "every error has a message field: " + resp.body());
        assertEquals(2, body.size(), "an error is exactly {error, message}: " + resp.body());
    }

    // ---- plumbing routes ---------------------------------------------------------------------------------

    @Test
    void healthSymbolsMetricsAndUnknownRoutes() throws Exception {
        start(false, null, 10);
        final HttpResponse<String> health = send("GET", "/health", null);
        assertEquals(200, health.statusCode());
        assertEquals("{\"status\":\"ok\"}", health.body());
        assertEquals(200, send("GET", "/ready", null).statusCode());

        assertEquals("[{\"symbolId\":1,\"symbol\":\"BTC-USD\",\"baseAsset\":\"BTC\",\"quoteAsset\":\"USD\","
                        + "\"priceScale\":100,\"qtyScale\":100000000},{\"symbolId\":2,\"symbol\":\"ETH-USD\","
                        + "\"baseAsset\":\"ETH\",\"quoteAsset\":\"USD\",\"priceScale\":10000000000,\"qtyScale\":1}]",
                send("GET", "/v1/symbols", null).body());

        assertError(send("GET", "/v1/nope", null), 404, "NOT_FOUND");
        assertError(send("GET", "/", null), 404, "NOT_FOUND");
        assertError(send("POST", "/health", ""), 405, "METHOD_NOT_ALLOWED");
        assertError(send("DELETE", "/v1/symbols", null), 405, "METHOD_NOT_ALLOWED");
        assertError(send("PUT", "/v1/orders", "{}"), 405, "METHOD_NOT_ALLOWED");
        assertError(send("GET", "/v1/orders/5", null), 405, "METHOD_NOT_ALLOWED");

        final HttpResponse<String> metrics = send("GET", "/metrics", null);
        assertTrue(metrics.headers().firstValue("Content-Type").orElse("").startsWith("text/plain"));
        assertTrue(metrics.body().contains("vortex_gateway_http_requests_total{"), metrics.body());
        assertTrue(metrics.body().contains("status=\"404\""), metrics.body());
        assertTrue(metrics.body().endsWith("extra_metric 1\n"), metrics.body());
    }

    // ---- demo sessions -----------------------------------------------------------------------------------

    @Test
    void demoSessionIsNotFoundUnlessDemoModeIsOn() throws Exception {
        start(false, null, 10);
        assertError(send("POST", "/v1/demo/session", ""), 404, "NOT_FOUND");
        assertTrue(fundsLog.isEmpty());
    }

    @Test
    void demoSessionFundsANewAccountThroughTheFundsLogAndReturnsAWorkingToken() throws Exception {
        start(true, null, 10);
        final HttpResponse<String> resp = send("POST", "/v1/demo/session", "");
        assertEquals(200, resp.statusCode(), resp.body());
        final JsonNode session = json(resp);
        final long account = session.path("accountId").asLong();
        assertEquals(5_000_000_001L, account);
        assertTrue(session.path("expiresAt").asLong() > Instant.now().getEpochSecond());
        assertEquals("[{\"asset\":\"BTC\",\"available\":50,\"locked\":0},{\"asset\":\"USD\",\"available\":1000000,"
                + "\"locked\":0},{\"asset\":\"ETH\",\"available\":0,\"locked\":0}]", session.path("balances").toString());

        // deposits went to the log, one per asset, with ids a repeat could never double-credit
        assertEquals(2, fundsLog.size());
        final List<String> ids = new ArrayList<>(fundsLog.stream().map(FundsDepositMessage::eventId).toList());
        ids.sort(null);
        assertEquals(List.of("demo-5000000001-BTC", "demo-5000000001-USD"), ids);
        assertTrue(fundsLog.stream().allMatch(d -> d.accountId() == account));

        // the token is good for that account, on reads and on orders
        final String bearer = "Bearer " + session.path("token").asText();
        assertEquals(session.path("balances").toString(), send("GET", "/v1/balances", null, "Authorization", bearer).body());
        assertEquals(202, send("POST", "/v1/orders", BUY, "Authorization", bearer, "Idempotency-Key", "k").statusCode());
        assertEquals(account, orderLog.get(0).accountId());

        assertNotEquals(account, json(send("POST", "/v1/demo/session", "")).path("accountId").asLong());
        assertError(send("GET", "/v1/demo/session", null), 405, "METHOD_NOT_ALLOWED");
    }

    @Test
    void demoSessionIsRateLimitedPerClientAddress() throws Exception {
        start(true, null, 2);
        assertEquals(200, send("POST", "/v1/demo/session", "").statusCode());
        assertEquals(200, send("POST", "/v1/demo/session", "").statusCode());
        assertError(send("POST", "/v1/demo/session", ""), 429, "RATE_LIMIT_EXCEEDED");
        // X-Real-IP is not trusted unless configured, so it cannot be used to dodge the limit
        assertError(send("POST", "/v1/demo/session", "", "X-Real-IP", "203.0.113.9"), 429, "RATE_LIMIT_EXCEEDED");
        assertEquals(4, fundsLog.size(), "refused sessions publish nothing");
    }

    @Test
    void demoSessionAnswers503WhenTheFundsNeverArriveOrTheLogIsDown() throws Exception {
        start(true, null, 10);
        settlementRunning.set(false);
        final HttpResponse<String> timeout = send("POST", "/v1/demo/session", "");
        assertError(timeout, 503, "DEMO_FUNDING_TIMEOUT");
        assertFalse(timeout.body().contains("token"), "no token without funds");

        fundsLogDown.set(true);
        assertError(send("POST", "/v1/demo/session", ""), 503, "FUNDS_LOG_UNAVAILABLE");
    }

    /**
     * X-Real-IP names the client only when the connection comes from a trusted proxy. From the proxy, each
     * client address has its own limit; IPv6 clients share one per /64; a header that is not an address is
     * ignored.
     */
    @Test
    void xRealIpIsBelievedFromATrustedProxyOnlyAndIpv6ClientsAreCountedByTheirSlash64() throws Exception {
        trustedProxies = TrustedProxies.parse("127.0.0.0/8, ::1"); // this test's own connections
        start(true, null, 1);
        assertEquals(200, send("POST", "/v1/demo/session", "", "X-Real-IP", "203.0.113.9").statusCode());
        assertError(send("POST", "/v1/demo/session", "", "X-Real-IP", "203.0.113.9"), 429, "RATE_LIMIT_EXCEEDED");
        assertEquals(200, send("POST", "/v1/demo/session", "", "X-Real-IP", "203.0.113.10").statusCode(),
                "another client behind the same proxy has its own limit");

        assertEquals(200, send("POST", "/v1/demo/session", "", "X-Real-IP", "2001:db8:1:2::1").statusCode());
        assertError(send("POST", "/v1/demo/session", "", "X-Real-IP", "2001:db8:1:2:ffff:ffff:ffff:9"), 429,
                "RATE_LIMIT_EXCEEDED"); // a different address in the same /64: the same subscriber
        assertEquals(200, send("POST", "/v1/demo/session", "", "X-Real-IP", "2001:db8:1:3::1").statusCode());

        // Not an address: ignored, so the request is counted under the proxy's own address.
        assertEquals(200, send("POST", "/v1/demo/session", "", "X-Real-IP", "abc").statusCode());
        assertError(send("POST", "/v1/demo/session", "", "X-Real-IP", "localhost"), 429, "RATE_LIMIT_EXCEEDED");
        assertError(send("POST", "/v1/demo/session", ""), 429, "RATE_LIMIT_EXCEEDED");
    }

    @Test
    void xRealIpFromAPeerThatIsNotATrustedProxyIsIgnored() throws Exception {
        trustedProxies = TrustedProxies.parse("10.0.0.0/8"); // a proxy somewhere else, not this connection
        start(true, null, 1);
        assertEquals(200, send("POST", "/v1/demo/session", "", "X-Real-IP", "203.0.113.1").statusCode());
        // A direct client inventing a new address for every request gets nowhere.
        for (int i = 2; i < 6; i++) {
            assertError(send("POST", "/v1/demo/session", "", "X-Real-IP", "203.0.113." + i), 429,
                    "RATE_LIMIT_EXCEEDED");
        }
    }

    // ---- admin deposits ----------------------------------------------------------------------------------

    /**
     * An event id is applied once by the ledger, whatever it says the second time. Reusing one for a different
     * deposit used to be answered 202 while the ledger dropped it as a duplicate.
     */
    @Test
    void anEventIdReusedForADifferentDepositIsAnswered409AndNotPublished() throws Exception {
        start(false, ADMIN_TOKEN, 100);
        final String first = "{\"eventId\":\"dep-7\",\"accountId\":42,\"asset\":\"USD\",\"amount\":100}";
        assertEquals(202, send("POST", "/v1/admin/deposits", first, "X-Admin-Token", ADMIN_TOKEN).statusCode());

        for (final String different : List.of(
                "{\"eventId\":\"dep-7\",\"accountId\":42,\"asset\":\"USD\",\"amount\":101}",
                "{\"eventId\":\"dep-7\",\"accountId\":43,\"asset\":\"USD\",\"amount\":100}",
                "{\"eventId\":\"dep-7\",\"accountId\":42,\"asset\":\"BTC\",\"amount\":100}")) {
            assertError(send("POST", "/v1/admin/deposits", different, "X-Admin-Token", ADMIN_TOKEN), 409,
                    "EVENT_ID_REUSED");
        }
        assertEquals(1, fundsLog.size(), "the mismatching deposits were not published");
        assertEquals(100L, balances.getBalance(42L, "USD").available());
        assertEquals(0L, balances.getBalance(43L, "USD").available());

        // The very same deposit again is a retry: accepted, published again, applied once.
        assertEquals(202, send("POST", "/v1/admin/deposits", first, "X-Admin-Token", ADMIN_TOKEN).statusCode());
        assertEquals(2, fundsLog.size());
        assertEquals(100L, balances.getBalance(42L, "USD").available());

        // A deposit whose publish failed keeps its event id for the retry, and only for the same contents.
        fundsLogDown.set(true);
        final String failed = "{\"eventId\":\"dep-8\",\"accountId\":42,\"asset\":\"USD\",\"amount\":5}";
        assertError(send("POST", "/v1/admin/deposits", failed, "X-Admin-Token", ADMIN_TOKEN), 503, "FUNDS_LOG_UNAVAILABLE");
        fundsLogDown.set(false);
        assertError(send("POST", "/v1/admin/deposits", failed.replace(":5}", ":6}"), "X-Admin-Token", ADMIN_TOKEN),
                409, "EVENT_ID_REUSED");
        assertEquals(202, send("POST", "/v1/admin/deposits", failed, "X-Admin-Token", ADMIN_TOKEN).statusCode());
        assertEquals(105L, balances.getBalance(42L, "USD").available());
    }

    @Test
    void aDepositAboveTheConfiguredMaximumIsRefused() throws Exception {
        start(false, ADMIN_TOKEN, 100);
        assertError(send("POST", "/v1/admin/deposits",
                "{\"eventId\":\"big-1\",\"accountId\":42,\"asset\":\"USD\",\"amount\":1000000000000001}",
                "X-Admin-Token", ADMIN_TOKEN), 400, "AMOUNT_TOO_LARGE");
        assertTrue(fundsLog.isEmpty());
        assertEquals(202, send("POST", "/v1/admin/deposits",
                "{\"eventId\":\"big-1\",\"accountId\":42,\"asset\":\"USD\",\"amount\":1000000000000000}",
                "X-Admin-Token", ADMIN_TOKEN).statusCode(), "exactly the maximum is accepted, and the id was not burned");
        assertEquals(1_000_000_000_000_000L, balances.getBalance(42L, "USD").available());
    }

    /** An order beyond the amount bounds is a 422 with its own code, and nothing is published. */
    @Test
    void anOrderBeyondTheAmountBoundsIsRefused() throws Exception {
        start(false, null, 10);
        balances.creditAvailableOnce("d-bound", 7L, "USD", 1_000_000L);
        final HttpResponse<String> tooLarge = placeOrder(7L, "bound-1",
                BUY.replace("\"price\":100", "\"price\":2000000000").replace("\"quantity\":5", "\"quantity\":1000000000"));
        assertError(tooLarge, 422, "AMOUNT_TOO_LARGE");
        assertTrue(orderLog.isEmpty());
    }

    @Test
    void adminDepositsAreNotFoundUnlessATokenIsConfigured() throws Exception {
        start(true, null, 10);
        assertError(send("POST", "/v1/admin/deposits", "{}", "X-Admin-Token", ADMIN_TOKEN), 404, "NOT_FOUND");
    }

    @Test
    void adminDepositNeedsTheTokenAndPublishesTheCommand() throws Exception {
        start(false, ADMIN_TOKEN, 100);
        final String body = "{\"eventId\":\"dep-1\",\"accountId\":42,\"asset\":\"USD\",\"amount\":100}";
        assertError(send("POST", "/v1/admin/deposits", body), 401, "UNAUTHORIZED");
        final HttpResponse<String> wrong = send("POST", "/v1/admin/deposits", body, "X-Admin-Token", "wrong-token-000000000");
        assertError(wrong, 401, "UNAUTHORIZED");
        assertFalse(wrong.body().contains("wrong-token"), "a presented secret is never echoed");
        assertError(send("POST", "/v1/admin/deposits", body, "X-Admin-Token", ADMIN_TOKEN + "x"), 401, "UNAUTHORIZED");
        assertTrue(fundsLog.isEmpty());

        final HttpResponse<String> ok = send("POST", "/v1/admin/deposits", body, "X-Admin-Token", ADMIN_TOKEN);
        assertEquals(202, ok.statusCode(), ok.body());
        assertEquals("{\"eventId\":\"dep-1\",\"status\":\"ACCEPTED\"}", ok.body());
        assertEquals(1, fundsLog.size());
        assertEquals(new FundsDepositMessage("dep-1", 42L, "USD", 100L, fundsLog.get(0).timestampNanos()), fundsLog.get(0));
        assertEquals(100L, balances.getBalance(42L, "USD").available());

        for (final String bad : List.of(
                "{\"accountId\":42,\"asset\":\"USD\",\"amount\":100}",
                "{\"eventId\":\"\",\"accountId\":42,\"asset\":\"USD\",\"amount\":100}",
                "{\"eventId\":\"" + "x".repeat(129) + "\",\"accountId\":42,\"asset\":\"USD\",\"amount\":100}",
                // M1 (third review): ids that could collide with engine events, ledger keys or demo deposits
                "{\"eventId\":\"" + "x".repeat(97) + "\",\"accountId\":42,\"asset\":\"USD\",\"amount\":100}",
                "{\"eventId\":\"sym-1-trade-5\",\"accountId\":42,\"asset\":\"USD\",\"amount\":100}",
                "{\"eventId\":\"sym-1-hold-99999999999999\",\"accountId\":42,\"asset\":\"USD\",\"amount\":100}",
                "{\"eventId\":\"deposit:dep-1\",\"accountId\":42,\"asset\":\"USD\",\"amount\":100}",
                "{\"eventId\":\"demo-42-USD\",\"accountId\":42,\"asset\":\"USD\",\"amount\":100}",
                "{\"eventId\":\"has space\",\"accountId\":42,\"asset\":\"USD\",\"amount\":100}",
                "{\"eventId\":\"semi;colon\",\"accountId\":42,\"asset\":\"USD\",\"amount\":100}",
                "{\"eventId\":\"e\",\"accountId\":0,\"asset\":\"USD\",\"amount\":100}",
                "{\"eventId\":\"e\",\"accountId\":\"42\",\"asset\":\"USD\",\"amount\":100}",
                "{\"eventId\":\"e\",\"accountId\":42,\"asset\":\"USD\",\"amount\":0}",
                "{\"eventId\":\"e\",\"accountId\":42,\"asset\":\"USD\",\"amount\":1.5}",
                "{\"eventId\":\"e\",\"accountId\":42,\"asset\":7,\"amount\":1}",
                "[]", "")) {
            assertError(send("POST", "/v1/admin/deposits", bad, "X-Admin-Token", ADMIN_TOKEN), 400, "BAD_REQUEST");
        }
        assertError(send("POST", "/v1/admin/deposits",
                "{\"eventId\":\"e\",\"accountId\":42,\"asset\":\"DOGE\",\"amount\":1}", "X-Admin-Token", ADMIN_TOKEN),
                400, "UNKNOWN_ASSET");
        assertEquals(1, fundsLog.size(), "nothing invalid was published");

        fundsLogDown.set(true);
        assertError(send("POST", "/v1/admin/deposits", body, "X-Admin-Token", ADMIN_TOKEN), 503, "FUNDS_LOG_UNAVAILABLE");
    }

    @Test
    void adminTokenGuessingIsRateLimited() throws Exception {
        start(false, ADMIN_TOKEN, 3);
        for (int i = 0; i < 3; i++) {
            assertError(send("POST", "/v1/admin/deposits", "{}", "X-Admin-Token", "guess-" + i), 401, "UNAUTHORIZED");
        }
        assertError(send("POST", "/v1/admin/deposits", "{}", "X-Admin-Token", ADMIN_TOKEN), 429, "RATE_LIMIT_EXCEEDED");
    }

    // ---- balances ----------------------------------------------------------------------------------------

    @Test
    void balancesNeedATokenAndListEveryAssetOfTheCatalog() throws Exception {
        start(false, null, 10);
        assertError(send("GET", "/v1/balances", null), 401, "UNAUTHORIZED");
        assertError(send("GET", "/v1/balances", null, "Authorization", "Bearer not.a.token"), 401, "UNAUTHORIZED");
        final String expired = "Bearer " + jwt.issueToken(7L, Instant.now().minusSeconds(5));
        assertError(send("GET", "/v1/balances", null, "Authorization", expired), 401, "UNAUTHORIZED");

        balances.creditAvailableOnce("d1", 7L, "USD", 10_000L);
        assertEquals(202, placeOrder(7L, "k1", BUY).statusCode());
        assertEquals("[{\"asset\":\"BTC\",\"available\":0,\"locked\":0},{\"asset\":\"USD\",\"available\":9500,"
                        + "\"locked\":500},{\"asset\":\"ETH\",\"available\":0,\"locked\":0}]",
                send("GET", "/v1/balances", null, "Authorization", token(7L)).body());
        assertEquals("[{\"asset\":\"BTC\",\"available\":0,\"locked\":0},{\"asset\":\"USD\",\"available\":0,"
                        + "\"locked\":0},{\"asset\":\"ETH\",\"available\":0,\"locked\":0}]",
                send("GET", "/v1/balances", null, "Authorization", token(8L)).body(), "another account sees its own");
    }

    // ---- orders ------------------------------------------------------------------------------------------

    @Test
    void placeOrderAcceptsAssignsAnIdAndReplaysForTheSameKey() throws Exception {
        start(false, null, 10);
        balances.creditAvailableOnce("d1", 7L, "USD", 10_000L);
        final HttpResponse<String> first = placeOrder(7L, "key-1", BUY);
        assertEquals(202, first.statusCode(), first.body());
        assertEquals("{\"orderId\":1001,\"status\":\"ACCEPTED\"}", first.body());

        final HttpResponse<String> again = placeOrder(7L, "key-1", BUY);
        assertEquals(202, again.statusCode());
        assertEquals(first.body(), again.body(), "same key: the identical response, the same order id");
        assertEquals(1, orderLog.size(), "and the order was logged once");
        assertEquals(500L, balances.getBalance(7L, "USD").locked(), "and funds were held once");

        final OrderCommandMessage cmd = orderLog.get(0);
        assertEquals("BTC-USD", cmd.symbol());
        assertEquals(1, cmd.symbolId());
        assertEquals(7L, cmd.accountId());
        assertEquals(1001L, cmd.orderId());

        // a different symbol from the body
        balances.creditAvailableOnce("d2", 7L, "ETH", 10L);
        final HttpResponse<String> eth = placeOrder(7L, "key-2", BUY.replace("BTC-USD", "ETH-USD").replace("BUY", "SELL"));
        assertEquals(202, eth.statusCode(), eth.body());
        assertEquals(2, orderLog.get(1).symbolId());
    }

    @Test
    void placeOrderValidationAndErrorMapping() throws Exception {
        start(false, null, 10);
        balances.creditAvailableOnce("d1", 7L, "USD", 100L);

        assertError(placeOrder(7L, "k" + keys++, BUY.replace("BTC-USD", "DOGE-USD")), 400, "UNKNOWN_SYMBOL");
        assertError(placeOrder(7L, "k" + keys++, BUY.replace("\"symbol\":\"BTC-USD\",", "")), 400, "BAD_REQUEST");
        assertError(placeOrder(7L, "k" + keys++, BUY.replace("\"BTC-USD\"", "1")), 400, "BAD_REQUEST");
        assertError(placeOrder(7L, "k" + keys++, BUY.replace("\"BUY\"", "\"HOLD\"")), 400, "BAD_REQUEST");
        assertError(placeOrder(7L, "k" + keys++, BUY.replace("\"quantity\":5", "\"quantity\":0")), 400, "BAD_REQUEST");
        assertError(placeOrder(7L, "k" + keys++, BUY.replace("\"price\":100", "\"price\":1.5")), 400, "BAD_REQUEST");
        assertError(placeOrder(7L, "k" + keys++, "not json"), 400, "BAD_REQUEST");
        assertError(placeOrder(7L, "k" + keys++, BUY + BUY), 400, "BAD_REQUEST");
        assertError(placeOrder(7L, "k" + keys++, "{\"pad\":\"" + "x".repeat(20_000) + "\"}"), 413, "PAYLOAD_TOO_LARGE");

        assertError(send("POST", "/v1/orders", BUY, "Idempotency-Key", "k"), 401, "UNAUTHORIZED");
        // an anonymous caller is refused before the body is even looked at
        assertError(send("POST", "/v1/orders", "{}", "Idempotency-Key", "k"), 401, "UNAUTHORIZED");
        assertError(send("POST", "/v1/orders", "not json"), 401, "UNAUTHORIZED");
        assertError(send("DELETE", "/v1/orders/abc", null, "Idempotency-Key", "k"), 401, "UNAUTHORIZED");
        assertError(send("POST", "/v1/orders", BUY, "Authorization", token(7L)), 400, "MISSING_IDEMPOTENCY_KEY");
        assertError(placeOrder(7L, "k".repeat(129), BUY), 400, "IDEMPOTENCY_KEY_TOO_LONG");

        // 500 needed, 100 available: the risk reason is the error code
        final HttpResponse<String> broke = placeOrder(7L, "k-broke", BUY);
        assertError(broke, 422, "INSUFFICIENT_FUNDS");
        assertEquals(broke.body(), placeOrder(7L, "k-broke", BUY).body(), "a rejection is replayed for its key");
        assertTrue(orderLog.isEmpty(), "nothing refused reached the order log");

        balances.creditAvailableOnce("d2", 7L, "USD", 10_000L);
        orderLogDown.set(true);
        assertError(placeOrder(7L, "k-503", BUY), 503, "ORDER_LOG_UNAVAILABLE");
        orderLogDown.set(false);
        final HttpResponse<String> retried = placeOrder(7L, "k-503", BUY);
        assertEquals(202, retried.statusCode(), "the same key finishes the same order once the log is back");
        assertEquals(1, orderLog.size());
        assertEquals(500L, balances.getBalance(7L, "USD").locked(), "held once across the failed and the retried try");
    }

    @Test
    void neitherATokenNorARequestBodyIsEverEchoed() throws Exception {
        start(false, null, 10);
        final String forged = token(7L) + "forged";
        final HttpResponse<String> unauth = send("POST", "/v1/orders", BUY, "Authorization", forged, "Idempotency-Key", "k");
        assertError(unauth, 401, "UNAUTHORIZED");
        assertFalse(unauth.body().contains(forged.substring(7, 40)), unauth.body());
        final HttpResponse<String> bad = placeOrder(7L, "k2", "{\"symbol\":\"BTC-USD\",\"side\":\"s3cr3t-marker\"}");
        assertError(bad, 400, "BAD_REQUEST");
        assertFalse(bad.body().contains("s3cr3t-marker"), bad.body());
    }

    @Test
    void cancelTakesTheSymbolFromTheQuery() throws Exception {
        start(false, null, 10);
        balances.creditAvailableOnce("d1", 7L, "USD", 10_000L);
        placeOrder(7L, "k1", BUY);
        final String auth = token(7L);

        final HttpResponse<String> ok = send("DELETE", "/v1/orders/1001?symbol=BTC-USD", null,
                "Authorization", auth, "Idempotency-Key", "c1");
        assertEquals(202, ok.statusCode(), ok.body());
        assertEquals("{\"orderId\":1001,\"status\":\"CANCEL_ACCEPTED\"}", ok.body());
        final OrderCommandMessage cancel = orderLog.get(1);
        assertEquals("CANCEL_ORDER", cancel.commandType());
        assertEquals(1001L, cancel.orderId());
        assertEquals(7L, cancel.accountId());
        assertEquals("BTC-USD", cancel.symbol());

        assertEquals(ok.body(), send("DELETE", "/v1/orders/1001?symbol=BTC-USD", null,
                "Authorization", auth, "Idempotency-Key", "c1").body());
        assertEquals(2, orderLog.size(), "a repeated cancel with the same key is not logged twice");

        send("DELETE", "/v1/orders/1001?symbol=ETH-USD", null, "Authorization", auth, "Idempotency-Key", "c2");
        assertEquals(2, orderLog.get(2).symbolId());

        assertError(send("DELETE", "/v1/orders/1001?symbol=DOGE-USD", null,
                "Authorization", auth, "Idempotency-Key", "c3"), 400, "UNKNOWN_SYMBOL");
        // two symbols are configured, so the symbol cannot be guessed
        assertError(send("DELETE", "/v1/orders/1001", null, "Authorization", auth, "Idempotency-Key", "c4"),
                400, "BAD_REQUEST");
        assertError(send("DELETE", "/v1/orders/abc?symbol=BTC-USD", null,
                "Authorization", auth, "Idempotency-Key", "c5"), 400, "BAD_REQUEST");
        assertError(send("DELETE", "/v1/orders/0?symbol=BTC-USD", null,
                "Authorization", auth, "Idempotency-Key", "c6"), 400, "BAD_REQUEST");
        assertError(send("DELETE", "/v1/orders/1001?symbol=BTC-USD", null, "Idempotency-Key", "c7"),
                401, "UNAUTHORIZED");
        assertEquals(3, orderLog.size());
    }

    @Test
    void recentOrdersShowOnlyTheCallersOwnNewestFirst() throws Exception {
        start(false, null, 10);
        assertError(send("GET", "/v1/orders", null), 401, "UNAUTHORIZED");
        assertEquals("[]", send("GET", "/v1/orders", null, "Authorization", token(7L)).body());

        projection.apply(new OrderLifecycleMessage("e1", 1001, 7L, 1, "BUY", "ACCEPTED", "NONE", 100, 5, 0, 5, 0, 10));
        projection.apply(new OrderLifecycleMessage("e2", 1002, 8L, 1, "SELL", "ACCEPTED", "NONE", 100, 5, 0, 5, 0, 11));
        projection.apply(new OrderLifecycleMessage("e3", 1003, 7L, 2, "SELL", "FILLED", "NONE", 90, 2, 2, 0, 0, 4));
        // account 8 tries to cancel account 7's order: the engine's rejection names 8 next to order 1001
        projection.apply(new OrderLifecycleMessage("e4", 1001, 8L, 1, "", "REJECTED", "ORDER_NOT_FOUND", 0, 0, 0, 0, 0, 12));

        assertEquals("[{\"orderId\":1003,\"symbol\":\"ETH-USD\",\"side\":\"SELL\",\"status\":\"FILLED\","
                        + "\"rejectReason\":\"NONE\",\"price\":90,\"originalQty\":2,\"filledQty\":2,\"remainingQty\":0,"
                        + "\"sequence\":4},{\"orderId\":1001,\"symbol\":\"BTC-USD\",\"side\":\"BUY\",\"status\":\"ACCEPTED\","
                        + "\"rejectReason\":\"NONE\",\"price\":100,\"originalQty\":5,\"filledQty\":0,\"remainingQty\":5,"
                        + "\"sequence\":10}]",
                send("GET", "/v1/orders?limit=50", null, "Authorization", token(7L)).body());

        final String theirs = send("GET", "/v1/orders", null, "Authorization", token(8L)).body();
        assertTrue(theirs.startsWith("[{\"orderId\":1002,"), theirs);
        assertFalse(theirs.contains("1001"), "another account's order id must not appear: " + theirs);

        assertTrue(send("GET", "/v1/orders?limit=1", null, "Authorization", token(7L)).body().startsWith("[{\"orderId\":1003"));
        assertEquals(1, json(send("GET", "/v1/orders?limit=1", null, "Authorization", token(7L))).size());
        assertError(send("GET", "/v1/orders?limit=0", null, "Authorization", token(7L)), 400, "BAD_REQUEST");
        assertError(send("GET", "/v1/orders?limit=many", null, "Authorization", token(7L)), 400, "BAD_REQUEST");
    }
}
