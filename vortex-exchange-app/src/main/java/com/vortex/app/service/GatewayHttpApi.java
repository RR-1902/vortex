package com.vortex.app.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.vortex.app.http.OrderHttp;
import com.vortex.app.http.OrderHttp.Reply;
import com.vortex.app.http.OrderHttp.RequestRejected;
import com.vortex.contracts.FundsDepositMessage;
import com.vortex.contracts.OrderCommandMessage;
import com.vortex.contracts.SymbolCatalog;
import com.vortex.contracts.SymbolConfig;
import com.vortex.gateway.ApiGatewayPipeline;
import com.vortex.gateway.JwtVerifier;
import com.vortex.gateway.RateLimiter;
import com.vortex.gateway.StrictJson;
import com.vortex.risk.BalanceHoldStore;

import java.io.IOException;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import java.util.regex.Pattern;

/**
 * The gateway's public HTTP API. JSON everywhere; prices, quantities and balances are fixed-point integers;
 * every non-2xx answer is {@code {"error":"CODE","message":"..."}}.
 *
 * <pre>
 * GET    /health                     200 {"status":"ok"}
 * GET    /ready                      200 once Redis answers and the order view follows Kafka
 * GET    /metrics                    Prometheus text
 * GET    /v1/symbols                 [{"symbolId","symbol","baseAsset","quoteAsset","priceScale","qtyScale"}]
 * POST   /v1/demo/session            demo mode only (else 404): a new funded account and a token for it
 * POST   /v1/admin/deposits          only when an admin token is configured (else 404); header X-Admin-Token
 * GET    /v1/balances                Bearer; [{"asset","available","locked"}] for every asset in the catalog
 * POST   /v1/orders                  Bearer + Idempotency-Key; 202 {"orderId":N,"status":"ACCEPTED"}
 * DELETE /v1/orders/{orderId}?symbol=S   Bearer + Idempotency-Key; 202 {"orderId":N,"status":"CANCEL_ACCEPTED"}
 * GET    /v1/orders?limit=50         Bearer; the caller's recent orders, newest first ({@link OrderProjection})
 * </pre>
 *
 * Order requests go through {@link ApiGatewayPipeline} exactly as in the single-node server; the HTTP parsing,
 * validation and error mapping are {@link OrderHttp}. Deposits (demo or admin) are only <em>published</em> to
 * the funds log here; the settlement service makes them real. A bearer token, an admin token or a request
 * body is never written to a log or echoed in an answer.
 *
 * <p>Plain HTTP, no CORS headers: it is meant to sit behind a TLS-terminating reverse proxy on the same origin
 * as the web client.
 */
public final class GatewayHttpApi implements AutoCloseable {
    private static final Logger LOG = System.getLogger(GatewayHttpApi.class.getName());
    private static final Pattern IP_FORMAT = Pattern.compile("[0-9A-Fa-f:.]{2,45}");
    private static final int DEFAULT_ORDER_LIMIT = 50;
    private static final long FUNDING_POLL_MILLIS = 20L;

    /**
     * @param demoFunds          asset to amount credited to each demo account (demo mode needs at least one)
     * @param adminToken         secret for {@code X-Admin-Token}; {@code null} switches the admin endpoint off
     * @param trustForwardedFor  take the client address from {@code X-Real-IP} (set by the reverse proxy).
     *                           Only when every request really comes through that proxy: a direct client
     *                           could otherwise pick its own address and dodge the per-address limit.
     * @param maxOrdersPerQuery  upper bound for {@code GET /v1/orders?limit=}
     */
    public record Settings(String host, int port, boolean demoMode, Map<String, Long> demoFunds,
                           Duration demoTokenTtl, Duration demoFundingTimeout, String adminToken,
                           boolean trustForwardedFor, int maxOrdersPerQuery) {
        public Settings {
            demoFunds = Map.copyOf(demoFunds);
            if (demoMode && demoFunds.isEmpty()) {
                throw new IllegalArgumentException("demo mode needs demo funds");
            }
            if (adminToken != null && adminToken.length() < 16) {
                throw new IllegalArgumentException("the admin token must be at least 16 characters");
            }
        }

        @Override
        public String toString() {
            return "Settings[host=" + host + ", port=" + port + ", demoMode=" + demoMode + ", adminEndpoint="
                    + (adminToken != null) + "]";
        }
    }

    static {
        OpsServer.enableNoDelay();
    }

    private final Settings settings;
    private final SymbolCatalog catalog;
    private final JwtVerifier jwt;
    private final ApiGatewayPipeline pipeline;
    private final BalanceHoldStore balances;
    private final OrderProjection orders;
    private final FundsCommandPublisher.Sink deposits;
    private final LongSupplier demoAccountIds;
    private final RateLimiter demoLimiter;
    private final RateLimiter readLimiter;
    private final BooleanSupplier healthy;
    private final BooleanSupplier ready;
    private final Supplier<String> extraMetrics;
    private final byte[] adminTokenDigest;
    private final String symbolsJson;
    private final HttpServer server;
    private final Map<String, LongAdder> requestCounts = new ConcurrentHashMap<>();
    private final LongAdder demoSessions = new LongAdder();
    private final LongAdder depositsPublished = new LongAdder();

    /**
     * @param demoAccountIds  a fresh account id per call, unique across gateways and restarts
     * @param demoLimiter     limits demo sessions (and admin attempts) per client address
     * @param readLimiter     limits the read endpoints per account (orders are limited inside the pipeline)
     * @param extraMetrics    more Prometheus text appended to {@code /metrics}
     */
    public GatewayHttpApi(final Settings settings, final SymbolCatalog catalog, final JwtVerifier jwt,
                          final ApiGatewayPipeline pipeline, final BalanceHoldStore balances,
                          final OrderProjection orders, final FundsCommandPublisher.Sink deposits,
                          final LongSupplier demoAccountIds, final RateLimiter demoLimiter,
                          final RateLimiter readLimiter, final BooleanSupplier healthy, final BooleanSupplier ready,
                          final Supplier<String> extraMetrics) throws IOException {
        this.settings = Objects.requireNonNull(settings);
        this.catalog = Objects.requireNonNull(catalog);
        this.jwt = Objects.requireNonNull(jwt);
        this.pipeline = Objects.requireNonNull(pipeline);
        this.balances = Objects.requireNonNull(balances);
        this.orders = Objects.requireNonNull(orders);
        this.deposits = Objects.requireNonNull(deposits);
        this.demoAccountIds = Objects.requireNonNull(demoAccountIds);
        this.demoLimiter = Objects.requireNonNull(demoLimiter);
        this.readLimiter = Objects.requireNonNull(readLimiter);
        this.healthy = Objects.requireNonNull(healthy);
        this.ready = Objects.requireNonNull(ready);
        this.extraMetrics = Objects.requireNonNull(extraMetrics);
        this.adminTokenDigest = settings.adminToken() == null ? null : sha256(settings.adminToken());
        this.symbolsJson = symbolsJson(catalog);
        this.server = HttpServer.create(new InetSocketAddress(settings.host(), settings.port()), 0);
        this.server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        this.server.createContext("/", this::handle);
    }

    public void start() {
        server.start();
    }

    public int port() {
        return server.getAddress().getPort();
    }

    private void handle(final HttpExchange ex) throws IOException {
        final String[] route = {"other"};
        Reply reply;
        try {
            reply = route(ex, route);
        } catch (final RequestRejected e) {
            reply = e.reply();
        } catch (final RuntimeException e) {
            // The request line and headers are deliberately not logged: they can carry a token.
            LOG.log(Level.ERROR, "unexpected failure handling " + route[0], e);
            reply = OrderHttp.error(500, "INTERNAL_ERROR", "unexpected failure");
        }
        requestCounts.computeIfAbsent(route[0] + "|" + reply.status(), k -> new LongAdder()).increment();
        OrderHttp.send(ex, reply);
    }

    private Reply route(final HttpExchange ex, final String[] route) throws IOException, RequestRejected {
        final String path = ex.getRequestURI().getPath();
        final String method = ex.getRequestMethod();
        switch (path) {
            case "/health" -> {
                route[0] = "/health";
                requireMethod(method, "GET");
                return healthy.getAsBoolean() ? OrderHttp.json(200, "{\"status\":\"ok\"}")
                        : OrderHttp.json(503, "{\"status\":\"failed\"}");
            }
            case "/ready" -> {
                route[0] = "/ready";
                requireMethod(method, "GET");
                return healthy.getAsBoolean() && ready.getAsBoolean() ? OrderHttp.json(200, "{\"status\":\"ready\"}")
                        : OrderHttp.json(503, "{\"status\":\"not_ready\"}");
            }
            case "/metrics" -> {
                route[0] = "/metrics";
                requireMethod(method, "GET");
                return new Reply(200, "text/plain; version=0.0.4", metrics());
            }
            case "/v1/symbols" -> {
                route[0] = "/v1/symbols";
                requireMethod(method, "GET");
                return OrderHttp.json(200, symbolsJson);
            }
            case "/v1/demo/session" -> {
                route[0] = "/v1/demo/session";
                return demoSession(ex, method);
            }
            case "/v1/admin/deposits" -> {
                route[0] = "/v1/admin/deposits";
                return adminDeposit(ex, method);
            }
            case "/v1/balances" -> {
                route[0] = "/v1/balances";
                requireMethod(method, "GET");
                return OrderHttp.json(200, balancesJson(authenticateRead(ex)));
            }
            case "/v1/orders" -> {
                if ("GET".equals(method)) {
                    route[0] = "GET /v1/orders";
                    return listOrders(ex);
                }
                route[0] = "POST /v1/orders";
                requireMethod(method, "POST");
                return submitOrder(ex);
            }
            default -> {
                if (path.startsWith("/v1/orders/")) {
                    route[0] = "DELETE /v1/orders/{orderId}";
                    requireMethod(method, "DELETE");
                    return cancelOrder(ex, path.substring("/v1/orders/".length()));
                }
                return OrderHttp.error(404, "NOT_FOUND", "no such resource");
            }
        }
    }

    private static void requireMethod(final String actual, final String wanted) throws RequestRejected {
        if (!wanted.equals(actual)) {
            throw new RequestRejected(405, "METHOD_NOT_ALLOWED", "use " + wanted);
        }
    }

    // ---- orders ------------------------------------------------------------------------------------------

    private Reply submitOrder(final HttpExchange ex) throws IOException, RequestRejected {
        requireToken(ex);
        final String idemKey = ex.getRequestHeaders().getFirst("Idempotency-Key");
        final OrderCommandMessage cmd = OrderHttp.parseNewOrder(OrderHttp.readBody(ex), idemKey,
                name -> name == null ? null : catalog.byName(name));
        return OrderHttp.fromPipeline(pipeline.submitOrder(ex.getRequestHeaders().getFirst("Authorization"), idemKey,
                cmd, OrderHttp.marketBuyCap(cmd), Instant.now()), "ACCEPTED");
    }

    private Reply cancelOrder(final HttpExchange ex, final String idSegment) throws RequestRejected {
        requireToken(ex);
        final long orderId = OrderHttp.parseOrderId(idSegment);
        final String symbolName = queryParam(ex, "symbol");
        final SymbolConfig symbol;
        if (symbolName == null) {
            if (catalog.all().size() != 1) {
                throw OrderHttp.badRequest("missing query parameter symbol");
            }
            symbol = catalog.all().get(0);
        } else {
            symbol = catalog.byName(symbolName);
            if (symbol == null) {
                throw new RequestRejected(400, "UNKNOWN_SYMBOL", "no such symbol");
            }
        }
        final String idemKey = ex.getRequestHeaders().getFirst("Idempotency-Key");
        return OrderHttp.fromPipeline(pipeline.submitOrder(ex.getRequestHeaders().getFirst("Authorization"), idemKey,
                OrderHttp.cancelCommand(orderId, idemKey, symbol), 0L, Instant.now()), "CANCEL_ACCEPTED");
    }

    private Reply listOrders(final HttpExchange ex) throws RequestRejected {
        final long accountId = authenticateRead(ex);
        int limit = DEFAULT_ORDER_LIMIT;
        final String raw = queryParam(ex, "limit");
        if (raw != null) {
            try {
                limit = Integer.parseInt(raw);
            } catch (final NumberFormatException e) {
                throw OrderHttp.badRequest("limit must be an integer");
            }
            if (limit < 1) {
                throw OrderHttp.badRequest("limit must be >= 1");
            }
        }
        final List<OrderProjection.OrderView> views =
                orders.recent(accountId, Math.min(limit, settings.maxOrdersPerQuery()));
        final StringBuilder sb = new StringBuilder(64 + views.size() * 200).append('[');
        for (int i = 0; i < views.size(); i++) {
            final OrderProjection.OrderView o = views.get(i);
            sb.append(i > 0 ? "," : "")
                    .append("{\"orderId\":").append(o.orderId())
                    .append(",\"symbol\":").append(StrictJson.quote(o.symbol()))
                    .append(",\"side\":").append(StrictJson.quote(o.side()))
                    .append(",\"status\":").append(StrictJson.quote(o.status()))
                    .append(",\"rejectReason\":").append(StrictJson.quote(o.rejectReason()))
                    .append(",\"price\":").append(o.price())
                    .append(",\"originalQty\":").append(o.originalQty())
                    .append(",\"filledQty\":").append(o.filledQty())
                    .append(",\"remainingQty\":").append(o.remainingQty())
                    .append(",\"sequence\":").append(o.sequence()).append('}');
        }
        return OrderHttp.json(200, sb.append(']').toString());
    }

    /**
     * Refuses a request without a valid token before its body is read or validated, so an anonymous caller
     * learns nothing from validation messages. The pipeline verifies the token again and applies the
     * per-account rate limit.
     */
    private void requireToken(final HttpExchange ex) throws RequestRejected {
        if (jwt.verify(ex.getRequestHeaders().getFirst("Authorization"), Instant.now()).isEmpty()) {
            throw new RequestRejected(401, "UNAUTHORIZED", "a valid, unexpired bearer token is required");
        }
    }

    // ---- reads -------------------------------------------------------------------------------------------

    /** Verifies the bearer token and the per-account read limit; returns the account id. */
    private long authenticateRead(final HttpExchange ex) throws RequestRejected {
        final Instant now = Instant.now();
        final var principal = jwt.verify(ex.getRequestHeaders().getFirst("Authorization"), now);
        if (principal.isEmpty()) {
            throw new RequestRejected(401, "UNAUTHORIZED", "a valid, unexpired bearer token is required");
        }
        final long accountId = principal.get().accountId();
        limit(readLimiter, "read:" + accountId, now);
        return accountId;
    }

    private static void limit(final RateLimiter limiter, final String key, final Instant now) throws RequestRejected {
        final boolean allowed;
        try {
            allowed = limiter.allow(key, now.toEpochMilli()).allowed();
        } catch (final RuntimeException e) {
            throw new RequestRejected(503, "GATEWAY_STATE_UNAVAILABLE", "the rate limit store is unreachable; retry");
        }
        if (!allowed) {
            throw new RequestRejected(429, "RATE_LIMIT_EXCEEDED", "too many requests; slow down and try again");
        }
    }

    private String balancesJson(final long accountId) throws RequestRejected {
        final StringBuilder sb = new StringBuilder(128).append('[');
        boolean first = true;
        for (final String asset : catalog.assets()) {
            final BalanceHoldStore.Balance b;
            try {
                b = balances.getBalance(accountId, asset);
            } catch (final RuntimeException e) {
                throw new RequestRejected(503, "RISK_STORE_UNAVAILABLE", "balances cannot be read right now; retry");
            }
            sb.append(first ? "" : ",").append("{\"asset\":").append(StrictJson.quote(asset))
                    .append(",\"available\":").append(b.available())
                    .append(",\"locked\":").append(b.locked()).append('}');
            first = false;
        }
        return sb.append(']').toString();
    }

    // ---- funds -------------------------------------------------------------------------------------------

    private Reply demoSession(final HttpExchange ex, final String method) throws RequestRejected {
        if (!settings.demoMode()) {
            return OrderHttp.error(404, "NOT_FOUND", "no such resource");
        }
        requireMethod(method, "POST");
        final Instant now = Instant.now();
        limit(demoLimiter, "demo:" + clientAddress(ex), now);

        final long accountId;
        try {
            accountId = demoAccountIds.getAsLong();
        } catch (final RuntimeException e) {
            throw new RequestRejected(503, "GATEWAY_STATE_UNAVAILABLE", "could not allocate an account id; retry");
        }
        try {
            for (final Map.Entry<String, Long> e : settings.demoFunds().entrySet()) {
                // Deterministic ids: a repeated publish of the same account's funding can never credit twice.
                deposits.publish(new FundsDepositMessage("demo-" + accountId + "-" + e.getKey(), accountId,
                        e.getKey(), e.getValue(), System.nanoTime()));
                depositsPublished.increment();
            }
        } catch (final RuntimeException e) {
            LOG.log(Level.WARNING, "demo funding for account " + accountId + " could not be logged", e);
            throw new RequestRejected(503, "FUNDS_LOG_UNAVAILABLE", "the funds log could not be reached; try again");
        }
        if (!awaitFunding(accountId)) {
            throw new RequestRejected(503, "DEMO_FUNDING_TIMEOUT", "the deposit was logged but has not reached the "
                    + "risk store within " + settings.demoFundingTimeout().toMillis() + " ms; is the settlement "
                    + "service running? Try again");
        }
        final Instant expiresAt = now.plus(settings.demoTokenTtl());
        demoSessions.increment();
        return OrderHttp.json(200, "{\"accountId\":" + accountId
                + ",\"token\":" + StrictJson.quote(jwt.issueToken(accountId, expiresAt))
                + ",\"expiresAt\":" + expiresAt.getEpochSecond()
                + ",\"balances\":" + balancesJson(accountId) + "}");
    }

    /** Polls the risk store until the settlement service has credited every demo deposit, or the timeout. */
    private boolean awaitFunding(final long accountId) {
        final long deadline = System.nanoTime() + settings.demoFundingTimeout().toNanos();
        while (true) {
            boolean funded = true;
            try {
                for (final Map.Entry<String, Long> e : settings.demoFunds().entrySet()) {
                    if (balances.getBalance(accountId, e.getKey()).available() < e.getValue()) {
                        funded = false;
                        break;
                    }
                }
            } catch (final RuntimeException e) {
                funded = false;
            }
            if (funded) {
                return true;
            }
            if (System.nanoTime() >= deadline) {
                return false;
            }
            try {
                Thread.sleep(FUNDING_POLL_MILLIS);
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
    }

    private Reply adminDeposit(final HttpExchange ex, final String method) throws IOException, RequestRejected {
        if (adminTokenDigest == null) {
            return OrderHttp.error(404, "NOT_FOUND", "no such resource");
        }
        requireMethod(method, "POST");
        // Limit attempts per address before looking at the token, so it cannot be guessed at full speed.
        limit(demoLimiter, "admin:" + clientAddress(ex), Instant.now());
        final String presented = ex.getRequestHeaders().getFirst("X-Admin-Token");
        // Comparing fixed-length digests in constant time leaks neither the token's content nor its length.
        if (presented == null || !MessageDigest.isEqual(adminTokenDigest, sha256(presented))) {
            throw new RequestRejected(401, "UNAUTHORIZED", "a valid X-Admin-Token header is required");
        }
        final JsonNode json = OrderHttp.parseObject(OrderHttp.readBody(ex));
        final JsonNode eventIdNode = json.get("eventId");
        final JsonNode assetNode = json.get("asset");
        if (eventIdNode == null || !eventIdNode.isTextual() || eventIdNode.textValue().isBlank()
                || eventIdNode.textValue().length() > FundsDepositMessage.MAX_EVENT_ID_LENGTH) {
            throw OrderHttp.badRequest("eventId must be a string of 1.." + FundsDepositMessage.MAX_EVENT_ID_LENGTH
                    + " characters");
        }
        if (assetNode == null || !assetNode.isTextual()) {
            throw OrderHttp.badRequest("asset must be a string");
        }
        if (!catalog.assets().contains(assetNode.textValue())) {
            throw new RequestRejected(400, "UNKNOWN_ASSET", "no configured symbol trades this asset");
        }
        final long accountId = OrderHttp.longField(json, "accountId", 1L, false);
        final long amount = OrderHttp.longField(json, "amount", 1L, false);
        final FundsDepositMessage deposit = new FundsDepositMessage(eventIdNode.textValue(), accountId,
                assetNode.textValue(), amount, System.nanoTime());
        try {
            deposits.publish(deposit);
        } catch (final RuntimeException e) {
            LOG.log(Level.WARNING, "admin deposit " + deposit.eventId() + " could not be logged", e);
            throw new RequestRejected(503, "FUNDS_LOG_UNAVAILABLE",
                    "the funds log could not be reached; send the same eventId again");
        }
        depositsPublished.increment();
        return OrderHttp.json(202, "{\"eventId\":" + StrictJson.quote(deposit.eventId()) + ",\"status\":\"ACCEPTED\"}");
    }

    // ---- helpers -----------------------------------------------------------------------------------------

    private String clientAddress(final HttpExchange ex) {
        if (settings.trustForwardedFor()) {
            final String forwarded = ex.getRequestHeaders().getFirst("X-Real-IP");
            if (forwarded != null && IP_FORMAT.matcher(forwarded.trim()).matches()) {
                return forwarded.trim();
            }
        }
        final InetSocketAddress remote = ex.getRemoteAddress();
        return remote == null || remote.getAddress() == null ? "unknown" : remote.getAddress().getHostAddress();
    }

    /** The first value of a query parameter, URL-decoded; {@code null} if absent. */
    static String queryParam(final HttpExchange ex, final String name) {
        final String query = ex.getRequestURI().getRawQuery();
        if (query == null) {
            return null;
        }
        for (final String kv : query.split("&")) {
            final int eq = kv.indexOf('=');
            final String key = eq < 0 ? kv : kv.substring(0, eq);
            if (key.equals(name)) {
                try {
                    return URLDecoder.decode(eq < 0 ? "" : kv.substring(eq + 1), StandardCharsets.UTF_8);
                } catch (final IllegalArgumentException e) {
                    return "";
                }
            }
        }
        return null;
    }

    private static String symbolsJson(final SymbolCatalog catalog) {
        final StringBuilder sb = new StringBuilder(128).append('[');
        boolean first = true;
        for (final SymbolConfig s : catalog.all()) {
            sb.append(first ? "" : ",").append("{\"symbolId\":").append(s.symbolId())
                    .append(",\"symbol\":").append(StrictJson.quote(s.symbol()))
                    .append(",\"baseAsset\":").append(StrictJson.quote(s.baseAsset()))
                    .append(",\"quoteAsset\":").append(StrictJson.quote(s.quoteAsset()))
                    .append(",\"priceScale\":").append(s.priceScale())
                    .append(",\"qtyScale\":").append(s.qtyScale()).append('}');
            first = false;
        }
        return sb.append(']').toString();
    }

    private String metrics() {
        final PrometheusText m = new PrometheusText();
        requestCounts.entrySet().stream().sorted(Map.Entry.comparingByKey()).forEach(e -> {
            final int bar = e.getKey().lastIndexOf('|');
            m.counter("vortex_gateway_http_requests_total", "HTTP requests answered, by route and status.",
                    Map.of("route", e.getKey().substring(0, bar), "status", e.getKey().substring(bar + 1)),
                    e.getValue().sum());
        });
        m.counter("vortex_gateway_demo_sessions_total", "Demo accounts created and funded.", demoSessions.sum());
        m.counter("vortex_gateway_deposits_published_total", "Deposit commands written to the funds log.",
                depositsPublished.sum());
        m.gauge("vortex_gateway_order_view_accounts", "Accounts currently held in the recent-orders view.",
                orders.accountCount());
        m.counter("vortex_gateway_order_view_events_total", "Order lifecycle events applied to the recent-orders view.",
                orders.appliedCount());
        return m.render() + extraMetrics.get();
    }

    private static byte[] sha256(final String value) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8));
        } catch (final NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    @Override
    public void close() {
        server.stop(1);
    }
}
