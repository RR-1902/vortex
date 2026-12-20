package com.vortex.app;

import com.fasterxml.jackson.databind.JsonNode;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.vortex.contracts.OrderCommandMessage;
import com.vortex.contracts.SymbolConfig;
import com.vortex.gateway.ApiGatewayPipeline;
import com.vortex.gateway.StrictJson;
import com.vortex.marketdata.L2OrderBookView;

import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Base64;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Executors;

/**
 * Lightweight HTTP/REST perimeter server powered by JDK 25 Virtual Threads.
 *
 * <p>Endpoints:
 * <ul>
 *   <li>{@code GET /health} — liveness probe</li>
 *   <li>{@code GET /metrics} — Prometheus scrape endpoint</li>
 *   <li>{@code GET /v1/orderbook/{symbol}} — L2 top-of-book depth JSON</li>
 *   <li>{@code POST /v1/orders} — authenticated, rate-limited, idempotent order submission. Body:
 *       {@code {"side":"BUY|SELL","orderType":"LIMIT|MARKET","timeInForce":"GTC|IOC|FOK","stpMode":"...",
 *       "price":N,"quantity":N}}. The account comes from the bearer token and the order id is assigned by the
 *       gateway; {@code orderId} / {@code accountId} in the body are ignored. Answers
 *       {@code 202 {"orderId":N,"status":"ACCEPTED"}}.</li>
 *   <li>{@code DELETE /v1/orders/{orderId}} — cancel, same headers; answers
 *       {@code 202 {"orderId":N,"status":"CANCEL_ACCEPTED"}} once the cancel is logged (the engine still
 *       rejects it if the order is not the caller's or no longer rests).</li>
 * </ul>
 * Both mutating endpoints require {@code Authorization: Bearer <jwt>} and {@code Idempotency-Key}. Errors are
 * {@code {"error":"CODE","message":"..."}}. Request bodies are parsed with a real JSON parser and are refused
 * before they reach the pipeline if a field has the wrong type, an unknown enum value or an out-of-range number.
 */
public final class VortexHttpServer implements AutoCloseable {
    /** Largest request body accepted; anything longer is answered 413 without being parsed. */
    static final int MAX_BODY_BYTES = 16 * 1024;
    public static final String DEFAULT_BIND_ADDRESS = "127.0.0.1";

    private static final Set<String> SIDES = Set.of("BUY", "SELL");
    private static final Set<String> ORDER_TYPES = Set.of("LIMIT", "MARKET");
    private static final Set<String> TIME_IN_FORCE = Set.of("GTC", "IOC", "FOK");
    private static final Set<String> STP_MODES = Set.of("NONE", "CANCEL_RESTING", "CANCEL_INCOMING", "CANCEL_BOTH");
    private static final String ORDERS_PATH = "/v1/orders";

    private final VortexExchangeNode node;
    private final HttpServer server;

    /** Listens on loopback only. */
    public VortexHttpServer(final VortexExchangeNode node, final int port) throws IOException {
        this(node, DEFAULT_BIND_ADDRESS, port);
    }

    /**
     * @param bindAddress interface to listen on. This server speaks plain HTTP: bind a non-loopback address only
     *                    behind a TLS-terminating proxy.
     */
    public VortexHttpServer(final VortexExchangeNode node, final String bindAddress, final int port)
            throws IOException {
        this.node = node;
        this.server = HttpServer.create(new InetSocketAddress(bindAddress, port), 0);
        this.server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());

        this.server.createContext("/health", ex -> send(ex, 200, "text/plain", "OK"));
        this.server.createContext("/metrics", ex -> send(ex, 200, "text/plain; version=0.0.4", node.renderMetrics()));
        this.server.createContext("/v1/orderbook/", this::handleOrderBook);
        this.server.createContext(ORDERS_PATH, this::handleOrders);
    }

    public void start() {
        server.start();
    }

    public int port() {
        return server.getAddress().getPort();
    }

    private void handleOrderBook(final HttpExchange ex) throws IOException {
        if (!"GET".equals(ex.getRequestMethod())) {
            sendError(ex, 405, "METHOD_NOT_ALLOWED", "use GET");
            return;
        }
        final L2OrderBookView.DepthSnapshot snap = node.depthSnapshot(10);
        final StringBuilder json = new StringBuilder(256);
        json.append("{\"symbol\":\"").append(node.symbol().symbol())
                .append("\",\"lastSeq\":").append(snap.lastSequence())
                .append(",\"bids\":[");
        appendLevels(json, snap.bids());
        json.append("],\"asks\":[");
        appendLevels(json, snap.asks());
        json.append("]}");
        send(ex, 200, "application/json", json.toString());
    }

    private void handleOrders(final HttpExchange ex) throws IOException {
        try {
            final String path = ex.getRequestURI().getPath();
            final String method = ex.getRequestMethod();
            if (ORDERS_PATH.equals(path)) {
                if ("POST".equals(method)) {
                    handleSubmitOrder(ex);
                } else {
                    sendError(ex, 405, "METHOD_NOT_ALLOWED", "use POST " + ORDERS_PATH);
                }
            } else if (path.startsWith(ORDERS_PATH + "/")) {
                if ("DELETE".equals(method)) {
                    handleCancelOrder(ex, path.substring(ORDERS_PATH.length() + 1));
                } else {
                    sendError(ex, 405, "METHOD_NOT_ALLOWED", "use DELETE " + ORDERS_PATH + "/{orderId}");
                }
            } else {
                sendError(ex, 404, "NOT_FOUND", "no such resource");
            }
        } catch (final RuntimeException e) {
            // Never leak internals (or leave the connection hanging) on an unexpected failure.
            sendError(ex, 500, "INTERNAL_ERROR", "unexpected failure");
        }
    }

    private void handleSubmitOrder(final HttpExchange ex) throws IOException {
        final byte[] body = readBody(ex);
        if (body == null) {
            sendError(ex, 413, "PAYLOAD_TOO_LARGE", "request body exceeds " + MAX_BODY_BYTES + " bytes");
            return;
        }
        final String idemKey = ex.getRequestHeaders().getFirst("Idempotency-Key");
        final OrderCommandMessage cmd;
        try {
            cmd = parseNewOrder(body, idemKey);
        } catch (final IllegalArgumentException e) {
            sendError(ex, 400, "BAD_REQUEST", e.getMessage());
            return;
        }
        final var response = node.submitOrder(ex.getRequestHeaders().getFirst("Authorization"), idemKey, cmd,
                Instant.now());
        sendPipelineResponse(ex, response, "ACCEPTED");
    }

    private void handleCancelOrder(final HttpExchange ex, final String idSegment) throws IOException {
        final long orderId;
        try {
            orderId = Long.parseLong(idSegment);
        } catch (final NumberFormatException e) {
            sendError(ex, 400, "BAD_REQUEST", "orderId in the path must be an integer");
            return;
        }
        if (orderId <= 0L || !idSegment.chars().allMatch(c -> c >= '0' && c <= '9')) {
            sendError(ex, 400, "BAD_REQUEST", "orderId in the path must be a positive integer");
            return;
        }
        final String idemKey = ex.getRequestHeaders().getFirst("Idempotency-Key");
        // side/type/TIF/STP are not used by a cancel; the wire format needs them non-null.
        final OrderCommandMessage cmd = new OrderCommandMessage(
                idemKey != null ? idemKey : "unknown", "CANCEL_ORDER", node.symbol().symbolId(),
                node.symbol().symbol(), orderId, 0L, "BUY", "LIMIT", "GTC", "CANCEL_RESTING", 0L, 0L,
                System.nanoTime(), 0L);
        final var response = node.submitOrder(ex.getRequestHeaders().getFirst("Authorization"), idemKey, cmd,
                Instant.now());
        sendPipelineResponse(ex, response, "CANCEL_ACCEPTED");
    }

    /**
     * Builds the command from a validated body. {@code orderId} and {@code accountId} are left 0: the pipeline
     * assigns the order id and takes the account from the verified token.
     */
    private OrderCommandMessage parseNewOrder(final byte[] body, final String idemKey) {
        final Optional<JsonNode> parsed = StrictJson.parseObject(body);
        if (parsed.isEmpty()) {
            throw new IllegalArgumentException("body must be a single JSON object");
        }
        final JsonNode json = parsed.get();
        final String side = enumField(json, "side", SIDES, null);
        final String orderType = enumField(json, "orderType", ORDER_TYPES, null);
        final String timeInForce = enumField(json, "timeInForce", TIME_IN_FORCE,
                "MARKET".equals(orderType) ? "IOC" : "GTC");
        final String stpMode = enumField(json, "stpMode", STP_MODES, "CANCEL_RESTING");
        final long quantity = longField(json, "quantity", 1L, false);
        final boolean marketSell = "MARKET".equals(orderType) && "SELL".equals(side);
        // LIMIT: the limit price. MARKET BUY: the quote spending cap. MARKET SELL: unused, may be omitted.
        final long price = longField(json, "price", marketSell ? 0L : 1L, marketSell);
        if ("MARKET".equals(orderType) && "GTC".equals(timeInForce)) {
            throw new IllegalArgumentException("a MARKET order cannot be GTC");
        }
        return new OrderCommandMessage(
                idemKey != null ? idemKey : "unknown", "NEW_ORDER", node.symbol().symbolId(), node.symbol().symbol(),
                0L, 0L, side, orderType, timeInForce, stpMode, price, quantity, System.nanoTime(), 0L);
    }

    private static String enumField(final JsonNode json, final String name, final Set<String> allowed,
                                    final String fallback) {
        final JsonNode n = json.get(name);
        if (n == null) {
            if (fallback == null) {
                throw new IllegalArgumentException("missing field " + name);
            }
            return fallback;
        }
        if (!n.isTextual() || !allowed.contains(n.textValue())) {
            throw new IllegalArgumentException(name + " must be one of " + allowed.stream().sorted().toList());
        }
        return n.textValue();
    }

    private static long longField(final JsonNode json, final String name, final long min, final boolean optional) {
        final JsonNode n = json.get(name);
        if (n == null) {
            if (optional) {
                return 0L;
            }
            throw new IllegalArgumentException("missing field " + name);
        }
        if (!StrictJson.isLong(n)) {
            throw new IllegalArgumentException(name + " must be an integer that fits 64 bits");
        }
        if (n.longValue() < min) {
            throw new IllegalArgumentException(name + " must be >= " + min);
        }
        return n.longValue();
    }

    /** Reads the body, or returns {@code null} if it is longer than {@link #MAX_BODY_BYTES}. */
    private static byte[] readBody(final HttpExchange ex) throws IOException {
        final String declared = ex.getRequestHeaders().getFirst("Content-Length");
        if (declared != null) {
            try {
                if (Long.parseLong(declared.trim()) > MAX_BODY_BYTES) {
                    return null;
                }
            } catch (final NumberFormatException ignored) {
                // fall through: the read below enforces the cap regardless of what the header says
            }
        }
        try (InputStream in = ex.getRequestBody()) {
            final byte[] body = in.readNBytes(MAX_BODY_BYTES + 1);
            return body.length > MAX_BODY_BYTES ? null : body;
        }
    }

    private static void sendPipelineResponse(final HttpExchange ex, final ApiGatewayPipeline.HttpResponse response,
                                             final String acceptedStatus) throws IOException {
        final var orderId = response.acceptedOrderId();
        if (orderId.isPresent()) {
            send(ex, response.statusCode(), "application/json",
                    "{\"orderId\":" + orderId.getAsLong() + ",\"status\":\"" + acceptedStatus + "\"}");
            return;
        }
        // Pipeline bodies are "CODE" or "CODE:detail".
        final String body = response.body() == null ? "" : response.body();
        final int colon = body.indexOf(':');
        final String code = colon < 0 ? body : body.substring(0, colon);
        final String detail = colon < 0 ? "" : body.substring(colon + 1).trim();
        sendError(ex, response.statusCode(), code, detail);
    }

    private static void appendLevels(final StringBuilder sb, final java.util.List<L2OrderBookView.Level> levels) {
        for (int i = 0; i < levels.size(); i++) {
            final var l = levels.get(i);
            if (i > 0) {
                sb.append(',');
            }
            sb.append('[').append(l.price()).append(',').append(l.totalQty()).append(']');
        }
    }

    private static void sendError(final HttpExchange ex, final int status, final String code, final String message)
            throws IOException {
        send(ex, status, "application/json",
                "{\"error\":" + StrictJson.quote(code) + ",\"message\":" + StrictJson.quote(message) + "}");
    }

    private static void send(final HttpExchange ex, final int status, final String contentType, final String body)
            throws IOException {
        final byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", contentType);
        ex.sendResponseHeaders(status, bytes.length);
        ex.getResponseBody().write(bytes);
        ex.close();
    }

    @Override
    public void close() {
        server.stop(1);
    }

    public static void main(final String[] args) throws IOException {
        final String secretEnv = System.getenv("VORTEX_JWT_SECRET");
        if (secretEnv == null || secretEnv.getBytes(StandardCharsets.UTF_8).length < 32) {
            throw new IllegalStateException("Set VORTEX_JWT_SECRET (>= 32 bytes) before starting VortexHttpServer");
        }
        final int port = Integer.parseInt(System.getProperty("vortex.port", "8080"));
        final String bind = System.getProperty("vortex.bind", DEFAULT_BIND_ADDRESS);
        final SymbolConfig btcUsd = new SymbolConfig(1, "BTC-USD", "BTC", "USD", 100L, 1L);
        final VortexExchangeNode node = new VortexExchangeNode(
                btcUsd,
                Base64.getDecoder().decode(secretEnv.length() >= 44 && secretEnv.endsWith("=")
                        ? secretEnv
                        : Base64.getEncoder().encodeToString(secretEnv.getBytes(StandardCharsets.UTF_8))),
                10_000,
                1024);
        final VortexHttpServer http = new VortexHttpServer(node, bind, port);
        http.start();
        System.out.println("Vortex Exchange HTTP server listening on http://" + bind + ":" + http.port());
    }
}
