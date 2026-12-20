package com.vortex.app;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.vortex.app.http.OrderHttp;
import com.vortex.contracts.OrderCommandMessage;
import com.vortex.contracts.SymbolConfig;
import com.vortex.marketdata.L2OrderBookView;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Base64;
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
 * {@code {"error":"CODE","message":"..."}}. Parsing, validation and the mapping from pipeline outcomes to HTTP
 * answers live in {@link OrderHttp}, which the distributed gateway service shares.
 */
public final class VortexHttpServer implements AutoCloseable {
    /** Largest request body accepted; anything longer is answered 413 without being parsed. */
    static final int MAX_BODY_BYTES = OrderHttp.MAX_BODY_BYTES;
    public static final String DEFAULT_BIND_ADDRESS = "127.0.0.1";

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
        OrderHttp.Reply reply;
        try {
            reply = routeOrders(ex);
        } catch (final OrderHttp.RequestRejected e) {
            reply = e.reply();
        } catch (final RuntimeException e) {
            // Never leak internals (or leave the connection hanging) on an unexpected failure.
            reply = OrderHttp.error(500, "INTERNAL_ERROR", "unexpected failure");
        }
        OrderHttp.send(ex, reply);
    }

    private OrderHttp.Reply routeOrders(final HttpExchange ex) throws IOException, OrderHttp.RequestRejected {
        final String path = ex.getRequestURI().getPath();
        final String method = ex.getRequestMethod();
        final String auth = ex.getRequestHeaders().getFirst("Authorization");
        final String idemKey = ex.getRequestHeaders().getFirst("Idempotency-Key");
        if (ORDERS_PATH.equals(path)) {
            if (!"POST".equals(method)) {
                return OrderHttp.error(405, "METHOD_NOT_ALLOWED", "use POST " + ORDERS_PATH);
            }
            // This node trades one symbol: the body may omit "symbol", and may not name another.
            final OrderCommandMessage cmd = OrderHttp.parseNewOrder(OrderHttp.readBody(ex), idemKey,
                    name -> name == null || name.equals(node.symbol().symbol()) ? node.symbol() : null);
            return OrderHttp.fromPipeline(node.submitOrder(auth, idemKey, cmd, Instant.now()), "ACCEPTED");
        }
        if (path.startsWith(ORDERS_PATH + "/")) {
            if (!"DELETE".equals(method)) {
                return OrderHttp.error(405, "METHOD_NOT_ALLOWED", "use DELETE " + ORDERS_PATH + "/{orderId}");
            }
            final long orderId = OrderHttp.parseOrderId(path.substring(ORDERS_PATH.length() + 1));
            final OrderCommandMessage cmd = OrderHttp.cancelCommand(orderId, idemKey, node.symbol());
            return OrderHttp.fromPipeline(node.submitOrder(auth, idemKey, cmd, Instant.now()), "CANCEL_ACCEPTED");
        }
        return OrderHttp.error(404, "NOT_FOUND", "no such resource");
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
        OrderHttp.send(ex, OrderHttp.error(status, code, message));
    }

    private static void send(final HttpExchange ex, final int status, final String contentType, final String body)
            throws IOException {
        OrderHttp.send(ex, new OrderHttp.Reply(status, contentType, body));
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
