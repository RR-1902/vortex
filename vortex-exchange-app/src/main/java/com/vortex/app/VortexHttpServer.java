package com.vortex.app;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.vortex.contracts.OrderCommandMessage;
import com.vortex.contracts.SymbolConfig;
import com.vortex.marketdata.L2OrderBookView;

import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Base64;
import java.util.concurrent.Executors;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Lightweight HTTP/REST perimeter server powered by JDK 25 Virtual Threads.
 *
 * <p>Endpoints:
 * <ul>
 *   <li>{@code GET /health} — liveness probe</li>
 *   <li>{@code GET /metrics} — Prometheus scrape endpoint</li>
 *   <li>{@code GET /v1/orderbook/{symbol}} — L2 top-of-book depth JSON</li>
 *   <li>{@code POST /v1/orders} — authenticated, rate-limited, idempotent order submission</li>
 * </ul>
 */
public final class VortexHttpServer implements AutoCloseable {
    private static final Pattern STR_FIELD = Pattern.compile("\"%s\"\\s*:\\s*\"([^\"]+)\"");
    private static final Pattern NUM_FIELD = Pattern.compile("\"%s\"\\s*:\\s*(-?\\d+)");

    private final VortexExchangeNode node;
    private final HttpServer server;

    public VortexHttpServer(final VortexExchangeNode node, final int port) throws IOException {
        this.node = node;
        this.server = HttpServer.create(new InetSocketAddress("127.0.0.1", port), 0);
        this.server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());

        this.server.createContext("/health", ex -> send(ex, 200, "text/plain", "OK"));
        this.server.createContext("/metrics", ex -> send(ex, 200, "text/plain; version=0.0.4", node.renderMetrics()));
        this.server.createContext("/v1/orderbook/", this::handleOrderBook);
        this.server.createContext("/v1/orders", this::handleSubmitOrder);
    }

    public void start() {
        server.start();
    }

    public int port() {
        return server.getAddress().getPort();
    }

    private void handleOrderBook(final HttpExchange ex) throws IOException {
        if (!"GET".equals(ex.getRequestMethod())) {
            send(ex, 405, "text/plain", "METHOD_NOT_ALLOWED");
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

    private void handleSubmitOrder(final HttpExchange ex) throws IOException {
        if (!"POST".equals(ex.getRequestMethod())) {
            send(ex, 405, "text/plain", "METHOD_NOT_ALLOWED");
            return;
        }
        final String auth = ex.getRequestHeaders().getFirst("Authorization");
        final String idemKey = ex.getRequestHeaders().getFirst("Idempotency-Key");
        final String body;
        try (InputStream in = ex.getRequestBody()) {
            body = new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }

        final OrderCommandMessage cmd;
        try {
            cmd = new OrderCommandMessage(
                    idemKey != null ? idemKey : "unknown",
                    "NEW_ORDER",
                    node.symbol().symbolId(),
                    node.symbol().symbol(),
                    parseLong(body, "orderId"),
                    parseLong(body, "accountId"),
                    parseString(body, "side"),
                    parseString(body, "orderType"),
                    parseOptionalString(body, "timeInForce", "GTC"),
                    parseOptionalString(body, "stpMode", "CANCEL_RESTING"),
                    parseLong(body, "price"),
                    parseLong(body, "quantity"),
                    System.nanoTime(),
                    parseLong(body, "orderId"));
        } catch (final IllegalArgumentException e) {
            send(ex, 400, "text/plain", "BAD_REQUEST:" + e.getMessage());
            return;
        }

        final var response = node.submitOrder(auth, idemKey, cmd, Instant.now());
        send(ex, response.statusCode(), "text/plain", response.body());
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

    private static String parseString(final String json, final String key) {
        final Matcher m = Pattern.compile(String.format(STR_FIELD.pattern(), key)).matcher(json);
        if (!m.find()) {
            throw new IllegalArgumentException("missing field " + key);
        }
        return m.group(1);
    }

    private static String parseOptionalString(final String json, final String key, final String fallback) {
        final Matcher m = Pattern.compile(String.format(STR_FIELD.pattern(), key)).matcher(json);
        return m.find() ? m.group(1) : fallback;
    }

    private static long parseLong(final String json, final String key) {
        final Matcher m = Pattern.compile(String.format(NUM_FIELD.pattern(), key)).matcher(json);
        if (!m.find()) {
            throw new IllegalArgumentException("missing numeric field " + key);
        }
        return Long.parseLong(m.group(1));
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
        final SymbolConfig btcUsd = new SymbolConfig(1, "BTC-USD", "BTC", "USD", 100L, 1L);
        final VortexExchangeNode node = new VortexExchangeNode(
                btcUsd,
                Base64.getDecoder().decode(secretEnv.length() >= 44 && secretEnv.endsWith("=")
                        ? secretEnv
                        : Base64.getEncoder().encodeToString(secretEnv.getBytes(StandardCharsets.UTF_8))),
                10_000,
                1024);
        final VortexHttpServer http = new VortexHttpServer(node, port);
        http.start();
        System.out.println("Vortex Exchange HTTP server listening on http://127.0.0.1:" + http.port());
    }
}
