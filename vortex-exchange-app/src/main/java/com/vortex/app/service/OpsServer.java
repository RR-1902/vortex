package com.vortex.app.service;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.Executors;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

/**
 * The small HTTP server every background service runs next to its loop, so an orchestrator and Prometheus
 * can see it:
 * <ul>
 *   <li>{@code GET /health}: liveness. 200 {@code {"status":"ok"}} while the service's loop is alive, 503 once
 *       it has failed (the process is about to exit anyway).</li>
 *   <li>{@code GET /ready}: readiness. 200 once the service has connected and caught up enough to do its job.</li>
 *   <li>{@code GET /metrics}: Prometheus text.</li>
 * </ul>
 * Extra read-only routes can be added with {@link #route}. It has no authentication and speaks plain HTTP:
 * expose it to the cluster network only.
 */
public final class OpsServer implements AutoCloseable {
    public static final String HOST_VAR = "VORTEX_OPS_HOST";
    public static final String PORT_VAR = "VORTEX_OPS_PORT";
    public static final int DEFAULT_PORT = 8082;
    private static final String JSON = "application/json";

    static {
        enableNoDelay();
    }

    private final HttpServer server;

    /**
     * The JDK HTTP server writes the response headers and the body separately; with Nagle's algorithm on, the
     * second write waits for the client's delayed ACK (about 40 ms per request on a kept-alive connection).
     * The server reads this property once, when its first instance is created.
     */
    static void enableNoDelay() {
        if (System.getProperty("sun.net.httpserver.nodelay") == null) {
            System.setProperty("sun.net.httpserver.nodelay", "true");
        }
    }

    public OpsServer(final String host, final int port, final BooleanSupplier healthy, final BooleanSupplier ready,
                     final Supplier<String> metrics) throws IOException {
        this.server = HttpServer.create(new InetSocketAddress(host, port), 0);
        this.server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        route("/health", () -> healthy.getAsBoolean()
                ? new Reply(200, JSON, "{\"status\":\"ok\"}")
                : new Reply(503, JSON, "{\"status\":\"failed\"}"));
        route("/ready", () -> healthy.getAsBoolean() && ready.getAsBoolean()
                ? new Reply(200, JSON, "{\"status\":\"ready\"}")
                : new Reply(503, JSON, "{\"status\":\"not_ready\"}"));
        route("/metrics", () -> new Reply(200, "text/plain; version=0.0.4", metrics.get()));
    }

    public record Reply(int status, String contentType, String body) {
    }

    /** Adds a {@code GET}-only route for exactly {@code path}. */
    public OpsServer route(final String path, final Supplier<Reply> handler) {
        server.createContext(path, ex -> {
            Reply reply;
            if (!path.equals(ex.getRequestURI().getPath())) {
                reply = new Reply(404, JSON, "{\"error\":\"NOT_FOUND\",\"message\":\"no such resource\"}");
            } else if (!"GET".equals(ex.getRequestMethod())) {
                reply = new Reply(405, JSON, "{\"error\":\"METHOD_NOT_ALLOWED\",\"message\":\"use GET\"}");
            } else {
                try {
                    reply = handler.get();
                } catch (final RuntimeException e) {
                    reply = new Reply(500, JSON, "{\"error\":\"INTERNAL_ERROR\",\"message\":\"unexpected failure\"}");
                }
            }
            send(ex, reply);
        });
        return this;
    }

    public OpsServer start() {
        server.start();
        return this;
    }

    public int port() {
        return server.getAddress().getPort();
    }

    private static void send(final HttpExchange ex, final Reply reply) throws IOException {
        final byte[] bytes = reply.body().getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", reply.contentType());
        ex.sendResponseHeaders(reply.status(), bytes.length);
        ex.getResponseBody().write(bytes);
        ex.close();
    }

    @Override
    public void close() {
        server.stop(0);
    }
}
