package com.vortex.marketdata;

import com.vortex.contracts.SymbolCatalog;
import com.vortex.contracts.SymbolConfig;
import com.vortex.contracts.TopicNames;
import com.vortex.contracts.config.CommonConfig;
import com.vortex.contracts.config.Env;
import com.vortex.marketdata.MarketDataWebSocketServer.HttpReply;

import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Standalone market-data service: rebuilds every symbol's L2 book from Kafka and serves it.
 *
 * <ul>
 *   <li>{@code GET /health}: 200 while the Kafka consumer is alive.</li>
 *   <li>{@code GET /ready}: 200 once the books hold everything that was in the log at start.</li>
 *   <li>{@code GET /metrics}: Prometheus text.</li>
 *   <li>{@code GET /v1/orderbook/{symbol}?depth=N}: point-in-time depth, with the sequence it is valid at.</li>
 *   <li>WebSocket {@code /ws/v1/orderbook}: live {@code diff} and {@code trade} frames.</li>
 * </ul>
 *
 * <p>Until the consumer has caught up (and whenever the diff log is known to be incomplete), the book endpoint
 * answers {@code 503} with a {@code Retry-After} header and a WebSocket upgrade is refused with {@code 503}:
 * a book that is still being rebuilt is never served as the live one.
 *
 * <p>Configuration (environment): {@code VORTEX_KAFKA_BOOTSTRAP}, {@code VORTEX_SYMBOLS}, {@code VORTEX_TOPIC_SUFFIX}
 * (read through {@link CommonConfig}, like every other service), {@code VORTEX_MD_HOST} (default 0.0.0.0),
 * {@code VORTEX_MD_PORT} (default 8081), {@code VORTEX_MD_WORKERS}, {@code VORTEX_MD_MAX_CONNECTIONS} (default
 * 10000), {@code VORTEX_MD_HANDSHAKE_TIMEOUT_SECONDS} (default 10), {@code VORTEX_MD_IDLE_TIMEOUT_SECONDS}
 * (default 60).
 * The process exits non-zero if the consumer stops on an error, so a supervisor restarts it.
 */
public final class MarketDataServiceMain {
    private static final Logger LOG = System.getLogger(MarketDataServiceMain.class.getName());
    private static final int MAX_DEPTH = 1_000;

    private MarketDataServiceMain() {
    }

    public static void main(final String[] args) throws Exception {
        final Env env = Env.system();
        // The variables every service shares are read through CommonConfig, exactly as the other services read
        // them (same defaults, same validation, same error messages).
        final String bootstrap = CommonConfig.kafkaBootstrap(env);
        final SymbolCatalog catalog = CommonConfig.symbols(env);
        final TopicNames topics = CommonConfig.topics(env);
        final String host = env.get("VORTEX_MD_HOST", "0.0.0.0");
        final int port = CommonConfig.port(env, "VORTEX_MD_PORT", 8081, true);
        final int workers = CommonConfig.positiveInt(env, "VORTEX_MD_WORKERS",
                Math.max(2, Runtime.getRuntime().availableProcessors()));
        final MarketDataWebSocketServer.Limits limits = limits(env);

        final Map<Integer, L2OrderBookView> views = new HashMap<>();
        for (final SymbolConfig cfg : catalog.all()) {
            views.put(cfg.symbolId(), new L2OrderBookView(cfg.symbolId()));
        }
        final MarketDataBroadcaster broadcaster = new MarketDataBroadcaster(1024);
        final MarketDataWebSocketServer server = new MarketDataWebSocketServer(broadcaster, workers, limits);
        // No consumer group is used for offsets; the id only has to be unique per instance.
        final MarketDataKafkaConsumer consumer = new MarketDataKafkaConsumer(
                bootstrap, "vortex-market-data-" + UUID.randomUUID(), topics, catalog, views, server::broadcastText);

        server.httpRoutes((method, uri) -> route(method, uri, catalog, views, consumer, server, broadcaster));
        // No subscriber before the books are complete: a client that connected during the replay would pair live
        // diffs with a snapshot of a half-built book.
        server.acceptSubscribers(() -> bookIsTrustworthy(consumer));
        server.start(host, port);
        LOG.log(Level.INFO, "market data listening on {0}:{1}, symbols {2}, at most {3} connections, handshake "
                        + "timeout {4}, subscriber idle timeout {5}", host, String.valueOf(server.port()),
                catalog.asNameMap().keySet(), String.valueOf(limits.maxConnections()), limits.handshakeTimeout(),
                limits.idleTimeout());

        Runtime.getRuntime().addShutdownHook(new Thread(consumer::stop, "md-shutdown"));
        consumer.run();
        final Throwable failure = consumer.failure();
        consumer.close();
        server.close();
        if (failure != null) {
            LOG.log(Level.ERROR, "market data consumer stopped on an error; exiting so the supervisor restarts it",
                    failure);
            System.exit(1);
        }
    }

    /** What the HTTP routes need to know about the Kafka feed; {@link MarketDataKafkaConsumer} is the real one. */
    public interface Feed {
        boolean caughtUp();

        boolean truncatedDiffLog();

        Throwable failure();

        long diffCount();

        long tradeCount();

        long skippedUnknownSymbolCount();

        long undecodableCount();
    }

    static MarketDataWebSocketServer.Limits limits(final Env env) {
        return new MarketDataWebSocketServer.Limits(
                CommonConfig.positiveInt(env, "VORTEX_MD_MAX_CONNECTIONS", 10_000),
                Duration.ofSeconds(CommonConfig.positiveInt(env, "VORTEX_MD_HANDSHAKE_TIMEOUT_SECONDS", 10)),
                Duration.ofSeconds(CommonConfig.positiveInt(env, "VORTEX_MD_IDLE_TIMEOUT_SECONDS", 60)));
    }

    /**
     * True when the books hold everything the log held at start and nothing is known to be missing. Until
     * then a snapshot would be a wrong book presented as the live one, so none is served and no subscriber is
     * accepted.
     */
    static boolean bookIsTrustworthy(final Feed feed) {
        return feed.caughtUp() && !feed.truncatedDiffLog() && feed.failure() == null;
    }

    static HttpReply route(final String method, final String uri, final SymbolCatalog catalog,
                           final Map<Integer, L2OrderBookView> views, final Feed consumer,
                           final MarketDataWebSocketServer server, final MarketDataBroadcaster broadcaster) {
        if (!"GET".equals(method)) {
            return new HttpReply(405, "application/json", "{\"error\":\"METHOD_NOT_ALLOWED\"}");
        }
        final int q = uri.indexOf('?');
        final String path = q < 0 ? uri : uri.substring(0, q);
        final String query = q < 0 ? "" : uri.substring(q + 1);
        if (path.equals("/health")) {
            return consumer.failure() == null
                    ? new HttpReply(200, "application/json", "{\"status\":\"ok\"}")
                    : new HttpReply(503, "application/json", "{\"status\":\"failed\"}");
        }
        if (path.equals("/ready")) {
            if (consumer.truncatedDiffLog()) {
                return new HttpReply(503, "application/json", "{\"status\":\"diff_log_truncated\"}");
            }
            return consumer.caughtUp() && consumer.failure() == null
                    ? new HttpReply(200, "application/json", "{\"status\":\"ready\"}")
                    : new HttpReply(503, "application/json", "{\"status\":\"catching_up\"}");
        }
        if (path.equals("/metrics")) {
            return new HttpReply(200, "text/plain; version=0.0.4", metrics(consumer, server, broadcaster));
        }
        final String prefix = "/v1/orderbook/";
        if (path.startsWith(prefix)) {
            final SymbolConfig cfg = catalog.byName(path.substring(prefix.length()));
            if (cfg == null) {
                return new HttpReply(404, "application/json",
                        "{\"error\":\"UNKNOWN_SYMBOL\",\"message\":\"no such symbol\"}");
            }
            if (!bookIsTrustworthy(consumer)) {
                // 503, not a half-built book with a 200: the caller cannot tell a book that is still being
                // replayed (or that has a hole in it) from the real one.
                final String code = consumer.failure() != null ? "FEED_FAILED"
                        : consumer.truncatedDiffLog() ? "BOOK_INCOMPLETE" : "BOOK_NOT_READY";
                final String message = consumer.failure() != null ? "the market data feed has stopped"
                        : consumer.truncatedDiffLog()
                        ? "the diff log no longer holds its beginning, so the book cannot be rebuilt completely"
                        : "the order book is still being rebuilt from the log; try again shortly";
                return new HttpReply(503, "application/json",
                        "{\"error\":\"" + code + "\",\"message\":\"" + message + "\"}", Map.of("Retry-After", "1"));
            }
            return new HttpReply(200, "application/json",
                    depthJson(cfg, views.get(cfg.symbolId()).snapshot(depth(query))));
        }
        return null;
    }

    static int depth(final String query) {
        for (final String kv : query.split("&")) {
            if (kv.startsWith("depth=")) {
                try {
                    return Math.max(1, Math.min(MAX_DEPTH, Integer.parseInt(kv.substring(6))));
                } catch (final NumberFormatException e) {
                    return 25;
                }
            }
        }
        return 25;
    }

    static String depthJson(final SymbolConfig cfg, final L2OrderBookView.DepthSnapshot snap) {
        final StringBuilder sb = new StringBuilder(256);
        sb.append("{\"symbol\":\"").append(cfg.symbol()).append("\",\"sequence\":").append(snap.lastSequence())
                .append(",\"bids\":");
        appendLevels(sb, snap.bids());
        sb.append(",\"asks\":");
        appendLevels(sb, snap.asks());
        return sb.append('}').toString();
    }

    private static void appendLevels(final StringBuilder sb, final List<L2OrderBookView.Level> levels) {
        sb.append('[');
        for (int i = 0; i < levels.size(); i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append('[').append(levels.get(i).price()).append(',').append(levels.get(i).totalQty()).append(']');
        }
        sb.append(']');
    }

    private static String metrics(final Feed consumer, final MarketDataWebSocketServer server,
                                  final MarketDataBroadcaster broadcaster) {
        return "# TYPE vortex_market_data_connected_clients gauge\n"
                + "vortex_market_data_connected_clients " + server.connectedChannels() + "\n"
                + "# TYPE vortex_market_data_open_connections gauge\n"
                + "vortex_market_data_open_connections " + server.openConnections() + "\n"
                + "# TYPE vortex_market_data_connections_rejected_total counter\n"
                + "vortex_market_data_connections_rejected_total " + server.rejectedConnections() + "\n"
                + "# TYPE vortex_market_data_connections_timed_out_total counter\n"
                + "vortex_market_data_connections_timed_out_total " + server.timedOutConnections() + "\n"
                + "# TYPE vortex_market_data_subscribers_refused_total counter\n"
                + "vortex_market_data_subscribers_refused_total " + server.refusedSubscribers() + "\n"
                + "# TYPE vortex_market_data_broadcast_messages_total counter\n"
                + "vortex_market_data_broadcast_messages_total " + broadcaster.broadcastMessages() + "\n"
                + "# TYPE vortex_market_data_diffs_applied_total counter\n"
                + "vortex_market_data_diffs_applied_total " + consumer.diffCount() + "\n"
                + "# TYPE vortex_market_data_trades_seen_total counter\n"
                + "vortex_market_data_trades_seen_total " + consumer.tradeCount() + "\n"
                + "# TYPE vortex_market_data_unknown_symbol_records_total counter\n"
                + "vortex_market_data_unknown_symbol_records_total " + consumer.skippedUnknownSymbolCount() + "\n"
                + "# TYPE vortex_market_data_undecodable_records_total counter\n"
                + "vortex_market_data_undecodable_records_total " + consumer.undecodableCount() + "\n"
                + "# TYPE vortex_market_data_diff_log_truncated gauge\n"
                + "vortex_market_data_diff_log_truncated " + (consumer.truncatedDiffLog() ? 1 : 0) + "\n"
                + "# TYPE vortex_market_data_caught_up gauge\n"
                + "vortex_market_data_caught_up " + (consumer.caughtUp() ? 1 : 0) + "\n";
    }
}
