package com.vortex.marketdata;

import com.vortex.contracts.SymbolCatalog;
import com.vortex.contracts.SymbolConfig;
import com.vortex.contracts.TopicNames;
import com.vortex.contracts.config.Env;
import com.vortex.marketdata.MarketDataWebSocketServer.HttpReply;

import java.lang.System.Logger;
import java.lang.System.Logger.Level;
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
 * <p>Configuration (environment): {@code VORTEX_KAFKA_BOOTSTRAP}, {@code VORTEX_SYMBOLS}, {@code VORTEX_TOPIC_SUFFIX},
 * {@code VORTEX_MD_HOST} (default 0.0.0.0), {@code VORTEX_MD_PORT} (default 8081), {@code VORTEX_MD_WORKERS}.
 * The process exits non-zero if the consumer stops on an error, so a supervisor restarts it.
 */
public final class MarketDataServiceMain {
    private static final Logger LOG = System.getLogger(MarketDataServiceMain.class.getName());
    private static final int MAX_DEPTH = 1_000;

    private MarketDataServiceMain() {
    }

    public static void main(final String[] args) throws Exception {
        final Env env = Env.system();
        final String bootstrap = env.get("VORTEX_KAFKA_BOOTSTRAP", "localhost:9092");
        final SymbolCatalog catalog = SymbolCatalog.parse(env.get("VORTEX_SYMBOLS", SymbolCatalog.DEFAULT_SPEC));
        final String suffix = env.get("VORTEX_TOPIC_SUFFIX", "");
        final TopicNames topics = suffix.isEmpty() ? TopicNames.defaults() : TopicNames.withSuffix(suffix);
        final String host = env.get("VORTEX_MD_HOST", "0.0.0.0");
        final int port = env.getInt("VORTEX_MD_PORT", 8081);
        final int workers = env.getInt("VORTEX_MD_WORKERS", Math.max(2, Runtime.getRuntime().availableProcessors()));

        final Map<Integer, L2OrderBookView> views = new HashMap<>();
        for (final SymbolConfig cfg : catalog.all()) {
            views.put(cfg.symbolId(), new L2OrderBookView(cfg.symbolId()));
        }
        final MarketDataBroadcaster broadcaster = new MarketDataBroadcaster(1024);
        final MarketDataWebSocketServer server = new MarketDataWebSocketServer(broadcaster, workers);
        // No consumer group is used for offsets; the id only has to be unique per instance.
        final MarketDataKafkaConsumer consumer = new MarketDataKafkaConsumer(
                bootstrap, "vortex-market-data-" + UUID.randomUUID(), topics, catalog, views, server::broadcastText);

        server.httpRoutes((method, uri) -> route(method, uri, catalog, views, consumer, server, broadcaster));
        server.start(host, port);
        LOG.log(Level.INFO, "market data listening on {0}:{1}, symbols {2}", host, String.valueOf(server.port()),
                catalog.asNameMap().keySet());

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

    static HttpReply route(final String method, final String uri, final SymbolCatalog catalog,
                           final Map<Integer, L2OrderBookView> views, final MarketDataKafkaConsumer consumer,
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

    private static String metrics(final MarketDataKafkaConsumer consumer, final MarketDataWebSocketServer server,
                                  final MarketDataBroadcaster broadcaster) {
        return "# TYPE vortex_market_data_connected_clients gauge\n"
                + "vortex_market_data_connected_clients " + server.connectedChannels() + "\n"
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
