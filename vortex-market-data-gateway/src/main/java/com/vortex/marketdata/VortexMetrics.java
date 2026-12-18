package com.vortex.marketdata;

/**
 * Dependency-free Prometheus exposition text renderer for Vortex core and gateway metrics.
 */
public final class VortexMetrics {
    private final MarketDataBroadcaster broadcaster;

    public VortexMetrics(final MarketDataBroadcaster broadcaster) {
        this.broadcaster = broadcaster;
    }

    public String renderPrometheusText(final long matchingOrdersProcessed, final int settlementDriftFindings) {
        return "# HELP vortex_market_data_active_subscribers Current connected WebSocket subscribers.\n"
                + "# TYPE vortex_market_data_active_subscribers gauge\n"
                + "vortex_market_data_active_subscribers " + broadcaster.activeSubscribers() + "\n"
                + "# HELP vortex_market_data_broadcast_messages_total Total messages broadcast to subscribers.\n"
                + "# TYPE vortex_market_data_broadcast_messages_total counter\n"
                + "vortex_market_data_broadcast_messages_total " + broadcaster.broadcastMessages() + "\n"
                + "# HELP vortex_market_data_slow_consumers_dropped_total Slow subscribers evicted for backpressure.\n"
                + "# TYPE vortex_market_data_slow_consumers_dropped_total counter\n"
                + "vortex_market_data_slow_consumers_dropped_total " + broadcaster.slowConsumersDropped() + "\n"
                + "# HELP vortex_matching_orders_processed_total Total commands processed by the matching core.\n"
                + "# TYPE vortex_matching_orders_processed_total counter\n"
                + "vortex_matching_orders_processed_total " + matchingOrdersProcessed + "\n"
                + "# HELP vortex_settlement_drift_findings Current reconciliation drift findings (must be 0).\n"
                + "# TYPE vortex_settlement_drift_findings gauge\n"
                + "vortex_settlement_drift_findings " + settlementDriftFindings + "\n";
    }
}
