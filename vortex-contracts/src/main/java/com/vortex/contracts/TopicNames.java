package com.vortex.contracts;

/**
 * The set of Kafka topics one Vortex deployment uses. {@link #defaults()} gives the canonical names in
 * {@link VortexTopics}; {@link #withSuffix(String)} gives an isolated set (used by live tests so each run starts
 * from empty topics).
 */
public record TopicNames(
        String ordersInbound,
        String tradesExecuted,
        String ordersEvents,
        String orderbookDiffs,
        String ordersDlq,
        String settlementEvents,
        String fundsCommands
) {
    public static TopicNames defaults() {
        return new TopicNames(VortexTopics.ORDERS_INBOUND, VortexTopics.TRADES_EXECUTED, VortexTopics.ORDERS_EVENTS,
                VortexTopics.ORDERBOOK_DIFFS, VortexTopics.ORDERS_DLQ, VortexTopics.SETTLEMENT_EVENTS,
                VortexTopics.FUNDS_COMMANDS);
    }

    public static TopicNames withSuffix(final String suffix) {
        final TopicNames d = defaults();
        return new TopicNames(d.ordersInbound + "." + suffix, d.tradesExecuted + "." + suffix,
                d.ordersEvents + "." + suffix, d.orderbookDiffs + "." + suffix, d.ordersDlq + "." + suffix,
                d.settlementEvents + "." + suffix, d.fundsCommands + "." + suffix);
    }
}
