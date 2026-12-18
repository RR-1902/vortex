package com.vortex.contracts;

/**
 * Canonical Apache Kafka topic names and partitioning rules for Vortex.
 * All symbol-scoped topics are partitioned by symbol name to guarantee strict FIFO order per book.
 */
public final class VortexTopics {
    public static final String ORDERS_INBOUND = "orders.inbound";
    public static final String TRADES_EXECUTED = "trades.executed";
    public static final String ORDERS_EVENTS = "orders.events";
    public static final String ORDERBOOK_DIFFS = "orderbook.diffs";
    public static final String ORDERS_DLQ = "orders.dlq";

    private VortexTopics() {
    }
}
