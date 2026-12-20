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
    /**
     * Holds, trades and order lifecycle events in the exact order the engine produced them (one partition per
     * symbol key). Settlement and risk sync consume this single stream so a hold is always seen before the
     * trades that spend it; separate topics give no ordering guarantee across each other.
     */
    public static final String SETTLEMENT_EVENTS = "settlement.events";
    /**
     * Deposit commands ({@link FundsDepositMessage}), keyed by account id. Consumed by the settlement service,
     * which commits each deposit to the ledger before crediting the risk store.
     */
    public static final String FUNDS_COMMANDS = "funds.commands";

    private VortexTopics() {
    }
}
