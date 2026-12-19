package com.vortex.matching.eventsource;

import com.vortex.contracts.BookDiffMessage;
import com.vortex.contracts.OrderLifecycleMessage;
import com.vortex.contracts.OrderHoldMessage;
import com.vortex.contracts.TradeExecutedMessage;

/**
 * Outbound event publishing port decoupled from Apache Kafka for deterministic testing.
 */
public interface EventPublisher extends AutoCloseable {
    void publishTrade(String symbol, TradeExecutedMessage trade);

    void publishOrderLifecycle(String symbol, OrderLifecycleMessage event);

    void publishBookDiff(String symbol, BookDiffMessage diff);

    void publishDlq(String key, byte[] rawPayload, String reason);

    /** The engine is about to process a new order that holds these funds (see {@link OrderHoldMessage}). */
    default void publishOrderHold(String symbol, OrderHoldMessage hold) {
    }

    /** Blocks until every event published so far is durably stored. Called before snapshots and offset commits. */
    default void flush() {
    }

    @Override
    default void close() {
    }
}
