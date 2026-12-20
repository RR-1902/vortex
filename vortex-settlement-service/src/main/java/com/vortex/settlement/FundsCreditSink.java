package com.vortex.settlement;

/**
 * Where a deposit becomes spendable: the risk store the gateway checks before it accepts an order.
 *
 * <p>{@link SettlementEventConsumer} calls this only after the deposit is committed in the PostgreSQL ledger,
 * and calls it again with the same {@code eventId} whenever the deposit is redelivered (a crash between the
 * ledger commit and this call must not lose the credit). Implementations must therefore apply each
 * {@code eventId} at most once, and must throw if the credit did not happen: the consumer then stops without
 * committing the offset and the deposit is delivered again.
 */
@FunctionalInterface
public interface FundsCreditSink {
    /** Does nothing: for deployments and tests without a risk store. */
    FundsCreditSink NONE = (eventId, accountId, asset, amount) -> {
    };

    void credit(String eventId, long accountId, String asset, long amount);
}
