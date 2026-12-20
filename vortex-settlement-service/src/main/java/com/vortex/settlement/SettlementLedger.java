package com.vortex.settlement;

import com.vortex.contracts.SymbolConfig;
import com.vortex.contracts.TradeExecutedMessage;
import com.vortex.settlement.DoubleEntryLedgerService.SettlementResult;

import java.sql.SQLException;

/**
 * The ledger operations {@link SettlementEventConsumer} applies, each idempotent on its event id.
 * {@link PostgresSettlementRepository} is the implementation; the interface exists so the consumer's
 * ordering and failure handling can be tested without a database.
 */
interface SettlementLedger {
    boolean placeHold(String eventId, long orderId, long accountId, String asset, long amount) throws SQLException;

    SettlementResult settleTrade(TradeExecutedMessage trade, SymbolConfig symbol) throws SQLException;

    long releaseRemaining(String eventId, long orderId) throws SQLException;

    /** Returns {@code false} if {@code eventId} was already applied. */
    boolean deposit(String eventId, long accountId, String asset, long amount) throws SQLException;

    /** Returns once everything applied through this ledger is durable. */
    void flush() throws SQLException;
}
