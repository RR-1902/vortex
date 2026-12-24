package com.vortex.settlement;

import com.vortex.contracts.SymbolConfig;
import com.vortex.contracts.TradeExecutedMessage;
import com.vortex.settlement.DoubleEntryLedgerService.SettlementResult;

import java.sql.SQLException;
import java.util.List;
import java.util.function.IntConsumer;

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

    /**
     * Applies {@code events} in order. The outcome is that of applying them one by one, which is what this default
     * does; an implementation may use fewer transactions, but may not decide any event differently. If an event is
     * refused, the ones before it have been applied, it and the ones after it have not.
     *
     * @param starting told the index of the event about to be applied, so that a caller can name the event an
     *                 exception came from. An implementation that applies several at once reports the first of them.
     */
    default void applyInOrder(final List<? extends LedgerEvent> events, final IntConsumer starting)
            throws SQLException {
        for (int i = 0; i < events.size(); i++) {
            starting.accept(i);
            switch (events.get(i)) {
                case LedgerEvent.Hold h ->
                        placeHold(h.eventId(), h.orderId(), h.accountId(), h.asset(), h.amount());
                case LedgerEvent.Trade t -> settleTrade(t.trade(), t.symbol());
                case LedgerEvent.Release r -> releaseRemaining(r.eventId(), r.orderId());
            }
        }
    }

    /** Returns once everything applied through this ledger is durable. */
    void flush() throws SQLException;
}
