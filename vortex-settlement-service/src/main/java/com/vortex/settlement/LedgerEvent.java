package com.vortex.settlement;

import com.vortex.contracts.SymbolConfig;
import com.vortex.contracts.TradeExecutedMessage;

/**
 * One engine event as the ledger applies it, so that a poll of them can be handed over together
 * ({@link SettlementLedger#applyInOrder}). Deposits are not here: each is committed durably on its own, because the
 * risk store is credited right after it.
 */
sealed interface LedgerEvent {
    /** The {@code processed_events} key: what makes a redelivery a no-op. */
    String eventId();

    /** {@link SettlementLedger#placeHold}. */
    record Hold(String eventId, long orderId, long accountId, String asset, long amount) implements LedgerEvent {
    }

    /** {@link SettlementLedger#settleTrade}. */
    record Trade(TradeExecutedMessage trade, SymbolConfig symbol) implements LedgerEvent {
        @Override
        public String eventId() {
            return trade.eventId();
        }
    }

    /** {@link SettlementLedger#releaseRemaining}. */
    record Release(String eventId, long orderId) implements LedgerEvent {
    }
}
