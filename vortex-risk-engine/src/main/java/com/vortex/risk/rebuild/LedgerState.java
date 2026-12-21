package com.vortex.risk.rebuild;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Everything the risk store can be rebuilt from, as the PostgreSQL ledger holds it at one instant
 * ({@link LedgerReader} reads it in one repeatable-read transaction). Amounts are the ledger's
 * {@code NUMERIC} values, unconverted: deciding whether they fit the store is the planner's job.
 *
 * @param accounts          every {@code accounts} row in scope
 * @param openHolds         every {@code order_holds} row in scope with {@code remaining > 0}, with what its
 *                          order's trades have spent from it
 * @param symbols           per configured symbol id, what the ledger knows of its trades
 * @param depositEventIds   every deposit event the ledger applied ({@code processed_events} of type
 *                          {@code DEPOSIT}), in scope
 * @param highestOrderId    the highest order id anywhere in the ledger ({@code order_holds}, both order columns
 *                          of {@code trades}, the order ids in hold and release event ids of
 *                          {@code processed_events}); 0 if none
 * @param highestAccountId  the highest account id below 2^53 (ids above that would not be exact in JSON); 0 if
 *                          none
 * @param drift             accounts whose {@code available + locked} is not the sum of their ledger entries,
 *                          one description each (empty on a sound ledger)
 */
public record LedgerState(List<AccountBalance> accounts, List<OpenHold> openHolds, Map<Integer, SymbolTrades> symbols,
                          List<String> depositEventIds, long highestOrderId, long highestAccountId,
                          List<String> drift) {
    public LedgerState {
        accounts = List.copyOf(accounts);
        openHolds = List.copyOf(openHolds);
        symbols = Map.copyOf(symbols);
        depositEventIds = List.copyOf(depositEventIds);
        drift = List.copyOf(drift);
    }

    /** One {@code accounts} row. */
    public record AccountBalance(long accountId, String asset, BigDecimal available, BigDecimal locked) {
        public AccountBalance {
            Objects.requireNonNull(asset, "asset");
            Objects.requireNonNull(available, "available");
            Objects.requireNonNull(locked, "locked");
        }
    }

    /**
     * One open {@code order_holds} row and what its order's trades took from it: {@code price x quantity} of
     * the trades it bought in ({@code spentBuying}), the quantity of those it sold in ({@code spentSelling}).
     * The order's original reservation is {@code remaining + spent}: settlement takes exactly that from the hold
     * for every trade, and nothing else changes {@code remaining} while the order is open.
     */
    public record OpenHold(long orderId, long accountId, String asset, BigDecimal remaining, BigDecimal spentBuying,
                           BigDecimal spentSelling, Instant createdAt) {
        public OpenHold {
            Objects.requireNonNull(asset, "asset");
            Objects.requireNonNull(remaining, "remaining");
            Objects.requireNonNull(spentBuying, "spentBuying");
            Objects.requireNonNull(spentSelling, "spentSelling");
            Objects.requireNonNull(createdAt, "createdAt");
        }
    }

    /**
     * A configured symbol's trades in the ledger, counting only ids of the engine's form
     * {@code (symbolId << 40) | n}.
     *
     * @param highestTradeId the highest such id (0: the symbol has no trades)
     * @param trades         how many such trades the ledger has
     * @param foreignIds     trades recorded under this symbol id whose id does not carry it (written by
     *                       something other than the engine); ignored for the mark
     * @param lastTradeFingerprint {@code BalanceHoldStore.tradeFingerprint} of the highest trade, or {@code null}
     */
    public record SymbolTrades(int symbolId, long highestTradeId, long trades, long foreignIds,
                               String lastTradeFingerprint) {
        /** Without the last trade's fingerprint (it is then not written, and risk sync cannot check the mark's id). */
        public SymbolTrades(final int symbolId, final long highestTradeId, final long trades, final long foreignIds) {
            this(symbolId, highestTradeId, trades, foreignIds, null);
        }

        /** The {@code n} of the highest trade: how many trades the engine has made for this symbol. */
        public long highestNumber() {
            return highestTradeId & ((1L << 40) - 1L);
        }
    }
}
