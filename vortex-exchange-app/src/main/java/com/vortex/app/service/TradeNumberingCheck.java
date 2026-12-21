package com.vortex.app.service;

import com.vortex.contracts.SymbolConfig;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;

/**
 * Refuses to settle a symbol whose trades the engine is about to number from 1 again (ADR 0018, third review
 * H1(c)). Trade ids are {@code (symbolId << 40) | n}, counted from the engine's own input log. If the ledger
 * already has trades of a symbol id while that symbol's partition of {@code orders.inbound} has never held a
 * record (begins and ends at offset 0), the engine will produce ids the ledger has: the input log was lost and
 * recreated, or a retired symbol id was configured again. The ledger would stop at the first of those trades
 * (its content differs, {@code LedgerEventMismatchException}); this check says why before any of it happens.
 *
 * <p>The engine's snapshot is not consulted: with a snapshot and an empty log the engine refuses to start itself
 * ({@code SnapshotAheadOfLogException}), and without one this check is what catches it.
 */
final class TradeNumberingCheck {
    private TradeNumberingCheck() {
    }

    /**
     * @param ledgerTrades per symbol id, how many trades of the engine's id form the ledger holds
     * @param inbound      per symbol id, {begin offset, end offset} of the symbol's partition of orders.inbound
     */
    static List<String> problems(final Collection<SymbolConfig> symbols, final Map<Integer, Long> ledgerTrades,
                                 final Map<Integer, long[]> inbound) {
        final List<String> out = new ArrayList<>();
        for (final SymbolConfig s : symbols) {
            final long trades = ledgerTrades.getOrDefault(s.symbolId(), 0L);
            final long[] log = inbound.get(s.symbolId());
            if (trades > 0L && log != null && log[0] == 0L && log[1] == 0L) {
                out.add(s.symbol() + " (symbol id " + s.symbolId() + "): the ledger has " + trades + " trades of this "
                        + "symbol id, but its input log has never held an order, so the engine will number trades "
                        + "from 1 again and every new trade id is one the ledger already has. The input log was "
                        + "lost, or a retired symbol id is configured again. Restore the log, or give the symbol a "
                        + "new id in VORTEX_SYMBOLS (every service). See runbook 6.12.");
            }
        }
        return out;
    }
}
