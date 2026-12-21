package com.vortex.app.service;

import com.vortex.contracts.SymbolCatalog;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** H1(c) (third review): a symbol id with trades in the ledger and an input log that never held an order. */
class TradeNumberingCheckTest {
    private static final SymbolCatalog TWO = SymbolCatalog.parse("BTC-USD:1:BTC:USD:100:1,ETH-USD:2:ETH:USD:100:1");

    @Test
    void aSymbolIdWithLedgerTradesAndAnEmptyNewLogIsRefused() {
        final List<String> p = TradeNumberingCheck.problems(TWO.all(), Map.of(1, 500L, 2, 0L),
                Map.of(1, new long[]{0L, 0L}, 2, new long[]{0L, 0L}));
        assertEquals(1, p.size(), p.toString());
        assertTrue(p.get(0).startsWith("BTC-USD (symbol id 1): the ledger has 500 trades"), p.get(0));
    }

    @Test
    void aNewSymbolOrALogWithOrdersIsFine() {
        assertEquals(List.of(), TradeNumberingCheck.problems(TWO.all(), Map.of(1, 500L),
                Map.of(1, new long[]{0L, 12_000L}, 2, new long[]{0L, 0L})), "the log has orders; ETH is new");
        // A truncated log (begins above 0) is the engine's to refuse (LogTruncatedException), not this check's.
        assertEquals(List.of(), TradeNumberingCheck.problems(TWO.all(), Map.of(1, 500L),
                Map.of(1, new long[]{900L, 900L})));
    }
}
