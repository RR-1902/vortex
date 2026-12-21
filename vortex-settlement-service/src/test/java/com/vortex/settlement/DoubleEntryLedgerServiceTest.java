package com.vortex.settlement;

import com.vortex.contracts.SymbolConfig;
import com.vortex.contracts.TradeExecutedMessage;
import com.vortex.settlement.DoubleEntryLedgerService.AccountBalance;
import com.vortex.settlement.DoubleEntryLedgerService.InsufficientFundsException;
import com.vortex.settlement.DoubleEntryLedgerService.SettlementResult;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DoubleEntryLedgerServiceTest {
    private static final SymbolConfig BTC_USD = new SymbolConfig(1, "BTC-USD", "BTC", "USD", 100L, 1L);

    @Test
    void settlesTradeAtomicallyIgnoresKafkaRedeliveryAndReconcilesToZeroDrift() {
        final DoubleEntryLedgerService ledger = new DoubleEntryLedgerService(List.of(BTC_USD));
        ledger.deposit("dep-1", 10L, "USD", 500_000L);
        ledger.deposit("dep-2", 20L, "BTC", 10L);
        ledger.lockFunds("lock-1", 10L, "USD", 200_000L);
        ledger.lockFunds("lock-2", 20L, "BTC", 4L);

        final TradeExecutedMessage trade = new TradeExecutedMessage(
                "sym-1-trade-1", 1L, 1, 101L, 102L, 10L, 20L, 102L, 101L, 50_000L, 4L, "BUY", 100L, 1L);

        assertEquals(SettlementResult.SETTLED, ledger.settleTrade(trade));
        // Duplicate Kafka redelivery must be ignored completely.
        assertEquals(SettlementResult.DUPLICATE_IGNORED, ledger.settleTrade(trade));

        assertEquals(new AccountBalance(300_000L, 0L, 3L), ledger.getBalance(10L, "USD"));
        assertEquals(new AccountBalance(4L, 0L, 1L), ledger.getBalance(10L, "BTC"));
        assertEquals(new AccountBalance(200_000L, 0L, 1L), ledger.getBalance(20L, "USD"));
        assertEquals(new AccountBalance(6L, 0L, 3L), ledger.getBalance(20L, "BTC"));

        final ReconciliationWorker.ReconciliationReport report = new ReconciliationWorker(ledger).reconcile();
        assertTrue(report.balanced());
        assertEquals(0, report.findings().size());
    }

    @Test
    void selfTradeMovesLockedToAvailableWithoutChangingTotals() {
        final DoubleEntryLedgerService ledger = new DoubleEntryLedgerService(List.of(BTC_USD));
        ledger.deposit("dep-u", 10L, "USD", 1_000L);
        ledger.deposit("dep-b", 10L, "BTC", 10L);
        ledger.lockFunds("lock-u", 10L, "USD", 990L); // BUY 10 @ 99
        ledger.lockFunds("lock-b", 10L, "BTC", 10L);  // SELL 10 @ 99

        final TradeExecutedMessage trade = new TradeExecutedMessage(
                "sym-1-trade-3", 3L, 1, 101L, 102L, 10L, 10L, 102L, 101L, 99L, 10L, "BUY", 100L, 3L);
        assertEquals(SettlementResult.SETTLED, ledger.settleTrade(trade));

        final AccountBalance usd = ledger.getBalance(10L, "USD");
        final AccountBalance btc = ledger.getBalance(10L, "BTC");
        assertEquals(1_000L, usd.available());
        assertEquals(0L, usd.locked());
        assertEquals(10L, btc.available());
        assertEquals(0L, btc.locked());
        assertEquals(4, ledger.snapshotLedgerEntries().stream().filter(e -> e.tradeId() != null).count());
        assertTrue(new ReconciliationWorker(ledger).reconcile().balanced());
    }

    @Test
    void rejectsInsufficientLockedFundsWithoutPartialMutation() {
        final DoubleEntryLedgerService ledger = new DoubleEntryLedgerService(List.of(BTC_USD));
        ledger.deposit("dep-1", 10L, "USD", 100_000L);
        ledger.deposit("dep-2", 20L, "BTC", 10L);
        ledger.lockFunds("lock-1", 10L, "USD", 50_000L); // Too small for 100,000 trade!
        ledger.lockFunds("lock-2", 20L, "BTC", 2L);

        final TradeExecutedMessage trade = new TradeExecutedMessage(
                "sym-1-trade-2", 2L, 1, 101L, 102L, 10L, 20L, 102L, 101L, 50_000L, 2L, "BUY", 100L, 2L);

        assertThrows(InsufficientFundsException.class, () -> ledger.settleTrade(trade));
        assertEquals(50_000L, ledger.getBalance(10L, "USD").locked());
        assertEquals(2L, ledger.getBalance(20L, "BTC").locked());
        assertTrue(new ReconciliationWorker(ledger).reconcile().balanced());
    }

    @Test
    void reconciliationDetectsSyntheticBalanceDrift() {
        final DoubleEntryLedgerService ledger = new DoubleEntryLedgerService(List.of(BTC_USD));
        ledger.deposit("dep-1", 10L, "USD", 1_000L);
        ledger.corruptBalanceForTest(10L, "USD", 1_001L);

        final ReconciliationWorker.ReconciliationReport report = new ReconciliationWorker(ledger).reconcile();
        assertFalse(report.balanced());
        assertEquals(1, report.findings().size());
        assertEquals("ACCOUNT_DRIFT", report.findings().get(0).scope());
        assertEquals(1_000L, report.findings().get(0).expected().longValueExact());
        assertEquals(1_001L, report.findings().get(0).actual().longValueExact());
    }

    @Test
    void aDepositThatWouldExceedTheAccountLimitIsRefusedAndStaysDeliverable() {
        final long max = com.vortex.contracts.AmountLimits.MAX_ACCOUNT_BALANCE;
        final DoubleEntryLedgerService ledger = new DoubleEntryLedgerService(List.of(BTC_USD));
        ledger.deposit("dep-1", 10L, "USD", max - 10L);
        ledger.lockFunds("lock-1", 10L, "USD", max - 20L);
        org.junit.jupiter.api.Assertions.assertThrows(AccountLimitExceededException.class,
                () -> ledger.deposit("dep-2", 10L, "USD", 11L));
        assertEquals(10L, ledger.getBalance(10L, "USD").available());
        ledger.deposit("dep-2", 10L, "USD", 10L); // the refused event id was not consumed
        assertEquals(20L, ledger.getBalance(10L, "USD").available());
        assertEquals(max - 20L, ledger.getBalance(10L, "USD").locked());
    }

    /** H1 / M1 (third review), in the in-memory twin: a redelivery with other content stops instead of being skipped. */
    @Test
    void anEventIdAppliedBeforeWithOtherContentIsRefusedNotSkipped() {
        final DoubleEntryLedgerService ledger = new DoubleEntryLedgerService(List.of(BTC_USD));
        ledger.deposit("dep-1", 10L, "USD", 500_000L);
        ledger.deposit("dep-1", 10L, "USD", 500_000L); // the same deposit: a no-op
        assertThrows(LedgerEventMismatchException.class, () -> ledger.deposit("dep-1", 10L, "USD", 1L));
        assertThrows(LedgerEventMismatchException.class, () -> ledger.deposit("dep-1", 11L, "USD", 500_000L));
        ledger.deposit("dep-2", 20L, "BTC", 10L);
        ledger.lockFunds("lock-1", 10L, "USD", 200_000L);
        ledger.lockFunds("lock-1", 10L, "USD", 200_000L);
        assertThrows(LedgerEventMismatchException.class, () -> ledger.lockFunds("lock-1", 10L, "USD", 200_001L));
        ledger.lockFunds("lock-2", 20L, "BTC", 4L);
        final TradeExecutedMessage trade = new TradeExecutedMessage(
                "sym-1-trade-1", 1L, 1, 101L, 102L, 10L, 20L, 102L, 101L, 50_000L, 4L, "BUY", 100L, 1L);
        assertEquals(SettlementResult.SETTLED, ledger.settleTrade(trade));
        // The same id from an engine that numbers its trades from 1 again: another trade.
        final TradeExecutedMessage regression = new TradeExecutedMessage(
                "sym-1-trade-1", 1L, 1, 901L, 902L, 10L, 20L, 902L, 901L, 50_000L, 1L, "BUY", 100L, 1L);
        assertThrows(LedgerEventMismatchException.class, () -> ledger.settleTrade(regression));
        // A deposit under an engine event id is a deposit, not "already processed".
        ledger.deposit("sym-1-trade-1", 10L, "USD", 7L);
        assertEquals(300_007L, ledger.getBalance(10L, "USD").available());
    }
}
