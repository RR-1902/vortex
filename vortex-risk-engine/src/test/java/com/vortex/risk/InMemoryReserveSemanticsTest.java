package com.vortex.risk;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertThrows;

/** {@link ReserveSemanticsChecks} against the in-memory mirror of the Lua scripts. */
class InMemoryReserveSemanticsTest {
    private final AtomicInMemoryBalanceHoldStore store = new AtomicInMemoryBalanceHoldStore();
    private final TestFunds funds = new TestFunds(store, 900, 9_999L);

    @Test
    void reusingAnIdWithADifferentAmountAccountOrAssetIsAConflict() {
        ReserveSemanticsChecks.reusingAnIdWithADifferentAmountAccountOrAssetIsAConflict(store, funds, 1_000L);
    }

    @Test
    void aPartlySpentHoldIsStillRecognisedByItsOriginalAmount() {
        ReserveSemanticsChecks.aPartlySpentHoldIsStillRecognisedByItsOriginalAmount(store, funds, 2_000L);
    }

    @Test
    void aFinishedOrdersIdIsNeverReservedAgain() {
        ReserveSemanticsChecks.aFinishedOrdersIdIsNeverReservedAgain(store, funds, 3_000L);
    }

    @Test
    void anInsufficientFundsDecisionIsStickyForThatId() {
        ReserveSemanticsChecks.anInsufficientFundsDecisionIsStickyForThatId(store, funds, 4_000L);
    }

    @Test
    void creditAvailableOnceCreditsOncePerEventId() {
        ReserveSemanticsChecks.creditAvailableOnceCreditsOncePerEventId(store, 5_000L);
        assertThrows(IllegalArgumentException.class, () -> store.creditAvailableOnce("bad", 1L, "USD", 0L));
    }

    @Test
    void aTradeIsAppliedOncePerSymbolInTradeIdOrder() {
        ReserveSemanticsChecks.aTradeIsAppliedOncePerSymbolInTradeIdOrder(store, funds, 6_000L, 7, 8);
        assertThrows(IllegalArgumentException.class,
                () -> store.applyTrade(7, 0L, 1L, 2L, 3L, 4L, "USD", "BTC", 1L, 1L));
        assertThrows(IllegalArgumentException.class,
                () -> store.applyTrade(7, 1L << 50, 1L, 2L, 3L, 4L, "USD", "BTC", 0L, 1L));
    }

    @Test
    void askingForMoreThanAHoldHasTakesExactlyTheHold() {
        ReserveSemanticsChecks.askingForMoreThanAHoldHasTakesExactlyTheHold(store, funds, 7_000L, 100L);
        ReserveSemanticsChecks.askingForMoreThanAHoldHasTakesExactlyTheHold(store, funds, 7_100L, 1L << 53);
    }

    @Test
    void aHoldOneUnitAboveTheBalanceIsRefused() {
        ReserveSemanticsChecks.aHoldOneUnitAboveTheBalanceIsRefused(store, funds, 8_000L, 1L << 53);
        ReserveSemanticsChecks.aHoldOneUnitAboveTheBalanceIsRefused(store, funds, 8_100L,
                com.vortex.contracts.AmountLimits.MAX_ACCOUNT_BALANCE);
    }

    @Test
    void aTradeAheadOfTheNextIdIsAGapAndIsNotApplied() {
        ReserveSemanticsChecks.aTradeAheadOfTheNextIdIsAGapAndIsNotApplied(store, funds, 9_000L, 11, 12);
    }

    @Test
    void aTradeCreditBeyondTheAccountLimitIsRefusedBeforeAnythingIsWritten() {
        ReserveSemanticsChecks.aTradeCreditBeyondTheAccountLimitIsRefusedBeforeAnythingIsWritten(store, funds,
                10_000L, 13);
    }

    @Test
    void aDepositBeyondTheAccountLimitIsRefusedAndStaysDeliverable() {
        ReserveSemanticsChecks.aDepositBeyondTheAccountLimitIsRefusedAndStaysDeliverable(store, funds, 11_000L);
    }

    @Test
    void aDifferentTradeUnderTheMarksIdIsAMismatchNotARedelivery() {
        ReserveSemanticsChecks.aDifferentTradeUnderTheMarksIdIsAMismatchNotARedelivery(store, funds, 12_000L, 13);
    }
}
