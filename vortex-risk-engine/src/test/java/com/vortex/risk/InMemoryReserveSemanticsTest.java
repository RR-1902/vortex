package com.vortex.risk;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertThrows;

/** {@link ReserveSemanticsChecks} against the in-memory mirror of the Lua scripts. */
class InMemoryReserveSemanticsTest {
    private final AtomicInMemoryBalanceHoldStore store = new AtomicInMemoryBalanceHoldStore();

    @Test
    void reusingAnIdWithADifferentAmountAccountOrAssetIsAConflict() {
        ReserveSemanticsChecks.reusingAnIdWithADifferentAmountAccountOrAssetIsAConflict(store, 1_000L);
    }

    @Test
    void aPartlySpentHoldIsStillRecognisedByItsOriginalAmount() {
        ReserveSemanticsChecks.aPartlySpentHoldIsStillRecognisedByItsOriginalAmount(store, 2_000L);
    }

    @Test
    void aFinishedOrdersIdIsNeverReservedAgain() {
        ReserveSemanticsChecks.aFinishedOrdersIdIsNeverReservedAgain(store, 3_000L);
    }

    @Test
    void anInsufficientFundsDecisionIsStickyForThatId() {
        ReserveSemanticsChecks.anInsufficientFundsDecisionIsStickyForThatId(store, 4_000L);
    }

    @Test
    void creditAvailableOnceCreditsOncePerEventId() {
        ReserveSemanticsChecks.creditAvailableOnceCreditsOncePerEventId(store, 5_000L);
        assertThrows(IllegalArgumentException.class, () -> store.creditAvailableOnce("bad", 1L, "USD", 0L));
    }
}
