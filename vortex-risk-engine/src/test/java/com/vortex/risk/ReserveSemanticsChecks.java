package com.vortex.risk;

import com.vortex.risk.BalanceHoldStore.Balance;
import com.vortex.risk.BalanceHoldStore.ReserveStatus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The reserve / credit-once contract, written once and run against both implementations: the in-memory store
 * ({@link InMemoryReserveSemanticsTest}) and the real Lua scripts ({@link RedisBalanceHoldStoreLiveTest}).
 * Each check uses its own accounts and order ids starting at {@code base}, so checks can share one store.
 */
final class ReserveSemanticsChecks {
    private ReserveSemanticsChecks() {
    }

    /** The attack: cancel order X and resubmit X much larger while the old hold still exists. */
    static void reusingAnIdWithADifferentAmountAccountOrAssetIsAConflict(final BalanceHoldStore store, final long base) {
        final long acct = base + 1, other = base + 2, order = base + 1;
        store.creditAvailable(acct, "USD", 1_000L);
        store.creditAvailable(acct, "BTC", 1_000L);
        store.creditAvailable(other, "USD", 1_000L);
        assertEquals(ReserveStatus.RESERVED, store.reserve(order, acct, "USD", 100L).status());

        final var bigger = store.reserve(order, acct, "USD", 900L);
        assertEquals(ReserveStatus.ORDER_ID_CONFLICT, bigger.status());
        assertFalse(bigger.accepted(), "a conflicting reuse must not count as funded");
        assertEquals(ReserveStatus.ORDER_ID_CONFLICT, store.reserve(order, acct, "USD", 99L).status());
        assertEquals(ReserveStatus.ORDER_ID_CONFLICT, store.reserve(order, other, "USD", 100L).status());
        assertEquals(ReserveStatus.ORDER_ID_CONFLICT, store.reserve(order, acct, "BTC", 100L).status());

        assertEquals(new Balance(900L, 100L), store.getBalance(acct, "USD"), "only the first reserve moved funds");
        assertEquals(new Balance(1_000L, 0L), store.getBalance(acct, "BTC"));
        assertEquals(new Balance(1_000L, 0L), store.getBalance(other, "USD"));
        // The original hold is intact: exactly 100 comes back.
        assertEquals(100L, store.release(order, 0L).releasedAmount());
    }

    /** A hold that trades have partly spent still answers to its original amount, not its remainder. */
    static void aPartlySpentHoldIsStillRecognisedByItsOriginalAmount(final BalanceHoldStore store, final long base) {
        final long acct = base + 11, order = base + 11;
        store.creditAvailable(acct, "USD", 1_000L);
        assertEquals(ReserveStatus.RESERVED, store.reserve(order, acct, "USD", 100L).status());
        assertEquals(40L, store.consume(order, 40L).consumedAmount());

        assertEquals(ReserveStatus.DUPLICATE_IDEMPOTENT, store.reserve(order, acct, "USD", 100L).status());
        assertEquals(ReserveStatus.ORDER_ID_CONFLICT, store.reserve(order, acct, "USD", 60L).status(),
                "the live remainder (60) is not the order's amount");
        assertEquals(new Balance(900L, 60L), store.getBalance(acct, "USD"));
    }

    /** Once the hold is gone the id is spent: the same reservation is reported, never made again. */
    static void aFinishedOrdersIdIsNeverReservedAgain(final BalanceHoldStore store, final long base) {
        final long acct = base + 21, released = base + 21, filled = base + 22;
        store.creditAvailable(acct, "USD", 1_000L);

        assertEquals(ReserveStatus.RESERVED, store.reserve(released, acct, "USD", 100L).status());
        assertEquals(100L, store.release(released, 0L).releasedAmount());
        final var again = store.reserve(released, acct, "USD", 100L);
        assertEquals(ReserveStatus.ALREADY_PROCESSED, again.status());
        assertFalse(again.accepted(), "no hold backs the order now, so it is not 'accepted'");
        assertEquals(ReserveStatus.ORDER_ID_CONFLICT, store.reserve(released, acct, "USD", 900L).status(),
                "a finished id cannot be reused for a different order either");

        assertEquals(ReserveStatus.RESERVED, store.reserve(filled, acct, "USD", 250L).status());
        assertEquals(250L, store.consume(filled, 250L).consumedAmount()); // fully spent by trades
        assertEquals(ReserveStatus.ALREADY_PROCESSED, store.reserve(filled, acct, "USD", 250L).status());

        assertEquals(new Balance(750L, 0L), store.getBalance(acct, "USD"), "nothing was locked a second time");
    }

    /** The funds decision for an id is made once, so two resumers of one request cannot disagree. */
    static void anInsufficientFundsDecisionIsStickyForThatId(final BalanceHoldStore store, final long base) {
        final long acct = base + 31, order = base + 31, fresh = base + 32;
        store.creditAvailable(acct, "USD", 100L);
        assertEquals(ReserveStatus.INSUFFICIENT_FUNDS, store.reserve(order, acct, "USD", 500L).status());

        store.creditAvailable(acct, "USD", 900L); // a deposit lands
        assertEquals(ReserveStatus.INSUFFICIENT_FUNDS, store.reserve(order, acct, "USD", 500L).status(),
                "the same id must get the same answer");
        assertEquals(new Balance(1_000L, 0L), store.getBalance(acct, "USD"));
        assertEquals(ReserveStatus.ORDER_ID_CONFLICT, store.reserve(order, acct, "USD", 1L).status());
        assertEquals(ReserveStatus.RESERVED, store.reserve(fresh, acct, "USD", 500L).status(),
                "a new order id decides afresh");
    }

    static void creditAvailableOnceCreditsOncePerEventId(final BalanceHoldStore store, final long base) {
        final long acct = base + 41;
        final String event = "dep-" + base;
        assertTrue(store.creditAvailableOnce(event, acct, "USD", 700L));
        assertFalse(store.creditAvailableOnce(event, acct, "USD", 700L), "a redelivered deposit must not credit");
        assertFalse(store.creditAvailableOnce(event, acct, "USD", 999L));
        assertEquals(new Balance(700L, 0L), store.getBalance(acct, "USD"));
        assertTrue(store.creditAvailableOnce(event + "-2", acct, "USD", 1L));
        assertEquals(new Balance(701L, 0L), store.getBalance(acct, "USD"));
    }
}
