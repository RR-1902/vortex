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
 * Funds arrive and holds are spent through {@link TestFunds}, i.e. the way they do in production: by a deposit
 * event and by a trade.
 */
final class ReserveSemanticsChecks {
    private ReserveSemanticsChecks() {
    }

    /** The attack: cancel order X and resubmit X much larger while the old hold still exists. */
    static void reusingAnIdWithADifferentAmountAccountOrAssetIsAConflict(final BalanceHoldStore store, final TestFunds funds, final long base) {
        final long acct = base + 1, other = base + 2, order = base + 1;
        funds.fund(acct, "USD", 1_000L);
        funds.fund(acct, "BTC", 1_000L);
        funds.fund(other, "USD", 1_000L);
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
    static void aPartlySpentHoldIsStillRecognisedByItsOriginalAmount(final BalanceHoldStore store, final TestFunds funds, final long base) {
        final long acct = base + 11, order = base + 11;
        funds.fund(acct, "USD", 1_000L);
        assertEquals(ReserveStatus.RESERVED, store.reserve(order, acct, "USD", 100L).status());
        funds.spend(order, acct, "USD", 40L);

        assertEquals(ReserveStatus.DUPLICATE_IDEMPOTENT, store.reserve(order, acct, "USD", 100L).status());
        assertEquals(ReserveStatus.ORDER_ID_CONFLICT, store.reserve(order, acct, "USD", 60L).status(),
                "the live remainder (60) is not the order's amount");
        assertEquals(new Balance(900L, 60L), store.getBalance(acct, "USD"));
    }

    /** Once the hold is gone the id is spent: the same reservation is reported, never made again. */
    static void aFinishedOrdersIdIsNeverReservedAgain(final BalanceHoldStore store, final TestFunds funds, final long base) {
        final long acct = base + 21, released = base + 21, filled = base + 22;
        funds.fund(acct, "USD", 1_000L);

        assertEquals(ReserveStatus.RESERVED, store.reserve(released, acct, "USD", 100L).status());
        assertEquals(100L, store.release(released, 0L).releasedAmount());
        final var again = store.reserve(released, acct, "USD", 100L);
        assertEquals(ReserveStatus.ALREADY_PROCESSED, again.status());
        assertFalse(again.accepted(), "no hold backs the order now, so it is not 'accepted'");
        assertEquals(ReserveStatus.ORDER_ID_CONFLICT, store.reserve(released, acct, "USD", 900L).status(),
                "a finished id cannot be reused for a different order either");

        assertEquals(ReserveStatus.RESERVED, store.reserve(filled, acct, "USD", 250L).status());
        funds.spend(filled, acct, "USD", 250L); // fully spent by trades
        assertEquals(ReserveStatus.ALREADY_PROCESSED, store.reserve(filled, acct, "USD", 250L).status());

        assertEquals(new Balance(750L, 0L), store.getBalance(acct, "USD"), "nothing was locked a second time");
    }

    /** The funds decision for an id is made once, so two resumers of one request cannot disagree. */
    static void anInsufficientFundsDecisionIsStickyForThatId(final BalanceHoldStore store, final TestFunds funds, final long base) {
        final long acct = base + 31, order = base + 31, fresh = base + 32;
        funds.fund(acct, "USD", 100L);
        assertEquals(ReserveStatus.INSUFFICIENT_FUNDS, store.reserve(order, acct, "USD", 500L).status());

        funds.fund(acct, "USD", 900L); // a deposit lands
        assertEquals(ReserveStatus.INSUFFICIENT_FUNDS, store.reserve(order, acct, "USD", 500L).status(),
                "the same id must get the same answer");
        assertEquals(new Balance(1_000L, 0L), store.getBalance(acct, "USD"));
        assertEquals(ReserveStatus.ORDER_ID_CONFLICT, store.reserve(order, acct, "USD", 1L).status());
        assertEquals(ReserveStatus.RESERVED, store.reserve(fresh, acct, "USD", 500L).status(),
                "a new order id decides afresh");
    }

    /** Returns the event ids it used, so a live test can delete their (permanent) markers. */
    static java.util.List<String> creditAvailableOnceCreditsOncePerEventId(final BalanceHoldStore store,
                                                                           final long base) {
        final long acct = base + 41;
        final String event = "dep-" + base;
        assertTrue(store.creditAvailableOnce(event, acct, "USD", 700L));
        assertFalse(store.creditAvailableOnce(event, acct, "USD", 700L), "a redelivered deposit must not credit");
        assertFalse(store.creditAvailableOnce(event, acct, "USD", 999L));
        assertEquals(new Balance(700L, 0L), store.getBalance(acct, "USD"));
        assertTrue(store.creditAvailableOnce(event + "-2", acct, "USD", 1L));
        assertEquals(new Balance(701L, 0L), store.getBalance(acct, "USD"));
        return java.util.List.of(event, event + "-2");
    }

    /**
     * A trade is applied once however often and however late it is delivered again, an older trade id is
     * skipped, and symbols keep separate high-water marks. {@code symbolA} and {@code symbolB} must be unused.
     */
    static void aTradeIsAppliedOncePerSymbolInTradeIdOrder(final BalanceHoldStore store, final TestFunds funds,
                                                           final long base, final int symbolA, final int symbolB) {
        final long buyer = base + 51, seller = base + 52, buyOrder = base + 51, sellOrder = base + 52;
        funds.fund(buyer, "USD", 1_000L);
        funds.fund(seller, "BTC", 10L);
        assertEquals(ReserveStatus.RESERVED, store.reserve(buyOrder, buyer, "USD", 1_000L).status());
        assertEquals(ReserveStatus.RESERVED, store.reserve(sellOrder, seller, "BTC", 10L).status());
        final long tradeA5 = ((long) symbolA << 40) | 5L, tradeA6 = tradeA5 + 1, tradeA4 = tradeA5 - 1;

        assertTrue(store.applyTrade(symbolA, tradeA5, buyOrder, sellOrder, buyer, seller, "USD", "BTC", 300L, 3L));
        final Balance buyerUsd = new Balance(0L, 700L), sellerUsd = new Balance(300L, 0L);
        final Balance buyerBtc = new Balance(3L, 0L), sellerBtc = new Balance(0L, 7L);
        assertEquals(buyerUsd, store.getBalance(buyer, "USD"));
        assertEquals(sellerUsd, store.getBalance(seller, "USD"));
        assertEquals(buyerBtc, store.getBalance(buyer, "BTC"));
        assertEquals(sellerBtc, store.getBalance(seller, "BTC"));

        // Redelivered: the same id, then a full replay that starts below it. Neither moves anything.
        assertFalse(store.applyTrade(symbolA, tradeA5, buyOrder, sellOrder, buyer, seller, "USD", "BTC", 300L, 3L));
        assertFalse(store.applyTrade(symbolA, tradeA4, buyOrder, sellOrder, buyer, seller, "USD", "BTC", 300L, 3L),
                "a trade id below the symbol's high-water mark was applied before and must be skipped");
        assertEquals(buyerUsd, store.getBalance(buyer, "USD"));
        assertEquals(sellerUsd, store.getBalance(seller, "USD"));
        assertEquals(buyerBtc, store.getBalance(buyer, "BTC"));
        assertEquals(sellerBtc, store.getBalance(seller, "BTC"));

        // Another symbol has its own mark: a numerically smaller trade id there is new.
        final long tradeB1 = ((long) symbolB << 40) | 1L;
        assertTrue(store.applyTrade(symbolB, tradeB1, buyOrder, sellOrder, buyer, seller, "USD", "BTC", 100L, 1L));
        assertFalse(store.applyTrade(symbolB, tradeB1, buyOrder, sellOrder, buyer, seller, "USD", "BTC", 100L, 1L));
        assertEquals(new Balance(0L, 600L), store.getBalance(buyer, "USD"));
        assertEquals(new Balance(400L, 0L), store.getBalance(seller, "USD"));

        // And the first symbol carries on from its own mark, unaffected by the other.
        assertTrue(store.applyTrade(symbolA, tradeA6, buyOrder, sellOrder, buyer, seller, "USD", "BTC", 600L, 6L));
        assertEquals(new Balance(0L, 0L), store.getBalance(buyer, "USD"));
        assertEquals(new Balance(1_000L, 0L), store.getBalance(seller, "USD"));
        assertEquals(new Balance(10L, 0L), store.getBalance(buyer, "BTC"));
        assertEquals(new Balance(0L, 0L), store.getBalance(seller, "BTC"));
        assertEquals(ReserveStatus.ALREADY_PROCESSED, store.reserve(buyOrder, buyer, "USD", 1_000L).status(),
                "the hold was spent to zero and is gone");
    }

    /** Asking for more than a hold has takes exactly the hold: by release and by a trade. */
    static void askingForMoreThanAHoldHasTakesExactlyTheHold(final BalanceHoldStore store, final TestFunds funds,
                                                            final long base, final long held) {
        final long acct = base + 61, released = base + 61, traded = base + 62;
        funds.fund(acct, "USD", held);
        assertEquals(ReserveStatus.RESERVED, store.reserve(released, acct, "USD", held).status());
        final var release = store.release(released, held + 1L);
        assertTrue(release.released());
        assertEquals(held, release.releasedAmount());
        assertEquals(new Balance(held, 0L), store.getBalance(acct, "USD"));
        assertEquals(ReserveStatus.ALREADY_PROCESSED, store.reserve(released, acct, "USD", held).status());

        assertEquals(ReserveStatus.RESERVED, store.reserve(traded, acct, "USD", held).status());
        funds.spend(traded, acct, "USD", held + 1L);
        assertEquals(new Balance(0L, 0L), store.getBalance(acct, "USD"), "exactly the hold left the account");
        assertEquals(ReserveStatus.ALREADY_PROCESSED, store.reserve(traded, acct, "USD", held).status());
    }

    /** One unit more than the balance is refused and changes nothing; the balance itself can be reserved. */
    static void aHoldOneUnitAboveTheBalanceIsRefused(final BalanceHoldStore store, final TestFunds funds,
                                                    final long base, final long balance) {
        final long acct = base + 71, tooBig = base + 71, exact = base + 72;
        funds.fund(acct, "USD", balance);
        final var refused = store.reserve(tooBig, acct, "USD", balance + 1L);
        assertEquals(ReserveStatus.INSUFFICIENT_FUNDS, refused.status(), (balance + 1L) + " against " + balance);
        assertEquals(balance, refused.available());
        assertEquals(new Balance(balance, 0L), store.getBalance(acct, "USD"), "a refused hold moves nothing");

        final var reserved = store.reserve(exact, acct, "USD", balance);
        assertEquals(ReserveStatus.RESERVED, reserved.status());
        assertEquals(0L, reserved.available());
        assertEquals(balance, reserved.locked());
        final var back = store.release(exact, 0L);
        assertEquals(balance, back.releasedAmount());
        assertEquals(balance, back.available());
        assertEquals(new Balance(balance, 0L), store.getBalance(acct, "USD"));
    }
}
