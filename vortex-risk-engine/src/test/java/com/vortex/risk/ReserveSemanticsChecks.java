package com.vortex.risk;

import com.vortex.risk.BalanceHoldStore.Balance;
import com.vortex.contracts.AmountLimits;
import com.vortex.risk.BalanceHoldStore.ReserveStatus;
import com.vortex.risk.BalanceHoldStore.TradeResult;
import com.vortex.risk.BalanceHoldStore.TradeStatus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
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

        assertTrue(store.applyTrade(symbolA, tradeA5, buyOrder, sellOrder, buyer, seller, "USD", "BTC", 300L, 3L).applied());
        final Balance buyerUsd = new Balance(0L, 700L), sellerUsd = new Balance(300L, 0L);
        final Balance buyerBtc = new Balance(3L, 0L), sellerBtc = new Balance(0L, 7L);
        assertEquals(buyerUsd, store.getBalance(buyer, "USD"));
        assertEquals(sellerUsd, store.getBalance(seller, "USD"));
        assertEquals(buyerBtc, store.getBalance(buyer, "BTC"));
        assertEquals(sellerBtc, store.getBalance(seller, "BTC"));

        // Redelivered: the same id, then a full replay that starts below it. Neither moves anything.
        assertEquals(TradeStatus.ALREADY_APPLIED, store.applyTrade(symbolA, tradeA5, buyOrder, sellOrder, buyer, seller, "USD", "BTC", 300L, 3L).status());
        assertEquals(TradeStatus.ALREADY_APPLIED, store.applyTrade(symbolA, tradeA4, buyOrder, sellOrder, buyer, seller, "USD", "BTC", 300L, 3L).status(),
                "a trade id below the symbol's high-water mark was applied before and must be skipped");
        assertEquals(buyerUsd, store.getBalance(buyer, "USD"));
        assertEquals(sellerUsd, store.getBalance(seller, "USD"));
        assertEquals(buyerBtc, store.getBalance(buyer, "BTC"));
        assertEquals(sellerBtc, store.getBalance(seller, "BTC"));

        // Another symbol has its own mark: a numerically smaller trade id there is new.
        final long tradeB1 = ((long) symbolB << 40) | 1L;
        assertTrue(store.applyTrade(symbolB, tradeB1, buyOrder, sellOrder, buyer, seller, "USD", "BTC", 100L, 1L).applied());
        assertEquals(TradeStatus.ALREADY_APPLIED, store.applyTrade(symbolB, tradeB1, buyOrder, sellOrder, buyer, seller, "USD", "BTC", 100L, 1L).status());
        assertEquals(new Balance(0L, 600L), store.getBalance(buyer, "USD"));
        assertEquals(new Balance(400L, 0L), store.getBalance(seller, "USD"));

        // And the first symbol carries on from its own mark, unaffected by the other.
        assertTrue(store.applyTrade(symbolA, tradeA6, buyOrder, sellOrder, buyer, seller, "USD", "BTC", 600L, 6L).applied());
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

    /**
     * Trade ids are consecutive per symbol, so the next trade is exactly "mark + 1". One further ahead means the
     * trades in between never arrived: it must not be applied and must not move the mark, or the missing trades
     * would be skipped as "already applied" when they come (the engine replays them after a restart).
     * Covers: the first trade ever for a symbol, an ordinary redelivery, a replay interleaved with new trades,
     * and a second symbol with its own mark. {@code symbolA} and {@code symbolB} must be unused.
     */
    static void aTradeAheadOfTheNextIdIsAGapAndIsNotApplied(final BalanceHoldStore store, final TestFunds funds,
                                                           final long base, final int symbolA, final int symbolB) {
        final long buyer = base + 81, seller = base + 82, buyOrder = base + 81, sellOrder = base + 82;
        funds.fund(buyer, "USD", 1_000L);
        funds.fund(seller, "BTC", 10L);
        assertEquals(ReserveStatus.RESERVED, store.reserve(buyOrder, buyer, "USD", 1_000L).status());
        assertEquals(ReserveStatus.RESERVED, store.reserve(sellOrder, seller, "BTC", 10L).status());
        final long a = (long) symbolA << 40, b = (long) symbolB << 40;

        // No mark yet: whatever comes first is accepted, also when it is not n = 1 (a store that starts
        // mid-stream, e.g. one upgraded to this version or rebuilt, has nothing to compare with).
        assertEquals(new TradeResult(TradeStatus.APPLIED, a | 99L),
                store.applyTrade(symbolA, a | 99L, buyOrder, sellOrder, buyer, seller, "USD", "BTC", 100L, 1L));
        final Balance buyerUsd = new Balance(0L, 900L), sellerUsd = new Balance(100L, 0L);

        // The log holds 99, 101: trade 100's batch failed, a later batch was delivered. NOT applied, mark stays.
        final TradeResult gap =
                store.applyTrade(symbolA, a | 101L, buyOrder, sellOrder, buyer, seller, "USD", "BTC", 100L, 1L);
        assertEquals(new TradeResult(TradeStatus.GAP, a | 99L), gap);
        assertFalse(gap.applied());
        assertEquals(buyerUsd, store.getBalance(buyer, "USD"), "a gap must not move anything");
        assertEquals(sellerUsd, store.getBalance(seller, "USD"));
        assertEquals(new Balance(0L, 9L), store.getBalance(seller, "BTC"));
        // ... and asking again gives the same answer: the refusal changed no state.
        assertEquals(TradeStatus.GAP,
                store.applyTrade(symbolA, a | 101L, buyOrder, sellOrder, buyer, seller, "USD", "BTC", 100L, 1L).status());
        assertEquals(TradeStatus.GAP,
                store.applyTrade(symbolA, a | 5_000L, buyOrder, sellOrder, buyer, seller, "USD", "BTC", 100L, 1L).status());

        // The engine restarts and replays from its snapshot: 98 and 99 again (skipped), then 100 (new), then
        // 101 again, which now is the next one.
        assertEquals(new TradeResult(TradeStatus.ALREADY_APPLIED, a | 99L),
                store.applyTrade(symbolA, a | 98L, buyOrder, sellOrder, buyer, seller, "USD", "BTC", 100L, 1L));
        assertEquals(TradeStatus.ALREADY_APPLIED,
                store.applyTrade(symbolA, a | 99L, buyOrder, sellOrder, buyer, seller, "USD", "BTC", 100L, 1L).status());
        assertTrue(store.applyTrade(symbolA, a | 100L, buyOrder, sellOrder, buyer, seller, "USD", "BTC", 200L, 2L).applied());
        assertTrue(store.applyTrade(symbolA, a | 101L, buyOrder, sellOrder, buyer, seller, "USD", "BTC", 100L, 1L).applied());
        assertEquals(new Balance(0L, 600L), store.getBalance(buyer, "USD"));
        assertEquals(new Balance(400L, 0L), store.getBalance(seller, "USD"));

        // A second symbol, interleaved: its own mark, its own gap; neither disturbs the other.
        assertTrue(store.applyTrade(symbolB, b | 1L, buyOrder, sellOrder, buyer, seller, "USD", "BTC", 100L, 1L).applied());
        assertEquals(new TradeResult(TradeStatus.GAP, b | 1L),
                store.applyTrade(symbolB, b | 3L, buyOrder, sellOrder, buyer, seller, "USD", "BTC", 100L, 1L));
        assertTrue(store.applyTrade(symbolA, a | 102L, buyOrder, sellOrder, buyer, seller, "USD", "BTC", 100L, 1L).applied());
        assertTrue(store.applyTrade(symbolB, b | 2L, buyOrder, sellOrder, buyer, seller, "USD", "BTC", 100L, 1L).applied());
        assertTrue(store.applyTrade(symbolB, b | 3L, buyOrder, sellOrder, buyer, seller, "USD", "BTC", 100L, 1L).applied());
        // A redelivery of the whole tail after a consumer restart: every one already applied, none a gap.
        for (long n = 99L; n <= 102L; n++) {
            assertEquals(TradeStatus.ALREADY_APPLIED, store.applyTrade(symbolA, a | n, buyOrder, sellOrder, buyer,
                    seller, "USD", "BTC", 100L, 1L).status());
        }
        assertEquals(new Balance(0L, 200L), store.getBalance(buyer, "USD"));
        assertEquals(new Balance(800L, 0L), store.getBalance(seller, "USD"));
        assertEquals(new Balance(8L, 0L), store.getBalance(buyer, "BTC"));
        assertEquals(new Balance(0L, 2L), store.getBalance(seller, "BTC"));
    }

    /**
     * A trade whose credit would take either side above the account limit is refused with its own status and
     * writes nothing: no credit to the other side, no hold spent, and the mark does not move (so the trade is
     * still the next one once the cause is removed). {@code symbol} must be unused.
     */
    static void aTradeCreditBeyondTheAccountLimitIsRefusedBeforeAnythingIsWritten(
            final BalanceHoldStore store, final TestFunds funds, final long base, final int symbol) {
        final long max = AmountLimits.MAX_ACCOUNT_BALANCE;
        final long buyer = base + 91, seller = base + 92, buyOrder = base + 91, sellOrder = base + 92;
        funds.fund(buyer, "USD", 1_000L);
        funds.fund(seller, "BTC", 10L);
        funds.fund(seller, "USD", max - 50L); // the seller is 50 below the limit in the quote asset
        assertEquals(ReserveStatus.RESERVED, store.reserve(buyOrder, buyer, "USD", 1_000L).status());
        assertEquals(ReserveStatus.RESERVED, store.reserve(sellOrder, seller, "BTC", 10L).status());
        final long t1 = ((long) symbol << 40) | 1L;

        final TradeResult refused =
                store.applyTrade(symbol, t1, buyOrder, sellOrder, buyer, seller, "USD", "BTC", 51L, 1L);
        assertEquals(new TradeResult(TradeStatus.BALANCE_LIMIT_EXCEEDED, 0L), refused);
        assertEquals(new Balance(max - 50L, 0L), store.getBalance(seller, "USD"));
        assertEquals(new Balance(0L, 1_000L), store.getBalance(buyer, "USD"), "the buy hold was not spent");
        assertEquals(new Balance(0L, 0L), store.getBalance(buyer, "BTC"), "the other side was not credited");
        assertEquals(new Balance(0L, 10L), store.getBalance(seller, "BTC"));

        // Exactly up to the limit is fine, and the trade id is still the next one.
        assertEquals(new TradeResult(TradeStatus.APPLIED, t1),
                store.applyTrade(symbol, t1, buyOrder, sellOrder, buyer, seller, "USD", "BTC", 50L, 1L));
        assertEquals(new Balance(max, 0L), store.getBalance(seller, "USD"));
        assertEquals(new Balance(0L, 950L), store.getBalance(buyer, "USD"));
        assertEquals(new TradeResult(TradeStatus.BALANCE_LIMIT_EXCEEDED, t1),
                store.applyTrade(symbol, t1 + 1L, buyOrder, sellOrder, buyer, seller, "USD", "BTC", 1L, 1L));
    }

    /**
     * H1 (third review): a different trade under the id of the symbol's last applied trade is a trade id used
     * twice (an engine numbering from 1 again), not a redelivery. It is refused with its own status and moves
     * nothing; the real redelivery is still ALREADY_APPLIED. {@code symbol} must be unused.
     */
    static void aDifferentTradeUnderTheMarksIdIsAMismatchNotARedelivery(final BalanceHoldStore store,
                                                                       final TestFunds funds, final long base,
                                                                       final int symbol) {
        final long buyer = base + 71, seller = base + 72, buyOrder = base + 71, sellOrder = base + 72;
        funds.fund(buyer, "USD", 1_000L);
        funds.fund(seller, "BTC", 10L);
        assertEquals(ReserveStatus.RESERVED, store.reserve(buyOrder, buyer, "USD", 1_000L).status());
        assertEquals(ReserveStatus.RESERVED, store.reserve(sellOrder, seller, "BTC", 10L).status());
        final long t1 = ((long) symbol << 40) | 1L;
        assertTrue(store.applyTrade(symbol, t1, buyOrder, sellOrder, buyer, seller, "USD", "BTC", 100L, 1L).applied());
        final Balance buyerUsd = store.getBalance(buyer, "USD"), sellerUsd = store.getBalance(seller, "USD");

        assertEquals(new TradeResult(TradeStatus.MISMATCH, t1),
                store.applyTrade(symbol, t1, buyOrder, sellOrder, buyer, seller, "USD", "BTC", 200L, 2L), "other amounts");
        assertEquals(TradeStatus.MISMATCH,
                store.applyTrade(symbol, t1, buyOrder + 1, sellOrder, buyer, seller, "USD", "BTC", 100L, 1L).status(),
                "another order");
        assertEquals(TradeStatus.MISMATCH,
                store.applyTrade(symbol, t1, buyOrder, sellOrder, seller, buyer, "USD", "BTC", 100L, 1L).status(),
                "other accounts");
        assertEquals(buyerUsd, store.getBalance(buyer, "USD"), "a mismatch moves nothing");
        assertEquals(sellerUsd, store.getBalance(seller, "USD"));
        assertEquals(TradeStatus.ALREADY_APPLIED,
                store.applyTrade(symbol, t1, buyOrder, sellOrder, buyer, seller, "USD", "BTC", 100L, 1L).status(),
                "the same trade again is a redelivery");
        assertTrue(store.applyTrade(symbol, t1 + 1, buyOrder, sellOrder, buyer, seller, "USD", "BTC", 100L, 1L).applied(),
                "and the next trade still follows");
    }

    /** A deposit above the limit throws, credits nothing, and can be delivered again once there is room. */
    static java.util.List<String> aDepositBeyondTheAccountLimitIsRefusedAndStaysDeliverable(
            final BalanceHoldStore store, final TestFunds funds, final long base) {
        final long max = AmountLimits.MAX_ACCOUNT_BALANCE;
        final long acct = base + 95, order = base + 95;
        final String event = "limit-" + base;
        funds.fund(acct, "USD", max - 5L);
        assertThrows(BalanceLimitExceededException.class, () -> store.creditAvailableOnce(event, acct, "USD", 6L));
        assertEquals(new Balance(max - 5L, 0L), store.getBalance(acct, "USD"));
        // Locked funds count towards the limit too.
        assertEquals(ReserveStatus.RESERVED, store.reserve(order, acct, "USD", max - 5L).status());
        assertThrows(BalanceLimitExceededException.class, () -> store.creditAvailableOnce(event, acct, "USD", 6L));
        assertEquals(new Balance(0L, max - 5L), store.getBalance(acct, "USD"));
        // The refusal did not use up the event id: the same deposit, now within the limit, is credited once.
        assertTrue(store.creditAvailableOnce(event, acct, "USD", 5L));
        assertFalse(store.creditAvailableOnce(event, acct, "USD", 5L));
        assertEquals(new Balance(5L, max - 5L), store.getBalance(acct, "USD"));
        return java.util.List.of(event);
    }
}
