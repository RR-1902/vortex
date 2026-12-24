package com.vortex.risk.rebuild;

import com.vortex.contracts.AmountLimits;
import com.vortex.risk.rebuild.LedgerState.AccountBalance;
import com.vortex.risk.rebuild.LedgerState.OpenHold;
import com.vortex.risk.rebuild.LedgerState.SymbolTrades;
import com.vortex.risk.rebuild.RebuildPlan.FloorWrite;
import com.vortex.risk.rebuild.RebuildPlan.HashFieldWrite;
import com.vortex.risk.rebuild.RebuildPlan.HashWrite;
import com.vortex.risk.rebuild.RebuildPlan.StringWrite;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The mapping from ledger rows to the keys the Lua scripts read, and every ledger contradiction it refuses. */
class RebuildPlanTest {
    private static final Instant NOW = Instant.parse("2026-12-21T12:00:00Z");
    private static final Duration TTL = Duration.ofDays(7);
    private static final RebuildPlan.Settings SETTINGS =
            new RebuildPlan.Settings(NOW, TTL, "vortex:order-seq", "vortex:demo-account-seq", 0L);
    private static final long TRADE_7 = (1L << 40) | 7L;

    private static BigDecimal d(final long v) {
        return BigDecimal.valueOf(v);
    }

    private static AccountBalance acct(final long id, final String asset, final long available, final long locked) {
        return new AccountBalance(id, asset, d(available), d(locked));
    }

    private static OpenHold hold(final long order, final long acct, final String asset, final long remaining,
                                 final long bought, final long sold, final Duration age) {
        return new OpenHold(order, acct, asset, d(remaining), d(bought), d(sold), NOW.minus(age));
    }

    private static LedgerState ledger(final List<AccountBalance> accounts, final List<OpenHold> holds) {
        return new LedgerState(accounts, holds, Map.of(1, new SymbolTrades(1, TRADE_7, 7, 0)),
                List.of("demo-2-BTC", "dep-1"), 12L, 2L, List.of());
    }

    private static LedgerState sound() {
        return ledger(List.of(acct(1, "USD", 900, 100), acct(1, "BTC", 5, 0), acct(2, "BTC", 10, 3),
                        acct(2, "USD", 0, 0)),
                List.of(hold(11, 1, "USD", 100, 50, 0, Duration.ofHours(1)),
                        hold(12, 2, "BTC", 3, 0, 2, Duration.ofDays(1))));
    }

    @Test
    void aSoundLedgerBecomesExactlyTheKeysTheScriptsRead() {
        final RebuildPlan plan = RebuildPlan.of(sound(), SETTINGS);
        assertTrue(plan.consistent(), plan.inconsistencies().toString());
        assertEquals(List.of(
                new HashWrite("bal:1:USD", Map.of("available", "900", "locked", "100")),
                new HashWrite("bal:1:BTC", Map.of("available", "5", "locked", "0")),
                new HashWrite("bal:2:BTC", Map.of("available", "10", "locked", "3")),
                new HashWrite("bal:2:USD", Map.of("available", "0", "locked", "0")),
                // amount = what is left; original = what was reserved: left + what the trades spent
                new HashWrite("hold:11", Map.of("accountId", "1", "asset", "USD", "amount", "100", "original", "150")),
                // the tombstone expires when the lost one would have: 7 days after the hold was placed
                new StringWrite("ordseen:11", "R|1|USD|150", TTL.minus(Duration.ofHours(1)).toSeconds()),
                new HashWrite("hold:12", Map.of("accountId", "2", "asset", "BTC", "amount", "3", "original", "5")),
                new StringWrite("ordseen:12", "R|2|BTC|5", TTL.minus(Duration.ofDays(1)).toSeconds()),
                // the mark as apply_trade.lua stores it: 19 digits
                new HashFieldWrite("risk:last-trade", "1", "0000001099511627783"),
                // deposit markers are permanent
                new StringWrite("credited:demo-2-BTC", "1", 0L),
                new StringWrite("credited:dep-1", "1", 0L),
                new FloorWrite("vortex:order-seq", 12L),
                new FloorWrite("vortex:demo-account-seq", 2L)), plan.writes());
        assertEquals(new RebuildPlan.Counts(4, 2, 2, 0, 1, 0, 2, 2), plan.counts());
        assertEquals(12L, plan.orderIdFloor());
        assertTrue(plan.warnings().isEmpty(), plan.warnings().toString());
    }

    @Test
    void theOrderIdFloorCarriesTheMarginAndTheDemoSequenceCanBeLeftAlone() {
        final RebuildPlan plan = RebuildPlan.of(sound(),
                new RebuildPlan.Settings(NOW, TTL, "seq", null, 10_000L));
        assertEquals(10_012L, plan.orderIdFloor());
        assertEquals(List.of(new FloorWrite("seq", 10_012L)),
                plan.writes().stream().filter(w -> w instanceof FloorWrite).toList());
    }

    /** Authoritative: accounts for balances, order_holds per order. When they disagree, neither side is written. */
    @Test
    void lockedThatIsNotTheSumOfTheOpenHoldsIsRefused() {
        final RebuildPlan more = RebuildPlan.of(ledger(List.of(acct(1, "USD", 900, 120)),
                List.of(hold(11, 1, "USD", 100, 0, 0, Duration.ZERO))), SETTINGS);
        assertFalse(more.consistent());
        assertEquals(List.of("account 1 USD: locked 120 but its open holds add up to 100 (accounts and order_holds "
                + "disagree)"), more.inconsistencies());

        final RebuildPlan lockedWithoutHolds = RebuildPlan.of(ledger(List.of(acct(1, "USD", 0, 5)), List.of()), SETTINGS);
        assertEquals(List.of("account 1 USD: locked 5 but its open holds add up to 0 (accounts and order_holds disagree)"),
                lockedWithoutHolds.inconsistencies());
    }

    @Test
    void holdsWithoutAnAccountRowAreRefused() {
        final RebuildPlan plan = RebuildPlan.of(ledger(List.of(),
                List.of(hold(11, 1, "USD", 100, 0, 0, Duration.ZERO))), SETTINGS);
        assertEquals(List.of("account 1 USD: open holds of 100 but no accounts row"), plan.inconsistencies());
    }

    @Test
    void ledgerDriftIsRefused() {
        final LedgerState s = sound();
        final RebuildPlan plan = RebuildPlan.of(new LedgerState(s.accounts(), s.openHolds(), s.symbols(),
                s.depositEventIds(), 12L, 2L, List.of("account 1 USD: total 1000, ledger entries 990")), SETTINGS);
        assertEquals(List.of("ledger drift: account 1 USD: total 1000, ledger entries 990 (available + locked is not "
                + "the sum of its ledger entries)"), plan.inconsistencies());
    }

    @Test
    void balancesTheRiskStoreCannotHoldAreRefused() {
        final AccountBalance huge = new AccountBalance(1, "USD", new BigDecimal("9223372036854775808"), d(0));
        final AccountBalance exactlyAtLimit = acct(2, "USD", AmountLimits.MAX_ACCOUNT_BALANCE, 0);
        final AccountBalance atLimit = acct(3, "USD", AmountLimits.MAX_ACCOUNT_BALANCE - 7, 7);
        final RebuildPlan plan = RebuildPlan.of(ledger(List.of(huge, exactlyAtLimit, atLimit),
                List.of(hold(31, 3, "USD", 7, 0, 0, Duration.ZERO))), SETTINGS);
        assertEquals(1, plan.inconsistencies().size(), plan.inconsistencies().toString());
        assertTrue(plan.inconsistencies().get(0).startsWith("account 1 USD"), plan.inconsistencies().toString());

        final RebuildPlan over = RebuildPlan.of(ledger(List.of(acct(2, "USD", AmountLimits.MAX_ACCOUNT_BALANCE, 1)),
                List.of(hold(21, 2, "USD", 1, 0, 0, Duration.ZERO))), SETTINGS);
        assertTrue(over.inconsistencies().get(0).contains("above the account limit"), over.inconsistencies().toString());
    }

    @Test
    void holdsThatCannotBeAnOpenOrderAreRefused() {
        final RebuildPlan bothSides = RebuildPlan.of(ledger(List.of(acct(1, "USD", 0, 10)),
                List.of(hold(11, 1, "USD", 10, 5, 1, Duration.ZERO))), SETTINGS);
        assertTrue(bothSides.inconsistencies().get(0).contains("as the buyer and as the seller"),
                bothSides.inconsistencies().toString());
        final RebuildPlan noAccount = RebuildPlan.of(ledger(List.of(), List.of(hold(11, 0, "USD", 10, 0, 0,
                Duration.ZERO))), SETTINGS);
        assertTrue(noAccount.inconsistencies().get(0).contains("positive order id and account id"));
        final RebuildPlan tooBig = RebuildPlan.of(ledger(List.of(acct(1, "USD", 0, 10)),
                List.of(hold(11, 1, "USD", 10, Long.MAX_VALUE, 0, Duration.ZERO))), SETTINGS);
        assertTrue(tooBig.inconsistencies().get(0).contains("do not fit a 64-bit amount"),
                tooBig.inconsistencies().toString());
    }

    @Test
    void aTombstoneThatWouldHaveExpiredIsNotBroughtBack() {
        final RebuildPlan plan = RebuildPlan.of(ledger(List.of(acct(1, "USD", 0, 10)),
                List.of(hold(11, 1, "USD", 10, 0, 0, TTL.plusSeconds(1)))), SETTINGS);
        assertTrue(plan.consistent());
        assertTrue(plan.writes().contains(new HashWrite("hold:11",
                Map.of("accountId", "1", "asset", "USD", "amount", "10", "original", "10"))), "the hold is written");
        assertTrue(plan.writes().stream().noneMatch(w -> w.id().startsWith("ordseen:")), "its tombstone is not");
        assertEquals(1, plan.counts().tombstonesExpired());
    }

    @Test
    void tradeIdsTheLedgerDoesNotAccountForAreReportedButDoNotStopTheRebuild() {
        final LedgerState gap = new LedgerState(List.of(), List.of(), Map.of(
                1, new SymbolTrades(1, TRADE_7, 6, 0),
                2, new SymbolTrades(2, 0, 0, 3),
                3, new SymbolTrades(3, 0, 0, 0)), List.of(), 0L, 0L, List.of());
        final RebuildPlan plan = RebuildPlan.of(gap, SETTINGS);
        assertTrue(plan.consistent(), plan.inconsistencies().toString());
        assertEquals(2, plan.warnings().size(), plan.warnings().toString());
        assertTrue(plan.warnings().get(0).contains("6 trades but the highest is number 7"), plan.warnings().toString());
        assertTrue(plan.warnings().get(1).contains("symbol 2: 3 trades"), plan.warnings().toString());
        // symbol 1 still gets its mark (risk sync continues after it); 2 and 3 have no trade of their own: no mark
        assertEquals(List.of(new HashFieldWrite("risk:last-trade", "1", "0000001099511627783")), plan.writes());
        assertTrue(plan.writes().stream().noneMatch(w -> w instanceof FloorWrite), "no order id seen: no floor");
    }

    /** H1 (third review): the mark is rebuilt with its trade's fingerprint, so risk sync can still check it. */
    @Test
    void theMarkCarriesTheFingerprintOfItsTrade() {
        final String fp = com.vortex.risk.BalanceHoldStore.tradeFingerprint(TRADE_7, 21L, 22L, 1L, 2L, 300L, 3L);
        final LedgerState s = new LedgerState(List.of(), List.of(), Map.of(1, new SymbolTrades(1, TRADE_7, 7, 0, fp)),
                List.of(), 0L, 0L, List.of());
        assertEquals(List.of(new HashFieldWrite("risk:last-trade", "1", "0000001099511627783"),
                new HashFieldWrite("risk:last-trade-hash", "1", fp)), RebuildPlan.of(s, SETTINGS).writes());
    }

    @Test
    void aMarkThatIsNotOfItsSymbolIsRefused() {
        final LedgerState wrong = new LedgerState(List.of(), List.of(),
                Map.of(2, new SymbolTrades(2, TRADE_7, 7, 0)), List.of(), 0L, 0L, List.of());
        assertFalse(RebuildPlan.of(wrong, SETTINGS).consistent());
    }

    /** order_id.lua continues the sequence in Lua numbers: a floor at or above 2^53 could not be continued exactly. */
    @Test
    void anOrderIdTheSequenceCouldNotContinueExactlyIsRefused() {
        final LedgerState s = sound();
        final RebuildPlan plan = RebuildPlan.of(new LedgerState(s.accounts(), s.openHolds(), s.symbols(),
                s.depositEventIds(), 1L << 53, 2L, List.of()), SETTINGS);
        assertEquals(1, plan.inconsistencies().size(), plan.inconsistencies().toString());
        assertTrue(plan.inconsistencies().get(0).contains("not below 2^53"));
        final RebuildPlan justBelow = RebuildPlan.of(new LedgerState(s.accounts(), s.openHolds(), s.symbols(),
                s.depositEventIds(), (1L << 53) - 10L, 2L, List.of()), new RebuildPlan.Settings(NOW, TTL, "seq", null,
                1_000L));
        assertTrue(justBelow.consistent());
        assertEquals((1L << 53) - 1L, justBelow.orderIdFloor(), "a margin never takes the floor to 2^53");
    }

    @Test
    void paddedIsWhatApplyTradeStores() {
        assertEquals("0000000000000000001", RebuildPlan.padded(1L));
        assertEquals(String.valueOf(Long.MAX_VALUE), RebuildPlan.padded(Long.MAX_VALUE));
        assertEquals(19, RebuildPlan.padded(TRADE_7).length());
    }
}
