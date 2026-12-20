package com.vortex.app.service;

import com.vortex.app.service.CrossStoreReconciler.Balances;
import com.vortex.app.service.CrossStoreReconciler.Key;
import com.vortex.app.service.CrossStoreReconciler.Mismatch;
import com.vortex.settlement.ReconciliationWorker.DriftFinding;
import org.junit.jupiter.api.Test;

import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The "same mismatch on 3 consecutive passes" rule, with both stores faked. */
class CrossStoreReconcilerTest {
    private static final Key ALICE_USD = new Key(1L, "USD");
    private static final Key BOB_BTC = new Key(2L, "BTC");

    private final Map<Key, Balances> ledger = new HashMap<>();
    private final Map<Key, Balances> risk = new HashMap<>();
    private final CrossStoreReconciler reconciler = new CrossStoreReconciler(3);

    /** A pass in which every ledger account counts as "recently touched". */
    private List<Mismatch> pass() {
        return pass(ledger);
    }

    private List<Mismatch> pass(final Map<Key, Balances> recent) {
        return reconciler.pass(recent, this::lookup, k -> risk.getOrDefault(k, Balances.ZERO));
    }

    private Map<Key, Balances> lookup(final Collection<Key> keys) {
        final Map<Key, Balances> out = new HashMap<>();
        keys.forEach(k -> {
            if (ledger.containsKey(k)) {
                out.put(k, ledger.get(k));
            }
        });
        return out;
    }

    @Test
    void agreeingStoresAreNeverReported() {
        ledger.put(ALICE_USD, new Balances(100, 5));
        risk.put(ALICE_USD, new Balances(100, 5));
        for (int i = 0; i < 5; i++) {
            assertEquals(List.of(), pass());
        }
        assertEquals(0, reconciler.watchedCount());
    }

    @Test
    void aStuckDifferenceIsReportedOnTheThirdPassNotBefore() {
        ledger.put(ALICE_USD, new Balances(100, 0));
        risk.put(ALICE_USD, new Balances(90, 0));
        assertEquals(List.of(), pass());
        assertEquals(List.of(), pass());
        final List<Mismatch> third = pass();
        assertEquals(List.of(new Mismatch(ALICE_USD, new Balances(100, 0), new Balances(90, 0), 3)), third);
        assertEquals(4, pass().get(0).passes(), "it stays reported while it lasts");
    }

    @Test
    void aDifferenceThatKeepsMovingIsInFlightNotDrift() {
        // Under load the gateway reserves in Redis before the ledger has seen the hold: every pass differs,
        // but never by the same numbers.
        for (int i = 0; i < 10; i++) {
            ledger.put(ALICE_USD, new Balances(1_000 - i * 10L, i * 10L));
            risk.put(ALICE_USD, new Balances(1_000 - (i + 1) * 10L, (i + 1) * 10L));
            assertEquals(List.of(), pass(), "pass " + i);
        }
    }

    @Test
    void theCountRestartsWhenTheDifferenceChangesOrHeals() {
        ledger.put(ALICE_USD, new Balances(100, 0));
        risk.put(ALICE_USD, new Balances(90, 0));
        pass();
        pass();
        risk.put(ALICE_USD, new Balances(95, 0)); // still wrong, but differently: start counting again
        assertEquals(List.of(), pass());
        assertEquals(List.of(), pass());
        assertEquals(1, pass().size());

        risk.put(ALICE_USD, new Balances(100, 0)); // healed
        assertEquals(List.of(), pass());
        assertEquals(0, reconciler.watchedCount());
        risk.put(ALICE_USD, new Balances(95, 0)); // the same old difference again is a new observation
        assertEquals(List.of(), pass());
        assertEquals(List.of(), pass());
        assertEquals(1, pass().size());
    }

    @Test
    void aLedgerSideChangeAlsoRestartsTheCount() {
        ledger.put(ALICE_USD, new Balances(100, 0));
        risk.put(ALICE_USD, new Balances(90, 0));
        pass();
        pass();
        ledger.put(ALICE_USD, new Balances(101, 0));
        assertEquals(List.of(), pass());
    }

    @Test
    void lockedAloneDifferingCounts() {
        ledger.put(BOB_BTC, new Balances(50, 0));
        risk.put(BOB_BTC, new Balances(50, 7)); // a hold the ledger never saw released
        pass();
        pass();
        assertEquals(BOB_BTC, pass().get(0).key());
    }

    @Test
    void anAccountUnderWatchIsFollowedAfterItLeavesTheRecentWindow() {
        ledger.put(ALICE_USD, new Balances(100, 0));
        risk.put(ALICE_USD, new Balances(90, 0));
        assertEquals(List.of(), pass());
        // Nothing was touched recently any more; the watched account must still be re-read and counted.
        assertEquals(List.of(), pass(Map.of()));
        assertEquals(1, pass(Map.of()).size());
    }

    @Test
    void anAccountMissingFromOneStoreIsComparedWithZero() {
        ledger.put(ALICE_USD, new Balances(100, 0)); // deposit in the ledger, never credited to the risk store
        pass();
        pass();
        final Mismatch m = pass().get(0);
        assertEquals(Balances.ZERO, m.risk());

        final CrossStoreReconciler other = new CrossStoreReconciler(1);
        assertEquals(List.of(), other.pass(Map.of(BOB_BTC, Balances.ZERO), k -> Map.of(), k -> Balances.ZERO),
                "zero on both sides is agreement");
    }

    @Test
    void severalAccountsAreTrackedIndependentlyAndSorted() {
        ledger.put(BOB_BTC, new Balances(5, 0));
        risk.put(BOB_BTC, new Balances(6, 0));
        pass();
        ledger.put(ALICE_USD, new Balances(100, 0));
        risk.put(ALICE_USD, new Balances(90, 0));
        pass();
        assertEquals(List.of(BOB_BTC), pass().stream().map(Mismatch::key).toList());
        assertEquals(List.of(ALICE_USD, BOB_BTC), pass().stream().map(Mismatch::key).toList());
    }

    /** The loop around it: gauges, JSON and surviving a store outage. */
    @Test
    void theLoopKeepsTheLastResultAndCountsPassesThatCouldNotRun() {
        final boolean[] down = {false};
        final ReconciliationLoop loop = new ReconciliationLoop(new ReconciliationLoop.Stores() {
            @Override
            public List<DriftFinding> ledgerDrift() {
                if (down[0]) {
                    throw new IllegalStateException("database is down");
                }
                return List.of(new DriftFinding("ACCOUNT_DRIFT", "Account 9 asset USD", 10L, 12L));
            }

            @Override
            public Map<Key, Balances> recentlyTouchedLedgerBalances() {
                return Map.of(ALICE_USD, new Balances(100, 0));
            }

            @Override
            public Map<Key, Balances> ledgerBalances(final Collection<Key> keys) {
                return Map.of();
            }

            @Override
            public Balances riskBalance(final Key key) {
                return new Balances(90, 0);
            }
        });
        loop.runOnce();
        loop.runOnce();
        assertEquals(1, loop.drift().size(), "ledger drift is reported at once");
        assertEquals(0, loop.mismatches().size(), "a cross-store difference needs three passes");
        loop.runOnce();
        assertEquals(1, loop.mismatches().size());
        assertEquals(3, loop.passCount());

        down[0] = true;
        loop.runOnce();
        assertEquals(1, loop.errorCount());
        assertEquals(3, loop.passCount());
        assertEquals(1, loop.mismatches().size(), "an outage must not clear a finding");

        final String json = loop.toJson();
        assertTrue(json.contains(
                "\"ledgerDrift\":[{\"account\":\"Account 9 asset USD\",\"ledgerTotal\":10,\"balanceTotal\":12}]"), json);
        assertTrue(json.contains("{\"accountId\":1,\"asset\":\"USD\",\"ledgerAvailable\":100,\"ledgerLocked\":0,"
                + "\"riskAvailable\":90,\"riskLocked\":0,\"passes\":3}"), json);
    }
}
