package com.vortex.app.service;

import com.vortex.app.service.CrossStoreReconciler.Balances;
import com.vortex.app.service.CrossStoreReconciler.Key;
import com.vortex.app.service.CrossStoreReconciler.Mismatch;
import com.vortex.settlement.ReconciliationWorker.DriftFinding;

import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Runs the two reconciliation checks on a schedule and keeps the latest result for {@code /metrics} and
 * {@code /reconciliation}:
 * <ol>
 *   <li><b>Ledger drift</b> (inside PostgreSQL): accounts whose {@code available + locked} is not the sum of
 *       their ledger entries. Both sides are written in one transaction, so any finding is real at once. Every
 *       pass checks the recently touched accounts (an index lookup per account); the whole ledger is checked by
 *       a separate full scan, on its own thread, with its own statement timeout, every
 *       {@code VORTEX_RECONCILE_FULL_SCAN_SECONDS}. A full scan over the whole of {@code ledger_entries} on every
 *       pass grows with the ledger and would one day exceed the statement timeout on every pass, silently (third
 *       review M4). A full scan's findings stand until the next full scan.</li>
 *   <li><b>Risk/ledger mismatch</b> (PostgreSQL vs Redis): {@link CrossStoreReconciler}, which only reports a
 *       difference that stayed identical for three passes.</li>
 * </ol>
 * A finding is logged at ERROR with its numbers (every pass while it lasts) and never "fixed" automatically:
 * which store is right is a question for a person. A pass that cannot run (a store is down) is counted and
 * the previous result is kept.
 */
public final class ReconciliationLoop implements AutoCloseable {
    /** How many consecutive identical observations make a cross-store difference a finding. */
    public static final int CONFIRMING_PASSES = 3;
    private static final Logger LOG = System.getLogger(ReconciliationLoop.class.getName());
    private static final int MAX_LOGGED = 20;

    /** Where the loop reads from; implemented over JDBC and Redis in the service, by fakes in tests. */
    public interface Stores {
        /** Drift of the accounts touched recently: cheap, every pass. */
        List<DriftFinding> recentLedgerDrift() throws Exception;

        /** Drift of every account: a scan of the whole ledger, every full-scan period. */
        List<DriftFinding> fullLedgerDrift() throws Exception;

        Map<Key, Balances> recentlyTouchedLedgerBalances() throws Exception;

        Map<Key, Balances> ledgerBalances(Collection<Key> keys) throws Exception;

        Balances riskBalance(Key key);
    }

    private final Stores stores;
    private final CrossStoreReconciler reconciler = new CrossStoreReconciler(CONFIRMING_PASSES);
    private final AtomicLong passes = new AtomicLong();
    private final AtomicLong errors = new AtomicLong();
    private final AtomicLong fullScans = new AtomicLong();
    private final AtomicLong fullScanErrors = new AtomicLong();
    private volatile List<DriftFinding> recentDrift = List.of();
    private volatile List<DriftFinding> fullDrift = List.of();
    private volatile long lastFullScanEpochSeconds;
    private volatile List<Mismatch> mismatches = List.of();
    private volatile long lastPassEpochSeconds;
    private ScheduledExecutorService scheduler;

    public ReconciliationLoop(final Stores stores) {
        this.stores = stores;
    }

    public synchronized void start(final long periodSeconds) {
        start(periodSeconds, 3_600L);
    }

    /** Passes every {@code periodSeconds}; a full scan once soon after start and then every {@code fullScanSeconds}. */
    public synchronized void start(final long periodSeconds, final long fullScanSeconds) {
        if (scheduler != null) {
            return;
        }
        // Two threads: a long full scan never delays the passes.
        scheduler = Executors.newScheduledThreadPool(2, r -> {
            final Thread t = new Thread(r, "vortex-reconciliation");
            t.setDaemon(true);
            return t;
        });
        scheduler.scheduleWithFixedDelay(this::runOnce, periodSeconds, periodSeconds, TimeUnit.SECONDS);
        scheduler.scheduleWithFixedDelay(this::runFullScan, periodSeconds, fullScanSeconds, TimeUnit.SECONDS);
    }

    /** One full scan of the ledger for drift. Never throws; a failure keeps the previous result and is counted. */
    public void runFullScan() {
        try {
            final List<DriftFinding> found = List.copyOf(stores.fullLedgerDrift());
            fullDrift = found;
            lastFullScanEpochSeconds = System.currentTimeMillis() / 1000L;
            fullScans.incrementAndGet();
            if (!found.isEmpty()) {
                LOG.log(Level.ERROR, "LEDGER DRIFT (full scan): {0} account balance(s) do not equal the sum of their "
                        + "ledger entries. First {1}: {2}", found.size(), Math.min(MAX_LOGGED, found.size()),
                        found.subList(0, Math.min(MAX_LOGGED, found.size())));
            }
        } catch (final Exception e) {
            fullScanErrors.incrementAndGet();
            LOG.log(Level.ERROR, "the full ledger drift scan failed; its previous result stands, and drift outside "
                    + "the recently touched accounts is not being checked until a scan succeeds", e);
        }
    }

    /** One pass of both checks. Never throws. */
    public void runOnce() {
        try {
            final List<DriftFinding> foundDrift = List.copyOf(stores.recentLedgerDrift());
            final Map<Key, Balances> recent = stores.recentlyTouchedLedgerBalances();
            final List<Mismatch> foundMismatches = List.copyOf(reconciler.pass(recent, keys -> {
                try {
                    return stores.ledgerBalances(keys);
                } catch (final Exception e) {
                    throw new IllegalStateException("ledger lookup failed", e);
                }
            }, stores::riskBalance));
            recentDrift = foundDrift;
            mismatches = foundMismatches;
            lastPassEpochSeconds = System.currentTimeMillis() / 1000L;
            passes.incrementAndGet();
            report(foundDrift, foundMismatches);
        } catch (final Exception e) {
            errors.incrementAndGet();
            LOG.log(Level.WARNING, "reconciliation pass could not run; keeping the previous result", e);
        }
    }

    private static void report(final List<DriftFinding> drift, final List<Mismatch> mismatches) {
        if (!drift.isEmpty()) {
            LOG.log(Level.ERROR, "LEDGER DRIFT: {0} account balance(s) do not equal the sum of their ledger entries. "
                    + "First {1}: {2}", drift.size(), Math.min(MAX_LOGGED, drift.size()),
                    drift.subList(0, Math.min(MAX_LOGGED, drift.size())));
        }
        if (!mismatches.isEmpty()) {
            LOG.log(Level.ERROR, "RISK/LEDGER MISMATCH: {0} account balance(s) differ between PostgreSQL and Redis "
                    + "and have not changed for {1} passes. First {2}: {3}", mismatches.size(), CONFIRMING_PASSES,
                    Math.min(MAX_LOGGED, mismatches.size()),
                    mismatches.subList(0, Math.min(MAX_LOGGED, mismatches.size())));
        }
    }

    /** The recent pass's drift findings and the last full scan's, each account once. */
    public List<DriftFinding> drift() {
        final java.util.LinkedHashMap<String, DriftFinding> merged = new java.util.LinkedHashMap<>();
        recentDrift.forEach(d -> merged.put(d.description(), d));
        fullDrift.forEach(d -> merged.putIfAbsent(d.description(), d));
        return List.copyOf(merged.values());
    }

    public long fullScanCount() {
        return fullScans.get();
    }

    public long fullScanErrorCount() {
        return fullScanErrors.get();
    }

    public long lastFullScanEpochSeconds() {
        return lastFullScanEpochSeconds;
    }

    public List<Mismatch> mismatches() {
        return mismatches;
    }

    public long passCount() {
        return passes.get();
    }

    public long errorCount() {
        return errors.get();
    }

    public long lastPassEpochSeconds() {
        return lastPassEpochSeconds;
    }

    /** The latest result as JSON, for the ops endpoint {@code GET /reconciliation}. */
    public String toJson() {
        final StringBuilder sb = new StringBuilder(256);
        sb.append("{\"passes\":").append(passes.get()).append(",\"errors\":").append(errors.get())
                .append(",\"lastPassEpochSeconds\":").append(lastPassEpochSeconds)
                .append(",\"confirmingPasses\":").append(CONFIRMING_PASSES).append(",\"ledgerDrift\":[");
        final List<DriftFinding> d = drift();
        for (int i = 0; i < d.size(); i++) {
            // The description is "Account <id> asset <code>": digits, letters and spaces only.
            sb.append(i > 0 ? "," : "").append("{\"account\":\"").append(d.get(i).description().replace("\"", ""))
                    .append("\",\"ledgerTotal\":").append(d.get(i).expected())
                    .append(",\"balanceTotal\":").append(d.get(i).actual()).append('}');
        }
        sb.append("],\"riskLedgerMismatch\":[");
        final List<Mismatch> m = mismatches;
        for (int i = 0; i < m.size(); i++) {
            final Mismatch x = m.get(i);
            sb.append(i > 0 ? "," : "").append("{\"accountId\":").append(x.key().accountId())
                    .append(",\"asset\":\"").append(x.key().asset().replace("\"", "")).append('"')
                    .append(",\"ledgerAvailable\":").append(x.ledger().available())
                    .append(",\"ledgerLocked\":").append(x.ledger().locked())
                    .append(",\"riskAvailable\":").append(x.risk().available())
                    .append(",\"riskLocked\":").append(x.risk().locked())
                    .append(",\"passes\":").append(x.passes()).append('}');
        }
        return sb.append("]}").toString();
    }

    @Override
    public synchronized void close() {
        if (scheduler != null) {
            scheduler.shutdownNow();
            scheduler = null;
        }
    }
}
