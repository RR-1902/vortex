package com.vortex.risk.rebuild;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Rebuilds the Redis risk store from the ledger (runbook 6.3, ADR 0018): plan, check, write.
 *
 * <ol>
 *   <li><b>Plan</b> ({@link RebuildPlan}): every key the gateway and risk sync need, from the ledger. A ledger
 *       that contradicts itself stops here with {@link Status#LEDGER_INCONSISTENT}; nothing is written.</li>
 *   <li><b>Check the target</b>: if Redis already holds any key the plan would write (a hash field for the trade
 *       marks), stop with {@link Status#TARGET_NOT_EMPTY} and list them, unless {@code force}. With
 *       {@code force} the same list is reported as what was overwritten, each with whether its value changes.
 *       The sequence floors are not part of this check (they only ever raise a counter).</li>
 *   <li><b>Write</b> in batches of {@code batchSize}. Idempotent: running it again over its own result changes
 *       nothing (that is also the remedy for a run that was cut off: run it again with {@code force}).</li>
 * </ol>
 * Whether the system is quiet enough to do this (no consumer running, nothing in flight) is not checked here:
 * this class only knows the ledger and Redis. The service main checks it before and after.
 */
public final class RiskStoreRebuild {
    public enum Status {
        /** Everything was written. */
        WRITTEN,
        /** {@code dryRun}: planned and checked, nothing written. */
        DRY_RUN,
        /** The ledger contradicts itself ({@link Report#inconsistencies()}); nothing written. */
        LEDGER_INCONSISTENT,
        /** Redis already holds keys the plan would write ({@link Report#present()}), and not {@code force}. */
        TARGET_NOT_EMPTY
    }

    public record Options(boolean force, boolean dryRun, int batchSize) {
        public Options {
            if (batchSize <= 0) {
                throw new IllegalArgumentException("batchSize must be positive");
            }
        }
    }

    /**
     * @param present       what Redis held for each planned key that existed already (id to old value), in plan
     *                      order; with {@code force} this is what was overwritten
     * @param changed       how many of those held a different value from the plan's
     * @param batches       batches written
     */
    public record Report(Status status, RebuildPlan.Counts counts, long orderIdFloor, List<String> inconsistencies,
                         List<String> warnings, Map<String, String> present, int changed, int batches) {
    }

    private RiskStoreRebuild() {
    }

    public static Report run(final LedgerState ledger, final RebuildPlan.Settings settings, final RebuildTarget target,
                             final Options options) {
        final RebuildPlan plan = RebuildPlan.of(ledger, settings);
        if (!plan.consistent()) {
            return new Report(Status.LEDGER_INCONSISTENT, plan.counts(), plan.orderIdFloor(), plan.inconsistencies(),
                    plan.warnings(), Map.of(), 0, 0);
        }
        final List<RebuildPlan.Write> checked = plan.writes().stream()
                .filter(w -> !(w instanceof RebuildPlan.FloorWrite)).toList();
        final Map<String, String> present = new LinkedHashMap<>();
        final Map<String, String> planned = new LinkedHashMap<>();
        for (int from = 0; from < checked.size(); from += options.batchSize()) {
            final List<RebuildPlan.Write> batch = checked.subList(from, Math.min(checked.size(), from + options.batchSize()));
            present.putAll(target.present(batch));
            batch.forEach(w -> planned.put(w.id(), w.rendered()));
        }
        int changed = 0;
        for (final Map.Entry<String, String> e : present.entrySet()) {
            if (!e.getValue().equals(planned.get(e.getKey()))) {
                changed++;
            }
        }
        if (!present.isEmpty() && !options.force()) {
            return new Report(Status.TARGET_NOT_EMPTY, plan.counts(), plan.orderIdFloor(), List.of(), plan.warnings(),
                    present, changed, 0);
        }
        if (options.dryRun()) {
            return new Report(Status.DRY_RUN, plan.counts(), plan.orderIdFloor(), List.of(), plan.warnings(), present,
                    changed, 0);
        }
        final List<RebuildPlan.Write> all = new ArrayList<>(plan.writes());
        int batches = 0;
        for (int from = 0; from < all.size(); from += options.batchSize()) {
            target.apply(all.subList(from, Math.min(all.size(), from + options.batchSize())));
            batches++;
        }
        return new Report(Status.WRITTEN, plan.counts(), plan.orderIdFloor(), List.of(), plan.warnings(), present,
                changed, batches);
    }
}
