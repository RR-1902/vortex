package com.vortex.app.service;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

/**
 * Compares each account's balance in the PostgreSQL ledger with the same account in the Redis risk store.
 *
 * <p>The two stores are written by different consumers of the same event stream (and the risk store also by
 * the gateway, which reserves funds before the engine has seen the order), so for a moment after any order,
 * trade or cancel they legitimately differ. A single differing read is therefore not drift. An account is
 * reported only when <b>exactly the same difference</b> (the same four numbers) is observed on
 * {@code requiredPasses} consecutive passes: a difference that is merely "in flight" has changed, or gone, by
 * the next pass; one that does not move is a lost or doubled update.
 *
 * <p>Once an account differs it stays under watch on later passes even if it stops being "recently touched",
 * so a stuck account is not forgotten when it falls out of the recent window.
 *
 * <p>Not thread-safe: one reconciliation thread calls {@link #pass}.
 */
public final class CrossStoreReconciler {
    /** One account's balance of one asset. */
    public record Key(long accountId, String asset) {
    }

    /**
     * Available and locked, in the asset's fixed-point units. {@link BigDecimal} because the ledger's columns
     * are {@code NUMERIC(20,0)}: a damaged balance may not fit a {@code long}, and a reconciliation that
     * cannot read a damaged balance cannot report it. Both are held at scale 0, so two equal amounts are
     * {@code equals}.
     */
    public record Balances(BigDecimal available, BigDecimal locked) {
        public static final Balances ZERO = new Balances(0L, 0L);

        public Balances {
            available = available.setScale(0);
            locked = locked.setScale(0);
        }

        public Balances(final long available, final long locked) {
            this(BigDecimal.valueOf(available), BigDecimal.valueOf(locked));
        }
    }

    /** A difference that has not changed for {@code passes} consecutive passes. */
    public record Mismatch(Key key, Balances ledger, Balances risk, int passes) {
    }

    private record Observation(Balances ledger, Balances risk, int passes) {
    }

    private final int requiredPasses;
    private final Map<Key, Observation> watched = new HashMap<>();

    public CrossStoreReconciler(final int requiredPasses) {
        if (requiredPasses < 1) {
            throw new IllegalArgumentException("requiredPasses must be at least 1");
        }
        this.requiredPasses = requiredPasses;
    }

    /**
     * One pass.
     *
     * @param recentLedger   ledger balances of the accounts touched recently
     * @param ledgerLookup   reads the ledger for accounts under watch that are no longer in {@code recentLedger}
     *                       (an account the ledger does not know is {@link Balances#ZERO})
     * @param riskLookup     reads the risk store (an unknown account is {@link Balances#ZERO})
     * @return the accounts whose identical difference has now been seen {@code requiredPasses} times or more,
     *         ordered by account and asset
     */
    public List<Mismatch> pass(final Map<Key, Balances> recentLedger,
                               final Function<Collection<Key>, Map<Key, Balances>> ledgerLookup,
                               final Function<Key, Balances> riskLookup) {
        final Map<Key, Balances> ledger = new HashMap<>(recentLedger);
        final Set<Key> stale = new HashSet<>(watched.keySet());
        stale.removeAll(ledger.keySet());
        if (!stale.isEmpty()) {
            final Map<Key, Balances> looked = ledgerLookup.apply(stale);
            for (final Key key : stale) {
                ledger.put(key, looked.getOrDefault(key, Balances.ZERO));
            }
        }

        final List<Mismatch> confirmed = new ArrayList<>();
        for (final Map.Entry<Key, Balances> e : ledger.entrySet()) {
            final Key key = e.getKey();
            final Balances inLedger = e.getValue();
            final Balances inRisk = riskLookup.apply(key);
            if (inLedger.equals(inRisk)) {
                watched.remove(key);
                continue;
            }
            final Observation before = watched.get(key);
            final int passes = before != null && before.ledger().equals(inLedger) && before.risk().equals(inRisk)
                    ? before.passes() + 1
                    : 1;
            watched.put(key, new Observation(inLedger, inRisk, passes));
            if (passes >= requiredPasses) {
                confirmed.add(new Mismatch(key, inLedger, inRisk, passes));
            }
        }
        confirmed.sort(Comparator.comparingLong((Mismatch m) -> m.key().accountId())
                .thenComparing(m -> m.key().asset()));
        return confirmed;
    }

    /** Accounts currently differing, confirmed or not (for tests and logs). */
    public int watchedCount() {
        return watched.size();
    }
}
