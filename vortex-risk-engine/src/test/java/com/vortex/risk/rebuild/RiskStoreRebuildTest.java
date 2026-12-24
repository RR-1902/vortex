package com.vortex.risk.rebuild;

import com.vortex.risk.rebuild.LedgerState.AccountBalance;
import com.vortex.risk.rebuild.LedgerState.OpenHold;
import com.vortex.risk.rebuild.LedgerState.SymbolTrades;
import com.vortex.risk.rebuild.RiskStoreRebuild.Options;
import com.vortex.risk.rebuild.RiskStoreRebuild.Report;
import com.vortex.risk.rebuild.RiskStoreRebuild.Status;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Plan, check, write: the rules around writing, against an in-memory stand-in for Redis. */
class RiskStoreRebuildTest {
    private static final Instant NOW = Instant.parse("2026-12-21T12:00:00Z");
    private static final RebuildPlan.Settings SETTINGS =
            new RebuildPlan.Settings(NOW, Duration.ofDays(7), "vortex:order-seq", null, 0L);

    /** Redis as a map: hashes are TreeMaps, strings are strings; expiries are recorded beside them. */
    static final class FakeRedis implements RebuildTarget {
        final Map<String, Object> keys = new HashMap<>();
        final Map<String, Long> ttl = new HashMap<>();
        final List<Integer> batchSizes = new ArrayList<>();

        @Override
        public Map<String, String> present(final List<RebuildPlan.Write> writes) {
            final Map<String, String> out = new LinkedHashMap<>();
            for (final RebuildPlan.Write w : writes) {
                final Object v = keys.get(w instanceof RebuildPlan.HashFieldWrite f ? f.key() : w.id());
                if (v == null) {
                    continue;
                }
                if (w instanceof RebuildPlan.HashFieldWrite f) {
                    @SuppressWarnings("unchecked") final Object field = ((Map<String, String>) v).get(f.field());
                    if (field != null) {
                        out.put(w.id(), String.valueOf(field));
                    }
                } else {
                    out.put(w.id(), String.valueOf(v));
                }
            }
            return out;
        }

        @Override
        @SuppressWarnings("unchecked")
        public void apply(final List<RebuildPlan.Write> batch) {
            batchSizes.add(batch.size());
            for (final RebuildPlan.Write w : batch) {
                switch (w) {
                    case RebuildPlan.HashWrite h -> {
                        keys.put(h.key(), new TreeMap<>(h.fields()));
                        ttl.remove(h.key());
                    }
                    case RebuildPlan.StringWrite s -> {
                        keys.put(s.key(), s.value());
                        if (s.ttlSeconds() > 0L) {
                            ttl.put(s.key(), s.ttlSeconds());
                        } else {
                            ttl.remove(s.key());
                        }
                    }
                    case RebuildPlan.HashFieldWrite f ->
                            ((Map<String, String>) keys.computeIfAbsent(f.key(), k -> new TreeMap<String, String>()))
                                    .put(f.field(), f.value());
                    case RebuildPlan.FloorWrite f -> {
                        final long cur = keys.containsKey(f.key()) ? Long.parseLong((String) keys.get(f.key())) : 0L;
                        if (cur < f.floor()) {
                            keys.put(f.key(), String.valueOf(f.floor()));
                        }
                    }
                }
            }
        }

        @Override
        @SuppressWarnings("unchecked")
        public List<String> foreignState(final java.util.Set<String> plannedHolds,
                                         final java.util.function.LongPredicate accountInScope, final int limit) {
            final List<String> out = new ArrayList<>();
            for (final Map.Entry<String, Object> e : new TreeMap<>(keys).entrySet()) {
                if (e.getKey().startsWith("hold:") && !plannedHolds.contains(e.getKey())
                        && accountInScope.test(Long.parseLong(((Map<String, String>) e.getValue()).get("accountId")))) {
                    out.add(e.getKey());
                }
                final Long a = RedisRebuildTarget.accountOfIdempotencyKey(e.getKey());
                if (a != null && accountInScope.test(a)) {
                    out.add(e.getKey());
                }
            }
            return out;
        }

        @Override
        public long count(final String pattern) {
            final String prefix = pattern.replace("*", "");
            return keys.keySet().stream().filter(k -> k.startsWith(prefix)).count();
        }
    }

    private static LedgerState ledger() {
        return new LedgerState(
                List.of(new AccountBalance(1, "USD", BigDecimal.valueOf(900), BigDecimal.valueOf(100)),
                        new AccountBalance(2, "BTC", BigDecimal.valueOf(10), BigDecimal.ZERO)),
                List.of(new OpenHold(11, 1, "USD", BigDecimal.valueOf(100), BigDecimal.valueOf(50), BigDecimal.ZERO,
                        NOW.minusSeconds(60))),
                Map.of(1, new SymbolTrades(1, (1L << 40) | 3L, 3, 0)), List.of("dep-1"), 11L, 2L, List.of());
    }

    @Test
    void anEmptyStoreIsWrittenInBatches() {
        final FakeRedis redis = new FakeRedis();
        final Report r = RiskStoreRebuild.run(ledger(), SETTINGS, redis, new Options(false, false, 2));
        assertEquals(Status.WRITTEN, r.status());
        // 2 balances, hold + tombstone, mark, deposit, floor = 7 writes in batches of at most 2
        assertEquals(List.of(2, 2, 2, 1), redis.batchSizes);
        assertEquals(4, r.batches());
        assertTrue(r.present().isEmpty());
        assertEquals(Map.of("accountId", "1", "asset", "USD", "amount", "100", "original", "150"),
                redis.keys.get("hold:11"));
        assertEquals("R|1|USD|150", redis.keys.get("ordseen:11"));
        assertEquals(Duration.ofDays(7).toSeconds() - 60L, redis.ttl.get("ordseen:11"));
        assertEquals("1", redis.keys.get("credited:dep-1"));
        assertEquals(null, redis.ttl.get("credited:dep-1"), "permanent");
        assertEquals(Map.of("1", "0000001099511627779"), redis.keys.get("risk:last-trade"));
        assertEquals("11", redis.keys.get("vortex:order-seq"));
    }

    @Test
    void aStoreThatHoldsAnyKeyItWouldWriteIsRefusedAndListed() {
        final FakeRedis redis = new FakeRedis();
        redis.keys.put("bal:1:USD", new TreeMap<>(Map.of("available", "1000", "locked", "0")));
        redis.keys.put("risk:last-trade", new TreeMap<>(Map.of("1", "0000001099511627777", "9", "x")));
        redis.keys.put("unrelated", "kept");
        final Report r = RiskStoreRebuild.run(ledger(), SETTINGS, redis, new Options(false, false, 100));
        assertEquals(Status.TARGET_NOT_EMPTY, r.status());
        assertEquals(List.of("bal:1:USD", "risk:last-trade#1"), List.copyOf(r.present().keySet()));
        assertEquals(2, r.changed());
        assertTrue(redis.batchSizes.isEmpty(), "nothing written");
        assertEquals(new TreeMap<>(Map.of("available", "1000", "locked", "0")), redis.keys.get("bal:1:USD"));
    }

    @Test
    void aSequenceThatIsAlreadyHigherNeitherBlocksTheRebuildNorIsLowered() {
        final FakeRedis redis = new FakeRedis();
        redis.keys.put("vortex:order-seq", "99999");
        final Report r = RiskStoreRebuild.run(ledger(), SETTINGS, redis, new Options(false, false, 100));
        assertEquals(Status.WRITTEN, r.status());
        assertEquals("99999", redis.keys.get("vortex:order-seq"));
    }

    @Test
    void forcedItOverwritesReportsWhatChangedAndIsIdempotent() {
        final FakeRedis redis = new FakeRedis();
        redis.keys.put("bal:1:USD", new TreeMap<>(Map.of("available", "1000", "locked", "0", "_stray", "1")));
        redis.keys.put("risk:last-trade", new TreeMap<>(Map.of("9", "0000009895604649985")));
        final Report first = RiskStoreRebuild.run(ledger(), SETTINGS, redis, new Options(true, false, 3));
        assertEquals(Status.WRITTEN, first.status());
        assertEquals(List.of("bal:1:USD"), List.copyOf(first.present().keySet()));
        assertEquals(1, first.changed());
        assertEquals(Map.of("available", "900", "locked", "100"), redis.keys.get("bal:1:USD"),
                "a hash is replaced, stray fields included");
        assertEquals(Map.of("1", "0000001099511627779", "9", "0000009895604649985"), redis.keys.get("risk:last-trade"),
                "another symbol's mark is left alone");

        final Map<String, Object> afterFirst = new HashMap<>(redis.keys);
        final Report second = RiskStoreRebuild.run(ledger(), SETTINGS, redis, new Options(true, false, 3));
        assertEquals(Status.WRITTEN, second.status());
        assertEquals(6, second.present().size(), "everything but the floor was there already");
        assertEquals(0, second.changed(), "and nothing changes");
        assertEquals(afterFirst, redis.keys);
    }

    @Test
    void anInconsistentLedgerWritesNothingEvenWhenForced() {
        final FakeRedis redis = new FakeRedis();
        final LedgerState ok = ledger();
        final LedgerState bad = new LedgerState(List.of(new AccountBalance(1, "USD", BigDecimal.valueOf(900),
                BigDecimal.valueOf(101))), ok.openHolds(), ok.symbols(), ok.depositEventIds(), 11L, 2L, List.of());
        final Report r = RiskStoreRebuild.run(bad, SETTINGS, redis, new Options(true, false, 100));
        assertEquals(Status.LEDGER_INCONSISTENT, r.status());
        assertEquals(1, r.inconsistencies().size(), r.inconsistencies().toString());
        assertTrue(redis.keys.isEmpty());
    }

    /**
     * H2 (third review): a hold the ledger has no open order for, or any idempotency state, makes the rebuilt
     * store wrong whatever is overwritten: refused, with or without force, and nothing is written.
     */
    @Test
    void stateTheLedgerCannotAccountForIsRefusedEvenWhenForced() {
        for (final boolean force : new boolean[]{false, true}) {
            final FakeRedis staleHold = new FakeRedis();
            staleHold.keys.put("hold:77", new TreeMap<>(Map.of("accountId", "1", "asset", "USD", "amount", "40",
                    "original", "40")));
            final Report r = RiskStoreRebuild.run(ledger(), SETTINGS, staleHold, new Options(force, false, 100));
            assertEquals(Status.FOREIGN_STATE, r.status());
            assertEquals(List.of("hold:77"), r.foreign());
            assertTrue(staleHold.batchSizes.isEmpty(), "nothing written");

            final FakeRedis intent = new FakeRedis();
            intent.keys.put("idem:2:k-1", "I2|99|0|x|y");
            assertEquals(Status.FOREIGN_STATE,
                    RiskStoreRebuild.run(ledger(), SETTINGS, intent, new Options(force, false, 100)).status());
        }
        // Another account's state is not this rebuild's business when it rebuilds only some accounts.
        final FakeRedis shared = new FakeRedis();
        shared.keys.put("hold:77", new TreeMap<>(Map.of("accountId", "9", "asset", "USD", "amount", "40",
                "original", "40")));
        shared.keys.put("idem:9:k-1", "D2|-|202|ACCEPTED:5");
        assertEquals(Status.WRITTEN, RiskStoreRebuild.run(ledger(), SETTINGS, shared, new Options(false, false, 100),
                a -> a == 1L || a == 2L).status());
    }

    @Test
    void aDryRunChecksEverythingAndWritesNothing() {
        final FakeRedis redis = new FakeRedis();
        final Report r = RiskStoreRebuild.run(ledger(), SETTINGS, redis, new Options(false, true, 100));
        assertEquals(Status.DRY_RUN, r.status());
        assertEquals(7, r.counts().total());
        assertTrue(redis.keys.isEmpty());
    }
}
