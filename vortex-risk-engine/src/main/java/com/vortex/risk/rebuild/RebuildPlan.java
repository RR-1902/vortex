package com.vortex.risk.rebuild;

import com.vortex.contracts.AmountLimits;
import com.vortex.risk.RedisBalanceHoldStore;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/**
 * What the Redis risk store must contain, derived from the ledger: a pure function from {@link LedgerState} to
 * a list of key writes, plus everything in the ledger that makes those writes untrustworthy.
 *
 * <p>The layout is exactly what the scripts in {@code redis/*.lua} read and write:
 * <table>
 *   <caption>Keys written</caption>
 *   <tr><th>Key</th><th>Value</th><th>From the ledger</th></tr>
 *   <tr><td>{@code bal:<account>:<asset>}</td><td>hash: {@code available}, {@code locked}</td>
 *       <td>the {@code accounts} row</td></tr>
 *   <tr><td>{@code hold:<orderId>}</td><td>hash: {@code accountId}, {@code asset}, {@code amount}, {@code original}
 *       (read by {@code reserve_balance.lua}, {@code release_balance.lua}, {@code apply_trade.lua})</td>
 *       <td>{@code amount} = the open {@code order_holds} row's {@code remaining}; {@code original} = remaining +
 *       what the order's trades spent</td></tr>
 *   <tr><td>{@code ordseen:<orderId>}</td><td>{@code R|<account>|<asset>|<original>}, expiring when the lost one
 *       would have (tombstone TTL after the hold was placed)</td><td>open holds only</td></tr>
 *   <tr><td>{@code risk:last-trade}</td><td>hash field {@code <symbolId>} = the highest trade id, 19 digits</td>
 *       <td>{@code trades}, per configured symbol</td></tr>
 *   <tr><td>{@code credited:<eventId>}</td><td>{@code 1}, permanent</td><td>every applied deposit</td></tr>
 *   <tr><td>the order-id sequence (and the demo account sequence)</td><td>raised to at least the highest id the
 *       ledger has seen, never lowered</td><td>{@code order_holds}, {@code trades} ({@code accounts})</td></tr>
 * </table>
 *
 * <p><b>What is authoritative.</b> The {@code accounts} row is authoritative for an account's balances: it is
 * what the ledger's entries sum to (checked: {@link LedgerState#drift}) and what reconciliation compares Redis
 * with. The {@code order_holds} row is authoritative for one order's hold: it is what trades spend and what the
 * release returns. The ledger keeps them in step in every transaction, so {@code locked} equals the sum of the
 * account's open holds in that asset. If it does not, the rebuild <b>refuses</b> instead of picking a side:
 * writing the balance would leave Redis with holds its {@code locked} cannot cover (a later release stops risk
 * sync with {@code RISK STORE INCONSISTENT}), writing the sum of the holds would make Redis disagree with the
 * ledger it was rebuilt from, and either way the ledger itself is wrong and a person has to find out why.
 *
 * <p>Every inconsistency found is listed; none is skipped. A plan with inconsistencies must not be written.
 */
public final class RebuildPlan {
    /** Hash of per-symbol trade marks, as {@link RedisBalanceHoldStore} names it. */
    public static final String LAST_TRADE_KEY = RedisBalanceHoldStore.LAST_TRADE_KEY;
    /** Fingerprint of each symbol's last trade, beside the mark (see {@code apply_trade.lua}, status 4). */
    public static final String LAST_TRADE_HASH_KEY = RedisBalanceHoldStore.LAST_TRADE_HASH_KEY;

    /** One key (or one hash field) to write. */
    public sealed interface Write permits HashWrite, StringWrite, HashFieldWrite, FloorWrite {
        /** The key, or {@code key#field} for one hash field: what {@link RebuildTarget#present} looks for. */
        String id();

        /** The value as text, to compare with what a key holds already. */
        String rendered();
    }

    /** Replace the whole hash at {@code key} with {@code fields}. */
    public record HashWrite(String key, Map<String, String> fields) implements Write {
        public HashWrite {
            fields = Collections.unmodifiableMap(new TreeMap<>(fields));
        }

        @Override
        public String id() {
            return key;
        }

        @Override
        public String rendered() {
            return fields.toString();
        }
    }

    /** Set the string at {@code key}; {@code ttlSeconds} 0 = no expiry. */
    public record StringWrite(String key, String value, long ttlSeconds) implements Write {
        @Override
        public String id() {
            return key;
        }

        @Override
        public String rendered() {
            return value;
        }
    }

    /** Set one field of the hash at {@code key}, leaving its other fields alone. */
    public record HashFieldWrite(String key, String field, String value) implements Write {
        @Override
        public String id() {
            return key + "#" + field;
        }

        @Override
        public String rendered() {
            return value;
        }
    }

    /**
     * Raise the counter at {@code key} to {@code floor} if it is lower; never lower it. Not part of the "is
     * Redis empty" check: a sequence that is already higher is left as it is, which is what a sequence needs.
     */
    public record FloorWrite(String key, long floor) implements Write {
        @Override
        public String id() {
            return key;
        }

        @Override
        public String rendered() {
            return ">= " + floor;
        }
    }

    /**
     * @param tombstoneTtl      the hold store's {@code ordseen:*} TTL ({@link RedisBalanceHoldStore#DEFAULT_ORDER_SEEN_TTL})
     * @param orderSequenceKey  the gateway's order-id sequence key
     * @param demoSequenceKey   the demo account sequence key, or {@code null} to leave it alone
     * @param orderIdMargin     added to the highest order id for the sequence floor (0 = exactly above it)
     */
    public record Settings(Instant now, Duration tombstoneTtl, String orderSequenceKey, String demoSequenceKey,
                           long orderIdMargin) {
        public Settings {
            Objects.requireNonNull(now, "now");
            Objects.requireNonNull(tombstoneTtl, "tombstoneTtl");
            Objects.requireNonNull(orderSequenceKey, "orderSequenceKey");
            if (orderIdMargin < 0L) {
                throw new IllegalArgumentException("orderIdMargin must not be negative");
            }
        }
    }

    /** How many writes of each kind, for the summary. */
    public record Counts(int balances, int holds, int tombstones, int tombstonesExpired, int marks,
                         int markFingerprints, int deposits, int floors) {
        public int total() {
            return balances + holds + tombstones + marks + markFingerprints + deposits + floors;
        }
    }

    private final List<Write> writes;
    private final List<String> inconsistencies;
    private final List<String> warnings;
    private final Counts counts;
    private final long orderIdFloor;

    private RebuildPlan(final List<Write> writes, final List<String> inconsistencies, final List<String> warnings,
                        final Counts counts, final long orderIdFloor) {
        this.writes = List.copyOf(writes);
        this.inconsistencies = List.copyOf(inconsistencies);
        this.warnings = List.copyOf(warnings);
        this.counts = counts;
        this.orderIdFloor = orderIdFloor;
    }

    public List<Write> writes() {
        return writes;
    }

    /** Problems in the ledger that make this plan unsafe to write. Empty for a sound ledger. */
    public List<String> inconsistencies() {
        return inconsistencies;
    }

    /** Observations that do not stop the rebuild (each says why not). */
    public List<String> warnings() {
        return warnings;
    }

    public Counts counts() {
        return counts;
    }

    /** The order-id sequence floor written (0: the ledger has seen no order). */
    public long orderIdFloor() {
        return orderIdFloor;
    }

    public boolean consistent() {
        return inconsistencies.isEmpty();
    }

    private record AccountAsset(long accountId, String asset) {
    }

    /** 2^53: the order-id sequence is kept below it so that {@code order_id.lua}'s arithmetic stays exact. */
    static final long MAX_EXACT_ID = 1L << 53;
    private static final BigDecimal LONG_MAX = BigDecimal.valueOf(Long.MAX_VALUE);
    private static final BigDecimal MAX_BALANCE = BigDecimal.valueOf(AmountLimits.MAX_ACCOUNT_BALANCE);

    public static RebuildPlan of(final LedgerState ledger, final Settings settings) {
        final List<Write> writes = new ArrayList<>();
        final List<String> bad = new ArrayList<>(ledger.drift().stream()
                .map(d -> "ledger drift: " + d + " (available + locked is not the sum of its ledger entries)").toList());
        final List<String> warnings = new ArrayList<>();

        // Open holds, summed per account and asset, to hold the accounts' locked balances against.
        final Map<AccountAsset, BigDecimal> heldPerAccount = new HashMap<>();
        final List<Write> holdWrites = new ArrayList<>();
        int tombstones = 0;
        int expired = 0;
        for (final LedgerState.OpenHold h : ledger.openHolds()) {
            final String what = "order " + h.orderId() + " (account " + h.accountId() + ", " + h.asset() + ")";
            if (h.orderId() <= 0L || h.accountId() <= 0L) {
                bad.add(what + ": a hold must have a positive order id and account id");
                continue;
            }
            if (h.spentBuying().signum() > 0 && h.spentSelling().signum() > 0) {
                bad.add(what + ": its trades have it as the buyer and as the seller");
                continue;
            }
            if (h.remaining().signum() <= 0 || h.spentBuying().signum() < 0 || h.spentSelling().signum() < 0) {
                bad.add(what + ": remaining " + h.remaining() + ", spent " + h.spentBuying() + "/" + h.spentSelling()
                        + " is not an open hold");
                continue;
            }
            final BigDecimal original = h.remaining().add(h.spentBuying()).add(h.spentSelling());
            if (!fitsLong(h.remaining()) || !fitsLong(original)) {
                bad.add(what + ": remaining " + h.remaining() + " / original " + original
                        + " do not fit a 64-bit amount");
                continue;
            }
            heldPerAccount.merge(new AccountAsset(h.accountId(), h.asset()), h.remaining(), BigDecimal::add);
            final String originalText = original.toPlainString();
            final Map<String, String> fields = new LinkedHashMap<>();
            fields.put("accountId", String.valueOf(h.accountId()));
            fields.put("asset", h.asset());
            fields.put("amount", h.remaining().toPlainString());
            fields.put("original", originalText);
            holdWrites.add(new HashWrite("hold:" + h.orderId(), fields));
            // The lost tombstone was written when the gateway reserved, a moment before the ledger placed the
            // hold; it expires one TTL later. One that would already have expired is not brought back.
            final long left = settings.tombstoneTtl().toSeconds()
                    - Duration.between(h.createdAt(), settings.now()).toSeconds();
            if (left > 0L) {
                holdWrites.add(new StringWrite("ordseen:" + h.orderId(),
                        "R|" + h.accountId() + "|" + h.asset() + "|" + originalText, left));
                tombstones++;
            } else {
                expired++;
            }
        }

        // Balances, each checked against the holds that claim its locked funds.
        int balances = 0;
        final Map<AccountAsset, BigDecimal> unmatched = new HashMap<>(heldPerAccount);
        for (final LedgerState.AccountBalance a : ledger.accounts()) {
            final AccountAsset key = new AccountAsset(a.accountId(), a.asset());
            final String what = "account " + a.accountId() + " " + a.asset();
            final BigDecimal held = unmatched.remove(key);
            final BigDecimal holds = held == null ? BigDecimal.ZERO : held;
            if (a.available().signum() < 0 || a.locked().signum() < 0 || !fitsLong(a.available())
                    || !fitsLong(a.locked())) {
                bad.add(what + ": available " + a.available() + ", locked " + a.locked()
                        + " is not a balance the risk store can hold");
                continue;
            }
            if (a.available().add(a.locked()).compareTo(MAX_BALANCE) > 0) {
                bad.add(what + ": available + locked = " + a.available().add(a.locked()) + " is above the account "
                        + "limit " + MAX_BALANCE);
                continue;
            }
            if (a.locked().compareTo(holds) != 0) {
                bad.add(what + ": locked " + a.locked() + " but its open holds add up to " + holds
                        + " (accounts and order_holds disagree)");
                continue;
            }
            final Map<String, String> fields = new LinkedHashMap<>();
            fields.put("available", a.available().toPlainString());
            fields.put("locked", a.locked().toPlainString());
            writes.add(new HashWrite("bal:" + a.accountId() + ":" + a.asset(), fields));
            balances++;
        }
        unmatched.forEach((k, v) -> bad.add("account " + k.accountId() + " " + k.asset() + ": open holds of " + v
                + " but no accounts row"));
        writes.addAll(holdWrites);

        // One mark per configured symbol that has traded: the next trade risk sync applies is exactly the one after.
        int marks = 0;
        int fingerprints = 0;
        for (final LedgerState.SymbolTrades t : new TreeMap<>(ledger.symbols()).values()) {
            if (t.foreignIds() > 0L) {
                warnings.add("symbol " + t.symbolId() + ": " + t.foreignIds() + " trades in the ledger have ids that "
                        + "do not encode this symbol (not written by the engine); they are ignored for the mark");
            }
            if (t.highestTradeId() <= 0L) {
                continue;
            }
            if ((t.highestTradeId() >>> 40) != t.symbolId()) {
                bad.add("symbol " + t.symbolId() + ": highest trade id " + t.highestTradeId() + " is not of this symbol");
                continue;
            }
            if (t.trades() != t.highestNumber()) {
                warnings.add("symbol " + t.symbolId() + ": the ledger has " + t.trades() + " trades but the highest "
                        + "is number " + t.highestNumber() + ", so " + (t.highestNumber() - t.trades()) + " trade ids "
                        + "are not in it. The ledger does not check trade ids for gaps (ADR 0017); the balances "
                        + "rebuilt here are the ledger's, gap included, and risk sync continues after "
                        + t.highestTradeId());
            }
            writes.add(new HashFieldWrite(LAST_TRADE_KEY, String.valueOf(t.symbolId()), padded(t.highestTradeId())));
            if (t.lastTradeFingerprint() != null) {
                writes.add(new HashFieldWrite(LAST_TRADE_HASH_KEY, String.valueOf(t.symbolId()), t.lastTradeFingerprint()));
                fingerprints++;
            }
            marks++;
        }

        for (final String eventId : ledger.depositEventIds()) {
            writes.add(new StringWrite("credited:" + eventId, "1", 0L));
        }

        int floors = 0;
        long orderFloor = 0L;
        if (ledger.highestOrderId() >= MAX_EXACT_ID) {
            // order_id.lua computes max(current + 1, floor) in Lua numbers: exact only below 2^53.
            bad.add("the highest order id in the ledger, " + ledger.highestOrderId() + ", is not below 2^53: the "
                    + "order-id sequence cannot continue above it exactly (order_id.lua)");
        } else if (ledger.highestOrderId() > 0L) {
            orderFloor = Math.min(MAX_EXACT_ID - 1L, Math.addExact(ledger.highestOrderId(), settings.orderIdMargin()));
            writes.add(new FloorWrite(settings.orderSequenceKey(), orderFloor));
            floors++;
        }
        if (settings.demoSequenceKey() != null && ledger.highestAccountId() > 0L) {
            writes.add(new FloorWrite(settings.demoSequenceKey(), ledger.highestAccountId()));
            floors++;
        }
        return new RebuildPlan(writes, bad, warnings, new Counts(balances, holdWrites.size() - tombstones,
                tombstones, expired, marks, fingerprints, ledger.depositEventIds().size(), floors), orderFloor);
    }

    private static boolean fitsLong(final BigDecimal v) {
        return v.scale() <= 0 && v.compareTo(LONG_MAX) <= 0 && v.compareTo(BigDecimal.valueOf(Long.MIN_VALUE)) >= 0;
    }

    /** A trade id as {@code apply_trade.lua} stores it: exactly 19 digits. */
    static String padded(final long tradeId) {
        final String digits = Long.toString(tradeId);
        return "0".repeat(19 - digits.length()) + digits;
    }
}
