package com.vortex.contracts;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The set of tradable symbols a deployment serves, parsed once from configuration and shared by every service
 * so they can never disagree about a symbol's id, assets or scales.
 *
 * <p>Text form (env {@code VORTEX_SYMBOLS}): comma-separated entries
 * {@code symbol:symbolId:baseAsset:quoteAsset:priceScale:qtyScale}, e.g.
 * {@code BTC-USD:1:BTC:USD:100:100000000,ETH-USD:2:ETH:USD:100:100000000}.
 *
 * <p><b>One unit per asset.</b> Every symbol's balances of an asset live in the same account row
 * ({@code bal:<account>:<asset>} in the risk store, {@code accounts(account_id, asset)} in the ledger), and
 * the engine holds and settles raw integers without rescaling. A <em>base</em> asset is therefore counted in
 * units of {@code 1 / qtyScale}, a <em>quote</em> asset in units of {@code 1 / (priceScale x qtyScale)}. If two
 * symbols gave the same asset two different units, one integer balance would mean two different amounts
 * depending on which book spends it: selling 1.0 on one book could fund buying 100.0 on another. A catalog
 * like that is refused here, naming the asset and the two symbols, before any service starts.
 */
public final class SymbolCatalog {
    public static final String DEFAULT_SPEC = "BTC-USD:1:BTC:USD:100:100000000";

    private final Map<String, SymbolConfig> byName;
    private final Map<Integer, SymbolConfig> byId;

    private SymbolCatalog(final Map<String, SymbolConfig> byName, final Map<Integer, SymbolConfig> byId) {
        requireOneUnitPerAsset(byName.values());
        this.byName = Map.copyOf(byName);
        this.byId = Map.copyOf(byId);
        this.ordered = List.copyOf(byName.values());
    }

    private final List<SymbolConfig> ordered;

    public static SymbolCatalog parse(final String spec) {
        if (spec == null || spec.isBlank()) {
            throw new IllegalArgumentException("symbol spec must not be blank");
        }
        final Map<String, SymbolConfig> byName = new LinkedHashMap<>();
        final Map<Integer, SymbolConfig> byId = new LinkedHashMap<>();
        for (final String raw : spec.split(",")) {
            final String entry = raw.trim();
            if (entry.isEmpty()) {
                continue;
            }
            final String[] f = entry.split(":");
            if (f.length != 6) {
                throw new IllegalArgumentException(
                        "symbol entry must be symbol:id:base:quote:priceScale:qtyScale, got: " + entry);
            }
            final SymbolConfig cfg;
            try {
                cfg = new SymbolConfig(Integer.parseInt(f[1].trim()), f[0].trim(), f[2].trim(), f[3].trim(),
                        Long.parseLong(f[4].trim()), Long.parseLong(f[5].trim()));
            } catch (final NumberFormatException e) {
                throw new IllegalArgumentException("bad number in symbol entry: " + entry, e);
            }
            if (byName.putIfAbsent(cfg.symbol(), cfg) != null) {
                throw new IllegalArgumentException("duplicate symbol: " + cfg.symbol());
            }
            if (byId.putIfAbsent(cfg.symbolId(), cfg) != null) {
                throw new IllegalArgumentException("duplicate symbolId: " + cfg.symbolId());
            }
        }
        if (byName.isEmpty()) {
            throw new IllegalArgumentException("symbol spec has no entries");
        }
        return new SymbolCatalog(byName, byId);
    }

    public static SymbolCatalog of(final Collection<SymbolConfig> symbols) {
        final Map<String, SymbolConfig> byName = new LinkedHashMap<>();
        final Map<Integer, SymbolConfig> byId = new LinkedHashMap<>();
        for (final SymbolConfig cfg : symbols) {
            if (byName.putIfAbsent(cfg.symbol(), cfg) != null || byId.putIfAbsent(cfg.symbolId(), cfg) != null) {
                throw new IllegalArgumentException("duplicate symbol or id: " + cfg.symbol());
            }
        }
        if (byName.isEmpty()) {
            throw new IllegalArgumentException("at least one symbol is required");
        }
        return new SymbolCatalog(byName, byId);
    }

    private record AssetUnit(BigInteger unitsPerWhole, String symbol, String role) {
    }

    /**
     * How many raw units make one whole unit of each asset, per symbol and role; throws if any asset would get
     * two different answers, or if a symbol trades an asset against itself.
     */
    private static void requireOneUnitPerAsset(final Collection<SymbolConfig> symbols) {
        final Map<String, AssetUnit> units = new LinkedHashMap<>();
        for (final SymbolConfig cfg : symbols) {
            if (cfg.baseAsset().equals(cfg.quoteAsset())) {
                throw new IllegalArgumentException("symbol " + cfg.symbol() + " trades " + cfg.baseAsset()
                        + " against itself: base and quote asset must differ");
            }
            final BigInteger base = BigInteger.valueOf(cfg.qtyScale());
            final BigInteger quote = BigInteger.valueOf(cfg.priceScale()).multiply(base);
            for (final AssetUnit mine : List.of(new AssetUnit(base, cfg.symbol(), "base"),
                    new AssetUnit(quote, cfg.symbol(), "quote"))) {
                final String asset = "base".equals(mine.role()) ? cfg.baseAsset() : cfg.quoteAsset();
                final AssetUnit first = units.putIfAbsent(asset, mine);
                if (first != null && !first.unitsPerWhole().equals(mine.unitsPerWhole())) {
                    throw new IllegalArgumentException("asset " + asset + " would be counted in two different "
                            + "units: 1/" + first.unitsPerWhole() + " as the " + first.role() + " asset of "
                            + first.symbol() + " and 1/" + mine.unitsPerWhole() + " as the " + mine.role()
                            + " asset of " + mine.symbol() + ". All symbols share one balance per asset, so its "
                            + "unit must be the same everywhere: a base asset's unit is 1/qtyScale, a quote "
                            + "asset's is 1/(priceScale x qtyScale). Change the scales so they agree.");
                }
            }
        }
        // The amount limits are in raw units (AmountLimits): an account holds at most Long.MAX_VALUE / 4 of an asset,
        // one order spends at most 10^18. Divided by an asset's units per whole, that is what those limits mean in
        // whole units; with priceScale = qtyScale = 10^8 an account could hold 230 dollars (third review L4).
        for (final Map.Entry<String, AssetUnit> e : units.entrySet()) {
            if (e.getValue().unitsPerWhole().compareTo(MAX_UNITS_PER_WHOLE) > 0) {
                throw new IllegalArgumentException("asset " + e.getKey() + " would be counted in units of 1/"
                        + e.getValue().unitsPerWhole() + " (" + e.getValue().role() + " asset of "
                        + e.getValue().symbol() + "). The amount limits are in those units, so one account could hold "
                        + "only " + BigInteger.valueOf(AmountLimits.MAX_ACCOUNT_BALANCE).divide(e.getValue()
                        .unitsPerWhole()) + " whole " + e.getKey() + ". The rule: an asset's units per whole (qtyScale "
                        + "for a base asset, priceScale x qtyScale for a quote asset) must be at most 10^12, so an "
                        + "account can hold at least 2.3 million whole units and one order can spend at least a "
                        + "million. Use smaller scales.");
            }
        }
    }

    /** See the check above: 10^12 raw units per whole unit at most. */
    static final BigInteger MAX_UNITS_PER_WHOLE = BigInteger.TEN.pow(12);

    /** Symbols in the order they were configured. */
    public List<SymbolConfig> all() {
        return ordered;
    }

    public SymbolConfig byName(final String symbol) {
        return byName.get(symbol);
    }

    public SymbolConfig byId(final int symbolId) {
        return byId.get(symbolId);
    }

    public Map<String, SymbolConfig> asNameMap() {
        return byName;
    }

    public Map<Integer, SymbolConfig> asIdMap() {
        return byId;
    }

    /** Every distinct asset code traded, base and quote, in first-seen order. */
    public List<String> assets() {
        final List<String> out = new ArrayList<>();
        for (final SymbolConfig cfg : ordered) {
            if (!out.contains(cfg.baseAsset())) {
                out.add(cfg.baseAsset());
            }
            if (!out.contains(cfg.quoteAsset())) {
                out.add(cfg.quoteAsset());
            }
        }
        return out;
    }
}
