package com.vortex.contracts;

/**
 * Defines fixed-point scaling for a tradable symbol pair.
 * Example: BTC-USD with {@code priceScale = 100} (cents) and {@code qtyScale = 100_000_000} (satoshis).
 */
public record SymbolConfig(
        int symbolId,
        String symbol,
        String baseAsset,
        String quoteAsset,
        long priceScale,
        long qtyScale
) {
    public SymbolConfig {
        if (symbolId <= 0) {
            throw new IllegalArgumentException("symbolId must be positive");
        }
        if (symbol == null || symbol.isBlank()) {
            throw new IllegalArgumentException("symbol must not be blank");
        }
        if (baseAsset == null || baseAsset.isBlank() || quoteAsset == null || quoteAsset.isBlank()) {
            throw new IllegalArgumentException("assets must not be blank");
        }
        if (priceScale <= 0 || qtyScale <= 0) {
            throw new IllegalArgumentException("scales must be positive");
        }
    }
}
