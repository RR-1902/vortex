package com.vortex.contracts;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SymbolCatalogTest {
    @Test
    void symbolsThatAgreeOnEveryAssetsUnitAreAccepted() {
        // USD is the quote of both with the same priceScale x qtyScale (100 x 10^8); BTC and ETH are bases.
        final SymbolCatalog catalog =
                SymbolCatalog.parse("BTC-USD:1:BTC:USD:100:100000000,ETH-USD:2:ETH:USD:100:100000000");
        assertEquals(List.of("BTC", "USD", "ETH"), catalog.assets());
        // The same product from different factors is the same unit.
        assertDoesNotThrow(() -> SymbolCatalog.parse("A-USD:1:A:USD:100:1000,B-USD:2:B:USD:1000:100"));
        // Base in one symbol and quote in another, with matching units: 1/10^8 both ways.
        assertDoesNotThrow(() -> SymbolCatalog.parse("BTC-USD:1:BTC:USD:100:100000000,ETH-BTC:2:ETH:BTC:100000:1000"));
    }

    @Test
    void aQuoteAssetWithTwoDifferentProductsIsRefusedNamingTheAssetAndBothSymbols() {
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> SymbolCatalog.parse("BTC-USD:1:BTC:USD:100:1,ETH-USD:2:ETH:USD:100:100000000"));
        assertTrue(e.getMessage().contains("asset USD"), e.getMessage());
        assertTrue(e.getMessage().contains("BTC-USD") && e.getMessage().contains("ETH-USD"), e.getMessage());
        assertTrue(e.getMessage().contains("1/100 ") && e.getMessage().contains("1/10000000000 "), e.getMessage());
    }

    @Test
    void anAssetThatIsBaseInOneSymbolAndQuoteInAnotherMustHaveOneUnit() {
        // BTC as base of BTC-USD: 1/10^8. BTC as quote of ETH-BTC: 1/(10^8 x 10^8). One balance, two meanings.
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> SymbolCatalog.parse("BTC-USD:1:BTC:USD:100:100000000,ETH-BTC:2:ETH:BTC:100000000:100000000"));
        assertTrue(e.getMessage().contains("asset BTC"), e.getMessage());
        assertTrue(e.getMessage().contains("base asset of BTC-USD"), e.getMessage());
        assertTrue(e.getMessage().contains("quote asset of ETH-BTC"), e.getMessage());
    }

    @Test
    void theCheckAlsoGuardsCatalogsBuiltInCodeAndProductsBeyondSixtyFourBits() {
        assertThrows(IllegalArgumentException.class, () -> SymbolCatalog.of(List.of(
                new SymbolConfig(1, "A-USD", "A", "USD", 100L, 1L),
                new SymbolConfig(2, "B-USD", "B", "USD", 1_000L, 1L))));
        // priceScale x qtyScale overflows a long here; the comparison must not wrap around and call them equal.
        assertThrows(IllegalArgumentException.class, () -> SymbolCatalog.of(List.of(
                new SymbolConfig(1, "A-USD", "A", "USD", 1L << 62, 4L),
                new SymbolConfig(2, "B-USD", "B", "USD", 1L << 62, 8L))));
    }

    @Test
    void aSymbolCannotTradeAnAssetAgainstItself() {
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> SymbolCatalog.parse("USD-USD:1:USD:USD:100:1"));
        assertTrue(e.getMessage().contains("against itself"), e.getMessage());
    }

    /** L4 (third review): scales so fine that the raw-unit amount limits would mean almost nothing are refused. */
    @Test
    void scalesThatMakeTheAmountLimitsMeaninglessAreRefused() {
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> SymbolCatalog.parse("BTC-USD:1:BTC:USD:100000000:100000000"));
        assertTrue(e.getMessage().contains("asset USD") && e.getMessage().contains("at most 10^12")
                && e.getMessage().contains("only 230 whole USD"), e.getMessage());
        assertDoesNotThrow(() -> SymbolCatalog.parse("BTC-USD:1:BTC:USD:10000:100000000"), "10^12 exactly");
        assertDoesNotThrow(() -> SymbolCatalog.parse("BTC-USD:1:BTC:USD:100:100000000"), "the default");
    }
}
