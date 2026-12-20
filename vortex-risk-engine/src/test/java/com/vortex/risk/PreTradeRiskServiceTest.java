package com.vortex.risk;

import com.vortex.contracts.OrderCommandMessage;
import com.vortex.contracts.SymbolConfig;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PreTradeRiskServiceTest {
    private static final SymbolConfig BTC_USD = new SymbolConfig(1, "BTC-USD", "BTC", "USD", 100L, 1L);

    @Test
    void reservesQuoteForBuyAndBaseForSellAndPreventsOverdraft() {
        final AtomicInMemoryBalanceHoldStore store = new AtomicInMemoryBalanceHoldStore();
        store.creditAvailableOnce("dep-1", 1L, "USD", 100_000L);
        store.creditAvailableOnce("dep-2", 2L, "BTC", 10L);

        final PreTradeRiskService risk = new PreTradeRiskService(store, Map.of("BTC-USD", BTC_USD));

        final var okBuy = risk.evaluateAndReserve(order(101L, 1L, "BUY", "LIMIT", 10_000L, 5L), 0L);
        assertTrue(okBuy.accepted());
        assertEquals(50_000L, okBuy.heldAmount());
        assertEquals(new BalanceHoldStore.Balance(50_000L, 50_000L), store.getBalance(1L, "USD"));

        // Duplicate orderId is idempotent and does NOT double-lock!
        final var dupBuy = risk.evaluateAndReserve(order(101L, 1L, "BUY", "LIMIT", 10_000L, 5L), 0L);
        assertTrue(dupBuy.accepted());
        assertEquals("DUPLICATE_IDEMPOTENT", dupBuy.reason());
        assertEquals(new BalanceHoldStore.Balance(50_000L, 50_000L), store.getBalance(1L, "USD"));

        // Unfunded order rejected.
        final var badBuy = risk.evaluateAndReserve(order(102L, 1L, "BUY", "LIMIT", 60_000L, 1L), 0L);
        assertFalse(badBuy.accepted());
        assertEquals("INSUFFICIENT_FUNDS", badBuy.reason());

        // Cancel releases full hold idempotently.
        store.release(101L, 0L);
        store.release(101L, 0L);
        assertEquals(new BalanceHoldStore.Balance(100_000L, 0L), store.getBalance(1L, "USD"));

        // Sell reserves base asset.
        final var okSell = risk.evaluateAndReserve(order(201L, 2L, "SELL", "LIMIT", 10_000L, 4L), 0L);
        assertTrue(okSell.accepted());
        assertEquals(new BalanceHoldStore.Balance(6L, 4L), store.getBalance(2L, "BTC"));
    }

    @Test
    void concurrentBurstCannotDoubleSpendAvailableBalance() throws Exception {
        final AtomicInMemoryBalanceHoldStore store = new AtomicInMemoryBalanceHoldStore();
        store.creditAvailableOnce("dep-3", 1L, "USD", 1_000L);
        final PreTradeRiskService risk = new PreTradeRiskService(store, Map.of("BTC-USD", BTC_USD));

        final int attempts = 50;
        final AtomicInteger accepted = new AtomicInteger();

        try (ExecutorService pool = Executors.newFixedThreadPool(8)) {
            final List<Future<?>> futures = new ArrayList<>();
            for (int i = 1; i <= attempts; i++) {
                final long id = i;
                futures.add(pool.submit(() -> {
                    final var d = risk.evaluateAndReserve(order(id, 1L, "BUY", "LIMIT", 100L, 1L), 0L);
                    if (d.accepted()) {
                        accepted.incrementAndGet();
                    }
                }));
            }
            for (final Future<?> f : futures) {
                f.get();
            }
        }

        assertEquals(10, accepted.get());
        assertEquals(new BalanceHoldStore.Balance(0L, 1_000L), store.getBalance(1L, "USD"));
    }

    @Test
    void rejectsOverflowingNotionalAndMissingMarketBuyCap() {
        final AtomicInMemoryBalanceHoldStore store = new AtomicInMemoryBalanceHoldStore();
        store.creditAvailableOnce("dep-4", 1L, "USD", 1_000L);
        final PreTradeRiskService risk = new PreTradeRiskService(store, Map.of("BTC-USD", BTC_USD));

        final var overflow = risk.evaluateAndReserve(order(1L, 1L, "BUY", "LIMIT", Long.MAX_VALUE, 2L), 0L);
        assertFalse(overflow.accepted());
        assertEquals("NOTIONAL_OVERFLOW", overflow.reason());

        final var marketNoCap = risk.evaluateAndReserve(order(2L, 1L, "BUY", "MARKET", 0L, 1L), 0L);
        assertFalse(marketNoCap.accepted());
        assertEquals("MISSING_MARKET_BUY_CAP", marketNoCap.reason());
    }

    /** What can be decided without a balance is decided by staticRejection, identically to evaluateAndReserve. */
    @Test
    void staticRejectionNamesEveryRefusalThatNeedsNoBalanceAndBoundsTheAmounts() {
        final AtomicInMemoryBalanceHoldStore store = new AtomicInMemoryBalanceHoldStore();
        final PreTradeRiskService risk = new PreTradeRiskService(store, Map.of("BTC-USD", BTC_USD));
        final long max = com.vortex.contracts.AmountLimits.MAX_ORDER_AMOUNT;

        assertEquals("INVALID_QUANTITY", risk.staticRejection(order(0L, 0L, "BUY", "LIMIT", 100L, 0L), 0L).orElseThrow());
        assertEquals("INVALID_PRICE", risk.staticRejection(order(0L, 0L, "BUY", "LIMIT", 0L, 1L), 0L).orElseThrow());
        assertEquals("MISSING_MARKET_BUY_CAP",
                risk.staticRejection(order(0L, 0L, "BUY", "MARKET", 0L, 1L), 0L).orElseThrow());
        assertEquals("NOTIONAL_OVERFLOW",
                risk.staticRejection(order(0L, 0L, "BUY", "LIMIT", Long.MAX_VALUE, 2L), 0L).orElseThrow());
        assertEquals("AMOUNT_TOO_LARGE", risk.staticRejection(order(0L, 0L, "BUY", "LIMIT", max + 1, 1L), 0L).orElseThrow());
        assertEquals("AMOUNT_TOO_LARGE", risk.staticRejection(order(0L, 0L, "SELL", "LIMIT", 1L, max + 1), 0L).orElseThrow());
        assertEquals("AMOUNT_TOO_LARGE",
                risk.staticRejection(order(0L, 0L, "BUY", "LIMIT", 2_000_000_000L, 1_000_000_000L), 0L).orElseThrow());
        // A sell holds only its quantity, but its limit price times its quantity is what its trades will credit.
        assertEquals("AMOUNT_TOO_LARGE",
                risk.staticRejection(order(0L, 0L, "SELL", "LIMIT", 2_000_000_000L, 1_000_000_000L), 0L).orElseThrow());
        assertEquals("NOTIONAL_OVERFLOW",
                risk.staticRejection(order(0L, 0L, "SELL", "LIMIT", max, max), 0L).orElseThrow());
        assertEquals("AMOUNT_TOO_LARGE", risk.staticRejection(order(0L, 0L, "BUY", "MARKET", 0L, 1L), max + 1).orElseThrow());

        // At the bounds, and for ordinary orders, nothing is refused here; no order id is needed to ask.
        assertTrue(risk.staticRejection(order(0L, 0L, "BUY", "LIMIT", 1_000_000_000L, 1_000_000_000L), 0L).isEmpty());
        assertTrue(risk.staticRejection(order(0L, 0L, "SELL", "LIMIT", 1L, max), 0L).isEmpty());
        assertTrue(risk.staticRejection(order(0L, 0L, "BUY", "MARKET", 0L, 5L), max).isEmpty());
        assertTrue(risk.staticRejection(order(0L, 0L, "SELL", "MARKET", 0L, 5L), 0L).isEmpty());

        // evaluateAndReserve gives the same reasons (it is the same code), and reserves nothing for them.
        assertEquals("AMOUNT_TOO_LARGE", risk.evaluateAndReserve(order(9L, 1L, "BUY", "LIMIT", max + 1, 1L), 0L).reason());
        assertEquals("INVALID_QUANTITY", risk.evaluateAndReserve(order(9L, 1L, "BUY", "LIMIT", 100L, -1L), 0L).reason());
    }

    @Test
    void exposesTheServersSymbolConfiguration() {
        final PreTradeRiskService risk = new PreTradeRiskService(new AtomicInMemoryBalanceHoldStore(),
                Map.of("BTC-USD", BTC_USD));
        assertEquals(BTC_USD, risk.symbolConfig("BTC-USD").orElseThrow());
        assertTrue(risk.symbolConfig("ETH-USD").isEmpty());
        assertTrue(risk.symbolConfig(null).isEmpty());
    }

    private static OrderCommandMessage order(long id, long acct, String side, String type, long price, long qty) {
        return new OrderCommandMessage("evt-" + id, "NEW_ORDER", 1, "BTC-USD", id, acct,
                side, type, "GTC", "CANCEL_RESTING", price, qty, id, id);
    }
}
