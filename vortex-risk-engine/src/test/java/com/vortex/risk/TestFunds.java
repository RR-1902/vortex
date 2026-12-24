package com.vortex.risk;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Test-side shorthand for the two things only events do in production: crediting funds (a deposit event) and
 * spending part of a hold (a trade). Remembers what it created so a live test can remove it from Redis again.
 */
final class TestFunds {
    /** An order id no hold exists for: the other side of a trade that should spend only one hold. */
    static final long NO_ORDER = 0L;

    private final BalanceHoldStore store;
    private final int symbolId;
    private final long sinkAccount;
    private final List<String> creditEvents = new ArrayList<>();
    private long nextTradeId = 1L;

    /**
     * @param symbolId    trades made here use this symbol id; nothing else may use it on the same store
     * @param sinkAccount the proceeds of the n-th {@link #spend} go to account {@code sinkAccount + n}; none of
     *                    those may be an account a test asserts on
     */
    TestFunds(final BalanceHoldStore store, final int symbolId, final long sinkAccount) {
        this.store = store;
        this.symbolId = symbolId;
        this.sinkAccount = sinkAccount;
    }

    synchronized void fund(final long accountId, final String asset, final long amount) {
        final String eventId = "test-fund-" + UUID.randomUUID();
        creditEvents.add(eventId);
        assertTrue(store.creditAvailableOnce(eventId, accountId, asset, amount));
    }

    /**
     * A trade in which {@code orderId} (owned by {@code accountId}, holding {@code asset}) is the buyer and
     * spends {@code amount}; the seller is a fresh sink account and has no hold.
     */
    synchronized void spend(final long orderId, final long accountId, final String asset, final long amount) {
        final long tradeId = nextTradeId++;
        assertTrue(store.applyTrade(symbolId, tradeId, orderId, NO_ORDER, accountId, sinkAccount + tradeId, asset,
                "TESTBASE", amount, 1L).applied());
    }

    int symbolId() {
        return symbolId;
    }

    synchronized List<String> creditEvents() {
        return List.copyOf(creditEvents);
    }
}
