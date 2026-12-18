package com.vortex.matching.engine;

import com.vortex.matching.book.OrderBookEventListener;
import com.vortex.matching.model.BookDiffEvent;
import com.vortex.matching.model.OrderEvent;
import com.vortex.matching.model.TradeEvent;

/**
 * Allocation-free listener used in pure matching-core benchmarks and tests that only inspect counts.
 */
public final class NoOpEventListener implements OrderBookEventListener {
    private long tradeCount;
    private long orderEventCount;
    private long bookDiffCount;

    @Override
    public void onTrade(final TradeEvent trade) {
        tradeCount++;
    }

    @Override
    public void onOrderEvent(final OrderEvent event) {
        orderEventCount++;
    }

    @Override
    public void onBookDiff(final BookDiffEvent diff) {
        bookDiffCount++;
    }

    public long tradeCount() {
        return tradeCount;
    }

    public long orderEventCount() {
        return orderEventCount;
    }

    public long bookDiffCount() {
        return bookDiffCount;
    }

    public void reset() {
        tradeCount = 0L;
        orderEventCount = 0L;
        bookDiffCount = 0L;
    }
}
