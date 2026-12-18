package com.vortex.matching.book;

import com.vortex.matching.model.BookDiffEvent;
import com.vortex.matching.model.OrderEvent;
import com.vortex.matching.model.TradeEvent;

/**
 * Zero-allocation callback interface invoked by the single-threaded {@link OrderBook}.
 * Implementations MUST NOT retain references to the event instances beyond the callback.
 */
public interface OrderBookEventListener {
    void onTrade(TradeEvent trade);

    void onOrderEvent(OrderEvent event);

    void onBookDiff(BookDiffEvent diff);
}
