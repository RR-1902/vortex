package com.vortex.matching.engine;

import com.lmax.disruptor.EventHandler;
import com.vortex.matching.book.OrderBook;
import com.vortex.matching.model.OrderCommand;
import org.agrona.collections.Int2ObjectHashMap;

import java.util.Objects;

/**
 * Single-threaded LMAX Disruptor consumer routing commands to per-symbol {@link OrderBook} instances.
 */
public final class MatchingEngineEventHandler implements EventHandler<OrderCommand> {
    private final Int2ObjectHashMap<OrderBook> books;
    private final OrderBook singleBook; // fast-path cache when hosting a single symbol partition
    private final CommandCompletionHook completionHook;

    @FunctionalInterface
    public interface CommandCompletionHook {
        void onProcessed(OrderCommand command, long sequence, boolean endOfBatch);
    }

    public MatchingEngineEventHandler(final OrderBook singleBook, final CommandCompletionHook completionHook) {
        this.singleBook = Objects.requireNonNull(singleBook, "singleBook must not be null");
        this.books = null;
        this.completionHook = completionHook;
    }

    public MatchingEngineEventHandler(
            final Int2ObjectHashMap<OrderBook> books,
            final CommandCompletionHook completionHook) {
        this.books = Objects.requireNonNull(books, "books must not be null");
        this.singleBook = null;
        this.completionHook = completionHook;
    }

    @Override
    public void onEvent(final OrderCommand event, final long sequence, final boolean endOfBatch) {
        final OrderBook book = singleBook != null ? singleBook : books.get(event.symbolId);
        if (book != null && (singleBook == null || singleBook.symbolId() == event.symbolId)) {
            book.process(event, sequence);
        }
        if (completionHook != null) {
            completionHook.onProcessed(event, sequence, endOfBatch);
        }
        event.reset();
    }
}
