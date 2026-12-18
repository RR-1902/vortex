package com.vortex.matching.engine;

import com.lmax.disruptor.YieldingWaitStrategy;
import com.lmax.disruptor.dsl.ProducerType;
import com.vortex.matching.book.OrderBook;
import com.vortex.matching.model.OrderType;
import com.vortex.matching.model.Side;
import com.vortex.matching.model.StpMode;
import com.vortex.matching.model.TimeInForce;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MatchingEngineTest {

    @Test
    void rejectsNonPowerOfTwoRingBufferSize() {
        final OrderBook book = new OrderBook(1, new NoOpEventListener(), 64, 32);
        assertThrows(IllegalArgumentException.class,
                () -> new MatchingEngine(book, 100, ProducerType.SINGLE, new YieldingWaitStrategy(), null));
    }

    @Test
    void processesSingleProducerCommandsInOrder() {
        final NoOpEventListener listener = new NoOpEventListener();
        final OrderBook book = new OrderBook(1, listener, 1024, 256);

        try (MatchingEngine engine = new MatchingEngine(book)) {
            engine.start();
            engine.submitNewOrder(1, 10, Side.SELL, OrderType.LIMIT, TimeInForce.GTC,
                    StpMode.CANCEL_RESTING, 100_00, 10, System.nanoTime(), 1);
            final long lastSeq = engine.submitNewOrder(2, 20, Side.BUY, OrderType.LIMIT, TimeInForce.GTC,
                    StpMode.CANCEL_RESTING, 100_00, 6, System.nanoTime(), 2);

            engine.awaitProcessed(lastSeq);

            assertEquals(1, listener.tradeCount());
            assertEquals(100_00, book.bestAskPrice());
            assertEquals(4, book.bestAskQty());
            assertEquals(1, book.restingOrderCount());
        }
    }

    @Test
    void awaitProcessedPublishesCompletedTradeAndBookStateWithoutRace() {
        final int pairs = 1_000;
        final NoOpEventListener listener = new NoOpEventListener();
        final OrderBook book = new OrderBook(1, listener, 256, 64);

        try (MatchingEngine engine = new MatchingEngine(book)) {
            engine.start();
            for (int i = 1; i <= pairs; i++) {
                final long sellId = i * 2L - 1L;
                final long buyId = i * 2L;
                engine.submitNewOrder(sellId, 10, Side.SELL, OrderType.LIMIT, TimeInForce.GTC,
                        StpMode.CANCEL_RESTING, 100_00, 1, 0L, sellId);
                final long matchSeq = engine.submitNewOrder(buyId, 20, Side.BUY, OrderType.LIMIT, TimeInForce.GTC,
                        StpMode.CANCEL_RESTING, 100_00, 1, 0L, buyId);

                engine.awaitProcessed(matchSeq);

                assertEquals(i, listener.tradeCount(), "Trade visibility race at pair " + i);
                assertEquals(0, book.restingOrderCount(), "Book state visibility race at pair " + i);
            }
        }
    }

    @Test
    void multiProducerStressMaintainsBookInvariants() throws Exception {
        final int threads = 4;
        final int perThread = 5_000;
        final int total = threads * perThread;

        final NoOpEventListener listener = new NoOpEventListener();
        final OrderBook book = new OrderBook(1, listener, total + 1024, 4096);
        final CountDownLatch done = new CountDownLatch(1);
        final AtomicLong orderIdGen = new AtomicLong(1);

        try (MatchingEngine engine = new MatchingEngine(
                book,
                1 << 14,
                ProducerType.MULTI,
                new YieldingWaitStrategy(),
                (cmd, sequence, endOfBatch) -> {
                    if (sequence == total - 1L) {
                        done.countDown();
                    }
                })) {
            engine.start();

            try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
                final List<Future<?>> futures = new ArrayList<>();
                for (int t = 0; t < threads; t++) {
                    final int tid = t;
                    futures.add(pool.submit(() -> {
                        for (int i = 0; i < perThread; i++) {
                            final long id = orderIdGen.getAndIncrement();
                            final Side side = (i + tid) % 2 == 0 ? Side.BUY : Side.SELL;
                            final long price = 50_000 + ((id * 7) % 40) - 20;
                            engine.submitNewOrder(id, 100 + tid, side, OrderType.LIMIT, TimeInForce.GTC,
                                    StpMode.CANCEL_RESTING, price, (id % 5) + 1, 0L, id);
                        }
                    }));
                }
                for (final Future<?> f : futures) {
                    f.get(10, TimeUnit.SECONDS);
                }
            }

            assertTrue(done.await(10, TimeUnit.SECONDS), "Matching engine did not drain all commands");
            assertEquals(total - 1L, book.lastProcessedSequence());
            assertEquals(total + 1024 - book.restingOrderCount(), book.availableOrderNodes());

            if (book.bestBidPrice() > 0 && book.bestAskPrice() > 0) {
                assertTrue(book.bestBidPrice() < book.bestAskPrice(),
                        "Book left crossed: bid=" + book.bestBidPrice() + " ask=" + book.bestAskPrice());
            }
        }
    }
}
