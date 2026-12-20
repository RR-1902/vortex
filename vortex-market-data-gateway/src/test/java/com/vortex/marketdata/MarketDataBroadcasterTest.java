package com.vortex.marketdata;

import com.vortex.contracts.BookDiffMessage;
import com.vortex.marketdata.MarketDataBroadcaster.SubscriberSession;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MarketDataBroadcasterTest {

    @Test
    void slowConsumerIsDisconnectedWithoutBlockingFastSubscribers() {
        final MarketDataBroadcaster broadcaster = new MarketDataBroadcaster(4);
        final AtomicReference<String> slowReason = new AtomicReference<>();

        final SubscriberSession slow = broadcaster.subscribe("slow-1", slowReason::set);
        final SubscriberSession fast = broadcaster.subscribe("fast-1", ignored -> {});

        final List<String> fastReceived = new ArrayList<>();
        for (int i = 1; i <= 10; i++) {
            broadcaster.broadcast("{\"seq\":" + i + "}");
            String msg;
            while ((msg = fast.poll()) != null) {
                fastReceived.add(msg);
            }
        }

        assertEquals(10, fastReceived.size());
        assertTrue(fast.isConnected());
        assertFalse(slow.isConnected());
        assertEquals("SLOW_CONSUMER", slowReason.get());
        assertEquals(1, broadcaster.activeSubscribers());
        assertEquals(1, broadcaster.slowConsumersDropped());
    }

    @Test
    void supportsLargeSubscriberFanOutCleanly() {
        final int subscriberCount = 1_000;
        final MarketDataBroadcaster broadcaster = new MarketDataBroadcaster(16);
        final List<SubscriberSession> all = new ArrayList<>(subscriberCount);
        for (int i = 0; i < subscriberCount; i++) {
            all.add(broadcaster.subscribe("s-" + i, ignored -> {}));
        }

        final int dropped = broadcaster.broadcast("{\"type\":\"tick\",\"price\":50000}");
        assertEquals(0, dropped);
        assertEquals(subscriberCount, broadcaster.activeSubscribers());
        for (final SubscriberSession s : all) {
            assertEquals("{\"type\":\"tick\",\"price\":50000}", s.poll());
        }

        final String prom = new VortexMetrics(broadcaster).renderPrometheusText(1_000_000L, 0);
        assertTrue(prom.contains("vortex_market_data_active_subscribers 1000"));
        assertTrue(prom.contains("vortex_settlement_drift_findings 0"));
    }

    @Test
    void l2OrderBookViewAppliesUpdatesAndDeletesZeroQtyLevels() {
        final L2OrderBookView view = new L2OrderBookView(1);
        view.apply(new BookDiffMessage(1, "BUY", 100_00L, 5L, 1, 1L, 1L));
        view.apply(new BookDiffMessage(1, "BUY", 101_00L, 8L, 2, 2L, 2L));
        view.apply(new BookDiffMessage(1, "SELL", 102_00L, 4L, 1, 3L, 3L));
        view.apply(new BookDiffMessage(1, "BUY", 101_00L, 0L, 0, 4L, 4L));
        view.settle();

        final var snap = view.snapshot(5);
        assertEquals(1, snap.bids().size());
        assertEquals(100_00L, snap.bids().get(0).price());
        assertEquals(1, snap.asks().size());
        assertEquals(4L, snap.lastSequence());
    }
}
