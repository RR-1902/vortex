package com.vortex.marketdata;

import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MarketDataWebSocketServerTest {

    @Test
    void streamsLiveMarketDataFramesOverRealNettyWebSocket() throws Exception {
        final MarketDataBroadcaster broadcaster = new MarketDataBroadcaster(32);
        try (MarketDataWebSocketServer server = new MarketDataWebSocketServer(broadcaster, 2)) {
            server.start(0);

            final List<String> received = new CopyOnWriteArrayList<>();
            final CountDownLatch gotTwo = new CountDownLatch(2);

            final WebSocket ws = HttpClient.newHttpClient()
                    .newWebSocketBuilder()
                    .buildAsync(URI.create("ws://127.0.0.1:" + server.port() + MarketDataWebSocketServer.WS_PATH),
                            new WebSocket.Listener() {
                                @Override
                                public CompletionStage<?> onText(final WebSocket webSocket, final CharSequence data,
                                                                 final boolean last) {
                                    received.add(data.toString());
                                    gotTwo.countDown();
                                    return WebSocket.Listener.super.onText(webSocket, data, last);
                                }
                            })
                    .get(30, TimeUnit.SECONDS);

            // Wait briefly for server HandshakeComplete registration.
            final long deadline = System.currentTimeMillis() + 15_000;
            while (server.connectedChannels() < 1 && System.currentTimeMillis() < deadline) {
                Thread.onSpinWait();
            }
            assertEquals(1, server.connectedChannels());

            server.broadcastText("{\"type\":\"diff\",\"price\":50000,\"qty\":3}");
            server.broadcastText("{\"type\":\"trade\",\"price\":50000,\"qty\":2}");

            assertTrue(gotTwo.await(5, TimeUnit.SECONDS), "Timed out waiting for WS frames");
            assertTrue(received.get(0).contains("\"type\":\"diff\""));
            assertTrue(received.get(1).contains("\"type\":\"trade\""));

            final CompletableFuture<WebSocket> closeFuture = ws.sendClose(WebSocket.NORMAL_CLOSURE, "bye");
            closeFuture.get(3, TimeUnit.SECONDS);
        }
    }

    @Test
    void longLivedSubscriberKeepsReceivingWellPastTheInProcessQueueSize() throws Exception {
        // In-process queue capacity 32; a WebSocket client must not be capped by it.
        final MarketDataBroadcaster broadcaster = new MarketDataBroadcaster(32);
        try (MarketDataWebSocketServer server = new MarketDataWebSocketServer(broadcaster, 2)) {
            server.start(0);
            final int messages = 500;
            final CountDownLatch all = new CountDownLatch(messages);
            final WebSocket ws = HttpClient.newHttpClient().newWebSocketBuilder()
                    .buildAsync(URI.create("ws://127.0.0.1:" + server.port() + MarketDataWebSocketServer.WS_PATH),
                            new WebSocket.Listener() {
                                @Override
                                public CompletionStage<?> onText(final WebSocket webSocket, final CharSequence data,
                                                                 final boolean last) {
                                    all.countDown();
                                    return WebSocket.Listener.super.onText(webSocket, data, last);
                                }
                            })
                    .get(30, TimeUnit.SECONDS);
            final long deadline = System.currentTimeMillis() + 15_000;
            while (server.connectedChannels() < 1 && System.currentTimeMillis() < deadline) {
                Thread.onSpinWait();
            }

            for (int i = 0; i < messages; i++) {
                server.broadcastText("{\"type\":\"tick\",\"seq\":" + i + "}");
                Thread.sleep(1L); // a steady feed, not a burst: this is about lifetime, not backpressure
            }

            assertTrue(all.await(10, TimeUnit.SECONDS), "only " + (messages - all.getCount()) + " of " + messages + " arrived");
            assertEquals(1, server.connectedChannels(), "the subscriber must still be connected");
            ws.sendClose(WebSocket.NORMAL_CLOSURE, "bye").get(3, TimeUnit.SECONDS);
        }
    }
}
