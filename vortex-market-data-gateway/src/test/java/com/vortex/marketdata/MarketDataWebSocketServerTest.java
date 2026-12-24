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

    private static WebSocket.Listener quiet() {
        return new WebSocket.Listener() {
        };
    }

    private static void await(final java.util.function.BooleanSupplier condition, final String what)
            throws InterruptedException {
        final long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(2);
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < deadline, "timed out waiting for: " + what);
            Thread.sleep(5L);
        }
    }

    /** Until the book is complete an upgrade is answered 503, not upgraded; afterwards it is accepted. */
    @Test
    void subscribersAreRefusedWith503UntilTheServerAcceptsThem() throws Exception {
        final java.util.concurrent.atomic.AtomicBoolean caughtUp = new java.util.concurrent.atomic.AtomicBoolean();
        try (MarketDataWebSocketServer server = new MarketDataWebSocketServer(new MarketDataBroadcaster(8), 1)) {
            server.acceptSubscribers(caughtUp::get);
            server.start(0);
            final URI uri = URI.create("ws://127.0.0.1:" + server.port() + MarketDataWebSocketServer.WS_PATH);
            final HttpClient http = HttpClient.newHttpClient();

            final java.util.concurrent.ExecutionException refused = org.junit.jupiter.api.Assertions.assertThrows(
                    java.util.concurrent.ExecutionException.class,
                    () -> http.newWebSocketBuilder().buildAsync(uri, quiet()).get(60, TimeUnit.SECONDS));
            final java.net.http.WebSocketHandshakeException handshake = org.junit.jupiter.api.Assertions
                    .assertInstanceOf(java.net.http.WebSocketHandshakeException.class, refused.getCause());
            assertEquals(503, handshake.getResponse().statusCode());
            assertEquals("1", handshake.getResponse().headers().firstValue("Retry-After").orElseThrow());
            assertEquals(0, server.connectedChannels());
            assertEquals(1L, server.refusedSubscribers());

            caughtUp.set(true);
            final WebSocket ws = http.newWebSocketBuilder().buildAsync(uri, quiet()).get(60, TimeUnit.SECONDS);
            await(() -> server.connectedChannels() == 1, "the subscriber to be registered");
            ws.sendClose(WebSocket.NORMAL_CLOSURE, "bye").get(30, TimeUnit.SECONDS);
        }
    }

    /** A connection beyond the cap is closed on accept; when one goes, there is room again. */
    @Test
    void connectionsBeyondTheCapAreClosedAtOnce() throws Exception {
        final MarketDataWebSocketServer.Limits limits = new MarketDataWebSocketServer.Limits(2,
                java.time.Duration.ofMinutes(10), java.time.Duration.ofMinutes(10));
        try (MarketDataWebSocketServer server =
                     new MarketDataWebSocketServer(new MarketDataBroadcaster(8), 1, limits);
             java.net.Socket first = new java.net.Socket("127.0.0.1", startAndPort(server));
             java.net.Socket second = new java.net.Socket("127.0.0.1", server.port())) {
            await(() -> server.openConnections() == 2, "two open connections");

            try (java.net.Socket third = new java.net.Socket("127.0.0.1", server.port())) {
                third.setSoTimeout(120_000);
                assertEquals(-1, third.getInputStream().read(), "the server must close the connection, sending nothing");
            }
            assertEquals(1L, server.rejectedConnections());
            assertEquals(2, server.openConnections(), "a rejected connection is not counted as open");

            first.close();
            await(() -> server.openConnections() == 1, "the closed connection to be noticed");
            try (java.net.Socket again = new java.net.Socket("127.0.0.1", server.port())) {
                again.getOutputStream().write("GET /nope HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n"
                        .getBytes(java.nio.charset.StandardCharsets.US_ASCII));
                again.setSoTimeout(120_000);
                final String reply = new String(again.getInputStream().readAllBytes(),
                        java.nio.charset.StandardCharsets.US_ASCII);
                assertTrue(reply.startsWith("HTTP/1.1 404"), reply);
            }
            assertEquals(1L, server.rejectedConnections());
        }
    }

    private static int startAndPort(final MarketDataWebSocketServer server) throws InterruptedException {
        server.start(0);
        return server.port();
    }

    /** A connection that sends no request is closed after the handshake timeout instead of being held open. */
    @Test
    void aConnectionThatSendsNoRequestIsClosedAfterTheHandshakeTimeout() throws Exception {
        final MarketDataWebSocketServer.Limits limits = new MarketDataWebSocketServer.Limits(100,
                java.time.Duration.ofMillis(300), java.time.Duration.ofMinutes(10));
        try (MarketDataWebSocketServer server =
                     new MarketDataWebSocketServer(new MarketDataBroadcaster(8), 1, limits)) {
            server.start(0);
            try (java.net.Socket silent = new java.net.Socket("127.0.0.1", server.port())) {
                silent.getOutputStream().write("GET /health HTTP/1.1\r\nHost: x\r\n".getBytes(
                        java.nio.charset.StandardCharsets.US_ASCII)); // headers never finished
                silent.setSoTimeout(120_000);
                assertEquals(-1, silent.getInputStream().read(), "closed by the server, not answered");
            }
            assertEquals(1L, server.timedOutConnections());
            await(() -> server.openConnections() == 0, "the connection to be released");
        }
    }

    /**
     * A subscriber that stays silent is pinged; a live client answers (the JDK client does so by itself, like a
     * browser) and stays connected. A second ping is only ever sent to a connection that answered the first
     * (an unanswered one is closed instead), so "two pings" is the proof, not an elapsed time. The idle period
     * is long so that a starved machine does not make a live client look dead.
     */
    @Test
    void aSilentButLiveSubscriberIsPingedAndKept() throws Exception {
        final MarketDataWebSocketServer.Limits limits = new MarketDataWebSocketServer.Limits(100,
                java.time.Duration.ofMinutes(10), java.time.Duration.ofSeconds(10));
        try (MarketDataWebSocketServer server =
                     new MarketDataWebSocketServer(new MarketDataBroadcaster(8), 1, limits)) {
            server.start(0);
            final WebSocket ws = HttpClient.newHttpClient().newWebSocketBuilder().buildAsync(
                    URI.create("ws://127.0.0.1:" + server.port() + MarketDataWebSocketServer.WS_PATH), quiet())
                    .get(60, TimeUnit.SECONDS);
            await(() -> server.pingsSent() >= 2, "a second ping");
            assertEquals(1, server.connectedChannels(), "a client that answers pings must not be dropped");
            assertEquals(0L, server.timedOutConnections());
            ws.sendClose(WebSocket.NORMAL_CLOSURE, "bye").get(30, TimeUnit.SECONDS);
        }
    }

    /** A subscriber that is gone (here: one that never answers the ping) is closed after two idle periods. */
    @Test
    void aSubscriberThatDoesNotAnswerThePingIsClosed() throws Exception {
        final MarketDataWebSocketServer.Limits limits = new MarketDataWebSocketServer.Limits(100,
                java.time.Duration.ofMinutes(10), java.time.Duration.ofMillis(300));
        try (MarketDataWebSocketServer server =
                     new MarketDataWebSocketServer(new MarketDataBroadcaster(8), 1, limits)) {
            server.start(0);
            try (java.net.Socket raw = new java.net.Socket("127.0.0.1", server.port())) {
                raw.getOutputStream().write(("GET " + MarketDataWebSocketServer.WS_PATH + " HTTP/1.1\r\nHost: x\r\n"
                        + "Upgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"
                        + "Sec-WebSocket-Version: 13\r\n\r\n").getBytes(java.nio.charset.StandardCharsets.US_ASCII));
                raw.setSoTimeout(120_000);
                // Read whatever comes (the 101 response, then the ping frame) until the server hangs up.
                final byte[] all = raw.getInputStream().readAllBytes();
                assertTrue(new String(all, java.nio.charset.StandardCharsets.ISO_8859_1).startsWith("HTTP/1.1 101"));
            }
            assertEquals(1L, server.pingsSent());
            assertEquals(1L, server.timedOutConnections());
            await(() -> server.connectedChannels() == 0 && server.openConnections() == 0, "the dead subscriber to go");
        }
    }
}
