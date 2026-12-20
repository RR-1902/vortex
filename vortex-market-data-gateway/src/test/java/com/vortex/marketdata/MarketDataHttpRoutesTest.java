package com.vortex.marketdata;

import com.vortex.contracts.BookDiffMessage;
import com.vortex.contracts.SymbolCatalog;
import com.vortex.contracts.SymbolConfig;
import com.vortex.marketdata.MarketDataWebSocketServer.HttpReply;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.WebSocket;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MarketDataHttpRoutesTest {

    @Test
    void plainHttpAndWebSocketShareOnePort() throws Exception {
        try (MarketDataWebSocketServer server = new MarketDataWebSocketServer(new MarketDataBroadcaster(8), 1)) {
            server.httpRoutes((method, uri) -> uri.equals("/health")
                    ? new HttpReply(200, "application/json", "{\"status\":\"ok\"}") : null);
            server.start(0);
            final HttpClient http = HttpClient.newHttpClient();
            final String base = "http://127.0.0.1:" + server.port();

            final HttpResponse<String> ok = http.send(HttpRequest.newBuilder(URI.create(base + "/health")).build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(200, ok.statusCode());
            assertEquals("{\"status\":\"ok\"}", ok.body());

            final HttpResponse<String> missing = http.send(HttpRequest.newBuilder(URI.create(base + "/nope")).build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(404, missing.statusCode());

            // The upgrade request still reaches the WebSocket handler behind the plain-HTTP one.
            final CountDownLatch got = new CountDownLatch(1);
            final WebSocket ws = http.newWebSocketBuilder().buildAsync(
                    URI.create("ws://127.0.0.1:" + server.port() + MarketDataWebSocketServer.WS_PATH + "?client=test"),
                    new WebSocket.Listener() {
                        @Override
                        public CompletionStage<?> onText(final WebSocket w, final CharSequence data, final boolean last) {
                            got.countDown();
                            return WebSocket.Listener.super.onText(w, data, last);
                        }
                    }).get(30, TimeUnit.SECONDS);
            final long deadline = System.currentTimeMillis() + 10_000;
            while (server.connectedChannels() < 1 && System.currentTimeMillis() < deadline) {
                Thread.sleep(5);
            }
            server.broadcastText("{\"type\":\"diff\"}");
            assertTrue(got.await(10, TimeUnit.SECONDS));
            ws.sendClose(WebSocket.NORMAL_CLOSURE, "bye").get(10, TimeUnit.SECONDS);
        }
    }

    @Test
    void aThrowingRouteAnswers500InsteadOfKillingTheConnectionSilently() throws Exception {
        try (MarketDataWebSocketServer server = new MarketDataWebSocketServer(new MarketDataBroadcaster(8), 1)) {
            server.httpRoutes((method, uri) -> {
                throw new IllegalStateException("boom");
            });
            server.start(0);
            final HttpResponse<String> r = HttpClient.newHttpClient().send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + server.port() + "/x")).build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(500, r.statusCode());
        }
    }

    @Test
    void depthJsonListsBidsHighToLowAndAsksLowToHighWithTheSequenceItIsValidAt() {
        final SymbolConfig btc = SymbolCatalog.parse(SymbolCatalog.DEFAULT_SPEC).byName("BTC-USD");
        final L2OrderBookView view = new L2OrderBookView(btc.symbolId());
        view.apply(new BookDiffMessage(1, "BUY", 100L, 5L, 1, 0L, 10L));
        view.apply(new BookDiffMessage(1, "BUY", 101L, 2L, 1, 0L, 11L));
        view.apply(new BookDiffMessage(1, "SELL", 105L, 7L, 2, 0L, 12L));
        view.apply(new BookDiffMessage(1, "SELL", 103L, 1L, 1, 0L, 13L));
        view.settle(); // nothing more is coming: command 13 is complete
        assertEquals("{\"symbol\":\"BTC-USD\",\"sequence\":13,\"bids\":[[101,2],[100,5]],\"asks\":[[103,1],[105,7]]}",
                MarketDataServiceMain.depthJson(btc, view.snapshot(25)));
    }

    private static final SymbolCatalog ONE = SymbolCatalog.parse("BTC-USD:1:BTC:USD:100:1");

    private record FakeFeed(boolean caughtUp, boolean truncatedDiffLog, Throwable failure)
            implements MarketDataServiceMain.Feed {
        @Override
        public long diffCount() {
            return 0L;
        }

        @Override
        public long tradeCount() {
            return 0L;
        }

        @Override
        public long skippedUnknownSymbolCount() {
            return 0L;
        }

        @Override
        public long undecodableCount() {
            return 0L;
        }
    }

    private static HttpReply book(final MarketDataServiceMain.Feed feed, final L2OrderBookView view) {
        return MarketDataServiceMain.route("GET", "/v1/orderbook/BTC-USD?depth=5", ONE, java.util.Map.of(1, view),
                feed, null, null);
    }

    /**
     * While the consumer is still replaying the log the view holds a book from the past (or half of one).
     * Serving it with a 200 presents it as the live book; the answer has to be "not yet".
     */
    @Test
    void theBookIsNotServedUntilTheConsumerHasCaughtUp() {
        final L2OrderBookView view = new L2OrderBookView(1);
        view.apply(new BookDiffMessage(1, "BUY", 100L, 5L, 1, 0L, 10L));
        view.settle();

        final HttpReply replaying = book(new FakeFeed(false, false, null), view);
        assertEquals(503, replaying.status());
        assertEquals("1", replaying.headers().get("Retry-After"));
        assertTrue(replaying.body().contains("\"error\":\"BOOK_NOT_READY\""), replaying.body());
        assertTrue(!replaying.body().contains("bids"), "no levels of a half-built book may leak into the answer");

        final HttpReply ready = book(new FakeFeed(true, false, null), view);
        assertEquals(200, ready.status());
        assertEquals("{\"symbol\":\"BTC-USD\",\"sequence\":10,\"bids\":[[100,5]],\"asks\":[]}", ready.body());

        // A diff log whose beginning was deleted gives a book with holes however far it is replayed.
        final HttpReply truncated = book(new FakeFeed(true, true, null), view);
        assertEquals(503, truncated.status());
        assertTrue(truncated.body().contains("BOOK_INCOMPLETE"), truncated.body());
        assertEquals(503, book(new FakeFeed(true, false, new IllegalStateException("x")), view).status());

        // An unknown symbol is still a 404, and health does not depend on having caught up.
        assertEquals(404, MarketDataServiceMain.route("GET", "/v1/orderbook/NOPE", ONE, java.util.Map.of(1, view),
                new FakeFeed(false, false, null), null, null).status());
        assertEquals(200, MarketDataServiceMain.route("GET", "/health", ONE, java.util.Map.of(1, view),
                new FakeFeed(false, false, null), null, null).status());
        assertEquals(503, MarketDataServiceMain.route("GET", "/ready", ONE, java.util.Map.of(1, view),
                new FakeFeed(false, false, null), null, null).status());
    }

    @Test
    void aReplyCanCarryExtraHeadersOverTheWire() throws Exception {
        try (MarketDataWebSocketServer server = new MarketDataWebSocketServer(new MarketDataBroadcaster(8), 1)) {
            server.httpRoutes((method, uri) -> new HttpReply(503, "application/json", "{}",
                    java.util.Map.of("Retry-After", "1")));
            server.start(0);
            final HttpResponse<String> r = HttpClient.newHttpClient().send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + server.port() + "/v1/orderbook/X")).build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(503, r.statusCode());
            assertEquals("1", r.headers().firstValue("Retry-After").orElseThrow());
        }
    }

    @Test
    void theConnectionLimitsComeFromTheEnvironmentAndAreValidated() {
        final var defaults = MarketDataServiceMain.limits(com.vortex.contracts.config.Env.of(java.util.Map.of()));
        assertEquals(MarketDataWebSocketServer.Limits.DEFAULT, defaults);
        final var custom = MarketDataServiceMain.limits(com.vortex.contracts.config.Env.of(java.util.Map.of(
                "VORTEX_MD_MAX_CONNECTIONS", "50", "VORTEX_MD_HANDSHAKE_TIMEOUT_SECONDS", "3",
                "VORTEX_MD_IDLE_TIMEOUT_SECONDS", "20")));
        assertEquals(new MarketDataWebSocketServer.Limits(50, java.time.Duration.ofSeconds(3),
                java.time.Duration.ofSeconds(20)), custom);
        final IllegalStateException e = assertThrows(IllegalStateException.class, () -> MarketDataServiceMain.limits(
                com.vortex.contracts.config.Env.of(java.util.Map.of("VORTEX_MD_MAX_CONNECTIONS", "0"))));
        assertTrue(e.getMessage().contains("VORTEX_MD_MAX_CONNECTIONS"), e.getMessage());
    }

    @Test
    void depthParameterIsClampedAndDefaultsTo25() {
        assertEquals(25, MarketDataServiceMain.depth(""));
        assertEquals(5, MarketDataServiceMain.depth("depth=5"));
        assertEquals(1, MarketDataServiceMain.depth("depth=0"));
        assertEquals(1_000, MarketDataServiceMain.depth("x=1&depth=999999"));
        assertEquals(25, MarketDataServiceMain.depth("depth=abc"));
    }

    @Test
    void symbolCatalogRejectsMalformedAndDuplicateEntries() {
        final SymbolCatalog two = SymbolCatalog.parse("BTC-USD:1:BTC:USD:100:100000000, ETH-USD:2:ETH:USD:100:100000000");
        assertEquals(2, two.all().size());
        assertEquals("ETH", two.byId(2).baseAsset());
        assertEquals(java.util.List.of("BTC", "USD", "ETH"), two.assets());
        assertThrows(IllegalArgumentException.class, () -> SymbolCatalog.parse("BTC-USD:1:BTC:USD:100"));
        assertThrows(IllegalArgumentException.class, () -> SymbolCatalog.parse("A-B:1:A:B:1:1,A-B:2:A:B:1:1"));
        assertThrows(IllegalArgumentException.class, () -> SymbolCatalog.parse("A-B:1:A:B:1:1,C-D:1:C:D:1:1"));
        assertThrows(IllegalArgumentException.class, () -> SymbolCatalog.parse("A-B:x:A:B:1:1"));
        assertThrows(IllegalArgumentException.class, () -> SymbolCatalog.parse(" "));
    }
}
