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
        assertEquals("{\"symbol\":\"BTC-USD\",\"sequence\":13,\"bids\":[[101,2],[100,5]],\"asks\":[[103,1],[105,7]]}",
                MarketDataServiceMain.depthJson(btc, view.snapshot(25)));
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
        final SymbolCatalog two = SymbolCatalog.parse("BTC-USD:1:BTC:USD:100:100000000, ETH-USD:2:ETH:USD:100:1000");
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
