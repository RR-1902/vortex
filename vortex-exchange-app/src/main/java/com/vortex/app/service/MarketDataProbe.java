package com.vortex.app.service;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.time.Duration;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A tiny WebSocket client for smoke tests: connects to the market-data feed, prints every text frame it
 * receives on its own line, and exits 0 as soon as it has seen at least one {@code diff} and one
 * {@code trade} frame for the symbol (1 if that has not happened within the timeout, 2 if it could not connect).
 *
 * <pre>
 *   java -cp '/app/lib/*' com.vortex.app.service.MarketDataProbe ws://web/ws/market-data BTC-USD 30
 * </pre>
 * It prints {@code CONNECTED} first, so a script can wait for the subscription before it places orders.
 */
public final class MarketDataProbe {
    private MarketDataProbe() {
    }

    public static void main(final String[] args) throws Exception {
        if (args.length != 3) {
            System.err.println("usage: <ws-url> <symbol> <timeoutSeconds>");
            System.exit(2);
        }
        final String symbolField = "\"symbol\":\"" + args[1] + "\"";
        final long timeoutSeconds = Long.parseLong(args[2]);
        final AtomicInteger diffs = new AtomicInteger();
        final AtomicInteger trades = new AtomicInteger();
        final CountDownLatch done = new CountDownLatch(1);

        final WebSocket.Listener listener = new WebSocket.Listener() {
            private final StringBuilder partial = new StringBuilder();

            @Override
            public CompletionStage<?> onText(final WebSocket ws, final CharSequence data, final boolean last) {
                partial.append(data);
                if (last) {
                    final String frame = partial.toString();
                    partial.setLength(0);
                    System.out.println(frame);
                    System.out.flush();
                    if (frame.contains(symbolField)) {
                        if (frame.contains("\"type\":\"diff\"")) {
                            diffs.incrementAndGet();
                        } else if (frame.contains("\"type\":\"trade\"")) {
                            trades.incrementAndGet();
                        }
                    }
                    if (diffs.get() > 0 && trades.get() > 0) {
                        done.countDown();
                    }
                }
                ws.request(1);
                return null;
            }

            @Override
            public CompletionStage<?> onClose(final WebSocket ws, final int statusCode, final String reason) {
                done.countDown();
                return null;
            }

            @Override
            public void onError(final WebSocket ws, final Throwable error) {
                System.err.println("websocket error: " + error);
                done.countDown();
            }
        };

        final WebSocket ws;
        try {
            ws = HttpClient.newHttpClient().newWebSocketBuilder().connectTimeout(Duration.ofSeconds(10))
                    .buildAsync(URI.create(args[0]), listener).get(15, TimeUnit.SECONDS);
        } catch (final Exception e) {
            System.err.println("could not connect to " + args[0] + ": " + e);
            System.exit(2);
            return;
        }
        System.out.println("CONNECTED");
        System.out.flush();
        done.await(timeoutSeconds, TimeUnit.SECONDS);
        final boolean ok = diffs.get() > 0 && trades.get() > 0;
        System.out.println("PROBE diffs=" + diffs.get() + " trades=" + trades.get() + (ok ? " OK" : " INCOMPLETE"));
        System.out.flush();
        ws.abort();
        System.exit(ok ? 0 : 1);
    }
}
