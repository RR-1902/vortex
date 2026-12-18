package com.vortex.marketdata;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;

/**
 * Real multi-socket TCP WebSocket load benchmark against {@link MarketDataWebSocketServer}.
 * Defaults to 200 concurrent localhost sockets x 100 ticks (configurable via CLI args).
 */
public final class WebSocketLoadBenchmark {
    private WebSocketLoadBenchmark() {
    }

    public static void main(final String[] args) throws Exception {
        final int clientCount = args.length > 0 ? Integer.parseInt(args[0]) : 200;
        final int ticks = args.length > 1 ? Integer.parseInt(args[1]) : 100;
        final long expectedFrames = (long) clientCount * ticks;

        final MarketDataBroadcaster broadcaster = new MarketDataBroadcaster(256);
        final LongAdder received = new LongAdder();
        final CountDownLatch allFrames = new CountDownLatch((int) Math.min(expectedFrames, Integer.MAX_VALUE));

        try (MarketDataWebSocketServer server = new MarketDataWebSocketServer(broadcaster, 4);
             var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            server.start(0);
            final URI uri = URI.create("ws://127.0.0.1:" + server.port() + MarketDataWebSocketServer.WS_PATH);
            final HttpClient http = HttpClient.newBuilder().executor(executor).build();

            final List<CompletableFuture<WebSocket>> connectFutures = new ArrayList<>(clientCount);
            for (int i = 0; i < clientCount; i++) {
                connectFutures.add(http.newWebSocketBuilder().buildAsync(uri, new WebSocket.Listener() {
                    @Override
                    public CompletionStage<?> onText(final WebSocket ws, final CharSequence data, final boolean last) {
                        if (last) {
                            received.increment();
                            allFrames.countDown();
                        }
                        ws.request(1);
                        return null;
                    }
                }));
            }

            final List<WebSocket> clients = new ArrayList<>(clientCount);
            for (final CompletableFuture<WebSocket> f : connectFutures) {
                clients.add(f.get(15, TimeUnit.SECONDS));
            }

            final long deadline = System.currentTimeMillis() + 5_000;
            while (server.connectedChannels() < clientCount && System.currentTimeMillis() < deadline) {
                Thread.onSpinWait();
            }

            final long t0 = System.nanoTime();
            for (int t = 1; t <= ticks; t++) {
                server.broadcastText("{\"type\":\"tick\",\"seq\":" + t + ",\"p\":50000}");
            }
            final boolean completed = allFrames.await(15, TimeUnit.SECONDS);
            final double sec = (System.nanoTime() - t0) / 1_000_000_000.0;

            final Runtime rt = Runtime.getRuntime();
            final double usedMb = (rt.totalMemory() - rt.freeMemory()) / (1024.0 * 1024.0);

            System.out.printf("=== Real TCP Netty WebSocket Benchmark ===%n");
            System.out.printf("  Sockets connected: %,d / %,d%n", server.connectedChannels(), clientCount);
            System.out.printf("  Ticks broadcast:   %,d%n", ticks);
            System.out.printf("  Frames received:   %,d / %,d (complete=%s)%n", received.sum(), expectedFrames, completed);
            System.out.printf("  Elapsed:           %.3f s%n", sec);
            System.out.printf("  Delivery rate:     %,.0f frames/sec%n", received.sum() / sec);
            System.out.printf("  JVM heap used:     %.2f MB%n", usedMb);

            for (final WebSocket ws : clients) {
                ws.sendClose(WebSocket.NORMAL_CLOSURE, "done");
            }
        }
    }
}
