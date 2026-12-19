package com.vortex.marketdata;

import io.netty.bootstrap.Bootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.nio.NioIoHandler;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.codec.http.DefaultHttpHeaders;
import io.netty.handler.codec.http.HttpClientCodec;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.websocketx.TextWebSocketFrame;
import io.netty.handler.codec.http.websocketx.WebSocketClientHandshakerFactory;
import io.netty.handler.codec.http.websocketx.WebSocketClientProtocolHandler;
import io.netty.handler.codec.http.websocketx.WebSocketVersion;

import java.net.URI;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;

/**
 * Many real WebSocket clients over loopback TCP against {@link MarketDataWebSocketServer}, driven by Netty on
 * the client side too (the JDK HttpClient could not hold even 1,000 connections reliably on Windows).
 *
 * <pre>java ... NettyWebSocketLoadBenchmark [clients=10000] [ticks=100] [ticksPerSecond=20]</pre>
 *
 * Clients connect in waves of 100. The server then broadcasts {@code ticks} messages at a steady rate, each
 * carrying its send time; every client records broadcast-to-receive latency, so the report shows fan-out
 * latency percentiles over every delivered frame, plus how many frames arrived.
 */
public final class NettyWebSocketLoadBenchmark {
    /**
     * Concurrent connects per wave. Windows caps a listening socket's accept backlog at ~200 whatever
     * SO_BACKLOG requests (Linux defaults to 4096), so a 500-connect burst gets "connection refused" on Windows;
     * 100 per wave models clients reconnecting with jitter.
     */
    private static final int WAVE = 100;

    private NettyWebSocketLoadBenchmark() {
    }

    public static void main(final String[] args) throws Exception {
        final int clients = args.length > 0 ? Integer.parseInt(args[0]) : 10_000;
        final int ticks = args.length > 1 ? Integer.parseInt(args[1]) : 100;
        final int ticksPerSecond = args.length > 2 ? Integer.parseInt(args[2]) : 20;
        final long expected = (long) clients * ticks;

        final LongAdder received = new LongAdder();
        final long[] latencies = new long[(int) Math.min(expected, Integer.MAX_VALUE - 8)];
        final AtomicInteger latencyIdx = new AtomicInteger();
        final AtomicInteger handshakes = new AtomicInteger();

        final MarketDataBroadcaster broadcaster = new MarketDataBroadcaster(256);
        final MultiThreadIoEventLoopGroup clientLoop = new MultiThreadIoEventLoopGroup(4, NioIoHandler.newFactory());
        try (MarketDataWebSocketServer server = new MarketDataWebSocketServer(broadcaster, 4)) {
            server.start(0);
            final URI uri = URI.create("ws://127.0.0.1:" + server.port() + MarketDataWebSocketServer.WS_PATH);

            final Bootstrap bootstrap = new Bootstrap()
                    .group(clientLoop)
                    .channel(NioSocketChannel.class)
                    .option(ChannelOption.TCP_NODELAY, true)
                    .handler(new ChannelInitializer<SocketChannel>() {
                        @Override
                        protected void initChannel(final SocketChannel ch) {
                            ch.pipeline().addLast(
                                    new HttpClientCodec(),
                                    new HttpObjectAggregator(8_192),
                                    new WebSocketClientProtocolHandler(WebSocketClientHandshakerFactory.newHandshaker(
                                            uri, WebSocketVersion.V13, null, false, new DefaultHttpHeaders())),
                                    new SimpleChannelInboundHandler<TextWebSocketFrame>() {
                                        @Override
                                        public void userEventTriggered(final ChannelHandlerContext ctx, final Object evt) {
                                            if (evt == WebSocketClientProtocolHandler.ClientHandshakeStateEvent.HANDSHAKE_COMPLETE) {
                                                handshakes.incrementAndGet();
                                            }
                                            ctx.fireUserEventTriggered(evt);
                                        }

                                        @Override
                                        protected void channelRead0(final ChannelHandlerContext ctx,
                                                                    final TextWebSocketFrame frame) {
                                            final long now = System.nanoTime();
                                            final String text = frame.text();
                                            final int at = text.indexOf("\"t\":");
                                            if (at >= 0) {
                                                final long sent = Long.parseLong(text.substring(at + 4, text.indexOf('}', at)));
                                                final int i = latencyIdx.getAndIncrement();
                                                if (i < latencies.length) {
                                                    latencies[i] = now - sent;
                                                }
                                            }
                                            received.increment();
                                        }
                                    });
                        }
                    });

            // 1. Connect in waves: wait for each wave's TCP connects and WebSocket handshakes.
            final long connectStart = System.nanoTime();
            final List<Channel> channels = new ArrayList<>(clients);
            for (int base = 0; base < clients; base += WAVE) {
                final int waveEnd = Math.min(clients, base + WAVE);
                final List<ChannelFuture> wave = new ArrayList<>(waveEnd - base);
                for (int i = base; i < waveEnd; i++) {
                    wave.add(bootstrap.connect(uri.getHost(), uri.getPort()));
                }
                for (final ChannelFuture f : wave) {
                    if (!f.await(15, TimeUnit.SECONDS) || !f.isSuccess()) {
                        throw new IllegalStateException("connect failed at client " + channels.size(), f.cause());
                    }
                    channels.add(f.channel());
                }
                final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
                while (handshakes.get() < waveEnd && System.nanoTime() < deadline) {
                    Thread.sleep(1L);
                }
                if (handshakes.get() < waveEnd) {
                    throw new IllegalStateException("only " + handshakes.get() + " of " + waveEnd + " handshakes done");
                }
            }
            final double connectSecs = (System.nanoTime() - connectStart) / 1e9;
            final long serverDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (server.connectedChannels() < clients && System.nanoTime() < serverDeadline) {
                Thread.sleep(1L);
            }

            // 2. Broadcast at a steady rate; each tick carries its send time.
            final long intervalNanos = 1_000_000_000L / ticksPerSecond;
            final long sendStart = System.nanoTime();
            int dropped = 0;
            for (int t = 1; t <= ticks; t++) {
                final long due = sendStart + (t - 1) * intervalNanos;
                while (System.nanoTime() < due) {
                    Thread.sleep(0, 200_000);
                }
                dropped += server.broadcastText("{\"type\":\"tick\",\"seq\":" + t + ",\"t\":" + System.nanoTime() + "}");
            }
            final long drainDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (received.sum() < expected && System.nanoTime() < drainDeadline) {
                Thread.sleep(5L);
            }
            final double sendSecs = (System.nanoTime() - sendStart) / 1e9;

            final int n = Math.min(latencyIdx.get(), latencies.length);
            final long[] lat = Arrays.copyOf(latencies, n);
            Arrays.sort(lat);
            final Runtime rt = Runtime.getRuntime();
            System.out.printf("=== Netty WebSocket fan-out benchmark (real loopback TCP) ===%n");
            System.out.printf("  Clients connected:  %,d / %,d (server sees %,d), connect+handshake %.2f s%n",
                    channels.size(), clients, server.connectedChannels(), connectSecs);
            System.out.printf("  Ticks:              %,d at %d/s, slow clients dropped by server: %d%n",
                    ticks, ticksPerSecond, dropped);
            System.out.printf("  Frames received:    %,d / %,d (%s)%n", received.sum(), expected,
                    received.sum() == expected ? "complete" : "INCOMPLETE");
            System.out.printf("  Delivery rate:      %,.0f frames/s over %.2f s%n", received.sum() / sendSecs, sendSecs);
            if (n > 0) {
                System.out.printf("  Fan-out latency:    p50 %.2f ms | p99 %.2f ms | p99.9 %.2f ms | max %.2f ms (%,d samples)%n",
                        lat[n / 2] / 1e6, lat[(int) (n * 0.99)] / 1e6, lat[(int) (n * 0.999)] / 1e6,
                        lat[n - 1] / 1e6, n);
            }
            System.out.printf("  JVM heap used:      %.0f MB%n", (rt.totalMemory() - rt.freeMemory()) / (1024.0 * 1024.0));

            for (final Channel ch : channels) {
                ch.close();
            }
        } finally {
            clientLoop.shutdownGracefully().syncUninterruptibly();
        }
    }
}
