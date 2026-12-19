package com.vortex.marketdata;

import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.ChannelPipeline;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.WriteBufferWaterMark;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.nio.NioIoHandler;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.HttpServerCodec;
import io.netty.handler.codec.http.websocketx.TextWebSocketFrame;
import io.netty.handler.codec.http.websocketx.WebSocketFrame;
import io.netty.handler.codec.http.websocketx.WebSocketServerProtocolHandler;
import io.netty.handler.codec.http.websocketx.WebSocketServerProtocolHandler.HandshakeComplete;
import io.netty.util.AttributeKey;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Non-blocking Netty 4.2 WebSocket market-data server serving {@code /ws/v1/orderbook}.
 *
 * <p>Backpressure design: each live TCP channel has a bounded outbound buffer via Netty's
 * {@code WRITE_BUFFER_WATER_MARK}. When a slow peer becomes unwritable, it is cleanly closed
 * instead of stalling the broadcast loop or inflating heap memory.
 */
public final class MarketDataWebSocketServer implements AutoCloseable {
    public static final String WS_PATH = "/ws/v1/orderbook";
    private static final AttributeKey<String> SESSION_ID_KEY = AttributeKey.valueOf("vortex.ws.sessionId");

    private final MarketDataBroadcaster broadcaster;
    private final ConcurrentHashMap<String, Channel> channels = new ConcurrentHashMap<>();
    private final AtomicInteger sessionSeq = new AtomicInteger(1);

    private final EventLoopGroup bossGroup;
    private final EventLoopGroup workerGroup;
    private Channel serverChannel;
    private int boundPort;

    public MarketDataWebSocketServer(final MarketDataBroadcaster broadcaster, final int workerThreads) {
        this.broadcaster = broadcaster;
        this.bossGroup = new MultiThreadIoEventLoopGroup(1, NioIoHandler.newFactory());
        this.workerGroup = new MultiThreadIoEventLoopGroup(workerThreads, NioIoHandler.newFactory());
    }

    public void start(final int port) throws InterruptedException {
        final ServerBootstrap bootstrap = new ServerBootstrap()
                .group(bossGroup, workerGroup)
                .channel(NioServerSocketChannel.class)
                // Accept queue for connections the server has not accepted yet. Netty's default follows the OS
                // (often small); a larger queue absorbs reconnect bursts after a gateway restart.
                .option(ChannelOption.SO_BACKLOG, 4096)
                .childOption(ChannelOption.TCP_NODELAY, true)
                .childOption(ChannelOption.WRITE_BUFFER_WATER_MARK, new WriteBufferWaterMark(32 * 1024, 64 * 1024))
                .childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(final SocketChannel ch) {
                        final ChannelPipeline p = ch.pipeline();
                        p.addLast(new HttpServerCodec());
                        p.addLast(new HttpObjectAggregator(65_536));
                        p.addLast(new WebSocketServerProtocolHandler(WS_PATH, null, true));
                        p.addLast(new WsSubscriberHandler());
                    }
                });

        final ChannelFuture future = bootstrap.bind("127.0.0.1", port).sync();
        this.serverChannel = future.channel();
        this.boundPort = ((InetSocketAddress) serverChannel.localAddress()).getPort();
    }

    /**
     * Broadcasts a text frame directly to all writable connected WebSocket channels and records metrics
     * in {@link MarketDataBroadcaster}. Unwritable slow channels are closed immediately.
     */
    /**
     * Sends one message to every WebSocket subscriber (and to in-process subscribers of the broadcaster).
     *
     * <p>The JSON is UTF-8 encoded once into a shared buffer; each channel gets a reference-counted view of it
     * ({@code retainedDuplicate}), so 10,000 subscribers cost one encode, not 10,000. A subscriber whose socket
     * buffer is past the high-water mark is too slow to keep up: it is disconnected rather than allowed to
     * grow memory without bound or slow everyone else down.
     */
    public int broadcastText(final String jsonPayload) {
        broadcaster.broadcast(jsonPayload);
        int dropped = 0;
        final ByteBuf encoded = Unpooled.copiedBuffer(jsonPayload, StandardCharsets.UTF_8);
        try {
            for (final var entry : channels.entrySet()) {
                final Channel ch = entry.getValue();
                if (!ch.isActive()) {
                    channels.remove(entry.getKey(), ch);
                    continue;
                }
                if (!ch.isWritable()) {
                    if (channels.remove(entry.getKey(), ch)) {
                        ch.close();
                        dropped++;
                    }
                    continue;
                }
                ch.writeAndFlush(new TextWebSocketFrame(encoded.retainedDuplicate()), ch.voidPromise());
            }
        } finally {
            encoded.release();
        }
        return dropped;
    }

    public int port() {
        return boundPort;
    }

    public int connectedChannels() {
        return channels.size();
    }

    @Override
    public void close() {
        if (serverChannel != null) {
            serverChannel.close().syncUninterruptibly();
        }
        workerGroup.shutdownGracefully().syncUninterruptibly();
        bossGroup.shutdownGracefully().syncUninterruptibly();
    }

    private final class WsSubscriberHandler extends SimpleChannelInboundHandler<WebSocketFrame> {
        @Override
        public void userEventTriggered(final ChannelHandlerContext ctx, final Object evt) throws Exception {
            if (evt instanceof HandshakeComplete) {
                final String sid = "ws-" + sessionSeq.getAndIncrement();
                ctx.channel().attr(SESSION_ID_KEY).set(sid);
                // WebSocket subscribers are served straight from the socket (backpressure via isWritable).
                // They must NOT also get an in-process broadcaster queue: nothing drains it, so it would fill
                // and disconnect every client after <queue capacity> messages.
                channels.put(sid, ctx.channel());
            }
            super.userEventTriggered(ctx, evt);
        }

        @Override
        protected void channelRead0(final ChannelHandlerContext ctx, final WebSocketFrame frame) {
            // Market-data feed is server-push; ignore unexpected inbound text frames cleanly.
        }

        @Override
        public void channelInactive(final ChannelHandlerContext ctx) {
            final String sid = ctx.channel().attr(SESSION_ID_KEY).get();
            if (sid != null) {
                channels.remove(sid, ctx.channel());
                broadcaster.unsubscribe(sid);
            }
        }
    }
}
