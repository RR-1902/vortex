package com.vortex.marketdata;

import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelFutureListener;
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
import io.netty.handler.codec.http.DefaultFullHttpResponse;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpHeaderValues;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpUtil;
import io.netty.handler.codec.http.HttpVersion;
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
    private volatile HttpRoutes routes = (method, uri) -> null;

    /** A plain HTTP answer served on the same port as the WebSocket feed (health, metrics, book snapshot). */
    public record HttpReply(int status, String contentType, String body) {
    }

    /** Maps a non-WebSocket request to a reply; {@code null} means 404. Runs on an I/O thread: must not block. */
    @FunctionalInterface
    public interface HttpRoutes {
        HttpReply handle(String method, String uri);
    }

    /** Installs the plain HTTP routes. Safe to call before or after {@link #start}. */
    public void httpRoutes(final HttpRoutes routes) {
        this.routes = routes;
    }

    public MarketDataWebSocketServer(final MarketDataBroadcaster broadcaster, final int workerThreads) {
        this.broadcaster = broadcaster;
        this.bossGroup = new MultiThreadIoEventLoopGroup(1, NioIoHandler.newFactory());
        this.workerGroup = new MultiThreadIoEventLoopGroup(workerThreads, NioIoHandler.newFactory());
    }

    /** Binds to loopback only. Use {@link #start(String, int)} to serve other hosts (e.g. inside a container). */
    public void start(final int port) throws InterruptedException {
        start("127.0.0.1", port);
    }

    public void start(final String host, final int port) throws InterruptedException {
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
                        p.addLast(new PlainHttpHandler());
                        p.addLast(new WebSocketServerProtocolHandler(WS_PATH, null, true));
                        p.addLast(new WsSubscriberHandler());
                    }
                });

        final ChannelFuture future = bootstrap.bind(host, port).sync();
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

    /** Answers ordinary HTTP requests and lets the WebSocket upgrade request through untouched. */
    private final class PlainHttpHandler extends SimpleChannelInboundHandler<FullHttpRequest> {
        PlainHttpHandler() {
            super(false); // the WebSocket path is forwarded, so releasing is done by hand below
        }

        @Override
        protected void channelRead0(final ChannelHandlerContext ctx, final FullHttpRequest req) {
            final String uri = req.uri();
            if (uri.equals(WS_PATH) || uri.startsWith(WS_PATH + "?")) {
                // The protocol handler matches the path exactly; with a query string left on, the upgrade
                // request would match nothing and the connection would hang with no response.
                req.setUri(WS_PATH);
                ctx.fireChannelRead(req);
                return;
            }
            try {
                HttpReply reply;
                try {
                    reply = routes.handle(req.method().name(), uri);
                } catch (final RuntimeException e) {
                    reply = new HttpReply(500, "application/json", "{\"error\":\"INTERNAL\"}");
                }
                if (reply == null) {
                    reply = new HttpReply(404, "application/json", "{\"error\":\"NOT_FOUND\"}");
                }
                final ByteBuf body = Unpooled.copiedBuffer(reply.body(), StandardCharsets.UTF_8);
                final FullHttpResponse resp = new DefaultFullHttpResponse(
                        HttpVersion.HTTP_1_1, HttpResponseStatus.valueOf(reply.status()), body);
                resp.headers().set(HttpHeaderNames.CONTENT_TYPE, reply.contentType());
                resp.headers().setInt(HttpHeaderNames.CONTENT_LENGTH, body.readableBytes());
                final boolean keepAlive = HttpUtil.isKeepAlive(req);
                if (keepAlive) {
                    resp.headers().set(HttpHeaderNames.CONNECTION, HttpHeaderValues.KEEP_ALIVE);
                }
                final ChannelFuture f = ctx.writeAndFlush(resp);
                if (!keepAlive) {
                    f.addListener(ChannelFutureListener.CLOSE);
                }
            } finally {
                req.release();
            }
        }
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
