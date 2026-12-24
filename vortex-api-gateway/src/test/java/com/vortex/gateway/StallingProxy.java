package com.vortex.gateway;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * A TCP proxy in front of Redis that can stop passing replies back while still passing requests on: the
 * command reaches Redis and runs, its reply is held, and the client's command timeout fires. When replies are
 * released, the held bytes are delivered (late, as a slow network or a stalled Redis would deliver them),
 * never dropped: a TCP connection does not lose a reply without closing, and a client that saw replies vanish
 * from an open connection would pair the next reply with the wrong command. {@link #shutdown()} closes every
 * connection and refuses new ones (Redis gone).
 */
final class StallingProxy implements AutoCloseable {
    private final ServerSocket server;
    private final String targetHost;
    private final int targetPort;
    private final List<Socket> sockets = new CopyOnWriteArrayList<>();
    private final Object gate = new Object();
    private volatile boolean holding;
    private volatile boolean closed;

    StallingProxy(final String targetHost, final int targetPort) throws IOException {
        this.targetHost = targetHost;
        this.targetPort = targetPort;
        this.server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
        Thread.ofPlatform().daemon().name("stalling-proxy-accept").start(this::acceptLoop);
    }

    /** {@code redis://127.0.0.1:<port>} of the proxy. */
    String uri() {
        return "redis://127.0.0.1:" + server.getLocalPort();
    }

    /** From now on, replies from Redis are held (requests still go through). */
    void holdReplies() {
        holding = true;
    }

    /** Delivers everything held, late, and passes replies through again. */
    void releaseReplies() {
        synchronized (gate) {
            holding = false;
            gate.notifyAll();
        }
    }

    /** Closes every connection and refuses new ones: Redis has gone away. */
    void shutdown() {
        closed = true;
        releaseReplies();
        try {
            server.close();
        } catch (final IOException e) {
            // closing anyway
        }
        for (final Socket s : sockets) {
            try {
                s.close();
            } catch (final IOException e) {
                // closing anyway
            }
        }
    }

    @Override
    public void close() {
        shutdown();
    }

    private void acceptLoop() {
        while (!closed) {
            try {
                final Socket client = server.accept();
                final Socket redis = new Socket(targetHost, targetPort);
                client.setTcpNoDelay(true);
                redis.setTcpNoDelay(true);
                sockets.add(client);
                sockets.add(redis);
                Thread.ofPlatform().daemon().name("stalling-proxy-up").start(() -> pump(client, redis, false));
                Thread.ofPlatform().daemon().name("stalling-proxy-down").start(() -> pump(redis, client, true));
            } catch (final IOException e) {
                if (closed) {
                    return;
                }
            }
        }
    }

    private void pump(final Socket from, final Socket to, final boolean replies) {
        final byte[] buf = new byte[16 * 1024];
        try (InputStream in = from.getInputStream(); OutputStream out = to.getOutputStream()) {
            int n;
            while ((n = in.read(buf)) >= 0) {
                if (replies) {
                    synchronized (gate) {
                        while (holding && !closed) {
                            gate.wait();
                        }
                    }
                }
                out.write(buf, 0, n);
                out.flush();
            }
        } catch (final IOException | InterruptedException e) {
            // connection closed
        } finally {
            try {
                from.close();
                to.close();
            } catch (final IOException e) {
                // closing anyway
            }
        }
    }
}
