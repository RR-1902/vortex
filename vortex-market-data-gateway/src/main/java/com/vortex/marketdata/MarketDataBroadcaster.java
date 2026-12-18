package com.vortex.marketdata;

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Consumer;

/**
 * Backpressure-aware WebSocket fan-out broadcaster.
 *
 * <p>Every subscriber owns a bounded {@link ArrayBlockingQueue}. The broadcast loop performs only
 * non-blocking {@code offer()} calls: if a slow consumer fills its queue, it is cleanly evicted
 * and notified via {@code onDisconnect} so it can never stall other subscribers or the matching core.
 */
public final class MarketDataBroadcaster {
    public static final class SubscriberSession {
        private final String sessionId;
        private final ArrayBlockingQueue<String> queue;
        private final AtomicBoolean connected = new AtomicBoolean(true);
        private final Consumer<String> onDisconnect;

        SubscriberSession(final String sessionId, final int queueCapacity, final Consumer<String> onDisconnect) {
            this.sessionId = sessionId;
            this.queue = new ArrayBlockingQueue<>(queueCapacity);
            this.onDisconnect = onDisconnect;
        }

        public String sessionId() {
            return sessionId;
        }

        public boolean isConnected() {
            return connected.get();
        }

        public String poll() {
            return queue.poll();
        }

        public int queuedCount() {
            return queue.size();
        }

        boolean tryEnqueue(final String payload) {
            if (!connected.get()) {
                return false;
            }
            return queue.offer(payload);
        }

        void disconnect(final String reason) {
            if (connected.compareAndSet(true, false) && onDisconnect != null) {
                onDisconnect.accept(reason);
            }
        }
    }

    private final int perClientQueueCapacity;
    private final ConcurrentHashMap<String, SubscriberSession> sessions = new ConcurrentHashMap<>();
    private final LongAdder broadcastMessages = new LongAdder();
    private final LongAdder slowConsumersDropped = new LongAdder();

    public MarketDataBroadcaster(final int perClientQueueCapacity) {
        if (perClientQueueCapacity <= 0) {
            throw new IllegalArgumentException("perClientQueueCapacity must be positive");
        }
        this.perClientQueueCapacity = perClientQueueCapacity;
    }

    public SubscriberSession subscribe(final String sessionId, final Consumer<String> onDisconnect) {
        final SubscriberSession session = new SubscriberSession(sessionId, perClientQueueCapacity, onDisconnect);
        sessions.put(sessionId, session);
        return session;
    }

    public void unsubscribe(final String sessionId) {
        final SubscriberSession removed = sessions.remove(sessionId);
        if (removed != null) {
            removed.disconnect("UNSUBSCRIBED");
        }
    }

    /**
     * Broadcasts {@code payload} to all active subscribers without ever blocking.
     *
     * @return number of slow subscribers disconnected during this broadcast
     */
    public int broadcast(final String payload) {
        broadcastMessages.increment();
        int dropped = 0;
        for (final SubscriberSession session : sessions.values()) {
            if (!session.tryEnqueue(payload)) {
                if (sessions.remove(session.sessionId(), session)) {
                    session.disconnect("SLOW_CONSUMER");
                    slowConsumersDropped.increment();
                    dropped++;
                }
            }
        }
        return dropped;
    }

    public int activeSubscribers() {
        return sessions.size();
    }

    public long broadcastMessages() {
        return broadcastMessages.sum();
    }

    public long slowConsumersDropped() {
        return slowConsumersDropped.sum();
    }
}
