package com.vortex.app.service;

import com.vortex.contracts.OrderCommandMessage;

import java.time.Duration;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import java.util.function.Predicate;

/**
 * Whether the gateway can currently write to the order log, for its {@code /ready} endpoint.
 *
 * <p>A gateway whose Kafka connection is gone answers every order with 503 while its process is perfectly
 * alive, so readiness has to be about the log, not about the process. It is decided <b>per symbol</b>, because
 * each symbol's orders go to one partition of {@code orders.inbound} (the one its engine reads), and the gateway
 * is ready only when every configured symbol's partition is writable (third review L1: one failed write used to
 * make the whole gateway unready whatever partition it was for, and the probe read partition 0 only). For each
 * symbol, the first source that applies wins:
 * <ol>
 *   <li><b>The last real write of that symbol's orders</b>, if there was one within {@code window}: writable if it
 *       succeeded, not if it failed. This is the truth about the exact path orders take, and it costs nothing.</li>
 *   <li><b>A cheap probe of that symbol's partition</b> (a metadata request), when it had no write lately. Its
 *       answer is kept for {@code probeEvery}, so a readiness check costs at most one broker round trip per symbol
 *       in that time.</li>
 * </ol>
 * It wraps the publisher the pipeline uses; it never swallows a failure, it only takes note of it. A command for a
 * symbol that is not configured is passed through and not tracked (the pipeline refuses those before publishing).
 */
public final class OrderLogReadiness implements Consumer<OrderCommandMessage> {
    private final Consumer<OrderCommandMessage> delegate;
    private final Predicate<String> probe;
    private final long windowNanos;
    private final long probeEveryNanos;
    private final LongSupplier nanoClock;
    private final Map<String, State> states = new LinkedHashMap<>();

    /** One symbol's partition: its last write and its last probe. */
    private static final class State {
        volatile boolean everWritten;
        volatile boolean lastWriteOk;
        volatile long lastWriteNanos;
        boolean everProbed;
        boolean lastProbeOk;
        long lastProbeNanos;
    }

    /**
     * @param delegate   the real order-log publisher
     * @param probe      true if the partition of this symbol can be reached right now; must return within a couple
     *                   of seconds and must not throw
     * @param symbols    the configured symbols (each has its own partition)
     * @param window     for how long a real write's outcome stands for its partition's state
     * @param probeEvery for how long a probe's answer is reused
     */
    public OrderLogReadiness(final Consumer<OrderCommandMessage> delegate, final Predicate<String> probe,
                             final Collection<String> symbols, final Duration window, final Duration probeEvery) {
        this(delegate, probe, symbols, window, probeEvery, System::nanoTime);
    }

    OrderLogReadiness(final Consumer<OrderCommandMessage> delegate, final Predicate<String> probe,
                      final Collection<String> symbols, final Duration window, final Duration probeEvery,
                      final LongSupplier nanoClock) {
        if (symbols.isEmpty()) {
            throw new IllegalArgumentException("at least one symbol is needed");
        }
        this.delegate = delegate;
        this.probe = probe;
        this.windowNanos = window.toNanos();
        this.probeEveryNanos = probeEvery.toNanos();
        this.nanoClock = nanoClock;
        symbols.forEach(s -> states.put(s, new State()));
    }

    @Override
    public void accept(final OrderCommandMessage order) {
        final State state = states.get(order.symbol());
        try {
            delegate.accept(order);
        } catch (final RuntimeException e) {
            note(state, false);
            throw e;
        }
        note(state, true);
    }

    private void note(final State state, final boolean ok) {
        if (state == null) {
            return;
        }
        state.lastWriteOk = ok;
        state.lastWriteNanos = nanoClock.getAsLong();
        state.everWritten = true;
    }

    /** True if every symbol's partition took its last recent write, or, with no recent write, answers the probe. */
    public boolean ready() {
        return notWritable().isEmpty();
    }

    /** The symbols whose partition is not writable now (empty when ready). */
    public List<String> notWritable() {
        return states.entrySet().stream().filter(e -> !writable(e.getKey(), e.getValue())).map(Map.Entry::getKey)
                .toList();
    }

    private boolean writable(final String symbol, final State s) {
        final long now = nanoClock.getAsLong();
        if (s.everWritten && now - s.lastWriteNanos <= windowNanos) {
            return s.lastWriteOk;
        }
        synchronized (s) {
            if (!s.everProbed || now - s.lastProbeNanos > probeEveryNanos) {
                boolean ok;
                try {
                    ok = probe.test(symbol);
                } catch (final RuntimeException e) {
                    ok = false;
                }
                s.lastProbeOk = ok;
                s.lastProbeNanos = nanoClock.getAsLong();
                s.everProbed = true;
            }
            return s.lastProbeOk;
        }
    }
}
