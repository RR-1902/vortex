package com.vortex.gateway;

import java.time.Duration;

/**
 * Order ids from one Redis sequence shared by every gateway instance, allocated by {@code redis/order_id.lua}:
 * <pre>next = max(current + 1, floor)      floor = Redis TIME in milliseconds * {@value #IDS_PER_MILLISECOND}</pre>
 * The script is atomic, so ids are unique and increase in allocation order, exactly as with a plain counter.
 * Gaps are normal: the sequence jumps to the floor whenever it has fallen behind the clock.
 *
 * <p><b>Self-healing.</b> A plain {@code INCR} needs the key never to be lost: after a restore from an older
 * backup, an AOF tail lost in a power cut ({@code appendfsync everysec}) or a {@code DEL}, it re-issues ids.
 * The engine's replay window then drops the re-issued order as a duplicate (which, by rule, does not release
 * its hold): funds stuck and a client told 202 for an order that never existed. With the floor, whatever
 * happens to the key the next id is at least {@code now * 8}.
 *
 * <p><b>The bound.</b> That is above every id issued before the loss provided that
 * <ul>
 *   <li>ids have been issued at a long-run average below {@value #IDS_PER_MILLISECOND} per millisecond
 *       (8,000 per second) since the sequence last sat on its floor. Bursts above the rate are fine while the
 *       key exists (the sequence simply runs ahead of the floor); what is not covered is losing the key while
 *       the sequence is still ahead of the clock, i.e. after a sustained rate above 8,000 ids/s; and</li>
 *   <li>the clock of the Redis server (the floor uses Redis {@code TIME}, not the gateways' clocks) is not set
 *       back, across the loss, by more than the sequence's margin. A failover to a replica whose clock is
 *       behind counts.</li>
 * </ul>
 *
 * <p><b>Interaction with the matching engine's replay window.</b> The engine remembers the last 2^20 order ids
 * below the highest it has seen and rejects anything older as {@code STALE_ORDER_ID} (docs/adr/0011). Ids now
 * advance with the clock even when nobody trades, at {@value #IDS_PER_MILLISECOND} per millisecond, so the
 * window covers at least 2^20 / 8 ms = about 131 seconds of wall time ({@link #replayWindowSpan}). An order
 * whose command reaches the log more than that long after its id was allocated, behind a newer order, is
 * rejected as stale; its hold is released by that rejection, so no funds are lost, but the client's order does
 * not execute. Everything that publishes late must therefore finish well inside the span: the order-log ack
 * timeout, and the recovery sweeper's stale threshold plus its period
 * ({@link #requireRecoveryWithinReplayWindow} checks it where the numbers are known). An order log that stays
 * unreachable for longer than the span has the same effect on the intents that were waiting for it.
 */
public final class RedisOrderIdAllocator implements OrderIdAllocator {
    /** The floor advances by this many ids per millisecond; also the sustainable allocation rate (per ms). */
    public static final int IDS_PER_MILLISECOND = 8;

    private final RedisPerimeterClient redis;

    public RedisOrderIdAllocator(final RedisPerimeterClient redis) {
        this.redis = redis;
    }

    @Override
    public long next() {
        return redis.nextOrderId();
    }

    /**
     * The least wall-clock time a replay window of {@code replayWindowIds} order ids spans, given that ids
     * advance at least {@value #IDS_PER_MILLISECOND} per millisecond: 2^20 ids give 131.072 s.
     */
    public static Duration replayWindowSpan(final long replayWindowIds) {
        if (replayWindowIds <= 0L) {
            throw new IllegalArgumentException("replayWindowIds must be positive: " + replayWindowIds);
        }
        return Duration.ofMillis(replayWindowIds / IDS_PER_MILLISECOND);
    }

    /**
     * Fails at start-up if the recovery sweeper could first re-publish an abandoned order only after its id has
     * left the engine's replay window. Call it wherever the sweeper's settings and the engine's window size
     * are both known (the service wiring); the gateway module itself cannot see the engine.
     *
     * @param staleAfter      {@link PendingIntentRecovery}'s stale threshold
     * @param period          its sweep period
     * @param replayWindowIds the engine's {@code OrderIdReplayWindow} size in ids
     */
    public static void requireRecoveryWithinReplayWindow(final Duration staleAfter, final Duration period,
                                                         final long replayWindowIds) {
        final Duration latestFirstResume = staleAfter.plus(period);
        final Duration span = replayWindowSpan(replayWindowIds);
        if (latestFirstResume.compareTo(span) >= 0) {
            throw new IllegalArgumentException("recovery sweeper resumes an abandoned order up to "
                    + latestFirstResume + " after its id was allocated, but a replay window of " + replayWindowIds
                    + " ids only spans " + span + ": the order would be rejected as STALE_ORDER_ID");
        }
    }
}
