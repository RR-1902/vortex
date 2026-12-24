package com.vortex.gateway;

import com.vortex.gateway.RedisPerimeterClient.SequenceValue;

import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.math.BigInteger;
import java.time.Duration;
import java.util.function.LongSupplier;

/**
 * Order ids from one Redis sequence shared by every gateway instance, allocated by {@code redis/order_id.lua}:
 * <pre>next = max(current + 1, floor)      floor = Redis TIME in microseconds * {@value #IDS_PER_MILLISECOND} / 1000</pre>
 * The script is atomic, so ids are unique and increase in allocation order, exactly as with a plain counter.
 * Gaps are normal: the sequence jumps to the floor whenever it has fallen behind the clock. The floor advances
 * by one id every {@link #FLOOR_STEP} (125 microseconds), i.e. {@value #IDS_PER_SECOND} ids per second.
 *
 * <p><b>What happens if the key is lost.</b> A plain {@code INCR} needs the key never to be lost: after a
 * restore from an older backup, an AOF tail lost in a power cut or a {@code DEL}, it re-issues ids. The engine's
 * replay window then drops the re-issued order as a duplicate (which, by rule, does not release its hold):
 * funds stuck and a client told 202 for an order that never existed. With the floor the sequence restarts at
 * "now". Precisely: after the key is lost, rolled back or reset, <b>no id is issued a second time provided
 * that</b>
 * <ul>
 *   <li>between the last id issued before the loss and the first allocation after it, at least as much time
 *       passes as the sequence was ahead of the clock ({@link #lead()}; zero when ids have been issued at a
 *       long-run rate below {@value #IDS_PER_SECOND} per second) <b>plus one floor step</b> (125 microseconds);
 *       and</li>
 *   <li>the clock of the Redis server (the floor uses Redis {@code TIME}, not the gateways' clocks) is not set
 *       back across the loss. A failover to a replica whose clock is behind counts.</li>
 * </ul>
 * It is <em>not</em> guaranteed inside one floor step: if the key is lost and the next allocation happens in
 * the same 125-microsecond step in which the sequence sat exactly on the floor, the same id is issued again
 * ({@link #floorAt} is the same for both). A real loss (a restart, a restore, a failover) is longer than that
 * by many orders of magnitude; only something that deletes the key and allocates immediately can hit it.
 *
 * <p><b>Interaction with the matching engine's replay window.</b> The engine remembers the last 2^20 order ids
 * below the highest it has seen and rejects anything older as {@code STALE_ORDER_ID} (docs/adr/0011). Ids
 * advance with the clock even when nobody trades, so the window is also a span of time, and that span is an
 * upper bound that <em>shrinks</em> with load:
 * <ul>
 *   <li>at the floor rate, 2^20 ids are 2^20 / 8,000 s = <b>at most about 131 seconds</b>;</li>
 *   <li>when ids are allocated faster than the floor rate the sequence runs ahead of the clock and the window
 *       is used up sooner: at a sustained R ids per second it spans 2^20 / R seconds
 *       ({@link #replayWindowSpan(long, long)}), and with the sequence {@code lead} ids ahead of the clock an id
 *       allocated now is safe for only (2^20 - lead) / 8,000 seconds ({@link #remainingWindow}).</li>
 * </ul>
 * An order whose command reaches the log later than that after its id was allocated, behind a newer order, is
 * rejected as stale. The rejection releases its hold, so no funds are lost, but the order does not execute even
 * though a resume may already have answered the client 202 (the order view then shows it REJECTED with
 * {@code STALE_ORDER_ID}). Everything that can publish late must therefore fit inside the span: the order-log
 * ack timeout, and the recovery sweeper's stale threshold plus its period. {@link #requirePublishWithinReplayWindow}
 * checks that at start-up against a configured maximum allocation rate; at run time this class measures the
 * rate and the lead ({@link #observedIdsPerSecond()}, {@link #lead()}) and warns when the configured maximum
 * is exceeded or the timeouts no longer fit.
 *
 * <p><b>Ids are not burned on requests that cannot be published.</b> The pipeline allocates only after
 * authentication, rate limiting and validation, and only for a key it has just found to be new
 * ({@link ApiGatewayPipeline}); every id burned without an order pushes the sequence ahead of the clock for
 * nothing.
 */
public final class RedisOrderIdAllocator implements OrderIdAllocator {
    /** The floor advances by this many ids per millisecond. Never change it on a deployment that has issued ids. */
    public static final int IDS_PER_MILLISECOND = 8;
    /** The floor rate in ids per second: the allocation rate up to which the sequence stays on the clock. */
    public static final long IDS_PER_SECOND = IDS_PER_MILLISECOND * 1_000L;
    /** The floor advances by one id per step: 125 microseconds. */
    public static final Duration FLOOR_STEP = Duration.ofNanos(1_000_000L / IDS_PER_MILLISECOND);

    private static final Logger LOG = System.getLogger(RedisOrderIdAllocator.class.getName());
    /** The rate is measured over stretches of at least this long (in floor ids: 10 seconds of Redis time). */
    private static final long RATE_WINDOW_FLOOR_IDS = 10L * IDS_PER_SECOND;
    private static final long WARN_EVERY_NANOS = Duration.ofMinutes(1).toNanos();

    private final RedisPerimeterClient redis;
    private final long maxIdsPerSecond;
    private final Duration latestPublish;
    private final long replayWindowIds;
    private final LongSupplier nanoClock;

    private final Object statsLock = new Object();
    private long windowStartId = -1L;
    private long windowStartFloor;
    private long lastWarnNanos;
    private boolean warned;
    private volatile long lead;
    private volatile double observedIdsPerSecond = Double.NaN;
    private volatile long warnings;

    /** Without monitoring limits: the rate and the lead are measured, nothing is warned about. */
    public RedisOrderIdAllocator(final RedisPerimeterClient redis) {
        this(redis, Long.MAX_VALUE, Duration.ZERO, Long.MAX_VALUE);
    }

    /**
     * @param maxIdsPerSecond the allocation rate the deployment was sized for ({@code VORTEX_MAX_ORDER_RATE});
     *                        a measured rate above it is warned about
     * @param latestPublish   the longest time after allocation at which an order may still be published (ack
     *                        timeout + sweeper stale threshold + sweep period); warned about when the sequence
     *                        is so far ahead of the clock that this no longer fits the replay window
     * @param replayWindowIds the engine's replay window size in ids
     */
    public RedisOrderIdAllocator(final RedisPerimeterClient redis, final long maxIdsPerSecond,
                                 final Duration latestPublish, final long replayWindowIds) {
        this(redis, maxIdsPerSecond, latestPublish, replayWindowIds, System::nanoTime);
    }

    RedisOrderIdAllocator(final RedisPerimeterClient redis, final long maxIdsPerSecond, final Duration latestPublish,
                          final long replayWindowIds, final LongSupplier nanoClock) {
        if (maxIdsPerSecond <= 0L || replayWindowIds <= 0L || latestPublish.isNegative()) {
            throw new IllegalArgumentException("maxIdsPerSecond and replayWindowIds must be positive");
        }
        this.redis = redis;
        this.maxIdsPerSecond = maxIdsPerSecond;
        this.latestPublish = latestPublish;
        this.replayWindowIds = replayWindowIds;
        this.nanoClock = nanoClock;
    }

    @Override
    public long next() {
        final SequenceValue v = redis.nextOrderIdWithFloor();
        observe(v);
        return v.id();
    }

    /**
     * Takes one allocation into the statistics. The clock is the floor itself (Redis time in units of one id),
     * so the rate is exact whatever the gateway's own clock does: over a stretch in which the floor advanced by
     * F ids and the sequence by S ids, ids were consumed at {@code S / F} times the floor rate.
     */
    void observe(final SequenceValue v) {
        lead = Math.max(0L, v.lead());
        synchronized (statsLock) {
            if (windowStartId < 0L || v.floor() < windowStartFloor) {
                windowStartId = v.id();
                windowStartFloor = v.floor();
                return;
            }
            final long floorAdvance = v.floor() - windowStartFloor;
            if (floorAdvance >= RATE_WINDOW_FLOOR_IDS) {
                observedIdsPerSecond = (double) (v.id() - windowStartId) * IDS_PER_SECOND / floorAdvance;
                windowStartId = v.id();
                windowStartFloor = v.floor();
            }
            maybeWarn();
        }
    }

    /** Caller holds {@link #statsLock}. At most one warning a minute. */
    private void maybeWarn() {
        final boolean tooFast = observedIdsPerSecond > maxIdsPerSecond;
        final Duration remaining = latestPublish.isZero() ? Duration.ZERO : remainingWindow(replayWindowIds, lead);
        final boolean noRoom = !latestPublish.isZero() && latestPublish.compareTo(remaining) >= 0;
        if (!tooFast && !noRoom) {
            return;
        }
        final long now = nanoClock.getAsLong();
        if (warned && now - lastWarnNanos < WARN_EVERY_NANOS) {
            return;
        }
        warned = true;
        lastWarnNanos = now;
        warnings++;
        if (noRoom) {
            LOG.log(Level.WARNING, "ORDER IDS ARE {0} AHEAD OF THE CLOCK: an order allocated now leaves the engine''s "
                    + "replay window in {1}, but this gateway may publish as late as {2} after allocation (ack "
                    + "timeout + sweeper). Orders resumed late will be rejected STALE_ORDER_ID after their client "
                    + "was answered 202. Observed allocation rate: {3} ids/s; configured maximum (VORTEX_MAX_ORDER_RATE): "
                    + "{4}.", String.valueOf(lead), remaining, latestPublish, String.valueOf(Math.round(observedIdsPerSecond)),
                    String.valueOf(maxIdsPerSecond));
        } else {
            LOG.log(Level.WARNING, "Order ids are being allocated at {0} per second, above the configured maximum "
                    + "VORTEX_MAX_ORDER_RATE={1}. The timeouts were checked against that maximum: at this rate the "
                    + "replay window spans only {2}. Raise VORTEX_MAX_ORDER_RATE (the gateway then re-checks "
                    + "VORTEX_ORDER_ACK_TIMEOUT_MS and VORTEX_INTENT_STALE_SECONDS at start) or reduce the load. "
                    + "The sequence is {3} ids ahead of the clock.", String.valueOf(Math.round(observedIdsPerSecond)),
                    String.valueOf(maxIdsPerSecond),
                    replayWindowSpan(replayWindowIds, (long) Math.ceil(observedIdsPerSecond)), String.valueOf(lead));
        }
    }

    /** How many ids the sequence was ahead of Redis' clock at the last allocation (0 = on the floor). */
    public long lead() {
        return lead;
    }

    /**
     * Ids consumed per second of Redis time over the last completed measuring stretch (about 10 s), across all
     * gateways (it is read from the shared sequence, not counted locally). It is the floor rate, 8,000, when
     * this gateway allocated on the floor at both ends of the stretch, whatever happened in between; above it
     * when the sequence gained on the clock. {@code NaN} until the first stretch is complete.
     */
    public double observedIdsPerSecond() {
        return observedIdsPerSecond;
    }

    /** How many times a warning about the rate or the remaining window was logged. */
    public long warningCount() {
        return warnings;
    }

    /** The floor {@code order_id.lua} computes at the given Redis time: {@code seconds * 8000 + micros / 125}. */
    public static long floorAt(final long epochSeconds, final long microOfSecond) {
        if (epochSeconds < 0L || microOfSecond < 0L || microOfSecond > 999_999L) {
            throw new IllegalArgumentException("not a Redis TIME reply: " + epochSeconds + " s " + microOfSecond + " us");
        }
        return epochSeconds * IDS_PER_SECOND + microOfSecond * IDS_PER_MILLISECOND / 1_000L;
    }

    /**
     * The <em>most</em> wall-clock time a replay window of {@code replayWindowIds} order ids can span: ids
     * advance at least at the floor rate, so 2^20 ids are used up in at most 131.072 s. See
     * {@link #replayWindowSpan(long, long)} for the span under load, which is shorter.
     */
    public static Duration replayWindowSpan(final long replayWindowIds) {
        return replayWindowSpan(replayWindowIds, IDS_PER_SECOND);
    }

    /**
     * The time a replay window of {@code replayWindowIds} ids spans when ids are consumed at
     * {@code idsPerSecond}: {@code replayWindowIds / max(idsPerSecond, floor rate)}. Below the floor rate the
     * clock consumes the ids; above it the allocations do.
     */
    public static Duration replayWindowSpan(final long replayWindowIds, final long idsPerSecond) {
        if (replayWindowIds <= 0L || idsPerSecond <= 0L) {
            throw new IllegalArgumentException("replayWindowIds and idsPerSecond must be positive");
        }
        final long rate = Math.max(idsPerSecond, IDS_PER_SECOND);
        // Whole seconds and the remainder separately: ids * 10^9 does not fit a long for a very large window.
        return Duration.ofSeconds(replayWindowIds / rate, BigInteger.valueOf(replayWindowIds % rate)
                .multiply(BigInteger.valueOf(1_000_000_000L)).divide(BigInteger.valueOf(rate)).longValueExact());
    }

    /**
     * For how long an id allocated now stays inside the replay window if, from now on, ids advance only with
     * the clock: the sequence is already {@code lead} ids ahead, so only {@code replayWindowIds - lead} ids of
     * room are left. Zero if the lead alone exceeds the window.
     */
    public static Duration remainingWindow(final long replayWindowIds, final long lead) {
        final long room = replayWindowIds - Math.max(0L, lead);
        return room <= 0L ? Duration.ZERO : replayWindowSpan(room, IDS_PER_SECOND);
    }

    /**
     * Fails at start-up if an order could be published only after its id has left the engine's replay window
     * at the configured maximum allocation rate. The latest moment an order of a healthy system is published is
     * {@code staleAfter + period} (the sweeper first picks an abandoned intent up) plus {@code ackTimeout} (the
     * publish itself may take that long); it must be shorter than
     * {@link #replayWindowSpan(long, long) replayWindowSpan(replayWindowIds, maxIdsPerSecond)}.
     *
     * @param ackTimeout      the order log's acknowledgement timeout
     * @param staleAfter      {@link PendingIntentRecovery}'s stale threshold
     * @param period          its sweep period
     * @param replayWindowIds the engine's {@code OrderIdReplayWindow} size in ids
     * @param maxIdsPerSecond the highest sustained allocation rate the deployment is sized for
     * @return the latest publish time that was checked
     */
    public static Duration requirePublishWithinReplayWindow(final Duration ackTimeout, final Duration staleAfter,
                                                            final Duration period, final long replayWindowIds,
                                                            final long maxIdsPerSecond) {
        final Duration latest = staleAfter.plus(period).plus(ackTimeout);
        final Duration span = replayWindowSpan(replayWindowIds, maxIdsPerSecond);
        if (latest.compareTo(span) >= 0) {
            throw new IllegalArgumentException("an order may be published as late as " + latest + " after its id "
                    + "was allocated (sweeper stale threshold " + staleAfter + " + sweep period " + period
                    + " + order-log ack timeout " + ackTimeout + "), but at " + maxIdsPerSecond + " ids per second "
                    + "a replay window of " + replayWindowIds + " ids spans only " + span + ": such an order would "
                    + "be rejected as STALE_ORDER_ID after its client was told 202");
        }
        return latest;
    }

    /**
     * {@link #requirePublishWithinReplayWindow} without an ack timeout, at the floor rate.
     *
     * @deprecated it leaves out the ack timeout and assumes ids are never allocated faster than the floor rate
     */
    @Deprecated
    public static void requireRecoveryWithinReplayWindow(final Duration staleAfter, final Duration period,
                                                         final long replayWindowIds) {
        requirePublishWithinReplayWindow(Duration.ZERO, staleAfter, period, replayWindowIds, IDS_PER_SECOND);
    }
}
