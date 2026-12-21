package com.vortex.gateway;

import com.vortex.risk.BalanceHoldStore.ReserveResult;
import com.vortex.risk.LuaScripts;
import com.vortex.risk.PreTradeRiskService.HoldRequest;
import com.vortex.risk.RedisBalanceHoldStore;
import com.vortex.risk.RedisConnectionSettings;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisNoScriptException;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.SetArgs;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Lettuce adapter for everything the gateway perimeter keeps in Redis so that any number of gateway
 * instances behave as one: idempotency keys with their write-ahead intents ({@code redis/idempotency*.lua}),
 * the sliding-window rate limit ({@code redis/rate_limit.lua}) and the order id sequence
 * ({@code redis/order_id.lua}).
 */
public final class RedisPerimeterClient implements IdempotencyStore, AutoCloseable {
    public static final String DEFAULT_PENDING_INDEX_KEY = "idem:pending";
    public static final String DEFAULT_ORDER_SEQUENCE_KEY = "vortex:order-seq";

    private enum Script {
        CLAIM(loadResource("/redis/idempotency.lua")),
        COMPLETE(loadResource("/redis/idempotency_complete.lua")),
        STALE(loadResource("/redis/idempotency_stale.lua")),
        RATE_LIMIT(loadResource("/redis/rate_limit.lua")),
        ORDER_ID(loadResource("/redis/order_id.lua")),
        /** admit_order.lua with the four scripts it combines, unchanged, as its functions (ADR 0020). */
        ADMIT(LuaScripts.withFunctions(loadResource("/redis/admit_order.lua"),
                LuaScripts.function("rate_limit", "/redis/rate_limit.lua"),
                LuaScripts.function("order_id", "/redis/order_id.lua"),
                LuaScripts.function("claim", "/redis/idempotency.lua"),
                LuaScripts.function("reserve_balance", "/redis/reserve_balance.lua")));

        private final String source;

        Script(final String source) {
            this.source = source;
        }
    }

    private final RedisClient client;
    private final StatefulRedisConnection<String, String> connection;
    private final RedisCommands<String, String> commands;
    private final String pendingIndexKey;
    private final String orderSequenceKey;
    private final String[] shas = new String[Script.values().length];
    private final java.util.concurrent.atomic.AtomicLong completionFailures = new java.util.concurrent.atomic.AtomicLong();

    public RedisPerimeterClient(final String redisUri) {
        this(redisUri, DEFAULT_PENDING_INDEX_KEY, DEFAULT_ORDER_SEQUENCE_KEY);
    }

    /**
     * @param pendingIndexKey  sorted set that indexes unfinished intents; every gateway and recovery worker of
     *                         one deployment must use the same key
     * @param orderSequenceKey counter behind {@link #nextOrderId()}; one per deployment. Losing it is survived
     *                         (see {@link RedisOrderIdAllocator}), pointing two deployments that share a hold
     *                         store at different keys is not
     */
    public RedisPerimeterClient(final String redisUri, final String pendingIndexKey, final String orderSequenceKey) {
        this(redisUri, pendingIndexKey, orderSequenceKey, RedisConnectionSettings.BACKGROUND);
    }

    /** The deployment's default keys, with explicit timeouts (the gateway service uses this). */
    public RedisPerimeterClient(final String redisUri, final RedisConnectionSettings settings) {
        this(redisUri, DEFAULT_PENDING_INDEX_KEY, DEFAULT_ORDER_SEQUENCE_KEY, settings);
    }

    /**
     * @param settings how long a command may take and what happens while disconnected. Every script here is
     *                 safe to have run when its caller saw a timeout: a claim that ran left its intent, which the
     *                 retry or the sweeper resumes; a rate-limit entry or an order id that was taken and never
     *                 used costs nothing (see {@link ApiGatewayPipeline} and {@link RedisConnectionSettings})
     */
    public RedisPerimeterClient(final String redisUri, final String pendingIndexKey, final String orderSequenceKey,
                                final RedisConnectionSettings settings) {
        this.pendingIndexKey = pendingIndexKey;
        this.orderSequenceKey = orderSequenceKey;
        this.client = settings.newClient(redisUri);
        try {
            this.connection = client.connect();
            this.commands = connection.sync();
            for (final Script s : Script.values()) {
                shas[s.ordinal()] = commands.scriptLoad(s.source);
            }
        } catch (final RuntimeException e) {
            // A failed start is retried by the caller (Startup.connect): do not leak a client's threads per attempt.
            client.shutdown();
            throw e;
        }
    }

    @Override
    public ClaimResult claim(final String key, final String intentPayload, final Duration intentTtl,
                             final long nowMillis) {
        final String[] keys = {key, pendingIndexKey};
        final String[] args = {intentPayload, ttlSeconds(intentTtl), String.valueOf(nowMillis)};
        final List<Object> res = eval(Script.CLAIM, ScriptOutputType.MULTI, keys, args);
        return new ClaimResult(Long.parseLong(String.valueOf(res.get(0))) == 1L, String.valueOf(res.get(1)));
    }

    @Override
    public void complete(final String key, final String responsePayload, final Duration responseTtl,
                         final long nowMillis) {
        final String[] keys = {key, pendingIndexKey};
        final String[] args = {responsePayload, ttlSeconds(responseTtl)};
        eval(Script.COMPLETE, ScriptOutputType.INTEGER, keys, args);
    }

    /**
     * Sends the completion and returns at once: the reply is not waited for (see
     * {@link IdempotencyStore#completeWithoutWaiting}). It goes on this client's one connection, so a later command of
     * this client, a retry of the same key included, is executed after it. A failure is counted
     * ({@link #completionFailures()}); the intent then stays pending and is finished by a retry or the sweeper.
     */
    @Override
    public void completeWithoutWaiting(final String key, final String responsePayload, final Duration responseTtl,
                                       final long nowMillis) {
        final String[] keys = {key, pendingIndexKey};
        final String[] args = {responsePayload, ttlSeconds(responseTtl)};
        try {
            connection.async().<Long>evalsha(shas[Script.COMPLETE.ordinal()], ScriptOutputType.INTEGER, keys, args)
                    .exceptionallyCompose(e -> {
                        final Throwable cause = e instanceof java.util.concurrent.CompletionException c
                                && c.getCause() != null ? c.getCause() : e;
                        if (cause instanceof RedisNoScriptException) {
                            // Redis restarted or SCRIPT FLUSH ran: run it once with plain EVAL (which loads it).
                            return connection.async().<Long>eval(Script.COMPLETE.source, ScriptOutputType.INTEGER,
                                    keys, args);
                        }
                        return java.util.concurrent.CompletableFuture.failedFuture(cause);
                    })
                    .whenComplete((ok, e) -> {
                        if (e != null) {
                            completionFailures.incrementAndGet();
                        }
                    });
        } catch (final RuntimeException e) {
            completionFailures.incrementAndGet();
        }
    }

    /** For tests: makes this client's cached digest of the completion script wrong, as after a SCRIPT FLUSH. */
    void forgetCompletionScriptForTest() {
        shas[Script.COMPLETE.ordinal()] = "0000000000000000000000000000000000000000";
    }

    /** Completions sent by {@link #completeWithoutWaiting} that Redis did not confirm. Their intents stay pending. */
    public long completionFailures() {
        return completionFailures.get();
    }

    @Override
    public List<PendingIntent> stalePending(final long notAfterMillis, final long nowMillis, final int limit) {
        if (limit <= 0) {
            return List.of();
        }
        final String[] keys = {pendingIndexKey};
        final String[] args = {String.valueOf(notAfterMillis), String.valueOf(nowMillis), String.valueOf(limit)};
        final List<Object> flat = eval(Script.STALE, ScriptOutputType.MULTI, keys, args);
        final List<PendingIntent> out = new ArrayList<>(flat.size() / 2);
        for (int i = 0; i + 1 < flat.size(); i += 2) {
            out.add(new PendingIntent(String.valueOf(flat.get(i)), String.valueOf(flat.get(i + 1))));
        }
        return out;
    }

    /** Number of intents currently indexed as pending (includes ones not yet stale). */
    public long pendingCount() {
        return commands.zcard(pendingIndexKey);
    }

    /** One allocation from a time-floored sequence: the id, and the floor the clock stood at when it was made. */
    public record SequenceValue(long id, long floor) {
        /** How many ids the sequence is ahead of the clock; 0 when it sits on the floor. */
        public long lead() {
            return id - floor;
        }
    }

    /**
     * Next exchange order id: {@code max(current + 1, floor)}, the floor following Redis' clock at
     * {@link RedisOrderIdAllocator#IDS_PER_MILLISECOND} ids per millisecond, computed and stored atomically in
     * {@code order_id.lua}. Unique and increasing across gateway instances. See {@link RedisOrderIdAllocator}
     * for exactly what holds if the key is lost.
     */
    public long nextOrderId() {
        return nextOrderIdWithFloor().id();
    }

    /** {@link #nextOrderId()} together with the floor at that moment. */
    public SequenceValue nextOrderIdWithFloor() {
        return nextTimeFlooredId(orderSequenceKey, RedisOrderIdAllocator.IDS_PER_MILLISECOND);
    }

    /**
     * Next id of the time-floored sequence stored at {@code key}: {@code max(current + 1, floor)} with
     * {@code floor = Redis time in microseconds * idsPerMillisecond / 1000}. A sequence like this does not
     * re-issue ids after its key is lost or rolled back (within the limits {@code order_id.lua} states), which
     * a plain {@code INCR} does.
     *
     * @param idsPerMillisecond 1 to 1000; must never change for a key once ids were issued from it
     */
    public SequenceValue nextTimeFlooredId(final String key, final int idsPerMillisecond) {
        final List<Object> res = eval(Script.ORDER_ID, ScriptOutputType.MULTI, new String[]{key},
                new String[]{String.valueOf(idsPerMillisecond)});
        return new SequenceValue(Long.parseLong(String.valueOf(res.get(0))), Long.parseLong(String.valueOf(res.get(1))));
    }

    /**
     * What {@code admit_order.lua} answered.
     *
     * @param code     0 rate limited, 2 the key exists ({@code payload} is what it holds), 1 claimed ({@code payload}
     *                 is the intent written)
     * @param sequence the order id allocated and the floor, for a claimed new order; otherwise {@code null}
     * @param reserve  what the reserve decided, for a claimed new order whose reserve ran; otherwise {@code null}
     */
    public record AdmitReply(int code, String payload, SequenceValue sequence, ReserveResult reserve,
                             String reserveError) {
    }

    /**
     * The gateway's admission in one script: rate limit, key lookup, order id (new orders), claim with the intent,
     * reserve (new orders with a hold). See {@code admit_order.lua} and {@link RedisOrderAdmission}.
     *
     * @param intent for a new order the intent after its id ({@code "|cap|fingerprint|command"}), else the intent
     * @param hold   what to reserve for a new order, or {@code null} to leave the reserve to the resume
     */
    public AdmitReply admit(final String rateKey, final long windowMillis, final int maxRequests,
                            final String idempotencyKey, final boolean newOrder, final String intent,
                            final Duration intentTtl, final long accountId, final HoldRequest hold,
                            final Duration orderSeenTtl, final long nowMillis) {
        final String balanceKey = hold == null ? idempotencyKey : "bal:" + accountId + ":" + hold.asset();
        final String[] keys = {rateKey, idempotencyKey, pendingIndexKey, orderSequenceKey, balanceKey};
        final String[] args = {
                String.valueOf(nowMillis), String.valueOf(windowMillis), String.valueOf(maxRequests),
                nowMillis + "-" + UUID.randomUUID(),
                newOrder ? "N" : "C", intent, ttlSeconds(intentTtl),
                String.valueOf(RedisOrderIdAllocator.IDS_PER_MILLISECOND),
                hold == null ? "0" : "1", hold == null ? "0" : String.valueOf(hold.amount()),
                hold == null ? "" : hold.asset(), String.valueOf(accountId), ttlSeconds(orderSeenTtl)};
        final List<Object> res = eval(Script.ADMIT, ScriptOutputType.MULTI, keys, args);
        final int code = Integer.parseInt(String.valueOf(res.get(0)));
        if (code != 1) {
            return new AdmitReply(code, res.size() > 1 ? String.valueOf(res.get(1)) : null, null, null, null);
        }
        final String id = String.valueOf(res.get(2));
        final SequenceValue sequence = id.isEmpty() ? null
                : new SequenceValue(Long.parseLong(id), Long.parseLong(String.valueOf(res.get(3))));
        if (res.size() == 4) {
            return new AdmitReply(1, String.valueOf(res.get(1)), sequence, null, null);
        }
        if ("E".equals(String.valueOf(res.get(4)))) {
            return new AdmitReply(1, String.valueOf(res.get(1)), sequence, null, String.valueOf(res.get(5)));
        }
        return new AdmitReply(1, String.valueOf(res.get(1)), sequence,
                RedisBalanceHoldStore.reserveResult(res.get(4), res.get(5), res.get(6)), null);
    }

    /** What {@code key} holds in the idempotency store, without claiming it. */
    @Override
    public Optional<String> lookup(final String key, final long nowMillis) {
        return Optional.ofNullable(commands.get(key));
    }

    /**
     * Binds {@code key} to {@code value} for ever if it is not bound yet, atomically ({@code SET NX GET}).
     *
     * @return the value the key is bound to after the call: {@code value} if this call bound it or it was
     *         already bound to the same value, otherwise the value somebody bound first
     */
    public String bindOnce(final String key, final String value) {
        final String existing = commands.setGet(key, value, SetArgs.Builder.nx());
        return existing == null ? value : existing;
    }

    public SlidingWindowRateLimiter.Decision allowRequest(
            final String key, final long nowMillis, final long windowMillis, final int maxRequests) {
        final String[] keys = {key};
        final String[] args = {
                String.valueOf(nowMillis),
                String.valueOf(windowMillis),
                String.valueOf(maxRequests),
                nowMillis + "-" + UUID.randomUUID()
        };
        final List<Object> res = eval(Script.RATE_LIMIT, ScriptOutputType.MULTI, keys, args);
        final boolean allowed = Long.parseLong(String.valueOf(res.get(0))) == 1L;
        final int remaining = Integer.parseInt(String.valueOf(res.get(1)));
        final int current = Integer.parseInt(String.valueOf(res.get(2)));
        return new SlidingWindowRateLimiter.Decision(allowed, remaining, current);
    }

    private static String ttlSeconds(final Duration ttl) {
        return String.valueOf(Math.max(1L, ttl.toSeconds()));
    }

    private <T> T eval(final Script script, final ScriptOutputType type, final String[] keys, final String[] args) {
        try {
            return commands.evalsha(shas[script.ordinal()], type, keys, args);
        } catch (final RedisNoScriptException e) {
            // Redis restarted or SCRIPT FLUSH ran: reload the script and run it once with plain EVAL.
            shas[script.ordinal()] = commands.scriptLoad(script.source);
            return commands.eval(script.source, type, keys, args);
        }
    }

    static String loadResource(final String path) {
        try (InputStream in = RedisPerimeterClient.class.getResourceAsStream(path)) {
            if (in == null) {
                throw new IllegalStateException("Missing Lua script resource: " + path);
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (final IOException e) {
            throw new IllegalStateException("Failed loading Lua script: " + path, e);
        }
    }

    @Override
    public void close() {
        connection.close();
        client.shutdown();
    }
}
