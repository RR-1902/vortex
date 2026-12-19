package com.vortex.gateway;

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
import java.util.List;
import java.util.UUID;

/**
 * Production Lettuce 7.9.0 adapter executing {@code redis/idempotency.lua} and
 * {@code redis/rate_limit.lua} atomically in Redis 7.4+.
 */
public final class RedisPerimeterClient implements IdempotencyStore, AutoCloseable {
    private final RedisClient client;
    private final StatefulRedisConnection<String, String> connection;
    private final RedisCommands<String, String> commands;
    private final String idempotencyScript;
    private final String rateLimitScript;
    private volatile String idempotencySha;
    private volatile String rateLimitSha;

    public RedisPerimeterClient(final String redisUri) {
        this.client = RedisClient.create(redisUri);
        this.connection = client.connect();
        this.commands = connection.sync();
        this.idempotencyScript = loadResource("/redis/idempotency.lua");
        this.rateLimitScript = loadResource("/redis/rate_limit.lua");
        this.idempotencySha = commands.scriptLoad(idempotencyScript);
        this.rateLimitSha = commands.scriptLoad(rateLimitScript);
    }

    public InMemoryIdempotencyStore.ClaimResult claimIdempotency(
            final String key, final String initialPayload, final Duration ttl) {
        final String[] keys = {key};
        final String[] args = {initialPayload, String.valueOf(ttl.toSeconds())};
        final List<Object> res = evalSha(true, keys, args);
        final long claimedFlag = Long.parseLong(String.valueOf(res.get(0)));
        final String value = String.valueOf(res.get(1));
        return new InMemoryIdempotencyStore.ClaimResult(claimedFlag == 1L, value);
    }

    public void storeIdempotencyResponse(final String key, final String responsePayload, final Duration ttl) {
        commands.set(key, responsePayload, SetArgs.Builder.ex(ttl.toSeconds()));
    }

    @Override
    public InMemoryIdempotencyStore.ClaimResult claim(final String key, final String initialPayload,
                                                      final Duration ttl, final long nowMillis) {
        return claimIdempotency(key, initialPayload, ttl);
    }

    @Override
    public void storeResponse(final String key, final String responsePayload, final Duration ttl, final long nowMillis) {
        storeIdempotencyResponse(key, responsePayload, ttl);
    }

    @Override
    public void release(final String key) {
        commands.del(key);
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
        final List<Object> res = evalSha(false, keys, args);
        final boolean allowed = Long.parseLong(String.valueOf(res.get(0))) == 1L;
        final int remaining = Integer.parseInt(String.valueOf(res.get(1)));
        final int current = Integer.parseInt(String.valueOf(res.get(2)));
        return new SlidingWindowRateLimiter.Decision(allowed, remaining, current);
    }

    @SuppressWarnings("unchecked")
    private List<Object> evalSha(final boolean isIdempotency, final String[] keys, final String[] args) {
        final String sha = isIdempotency ? idempotencySha : rateLimitSha;
        try {
            return (List<Object>) commands.evalsha(sha, ScriptOutputType.MULTI, keys, args);
        } catch (final RedisNoScriptException e) {
            final String script = isIdempotency ? idempotencyScript : rateLimitScript;
            final String reloaded = commands.scriptLoad(script);
            if (isIdempotency) {
                idempotencySha = reloaded;
            } else {
                rateLimitSha = reloaded;
            }
            return (List<Object>) commands.eval(script, ScriptOutputType.MULTI, keys, args);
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
