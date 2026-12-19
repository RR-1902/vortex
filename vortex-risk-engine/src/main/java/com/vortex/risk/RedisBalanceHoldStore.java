package com.vortex.risk;

import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisNoScriptException;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

/**
 * Production Lettuce 7.9.0 adapter executing {@code redis/reserve_balance.lua} and
 * {@code redis/release_balance.lua} and {@code redis/consume_balance.lua} via {@code EVALSHA} with automatic {@code EVAL} fallback.
 */
public final class RedisBalanceHoldStore implements BalanceHoldStore, AutoCloseable {
    private final RedisClient client;
    private final StatefulRedisConnection<String, String> connection;
    private final RedisCommands<String, String> commands;
    private final String reserveScript;
    private final String releaseScript;
    private final String consumeScript;
    private volatile String reserveSha;
    private volatile String releaseSha;
    private volatile String consumeSha;

    private enum Script { RESERVE, RELEASE, CONSUME }

    public RedisBalanceHoldStore(final String redisUri) {
        this.client = RedisClient.create(redisUri);
        this.connection = client.connect();
        this.commands = connection.sync();
        this.reserveScript = loadClasspathResource("/redis/reserve_balance.lua");
        this.releaseScript = loadClasspathResource("/redis/release_balance.lua");
        this.reserveSha = commands.scriptLoad(reserveScript);
        this.releaseSha = commands.scriptLoad(releaseScript);
        this.consumeScript = loadClasspathResource("/redis/consume_balance.lua");
        this.consumeSha = commands.scriptLoad(consumeScript);
    }

    @Override
    public void creditAvailable(final long accountId, final String asset, final long amount) {
        if (amount <= 0L) {
            throw new IllegalArgumentException("credit amount must be positive: " + amount);
        }
        commands.hincrby(balanceKey(accountId, asset), "available", amount);
    }

    @Override
    public Balance getBalance(final long accountId, final String asset) {
        final Map<String, String> map = commands.hgetall(balanceKey(accountId, asset));
        final long available = Long.parseLong(map.getOrDefault("available", "0"));
        final long locked = Long.parseLong(map.getOrDefault("locked", "0"));
        return new Balance(available, locked);
    }

    @Override
    public ReserveResult reserve(final long orderId, final long accountId, final String asset, final long amount) {
        final String[] keys = {balanceKey(accountId, asset), holdKey(orderId)};
        final String[] args = {String.valueOf(amount), asset, String.valueOf(accountId), "0"};
        final List<Long> res = evalShaWithFallback(Script.RESERVE, keys, args);
        final int code = res.get(0).intValue();
        final ReserveStatus status = switch (code) {
            case 1 -> ReserveStatus.RESERVED;
            case 2 -> ReserveStatus.DUPLICATE_IDEMPOTENT;
            case 0 -> ReserveStatus.INSUFFICIENT_FUNDS;
            default -> ReserveStatus.INVALID_AMOUNT;
        };
        return new ReserveResult(status, res.get(1), res.get(2));
    }

    @Override
    public ReleaseResult release(final long orderId, final long amount) {
        final Map<String, String> hold = commands.hgetall(holdKey(orderId));
        if (hold.isEmpty()) {
            return new ReleaseResult(false, 0L, 0L, 0L);
        }
        final String balKey = balanceKey(Long.parseLong(hold.get("accountId")), hold.get("asset"));
        final String[] keys = {balKey, holdKey(orderId)};
        final String[] args = {String.valueOf(amount)};
        final List<Long> res = evalShaWithFallback(Script.RELEASE, keys, args);
        return new ReleaseResult(res.get(0) == 1L, res.get(1), res.get(2), res.get(3));
    }

    @Override
    public ConsumeResult consume(final long orderId, final long amount) {
        final Map<String, String> hold = commands.hgetall(holdKey(orderId));
        if (hold.isEmpty()) {
            return new ConsumeResult(false, 0L, 0L, 0L);
        }
        final String balKey = balanceKey(Long.parseLong(hold.get("accountId")), hold.get("asset"));
        final String[] keys = {balKey, holdKey(orderId)};
        final String[] args = {String.valueOf(amount)};
        final List<Long> res = evalShaWithFallback(Script.CONSUME, keys, args);
        return new ConsumeResult(res.get(0) == 1L, res.get(1), res.get(2), res.get(3));
    }

    @SuppressWarnings("unchecked")
    private List<Long> evalShaWithFallback(final Script which, final String[] keys, final String[] args) {
        final String sha = switch (which) {
            case RESERVE -> reserveSha;
            case RELEASE -> releaseSha;
            case CONSUME -> consumeSha;
        };
        try {
            return (List<Long>) commands.evalsha(sha, ScriptOutputType.MULTI, keys, args);
        } catch (final RedisNoScriptException e) {
            // Redis restarted or SCRIPT FLUSH ran: reload the script and run it once with plain EVAL.
            final String script = switch (which) {
                case RESERVE -> reserveScript;
                case RELEASE -> releaseScript;
                case CONSUME -> consumeScript;
            };
            final String reloaded = commands.scriptLoad(script);
            switch (which) {
                case RESERVE -> reserveSha = reloaded;
                case RELEASE -> releaseSha = reloaded;
                case CONSUME -> consumeSha = reloaded;
            }
            return (List<Long>) commands.eval(script, ScriptOutputType.MULTI, keys, args);
        }
    }

    private static String balanceKey(final long accountId, final String asset) {
        return "bal:" + accountId + ":" + asset;
    }

    private static String holdKey(final long orderId) {
        return "hold:" + orderId;
    }

    static String loadClasspathResource(final String path) {
        try (InputStream in = RedisBalanceHoldStore.class.getResourceAsStream(path)) {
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
