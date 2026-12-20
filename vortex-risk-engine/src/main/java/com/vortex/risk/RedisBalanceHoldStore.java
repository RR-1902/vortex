package com.vortex.risk;

import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisNoScriptException;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;

/**
 * Production Lettuce adapter executing the {@code redis/*.lua} scripts ({@code reserve_balance},
 * {@code release_balance}, {@code consume_balance}, {@code apply_trade}, {@code credit_once}) via
 * {@code EVALSHA} with automatic {@code EVAL} fallback.
 *
 * <p>Keys: {@code bal:<accountId>:<asset>} (balance), {@code hold:<orderId>} (live hold),
 * {@code ordseen:<orderId>} (what the id was first used for; expires after the tombstone TTL),
 * {@code applied:<eventId>} / {@code credited:<eventId>} (at-most-once markers).
 */
public final class RedisBalanceHoldStore implements BalanceHoldStore, AutoCloseable {
    private final RedisClient client;
    private final StatefulRedisConnection<String, String> connection;
    private final RedisCommands<String, String> commands;
    private final String reserveScript;
    private final String releaseScript;
    private final String consumeScript;
    private final String applyTradeScript;
    private volatile String reserveSha;
    private volatile String releaseSha;
    private volatile String consumeSha;
    private final String creditOnceScript;
    private volatile String applyTradeSha;
    private volatile String creditOnceSha;
    private final long orderSeenTtlSeconds;
    /** Default life of an {@code ordseen:<orderId>} tombstone. */
    public static final Duration DEFAULT_ORDER_SEEN_TTL = Duration.ofDays(7);
    /** How long an applied-trade / credited marker is kept; replays older than this are no longer deduplicated. */
    private static final long APPLIED_MARKER_TTL_SECONDS = 7L * 24 * 3600;

    private enum Script { RESERVE, RELEASE, CONSUME, APPLY_TRADE, CREDIT_ONCE }

    public RedisBalanceHoldStore(final String redisUri) {
        this(redisUri, DEFAULT_ORDER_SEEN_TTL);
    }

    /**
     * @param orderSeenTtl how long an order id stays bound to its first reservation after the hold is gone.
     *                     Within it, a repeat of the same reservation reports {@code ALREADY_PROCESSED} instead
     *                     of reserving again. It must comfortably exceed the gateway's intent TTL (the longest
     *                     time a request can still be resumed), or a late resume could reserve a second time.
     */
    public RedisBalanceHoldStore(final String redisUri, final Duration orderSeenTtl) {
        if (orderSeenTtl == null || orderSeenTtl.toSeconds() <= 0L) {
            throw new IllegalArgumentException("orderSeenTtl must be at least one second");
        }
        this.orderSeenTtlSeconds = orderSeenTtl.toSeconds();
        this.client = RedisClient.create(redisUri);
        this.connection = client.connect();
        this.commands = connection.sync();
        this.reserveScript = loadClasspathResource("/redis/reserve_balance.lua");
        this.releaseScript = loadClasspathResource("/redis/release_balance.lua");
        this.reserveSha = commands.scriptLoad(reserveScript);
        this.releaseSha = commands.scriptLoad(releaseScript);
        this.consumeScript = loadClasspathResource("/redis/consume_balance.lua");
        this.consumeSha = commands.scriptLoad(consumeScript);
        this.applyTradeScript = loadClasspathResource("/redis/apply_trade.lua");
        this.applyTradeSha = commands.scriptLoad(applyTradeScript);
        this.creditOnceScript = loadClasspathResource("/redis/credit_once.lua");
        this.creditOnceSha = commands.scriptLoad(creditOnceScript);
    }

    @Override
    public void creditAvailable(final long accountId, final String asset, final long amount) {
        if (amount <= 0L) {
            throw new IllegalArgumentException("credit amount must be positive: " + amount);
        }
        commands.hincrby(balanceKey(accountId, asset), "available", amount);
    }

    @Override
    public boolean creditAvailableOnce(final String eventId, final long accountId, final String asset,
                                       final long amount) {
        if (amount <= 0L) {
            throw new IllegalArgumentException("credit amount must be positive: " + amount);
        }
        final String[] keys = {"credited:" + eventId, balanceKey(accountId, asset)};
        final String[] args = {String.valueOf(amount), String.valueOf(APPLIED_MARKER_TTL_SECONDS)};
        return evalShaWithFallback(Script.CREDIT_ONCE, keys, args).get(0) == 1L;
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
        final String[] keys = {balanceKey(accountId, asset), holdKey(orderId), "ordseen:" + orderId};
        final String[] args = {String.valueOf(amount), asset, String.valueOf(accountId), "0",
                String.valueOf(orderSeenTtlSeconds)};
        final List<Long> res = evalShaWithFallback(Script.RESERVE, keys, args);
        final int code = res.get(0).intValue();
        final ReserveStatus status = switch (code) {
            case 1 -> ReserveStatus.RESERVED;
            case 2 -> ReserveStatus.DUPLICATE_IDEMPOTENT;
            case 3 -> ReserveStatus.ORDER_ID_CONFLICT;
            case 4 -> ReserveStatus.ALREADY_PROCESSED;
            case 0 -> ReserveStatus.INSUFFICIENT_FUNDS;
            case -1 -> ReserveStatus.INVALID_AMOUNT;
            default -> throw new IllegalStateException("reserve_balance.lua returned unknown status " + code);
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

    @Override
    public boolean applyTrade(final String eventId, final long buyOrderId, final long sellOrderId,
                              final long buyerAccountId, final long sellerAccountId, final String quoteAsset,
                              final String baseAsset, final long notional, final long qty) {
        final String[] keys = {
                "applied:" + eventId,
                holdKey(buyOrderId), holdKey(sellOrderId),
                balanceKey(buyerAccountId, quoteAsset), balanceKey(sellerAccountId, baseAsset),
                balanceKey(sellerAccountId, quoteAsset), balanceKey(buyerAccountId, baseAsset)};
        final String[] args = {String.valueOf(notional), String.valueOf(qty), String.valueOf(APPLIED_MARKER_TTL_SECONDS)};
        return evalShaWithFallback(Script.APPLY_TRADE, keys, args).get(0) == 1L;
    }

    @SuppressWarnings("unchecked")
    private List<Long> evalShaWithFallback(final Script which, final String[] keys, final String[] args) {
        final String sha = switch (which) {
            case RESERVE -> reserveSha;
            case RELEASE -> releaseSha;
            case CONSUME -> consumeSha;
            case APPLY_TRADE -> applyTradeSha;
            case CREDIT_ONCE -> creditOnceSha;
        };
        try {
            return (List<Long>) commands.evalsha(sha, ScriptOutputType.MULTI, keys, args);
        } catch (final RedisNoScriptException e) {
            // Redis restarted or SCRIPT FLUSH ran: reload the script and run it once with plain EVAL.
            final String script = switch (which) {
                case RESERVE -> reserveScript;
                case RELEASE -> releaseScript;
                case CONSUME -> consumeScript;
                case APPLY_TRADE -> applyTradeScript;
                case CREDIT_ONCE -> creditOnceScript;
            };
            final String reloaded = commands.scriptLoad(script);
            switch (which) {
                case RESERVE -> reserveSha = reloaded;
                case RELEASE -> releaseSha = reloaded;
                case CONSUME -> consumeSha = reloaded;
                case APPLY_TRADE -> applyTradeSha = reloaded;
                case CREDIT_ONCE -> creditOnceSha = reloaded;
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
