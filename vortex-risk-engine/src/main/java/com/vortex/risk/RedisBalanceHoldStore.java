package com.vortex.risk;

import com.vortex.contracts.AmountLimits;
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
 * {@code release_balance}, {@code apply_trade}, {@code credit_once}) via {@code EVALSHA} with automatic
 * {@code EVAL} fallback.
 *
 * <p>Keys: {@code bal:<accountId>:<asset>} (balance), {@code hold:<orderId>} (live hold),
 * {@code ordseen:<orderId>} (what the id was first used for; expires after the tombstone TTL),
 * {@code credited:<eventId>} (permanent at-most-once marker of a deposit) and the hash
 * {@code risk:last-trade} (per symbol id, the highest trade id applied; permanent).
 *
 * <p>Amounts cross the wire as decimal strings in both directions. The scripts never compare two amounts as
 * Lua numbers (doubles, exact only to 2^53) and never return one as a number; everything this class hands back
 * is parsed from a string with {@link Long#parseLong}, so it is exact over the whole {@code long} range.
 */
public final class RedisBalanceHoldStore implements BalanceHoldStore, AutoCloseable {
    /** Default life of an {@code ordseen:<orderId>} tombstone. */
    public static final Duration DEFAULT_ORDER_SEEN_TTL = Duration.ofDays(7);
    /** Hash of per-symbol high-water marks: field = symbol id, value = last applied trade id (19 digits). */
    public static final String LAST_TRADE_KEY = "risk:last-trade";
    /** Hash of the fingerprint of each symbol's last applied trade (field = symbol id; see {@link BalanceHoldStore#tradeFingerprint}). */
    public static final String LAST_TRADE_HASH_KEY = "risk:last-trade-hash";

    private static final String MAX_BALANCE = String.valueOf(AmountLimits.MAX_ACCOUNT_BALANCE);

    /**
     * The most events {@link #applyInOrder} puts into one script call. A call runs inside Redis without
     * interruption (about 40 commands per trade), so it is bounded to keep other clients' wait short.
     */
    public static final int MAX_EVENTS_PER_CALL = 500;

    private enum Script {
        RESERVE(loadClasspathResource("/redis/reserve_balance.lua")),
        RELEASE(loadClasspathResource("/redis/release_balance.lua")),
        APPLY_TRADE(loadClasspathResource("/redis/apply_trade.lua")),
        CREDIT_ONCE(loadClasspathResource("/redis/credit_once.lua")),
        /** apply_batch.lua with the trade and release scripts, unchanged, as its functions. */
        APPLY_BATCH(LuaScripts.withFunctions(loadClasspathResource("/redis/apply_batch.lua"),
                LuaScripts.function("apply_trade", "/redis/apply_trade.lua"),
                LuaScripts.function("release_balance", "/redis/release_balance.lua")));

        private final String source;

        Script(final String source) {
            this.source = source;
        }
    }

    private final RedisClient client;
    private final StatefulRedisConnection<String, String> connection;
    private final RedisCommands<String, String> commands;
    private final String[] shas = new String[Script.values().length];
    private final long orderSeenTtlSeconds;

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
        this(redisUri, orderSeenTtl, RedisConnectionSettings.BACKGROUND);
    }

    /**
     * @param settings how long a command may take and what happens while disconnected. A timed-out command may
     *                 have run: every script here is safe to repeat for the same order id, trade id or event id
     *                 (see {@link RedisConnectionSettings})
     */
    public RedisBalanceHoldStore(final String redisUri, final Duration orderSeenTtl,
                                 final RedisConnectionSettings settings) {
        if (orderSeenTtl == null || orderSeenTtl.toSeconds() <= 0L) {
            throw new IllegalArgumentException("orderSeenTtl must be at least one second");
        }
        this.orderSeenTtlSeconds = orderSeenTtl.toSeconds();
        this.client = settings.newClient(redisUri);
        try {
            this.connection = client.connect();
            this.commands = connection.sync();
            for (final Script script : Script.values()) {
                shas[script.ordinal()] = commands.scriptLoad(script.source);
            }
        } catch (final RuntimeException e) {
            // A failed start is retried by the caller (Startup.connect): do not leak a client's threads per attempt.
            client.shutdown();
            throw e;
        }
    }

    public RedisBalanceHoldStore(final String redisUri, final RedisConnectionSettings settings) {
        this(redisUri, DEFAULT_ORDER_SEEN_TTL, settings);
    }

    @Override
    public boolean creditAvailableOnce(final String eventId, final long accountId, final String asset,
                                       final long amount) {
        if (amount <= 0L) {
            throw new IllegalArgumentException("credit amount must be positive: " + amount);
        }
        final String[] keys = {"credited:" + eventId, balanceKey(accountId, asset)};
        final String[] args = {String.valueOf(amount), MAX_BALANCE};
        final List<Object> res = eval(Script.CREDIT_ONCE, keys, args);
        final long status = asLong(res.get(0));
        if (status == -2L) {
            throw new BalanceLimitExceededException("crediting " + amount + " " + asset + " to account " + accountId
                    + " (event " + eventId + ") would take its balance above " + MAX_BALANCE
                    + "; available is " + res.get(1) + ". Nothing was credited.");
        }
        if (status < 0L) {
            throw new IllegalStateException("credit_once.lua refused amount " + amount);
        }
        return status == 1L;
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
        final List<Object> res = eval(Script.RESERVE, keys, args);
        return reserveResult(res.get(0), res.get(1), res.get(2));
    }

    /**
     * {@code reserve_balance.lua}'s reply {@code {status, available, locked}} as a {@link ReserveResult}; also for
     * a script that runs {@code reserve_balance.lua} as one of its functions (the gateway's admission, ADR 0020).
     */
    public static ReserveResult reserveResult(final Object statusReply, final Object availableReply,
                                              final Object lockedReply) {
        final int code = (int) asLong(statusReply);
        final ReserveStatus status = switch (code) {
            case 1 -> ReserveStatus.RESERVED;
            case 2 -> ReserveStatus.DUPLICATE_IDEMPOTENT;
            case 3 -> ReserveStatus.ORDER_ID_CONFLICT;
            case 4 -> ReserveStatus.ALREADY_PROCESSED;
            case 0 -> ReserveStatus.INSUFFICIENT_FUNDS;
            case -1 -> ReserveStatus.INVALID_AMOUNT;
            default -> throw new IllegalStateException("reserve_balance.lua returned unknown status " + code);
        };
        return new ReserveResult(status, asLong(availableReply), asLong(lockedReply));
    }

    /** How long an {@code ordseen:<orderId>} tombstone lives: a script that reserves for this store must use it too. */
    public Duration orderSeenTtl() {
        return Duration.ofSeconds(orderSeenTtlSeconds);
    }

    @Override
    public ReleaseResult release(final long orderId, final long amount) {
        if (amount < 0L) {
            return new ReleaseResult(false, 0L, 0L, 0L);
        }
        final Map<String, String> hold = commands.hgetall(holdKey(orderId));
        if (hold.isEmpty()) {
            return new ReleaseResult(false, 0L, 0L, 0L);
        }
        final String balKey = balanceKey(Long.parseLong(hold.get("accountId")), hold.get("asset"));
        final String[] keys = {balKey, holdKey(orderId)};
        final String[] args = {String.valueOf(amount)};
        final List<Object> res = eval(Script.RELEASE, keys, args);
        final long status = asLong(res.get(0));
        if (status == -2L) {
            throw inconsistentHold(orderId, balKey, res.get(1), res.get(2), res.get(3));
        }
        if (status < 0L) {
            throw new IllegalStateException("release_balance.lua refused amount " + amount);
        }
        return new ReleaseResult(asLong(res.get(0)) == 1L, asLong(res.get(1)), asLong(res.get(2)),
                asLong(res.get(3)));
    }

    private static RiskStoreInconsistentException inconsistentHold(final long orderId, final String balKey,
                                                                   final Object held, final Object available,
                                                                   final Object locked) {
        return new RiskStoreInconsistentException("RISK STORE INCONSISTENT: hold:" + orderId + " holds " + held
                + " but " + balKey + " has only " + locked + " locked (available " + available
                + "). Nothing was released.");
    }

    @Override
    public TradeResult applyTrade(final int symbolId, final long tradeId, final long buyOrderId, final long sellOrderId,
                              final long buyerAccountId, final long sellerAccountId, final String quoteAsset,
                              final String baseAsset, final long notional, final long qty) {
        if (tradeId <= 0L || notional <= 0L || qty <= 0L) {
            throw new IllegalArgumentException("trade id, notional and quantity must be positive");
        }
        final String[][] ka = tradeKeysAndArgs(symbolId, tradeId, buyOrderId, sellOrderId, buyerAccountId,
                sellerAccountId, quoteAsset, baseAsset, notional, qty);
        final List<Object> res = eval(Script.APPLY_TRADE, ka[0], ka[1]);
        return tradeResult(asLong(res.get(0)), String.valueOf(res.get(3)));
    }

    /** apply_trade.lua's KEYS and ARGV for one trade. */
    static String[][] tradeKeysAndArgs(final int symbolId, final long tradeId, final long buyOrderId,
                                               final long sellOrderId, final long buyerAccountId,
                                               final long sellerAccountId, final String quoteAsset,
                                               final String baseAsset, final long notional, final long qty) {
        final String[] keys = {
                LAST_TRADE_KEY,
                holdKey(buyOrderId), holdKey(sellOrderId),
                balanceKey(buyerAccountId, quoteAsset), balanceKey(sellerAccountId, baseAsset),
                balanceKey(sellerAccountId, quoteAsset), balanceKey(buyerAccountId, baseAsset), LAST_TRADE_HASH_KEY};
        final String[] args = {String.valueOf(notional), String.valueOf(qty), String.valueOf(symbolId),
                paddedTradeId(tradeId), paddedTradeId(tradeId - 1L), MAX_BALANCE,
                BalanceHoldStore.tradeFingerprint(tradeId, buyOrderId, sellOrderId, buyerAccountId, sellerAccountId,
                        notional, qty)};
        return new String[][]{keys, args};
    }

    /** apply_trade.lua's status code and the symbol's mark ("" if none) as a {@link TradeResult}. */
    private static TradeResult tradeResult(final long code, final String mark) {
        final long lastApplied = mark.isEmpty() ? 0L : Long.parseLong(mark);
        final TradeStatus status = switch ((int) code) {
            case 1 -> TradeStatus.APPLIED;
            case 0 -> TradeStatus.ALREADY_APPLIED;
            case 2 -> TradeStatus.GAP;
            case 3 -> TradeStatus.BALANCE_LIMIT_EXCEEDED;
            case 4 -> TradeStatus.MISMATCH;
            case 5 -> TradeStatus.INCONSISTENT;
            default -> throw new IllegalStateException("apply_trade.lua returned unknown status " + code);
        };
        return new TradeResult(status, lastApplied);
    }

    /**
     * The whole list in one script call per {@link #MAX_EVENTS_PER_CALL} events ({@code apply_batch.lua}), so one
     * fsync instead of one per event under {@code appendfsync always}. Each event is decided by the unchanged
     * {@code apply_trade.lua} or {@code release_balance.lua}, run as a function of the batch script; the list
     * stops at the first refusal exactly as {@link BalanceHoldStore#applyOneByOne} does, and a later call is
     * not made once one call stopped early.
     */
    @Override
    public List<SyncOutcome> applyInOrder(final List<? extends SyncEvent> events) {
        final List<SyncOutcome> out = new java.util.ArrayList<>(events.size());
        for (int from = 0; from < events.size(); from += MAX_EVENTS_PER_CALL) {
            final List<? extends SyncEvent> chunk = events.subList(from, Math.min(events.size(), from + MAX_EVENTS_PER_CALL));
            final int before = out.size();
            applyChunk(chunk, out);
            if (out.size() - before < chunk.size() || !out.get(out.size() - 1).passed()) {
                break;
            }
        }
        return out;
    }

    private void applyChunk(final List<? extends SyncEvent> chunk, final List<SyncOutcome> out) {
        final List<String> keys = new java.util.ArrayList<>(chunk.size() * 8);
        final List<String> args = new java.util.ArrayList<>(chunk.size() * 8 + 1);
        args.add(String.valueOf(chunk.size()));
        for (final SyncEvent event : chunk) {
            switch (event) {
                case SyncEvent.Trade t -> {
                    args.add("T");
                    final String[][] ka = tradeKeysAndArgs(t.symbolId(), t.tradeId(), t.buyOrderId(), t.sellOrderId(),
                            t.buyerAccountId(), t.sellerAccountId(), t.quoteAsset(), t.baseAsset(), t.notional(),
                            t.qty());
                    keys.addAll(List.of(ka[0]));
                    args.addAll(List.of(ka[1]));
                }
                case SyncEvent.Release r -> {
                    args.add("R");
                    args.add("0");
                    keys.add(holdKey(r.orderId()));
                }
            }
        }
        final List<Object> res = eval(Script.APPLY_BATCH, keys.toArray(String[]::new), args.toArray(String[]::new));
        if (res.size() % 2 != 0 || res.size() / 2 > chunk.size()) {
            throw new IllegalStateException("apply_batch.lua returned " + res.size() + " values for " + chunk.size()
                    + " events");
        }
        for (int i = 0; i < res.size() / 2; i++) {
            final SyncEvent event = chunk.get(i);
            final long code = asLong(res.get(2 * i));
            final String detail = String.valueOf(res.get(2 * i + 1));
            final SyncOutcome outcome;
            if (code == 100L) {
                outcome = new SyncOutcome(null, null, new IllegalStateException(
                        "the risk store refused " + event + " before writing it: " + detail));
            } else if (event instanceof SyncEvent.Trade) {
                outcome = new SyncOutcome(tradeResult(code, detail), null, null);
            } else if (code == -2L) {
                final String[] amounts = detail.split("\\|", 4);
                outcome = new SyncOutcome(null, null, inconsistentHold(((SyncEvent.Release) event).orderId(),
                        amounts[3], amounts[0], amounts[1], amounts[2]));
            } else if (code == 1L) {
                final String[] amounts = detail.split("\\|", -1);
                outcome = new SyncOutcome(null, new ReleaseResult(true, Long.parseLong(amounts[0]),
                        Long.parseLong(amounts[1]), Long.parseLong(amounts[2])), null);
            } else if (code == 0L) {
                outcome = new SyncOutcome(null, new ReleaseResult(false, 0L, 0L, 0L), null);
            } else {
                throw new IllegalStateException("apply_batch.lua returned unknown release status " + code);
            }
            out.add(outcome);
            if (!outcome.passed() && i != res.size() / 2 - 1) {
                throw new IllegalStateException("apply_batch.lua went on after refusing event " + i);
            }
        }
        if (res.size() / 2 < chunk.size() && (out.isEmpty() || out.get(out.size() - 1).passed())) {
            throw new IllegalStateException("apply_batch.lua stopped after " + res.size() / 2 + " of " + chunk.size()
                    + " events without a refusal");
        }
    }

    /**
     * A positive trade id as exactly 19 digits. {@code apply_trade.lua} compares ids digit by digit, which is
     * exact for every {@code long}; as Lua numbers they would be exact only below 2^53, i.e. for symbol ids
     * below 8192 (ids are {@code (symbolId << 40) | n}).
     */
    static String paddedTradeId(final long tradeId) {
        final String digits = Long.toString(tradeId);
        return "0".repeat(19 - digits.length()) + digits;
    }

    /**
     * True if Redis answers {@code PING} within {@code timeout}, whatever this client's command timeout is: for a
     * {@code /ready} that must answer quickly.
     */
    public boolean ping(final Duration timeout) {
        try {
            return "PONG".equals(connection.async().ping().get(timeout.toMillis(), java.util.concurrent.TimeUnit.MILLISECONDS));
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        } catch (final Exception e) {
            return false;
        }
    }

    /** Status codes arrive as Redis integers, amounts as decimal strings; both become an exact {@code long}. */
    private static long asLong(final Object reply) {
        return reply instanceof Long l ? l : Long.parseLong(String.valueOf(reply));
    }

    private List<Object> eval(final Script script, final String[] keys, final String[] args) {
        try {
            return commands.evalsha(shas[script.ordinal()], ScriptOutputType.MULTI, keys, args);
        } catch (final RedisNoScriptException e) {
            // Redis restarted or SCRIPT FLUSH ran: reload the script and run it once with plain EVAL.
            shas[script.ordinal()] = commands.scriptLoad(script.source);
            return commands.eval(script.source, ScriptOutputType.MULTI, keys, args);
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
