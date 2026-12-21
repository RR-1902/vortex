package com.vortex.risk.rebuild;

import com.vortex.risk.RedisConnectionSettings;
import io.lettuce.core.KeyScanCursor;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisFuture;
import io.lettuce.core.ScanArgs;
import io.lettuce.core.ScanCursor;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.SetArgs;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.async.RedisAsyncCommands;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Writes a {@link RebuildPlan} into Redis, pipelined: a batch is sent in one flush and then awaited, so a batch
 * of a thousand keys costs about one round trip, not a thousand. A batch is not a transaction (a crash in the
 * middle leaves part of it written); the rebuild is idempotent, so the remedy is to run it again with
 * {@code --force}.
 */
public final class RedisRebuildTarget implements RebuildTarget, AutoCloseable {
    /** Raises the counter at KEYS[1] to ARGV[1] if it is lower; never lowers it. Ids stay far below 2^53. */
    static final String RAISE_LUA = "local cur = tonumber(redis.call('GET', KEYS[1]) or '0') "
            + "if cur < tonumber(ARGV[1]) then redis.call('SET', KEYS[1], ARGV[1]) return 1 end return 0";

    private final RedisClient client;
    private final StatefulRedisConnection<String, String> pipelined;
    private final StatefulRedisConnection<String, String> plain;
    private final Duration batchTimeout;

    /**
     * @param batchTimeout how long one batch may take as a whole
     */
    public RedisRebuildTarget(final String redisUri, final Duration batchTimeout) {
        this.batchTimeout = batchTimeout;
        this.client = RedisConnectionSettings.BACKGROUND.newClient(redisUri);
        try {
            this.pipelined = client.connect();
            this.pipelined.setAutoFlushCommands(false);
            this.plain = client.connect();
        } catch (final RuntimeException e) {
            client.shutdown();
            throw e;
        }
    }

    @Override
    public Map<String, String> present(final List<RebuildPlan.Write> writes) {
        final RedisAsyncCommands<String, String> a = pipelined.async();
        final List<RedisFuture<?>> sent = new ArrayList<>(writes.size());
        for (final RebuildPlan.Write w : writes) {
            sent.add(switch (w) {
                case RebuildPlan.HashWrite h -> a.hgetall(h.key());
                case RebuildPlan.StringWrite s -> a.get(s.key());
                case RebuildPlan.HashFieldWrite f -> a.hget(f.key(), f.field());
                case RebuildPlan.FloorWrite f -> a.get(f.key());
            });
        }
        flushAndAwait(sent);
        final Map<String, String> out = new LinkedHashMap<>();
        for (int i = 0; i < writes.size(); i++) {
            final RebuildPlan.Write w = writes.get(i);
            final Object value = result(sent.get(i));
            if (w instanceof RebuildPlan.HashWrite) {
                @SuppressWarnings("unchecked") final Map<String, String> hash = (Map<String, String>) value;
                if (hash != null && !hash.isEmpty()) {
                    out.put(w.id(), new TreeMap<>(hash).toString());
                }
            } else if (value != null) {
                out.put(w.id(), String.valueOf(value));
            }
        }
        return out;
    }

    @Override
    public void apply(final List<RebuildPlan.Write> batch) {
        final RedisAsyncCommands<String, String> a = pipelined.async();
        final List<RedisFuture<?>> sent = new ArrayList<>(batch.size() * 2);
        for (final RebuildPlan.Write w : batch) {
            switch (w) {
                case RebuildPlan.HashWrite h -> {
                    sent.add(a.del(h.key()));
                    sent.add(a.hset(h.key(), h.fields()));
                }
                case RebuildPlan.StringWrite s -> sent.add(s.ttlSeconds() > 0L
                        ? a.set(s.key(), s.value(), SetArgs.Builder.ex(s.ttlSeconds()))
                        : a.set(s.key(), s.value()));
                case RebuildPlan.HashFieldWrite f -> sent.add(a.hset(f.key(), f.field(), f.value()));
                case RebuildPlan.FloorWrite f -> sent.add(a.eval(RAISE_LUA, ScriptOutputType.INTEGER,
                        new String[]{f.key()}, String.valueOf(f.floor())));
            }
        }
        flushAndAwait(sent);
        for (final RedisFuture<?> f : sent) {
            result(f); // surfaces the first error
        }
    }

    @Override
    public long count(final String pattern) {
        long n = 0L;
        ScanCursor cursor = ScanCursor.INITIAL;
        final ScanArgs args = ScanArgs.Builder.matches(pattern).limit(1_000L);
        do {
            final KeyScanCursor<String> page = plain.sync().scan(cursor, args);
            n += page.getKeys().size();
            cursor = page;
        } while (!cursor.isFinished());
        return n;
    }

    @Override
    public List<String> foreignState(final java.util.Set<String> plannedHolds,
                                     final java.util.function.LongPredicate accountInScope, final int limit) {
        final List<String> out = new ArrayList<>();
        final var sync = plain.sync();
        for (final String key : keys("hold:*")) {
            if (out.size() >= limit) {
                return out;
            }
            if (!plannedHolds.contains(key)) {
                final Long account = parseAccount(sync.hget(key, "accountId"));
                if (account == null || accountInScope.test(account)) {
                    out.add(key + " (account " + account + "): a hold the ledger has no open order for");
                }
            }
        }
        for (final String key : keys("idem:*")) {
            if (out.size() >= limit) {
                return out;
            }
            final Long account = accountOfIdempotencyKey(key);
            if (account != null) {
                if (accountInScope.test(account)) {
                    out.add(key + ": an idempotency key (its request may be an intent that would be resumed)");
                }
            } else if ("zset".equals(sync.type(key))) {
                for (final String member : sync.zrange(key, 0, -1)) {
                    final Long a = accountOfIdempotencyKey(member);
                    if (a == null || accountInScope.test(a)) {
                        out.add(key + " lists " + member + ": a pending intent");
                    }
                }
            }
        }
        return out;
    }

    /** {@code idem:<account>:<key>} names its account; any other {@code idem:*} key is an index. */
    static Long accountOfIdempotencyKey(final String key) {
        final String[] parts = key.split(":", 3);
        return parts.length == 3 && "idem".equals(parts[0]) ? parseAccount(parts[1]) : null;
    }

    private static Long parseAccount(final String s) {
        if (s == null || s.isEmpty() || s.length() > 19 || !s.chars().allMatch(Character::isDigit)) {
            return null;
        }
        try {
            return Long.parseLong(s);
        } catch (final NumberFormatException e) {
            return null;
        }
    }

    private List<String> keys(final String pattern) {
        final List<String> out = new ArrayList<>();
        ScanCursor cursor = ScanCursor.INITIAL;
        final ScanArgs args = ScanArgs.Builder.matches(pattern).limit(1_000L);
        do {
            final KeyScanCursor<String> page = plain.sync().scan(cursor, args);
            out.addAll(page.getKeys());
            cursor = page;
        } while (!cursor.isFinished());
        return out;
    }

    private void flushAndAwait(final List<RedisFuture<?>> sent) {
        pipelined.flushCommands();
        final long deadline = System.nanoTime() + batchTimeout.toNanos();
        for (final RedisFuture<?> f : sent) {
            try {
                f.await(Math.max(1L, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("interrupted while writing to Redis", e);
            }
        }
    }

    private static Object result(final RedisFuture<?> f) {
        try {
            return f.get(0L, TimeUnit.NANOSECONDS);
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while writing to Redis", e);
        } catch (final ExecutionException e) {
            throw new IllegalStateException("a Redis command of the rebuild failed: " + e.getCause(), e.getCause());
        } catch (final TimeoutException e) {
            throw new IllegalStateException("a Redis batch of the rebuild did not finish in time", e);
        }
    }

    @Override
    public void close() {
        pipelined.close();
        plain.close();
        client.shutdown();
    }
}
