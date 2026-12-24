package com.vortex.app.service;

import com.vortex.contracts.SymbolCatalog;
import com.vortex.contracts.TopicNames;
import com.vortex.contracts.config.CommonConfig;
import com.vortex.contracts.config.Env;
import com.vortex.risk.RedisConnectionSettings;
import com.vortex.settlement.PostgresDataSources;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * The configuration the service mains in this module read the same way, so two services can never parse the
 * same variable differently. The variables <em>every</em> service shares (Kafka bootstrap, symbols, topic
 * suffix, and the port / positive-number helpers) are parsed by {@link CommonConfig} in the contracts module,
 * which the market-data service uses too; the methods of the same name here only delegate to it. What is
 * specific to the services of this module (Redis, PostgreSQL, secrets, trusted proxies) is parsed here.
 *
 * <p>Every failure is an {@link IllegalStateException} whose message names the variable; mains let it end the
 * process before anything connects to Kafka, Redis or PostgreSQL. A secret's value never appears in a message.
 */
public final class ServiceConfig {
    public static final String KAFKA = CommonConfig.KAFKA;
    public static final String REDIS = "VORTEX_REDIS_URL";
    public static final String REDIS_COMMAND_TIMEOUT = "VORTEX_REDIS_COMMAND_TIMEOUT_MS";
    public static final String REDIS_CONNECT_TIMEOUT = "VORTEX_REDIS_CONNECT_TIMEOUT_MS";
    public static final String SYMBOLS = CommonConfig.SYMBOLS;
    public static final String TOPIC_SUFFIX = CommonConfig.TOPIC_SUFFIX;
    public static final String JWT_SECRET = "VORTEX_JWT_SECRET";
    public static final String ADMIN_TOKEN = "VORTEX_ADMIN_TOKEN";
    public static final String TRUSTED_PROXIES = "VORTEX_TRUSTED_PROXIES";
    /**
     * A secret with fewer distinct characters than this is a pattern ("aaaa...", "abababab..."), not a secret.
     * It is 8 and not higher on purpose: a hex-encoded random secret ({@code openssl rand -hex 32}, which CI
     * uses) has only 16 possible characters, and one of the minimum length (32 hex characters) contains fewer
     * than 12 of them about once in fifty times, fewer than 8 about once in thirty million.
     */
    static final int MIN_DISTINCT_SECRET_BYTES = 8;
    /**
     * Values that are documentation, not secrets: the placeholders of {@code .env.example} and anything that
     * still says "change-me". A deployment started with one of them has a secret that is public.
     */
    private static final List<String> PLACEHOLDER_MARKERS = List.of("change-me", "changeme", "change_me");
    private static final List<String> ENV_EXAMPLE_PLACEHOLDERS = List.of(
            "change-me-at-least-32-bytes-random-secret",
            "change-me-strong-postgres-password",
            "change-me-strong-grafana-password");
    public static final String DB_URL = "VORTEX_DB_URL";
    public static final String DB_USER = "VORTEX_DB_USER";
    public static final String DB_PASSWORD = "VORTEX_DB_PASSWORD";

    private static final Pattern ASSET_FORMAT = Pattern.compile("[A-Za-z0-9]{1,16}");

    /** PostgreSQL connection settings. {@link #toString()} never includes the password. */
    public record Db(String url, String user, String password) {
        @Override
        public String toString() {
            return "Db[url=" + url + ", user=" + user + "]";
        }
    }

    private ServiceConfig() {
    }

    public static String kafkaBootstrap(final Env env) {
        return CommonConfig.kafkaBootstrap(env);
    }

    public static String redisUrl(final Env env) {
        final String url = env.get(REDIS, "redis://127.0.0.1:6379");
        if (!url.startsWith("redis://") && !url.startsWith("rediss://")) {
            throw new IllegalStateException(REDIS + " must start with redis:// or rediss://");
        }
        return url;
    }

    /**
     * The Redis client's timeouts: {@code VORTEX_REDIS_COMMAND_TIMEOUT_MS} and
     * {@code VORTEX_REDIS_CONNECT_TIMEOUT_MS}, each a positive number of milliseconds, defaulting to
     * {@code defaults} (the gateway passes {@link RedisConnectionSettings#REQUEST_PATH}: 2000 / 2000; the
     * consumers {@link RedisConnectionSettings#BACKGROUND}: 60000 / 10000). Whether commands are refused while
     * disconnected is the service's choice, not a setting.
     */
    public static RedisConnectionSettings redisConnection(final Env env, final RedisConnectionSettings defaults) {
        final long command = positiveLong(env, REDIS_COMMAND_TIMEOUT, defaults.commandTimeout().toMillis());
        final long connect = positiveLong(env, REDIS_CONNECT_TIMEOUT, defaults.connectTimeout().toMillis());
        return defaults.withTimeouts(Duration.ofMillis(connect), Duration.ofMillis(command));
    }

    public static SymbolCatalog symbols(final Env env) {
        return CommonConfig.symbols(env);
    }

    public static TopicNames topics(final Env env) {
        return CommonConfig.topics(env);
    }

    /**
     * The HS256 secret as bytes. Refused: fewer than 32 bytes; a placeholder (the value in {@code .env.example},
     * or anything containing "change-me"); fewer than {@value #MIN_DISTINCT_SECRET_BYTES} distinct byte values
     * (a repeated character or a short repeated pattern is long but guessable). The value itself never appears
     * in the error.
     */
    public static byte[] jwtSecret(final Env env) {
        final String value = env.require(JWT_SECRET);
        final byte[] secret = value.getBytes(StandardCharsets.UTF_8);
        if (secret.length < 32) {
            throw new IllegalStateException(JWT_SECRET + " must be at least 32 bytes, got " + secret.length);
        }
        requireNotAPlaceholder(JWT_SECRET, value);
        final long distinct = value.chars().distinct().count();
        if (distinct < MIN_DISTINCT_SECRET_BYTES) {
            throw new IllegalStateException(JWT_SECRET + " has only " + distinct + " distinct characters; it must "
                    + "have at least " + MIN_DISTINCT_SECRET_BYTES + ". Generate it, e.g. openssl rand -base64 48");
        }
        return secret;
    }

    /**
     * The admin token, or {@code null} if the variable is unset (the admin endpoint is then switched off).
     * Refused: fewer than 16 characters, or a placeholder. The value never appears in the error.
     */
    public static String adminToken(final Env env) {
        final String token = env.get(ADMIN_TOKEN, null);
        if (token == null) {
            return null;
        }
        if (token.length() < 16) {
            throw new IllegalStateException(ADMIN_TOKEN + " must be at least 16 characters");
        }
        requireNotAPlaceholder(ADMIN_TOKEN, token);
        return token;
    }

    private static void requireNotAPlaceholder(final String name, final String value) {
        final String lower = value.toLowerCase(Locale.ROOT);
        final boolean placeholder = ENV_EXAMPLE_PLACEHOLDERS.contains(lower)
                || PLACEHOLDER_MARKERS.stream().anyMatch(lower::contains);
        if (placeholder) {
            throw new IllegalStateException(name + " is still a placeholder (the value from .env.example, or one "
                    + "containing \"change-me\"): anyone who has read the repository knows it. Generate a random "
                    + "value, e.g. openssl rand -base64 48");
        }
    }

    /**
     * The proxies whose {@code X-Real-IP} header is believed, as CIDR blocks ({@code VORTEX_TRUSTED_PROXIES},
     * comma-separated, e.g. {@code 172.28.0.10/32,10.0.0.0/8,fd00::/8}; a bare address is a /32 or /128).
     * Unset or blank means none: the header is ignored and the connection's own address is used.
     */
    public static TrustedProxies trustedProxies(final Env env) {
        try {
            return TrustedProxies.parse(env.get(TRUSTED_PROXIES, ""));
        } catch (final IllegalArgumentException e) {
            throw new IllegalStateException(TRUSTED_PROXIES + " is invalid: " + e.getMessage(), e);
        }
    }

    /**
     * The limits on every ledger connection: {@code VORTEX_DB_SOCKET_TIMEOUT_SECONDS} (default 60),
     * {@code VORTEX_DB_STATEMENT_TIMEOUT_MS} (default 30000), {@code VORTEX_DB_LOCK_TIMEOUT_MS} (default 10000).
     * {@code 0} switches one off. See {@link PostgresDataSources.Timeouts} for why they exist.
     */
    public static PostgresDataSources.Timeouts dbTimeouts(final Env env) {
        final long socket = nonNegativeLong(env, "VORTEX_DB_SOCKET_TIMEOUT_SECONDS", 60L);
        final long statement = nonNegativeLong(env, "VORTEX_DB_STATEMENT_TIMEOUT_MS", 30_000L);
        final long lock = nonNegativeLong(env, "VORTEX_DB_LOCK_TIMEOUT_MS", 10_000L);
        try {
            return new PostgresDataSources.Timeouts(Duration.ofSeconds(socket), Duration.ofMillis(statement),
                    Duration.ofMillis(lock));
        } catch (final IllegalArgumentException e) {
            throw new IllegalStateException("VORTEX_DB_SOCKET_TIMEOUT_SECONDS / VORTEX_DB_STATEMENT_TIMEOUT_MS / "
                    + "VORTEX_DB_LOCK_TIMEOUT_MS are inconsistent: " + e.getMessage(), e);
        }
    }

    public static long nonNegativeLong(final Env env, final String name, final long fallback) {
        final long v = env.getLong(name, fallback);
        if (v < 0L) {
            throw new IllegalStateException(name + " must not be negative, got: " + v);
        }
        return v;
    }

    public static Db db(final Env env) {
        final String url = env.get(DB_URL, "jdbc:postgresql://127.0.0.1:5432/vortex");
        if (!url.startsWith("jdbc:postgresql://")) {
            throw new IllegalStateException(DB_URL + " must start with jdbc:postgresql://");
        }
        final String password = env.require(DB_PASSWORD);
        requireNotAPlaceholder(DB_PASSWORD, password);
        return new Db(url, env.get(DB_USER, "vortex"), password);
    }

    /** A TCP port. {@code 0} is accepted only when {@code zeroAllowed} (it then means "off" or "any free port"). */
    public static int port(final Env env, final String name, final int fallback, final boolean zeroAllowed) {
        return CommonConfig.port(env, name, fallback, zeroAllowed);
    }

    public static int positiveInt(final Env env, final String name, final int fallback) {
        return CommonConfig.positiveInt(env, name, fallback);
    }

    public static long positiveLong(final Env env, final String name, final long fallback) {
        return CommonConfig.positiveLong(env, name, fallback);
    }

    /**
     * Parses {@code ASSET:amount,ASSET:amount} (e.g. {@code USD:100000000,BTC:1000}). Every asset must be traded
     * by some symbol in {@code catalog} and every amount must be a positive integer in the asset's fixed-point
     * units. Blank means "no entries".
     */
    public static Map<String, Long> assetAmounts(final Env env, final String name, final SymbolCatalog catalog) {
        final Map<String, Long> out = new LinkedHashMap<>();
        final String spec = env.get(name, "");
        for (final String raw : spec.split(",")) {
            final String entry = raw.trim();
            if (entry.isEmpty()) {
                continue;
            }
            final int colon = entry.indexOf(':');
            if (colon <= 0 || colon == entry.length() - 1) {
                throw new IllegalStateException(name + " entries must be ASSET:amount, got: " + entry);
            }
            final String asset = entry.substring(0, colon).trim();
            if (!ASSET_FORMAT.matcher(asset).matches() || !catalog.assets().contains(asset)) {
                throw new IllegalStateException(name + " names an asset no configured symbol trades: " + asset
                        + " (known: " + catalog.assets() + ")");
            }
            final long amount;
            try {
                amount = Long.parseLong(entry.substring(colon + 1).trim());
            } catch (final NumberFormatException e) {
                throw new IllegalStateException(name + " amount for " + asset + " must be an integer, got: "
                        + entry.substring(colon + 1).trim(), e);
            }
            if (amount <= 0L) {
                throw new IllegalStateException(name + " amount for " + asset + " must be greater than zero");
            }
            if (out.putIfAbsent(asset, amount) != null) {
                throw new IllegalStateException(name + " lists " + asset + " more than once");
            }
        }
        return out;
    }
}
