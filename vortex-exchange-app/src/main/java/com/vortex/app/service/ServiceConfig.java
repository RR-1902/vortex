package com.vortex.app.service;

import com.vortex.contracts.SymbolCatalog;
import com.vortex.contracts.TopicNames;
import com.vortex.contracts.config.Env;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * The configuration every service main reads the same way, so two services can never parse the same variable
 * differently. Every failure is an {@link IllegalStateException} whose message names the variable; mains let
 * it end the process before anything connects to Kafka, Redis or PostgreSQL.
 */
public final class ServiceConfig {
    public static final String KAFKA = "VORTEX_KAFKA_BOOTSTRAP";
    public static final String REDIS = "VORTEX_REDIS_URL";
    public static final String SYMBOLS = "VORTEX_SYMBOLS";
    public static final String TOPIC_SUFFIX = "VORTEX_TOPIC_SUFFIX";
    public static final String JWT_SECRET = "VORTEX_JWT_SECRET";
    public static final String DB_URL = "VORTEX_DB_URL";
    public static final String DB_USER = "VORTEX_DB_USER";
    public static final String DB_PASSWORD = "VORTEX_DB_PASSWORD";

    private static final Pattern TOPIC_SUFFIX_FORMAT = Pattern.compile("[A-Za-z0-9._-]{1,64}");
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
        return env.get(KAFKA, "localhost:9092");
    }

    public static String redisUrl(final Env env) {
        final String url = env.get(REDIS, "redis://127.0.0.1:6379");
        if (!url.startsWith("redis://") && !url.startsWith("rediss://")) {
            throw new IllegalStateException(REDIS + " must start with redis:// or rediss://");
        }
        return url;
    }

    public static SymbolCatalog symbols(final Env env) {
        try {
            return SymbolCatalog.parse(env.get(SYMBOLS, SymbolCatalog.DEFAULT_SPEC));
        } catch (final IllegalArgumentException e) {
            throw new IllegalStateException(SYMBOLS + " is invalid: " + e.getMessage(), e);
        }
    }

    public static TopicNames topics(final Env env) {
        final String suffix = env.get(TOPIC_SUFFIX, "");
        if (suffix.isEmpty()) {
            return TopicNames.defaults();
        }
        if (!TOPIC_SUFFIX_FORMAT.matcher(suffix).matches()) {
            throw new IllegalStateException(TOPIC_SUFFIX + " may only contain letters, digits, '.', '_' and '-' "
                    + "(at most 64 characters), got: " + suffix);
        }
        return TopicNames.withSuffix(suffix);
    }

    /** The HS256 secret as bytes. The value itself never appears in the error. */
    public static byte[] jwtSecret(final Env env) {
        final byte[] secret = env.require(JWT_SECRET).getBytes(StandardCharsets.UTF_8);
        if (secret.length < 32) {
            throw new IllegalStateException(JWT_SECRET + " must be at least 32 bytes, got " + secret.length);
        }
        return secret;
    }

    public static Db db(final Env env) {
        final String url = env.get(DB_URL, "jdbc:postgresql://127.0.0.1:5432/vortex");
        if (!url.startsWith("jdbc:postgresql://")) {
            throw new IllegalStateException(DB_URL + " must start with jdbc:postgresql://");
        }
        return new Db(url, env.get(DB_USER, "vortex"), env.require(DB_PASSWORD));
    }

    /** A TCP port. {@code 0} is accepted only when {@code zeroAllowed} (it then means "off" or "any free port"). */
    public static int port(final Env env, final String name, final int fallback, final boolean zeroAllowed) {
        final int port = env.getInt(name, fallback);
        if (port < (zeroAllowed ? 0 : 1) || port > 65_535) {
            throw new IllegalStateException(name + " must be a port between " + (zeroAllowed ? 0 : 1)
                    + " and 65535, got: " + port);
        }
        return port;
    }

    public static int positiveInt(final Env env, final String name, final int fallback) {
        final int v = env.getInt(name, fallback);
        if (v <= 0) {
            throw new IllegalStateException(name + " must be greater than zero, got: " + v);
        }
        return v;
    }

    public static long positiveLong(final Env env, final String name, final long fallback) {
        final long v = env.getLong(name, fallback);
        if (v <= 0L) {
            throw new IllegalStateException(name + " must be greater than zero, got: " + v);
        }
        return v;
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
