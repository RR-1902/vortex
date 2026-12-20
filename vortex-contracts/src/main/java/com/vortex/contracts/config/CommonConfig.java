package com.vortex.contracts.config;

import com.vortex.contracts.SymbolCatalog;
import com.vortex.contracts.TopicNames;

import java.util.regex.Pattern;

/**
 * The configuration <em>every</em> service reads, parsed and validated in one place so two services can never
 * read the same variable differently: the Kafka bootstrap servers, the symbol catalog, the topic suffix, and
 * the small typed helpers (a port, a positive number). It lives in the contracts module because every service
 * depends on that and on nothing else in common.
 *
 * <p>Every failure is an {@link IllegalStateException} whose message names the variable; a service lets it end
 * the process before anything connects to Kafka, Redis or PostgreSQL.
 */
public final class CommonConfig {
    public static final String KAFKA = "VORTEX_KAFKA_BOOTSTRAP";
    public static final String SYMBOLS = "VORTEX_SYMBOLS";
    public static final String TOPIC_SUFFIX = "VORTEX_TOPIC_SUFFIX";

    private static final Pattern TOPIC_SUFFIX_FORMAT = Pattern.compile("[A-Za-z0-9._-]{1,64}");

    private CommonConfig() {
    }

    public static String kafkaBootstrap(final Env env) {
        return env.get(KAFKA, "localhost:9092");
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
}
