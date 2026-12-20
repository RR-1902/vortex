package com.vortex.contracts.config;

import java.util.Map;
import java.util.function.Function;

/**
 * Typed access to service configuration from environment variables, with every failure naming the variable.
 * Services read all of their configuration through this class at startup, so a bad value stops the process
 * before it touches Kafka, Redis or PostgreSQL.
 */
public final class Env {
    private final Function<String, String> source;

    private Env(final Function<String, String> source) {
        this.source = source;
    }

    public static Env system() {
        return new Env(System::getenv);
    }

    public static Env of(final Map<String, String> values) {
        return new Env(values::get);
    }

    public String get(final String name, final String fallback) {
        final String v = source.apply(name);
        return v == null || v.isBlank() ? fallback : v.trim();
    }

    public String require(final String name) {
        final String v = source.apply(name);
        if (v == null || v.isBlank()) {
            throw new IllegalStateException("required environment variable is not set: " + name);
        }
        return v.trim();
    }

    public int getInt(final String name, final int fallback) {
        final String v = get(name, null);
        if (v == null) {
            return fallback;
        }
        try {
            return Integer.parseInt(v);
        } catch (final NumberFormatException e) {
            throw new IllegalStateException(name + " must be an integer, got: " + v, e);
        }
    }

    public long getLong(final String name, final long fallback) {
        final String v = get(name, null);
        if (v == null) {
            return fallback;
        }
        try {
            return Long.parseLong(v);
        } catch (final NumberFormatException e) {
            throw new IllegalStateException(name + " must be an integer, got: " + v, e);
        }
    }

    public boolean getBoolean(final String name, final boolean fallback) {
        final String v = get(name, null);
        if (v == null) {
            return fallback;
        }
        if ("true".equalsIgnoreCase(v) || "1".equals(v)) {
            return true;
        }
        if ("false".equalsIgnoreCase(v) || "0".equals(v)) {
            return false;
        }
        throw new IllegalStateException(name + " must be true or false, got: " + v);
    }
}
