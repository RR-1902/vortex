package com.vortex.risk;

import java.util.regex.Pattern;

/**
 * Builds one Redis script out of several, without copying any of them: each script is wrapped, byte for byte, as
 * a local function whose two parameters are named {@code KEYS} and {@code ARGV}. Inside the function those names
 * are the function's own arguments, so the wrapped script reads the keys and arguments its caller passes it
 * exactly as it reads Redis' when it runs alone, and its {@code return} statements return to the caller. A
 * {@code return redis.error_reply(...)} becomes a returned table with an {@code err} field, which the caller
 * checks; an error raised by {@code redis.call} still aborts the whole call, as it does for the script alone.
 *
 * <p>This is how a combined script (ADR 0020) stays one decision procedure: the money logic of
 * {@code reserve_balance.lua}, {@code apply_trade.lua} and {@code release_balance.lua} exists once, and the
 * single-event scripts and the combined ones run the same text.
 */
public final class LuaScripts {
    private static final Pattern NAME = Pattern.compile("[a-z_][a-z0-9_]*");

    private LuaScripts() {
    }

    /**
     * A script to be wrapped as the function {@code name}. (A script that used the top-level varargs {@code ...}
     * could not be wrapped like this; none of this project's scripts does.)
     */
    public record Function(String name, String source) {
        public Function {
            if (!NAME.matcher(name).matches()) {
                throw new IllegalArgumentException("not a Lua function name: " + name);
            }
        }
    }

    public static Function function(final String name, final String classpathResource) {
        return new Function(name, RedisBalanceHoldStore.loadClasspathResource(classpathResource));
    }

    /** {@code local function <name>(KEYS, ARGV) <source> end} for each function, then {@code body}. */
    public static String withFunctions(final String body, final Function... functions) {
        final StringBuilder out = new StringBuilder();
        for (final Function f : functions) {
            out.append("local function ").append(f.name()).append("(KEYS, ARGV)\n")
                    .append(f.source());
            if (!f.source().endsWith("\n")) {
                out.append('\n');
            }
            out.append("end\n");
        }
        return out.append(body).toString();
    }
}
