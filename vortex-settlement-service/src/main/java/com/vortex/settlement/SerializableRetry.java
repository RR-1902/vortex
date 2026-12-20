package com.vortex.settlement;

import java.sql.SQLException;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Bounded jittered exponential retry helper for PostgreSQL transactions. Written for {@code SERIALIZABLE};
 * the ledger now runs READ COMMITTED with row locks (ADR 0009), where only a deadlock is expected.
 * Retries strictly on transient serialization failure ({@code SQLState 40001}) and deadlock
 * ({@code SQLState 40P01}); all other SQL errors propagate immediately.
 */
public final class SerializableRetry {
    public static final String SQLSTATE_SERIALIZATION_FAILURE = "40001";
    public static final String SQLSTATE_DEADLOCK_DETECTED = "40P01";

    @FunctionalInterface
    public interface SqlSupplier<T> {
        T execute() throws SQLException;
    }

    @FunctionalInterface
    public interface Sleeper {
        void sleepMillis(long millis) throws InterruptedException;
    }

    private SerializableRetry() {
    }

    public static <T> T runWithRetry(
            final int maxAttempts,
            final long baseBackoffMillis,
            final SqlSupplier<T> action) throws SQLException {
        return runWithRetry(maxAttempts, baseBackoffMillis, Thread::sleep, action);
    }

    public static <T> T runWithRetry(
            final int maxAttempts,
            final long baseBackoffMillis,
            final Sleeper sleeper,
            final SqlSupplier<T> action) throws SQLException {
        if (maxAttempts <= 0) {
            throw new IllegalArgumentException("maxAttempts must be positive: " + maxAttempts);
        }
        int attempt = 0;
        while (true) {
            attempt++;
            try {
                return action.execute();
            } catch (final SQLException e) {
                if (!isRetryable(e) || attempt >= maxAttempts) {
                    throw e;
                }
                final long cap = baseBackoffMillis * (1L << Math.min(attempt - 1, 6));
                final long jittered = cap <= 0L ? 0L : ThreadLocalRandom.current().nextLong(0L, cap + 1L);
                try {
                    sleeper.sleepMillis(jittered);
                } catch (final InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw e;
                }
            }
        }
    }

    public static boolean isRetryable(final SQLException e) {
        final String state = e.getSQLState();
        return SQLSTATE_SERIALIZATION_FAILURE.equals(state)
                || SQLSTATE_DEADLOCK_DETECTED.equals(state);
    }
}
