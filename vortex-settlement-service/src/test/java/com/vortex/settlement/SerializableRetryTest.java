package com.vortex.settlement;

import org.junit.jupiter.api.Test;

import java.sql.SQLException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class SerializableRetryTest {

    @Test
    void retriesOnSerializationFailureAndDeadlockUntilSuccess() throws SQLException {
        final AtomicInteger calls = new AtomicInteger();
        final AtomicInteger sleeps = new AtomicInteger();

        final String result = SerializableRetry.runWithRetry(4, 10L, ms -> sleeps.incrementAndGet(), () -> {
            final int n = calls.incrementAndGet();
            if (n == 1) {
                throw new SQLException("could not serialize access", "40001");
            }
            if (n == 2) {
                throw new SQLException("deadlock detected", "40P01");
            }
            return "COMMITTED";
        });

        assertEquals("COMMITTED", result);
        assertEquals(3, calls.get());
        assertEquals(2, sleeps.get());
    }

    @Test
    void failsFastOnNonRetryableSqlError() {
        final AtomicInteger calls = new AtomicInteger();
        final SQLException thrown = assertThrows(SQLException.class, () ->
                SerializableRetry.runWithRetry(5, 10L, ms -> {}, () -> {
                    calls.incrementAndGet();
                    throw new SQLException("check constraint violated", "23514");
                }));

        assertEquals("23514", thrown.getSQLState());
        assertEquals(1, calls.get());
    }

    @Test
    void exhaustsAfterMaxAttemptsOnPersistentConflict() {
        final AtomicInteger calls = new AtomicInteger();
        assertThrows(SQLException.class, () ->
                SerializableRetry.runWithRetry(3, 5L, ms -> {}, () -> {
                    calls.incrementAndGet();
                    throw new SQLException("persistent conflict", "40001");
                }));

        assertEquals(3, calls.get());
    }
}
