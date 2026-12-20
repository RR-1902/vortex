package com.vortex.settlement;

import com.vortex.settlement.PostgresDataSources.Timeouts;
import com.zaxxer.hikari.HikariConfig;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** The pool's timeout settings, without a database (the live test shows them working). */
class PostgresDataSourcesTest {
    private static HikariConfig config(final Timeouts timeouts) {
        return PostgresDataSources.config("jdbc:postgresql://db.invalid:5432/vortex", "u", "p", 4, timeouts);
    }

    @Test
    void theDefaultsBoundTheSocketEveryStatementAndEveryLockWait() {
        final HikariConfig cfg = config(Timeouts.DEFAULT);
        assertEquals("60", cfg.getDataSourceProperties().getProperty("socketTimeout"));
        assertEquals("-c statement_timeout=30000 -c lock_timeout=10000",
                cfg.getDataSourceProperties().getProperty("options"));
    }

    @Test
    void customAndAbsentLimits() {
        final HikariConfig cfg = config(new Timeouts(Duration.ofSeconds(9), Duration.ZERO, Duration.ofMillis(250)));
        assertEquals("9", cfg.getDataSourceProperties().getProperty("socketTimeout"));
        assertEquals("-c lock_timeout=250", cfg.getDataSourceProperties().getProperty("options"));
        final HikariConfig none = config(Timeouts.NONE);
        assertFalse(none.getDataSourceProperties().containsKey("socketTimeout"));
        assertFalse(none.getDataSourceProperties().containsKey("options"));
    }

    @Test
    void limitsThatDefeatEachOtherAreRefused() {
        // the client would hang up before the server could report the statement timeout
        assertThrows(IllegalArgumentException.class,
                () -> new Timeouts(Duration.ofSeconds(5), Duration.ofSeconds(5), Duration.ofSeconds(1)));
        // the statement timeout would fire first and hide that it was a lock
        assertThrows(IllegalArgumentException.class,
                () -> new Timeouts(Duration.ofSeconds(60), Duration.ofSeconds(5), Duration.ofSeconds(6)));
        assertThrows(IllegalArgumentException.class,
                () -> new Timeouts(Duration.ofMillis(500), Duration.ZERO, Duration.ZERO));
        assertThrows(IllegalArgumentException.class,
                () -> new Timeouts(Duration.ofSeconds(-1), Duration.ZERO, Duration.ZERO));
    }
}
