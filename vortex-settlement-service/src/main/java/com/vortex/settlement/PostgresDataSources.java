package com.vortex.settlement;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;

import java.time.Duration;

/**
 * Builds the connection pool the settlement service runs on.
 *
 * <p>Why a pool: opening a PostgreSQL connection (TCP + SCRAM auth + session setup) was measured at
 * 13.7 ms, against 0.85 ms for a query on an open connection, and {@link PostgresSettlementRepository}
 * takes a connection per transaction. Reusing connections removes that cost from every settlement and also
 * lets the driver switch to server-side prepared statements, which only pay off on long-lived connections.
 */
public final class PostgresDataSources {
    private PostgresDataSources() {
    }

    /**
     * The three limits that turn "waits for ever" into an error the consumer fail-stops on.
     *
     * <p>Without them a connection that went quiet (a firewall dropped it, the server host froze) blocks the
     * socket read for ever, and a row lock held by somebody else's open transaction (a {@code psql} session
     * that ran {@code SELECT ... FOR UPDATE} or an {@code UPDATE} and went for lunch) blocks the ledger
     * transaction for ever. The settlement consumer then neither fails nor progresses: its lag grows while
     * {@code /health} still says ok. With them, the statement fails, the consumer stops at that event without
     * committing it, the process exits and the supervisor restarts it: visible in the log, in
     * {@code vortex_settlement_failures_total} and in the restart count, and it resolves by itself once the
     * lock is gone.
     *
     * @param socket    how long a read from the server may block ({@code socketTimeout} of the JDBC driver);
     *                  the last line of defence, so keep it above {@code statement}
     * @param statement the server cancels any statement that runs longer ({@code statement_timeout})
     * @param lock      the server gives up waiting for a row or table lock after this ({@code lock_timeout});
     *                  keep it at or below {@code statement}, or the statement timeout fires first and the error
     *                  no longer says it was a lock
     * A zero duration switches that limit off (the previous behaviour).
     */
    public record Timeouts(Duration socket, Duration statement, Duration lock) {
        /** 60 s socket, 30 s statement, 10 s lock. */
        public static final Timeouts DEFAULT =
                new Timeouts(Duration.ofSeconds(60), Duration.ofSeconds(30), Duration.ofSeconds(10));
        /** No limits: every wait is unbounded. Only for showing what the limits prevent. */
        public static final Timeouts NONE = new Timeouts(Duration.ZERO, Duration.ZERO, Duration.ZERO);

        public Timeouts {
            if (socket.isNegative() || statement.isNegative() || lock.isNegative()) {
                throw new IllegalArgumentException("timeouts must not be negative");
            }
            if (!socket.isZero() && socket.toSeconds() < 1L) {
                throw new IllegalArgumentException("the socket timeout is in whole seconds: at least 1 s, or 0 for none");
            }
            if (!statement.isZero() && !lock.isZero() && lock.compareTo(statement) > 0) {
                throw new IllegalArgumentException("the lock timeout (" + lock + ") must not exceed the statement "
                        + "timeout (" + statement + ")");
            }
            if (!socket.isZero() && !statement.isZero() && socket.compareTo(statement) <= 0) {
                throw new IllegalArgumentException("the socket timeout (" + socket + ") must exceed the statement "
                        + "timeout (" + statement + "), or the client hangs up before the server can answer");
            }
        }
    }

    /** {@link #pooled(String, String, String, int, Timeouts)} with {@link Timeouts#DEFAULT}. */
    public static HikariDataSource pooled(final String jdbcUrl, final String user, final String password,
                                          final int maxPoolSize) {
        return pooled(jdbcUrl, user, password, maxPoolSize, Timeouts.DEFAULT);
    }

    /**
     * @param maxPoolSize upper bound on open connections; size it to concurrent settlement workers,
     *                    not higher: extra connections only add lock contention inside Postgres.
     */
    public static HikariDataSource pooled(final String jdbcUrl, final String user, final String password,
                                          final int maxPoolSize, final Timeouts timeouts) {
        return new HikariDataSource(config(jdbcUrl, user, password, maxPoolSize, timeouts));
    }

    /** The pool configuration, separate from opening it so it can be checked without a database. */
    static HikariConfig config(final String jdbcUrl, final String user, final String password,
                               final int maxPoolSize, final Timeouts timeouts) {
        final HikariConfig cfg = new HikariConfig();
        cfg.setPoolName("vortex-settlement");
        cfg.setJdbcUrl(jdbcUrl);
        cfg.setUsername(user);
        cfg.setPassword(password);
        cfg.setMaximumPoolSize(maxPoolSize);
        cfg.setMinimumIdle(maxPoolSize); // fixed-size pool: no connection churn under bursty load
        cfg.setConnectionTimeout(5_000L);  // fail fast instead of queueing forever when the DB is down
        // Set once per connection here; PostgresSettlementRepository relies on it and no longer sets it per
        // transaction (the driver spends a round trip on every setTransactionIsolation call).
        cfg.setTransactionIsolation("TRANSACTION_READ_COMMITTED");
        // Driver properties (they reach every connection the pool opens). socketTimeout is in seconds; the two
        // server-side limits are session settings passed as start-up options, so they cost no round trip.
        if (!timeouts.socket().isZero()) {
            cfg.addDataSourceProperty("socketTimeout", String.valueOf(timeouts.socket().toSeconds()));
        }
        final StringBuilder options = new StringBuilder();
        if (!timeouts.statement().isZero()) {
            options.append("-c statement_timeout=").append(timeouts.statement().toMillis());
        }
        if (!timeouts.lock().isZero()) {
            options.append(options.isEmpty() ? "" : " ").append("-c lock_timeout=").append(timeouts.lock().toMillis());
        }
        if (!options.isEmpty()) {
            cfg.addDataSourceProperty("options", options.toString());
        }
        return cfg;
    }
}
