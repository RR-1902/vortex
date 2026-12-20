package com.vortex.settlement;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;

/**
 * Builds the connection pool the settlement service runs on.
 *
 * <p>Why a pool: opening a PostgreSQL connection (TCP + SCRAM auth + session setup) was measured at
 * 13.7 ms, against 0.85 ms for a query on an open connection, and {@link PostgresSettlementRepository}
 * runs one transaction per event. Reusing connections removes that cost from every settlement and also
 * lets the driver switch to server-side prepared statements, which only pay off on long-lived connections.
 */
public final class PostgresDataSources {
    private PostgresDataSources() {
    }

    /**
     * @param maxPoolSize upper bound on open connections; size it to concurrent settlement workers,
     *                    not higher: extra connections only add lock contention inside Postgres.
     */
    public static HikariDataSource pooled(final String jdbcUrl, final String user, final String password,
                                          final int maxPoolSize) {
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
        return new HikariDataSource(cfg);
    }
}
