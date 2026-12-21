package com.vortex.app.service;

import com.vortex.settlement.PostgresSettlementRepository;

import javax.sql.DataSource;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

/**
 * Makes sure the ledger tables exist. {@code schema.sql} is written to be re-runnable ({@code IF NOT EXISTS}),
 * and it is applied only when a table is missing, so a normal restart issues no DDL at all.
 */
public final class LedgerSchema {
    static final List<String> TABLES =
            List.of("accounts", "trades", "ledger_entries", "processed_events", "order_holds", "deposits",
                    "consumer_topics");
    /** Serialises concurrent installers (two settlement instances starting at once). Any constant works. */
    private static final long ADVISORY_LOCK_ID = 0x564F52544558L; // "VORTEX"

    private LedgerSchema() {
    }

    /** Returns the tables that were missing (empty when nothing had to be done). */
    public static List<String> ensure(final DataSource ds) throws SQLException {
        try (Connection c = ds.getConnection()) {
            final List<String> missing = missingTables(c);
            if (missing.isEmpty()) {
                return missing;
            }
            c.setAutoCommit(false);
            try (Statement st = c.createStatement()) {
                st.execute("SELECT pg_advisory_xact_lock(" + ADVISORY_LOCK_ID + ")");
                for (final String sql : statements(loadSchema())) {
                    st.execute(sql);
                }
                c.commit();
            } catch (final SQLException e) {
                c.rollback();
                throw e;
            } finally {
                c.setAutoCommit(true);
            }
            return missing;
        }
    }

    static List<String> missingTables(final Connection c) throws SQLException {
        final List<String> missing = new ArrayList<>();
        try (PreparedStatement ps = c.prepareStatement("SELECT to_regclass(?) IS NOT NULL")) {
            for (final String table : TABLES) {
                ps.setString(1, "public." + table);
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    if (!rs.getBoolean(1)) {
                        missing.add(table);
                    }
                }
            }
        }
        return missing;
    }

    /** Splits a script into statements: line comments removed, split on {@code ;}, blanks dropped. */
    static List<String> statements(final String script) {
        final List<String> out = new ArrayList<>();
        for (final String stmt : script.replaceAll("(?m)--.*$", "").split(";")) {
            if (!stmt.isBlank()) {
                out.add(stmt.strip());
            }
        }
        return out;
    }

    static String loadSchema() {
        try (InputStream in = PostgresSettlementRepository.class.getResourceAsStream("/schema.sql")) {
            if (in == null) {
                throw new IllegalStateException("schema.sql is not on the classpath");
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (final IOException e) {
            throw new IllegalStateException("could not read schema.sql", e);
        }
    }
}
