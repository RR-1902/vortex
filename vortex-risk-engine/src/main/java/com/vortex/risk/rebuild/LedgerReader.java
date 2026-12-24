package com.vortex.risk.rebuild;

import java.math.BigDecimal;
import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Reads {@link LedgerState} from the settlement service's PostgreSQL schema ({@code schema.sql}): six queries
 * in one read-only {@code REPEATABLE READ} transaction, so every figure is from the same instant of the ledger
 * even if something wrote to it meanwhile (nothing should: the rebuild runs with settlement stopped).
 *
 * <p>Plain JDBC over {@code java.sql}; the caller brings the connection (and the driver).
 */
public final class LedgerReader {
    /**
     * What to read. {@code accounts == null}: every account (a real rebuild). A set: only those accounts and their
     * holds (a test that rebuilds its own accounts in a shared database). {@code symbolIds}: the configured
     * symbols, whose trade marks are rebuilt. {@code depositEventPrefix == null}: every applied deposit;
     * otherwise only event ids starting with it.
     */
    public record Scope(Set<Long> accounts, Set<Integer> symbolIds, String depositEventPrefix) {
        public Scope {
            accounts = accounts == null ? null : Set.copyOf(accounts);
            symbolIds = Set.copyOf(symbolIds);
        }

        public static Scope everything(final Set<Integer> symbolIds) {
            return new Scope(null, symbolIds, null);
        }
    }

    private static final String ACCOUNTS_SQL =
            "SELECT account_id, asset, available, locked FROM accounts%s ORDER BY account_id, asset";
    /**
     * Open holds and what their orders' trades spent: {@code price x quantity} where the order bought,
     * {@code quantity} where it sold. Two aggregates over {@code trades} restricted to the open orders, not a
     * correlated subquery per hold ({@code trades} has no index on the order columns).
     */
    private static final String OPEN_HOLDS_SQL = "WITH live AS (SELECT order_id, account_id, asset, remaining, "
            + "created_at FROM order_holds WHERE remaining > 0%s), "
            + "bought AS (SELECT t.buy_order_id AS order_id, SUM(t.price * t.quantity) AS spent FROM trades t "
            + "JOIN live l ON l.order_id = t.buy_order_id GROUP BY t.buy_order_id), "
            + "sold AS (SELECT t.sell_order_id AS order_id, SUM(t.quantity) AS spent FROM trades t "
            + "JOIN live l ON l.order_id = t.sell_order_id GROUP BY t.sell_order_id) "
            + "SELECT l.order_id, l.account_id, l.asset, l.remaining, l.created_at, COALESCE(b.spent, 0), "
            + "COALESCE(s.spent, 0) FROM live l LEFT JOIN bought b ON b.order_id = l.order_id "
            + "LEFT JOIN sold s ON s.order_id = l.order_id ORDER BY l.order_id";
    /** Per configured symbol: trades whose id is of the engine's form {@code (symbolId << 40) | n}, and the rest. */
    private static final String TRADES_SQL = "SELECT symbol_id, "
            + "COALESCE(MAX(trade_id) FILTER (WHERE (trade_id >> 40) = symbol_id), 0), "
            + "COUNT(*) FILTER (WHERE (trade_id >> 40) = symbol_id), "
            + "COUNT(*) FILTER (WHERE (trade_id >> 40) <> symbol_id) "
            + "FROM trades WHERE symbol_id = ANY (?) GROUP BY symbol_id";
    /**
     * Applied deposits. The ledger keys them {@code deposit:<eventId>} (ADR 0018, third review M1); a deposit applied
     * before that namespace existed is keyed by its bare event id. Either way the Redis marker is
     * {@code credited:<eventId>}, so the prefix is taken off here.
     */
    private static final String LAST_TRADE_SQL = "SELECT buy_order_id, sell_order_id, buyer_account_id, "
            + "seller_account_id, price, quantity FROM trades WHERE trade_id = ?";
    private static final String DEPOSITS_SQL = "SELECT CASE WHEN starts_with(event_id, 'deposit:') "
            + "THEN substr(event_id, 9) ELSE event_id END AS id FROM processed_events "
            + "WHERE event_type = 'DEPOSIT'%s ORDER BY id";
    /**
     * The highest order id anywhere in the ledger: hold rows, both order columns of trades, and the order ids
     * inside the hold and release event ids ({@code sym-<symbolId>-hold-<orderId>},
     * {@code sym-<symbolId>-release-<orderId>}): a release is recorded even for an order that never got a hold
     * row. As {@code NUMERIC}, so a damaged id cannot overflow the query; the planner checks the range.
     */
    private static final String HIGHEST_IDS_SQL = "SELECT GREATEST("
            + "(SELECT COALESCE(MAX(order_id), 0)::numeric FROM order_holds), "
            + "(SELECT COALESCE(MAX(buy_order_id), 0)::numeric FROM trades), "
            + "(SELECT COALESCE(MAX(sell_order_id), 0)::numeric FROM trades), "
            + "(SELECT COALESCE(MAX(substring(event_id from '-(?:hold|release)-([0-9]{1,19})$')::numeric), 0) "
            + "FROM processed_events WHERE event_id ~ '^sym-[0-9]+-(hold|release)-[0-9]{1,19}$')), "
            + "(SELECT COALESCE(MAX(account_id), 0) FROM accounts WHERE account_id < 9007199254740992)";
    /** The ledger's own drift check (the settlement service's reconciliation runs the same). */
    private static final String DRIFT_SQL = "SELECT a.account_id, a.asset, (a.available + a.locked), "
            + "COALESCE(SUM(l.delta), 0) FROM accounts a LEFT JOIN ledger_entries l "
            + "ON a.account_id = l.account_id AND a.asset = l.asset%s "
            + "GROUP BY a.account_id, a.asset, a.available, a.locked "
            + "HAVING (a.available + a.locked) <> COALESCE(SUM(l.delta), 0) ORDER BY a.account_id, a.asset";

    private LedgerReader() {
    }

    /**
     * Reads the ledger in one read-only, repeatable-read transaction on {@code conn} (which it leaves as it
     * found it, apart from ending that transaction).
     */
    public static LedgerState read(final Connection conn, final Scope scope) throws SQLException {
        final boolean autoCommit = conn.getAutoCommit();
        final int isolation = conn.getTransactionIsolation();
        final boolean readOnly = conn.isReadOnly();
        conn.setAutoCommit(false);
        conn.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
        conn.setReadOnly(true);
        try {
            final LedgerState state = readInTransaction(conn, scope);
            conn.commit();
            return state;
        } catch (final SQLException | RuntimeException e) {
            conn.rollback();
            throw e;
        } finally {
            conn.setReadOnly(readOnly);
            conn.setTransactionIsolation(isolation);
            conn.setAutoCommit(autoCommit);
        }
    }

    private static LedgerState readInTransaction(final Connection conn, final Scope scope) throws SQLException {
        final boolean scoped = scope.accounts() != null;
        final Array accountIds = scoped ? conn.createArrayOf("bigint", scope.accounts().toArray()) : null;

        final List<LedgerState.AccountBalance> accounts = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(String.format(ACCOUNTS_SQL,
                scoped ? " WHERE account_id = ANY (?)" : ""))) {
            if (scoped) {
                ps.setArray(1, accountIds);
            }
            ps.setFetchSize(5_000);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    accounts.add(new LedgerState.AccountBalance(rs.getLong(1), rs.getString(2), rs.getBigDecimal(3),
                            rs.getBigDecimal(4)));
                }
            }
        }

        final List<LedgerState.OpenHold> holds = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(String.format(OPEN_HOLDS_SQL,
                scoped ? " AND account_id = ANY (?)" : ""))) {
            if (scoped) {
                ps.setArray(1, accountIds);
            }
            ps.setFetchSize(5_000);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    final Timestamp created = rs.getTimestamp(5);
                    holds.add(new LedgerState.OpenHold(rs.getLong(1), rs.getLong(2), rs.getString(3),
                            rs.getBigDecimal(4), nonNull(rs.getBigDecimal(6)), nonNull(rs.getBigDecimal(7)),
                            created.toInstant()));
                }
            }
        }

        final Map<Integer, LedgerState.SymbolTrades> symbols = new HashMap<>();
        if (!scope.symbolIds().isEmpty()) {
            try (PreparedStatement ps = conn.prepareStatement(TRADES_SQL)) {
                ps.setArray(1, conn.createArrayOf("integer", scope.symbolIds().toArray()));
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        symbols.put(rs.getInt(1), new LedgerState.SymbolTrades(rs.getInt(1), rs.getLong(2),
                                rs.getLong(3), rs.getLong(4)));
                    }
                }
            }
        }

        // The highest trade's content, so the rebuilt mark carries its fingerprint (risk sync compares a trade
        // delivered under the mark's id with it: a trade id issued twice stops there).
        for (final Map.Entry<Integer, LedgerState.SymbolTrades> e : new HashMap<>(symbols).entrySet()) {
            final LedgerState.SymbolTrades t = e.getValue();
            if (t.highestTradeId() <= 0L) {
                continue;
            }
            try (PreparedStatement ps = conn.prepareStatement(LAST_TRADE_SQL)) {
                ps.setLong(1, t.highestTradeId());
                try (ResultSet rs = ps.executeQuery()) {
                    if (rs.next()) {
                        final long qty = rs.getBigDecimal(6).longValueExact();
                        final long notional = rs.getBigDecimal(5).multiply(rs.getBigDecimal(6)).longValueExact();
                        symbols.put(e.getKey(), new LedgerState.SymbolTrades(t.symbolId(), t.highestTradeId(),
                                t.trades(), t.foreignIds(), com.vortex.risk.BalanceHoldStore.tradeFingerprint(
                                        t.highestTradeId(), rs.getLong(1), rs.getLong(2), rs.getLong(3),
                                        rs.getLong(4), notional, qty)));
                    }
                }
            }
        }

        final List<String> deposits = new ArrayList<>();
        final boolean prefixed = scope.depositEventPrefix() != null;
        try (PreparedStatement ps = conn.prepareStatement(String.format(DEPOSITS_SQL,
                prefixed ? " AND (starts_with(event_id, 'deposit:' || ?) OR starts_with(event_id, ?))" : ""))) {
            if (prefixed) {
                ps.setString(1, scope.depositEventPrefix());
                ps.setString(2, scope.depositEventPrefix());
            }
            ps.setFetchSize(5_000);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    deposits.add(rs.getString(1));
                }
            }
        }

        final long highestOrderId;
        final long highestAccountId;
        try (PreparedStatement ps = conn.prepareStatement(HIGHEST_IDS_SQL); ResultSet rs = ps.executeQuery()) {
            rs.next();
            highestOrderId = rs.getBigDecimal(1).min(BigDecimal.valueOf(Long.MAX_VALUE)).longValueExact();
            highestAccountId = rs.getLong(2);
        }

        final List<String> drift = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(String.format(DRIFT_SQL,
                scoped ? " WHERE a.account_id = ANY (?)" : ""))) {
            if (scoped) {
                ps.setArray(1, accountIds);
            }
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    drift.add("account " + rs.getLong(1) + " " + rs.getString(2) + ": total "
                            + rs.getBigDecimal(3).toPlainString() + ", ledger entries "
                            + rs.getBigDecimal(4).toPlainString());
                }
            }
        }
        return new LedgerState(accounts, holds, symbols, deposits, highestOrderId, highestAccountId, drift);
    }

    private static BigDecimal nonNull(final BigDecimal v) {
        return v == null ? BigDecimal.ZERO : v;
    }
}
