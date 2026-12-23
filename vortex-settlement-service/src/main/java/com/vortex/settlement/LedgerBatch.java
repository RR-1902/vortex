package com.vortex.settlement;

import com.vortex.contracts.AmountLimits;
import com.vortex.contracts.TradeExecutedMessage;

import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * Settles a list of new engine events in one database transaction (docs/adr/0021).
 *
 * <p>One event at a time costs three round trips and a transaction each, almost all of it waiting. Here the rows
 * every event of the list touches are read and locked once, the events are applied to them in memory in order, and
 * the result is written once: the same {@code trades}, {@code ledger_entries} (one row per leg, in event order),
 * {@code order_holds}, balances and account versions the single-event methods of
 * {@link PostgresSettlementRepository} produce.
 *
 * <p><b>It refuses nothing itself.</b> It checks everything those methods check, and at the first thing that is not
 * the ordinary case it throws {@link NotOrdinaryException}; the caller rolls the transaction back and lets the
 * single-event methods decide. So a mistake here can only make a batch slower, or fail a constraint of the schema:
 * the conditions for writing are the same conditions.
 *
 * <p>Locks are taken in the class's one global order: account rows by {@code (account_id, asset)}, then hold rows by
 * {@code order_id}. Amounts are 64-bit with exact arithmetic; an overflow is an {@link ArithmeticException}, which
 * the caller treats like any other reason to go one by one.
 */
final class LedgerBatch {
    /** A full poll of the settlement consumer. */
    static final int MAX_EVENTS = 500;

    private static final String MARK_AND_FIND_HOLDS_SQL =
            "INSERT INTO processed_events (event_id, event_type) SELECT * FROM unnest(?::varchar[], ?::varchar[]) "
                    + "ON CONFLICT DO NOTHING; "
                    // account and asset of a hold never change, so reading them before locking cannot go stale
                    + "SELECT order_id, account_id, asset FROM order_holds WHERE order_id = ANY (?::bigint[])";
    private static final String ENSURE_AND_LOCK_SQL =
            "INSERT INTO accounts (account_id, asset, available, locked) SELECT k.account_id, k.asset, 0, 0 "
                    + "FROM unnest(?::bigint[], ?::varchar[]) WITH ORDINALITY AS k(account_id, asset, n) ORDER BY k.n "
                    + "ON CONFLICT DO NOTHING; "
                    + "SELECT a.account_id, a.asset, a.available, a.locked FROM accounts a WHERE (a.account_id, a.asset) "
                    + "IN (SELECT * FROM unnest(?::bigint[], ?::varchar[])) "
                    + "ORDER BY a.account_id, a.asset COLLATE \"C\" FOR UPDATE OF a; "
                    + "SELECT order_id, remaining FROM order_holds WHERE order_id = ANY (?::bigint[]) "
                    + "ORDER BY order_id FOR UPDATE";
    private static final String WRITE_SQL =
            "INSERT INTO trades (trade_id, event_id, symbol_id, buy_order_id, sell_order_id, buyer_account_id, "
                    + "seller_account_id, price, quantity, base_asset, quote_asset) SELECT * FROM unnest(?::bigint[], "
                    + "?::varchar[], ?::integer[], ?::bigint[], ?::bigint[], ?::bigint[], ?::bigint[], ?::bigint[], "
                    + "?::bigint[], ?::varchar[], ?::varchar[]); "
                    + "UPDATE accounts a SET available = a.available + d.available, locked = a.locked + d.locked, "
                    + "version = a.version + d.times, updated_at = NOW() FROM unnest(?::bigint[], ?::varchar[], "
                    + "?::bigint[], ?::bigint[], ?::bigint[]) AS d(account_id, asset, available, locked, times) "
                    + "WHERE a.account_id = d.account_id AND a.asset = d.asset; "
                    + "INSERT INTO ledger_entries (trade_id, account_id, asset, bucket, delta, reason) "
                    + "SELECT e.trade_id, e.account_id, e.asset, e.bucket, e.delta, e.reason FROM unnest(?::bigint[], "
                    + "?::bigint[], ?::varchar[], ?::varchar[], ?::bigint[], ?::varchar[]) WITH ORDINALITY "
                    + "AS e(trade_id, account_id, asset, bucket, delta, reason, n) ORDER BY e.n; "
                    + "INSERT INTO order_holds (order_id, account_id, asset, remaining, amount) "
                    + "SELECT * FROM unnest(?::bigint[], ?::bigint[], ?::varchar[], ?::bigint[], ?::bigint[]); "
                    + "UPDATE order_holds h SET remaining = d.remaining FROM unnest(?::bigint[], ?::bigint[]) "
                    + "AS d(order_id, remaining) WHERE h.order_id = d.order_id";

    /** Not an error: these events have to be decided one by one. Carries no stack trace. */
    static final class NotOrdinaryException extends RuntimeException {
        NotOrdinaryException(final String why) {
            super(why, null, false, false);
        }
    }

    /** Shows the server's incarnation to the durability barrier; throws if it changed. */
    @FunctionalInterface
    interface Incarnation {
        void observe(String serverIncarnation) throws SQLException;
    }

    private record Key(long accountId, String asset) implements Comparable<Key> {
        @Override
        public int compareTo(final Key o) {
            final int byAccount = Long.compare(accountId, o.accountId);
            return byAccount != 0 ? byAccount : asset.compareTo(o.asset);
        }
    }

    private static final class Account {
        private long available;
        private long locked;
        private long availableDelta;
        private long lockedDelta;
        private long times; // events that touched this row; each is one version

        void add(final long toAvailable, final long toLocked) {
            available = Math.addExact(available, toAvailable);
            locked = Math.addExact(locked, toLocked);
            availableDelta = Math.addExact(availableDelta, toAvailable);
            lockedDelta = Math.addExact(lockedDelta, toLocked);
        }
    }

    private static final class HoldState {
        private final Key owner;
        private final boolean inDatabase;
        private boolean known; // its remaining amount has been read (or, for a new hold, placed)
        private boolean changed;
        private long amount;
        private long remaining;

        HoldState(final Key owner, final boolean inDatabase) {
            this.owner = owner;
            this.inDatabase = inDatabase;
        }
    }

    private final List<? extends LedgerEvent> events;
    private final TreeMap<Key, Account> accounts = new TreeMap<>();
    private final TreeMap<Long, HoldState> holds = new TreeMap<>();
    private final List<TradeExecutedMessage> trades = new ArrayList<>();
    private final List<LedgerEvent.Trade> tradeEvents = new ArrayList<>();
    // The new ledger_entries rows, column by column.
    private final List<Long> entryTrade = new ArrayList<>();
    private final List<Long> entryAccount = new ArrayList<>();
    private final List<String> entryAsset = new ArrayList<>();
    private final List<String> entryBucket = new ArrayList<>();
    private final List<Long> entryDelta = new ArrayList<>();
    private final List<String> entryReason = new ArrayList<>();

    LedgerBatch(final List<? extends LedgerEvent> events) {
        this.events = events;
    }

    /**
     * @param deferSql    the two statements a deferring repository puts in front of a transaction, or {@code null}
     * @param incarnation given what they report, before anything is applied
     */
    void apply(final Connection conn, final String deferSql, final Incarnation incarnation) throws SQLException {
        markAndFindHolds(conn, deferSql, incarnation);
        findAccounts();
        if (accounts.isEmpty()) {
            return; // only releases of orders that never had a hold: the marks are all there is to write
        }
        lockAndRead(conn);
        for (final LedgerEvent event : events) {
            switch (event) {
                case LedgerEvent.Hold h -> hold(h);
                case LedgerEvent.Trade t -> trade(t);
                case LedgerEvent.Release r -> release(r);
            }
        }
        write(conn);
    }

    private void markAndFindHolds(final Connection conn, final String deferSql, final Incarnation incarnation)
            throws SQLException {
        final List<String> ids = new ArrayList<>(events.size());
        final List<String> types = new ArrayList<>(events.size());
        final TreeSet<Long> orders = new TreeSet<>();
        for (final LedgerEvent event : events) {
            ids.add(event.eventId());
            switch (event) {
                case LedgerEvent.Hold h -> {
                    types.add("ORDER_HOLD");
                    orders.add(h.orderId());
                }
                case LedgerEvent.Trade t -> {
                    types.add("TRADE_EXECUTED");
                    orders.add(t.trade().buyOrderId());
                    orders.add(t.trade().sellOrderId());
                }
                case LedgerEvent.Release r -> {
                    types.add("ORDER_RELEASE");
                    orders.add(r.orderId());
                }
            }
        }
        try (PreparedStatement ps = conn.prepareStatement(
                deferSql == null ? MARK_AND_FIND_HOLDS_SQL : deferSql + MARK_AND_FIND_HOLDS_SQL)) {
            final Binder b = new Binder(conn, ps);
            b.varchars(ids).varchars(types).bigints(orders);
            ps.execute();
            if (deferSql != null) { // SET LOCAL, then the server's incarnation
                ps.getMoreResults();
                try (ResultSet rs = ps.getResultSet()) {
                    rs.next();
                    incarnation.observe(rs.getString(1));
                }
                ps.getMoreResults();
            }
            // Also short when one id occurs twice in the list.
            requireCount(ps.getUpdateCount(), events.size(), "an event was applied before");
            ps.getMoreResults();
            try (ResultSet rs = ps.getResultSet()) {
                while (rs.next()) {
                    holds.put(rs.getLong(1), new HoldState(new Key(rs.getLong(2), rs.getString(3)), true));
                }
            }
        }
    }

    /** Which account rows the events touch, in the order the events see the holds. */
    private void findAccounts() {
        final Map<Long, Key> owners = new HashMap<>();
        holds.forEach((orderId, hold) -> owners.put(orderId, hold.owner));
        for (final LedgerEvent event : events) {
            switch (event) {
                case LedgerEvent.Hold h -> {
                    final Key key = new Key(h.accountId(), h.asset());
                    if (h.amount() <= 0L || owners.putIfAbsent(h.orderId(), key) != null) {
                        throw new NotOrdinaryException("order " + h.orderId() + " has a hold already, or no amount");
                    }
                    accounts.putIfAbsent(key, new Account());
                }
                case LedgerEvent.Trade t -> {
                    final TradeExecutedMessage m = t.trade();
                    accounts.putIfAbsent(new Key(m.buyerAccountId(), t.symbol().quoteAsset()), new Account());
                    accounts.putIfAbsent(new Key(m.sellerAccountId(), t.symbol().quoteAsset()), new Account());
                    accounts.putIfAbsent(new Key(m.sellerAccountId(), t.symbol().baseAsset()), new Account());
                    accounts.putIfAbsent(new Key(m.buyerAccountId(), t.symbol().baseAsset()), new Account());
                }
                case LedgerEvent.Release r -> {
                    final Key owner = owners.get(r.orderId());
                    if (owner != null) {
                        accounts.putIfAbsent(owner, new Account());
                    }
                }
            }
        }
    }

    private void lockAndRead(final Connection conn) throws SQLException {
        final List<Long> ids = new ArrayList<>(accounts.size());
        final List<String> assets = new ArrayList<>(accounts.size());
        for (final Key key : accounts.keySet()) {
            ids.add(key.accountId());
            assets.add(key.asset());
        }
        try (PreparedStatement ps = conn.prepareStatement(ENSURE_AND_LOCK_SQL)) {
            final Binder b = new Binder(conn, ps);
            b.bigints(ids).varchars(assets).bigints(ids).varchars(assets).bigints(holds.keySet());
            ps.execute(); // missing account rows created
            ps.getMoreResults();
            int found = 0;
            try (ResultSet rs = ps.getResultSet()) {
                while (rs.next()) {
                    final Account account = accounts.get(new Key(rs.getLong(1), rs.getString(2)));
                    account.available = rs.getBigDecimal(3).longValueExact();
                    account.locked = rs.getBigDecimal(4).longValueExact();
                    found++;
                }
            }
            requireCount(found, accounts.size(), "an account row is missing");
            ps.getMoreResults();
            try (ResultSet rs = ps.getResultSet()) {
                while (rs.next()) {
                    final HoldState hold = holds.get(rs.getLong(1));
                    if (hold == null) {
                        throw new NotOrdinaryException("a hold appeared while the batch was being read");
                    }
                    hold.remaining = rs.getBigDecimal(2).longValueExact();
                    hold.known = true;
                }
            }
        }
    }

    private void hold(final LedgerEvent.Hold h) {
        final Key key = new Key(h.accountId(), h.asset());
        final Account account = accounts.get(key);
        if (account.available < h.amount()) {
            throw new NotOrdinaryException("order " + h.orderId() + " holds more than is available");
        }
        account.add(-h.amount(), h.amount());
        account.times++;
        final HoldState hold = new HoldState(key, false);
        hold.known = true;
        hold.amount = h.amount();
        hold.remaining = h.amount();
        holds.put(h.orderId(), hold);
        entry(null, key, "AVAILABLE", -h.amount(), "ORDER_HOLD");
        entry(null, key, "LOCKED", h.amount(), "ORDER_HOLD");
    }

    private void trade(final LedgerEvent.Trade event) {
        final TradeExecutedMessage t = event.trade();
        final long qty = t.quantity();
        final long notional = Math.multiplyExact(t.price(), qty);
        final Key buyerQuote = new Key(t.buyerAccountId(), event.symbol().quoteAsset());
        final Key sellerQuote = new Key(t.sellerAccountId(), event.symbol().quoteAsset());
        final Key sellerBase = new Key(t.sellerAccountId(), event.symbol().baseAsset());
        final Key buyerBase = new Key(t.buyerAccountId(), event.symbol().baseAsset());
        if (t.buyOrderId() == t.sellOrderId() || notional <= 0L || qty <= 0L) {
            throw new NotOrdinaryException("trade " + t.tradeId() + " is malformed");
        }
        spend(t.buyOrderId(), buyerQuote, notional);
        spend(t.sellOrderId(), sellerBase, qty);
        accounts.get(buyerQuote).add(0L, -notional);
        accounts.get(sellerQuote).add(notional, 0L);
        accounts.get(sellerBase).add(0L, -qty);
        accounts.get(buyerBase).add(qty, 0L);
        for (final Key key : new TreeSet<>(List.of(buyerQuote, sellerQuote, sellerBase, buyerBase))) {
            final Account account = accounts.get(key);
            account.times++; // a self-trade touches two rows, each once
            if (account.locked < 0L
                    || Math.addExact(account.available, account.locked) > AmountLimits.MAX_ACCOUNT_BALANCE) {
                throw new NotOrdinaryException("trade " + t.tradeId() + " does not fit account " + key.accountId());
            }
        }
        trades.add(t);
        tradeEvents.add(event);
        entry(t.tradeId(), buyerQuote, "LOCKED", -notional, "TRADE_SETTLE");
        entry(t.tradeId(), sellerQuote, "AVAILABLE", notional, "TRADE_SETTLE");
        entry(t.tradeId(), sellerBase, "LOCKED", -qty, "TRADE_SETTLE");
        entry(t.tradeId(), buyerBase, "AVAILABLE", qty, "TRADE_SETTLE");
    }

    private void spend(final long orderId, final Key payer, final long amount) {
        final HoldState hold = holds.get(orderId);
        if (hold == null || !hold.known || !hold.owner.equals(payer) || hold.remaining < amount) {
            throw new NotOrdinaryException("order " + orderId + " has no hold that covers its trade");
        }
        hold.remaining -= amount;
        hold.changed = true;
    }

    private void release(final LedgerEvent.Release r) {
        final HoldState hold = holds.get(r.orderId());
        if (hold == null || hold.known && hold.remaining == 0L) {
            return; // never held, or spent to zero: only the event is recorded
        }
        final Account account = accounts.get(hold.owner);
        final long amount = hold.remaining;
        if (!hold.known || account.locked < amount) {
            throw new NotOrdinaryException("order " + r.orderId() + " holds more than its account has locked");
        }
        account.add(amount, -amount);
        account.times++;
        hold.remaining = 0L;
        hold.changed = true;
        entry(null, hold.owner, "LOCKED", -amount, "ORDER_RELEASE");
        entry(null, hold.owner, "AVAILABLE", amount, "ORDER_RELEASE");
    }

    private void entry(final Long tradeId, final Key key, final String bucket, final long delta, final String reason) {
        entryTrade.add(tradeId);
        entryAccount.add(key.accountId());
        entryAsset.add(key.asset());
        entryBucket.add(bucket);
        entryDelta.add(delta);
        entryReason.add(reason);
    }

    private void write(final Connection conn) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(WRITE_SQL)) {
            final Binder b = new Binder(conn, ps);
            b.bigints(trades.stream().map(TradeExecutedMessage::tradeId).toList())
                    .varchars(trades.stream().map(TradeExecutedMessage::eventId).toList())
                    .array("integer", trades.stream().map(TradeExecutedMessage::symbolId).toArray())
                    .bigints(trades.stream().map(TradeExecutedMessage::buyOrderId).toList())
                    .bigints(trades.stream().map(TradeExecutedMessage::sellOrderId).toList())
                    .bigints(trades.stream().map(TradeExecutedMessage::buyerAccountId).toList())
                    .bigints(trades.stream().map(TradeExecutedMessage::sellerAccountId).toList())
                    .bigints(trades.stream().map(TradeExecutedMessage::price).toList())
                    .bigints(trades.stream().map(TradeExecutedMessage::quantity).toList())
                    .varchars(tradeEvents.stream().map(e -> e.symbol().baseAsset()).toList())
                    .varchars(tradeEvents.stream().map(e -> e.symbol().quoteAsset()).toList());

            final List<Map.Entry<Key, Account>> touched =
                    accounts.entrySet().stream().filter(e -> e.getValue().times > 0L).toList();
            b.bigints(touched.stream().map(e -> e.getKey().accountId()).toList())
                    .varchars(touched.stream().map(e -> e.getKey().asset()).toList())
                    .bigints(touched.stream().map(e -> e.getValue().availableDelta).toList())
                    .bigints(touched.stream().map(e -> e.getValue().lockedDelta).toList())
                    .bigints(touched.stream().map(e -> e.getValue().times).toList());

            b.bigints(entryTrade).bigints(entryAccount).varchars(entryAsset).varchars(entryBucket)
                    .bigints(entryDelta).varchars(entryReason);

            final List<Map.Entry<Long, HoldState>> placed =
                    holds.entrySet().stream().filter(e -> !e.getValue().inDatabase).toList();
            b.bigints(placed.stream().map(Map.Entry::getKey).toList())
                    .bigints(placed.stream().map(e -> e.getValue().owner.accountId()).toList())
                    .varchars(placed.stream().map(e -> e.getValue().owner.asset()).toList())
                    .bigints(placed.stream().map(e -> e.getValue().remaining).toList())
                    .bigints(placed.stream().map(e -> e.getValue().amount).toList());

            final List<Map.Entry<Long, HoldState>> changed = holds.entrySet().stream()
                    .filter(e -> e.getValue().inDatabase && e.getValue().changed).toList();
            b.bigints(changed.stream().map(Map.Entry::getKey).toList())
                    .bigints(changed.stream().map(e -> e.getValue().remaining).toList());

            ps.execute();
            final int[] expected = {trades.size(), touched.size(), entryDelta.size(), placed.size(), changed.size()};
            for (int i = 0; i < expected.length; i++) {
                if (i > 0) {
                    ps.getMoreResults();
                }
                requireCount(ps.getUpdateCount(), expected[i], "statement " + i + " of the write");
            }
        }
    }

    private static void requireCount(final int actual, final int expected, final String what) {
        if (actual != expected) {
            throw new NotOrdinaryException(what + ": " + actual + " rows instead of " + expected);
        }
    }

    /** Binds arrays left to right across the statements of one round trip. */
    private static final class Binder {
        private final Connection conn;
        private final PreparedStatement ps;
        private int index;

        Binder(final Connection conn, final PreparedStatement ps) {
            this.conn = conn;
            this.ps = ps;
        }

        Binder bigints(final java.util.Collection<Long> values) throws SQLException {
            return array("bigint", values.toArray());
        }

        Binder varchars(final List<String> values) throws SQLException {
            return array("varchar", values.toArray());
        }

        Binder array(final String type, final Object[] values) throws SQLException {
            final Array array = conn.createArrayOf(type, values);
            ps.setArray(++index, array);
            return this;
        }
    }
}
