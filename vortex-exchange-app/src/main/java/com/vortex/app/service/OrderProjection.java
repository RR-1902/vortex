package com.vortex.app.service;

import com.vortex.contracts.OrderLifecycleMessage;
import com.vortex.contracts.SymbolCatalog;
import com.vortex.contracts.SymbolConfig;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

/**
 * "My recent orders": the latest known state of each account's most recent orders, built from the engine's
 * order lifecycle events.
 *
 * <p><b>This is a convenience view, not a record.</b> It lives in the gateway's memory, holds at most
 * {@code ordersPerAccount} orders for at most {@code maxAccounts} accounts (the least recently active account
 * is dropped first), and starts empty whenever the gateway starts: orders that finished before that are not
 * shown, and an order placed before it appears only when its next event arrives. The durable facts are the
 * Kafka topics and the PostgreSQL ledger. Two gateways each build their own copy.
 *
 * <p><b>What is shown to whom.</b> An order appears only in the view of the account named in its own events.
 * Events that are <em>about a command that was refused without touching an order</em> are ignored: a cancel
 * of an unknown id or of another account's order ({@code ORDER_NOT_FOUND}), a second copy of a live order id
 * ({@code DUPLICATE_ORDER_ID}), a non-positive id ({@code INVALID_ORDER_ID}). Such an event carries the
 * sender's account next to somebody else's order id; showing it would put a foreign order id in the sender's
 * list, and applying it would overwrite the real state of the sender's own order with "REJECTED".
 *
 * <p><b>Replays.</b> After an engine restart the events since its last snapshot are published again. An event
 * is applied only if it moves the order forward: a higher input sequence, or the same sequence with at least
 * as much filled while the order is still open. So a replay can never turn FILLED back into ACCEPTED.
 *
 * <p><b>A finished order stays finished.</b> A second copy of an order's command can reach the engine long
 * after the order is done (a resumed intent, a client's late retry). The engine refuses it:
 * {@code DUPLICATE_ORDER_ID} while it still remembers the id, {@code STALE_ORDER_ID} once the id has left its
 * replay window. That refusal is a <em>new</em> event with a higher sequence, carrying the order's own id and
 * account, and it says nothing about the order that already ran. So once an order is FILLED, CANCELLED or
 * REJECTED here, a later {@code STALE_ORDER_ID} for its id is ignored ({@code DUPLICATE_ORDER_ID} always is).
 *
 * <p><b>An order that was accepted and then turned away as stale is shown as such.</b> If the id has no
 * finished state here, a {@code STALE_ORDER_ID} rejection <em>is</em> the outcome of that order: the gateway
 * answered 202, the command reached the log too late (more than the replay window after its id was
 * allocated; see the runbook), and the engine refused it and released its hold. The order appears as
 * {@code REJECTED} with reason {@code STALE_ORDER_ID}, so the client can see that its accepted order never
 * executed. (After a gateway restart the view has forgotten earlier orders, so a late duplicate of an order
 * that finished before the restart also shows this way: the view is a convenience, not the record.)
 *
 * <p><b>Size.</b> Worst case the view holds {@code ordersPerAccount x maxAccounts} orders. One order costs
 * about 200 bytes on a 64-bit JVM with compressed references: the {@link OrderView} record (16-byte header,
 * six longs, four references: 80 bytes), its {@code LinkedHashMap} entry (40 bytes), its boxed {@code Long}
 * key (24 bytes) and its share of the hash table (8 to 16 bytes), plus the per-account map. The defaults,
 * {@value #DEFAULT_ORDERS_PER_ACCOUNT} orders for {@value #DEFAULT_MAX_ACCOUNTS} accounts, are 200,000 orders:
 * about 40 MB, under a tenth of the gateway's heap (70% of a 768 MB container is about 540 MB). The previous
 * defaults (200 x 10,000 = 2,000,000 orders, about 400 MB) could fill that heap by themselves.
 */
public final class OrderProjection {
    public static final int DEFAULT_ORDERS_PER_ACCOUNT = 100;
    public static final int DEFAULT_MAX_ACCOUNTS = 2_000;
    private static final String STALE_ORDER_ID = "STALE_ORDER_ID";
    private static final Set<String> NOT_ABOUT_THE_ORDER =
            Set.of("ORDER_NOT_FOUND", "DUPLICATE_ORDER_ID", "INVALID_ORDER_ID");
    private static final Set<String> TERMINAL = Set.of("FILLED", "CANCELLED", "REJECTED");
    private static final Set<String> SIDES = Set.of("BUY", "SELL");

    /** One order as {@code GET /v1/orders} returns it. */
    public record OrderView(long orderId, String symbol, String side, String status, String rejectReason,
                            long price, long originalQty, long filledQty, long remainingQty, long sequence) {
    }

    private final SymbolCatalog catalog;
    private final int ordersPerAccount;
    private final int maxAccounts;
    /** Access-ordered: iteration starts at the account that was touched longest ago. */
    private final LinkedHashMap<Long, LinkedHashMap<Long, OrderView>> byAccount =
            new LinkedHashMap<>(256, 0.75f, true);
    private final AtomicLong applied = new AtomicLong();
    private final AtomicLong ignored = new AtomicLong();

    public OrderProjection(final SymbolCatalog catalog, final int ordersPerAccount, final int maxAccounts) {
        if (ordersPerAccount <= 0 || maxAccounts <= 0) {
            throw new IllegalArgumentException("ordersPerAccount and maxAccounts must be positive");
        }
        this.catalog = catalog;
        this.ordersPerAccount = ordersPerAccount;
        this.maxAccounts = maxAccounts;
    }

    /** Applies one lifecycle event; returns whether it changed the view. */
    public boolean apply(final OrderLifecycleMessage ev) {
        final SymbolConfig symbol = catalog.byId(ev.symbolId());
        if (symbol == null || ev.orderId() <= 0L || ev.accountId() <= 0L || !SIDES.contains(String.valueOf(ev.side()))
                || ev.status() == null || NOT_ABOUT_THE_ORDER.contains(String.valueOf(ev.rejectReason()))) {
            ignored.incrementAndGet();
            return false;
        }
        final OrderView next = new OrderView(ev.orderId(), symbol.symbol(), ev.side(), ev.status(),
                ev.rejectReason() == null || ev.rejectReason().isEmpty() ? "NONE" : ev.rejectReason(),
                ev.price(), ev.originalQty(), ev.filledQty(), ev.remainingQty(), ev.sequence());
        synchronized (this) {
            LinkedHashMap<Long, OrderView> orders = byAccount.get(ev.accountId());
            if (orders == null) {
                orders = new LinkedHashMap<>();
                byAccount.put(ev.accountId(), orders);
                if (byAccount.size() > maxAccounts) {
                    final Iterator<Long> eldest = byAccount.keySet().iterator();
                    eldest.next();
                    eldest.remove();
                }
            }
            final OrderView current = orders.get(ev.orderId());
            // A late copy of a finished order's command, refused by the engine: not news about that order.
            final boolean lateCopyOfAFinishedOrder = current != null && TERMINAL.contains(current.status())
                    && STALE_ORDER_ID.equals(next.rejectReason());
            if (lateCopyOfAFinishedOrder || (current != null && !movesForward(current, next))) {
                ignored.incrementAndGet();
                return false;
            }
            orders.put(ev.orderId(), next);
            if (orders.size() > ordersPerAccount) {
                // Order ids only grow, so the smallest id is the oldest order.
                long oldest = Long.MAX_VALUE;
                for (final long id : orders.keySet()) {
                    oldest = Math.min(oldest, id);
                }
                orders.remove(oldest);
            }
        }
        applied.incrementAndGet();
        return true;
    }

    private static boolean movesForward(final OrderView current, final OrderView next) {
        if (next.sequence() != current.sequence()) {
            return next.sequence() > current.sequence();
        }
        return !TERMINAL.contains(current.status()) && next.filledQty() >= current.filledQty();
    }

    /** The account's orders, newest (highest order id) first, at most {@code limit}. */
    public List<OrderView> recent(final long accountId, final int limit) {
        final List<OrderView> out;
        synchronized (this) {
            final LinkedHashMap<Long, OrderView> orders = byAccount.get(accountId);
            if (orders == null) {
                return List.of();
            }
            out = new ArrayList<>(orders.values());
        }
        out.sort(Comparator.comparingLong(OrderView::orderId).reversed());
        return out.size() > limit ? List.copyOf(out.subList(0, Math.max(0, limit))) : out;
    }

    public synchronized int accountCount() {
        return byAccount.size();
    }

    public long appliedCount() {
        return applied.get();
    }

    public long ignoredCount() {
        return ignored.get();
    }

    /** For tests: a copy of every account id currently held. */
    synchronized Set<Long> accounts() {
        return Set.copyOf(byAccount.keySet());
    }

    /** For tests. */
    synchronized Map<Long, OrderView> ordersOf(final long accountId) {
        final LinkedHashMap<Long, OrderView> orders = byAccount.get(accountId);
        return orders == null ? Map.of() : Map.copyOf(orders);
    }
}
