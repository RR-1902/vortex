package com.vortex.contracts;

import java.util.Set;

/**
 * The one rule for "this order event ends the order's funds hold", shared by every component that releases
 * holds (single-node runtime, settlement ledger, risk sync) so they can never disagree.
 *
 * <p>A FILLED, CANCELLED or REJECTED event ends the order, except when the event is about a command that never
 * owned a hold of its own:
 * <ul>
 *   <li>{@code DUPLICATE_ORDER_ID}: a second command reused a live order's id; the original still owns the hold.</li>
 *   <li>{@code ORDER_NOT_FOUND}: a cancel that failed (unknown id, or another account's order); the order, if it
 *       exists, is still resting and still owns its hold.</li>
 *   <li>{@code INVALID_ORDER_ID}: id &lt;= 0, which risk never reserves for.</li>
 * </ul>
 */
public final class HoldReleaseRule {
    private static final Set<String> TERMINAL = Set.of("FILLED", "CANCELLED", "REJECTED");
    private static final Set<String> NOT_THE_ORDERS_OWN_EVENT =
            Set.of("DUPLICATE_ORDER_ID", "ORDER_NOT_FOUND", "INVALID_ORDER_ID");

    private HoldReleaseRule() {
    }

    public static boolean releasesHold(final String status, final String rejectReason) {
        return TERMINAL.contains(status)
                && (rejectReason == null || !NOT_THE_ORDERS_OWN_EVENT.contains(rejectReason));
    }
}
