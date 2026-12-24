package com.vortex.settlement;

/**
 * A trade names an order whose hold cannot pay for it: the order has no hold row, the hold belongs to another
 * account or asset, or less remains in it than the trade spends.
 *
 * <p>None of these can happen on a correct event stream: the engine emits an order's {@code ORDER_HOLD} before
 * any of its trades, and a hold always covers everything its order can spend (a limit buy holds price x
 * quantity, a market buy its cap, a sell its quantity). So this is not "insufficient funds" to be retried with
 * more money; it means events are missing, out of order or wrong. The ledger refuses the trade and changes
 * nothing, and the settlement consumer stops at it, because settling it anyway would take the money out of the
 * account's other orders' locked funds.
 */
public final class OrderHoldException extends RuntimeException {
    public OrderHoldException(final String message) {
        super(message);
    }
}
