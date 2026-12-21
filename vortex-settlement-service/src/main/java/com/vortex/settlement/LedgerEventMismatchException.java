package com.vortex.settlement;

/**
 * An event arrived whose id the ledger has applied before, but with different content: a trade with other
 * orders, accounts, price or quantity under a trade id that was used; a hold with another account, asset or
 * amount for the same order; a deposit with another account, asset or amount under the same event id.
 *
 * <p>A redelivery or a replay carries the same content (the engine's outputs are deterministic), so this is
 * never one. It is what a trade-id regression looks like: an engine that numbers a symbol's trades from 1 again
 * (its input log and snapshot lost, or a retired symbol id configured again) produces ids the ledger already
 * has, and skipping them as duplicates would mark orders filled while no money moves, in both stores, invisibly
 * to reconciliation (ADR 0018, third review H1). The consumer fail-stops at the event; nothing is written.
 */
public final class LedgerEventMismatchException extends IllegalStateException {
    private static final long serialVersionUID = 1L;

    public LedgerEventMismatchException(final String message) {
        super(message);
    }
}
