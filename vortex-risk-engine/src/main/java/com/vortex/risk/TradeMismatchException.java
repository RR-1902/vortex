package com.vortex.risk;

/**
 * A trade arrived under the id of the symbol's last applied trade, but it is a different trade (other orders,
 * accounts, notional or quantity). A redelivery or a replay carries the same trade, so this is a trade id used
 * twice: an engine numbering the symbol's trades from 1 again (its input log lost, or a retired symbol id
 * configured again). Skipping it as "already applied" would mark orders filled while no money moves (ADR 0018,
 * third review H1). The risk sync consumer stops at it, uncommitted.
 */
public final class TradeMismatchException extends IllegalStateException {
    private static final long serialVersionUID = 1L;

    public TradeMismatchException(final int symbolId, final long tradeId) {
        super("TRADE ID REUSED in the risk store for symbol id " + symbolId + ": trade " + tradeId + " is the last "
                + "trade applied, but the trade delivered under that id is a different one. Trade ids are being "
                + "issued a second time (an engine numbering from 1 again: a lost input log, or a retired symbol "
                + "id configured again). Nothing was applied. See runbook 6.12.");
    }
}
