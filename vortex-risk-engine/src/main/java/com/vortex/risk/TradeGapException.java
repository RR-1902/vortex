package com.vortex.risk;

/**
 * A trade arrived whose id is more than one above the symbol's last applied trade id: the trades in between
 * never reached the risk store. It was not applied. Carrying on would move the high-water mark over the
 * missing trades, which would then be skipped for ever when they do arrive (see {@code apply_trade.lua}).
 */
public final class TradeGapException extends RuntimeException {
    private static final long serialVersionUID = 1L;
    private final int symbolId;
    private final long lastAppliedTradeId;
    private final long tradeId;

    public TradeGapException(final int symbolId, final long lastAppliedTradeId, final long tradeId) {
        super("TRADE GAP in the risk store for symbol id " + symbolId + ": the last trade applied is "
                + lastAppliedTradeId + " and the next one delivered is " + tradeId + "; trades "
                + (lastAppliedTradeId + 1L) + ".." + (tradeId - 1L) + " (" + (tradeId - lastAppliedTradeId - 1L)
                + ") never arrived. Trade " + tradeId + " was NOT applied. Either settlement.events is missing "
                + "records, or the risk store was rolled back behind the consumer's committed offset, or that "
                + "offset was moved forward. See docs/RUNBOOK.md, \"Risk sync stopped on a trade gap\".");
        this.symbolId = symbolId;
        this.lastAppliedTradeId = lastAppliedTradeId;
        this.tradeId = tradeId;
    }

    public int symbolId() {
        return symbolId;
    }

    public long lastAppliedTradeId() {
        return lastAppliedTradeId;
    }

    public long tradeId() {
        return tradeId;
    }
}
