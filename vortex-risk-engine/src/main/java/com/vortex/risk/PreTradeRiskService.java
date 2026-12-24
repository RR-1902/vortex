package com.vortex.risk;

import com.vortex.contracts.AmountLimits;
import com.vortex.contracts.OrderCommandMessage;
import com.vortex.contracts.SymbolConfig;
import com.vortex.risk.BalanceHoldStore.ReserveResult;

import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Validates pre-trade solvency and atomically reserves funds before orders enter Kafka {@code orders.inbound}.
 *
 * <p>The decision for an order id is made once: calling {@link #evaluateAndReserve} again with the same command
 * returns a consistent answer and never reserves twice, so a caller may safely repeat it after a crash.
 */
public final class PreTradeRiskService {
    public record RiskDecision(boolean accepted, String reason, String heldAsset, long heldAmount,
                               long remainingAvailable, long locked) {
        /**
         * The same reservation was made before and its hold is gone: the order already reached the engine and
         * finished. Not {@link #accepted()} (nothing is held now), but not a refusal of the order either.
         */
        public boolean alreadyProcessed() {
            return !accepted && "ALREADY_PROCESSED".equals(reason);
        }
    }

    private final BalanceHoldStore holdStore;
    private final Map<String, SymbolConfig> symbols;

    public PreTradeRiskService(final BalanceHoldStore holdStore, final Map<String, SymbolConfig> symbols) {
        this.holdStore = Objects.requireNonNull(holdStore, "holdStore must not be null");
        this.symbols = Objects.requireNonNull(symbols, "symbols must not be null");
    }

    /** What an order would hold: which asset and how much. */
    private record Hold(String asset, long amount) {
    }

    /** Either the reason the order is refused without looking at any balance, or the hold it needs. */
    private record Sized(String rejection, Hold hold) {
    }

    /**
     * Why this new order would be refused whatever the account holds, or empty if only the funds check is
     * left: an unknown symbol, a quantity or price that is not positive, a market buy without a cap, a
     * notional that overflows, or a price, quantity or notional above
     * {@link AmountLimits#MAX_ORDER_AMOUNT}. It reads no state, so a caller can refuse such a request before
     * it allocates an order id or claims an idempotency key for it.
     */
    public Optional<String> staticRejection(final OrderCommandMessage order, final long marketBuyMaxNotional) {
        if (order == null) {
            return Optional.of("INVALID_ORDER_IDENTITY");
        }
        final SymbolConfig sym = symbols.get(order.symbol());
        if (sym == null) {
            return Optional.of("UNKNOWN_SYMBOL");
        }
        return Optional.ofNullable(size(order, sym, marketBuyMaxNotional).rejection());
    }

    private static Sized size(final OrderCommandMessage order, final SymbolConfig sym, final long marketBuyMaxNotional) {
        if (order.quantity() <= 0L) {
            return new Sized("INVALID_QUANTITY", null);
        }
        if (order.quantity() > AmountLimits.MAX_ORDER_AMOUNT) {
            return new Sized("AMOUNT_TOO_LARGE", null);
        }
        final String holdAsset;
        final long holdAmount;
        try {
            if ("BUY".equals(order.side())) {
                holdAsset = sym.quoteAsset();
                if ("MARKET".equals(order.orderType())) {
                    if (marketBuyMaxNotional <= 0L) {
                        return new Sized("MISSING_MARKET_BUY_CAP", null);
                    }
                    holdAmount = marketBuyMaxNotional;
                } else {
                    if (order.price() <= 0L) {
                        return new Sized("INVALID_PRICE", null);
                    }
                    holdAmount = Math.multiplyExact(order.price(), order.quantity());
                }
            } else if ("SELL".equals(order.side())) {
                holdAsset = sym.baseAsset();
                holdAmount = order.quantity();
            } else {
                return new Sized("INVALID_SIDE", null);
            }
        } catch (final ArithmeticException e) {
            return new Sized("NOTIONAL_OVERFLOW", null);
        }
        // Bounded well inside 64 bits, so that no hold, and no balance a trade then credits, can come near the
        // edge of what Redis and a Java long hold (the limit price of a SELL counts too: it becomes the
        // notional of its trades).
        if (order.price() > AmountLimits.MAX_ORDER_AMOUNT || holdAmount > AmountLimits.MAX_ORDER_AMOUNT) {
            return new Sized("AMOUNT_TOO_LARGE", null);
        }
        if ("SELL".equals(order.side()) && "LIMIT".equals(order.orderType()) && order.price() > 0L) {
            try {
                if (Math.multiplyExact(order.price(), order.quantity()) > AmountLimits.MAX_ORDER_AMOUNT) {
                    return new Sized("AMOUNT_TOO_LARGE", null);
                }
            } catch (final ArithmeticException e) {
                return new Sized("NOTIONAL_OVERFLOW", null);
            }
        }
        return new Sized(null, new Hold(holdAsset, holdAmount));
    }

    public RiskDecision evaluateAndReserve(final OrderCommandMessage order, final long marketBuyMaxNotional) {
        if (order == null || order.orderId() <= 0L || order.accountId() <= 0L) {
            return reject("INVALID_ORDER_IDENTITY");
        }
        final SymbolConfig sym = symbols.get(order.symbol());
        if (sym == null) {
            return reject("UNKNOWN_SYMBOL");
        }
        if ("CANCEL_ORDER".equals(order.commandType())) {
            return new RiskDecision(true, "CANCEL_PASSTHROUGH", null, 0L, 0L, 0L);
        }
        final Sized sized = size(order, sym, marketBuyMaxNotional);
        if (sized.rejection() != null) {
            return reject(sized.rejection());
        }
        final ReserveResult result = holdStore.reserve(order.orderId(), order.accountId(), sized.hold().asset(),
                sized.hold().amount());
        return decision(sized.hold(), result);
    }

    /**
     * What a new order must hold, if it passes every check that needs no state ({@link #staticRejection}): the
     * asset and the amount {@link #evaluateAndReserve} reserves for it. Empty for a cancel and for an order that
     * would be refused anyway. Lets a caller make the reserve in the same atomic step as something else (the
     * gateway's one-step admission, ADR 0020) and still have it sized here, by the same rule.
     */
    public Optional<HoldRequest> holdFor(final OrderCommandMessage order, final long marketBuyMaxNotional) {
        if (order == null || !"NEW_ORDER".equals(order.commandType())) {
            return Optional.empty();
        }
        final SymbolConfig sym = symbols.get(order.symbol());
        if (sym == null) {
            return Optional.empty();
        }
        final Sized sized = size(order, sym, marketBuyMaxNotional);
        return sized.rejection() != null ? Optional.empty()
                : Optional.of(new HoldRequest(sized.hold().asset(), sized.hold().amount()));
    }

    /** The asset and amount a new order holds. */
    public record HoldRequest(String asset, long amount) {
    }

    /**
     * The decision {@link #evaluateAndReserve} would return for {@code order} had its reserve answered
     * {@code result}: for a reserve that was made elsewhere (in the same Redis script as the claim) with
     * {@link #holdFor}'s amount.
     */
    public RiskDecision decisionFor(final OrderCommandMessage order, final long marketBuyMaxNotional,
                                    final ReserveResult result) {
        final HoldRequest hold = holdFor(order, marketBuyMaxNotional)
                .orElseThrow(() -> new IllegalArgumentException("not a new order that holds funds: " + order));
        return decision(new Hold(hold.asset(), hold.amount()), result);
    }

    private static RiskDecision decision(final Hold hold, final ReserveResult result) {
        if (result.accepted()) {
            return new RiskDecision(true, result.status().name(), hold.asset(), hold.amount(),
                    result.available(), result.locked());
        }
        return new RiskDecision(false, result.status().name(), hold.asset(), 0L,
                result.available(), result.locked());
    }

    /** The server's configuration for a symbol name, if this exchange trades it. */
    public Optional<SymbolConfig> symbolConfig(final String symbol) {
        return symbol == null ? Optional.empty() : Optional.ofNullable(symbols.get(symbol));
    }

    private static RiskDecision reject(final String reason) {
        return new RiskDecision(false, reason, null, 0L, 0L, 0L);
    }
}
