package com.vortex.app;

import com.lmax.disruptor.YieldingWaitStrategy;
import com.lmax.disruptor.dsl.ProducerType;
import com.vortex.contracts.BookDiffMessage;
import com.vortex.contracts.OrderCommandMessage;
import com.vortex.contracts.SymbolConfig;
import com.vortex.contracts.TradeExecutedMessage;
import com.vortex.gateway.ApiGatewayPipeline;
import com.vortex.gateway.InMemoryIdempotencyStore;
import com.vortex.gateway.JwtVerifier;
import com.vortex.gateway.SlidingWindowRateLimiter;
import com.vortex.marketdata.L2OrderBookView;
import com.vortex.marketdata.MarketDataBroadcaster;
import com.vortex.marketdata.VortexMetrics;
import com.vortex.matching.book.OrderBook;
import com.vortex.matching.book.OrderBookEventListener;
import com.vortex.matching.engine.MatchingEngine;
import com.vortex.matching.model.BookDiffEvent;
import com.vortex.matching.model.OrderEvent;
import com.vortex.matching.model.OrderStatus;
import com.vortex.matching.model.OrderType;
import com.vortex.matching.model.RejectReason;
import com.vortex.matching.model.Side;
import com.vortex.matching.model.StpMode;
import com.vortex.matching.model.TimeInForce;
import com.vortex.matching.model.TradeEvent;
import com.vortex.risk.AtomicInMemoryBalanceHoldStore;
import com.vortex.risk.BalanceHoldStore;
import com.vortex.risk.PreTradeRiskService;
import com.vortex.settlement.DoubleEntryLedgerService;
import com.vortex.settlement.ReconciliationWorker;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Wires all Vortex modules into a runnable single-node exchange pipeline for local demos,
 * integration testing, and end-to-end verification:
 * <pre>
 *   REST/HTTP -> ApiGatewayPipeline (JWT, Rate Limit, Idempotency)
 *             -> PreTradeRiskService (Atomic Balance Hold)
 *             -> MatchingEngine (Disruptor 4.0 Ring Buffer)
 *             -> DoubleEntryLedgerService (ACID Settlement) + ReconciliationWorker
 *             -> L2OrderBookView + MarketDataBroadcaster + VortexMetrics
 * </pre>
 */
public final class VortexExchangeNode implements AutoCloseable {
    private static final java.util.logging.Logger LOG =
            java.util.logging.Logger.getLogger(VortexExchangeNode.class.getName());
    private final SymbolConfig symbol;
    private final JwtVerifier jwtVerifier;
    private final AtomicInMemoryBalanceHoldStore riskHoldStore;
    private final PreTradeRiskService riskService;
    private final DoubleEntryLedgerService ledger;
    private final ReconciliationWorker reconciliationWorker;
    private final L2OrderBookView l2View;
    private final MarketDataBroadcaster broadcaster;
    private final VortexMetrics metrics;
    private final OrderBook orderBook;
    private final MatchingEngine matchingEngine;
    private final ApiGatewayPipeline gateway;
    private final AtomicLong ordersProcessed = new AtomicLong();
    private final AtomicLong lastSubmittedSequence = new AtomicLong(-1L);

    public VortexExchangeNode(final SymbolConfig symbol, final byte[] jwtSecret,
                              final int rateLimitPerSecond, final int wsQueueCapacity) {
        this.symbol = symbol;
        this.jwtVerifier = new JwtVerifier(jwtSecret);
        this.riskHoldStore = new AtomicInMemoryBalanceHoldStore();
        this.riskService = new PreTradeRiskService(riskHoldStore, Map.of(symbol.symbol(), symbol));
        this.ledger = new DoubleEntryLedgerService(List.of(symbol));
        this.reconciliationWorker = new ReconciliationWorker(ledger);
        this.l2View = new L2OrderBookView(symbol.symbolId());
        this.broadcaster = new MarketDataBroadcaster(wsQueueCapacity);
        this.metrics = new VortexMetrics(broadcaster);

        this.orderBook = new OrderBook(symbol.symbolId(), new ExchangeEventBridge(), 1 << 16, 1 << 12);
        this.matchingEngine = new MatchingEngine(
                orderBook,
                1 << 14,
                ProducerType.MULTI,
                new YieldingWaitStrategy(),
                (cmd, seq, endOfBatch) -> ordersProcessed.incrementAndGet());

        this.gateway = new ApiGatewayPipeline(
                jwtVerifier,
                new SlidingWindowRateLimiter(rateLimitPerSecond, 1_000L),
                new InMemoryIdempotencyStore(),
                riskService,
                this::dispatchToMatchingEngine,
                Duration.ofMinutes(5));

        this.matchingEngine.start();
    }

    /**
     * Credits initial funds atomically into both the hot pre-trade risk store and the settlement ledger.
     */
    public void deposit(final String eventId, final long accountId, final String asset, final long amount) {
        ledger.deposit(eventId, accountId, asset, amount);
        riskHoldStore.creditAvailable(accountId, asset, amount);
    }

    public ApiGatewayPipeline.HttpResponse submitOrder(
            final String authHeader,
            final String idempotencyKey,
            final OrderCommandMessage order,
            final Instant now) {
        final long notionalCap = "BUY".equals(order.side()) && "MARKET".equals(order.orderType())
                ? order.price()
                : 0L;
        return gateway.submitOrder(authHeader, idempotencyKey, order, notionalCap, now);
    }

    public void awaitDrained() {
        final long target = lastSubmittedSequence.get();
        if (target >= 0L) {
            matchingEngine.awaitProcessed(target);
        }
    }

    public String issueToken(final long accountId, final Duration ttl) {
        return jwtVerifier.issueToken(accountId, Instant.now().plus(ttl));
    }

    public SymbolConfig symbol() {
        return symbol;
    }

    public DoubleEntryLedgerService ledger() {
        return ledger;
    }

    /**
     * Read-only view of the hot pre-trade risk balance, so callers can check it agrees with the ledger.
     */
    public BalanceHoldStore.Balance riskBalance(final long accountId, final String asset) {
        return riskHoldStore.getBalance(accountId, asset);
    }

    public ReconciliationWorker.ReconciliationReport reconcile() {
        return reconciliationWorker.reconcile();
    }

    public L2OrderBookView.DepthSnapshot depthSnapshot(final int maxDepth) {
        return l2View.snapshot(maxDepth);
    }

    public MarketDataBroadcaster broadcaster() {
        return broadcaster;
    }

    public String renderMetrics() {
        final var report = reconciliationWorker.reconcile();
        return metrics.renderPrometheusText(ordersProcessed.get(), report.findings().size());
    }

    public long ordersProcessed() {
        return ordersProcessed.get();
    }

    private void dispatchToMatchingEngine(final OrderCommandMessage order) {
        // Mirror the hot risk hold into the settlement ledger locked bucket for balanced double-entry accounting.
        if ("NEW_ORDER".equals(order.commandType())) {
            final String lockAsset = "BUY".equals(order.side()) ? symbol.quoteAsset() : symbol.baseAsset();
            // Same amount risk reserved: LIMIT BUY price x qty, MARKET BUY its cap (carried in price), SELL qty.
            final long lockAmount;
            if (!"BUY".equals(order.side())) {
                lockAmount = order.quantity();
            } else if ("MARKET".equals(order.orderType())) {
                lockAmount = order.price();
            } else {
                lockAmount = Math.multiplyExact(order.price(), order.quantity());
            }
            ledger.lockFunds("lock-" + order.orderId(), order.accountId(), lockAsset, lockAmount);
            final long seq = matchingEngine.submitNewOrder(
                    order.orderId(),
                    order.accountId(),
                    Side.valueOf(order.side()),
                    OrderType.valueOf(order.orderType()),
                    TimeInForce.valueOf(order.timeInForce()),
                    StpMode.valueOf(order.stpMode()),
                    order.price(),
                    order.quantity(),
                    order.submitTimeNanos(),
                    order.clientSequence());
            lastSubmittedSequence.accumulateAndGet(seq, Math::max);
        } else if ("CANCEL_ORDER".equals(order.commandType())) {
            final long seq = matchingEngine.submitCancelOrder(
                    order.orderId(), order.accountId(), order.submitTimeNanos(), order.clientSequence());
            lastSubmittedSequence.accumulateAndGet(seq, Math::max);
        }
    }

    private final class ExchangeEventBridge implements OrderBookEventListener {
        @Override
        public void onTrade(final TradeEvent trade) {
            final String eventId = "sym-" + trade.symbolId + "-trade-" + trade.tradeId;
            final TradeExecutedMessage msg = new TradeExecutedMessage(
                    eventId,
                    trade.tradeId,
                    trade.symbolId,
                    trade.buyOrderId,
                    trade.sellOrderId,
                    trade.buyerAccountId,
                    trade.sellerAccountId,
                    trade.makerOrderId,
                    trade.takerOrderId,
                    trade.price,
                    trade.quantity,
                    trade.aggressorSide.name(),
                    trade.timestampNanos,
                    trade.sequence);
            ledger.settleTrade(msg);
            mirrorTradeIntoRiskStore(trade);
            broadcaster.broadcast("{\"type\":\"trade\",\"tradeId\":" + trade.tradeId
                    + ",\"price\":" + trade.price + ",\"qty\":" + trade.quantity + "}");
        }

        /**
         * The ledger already moved the money; the hot risk store must make the same moves or the two drift.
         * Each side's hold shrinks by what the trade spent, and each side is credited what it received.
         */
        private void mirrorTradeIntoRiskStore(final TradeEvent trade) {
            final long notional = Math.multiplyExact(trade.price, trade.quantity);
            consumeOrWarn(trade.buyOrderId, notional);
            consumeOrWarn(trade.sellOrderId, trade.quantity);
            riskHoldStore.creditAvailable(trade.sellerAccountId, symbol.quoteAsset(), notional);
            riskHoldStore.creditAvailable(trade.buyerAccountId, symbol.baseAsset(), trade.quantity);
        }

        private void consumeOrWarn(final long orderId, final long amount) {
            final var result = riskHoldStore.consume(orderId, amount);
            if (result.consumedAmount() != amount) {
                LOG.warning("Hold for order " + orderId + " covered " + result.consumedAmount()
                        + " of " + amount + "; risk store and ledger may drift");
            }
        }

        /**
         * When an order reaches a final state, whatever is left of its hold was never spent:
         * cancel, IOC/market remainder, engine reject, or price improvement on a full fill.
         * Release it in both books so neither keeps funds locked forever.
         */
        @Override
        public void onOrderEvent(final OrderEvent event) {
            final boolean terminal = event.status == OrderStatus.FILLED
                    || event.status == OrderStatus.CANCELLED
                    || event.status == OrderStatus.REJECTED;
            // A duplicate order id never got its own hold; releasing here would free the original order's hold.
            if (!terminal || event.rejectReason == RejectReason.DUPLICATE_ORDER_ID || event.side == null) {
                return;
            }
            final var released = riskHoldStore.release(event.orderId, 0L);
            if (released.released() && released.releasedAmount() > 0L) {
                final String asset = event.side == Side.BUY ? symbol.quoteAsset() : symbol.baseAsset();
                ledger.releaseFunds("release-" + event.orderId, event.accountId, asset, released.releasedAmount());
            }
        }

        @Override
        public void onBookDiff(final BookDiffEvent diff) {
            l2View.apply(new BookDiffMessage(
                    diff.symbolId,
                    diff.side.name(),
                    diff.price,
                    diff.newTotalQty,
                    diff.orderCount,
                    diff.timestampNanos,
                    diff.sequence));
            broadcaster.broadcast("{\"type\":\"diff\",\"side\":\"" + diff.side.name()
                    + "\",\"price\":" + diff.price + ",\"qty\":" + diff.newTotalQty + "}");
        }
    }

    @Override
    public void close() {
        matchingEngine.close();
    }
}
