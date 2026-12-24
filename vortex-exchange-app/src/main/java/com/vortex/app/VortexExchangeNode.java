package com.vortex.app;

import com.lmax.disruptor.YieldingWaitStrategy;
import com.lmax.disruptor.dsl.ProducerType;
import com.vortex.contracts.BookDiffMessage;
import com.vortex.contracts.HoldReleaseRule;
import com.vortex.contracts.OrderCommandMessage;
import com.vortex.contracts.SymbolConfig;
import com.vortex.contracts.TradeExecutedMessage;
import com.vortex.gateway.ApiGatewayPipeline;
import com.vortex.gateway.InMemoryIdempotencyStore;
import com.vortex.gateway.InMemoryOrderIdAllocator;
import com.vortex.gateway.JwtVerifier;
import com.vortex.gateway.PendingIntentRecovery;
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
import java.util.function.Consumer;
import java.util.function.UnaryOperator;

/**
 * Wires all Vortex modules into a runnable single-node exchange pipeline for local demos,
 * integration testing, and end-to-end verification:
 * <pre>
 *   REST/HTTP -> ApiGatewayPipeline (JWT, Rate Limit, Idempotency, gateway-assigned order id, write-ahead intent)
 *             -> PreTradeRiskService (Atomic Balance Hold)
 *             -> MatchingEngine (Disruptor 4.0 Ring Buffer)
 *             -> DoubleEntryLedgerService (ACID Settlement) + ReconciliationWorker
 *             -> L2OrderBookView + MarketDataBroadcaster + VortexMetrics
 * </pre>
 * Order ids come from an in-memory allocator and are never reused, so the ledger event ids derived from them
 * ({@code lock-<orderId>}, {@code release-<orderId>}) are unique for the life of the process.
 */
public final class VortexExchangeNode implements AutoCloseable {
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
    private final PendingIntentRecovery intentRecovery;
    private final AtomicLong ordersProcessed = new AtomicLong();
    private final AtomicLong lastSubmittedSequence = new AtomicLong(-1L);

    /**
     * A request is left to its own thread for this long before the recovery sweeper will resume it. Here the
     * hand-off to the engine is an in-memory call, so a request only gets this old if that call threw.
     */
    private static final Duration INTENT_STALE_AFTER = Duration.ofSeconds(30);

    public VortexExchangeNode(final SymbolConfig symbol, final byte[] jwtSecret,
                              final int rateLimitPerSecond, final int wsQueueCapacity) {
        this(symbol, jwtSecret, rateLimitPerSecond, wsQueueCapacity, UnaryOperator.identity());
    }

    /**
     * @param orderLogDecorator wraps the hand-off to the matching engine (this node's "order log"), so tests can
     *                          make it fail the way a real log write can
     */
    VortexExchangeNode(final SymbolConfig symbol, final byte[] jwtSecret,
                       final int rateLimitPerSecond, final int wsQueueCapacity,
                       final UnaryOperator<Consumer<OrderCommandMessage>> orderLogDecorator) {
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

        final InMemoryIdempotencyStore idempotencyStore = new InMemoryIdempotencyStore();
        this.gateway = new ApiGatewayPipeline(
                jwtVerifier,
                new SlidingWindowRateLimiter(rateLimitPerSecond, 1_000L),
                idempotencyStore,
                new InMemoryOrderIdAllocator(),
                riskService,
                orderLogDecorator.apply(this::dispatchToMatchingEngine),
                Duration.ofMinutes(5));
        this.intentRecovery = new PendingIntentRecovery(gateway, idempotencyStore, INTENT_STALE_AFTER, 256,
                Duration.ofSeconds(1));

        this.matchingEngine.start();
        this.intentRecovery.start();
    }

    /**
     * Credits funds into both the settlement ledger and the hot pre-trade risk store, each at most once per
     * {@code eventId}, so a repeated deposit event cannot make the two disagree.
     */
    public void deposit(final String eventId, final long accountId, final String asset, final long amount) {
        ledger.deposit(eventId, accountId, asset, amount);
        riskHoldStore.creditAvailableOnce(eventId, accountId, asset, amount);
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

    /**
     * Runs one recovery sweep as if {@code INTENT_STALE_AFTER} had already passed, resuming every request that
     * is still unfinished. Returns how many were resumed.
     */
    int recoverPendingIntentsNow() {
        return intentRecovery.runOnce(System.currentTimeMillis() + INTENT_STALE_AFTER.toMillis());
    }

    public PendingIntentRecovery intentRecovery() {
        return intentRecovery;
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

    /**
     * The book as of the last command the engine has finished. Callers wait for their command first
     * ({@link #awaitDrained}); the view is told here that nothing more is coming for it, because in one
     * process there is no "next diff" to prove a command complete (see {@link L2OrderBookView}).
     */
    public L2OrderBookView.DepthSnapshot depthSnapshot(final int maxDepth) {
        // Wait for every command submitted so far, then fold in only those: a command submitted meanwhile may be
        // half way through its diffs, and settle() would show it half applied (third review L3).
        final long completed = lastSubmittedSequence.get();
        if (completed >= 0L) {
            matchingEngine.awaitProcessed(completed);
        }
        l2View.settleThrough(completed);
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
            final var result = riskHoldStore.applyTrade(trade.symbolId, trade.tradeId, trade.buyOrderId,
                    trade.sellOrderId, trade.buyerAccountId, trade.sellerAccountId, symbol.quoteAsset(),
                    symbol.baseAsset(), notional, trade.quantity);
            if (!result.applied()) {
                // In one process every trade is new and the next in line; anything else means the two books
                // have already diverged, and carrying on would only hide where.
                throw new IllegalStateException("trade " + trade.tradeId + " was not applied to the risk store: "
                        + result);
            }
        }

        /**
         * When an order reaches a final state, whatever is left of its hold was never spent:
         * cancel, IOC/market remainder, engine reject, or price improvement on a full fill.
         * Release it in both books so neither keeps funds locked forever.
         */
        @Override
        public void onOrderEvent(final OrderEvent event) {
            if (event.side == null
                    || !HoldReleaseRule.releasesHold(event.status.name(), event.rejectReason.name())) {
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
        intentRecovery.close();
        matchingEngine.close();
    }
}
