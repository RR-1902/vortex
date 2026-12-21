package com.vortex.risk;

import com.vortex.contracts.OrderLifecycleMessage;
import com.vortex.contracts.SymbolConfig;
import com.vortex.contracts.TopicNames;
import com.vortex.contracts.TradeExecutedMessage;
import com.vortex.contracts.VortexWireCodec;
import com.vortex.risk.BalanceHoldStore.Balance;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** What the risk sync consumer does with the store's answers, on Kafka's {@link MockConsumer}. */
class RiskHoldSyncConsumerTest {
    private static final SymbolConfig BTC_USD = new SymbolConfig(1, "BTC-USD", "BTC", "USD", 100L, 1L);
    private static final TopicNames TOPICS = TopicNames.defaults();
    private static final TopicPartition EVENTS = new TopicPartition(TOPICS.settlementEvents(), 0);
    private static final Duration LIMIT = Duration.ofMinutes(2);
    private static final long BUYER = 10L, SELLER = 20L, BUY_ORDER = 101L, SELL_ORDER = 102L;

    private final MockConsumer<String, byte[]> kafka = new MockConsumer<>("none");
    private final AtomicInMemoryBalanceHoldStore store = new AtomicInMemoryBalanceHoldStore();

    private static byte[] trade(final long n) {
        final long id = ((long) BTC_USD.symbolId() << 40) | n;
        return VortexWireCodec.encodeTradeExecuted(new TradeExecutedMessage("sym-1-trade-" + id, id,
                BTC_USD.symbolId(), BUY_ORDER, SELL_ORDER, BUYER, SELLER, SELL_ORDER, BUY_ORDER, 100L, 1L, "BUY", 1L, n));
    }

    private static byte[] cancelled(final long orderId, final long accountId) {
        return VortexWireCodec.encodeOrderLifecycle(new OrderLifecycleMessage("sym-1-seq-9-ord-" + orderId
                + "-CANCELLED", orderId, accountId, BTC_USD.symbolId(), "BUY", "CANCELLED", "NONE", 100L, 10L, 0L,
                10L, 1L, 9L));
    }

    private void deliver(final byte[]... payloads) {
        kafka.schedulePollTask(() -> {
            kafka.updateBeginningOffsets(Map.of(EVENTS, 0L));
            kafka.updateEndOffsets(Map.of(EVENTS, (long) payloads.length));
            kafka.rebalance(List.of(EVENTS));
            kafka.seek(EVENTS, 0L);
            for (int i = 0; i < payloads.length; i++) {
                kafka.addRecord(new ConsumerRecord<>(EVENTS.topic(), 0, i, "BTC-USD", payloads[i]));
            }
        });
    }

    /** Runs the consumer until it has read {@code records} records or failed, then stops it. */
    private RiskHoldSyncConsumer run(final BalanceHoldStore target, final int records) {
        final RiskHoldSyncConsumer consumer =
                new RiskHoldSyncConsumer(kafka, TOPICS, target, Map.of(BTC_USD.symbolId(), BTC_USD));
        assertTimeoutPreemptively(LIMIT, () -> {
            final Thread loop = new Thread(consumer, "risk-sync-test");
            loop.start();
            while (consumer.appliedCount() < records && consumer.failure() == null && loop.isAlive()) {
                Thread.sleep(2L);
            }
            consumer.stop();
            loop.join();
        });
        return consumer;
    }

    private void fundAndHold() {
        assertTrue(store.creditAvailableOnce("d-usd", BUYER, "USD", 1_000L));
        assertTrue(store.creditAvailableOnce("d-btc", SELLER, "BTC", 10L));
        store.reserve(BUY_ORDER, BUYER, "USD", 1_000L);
        store.reserve(SELL_ORDER, SELLER, "BTC", 10L);
    }

    /**
     * The log holds trade 1 and trade 3: trade 2 was lost between them. The consumer must stop AT trade 3,
     * without applying it and without committing, and say what is missing.
     */
    @Test
    void aTradeGapStopsTheConsumerWithoutApplyingOrCommittingPastIt() {
        fundAndHold();
        deliver(trade(1), trade(3), trade(4));
        final RiskHoldSyncConsumer consumer = run(store, 3);

        final TradeGapException gap = assertInstanceOf(TradeGapException.class, consumer.failure());
        assertEquals((1L << 40) | 1L, gap.lastAppliedTradeId());
        assertEquals((1L << 40) | 3L, gap.tradeId());
        assertTrue(gap.getMessage().contains("TRADE GAP") && gap.getMessage().contains("NOT applied"), gap.getMessage());
        assertEquals(1L, consumer.appliedCount(), "only trade 1 was applied");
        assertEquals(new Balance(0L, 900L), store.getBalance(BUYER, "USD"), "trades 3 and 4 moved nothing");
        assertEquals(new Balance(100L, 0L), store.getBalance(SELLER, "USD"));
        assertNull(kafka.committed(Set.of(EVENTS)).get(EVENTS), "nothing may be committed past the gap");
        assertFalse(consumer.ready());
    }

    /** A redelivered trade is the store saying ALREADY_APPLIED: counted, not an error, and committed. */
    @Test
    void redeliveredTradesAreSkippedAndCounted() {
        fundAndHold();
        deliver(trade(1), trade(2), trade(2), trade(1), trade(3));
        final RiskHoldSyncConsumer consumer = run(store, 5);

        assertNull(consumer.failure());
        assertEquals(2L, consumer.tradesAlreadyAppliedCount());
        assertEquals(new Balance(0L, 700L), store.getBalance(BUYER, "USD"));
        assertEquals(5L, kafka.committed(Set.of(EVENTS)).get(EVENTS).offset());
    }

    /** H1 (third review): another trade under the last trade's id is a trade id issued twice: stop, uncommitted. */
    @Test
    void aDifferentTradeUnderTheLastTradesIdStopsTheConsumer() {
        fundAndHold();
        final long id = ((long) BTC_USD.symbolId() << 40) | 1L;
        final byte[] reissued = VortexWireCodec.encodeTradeExecuted(new TradeExecutedMessage("sym-1-trade-" + id, id,
                BTC_USD.symbolId(), BUY_ORDER, SELL_ORDER, BUYER, SELLER, SELL_ORDER, BUY_ORDER, 100L, 3L, "BUY", 1L, 1L));
        deliver(trade(1), reissued);
        final RiskHoldSyncConsumer consumer = run(store, 2);
        final TradeMismatchException e = assertInstanceOf(TradeMismatchException.class, consumer.failure());
        assertTrue(e.getMessage().contains("TRADE ID REUSED"), e.getMessage());
        assertEquals(1L, consumer.appliedCount());
        assertEquals(new Balance(0L, 900L), store.getBalance(BUYER, "USD"), "the reissued trade moved nothing");
        assertNull(kafka.committed(Set.of(EVENTS)).get(EVENTS));
    }

    /** Below the mark is counted on its own (a replay, or trade ids issued again before they reach the mark). */
    @Test
    void tradesBelowTheMarkAreCountedApartFromRedeliveriesOfTheMark() {
        fundAndHold();
        deliver(trade(1), trade(2), trade(2), trade(1), trade(3));
        final RiskHoldSyncConsumer consumer = run(store, 5);
        assertNull(consumer.failure());
        assertEquals(2L, consumer.tradesAlreadyAppliedCount());
        assertEquals(1L, consumer.tradesBelowMarkCount(), "trade 1 after trade 2");
    }

    /** A release the store reports as inconsistent must stop the consumer, not be swallowed. */
    @Test
    void aHoldThatContradictsItsAccountStopsTheConsumer() {
        final BalanceHoldStore broken = new Delegating(store) {
            @Override
            public ReleaseResult release(final long orderId, final long amount) {
                throw new RiskStoreInconsistentException("RISK STORE INCONSISTENT: hold:" + orderId
                        + " holds 500 but bal:10:USD has only 0 locked. Nothing was released.");
            }
        };
        deliver(cancelled(BUY_ORDER, BUYER), trade(1));
        final RiskHoldSyncConsumer consumer = run(broken, 2);

        assertInstanceOf(RiskStoreInconsistentException.class, consumer.failure());
        assertEquals(0L, consumer.appliedCount());
        assertNull(kafka.committed(Set.of(EVENTS)).get(EVENTS));
    }

    /** A trade the store refuses for the balance limit must stop the consumer with that reason. */
    @Test
    void aTradeRefusedForTheBalanceLimitStopsTheConsumer() {
        fundAndHold();
        assertTrue(store.creditAvailableOnce("d-big", SELLER, "USD",
                com.vortex.contracts.AmountLimits.MAX_ACCOUNT_BALANCE));
        deliver(trade(1));
        final RiskHoldSyncConsumer consumer = run(store, 1);

        final BalanceLimitExceededException e =
                assertInstanceOf(BalanceLimitExceededException.class, consumer.failure());
        assertTrue(e.getMessage().contains("NOT applied"), e.getMessage());
        assertEquals(new Balance(0L, 1_000L), store.getBalance(BUYER, "USD"));
    }

    /** Forwards everything; a test overrides the one call it wants to break. */
    private static class Delegating implements BalanceHoldStore {
        private final BalanceHoldStore inner;

        Delegating(final BalanceHoldStore inner) {
            this.inner = inner;
        }

        @Override
        public boolean creditAvailableOnce(final String eventId, final long accountId, final String asset,
                                           final long amount) {
            return inner.creditAvailableOnce(eventId, accountId, asset, amount);
        }

        @Override
        public Balance getBalance(final long accountId, final String asset) {
            return inner.getBalance(accountId, asset);
        }

        @Override
        public ReserveResult reserve(final long orderId, final long accountId, final String asset, final long amount) {
            return inner.reserve(orderId, accountId, asset, amount);
        }

        @Override
        public ReleaseResult release(final long orderId, final long amount) {
            return inner.release(orderId, amount);
        }

        @Override
        public TradeResult applyTrade(final int symbolId, final long tradeId, final long buyOrderId,
                                      final long sellOrderId, final long buyerAccountId, final long sellerAccountId,
                                      final String quoteAsset, final String baseAsset, final long notional,
                                      final long qty) {
            return inner.applyTrade(symbolId, tradeId, buyOrderId, sellOrderId, buyerAccountId, sellerAccountId,
                    quoteAsset, baseAsset, notional, qty);
        }
    }

    /**
     * L2 (third review): empty polls do not keep the consumer ready. With the broker unreachable its probe times out
     * and readiness lapses after the contact window; when the broker answers again it is ready again.
     */
    @Test
    void readinessLapsesWhenTheBrokerStopsAnsweringAndReturnsWhenItAnswers() throws Exception {
        final java.util.concurrent.atomic.AtomicBoolean unreachable = new java.util.concurrent.atomic.AtomicBoolean();
        final java.util.concurrent.atomic.AtomicLong clock = new java.util.concurrent.atomic.AtomicLong(1L);
        final MockConsumer<String, byte[]> broker = new MockConsumer<>("none") {
            @Override
            public synchronized Map<TopicPartition, Long> endOffsets(final java.util.Collection<TopicPartition> p,
                                                                     final Duration timeout) {
                if (unreachable.get()) {
                    throw new org.apache.kafka.common.errors.TimeoutException("broker unreachable");
                }
                return super.endOffsets(p, timeout);
            }
        };
        broker.schedulePollTask(() -> {
            broker.updateBeginningOffsets(Map.of(EVENTS, 0L));
            broker.updateEndOffsets(Map.of(EVENTS, 1L));
            broker.rebalance(List.of(EVENTS));
            broker.seek(EVENTS, 0L);
            broker.addRecord(new ConsumerRecord<>(EVENTS.topic(), 0, 0, "BTC-USD", cancelled(BUY_ORDER, BUYER)));
        });
        final RiskHoldSyncConsumer consumer = new RiskHoldSyncConsumer(broker, TOPICS, store,
                Map.of(BTC_USD.symbolId(), BTC_USD), clock::get);
        final Thread loop = new Thread(consumer, "risk-sync-contact-test");
        loop.start();
        try {
            assertTimeoutPreemptively(LIMIT, () -> {
                while (!consumer.ready()) {
                    Thread.sleep(2L);
                }
                unreachable.set(true);
                clock.addAndGet(Duration.ofSeconds(20).toNanos());
                Thread.sleep(200L); // polls keep returning nothing
                assertFalse(consumer.ready(), "20 s without an answer from the broker: not ready");
                unreachable.set(false);
                clock.addAndGet(Duration.ofSeconds(6).toNanos()); // the next probe is due
                while (!consumer.ready()) {
                    Thread.sleep(2L);
                }
            });
            assertNull(consumer.failure());
        } finally {
            consumer.stop();
            loop.join(10_000L);
        }
    }
}
