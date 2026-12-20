package com.vortex.settlement;

import com.vortex.contracts.FundsDepositMessage;
import com.vortex.contracts.OrderHoldMessage;
import com.vortex.contracts.SymbolConfig;
import com.vortex.contracts.TopicNames;
import com.vortex.contracts.TradeExecutedMessage;
import com.vortex.contracts.VortexWireCodec;
import com.vortex.settlement.DoubleEntryLedgerService.InsufficientFundsException;
import com.vortex.settlement.DoubleEntryLedgerService.SettlementResult;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The consumer's ordering and fail-stop rules, on Kafka's {@link MockConsumer} and the in-memory ledger. */
class SettlementEventConsumerTest {
    private static final SymbolConfig BTC_USD = new SymbolConfig(1, "BTC-USD", "BTC", "USD", 100L, 1L);
    private static final TopicNames TOPICS = TopicNames.defaults();
    private static final TopicPartition FUNDS = new TopicPartition(TOPICS.fundsCommands(), 0);
    private static final TopicPartition EVENTS = new TopicPartition(TOPICS.settlementEvents(), 0);
    private static final Duration LIMIT = Duration.ofSeconds(20);

    /** Counts offset commits, so "nothing was committed" does not depend on how the mock reports offsets. */
    private static final class CountingConsumer extends MockConsumer<String, byte[]> {
        private final AtomicInteger commits = new AtomicInteger();
        private final List<String> calls;

        CountingConsumer(final List<String> calls) {
            super("earliest");
            this.calls = calls;
        }

        @Override
        public synchronized void commitSync() {
            commits.incrementAndGet();
            calls.add("kafka commit");
            super.commitSync();
        }
    }

    /** A named view of the in-memory ledger behind the consumer's seam, recording the order of calls. */
    private static final class FakeLedger implements SettlementLedger {
        private final DoubleEntryLedgerService ledger;
        private final List<String> calls;
        private final String name;
        private boolean flushFails;

        FakeLedger(final String name, final DoubleEntryLedgerService ledger, final List<String> calls) {
            this.name = name;
            this.ledger = ledger;
            this.calls = calls;
        }

        @Override
        public void flush() throws SQLException {
            calls.add(name + " flush");
            if (flushFails) {
                throw new SQLException("disk full");
            }
        }

        @Override
        public boolean deposit(final String eventId, final long accountId, final String asset, final long amount) {
            final int before = ledger.processedEventCount();
            ledger.deposit(eventId, accountId, asset, amount);
            final boolean applied = ledger.processedEventCount() > before;
            calls.add(name + " deposit " + eventId + (applied ? "" : " duplicate"));
            return applied;
        }

        @Override
        public boolean placeHold(final String eventId, final long orderId, final long accountId, final String asset,
                                 final long amount) {
            ledger.lockFunds(eventId, accountId, asset, amount);
            calls.add(name + " hold " + eventId);
            return true;
        }

        @Override
        public SettlementResult settleTrade(final TradeExecutedMessage trade, final SymbolConfig symbol) {
            return ledger.settleTrade(trade);
        }

        @Override
        public long releaseRemaining(final String eventId, final long orderId) {
            return 0L;
        }
    }

    private final List<String> calls = new ArrayList<>();
    /** Engine events go through "deferred", deposits through "durable"; both views share one set of books. */
    private final DoubleEntryLedgerService books = new DoubleEntryLedgerService(List.of(BTC_USD));
    private final FakeLedger durable = new FakeLedger("durable", books, calls);
    private final FakeLedger deferred = new FakeLedger("deferred", books, calls);
    private final CountingConsumer kafka = new CountingConsumer(calls);
    private final AtomicInteger failureHookRuns = new AtomicInteger();

    private SettlementEventConsumer consumerWith(final FundsCreditSink sink) {
        return new SettlementEventConsumer(kafka, TOPICS, deferred, durable, Map.of(BTC_USD.symbolId(), BTC_USD), sink,
                failureHookRuns::incrementAndGet);
    }

    /** Delivers the payloads in the first poll, in order, each on the partition given. */
    private void deliver(final List<Map.Entry<TopicPartition, byte[]>> payloads) {
        kafka.schedulePollTask(() -> {
            kafka.rebalance(List.of(FUNDS, EVENTS));
            kafka.updateBeginningOffsets(Map.of(FUNDS, 0L, EVENTS, 0L));
            final Map<TopicPartition, Long> next = new HashMap<>();
            for (final Map.Entry<TopicPartition, byte[]> p : payloads) {
                final long offset = next.merge(p.getKey(), 1L, Long::sum) - 1L;
                kafka.addRecord(new ConsumerRecord<>(p.getKey().topic(), p.getKey().partition(), offset, "k", p.getValue()));
            }
        });
    }

    private static byte[] deposit(final String eventId, final long amount) {
        return VortexWireCodec.encodeFundsDeposit(new FundsDepositMessage(eventId, 42L, "USD", amount, 1L));
    }

    /** Runs the consumer until it has applied {@code events} events, then stops it cleanly. */
    private void runUntilApplied(final SettlementEventConsumer consumer, final int events) {
        assertTimeoutPreemptively(LIMIT, () -> {
            final Thread loop = new Thread(consumer, "settlement-consumer-test");
            loop.start();
            while (consumer.appliedCount() < events && consumer.failure() == null && loop.isAlive()) {
                Thread.sleep(2L);
            }
            consumer.stop();
            loop.join();
        });
    }

    @Test
    void redeliveredDepositCreditsTheLedgerOnceAndTheSinkEveryTimeLedgerFirst() {
        final byte[] dep = deposit("dep-42-1", 1_000L);
        deliver(List.of(Map.entry(FUNDS, dep), Map.entry(FUNDS, dep)));
        final SettlementEventConsumer consumer = consumerWith((eventId, accountId, asset, amount) ->
                calls.add("sink " + eventId + " " + accountId + " " + asset + " " + amount));

        runUntilApplied(consumer, 2);

        assertNull(consumer.failure());
        assertEquals(List.of(
                "durable deposit dep-42-1", "sink dep-42-1 42 USD 1000",
                "durable deposit dep-42-1 duplicate", "sink dep-42-1 42 USD 1000",
                "deferred flush", "kafka commit"), calls);
        assertEquals(1_000L, books.getBalance(42L, "USD").available(), "ledger credited exactly once");
        assertEquals(2L, kafka.committed(Set.of(FUNDS)).get(FUNDS).offset(), "both deliveries committed");
        assertEquals(0, failureHookRuns.get());
    }

    @Test
    void sinkFailureStopsTheConsumerWithoutCommittingAndRunsTheHookOnce() {
        deliver(List.of(Map.entry(FUNDS, deposit("dep-42-2", 500L)), Map.entry(FUNDS, deposit("dep-42-3", 700L))));
        final IllegalStateException redisDown = new IllegalStateException("risk store unreachable");
        final SettlementEventConsumer consumer = consumerWith((eventId, accountId, asset, amount) -> {
            calls.add("sink " + eventId);
            throw redisDown;
        });

        assertTimeoutPreemptively(LIMIT, consumer::run); // returns by itself: the loop stops on the failure

        assertSame(redisDown, consumer.failure());
        assertEquals(List.of("durable deposit dep-42-2", "sink dep-42-2"), calls,
                "nothing after the failed event is applied");
        assertEquals(0, kafka.commits.get(), "the failed batch must not be committed");
        assertEquals(1, failureHookRuns.get());
        assertEquals(0L, consumer.appliedCount());
        // the ledger did record the deposit; redelivery will find it there and repeat only the credit
        assertEquals(500L, books.getBalance(42L, "USD").available());
    }

    @Test
    void ledgerFailureOnASettlementEventStopsTheConsumerWithoutCommitting() {
        final byte[] hold = VortexWireCodec.encodeOrderHold(new OrderHoldMessage("sym-1-hold-7", 7L, 42L, 1, "BUY", 900L, 1L));
        deliver(List.of(Map.entry(EVENTS, hold)));
        final SettlementEventConsumer consumer = consumerWith(FundsCreditSink.NONE);

        assertTimeoutPreemptively(LIMIT, consumer::run);

        assertInstanceOf(InsufficientFundsException.class, consumer.failure(), "a hold with no funds behind it");
        assertEquals(0, kafka.commits.get());
        assertEquals(1, failureHookRuns.get());
    }

    /**
     * The order of the two topics is causal, not a Kafka guarantee: the gateway can only accept an order once
     * the risk store has the funds, and the risk store gets them only after the ledger. The sink stands in for
     * that chain here by publishing the order's hold when the credit arrives.
     */
    @Test
    void holdForAnOrderPlacedAfterTheCreditFindsTheFundsInTheLedger() {
        final byte[] hold = VortexWireCodec.encodeOrderHold(new OrderHoldMessage("sym-1-hold-8", 8L, 42L, 1, "BUY", 900L, 1L));
        deliver(List.of(Map.entry(FUNDS, deposit("dep-42-4", 1_000L))));
        final SettlementEventConsumer consumer = consumerWith((eventId, accountId, asset, amount) -> {
            calls.add("sink " + eventId);
            kafka.addRecord(new ConsumerRecord<>(EVENTS.topic(), EVENTS.partition(), 0L, "BTC-USD", hold));
        });

        runUntilApplied(consumer, 2);

        assertNull(consumer.failure());
        assertEquals(List.of("durable deposit dep-42-4", "sink dep-42-4", "deferred flush", "kafka commit",
                "deferred hold sym-1-hold-8", "deferred flush", "kafka commit"), calls);
        assertEquals(100L, books.getBalance(42L, "USD").available());
        assertEquals(900L, books.getBalance(42L, "USD").locked());
        assertEquals(1L, kafka.committed(Set.of(EVENTS)).get(EVENTS).offset());
        assertEquals(0, failureHookRuns.get());
    }

    @Test
    void offsetsAreCommittedOnlyAfterTheLedgerFlushAndNotAtAllIfItFails() {
        deliver(List.of(Map.entry(FUNDS, deposit("dep-42-6", 1_000L))));
        deferred.flushFails = true;
        final SettlementEventConsumer consumer = consumerWith(FundsCreditSink.NONE);

        assertTimeoutPreemptively(LIMIT, consumer::run);

        assertInstanceOf(IllegalStateException.class, consumer.failure());
        assertEquals(List.of("durable deposit dep-42-6", "deferred flush"), calls);
        assertEquals(0, kafka.commits.get(), "a batch that is not on disk must not be committed in Kafka");
        assertEquals(1, failureHookRuns.get());
    }

    @Test
    void depositFrameOnTheEngineStreamIsRefused() {
        deliver(List.of(Map.entry(EVENTS, deposit("dep-42-5", 1_000L))));
        final SettlementEventConsumer consumer = consumerWith((eventId, accountId, asset, amount) ->
                calls.add("sink " + eventId));

        assertTimeoutPreemptively(LIMIT, consumer::run);

        assertInstanceOf(IllegalStateException.class, consumer.failure());
        assertTrue(calls.isEmpty(), "neither the ledger nor the risk store may be credited: " + calls);
        assertEquals(0, kafka.commits.get());
        assertEquals(1, failureHookRuns.get());
    }
}
