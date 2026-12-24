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
import static org.junit.jupiter.api.Assertions.assertFalse;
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

    /**
     * The repository's deferred path with PostgreSQL replaced by two variables, its start time and the event
     * rows it still has, behind the real {@link DurabilityBarrier}. {@code afterHold} runs after each applied
     * hold, so a test can let the server crash at an exact point of the batch.
     */
    private static final class SimulatedServerLedger implements SettlementLedger {
        private final DurabilityBarrier barrier = new DurabilityBarrier();
        private final List<String> calls;
        private final java.util.Set<String> rowsOnServer = new java.util.HashSet<>();
        private String serverStartTime = "2026-12-21 08:00:00+00";
        private java.util.function.Consumer<String> afterHold = eventId -> { };

        SimulatedServerLedger(final List<String> calls) {
            this.calls = calls;
        }

        /** PostgreSQL crashed and recovered: a new start time, and every commit not yet on disk is gone. */
        void crashAndRecover() {
            serverStartTime = "2026-12-21 08:05:00+00";
            rowsOnServer.clear();
        }

        @Override
        public boolean placeHold(final String eventId, final long orderId, final long accountId, final String asset,
                                 final long amount) throws SQLException {
            barrier.observe(serverStartTime); // first round trip of the deferred transaction
            rowsOnServer.add(eventId);        // its asynchronous commit
            barrier.committed(eventId);
            calls.add("deferred hold " + eventId);
            afterHold.accept(eventId);
            return true;
        }

        @Override
        public void flush() throws SQLException {
            calls.add("deferred flush");
            barrier.flush((eventIds, check) -> {
                long found = 0;
                for (final String id : eventIds) {
                    found += rowsOnServer.contains(id) ? 1 : 0;
                }
                check.verify(serverStartTime, found);
                calls.add("synchronous commit");
            });
        }

        @Override
        public SettlementResult settleTrade(final TradeExecutedMessage trade, final SymbolConfig symbol) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long releaseRemaining(final String eventId, final long orderId) {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean deposit(final String eventId, final long accountId, final String asset, final long amount) {
            throw new UnsupportedOperationException();
        }
    }

    private static byte[] hold(final long orderId) {
        return VortexWireCodec.encodeOrderHold(
                new OrderHoldMessage("sym-1-hold-" + orderId, orderId, 42L, 1, "BUY", 900L, 1L));
    }

    private SettlementEventConsumer consumerOn(final SettlementLedger deferredLedger) {
        return new SettlementEventConsumer(kafka, TOPICS, deferredLedger, durable, Map.of(BTC_USD.symbolId(), BTC_USD),
                FundsCreditSink.NONE, failureHookRuns::incrementAndGet);
    }

    /** Records how the consumer groups events; refuses the event named {@code refuse}, as a database would. */
    private static final class GroupingLedger implements SettlementLedger {
        private final List<List<String>> groups = new ArrayList<>();
        private String refuse;

        @Override
        public void applyInOrder(final List<? extends LedgerEvent> events, final java.util.function.IntConsumer starting) {
            groups.add(events.stream().map(LedgerEvent::eventId).toList());
            for (int i = 0; i < events.size(); i++) {
                starting.accept(i);
                if (events.get(i).eventId().equals(refuse)) {
                    throw new OrderHoldException("refused " + refuse);
                }
            }
        }

        @Override
        public boolean placeHold(final String e, final long o, final long a, final String asset, final long amount) {
            throw new AssertionError("engine events go through applyInOrder");
        }

        @Override
        public SettlementResult settleTrade(final TradeExecutedMessage trade, final SymbolConfig symbol) {
            throw new AssertionError("engine events go through applyInOrder");
        }

        @Override
        public long releaseRemaining(final String eventId, final long orderId) {
            throw new AssertionError("engine events go through applyInOrder");
        }

        @Override
        public boolean deposit(final String eventId, final long accountId, final String asset, final long amount) {
            throw new AssertionError("deposits go to the durable ledger");
        }

        @Override
        public void flush() {
            groups.add(List.of("flush"));
        }
    }

    private static String loggedWhile(final Runnable action) {
        final java.util.logging.Logger log = java.util.logging.Logger.getLogger(SettlementEventConsumer.class.getName());
        final StringBuilder out = new StringBuilder();
        final java.util.logging.Handler handler = new java.util.logging.Handler() {
            @Override
            public void publish(final java.util.logging.LogRecord r) {
                out.append(r.getMessage()).append('\n');
            }

            @Override
            public void flush() {
            }

            @Override
            public void close() {
            }
        };
        log.addHandler(handler);
        try {
            action.run();
        } finally {
            log.removeHandler(handler);
        }
        return out.toString();
    }

    @Test
    void theEngineEventsOfAPollAreHandedToTheLedgerTogetherAndFlushedOnce() {
        final GroupingLedger grouping = new GroupingLedger();
        final SettlementEventConsumer consumer = consumerOn(grouping);
        deliver(List.of(Map.entry(EVENTS, hold(1)), Map.entry(EVENTS, hold(2)), Map.entry(EVENTS, hold(3))));
        runUntilApplied(consumer, 3);

        assertEquals(List.of(List.of("sym-1-hold-1", "sym-1-hold-2", "sym-1-hold-3"), List.of("flush")), grouping.groups);
        assertEquals(3L, consumer.appliedCount());
    }

    @Test
    void aRefusedEventInsideAPollIsNamedAndNothingIsCommitted() {
        final GroupingLedger grouping = new GroupingLedger();
        grouping.refuse = "sym-1-hold-2";
        final SettlementEventConsumer consumer = consumerOn(grouping);
        deliver(List.of(Map.entry(EVENTS, hold(1)), Map.entry(EVENTS, hold(2)), Map.entry(EVENTS, hold(3))));
        final String log = loggedWhile(consumer::run);

        assertTrue(log.contains("sym-1-hold-2") && log.contains("offset 1"), log);
        assertInstanceOf(OrderHoldException.class, consumer.failure());
        assertEquals(1L, consumer.appliedCount(), "only the event before the refused one");
        assertEquals(1, grouping.groups.size(), "no flush, so no offsets");
        assertEquals(1, failureHookRuns.get());
    }

    @Test
    void theEventsBeforeAnUnreadableRecordAreAppliedAndTheUnreadableOneIsNamed() {
        final GroupingLedger grouping = new GroupingLedger();
        final SettlementEventConsumer consumer = consumerOn(grouping);
        deliver(List.of(Map.entry(EVENTS, hold(1)), Map.entry(EVENTS, new byte[]{1, 2, 3})));
        final String log = loggedWhile(consumer::run);

        assertEquals(List.of(List.of("sym-1-hold-1")), grouping.groups);
        assertTrue(log.contains("offset 1"), log);
        assertInstanceOf(IllegalArgumentException.class, consumer.failure());
    }

    /**
     * The defect: PostgreSQL crashes and recovers after an event's deferred commit, the pool reconnects, the
     * flush "succeeds" on the new server, and the offsets are committed past an event that no longer exists.
     */
    @Test
    void aDatabaseRestartBetweenApplyAndFlushStopsTheConsumerAndCommitsNoOffsets() {
        final SimulatedServerLedger server = new SimulatedServerLedger(calls);
        server.afterHold = eventId -> {
            if (eventId.endsWith("-12")) {
                server.crashAndRecover();
            }
        };
        deliver(List.of(Map.entry(EVENTS, hold(11L)), Map.entry(EVENTS, hold(12L))));
        final SettlementEventConsumer consumer = consumerOn(server);

        assertTimeoutPreemptively(LIMIT, consumer::run);

        assertInstanceOf(IllegalStateException.class, consumer.failure());
        assertInstanceOf(SQLException.class, consumer.failure().getCause());
        assertTrue(consumer.failure().getCause().getMessage().contains("restarted"), consumer.failure().getCause().getMessage());
        assertEquals(List.of("deferred hold sym-1-hold-11", "deferred hold sym-1-hold-12", "deferred flush"), calls,
                "the flush transaction must not commit");
        assertEquals(0, kafka.commits.get(), "offsets must not move past events the crash lost");
        assertEquals(1, failureHookRuns.get());
    }

    @Test
    void aDatabaseRestartInTheMiddleOfABatchStopsAtTheNextEventBeforeItIsApplied() {
        final SimulatedServerLedger server = new SimulatedServerLedger(calls);
        server.afterHold = eventId -> {
            if (eventId.endsWith("-21")) {
                server.crashAndRecover();
            }
        };
        deliver(List.of(Map.entry(EVENTS, hold(21L)), Map.entry(EVENTS, hold(22L)), Map.entry(EVENTS, hold(23L))));
        final SettlementEventConsumer consumer = consumerOn(server);

        assertTimeoutPreemptively(LIMIT, consumer::run);

        assertInstanceOf(SQLException.class, consumer.failure().getCause());
        assertEquals(List.of("deferred hold sym-1-hold-21"), calls, "nothing is applied on the restarted server");
        assertTrue(server.rowsOnServer.isEmpty());
        assertEquals(0, kafka.commits.get());
        assertEquals(1L, consumer.appliedCount());
    }

    /** A crash recovery that keeps the postmaster (same start time) still loses the commits; counting finds out. */
    @Test
    void commitsLostWithoutAChangeOfStartTimeStopTheConsumerToo() {
        final SimulatedServerLedger server = new SimulatedServerLedger(calls);
        server.afterHold = eventId -> {
            if (eventId.endsWith("-32")) {
                server.rowsOnServer.remove("sym-1-hold-31");
            }
        };
        deliver(List.of(Map.entry(EVENTS, hold(31L)), Map.entry(EVENTS, hold(32L))));
        final SettlementEventConsumer consumer = consumerOn(server);

        assertTimeoutPreemptively(LIMIT, consumer::run);

        assertTrue(consumer.failure().getCause().getMessage().contains("1 of the 2 events"),
                consumer.failure().getCause().getMessage());
        assertEquals(0, kafka.commits.get());
    }

    @Test
    void anUndisturbedBatchIsVerifiedFlushedAndThenCommitted() {
        final SimulatedServerLedger server = new SimulatedServerLedger(calls);
        deliver(List.of(Map.entry(EVENTS, hold(41L)), Map.entry(EVENTS, hold(42L))));
        final SettlementEventConsumer consumer = consumerOn(server);

        runUntilApplied(consumer, 2);

        assertNull(consumer.failure());
        assertEquals(List.of("deferred hold sym-1-hold-41", "deferred hold sym-1-hold-42", "deferred flush",
                "synchronous commit", "kafka commit"), calls);
        assertEquals(2L, kafka.committed(Set.of(EVENTS)).get(EVENTS).offset());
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
            // Offsets first: the consumer's rebalance listener (StrictOffsets) reads them to decide where to start.
            kafka.updateBeginningOffsets(Map.of(FUNDS, 0L, EVENTS, 0L));
            kafka.updateEndOffsets(Map.of(FUNDS, 0L, EVENTS, 0L));
            kafka.rebalance(List.of(FUNDS, EVENTS));
            final Map<TopicPartition, Long> next = new HashMap<>();
            for (final Map.Entry<TopicPartition, byte[]> p : payloads) {
                final long offset = next.merge(p.getKey(), 1L, Long::sum) - 1L;
                kafka.addRecord(new ConsumerRecord<>(p.getKey().topic(), p.getKey().partition(), offset, "k", p.getValue()));
            }
        });
    }

    /**
     * The group has never committed and the topic no longer begins at offset 0: the events before it were never
     * applied to this ledger and are gone. Starting at "earliest" would silently skip them.
     */
    @Test
    void aFirstStartOnATruncatedTopicIsRefusedInsteadOfSkippingTheDeletedEvents() {
        kafka.schedulePollTask(() -> {
            kafka.updateBeginningOffsets(Map.of(FUNDS, 0L, EVENTS, 40L));
            kafka.updateEndOffsets(Map.of(FUNDS, 0L, EVENTS, 41L));
            kafka.rebalance(List.of(FUNDS, EVENTS));
            kafka.addRecord(new ConsumerRecord<>(EVENTS.topic(), 0, 40L, "k", deposit("never-applied", 1L)));
        });
        final SettlementEventConsumer consumer = consumerWith(FundsCreditSink.NONE);
        runUntilApplied(consumer, 1);

        final Throwable failure = consumer.failure();
        assertTrue(failure instanceof com.vortex.contracts.kafka.StrictOffsets.LogTruncatedException
                || failure.getCause() instanceof com.vortex.contracts.kafka.StrictOffsets.LogTruncatedException,
                String.valueOf(failure));
        assertEquals(0L, consumer.appliedCount());
        assertEquals(List.of(), calls);
        assertEquals(1, failureHookRuns.get());
        assertFalse(consumer.ready());
    }

    /** Ready means: partitions assigned (with a start that passed the checks) and a poll has returned since. */
    @Test
    void theConsumerIsReadyOnlyWhileItHoldsItsPartitionsAndPolls() throws Exception {
        final SettlementEventConsumer consumer = consumerWith(FundsCreditSink.NONE);
        assertFalse(consumer.ready(), "not started");
        deliver(List.of(Map.entry(FUNDS, deposit("dep-ready", 5L))));
        final Thread loop = new Thread(consumer, "settlement-consumer-ready-test");
        loop.start();
        assertTimeoutPreemptively(LIMIT, () -> {
            while (!consumer.ready()) {
                Thread.sleep(2L);
            }
        });
        consumer.stop();
        loop.join();
        assertFalse(consumer.ready(), "stopped");
        assertNull(consumer.failure());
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
