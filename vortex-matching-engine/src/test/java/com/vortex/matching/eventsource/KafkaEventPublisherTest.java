package com.vortex.matching.eventsource;

import com.vortex.contracts.BookDiffMessage;
import com.vortex.contracts.OrderHoldMessage;
import com.vortex.contracts.OrderLifecycleMessage;
import com.vortex.contracts.TopicNames;
import com.vortex.contracts.TradeExecutedMessage;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class KafkaEventPublisherTest {
    private static final String SYMBOL = "BTC-USD";
    private static final TopicNames TOPICS = TopicNames.defaults();

    private static final TradeExecutedMessage TRADE = new TradeExecutedMessage(
            "sym-1-trade-1", 1L, 1, 2L, 1L, 20L, 10L, 1L, 2L, 100_00L, 5L, "BUY", 1L, 1L);
    private static final OrderLifecycleMessage FILLED = new OrderLifecycleMessage(
            "sym-1-seq-1-ord-2-FILLED", 2L, 20L, 1, "BUY", "FILLED", "NONE", 100_00L, 5L, 5L, 0L, 1L, 1L);
    private static final OrderHoldMessage HOLD = new OrderHoldMessage("sym-1-hold-2", 2L, 20L, 1, "BUY", 500_00L, 1L);
    private static final BookDiffMessage DIFF = new BookDiffMessage(1, "SELL", 100_00L, 0L, 0, 1L, 1L);

    /** autoComplete = false: each send stays pending until the test completes or fails it, like a real broker ack. */
    private final List<Duration> closeTimeouts = new ArrayList<>();
    private final MockProducer<String, byte[]> producer =
            new MockProducer<>(false, null, new StringSerializer(), new ByteArraySerializer()) {
                @Override
                public void close(final Duration timeout) {
                    closeTimeouts.add(timeout);
                    super.close(timeout);
                }
            };
    private final KafkaEventPublisher publisher = new KafkaEventPublisher(producer, TOPICS);

    @Test
    void flushSucceedsWhenEverySendWasAcknowledged() {
        publisher.publishOrderHold(SYMBOL, HOLD);
        publisher.publishTrade(SYMBOL, TRADE);
        publisher.publishOrderLifecycle(SYMBOL, FILLED);
        publisher.publishBookDiff(SYMBOL, DIFF);
        publisher.publishDlq("k", new byte[]{1}, "decode_error");

        assertDoesNotThrow(publisher::flush);
        // hold 1 + trade 2 (trades + settlement) + lifecycle 2 (events + settlement) + diff 1 + dlq 1
        assertEquals(7, producer.history().size());
        assertTrue(producer.flushed());
    }

    @Test
    void aFailedSendMakesFlushThrowAndIsNeverForgotten() {
        publisher.publishOrderHold(SYMBOL, HOLD);
        publisher.publishTrade(SYMBOL, TRADE); // two sends: trades.executed, settlement.events

        final TimeoutException brokerError = new TimeoutException("Expiring 1 record(s): delivery.timeout.ms elapsed");
        assertTrue(producer.completeNext());             // hold acknowledged
        assertTrue(producer.completeNext());             // trades.executed copy acknowledged
        assertTrue(producer.errorNext(brokerError));     // settlement.events copy lost: the ledger would never see it

        final PublishFailedException first = assertThrows(PublishFailedException.class, publisher::flush);
        assertSame(brokerError, first.getCause());

        // Sticky: a later flush must not report success just because nothing new failed.
        assertSame(brokerError, assertThrows(PublishFailedException.class, publisher::flush).getCause());

        // And nothing more goes out: the engine has to stop, not carry on past the gap.
        final int sentBefore = producer.history().size();
        assertThrows(PublishFailedException.class, () -> publisher.publishTrade(SYMBOL, TRADE));
        assertThrows(PublishFailedException.class, () -> publisher.publishOrderLifecycle(SYMBOL, FILLED));
        assertThrows(PublishFailedException.class, () -> publisher.publishOrderHold(SYMBOL, HOLD));
        assertThrows(PublishFailedException.class, () -> publisher.publishBookDiff(SYMBOL, DIFF));
        assertThrows(PublishFailedException.class, () -> publisher.publishDlq("k", new byte[]{1}, "r"));
        assertEquals(sentBefore, producer.history().size());
    }

    @Test
    void onlyTheFirstFailureIsReported() {
        publisher.publishBookDiff(SYMBOL, DIFF);
        publisher.publishBookDiff(SYMBOL, DIFF);
        final TimeoutException first = new TimeoutException("first");
        producer.errorNext(first);
        producer.errorNext(new TimeoutException("second"));

        assertSame(first, assertThrows(PublishFailedException.class, publisher::flush).getCause());
    }

    @Test
    void anExceptionThrownBySendItselfIsAlsoAFailure() {
        final IllegalStateException closed = new IllegalStateException("Cannot perform operation after producer has been closed");
        producer.sendException = closed;

        assertSame(closed, assertThrows(PublishFailedException.class,
                () -> publisher.publishTrade(SYMBOL, TRADE)).getCause());

        producer.sendException = null; // even if the producer "recovers", the gap is still there
        assertSame(closed, assertThrows(PublishFailedException.class, publisher::flush).getCause());
    }

    /**
     * The log must never hold "trade 99, trade 101". Records sent after the one that failed are still in the
     * producer's buffer; a graceful close (or just leaving the producer running) would deliver them.
     */
    @Test
    void theFirstFailureAbortsTheProducerAtOnceSoNothingBufferedAfterItIsSent() {
        publisher.publishOrderHold(SYMBOL, HOLD);       // send 1
        publisher.publishTrade(SYMBOL, TRADE);          // sends 2 and 3
        publisher.publishOrderLifecycle(SYMBOL, FILLED); // sends 4 and 5: buffered behind the one that will fail
        assertTrue(closeTimeouts.isEmpty());
        assertFalse(publisher.failed());

        assertTrue(producer.completeNext());
        assertTrue(producer.errorNext(new TimeoutException("batch expired")));

        // Aborted from inside the callback, with a zero timeout: the only close that sends nothing more.
        assertEquals(List.of(Duration.ZERO), closeTimeouts);
        assertTrue(producer.closed());
        assertTrue(publisher.failed());

        // The later failures (the aborted batches report one each) do not close it again or change the cause.
        assertTrue(producer.errorNext(new IllegalStateException("Producer is closed forcefully.")));
        assertEquals(List.of(Duration.ZERO), closeTimeouts);

        // The owner's close() of a failed publisher is an abort too, never a flush.
        publisher.close();
        assertEquals(List.of(Duration.ZERO, Duration.ZERO), closeTimeouts);
        assertFalse(producer.flushed());
    }

    @Test
    void aSendThatThrowsAbortsTheProducerToo() {
        publisher.publishBookDiff(SYMBOL, DIFF); // buffered, not yet acknowledged
        producer.sendException = new IllegalStateException("buffer exhausted");
        assertThrows(PublishFailedException.class, () -> publisher.publishTrade(SYMBOL, TRADE));
        assertEquals(List.of(Duration.ZERO), closeTimeouts);
    }

    @Test
    void aHealthyPublisherIsClosedGracefully() {
        publisher.publishBookDiff(SYMBOL, DIFF);
        producer.completeNext();
        publisher.close();
        assertEquals(List.of(Duration.ofSeconds(5)), closeTimeouts);
    }

    @Test
    void theProducerNeverHasTwoRequestsInFlightAndKeepsItsOtherGuarantees() {
        final Properties config = KafkaEventPublisher.producerConfig("localhost:9092");
        assertEquals("1", config.get(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION));
        assertEquals("all", config.get(ProducerConfig.ACKS_CONFIG));
        assertEquals("true", config.get(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG));
    }
}
