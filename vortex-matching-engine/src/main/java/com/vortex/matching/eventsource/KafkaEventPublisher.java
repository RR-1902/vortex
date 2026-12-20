package com.vortex.matching.eventsource;

import com.vortex.contracts.BookDiffMessage;
import com.vortex.contracts.OrderHoldMessage;
import com.vortex.contracts.OrderLifecycleMessage;
import com.vortex.contracts.TopicNames;
import com.vortex.contracts.TradeExecutedMessage;
import com.vortex.contracts.VortexWireCodec;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Idempotent Apache Kafka 4.4.0 producer adapter partitioning symbol streams by symbol key
 * to preserve strict FIFO order downstream.
 *
 * <p>Fail-stop (ADR 0012): the first send that Kafka reports as failed is remembered. From then on every
 * {@code publish*} and every {@link #flush()} throws {@link PublishFailedException}, so the caller can never
 * snapshot or commit past an event that was not written. The failure is never cleared: the process must restart.
 */
public final class KafkaEventPublisher implements EventPublisher {
    /**
     * Every symbol's settlement events go to one partition, so the stream is totally ordered across symbols.
     * The ledger needs that: an order's ORDER_HOLD may be funded by a trade or a release on a <em>different</em>
     * symbol. The risk store only makes those funds spendable after it has read the funding event from this
     * topic, so in a single partition the hold is always appended after its cause; with several partitions a
     * consumer could apply the hold first and find the money missing. See ADR 0016.
     */
    public static final int SETTLEMENT_PARTITION = 0;

    private final Producer<String, byte[]> producer;

    private final TopicNames topics;

    private final AtomicReference<Exception> firstFailure = new AtomicReference<>();
    /** One shared callback (runs on the producer's I/O thread): no allocation per send. */
    private final Callback recordFailure = (metadata, exception) -> {
        if (exception != null) {
            firstFailure.compareAndSet(null, exception);
        }
    };

    public KafkaEventPublisher(final String bootstrapServers) {
        this(bootstrapServers, TopicNames.defaults());
    }

    public KafkaEventPublisher(final String bootstrapServers, final TopicNames topics) {
        this(newProducer(bootstrapServers), topics);
    }

    /** For tests: any {@link Producer}, e.g. Kafka's {@code MockProducer}, to inject failed sends. */
    KafkaEventPublisher(final Producer<String, byte[]> producer, final TopicNames topics) {
        this.producer = producer;
        this.topics = topics;
    }

    private static Producer<String, byte[]> newProducer(final String bootstrapServers) {
        final Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        props.put(ProducerConfig.LINGER_MS_CONFIG, "1");
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, "32768");
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");
        return new KafkaProducer<>(props);
    }

    @Override
    public void publishTrade(final String symbol, final TradeExecutedMessage trade) {
        final byte[] payload = VortexWireCodec.encodeTradeExecuted(trade);
        send(new ProducerRecord<>(topics.tradesExecuted(), symbol, payload));
        send(new ProducerRecord<>(topics.settlementEvents(), SETTLEMENT_PARTITION, symbol, payload));
    }

    @Override
    public void publishOrderLifecycle(final String symbol, final OrderLifecycleMessage event) {
        final byte[] payload = VortexWireCodec.encodeOrderLifecycle(event);
        send(new ProducerRecord<>(topics.ordersEvents(), symbol, payload));
        send(new ProducerRecord<>(topics.settlementEvents(), SETTLEMENT_PARTITION, symbol, payload));
    }

    @Override
    public void publishOrderHold(final String symbol, final OrderHoldMessage hold) {
        send(new ProducerRecord<>(topics.settlementEvents(), SETTLEMENT_PARTITION, symbol, VortexWireCodec.encodeOrderHold(hold)));
    }

    @Override
    public void publishBookDiff(final String symbol, final BookDiffMessage diff) {
        send(new ProducerRecord<>(topics.orderbookDiffs(), symbol, VortexWireCodec.encodeBookDiff(diff)));
    }

    @Override
    public void publishDlq(final String key, final byte[] rawPayload, final String reason) {
        final ProducerRecord<String, byte[]> record = new ProducerRecord<>(
                topics.ordersDlq(),
                null,
                key,
                rawPayload,
                List.of(new RecordHeader("dlq-reason", reason.getBytes(StandardCharsets.UTF_8))));
        send(record);
    }

    private void send(final ProducerRecord<String, byte[]> record) {
        throwIfFailed();
        try {
            producer.send(record, recordFailure);
        } catch (final RuntimeException e) {
            // send() itself can throw (fenced or closed producer, buffer full past max.block.ms, oversized record).
            firstFailure.compareAndSet(null, e);
            throwIfFailed();
        }
    }

    private void throwIfFailed() {
        final Exception failure = firstFailure.get();
        if (failure != null) {
            throw new PublishFailedException("Outbound event was not written to Kafka; the engine must stop "
                    + "without snapshotting or committing, and replay after restart: " + failure, failure);
        }
    }

    @Override
    public void flush() {
        producer.flush(); // returns once every send so far has completed, successfully or not
        throwIfFailed();
    }

    @Override
    public void close() {
        producer.close(Duration.ofSeconds(5));
    }
}
