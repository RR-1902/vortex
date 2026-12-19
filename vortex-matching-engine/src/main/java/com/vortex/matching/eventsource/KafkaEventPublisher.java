package com.vortex.matching.eventsource;

import com.vortex.contracts.BookDiffMessage;
import com.vortex.contracts.OrderHoldMessage;
import com.vortex.contracts.OrderLifecycleMessage;
import com.vortex.contracts.TopicNames;
import com.vortex.contracts.TradeExecutedMessage;
import com.vortex.contracts.VortexWireCodec;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Properties;

/**
 * Idempotent Apache Kafka 4.4.0 producer adapter partitioning symbol streams by symbol key
 * to preserve strict FIFO order downstream.
 */
public final class KafkaEventPublisher implements EventPublisher {
    private final KafkaProducer<String, byte[]> producer;

    private final TopicNames topics;

    public KafkaEventPublisher(final String bootstrapServers) {
        this(bootstrapServers, TopicNames.defaults());
    }

    public KafkaEventPublisher(final String bootstrapServers, final TopicNames topics) {
        this.topics = topics;
        final Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        props.put(ProducerConfig.LINGER_MS_CONFIG, "1");
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, "32768");
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");
        this.producer = new KafkaProducer<>(props);
    }

    @Override
    public void publishTrade(final String symbol, final TradeExecutedMessage trade) {
        final byte[] payload = VortexWireCodec.encodeTradeExecuted(trade);
        producer.send(new ProducerRecord<>(topics.tradesExecuted(), symbol, payload));
        producer.send(new ProducerRecord<>(topics.settlementEvents(), symbol, payload));
    }

    @Override
    public void publishOrderLifecycle(final String symbol, final OrderLifecycleMessage event) {
        final byte[] payload = VortexWireCodec.encodeOrderLifecycle(event);
        producer.send(new ProducerRecord<>(topics.ordersEvents(), symbol, payload));
        producer.send(new ProducerRecord<>(topics.settlementEvents(), symbol, payload));
    }

    @Override
    public void publishOrderHold(final String symbol, final OrderHoldMessage hold) {
        producer.send(new ProducerRecord<>(topics.settlementEvents(), symbol, VortexWireCodec.encodeOrderHold(hold)));
    }

    @Override
    public void publishBookDiff(final String symbol, final BookDiffMessage diff) {
        producer.send(new ProducerRecord<>(topics.orderbookDiffs(), symbol, VortexWireCodec.encodeBookDiff(diff)));
    }

    @Override
    public void publishDlq(final String key, final byte[] rawPayload, final String reason) {
        final ProducerRecord<String, byte[]> record = new ProducerRecord<>(
                topics.ordersDlq(),
                null,
                key,
                rawPayload,
                List.of(new RecordHeader("dlq-reason", reason.getBytes(StandardCharsets.UTF_8))));
        producer.send(record);
    }

    @Override
    public void flush() {
        producer.flush();
    }

    @Override
    public void close() {
        producer.close(Duration.ofSeconds(5));
    }
}
