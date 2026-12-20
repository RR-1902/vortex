package com.vortex.gateway;

import com.vortex.contracts.OrderCommandMessage;
import com.vortex.contracts.TopicNames;
import com.vortex.contracts.VortexWireCodec;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;

/**
 * Writes accepted orders to {@code orders.inbound}, keyed by symbol so every order for one book lands on the
 * same partition (the one the symbol's matching engine reads).
 *
 * <p>{@link #accept} blocks until the broker acknowledges the write ({@code acks=all}, idempotent producer),
 * so the gateway's {@code 202 Accepted} means the order is durably in the log. Any failure is rethrown; the
 * gateway then answers 503 and keeps both the funds hold and the write-ahead intent, and the same command is
 * published again when the request is resumed (see {@link ApiGatewayPipeline}). Publishing a command twice is
 * therefore normal: the wire encoding is deterministic, so both records are byte-identical, and the matching
 * engine drops the second copy by order id.
 */
public final class KafkaOrderPublisher implements Consumer<OrderCommandMessage>, AutoCloseable {
    private final KafkaProducer<String, byte[]> producer;
    private final String topic;
    private final long timeoutMillis;

    public KafkaOrderPublisher(final String bootstrapServers, final TopicNames topics, final Duration ackTimeout) {
        final Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        props.put(ProducerConfig.LINGER_MS_CONFIG, "0"); // a client is waiting on every send
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, String.valueOf(Math.max(1_000L, ackTimeout.toMillis())));
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, String.valueOf(Math.max(1_000L, ackTimeout.toMillis())));
        this.producer = new KafkaProducer<>(props);
        this.topic = topics.ordersInbound();
        this.timeoutMillis = ackTimeout.toMillis();
    }

    @Override
    public void accept(final OrderCommandMessage order) {
        try {
            producer.send(new ProducerRecord<>(topic, order.symbol(), VortexWireCodec.encodeOrderCommand(order)))
                    .get(timeoutMillis, TimeUnit.MILLISECONDS);
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while logging order " + order.orderId(), e);
        } catch (final ExecutionException | TimeoutException e) {
            throw new IllegalStateException("order log write failed for order " + order.orderId(), e);
        }
    }

    @Override
    public void close() {
        producer.close(Duration.ofSeconds(5));
    }
}
