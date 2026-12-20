package com.vortex.app.service;

import com.vortex.contracts.FundsDepositMessage;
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

/**
 * Writes deposit commands to {@code funds.commands}, keyed by account id so one account's deposits stay in
 * order. {@link #publish} returns only after the broker acknowledged the write ({@code acks=all}, idempotent
 * producer) and throws otherwise.
 *
 * <p>The gateway never credits a balance itself. The settlement service consumes the command, commits it to
 * the PostgreSQL ledger and only then credits the Redis risk store (ADR 0014), so money is never spendable
 * before the ledger holds it. Publishing the same {@code eventId} twice is safe: both stores apply an event id
 * at most once.
 */
public final class FundsCommandPublisher implements AutoCloseable {
    /** Publishes one deposit command or throws; implemented here over Kafka and by fakes in tests. */
    @FunctionalInterface
    public interface Sink {
        void publish(FundsDepositMessage deposit);
    }

    private final KafkaProducer<String, byte[]> producer;
    private final String topic;
    private final long timeoutMillis;

    public FundsCommandPublisher(final String bootstrapServers, final TopicNames topics, final Duration ackTimeout) {
        final Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        props.put(ProducerConfig.LINGER_MS_CONFIG, "0");
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, String.valueOf(Math.max(1_000L, ackTimeout.toMillis())));
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, String.valueOf(Math.max(1_000L, ackTimeout.toMillis())));
        this.producer = new KafkaProducer<>(props);
        this.topic = topics.fundsCommands();
        this.timeoutMillis = ackTimeout.toMillis();
    }

    public void publish(final FundsDepositMessage deposit) {
        try {
            producer.send(new ProducerRecord<>(topic, String.valueOf(deposit.accountId()),
                    VortexWireCodec.encodeFundsDeposit(deposit))).get(timeoutMillis, TimeUnit.MILLISECONDS);
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while logging deposit " + deposit.eventId(), e);
        } catch (final ExecutionException | TimeoutException e) {
            throw new IllegalStateException("funds log write failed for deposit " + deposit.eventId(), e);
        }
    }

    @Override
    public void close() {
        producer.close(Duration.ofSeconds(5));
    }
}
