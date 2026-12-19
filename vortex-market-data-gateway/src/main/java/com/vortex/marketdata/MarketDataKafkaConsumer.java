package com.vortex.marketdata;

import com.vortex.contracts.BookDiffMessage;
import com.vortex.contracts.TopicNames;
import com.vortex.contracts.TradeExecutedMessage;
import com.vortex.contracts.VortexWireCodec;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * Feeds the market-data gateway from Kafka: every {@code orderbook.diffs} record updates the L2 view and is
 * pushed to subscribers, every {@code trades.executed} record is pushed as a trade print.
 *
 * <p>Market data is a view, not money: it starts from the beginning of the topics so a restarted gateway
 * rebuilds the full L2 book, and it commits nothing (each gateway instance replays independently).
 */
public final class MarketDataKafkaConsumer implements Runnable, AutoCloseable {
    private final KafkaConsumer<String, byte[]> consumer;
    private final TopicNames topics;
    private final L2OrderBookView view;
    private final Consumer<String> sink;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicLong diffs = new AtomicLong();
    private final AtomicLong trades = new AtomicLong();
    private volatile Throwable failure;

    public MarketDataKafkaConsumer(final String bootstrapServers, final String groupId, final TopicNames topics,
                                   final L2OrderBookView view, final Consumer<String> sink) {
        final Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        this.consumer = new KafkaConsumer<>(props);
        this.topics = topics;
        this.view = view;
        this.sink = sink;
    }

    @Override
    public void run() {
        running.set(true);
        consumer.subscribe(List.of(topics.orderbookDiffs(), topics.tradesExecuted()));
        try {
            while (running.get()) {
                final ConsumerRecords<String, byte[]> records = consumer.poll(Duration.ofMillis(50));
                for (final ConsumerRecord<String, byte[]> rec : records) {
                    if (rec.topic().equals(topics.orderbookDiffs())) {
                        final BookDiffMessage d = VortexWireCodec.decodeBookDiff(rec.value());
                        view.apply(d);
                        sink.accept("{\"type\":\"diff\",\"side\":\"" + d.side() + "\",\"price\":" + d.price()
                                + ",\"qty\":" + d.newTotalQty() + ",\"seq\":" + d.sequence() + "}");
                        diffs.incrementAndGet();
                    } else {
                        final TradeExecutedMessage t = VortexWireCodec.decodeTradeExecuted(rec.value());
                        sink.accept("{\"type\":\"trade\",\"tradeId\":" + t.tradeId() + ",\"price\":" + t.price()
                                + ",\"qty\":" + t.quantity() + "}");
                        trades.incrementAndGet();
                    }
                }
            }
        } catch (final WakeupException e) {
            if (running.get()) {
                failure = e;
            }
        } catch (final RuntimeException e) {
            failure = e;
        }
    }

    public long diffCount() {
        return diffs.get();
    }

    public long tradeCount() {
        return trades.get();
    }

    public Throwable failure() {
        return failure;
    }

    public void stop() {
        running.set(false);
        consumer.wakeup();
    }

    @Override
    public void close() {
        running.set(false);
        consumer.close(Duration.ofSeconds(5));
    }
}
