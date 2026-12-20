package com.vortex.marketdata;

import com.vortex.contracts.BookDiffMessage;
import com.vortex.contracts.SymbolCatalog;
import com.vortex.contracts.SymbolConfig;
import com.vortex.contracts.TopicNames;
import com.vortex.contracts.TradeExecutedMessage;
import com.vortex.contracts.VortexWireCodec;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.IntFunction;

/**
 * Feeds the market-data gateway from Kafka: every {@code orderbook.diffs} record updates that symbol's L2 view
 * and is pushed to subscribers, every {@code trades.executed} record is pushed as a trade print.
 *
 * <p>Market data is a view, not money. Each gateway instance reads the topics on its own (no consumer group,
 * nothing committed): it replays {@code orderbook.diffs} from the beginning to rebuild the book and starts
 * {@code trades.executed} at the end, because old prints are not state. While it is still catching up it
 * updates the views but pushes nothing, so subscribers never see history replayed as if it were live;
 * {@link #caughtUp()} turns true once every partition has reached the end offset it had at start.
 */
public final class MarketDataKafkaConsumer implements Runnable, AutoCloseable {
    private final KafkaConsumer<String, byte[]> consumer;
    private final TopicNames topics;
    private final IntFunction<L2OrderBookView> viewFor;
    private final IntFunction<String> symbolNameFor;
    private final Consumer<String> sink;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicLong diffs = new AtomicLong();
    private final AtomicLong trades = new AtomicLong();
    private final AtomicLong skippedUnknownSymbol = new AtomicLong();
    private volatile boolean caughtUp;
    private volatile Throwable failure;

    /** Single-symbol form: every diff must belong to {@code view}'s symbol. */
    public MarketDataKafkaConsumer(final String bootstrapServers, final String groupId, final TopicNames topics,
                                   final L2OrderBookView view, final Consumer<String> sink) {
        this(bootstrapServers, groupId, topics, id -> view, id -> null, sink);
    }

    /** Multi-symbol form: one view per configured symbol; records for unknown symbols are counted and skipped. */
    public MarketDataKafkaConsumer(final String bootstrapServers, final String groupId, final TopicNames topics,
                                   final SymbolCatalog catalog, final Map<Integer, L2OrderBookView> views,
                                   final Consumer<String> sink) {
        this(bootstrapServers, groupId, topics, views::get, id -> {
            final SymbolConfig cfg = catalog.byId(id);
            return cfg == null ? null : cfg.symbol();
        }, sink);
    }

    private MarketDataKafkaConsumer(final String bootstrapServers, final String groupId, final TopicNames topics,
                                    final IntFunction<L2OrderBookView> viewFor,
                                    final IntFunction<String> symbolNameFor, final Consumer<String> sink) {
        final Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        this.consumer = new KafkaConsumer<>(props);
        this.topics = topics;
        this.viewFor = viewFor;
        this.symbolNameFor = symbolNameFor;
        this.sink = sink;
    }

    @Override
    public void run() {
        running.set(true);
        try {
            final List<TopicPartition> diffPartitions = partitionsOf(topics.orderbookDiffs());
            final List<TopicPartition> tradePartitions = partitionsOf(topics.tradesExecuted());
            final List<TopicPartition> all = new ArrayList<>(diffPartitions);
            all.addAll(tradePartitions);
            consumer.assign(all);
            consumer.seekToBeginning(diffPartitions);
            consumer.seekToEnd(tradePartitions);
            final Map<TopicPartition, Long> target = new HashMap<>(consumer.endOffsets(diffPartitions));
            caughtUp = reached(target);

            while (running.get()) {
                final ConsumerRecords<String, byte[]> records = consumer.poll(Duration.ofMillis(50));
                final boolean live = caughtUp;
                for (final ConsumerRecord<String, byte[]> rec : records) {
                    if (rec.topic().equals(topics.orderbookDiffs())) {
                        onDiff(VortexWireCodec.decodeBookDiff(rec.value()), live);
                    } else {
                        onTrade(VortexWireCodec.decodeTradeExecuted(rec.value()), live);
                    }
                }
                if (!live) {
                    caughtUp = reached(target);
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

    private void onDiff(final BookDiffMessage d, final boolean live) {
        final L2OrderBookView view = viewFor.apply(d.symbolId());
        if (view == null) {
            skippedUnknownSymbol.incrementAndGet();
            return;
        }
        view.apply(d);
        diffs.incrementAndGet();
        if (live) {
            final StringBuilder sb = new StringBuilder(96).append("{\"type\":\"diff\"");
            appendSymbol(sb, d.symbolId());
            sb.append(",\"side\":\"").append(d.side()).append("\",\"price\":").append(d.price())
                    .append(",\"qty\":").append(d.newTotalQty()).append(",\"seq\":").append(d.sequence()).append('}');
            sink.accept(sb.toString());
        }
    }

    private void onTrade(final TradeExecutedMessage t, final boolean live) {
        trades.incrementAndGet();
        if (live) {
            final StringBuilder sb = new StringBuilder(128).append("{\"type\":\"trade\"");
            appendSymbol(sb, t.symbolId());
            sb.append(",\"tradeId\":").append(t.tradeId()).append(",\"price\":").append(t.price())
                    .append(",\"qty\":").append(t.quantity());
            if (t.aggressorSide() != null) {
                sb.append(",\"aggressor\":\"").append(t.aggressorSide()).append('"');
            }
            sb.append(",\"seq\":").append(t.sequence()).append('}');
            sink.accept(sb.toString());
        }
    }

    private void appendSymbol(final StringBuilder sb, final int symbolId) {
        final String name = symbolNameFor.apply(symbolId);
        if (name != null) {
            sb.append(",\"symbol\":\"").append(name).append('"');
        }
    }

    private List<TopicPartition> partitionsOf(final String topic) {
        final List<PartitionInfo> infos = consumer.partitionsFor(topic, Duration.ofSeconds(30));
        if (infos == null || infos.isEmpty()) {
            throw new IllegalStateException("topic has no partitions (not created yet?): " + topic);
        }
        final List<TopicPartition> out = new ArrayList<>(infos.size());
        for (final PartitionInfo info : infos) {
            out.add(new TopicPartition(topic, info.partition()));
        }
        return out;
    }

    private boolean reached(final Map<TopicPartition, Long> target) {
        for (final Map.Entry<TopicPartition, Long> e : target.entrySet()) {
            if (consumer.position(e.getKey()) < e.getValue()) {
                return false;
            }
        }
        return true;
    }

    /** True once the L2 views hold everything that was in the log when this consumer started. */
    public boolean caughtUp() {
        return caughtUp;
    }

    public long diffCount() {
        return diffs.get();
    }

    public long tradeCount() {
        return trades.get();
    }

    public long skippedUnknownSymbolCount() {
        return skippedUnknownSymbol.get();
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
