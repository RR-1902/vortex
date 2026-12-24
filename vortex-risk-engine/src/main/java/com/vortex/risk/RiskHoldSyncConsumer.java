package com.vortex.risk;

import com.vortex.contracts.HoldReleaseRule;
import com.vortex.contracts.OrderLifecycleMessage;
import com.vortex.contracts.SymbolConfig;
import com.vortex.contracts.TopicNames;
import com.vortex.contracts.TradeExecutedMessage;
import com.vortex.contracts.VortexWireCodec;
import com.vortex.contracts.kafka.KafkaContact;
import com.vortex.contracts.kafka.StrictOffsets;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Keeps the hot risk store (the balances the gateway checks before accepting an order) in step with what the
 * engine actually did, from the same ordered {@code settlement.events} stream the ledger consumes:
 * <ul>
 *   <li>{@code TRADE_EXECUTED} → spend both orders' holds and credit both sides ({@link BalanceHoldStore#applyTrade},
 *       at most once: the store keeps a permanent per-symbol high-water mark of trade ids, so a replay of any
 *       age is skipped). This relies on each symbol's trades arriving in trade-id order, which one ordered
 *       stream gives.</li>
 *   <li>terminal {@code ORDER_LIFECYCLE} → release the order's unspent hold (naturally idempotent: a second
 *       release finds no hold). Events about other commands are skipped: see {@link HoldReleaseRule}.</li>
 * </ul>
 * Holds themselves are placed by the gateway before the order is logged, so {@code ORDER_HOLD} is ignored here.
 *
 * <p><b>Fail-stop, loudly.</b> The store's answer is never discarded. A trade that is more than one id above
 * the symbol's last applied trade ({@link TradeGapException}), a credit beyond the balance limit
 * ({@link BalanceLimitExceededException}) and a hold that contradicts its account
 * ({@link RiskStoreInconsistentException}) each stop the loop at that record without committing its offset;
 * one ERROR line names the record, and {@link #failure()} holds the exception. The process must then exit.
 *
 * <p><b>One store call per poll</b> (ADR 0020). The records of a poll are applied together
 * ({@link BalanceHoldStore#applyInOrder}; in Redis one script, so one fsync under {@code appendfsync always},
 * instead of one per event). Every event is still decided on its own, by the same script; the store stops at the
 * first refusal, so the records before it are applied, and exactly those are committed before the loop stops.
 *
 * <p><b>Where it starts</b> is decided by {@link StrictOffsets} ({@code auto.offset.reset=none}): at the
 * group's committed offset, or at offset 0 on the group's first start; a log whose beginning was deleted is
 * refused, not skipped into.
 */
public final class RiskHoldSyncConsumer implements Runnable, AutoCloseable {
    private static final Logger LOG = System.getLogger(RiskHoldSyncConsumer.class.getName());
    private final Consumer<String, byte[]> consumer;
    private final StrictOffsets offsets;
    private final String topic;
    private final BalanceHoldStore store;
    private final Map<Integer, SymbolConfig> symbols;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicLong applied = new AtomicLong();
    private final AtomicLong tradesAlreadyApplied = new AtomicLong();
    private final AtomicLong tradesBelowMark = new AtomicLong();
    private volatile long lastBelowMarkWarning;
    private volatile Throwable failure;
    private volatile boolean polled;
    private final KafkaContact contact;

    public RiskHoldSyncConsumer(final String bootstrapServers, final String groupId, final TopicNames topics,
                                final BalanceHoldStore store, final Map<Integer, SymbolConfig> symbols) {
        this(kafkaConsumer(bootstrapServers, groupId), topics, store, symbols);
    }

    /** For tests: any {@link Consumer}, e.g. Kafka's {@code MockConsumer}. */
    RiskHoldSyncConsumer(final Consumer<String, byte[]> consumer, final TopicNames topics,
                         final BalanceHoldStore store, final Map<Integer, SymbolConfig> symbols) {
        this(consumer, topics, store, symbols, System::nanoTime);
    }

    /** For tests: with a clock, to show that readiness follows contact with Kafka. */
    RiskHoldSyncConsumer(final Consumer<String, byte[]> consumer, final TopicNames topics,
                         final BalanceHoldStore store, final Map<Integer, SymbolConfig> symbols,
                         final java.util.function.LongSupplier nanoClock) {
        this.contact = new KafkaContact(consumer, nanoClock);
        this.consumer = consumer;
        this.offsets = new StrictOffsets(consumer, "risk sync consumer");
        this.topic = topics.settlementEvents();
        this.store = store;
        this.symbols = Map.copyOf(symbols);
    }

    private static KafkaConsumer<String, byte[]> kafkaConsumer(final String bootstrapServers, final String groupId) {
        final Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        // "none": never reset silently. StrictOffsets decides where a group without an offset starts.
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "500");
        return new KafkaConsumer<>(props);
    }

    /**
     * Each poll's records are applied with <b>one store call</b> ({@link BalanceHoldStore#applyInOrder}: in Redis
     * one script, so one fsync, per poll instead of one per event; ADR 0020). The store stops at the first event
     * it refuses; the records before it are then applied, and only their offsets are committed before the loop
     * stops at the refused record. A record that cannot even be turned into an event (undecodable, unknown
     * symbol) is handled the same way: everything before it is applied and committed, and the loop stops at it.
     */
    @Override
    public void run() {
        running.set(true);
        ConsumerRecord<String, byte[]> current = null;
        try {
            consumer.subscribe(List.of(topic), offsets);
            while (running.get()) {
                final ConsumerRecords<String, byte[]> records = consumer.poll(Duration.ofMillis(50));
                polled = offsets.assigned();
                contact.afterPoll(polled, !records.isEmpty());
                if (records.isEmpty()) {
                    continue;
                }
                final Batch batch = new Batch();
                RuntimeException unreadable = null;
                for (final ConsumerRecord<String, byte[]> rec : records) {
                    try {
                        batch.add(rec, toEvent(rec.value()));
                    } catch (final RuntimeException e) {
                        unreadable = e;
                        current = rec;
                        break;
                    }
                }
                final List<BalanceHoldStore.SyncOutcome> outcomes = store.applyInOrder(batch.events);
                // Records before the first refused one, events and skipped records alike, are done.
                int done = 0;
                RuntimeException refused = null;
                for (int i = 0; i < batch.records.size(); i++) {
                    final int e = batch.eventIndex.get(i);
                    if (e >= 0) {
                        if (e >= outcomes.size()) {
                            refused = new IllegalStateException("the risk store stopped before event " + e
                                    + " without refusing an event");
                        } else {
                            refused = judge(batch.events.get(e), outcomes.get(e));
                        }
                        if (refused != null) {
                            current = batch.records.get(i);
                            break;
                        }
                    }
                    done++;
                    applied.incrementAndGet();
                }
                if (refused == null && unreadable == null) {
                    current = null;
                    consumer.commitSync();
                    continue;
                }
                commitBefore(current, done);
                throw refused != null ? refused : unreadable;
            }
        } catch (final WakeupException e) {
            if (running.get()) {
                fail(e, current);
            }
        } catch (final RuntimeException e) {
            fail(e, current);
        } finally {
            polled = false;
        }
    }

    /** The records of one poll, up to the first one that could not be read, and the events among them. */
    private static final class Batch {
        final List<ConsumerRecord<String, byte[]>> records = new ArrayList<>();
        /** Per record, the index of its event in {@link #events}, or -1 for a record that changes nothing here. */
        final List<Integer> eventIndex = new ArrayList<>();
        final List<BalanceHoldStore.SyncEvent> events = new ArrayList<>();

        void add(final ConsumerRecord<String, byte[]> rec, final BalanceHoldStore.SyncEvent event) {
            records.add(rec);
            if (event == null) {
                eventIndex.add(-1);
            } else {
                eventIndex.add(events.size());
                events.add(event);
            }
        }
    }

    /**
     * Commits the offset of {@code stoppedAt}, i.e. everything before it, once {@code done > 0} records of this
     * poll were applied. Best effort: if the commit fails, those records are delivered again after the restart,
     * and every one of them is found already applied.
     */
    private void commitBefore(final ConsumerRecord<String, byte[]> stoppedAt, final int done) {
        if (stoppedAt == null || done == 0) {
            return;
        }
        try {
            consumer.commitSync(Map.of(new TopicPartition(stoppedAt.topic(), stoppedAt.partition()),
                    new OffsetAndMetadata(stoppedAt.offset())));
        } catch (final RuntimeException e) {
            LOG.log(Level.WARNING, "could not commit the " + done + " records applied before the refused one; they "
                    + "will be delivered again and found already applied: " + e.getMessage());
        }
    }

    private void fail(final RuntimeException e, final ConsumerRecord<String, byte[]> rec) {
        failure = e;
        running.set(false);
        final String where = rec == null ? "outside a record (subscribe, poll or offset commit)"
                : "at " + rec.topic() + "-" + rec.partition() + " offset " + rec.offset();
        LOG.log(Level.ERROR, "Risk sync consumer stopped " + where + ": " + e.getMessage() + " The offset was not "
                + "committed; the record is delivered again on restart and is never skipped.", e);
    }

    /**
     * The store event a record stands for, or {@code null} for a record that changes nothing in the risk store.
     * Throws for a record that cannot be applied at all (undecodable, unknown symbol, impossible amounts).
     */
    private BalanceHoldStore.SyncEvent toEvent(final byte[] payload) {
        switch (VortexWireCodec.messageType(payload)) {
            case TRADE_EXECUTED -> {
                final TradeExecutedMessage t = VortexWireCodec.decodeTradeExecuted(payload);
                final SymbolConfig sym = symbols.get(t.symbolId());
                if (sym == null) {
                    throw new IllegalStateException("no SymbolConfig for symbolId " + t.symbolId());
                }
                return new BalanceHoldStore.SyncEvent.Trade(t.symbolId(), t.tradeId(), t.buyOrderId(),
                        t.sellOrderId(), t.buyerAccountId(), t.sellerAccountId(), sym.quoteAsset(), sym.baseAsset(),
                        Math.multiplyExact(t.price(), t.quantity()), t.quantity());
            }
            case ORDER_LIFECYCLE -> {
                final OrderLifecycleMessage ev = VortexWireCodec.decodeOrderLifecycle(payload);
                // released == false only means "no hold left" (released before, or spent to zero): that is the
                // idempotent case. A hold that contradicts its account is a refusal.
                return HoldReleaseRule.releasesHold(ev.status(), ev.rejectReason())
                        ? new BalanceHoldStore.SyncEvent.Release(ev.orderId()) : null;
            }
            default -> {
                return null; // holds are placed by the gateway; book diffs are market data
            }
        }
    }

    /** What the store's answer for one event means here: {@code null} to go on, or the reason to stop. */
    private RuntimeException judge(final BalanceHoldStore.SyncEvent event, final BalanceHoldStore.SyncOutcome outcome) {
        if (outcome.refusal() != null) {
            return outcome.refusal();
        }
        if (!(event instanceof BalanceHoldStore.SyncEvent.Trade t)) {
            return null;
        }
        final BalanceHoldStore.TradeResult result = outcome.trade();
        final String eventId = "sym-" + t.symbolId() + "-trade-" + t.tradeId();
        return switch (result.status()) {
            case APPLIED -> null;
            case ALREADY_APPLIED -> {
                tradesAlreadyApplied.incrementAndGet(); // a redelivery or a replay
                if (t.tradeId() < result.lastAppliedTradeId()) {
                    belowMark(t.symbolId(), t.tradeId(), result.lastAppliedTradeId());
                }
                yield null;
            }
            case MISMATCH -> new TradeMismatchException(t.symbolId(), t.tradeId());
            case INCONSISTENT -> new RiskStoreInconsistentException("RISK STORE INCONSISTENT: trade " + eventId
                    + " was NOT applied: a hold of order " + t.buyOrderId() + " or " + t.sellOrderId()
                    + " would spend more than its account has locked (Redis was written outside the scripts, or "
                    + "partly restored)");
            case GAP -> new TradeGapException(t.symbolId(), result.lastAppliedTradeId(), t.tradeId());
            case BALANCE_LIMIT_EXCEEDED -> new BalanceLimitExceededException("trade " + eventId + " was NOT applied "
                    + "to the risk store: crediting " + t.qty() + " " + t.baseAsset() + " to account "
                    + t.buyerAccountId() + " or " + t.notional() + " " + t.quoteAsset() + " to account "
                    + t.sellerAccountId() + " would take a balance above the account limit");
        };
    }

    /**
     * A trade id below the symbol's mark is skipped. That is what a replay looks like (the engine re-emits from its
     * snapshot), and also what a trade-id regression looks like until it reaches the mark, where the fingerprint
     * check stops it. Below the mark the two cannot be told apart from here, so it is counted and logged (at most
     * once a minute) with how far below the mark it is; the ledger, which compares every trade it has, stops at
     * the first one of a regression (LedgerEventMismatchException).
     */
    private void belowMark(final int symbolId, final long tradeId, final long mark) {
        tradesBelowMark.incrementAndGet();
        final long now = System.nanoTime();
        if (now - lastBelowMarkWarning > 60_000_000_000L || lastBelowMarkWarning == 0L) {
            lastBelowMarkWarning = now;
            LOG.log(Level.WARNING, "trade " + tradeId + " of symbol " + symbolId + " is " + (mark - tradeId)
                    + " ids below the last trade applied (" + mark + ") and was skipped as already applied. Expected "
                    + "after an engine restart (a replay); if the engine did not restart, its trade ids are being "
                    + "issued again (runbook 6.12). " + tradesBelowMark.get() + " such trades so far.");
        }
    }

    /** Trades skipped because their id is below the symbol's mark (not equal to it): see {@link #belowMark}. */
    public long tradesBelowMarkCount() {
        return tradesBelowMark.get();
    }

    public long appliedCount() {
        return applied.get();
    }

    /** Trades skipped because the store had already applied them (redeliveries and engine replays). */
    public long tradesAlreadyAppliedCount() {
        return tradesAlreadyApplied.get();
    }

    public Throwable failure() {
        return failure;
    }

    /**
     * True once the consumer holds its partition (with a start offset that passed {@link StrictOffsets}) and a
     * poll has returned since: it is connected to the group and reading. False again when it stops or loses
     * the assignment.
     */
    public boolean ready() {
        return polled && offsets.assigned() && failure == null && contact.recent();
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
