package com.vortex.settlement;

import com.vortex.contracts.FundsDepositMessage;
import com.vortex.contracts.HoldReleaseRule;
import com.vortex.contracts.OrderHoldMessage;
import com.vortex.contracts.OrderLifecycleMessage;
import com.vortex.contracts.SymbolConfig;
import com.vortex.contracts.TopicNames;
import com.vortex.contracts.TradeExecutedMessage;
import com.vortex.contracts.VortexWireCodec;
import com.vortex.contracts.kafka.StrictOffsets;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Applies two streams to the PostgreSQL ledger.
 *
 * <p>The engine's ordered {@code settlement.events}:
 * <ul>
 *   <li>{@code ORDER_HOLD} → lock the order's funds ({@link PostgresSettlementRepository#placeHold}).</li>
 *   <li>{@code TRADE_EXECUTED} → double-entry settlement, shrinking both orders' holds.</li>
 *   <li>terminal {@code ORDER_LIFECYCLE} (FILLED / CANCELLED / REJECTED) → release what the order did not spend.
 *       Events about other commands (failed cancels, reused ids) are skipped: see {@link HoldReleaseRule}.</li>
 * </ul>
 * And {@code funds.commands}:
 * <ul>
 *   <li>{@code FUNDS_DEPOSIT} → commit the deposit in the ledger, <em>then</em> credit the risk store through
 *       {@link FundsCreditSink}. The gateway accepts an order only against funds in the risk store, so no
 *       {@code ORDER_HOLD} can exist before the ledger holds the money it locks. The credit is repeated on
 *       redelivery (the sink is idempotent), so a crash between the two steps does not lose it.</li>
 * </ul>
 * Delivery is at-least-once (offsets are committed after the batch is in the database); every operation is
 * idempotent on the event id, so redelivery after a crash cannot double-apply anything.
 *
 * <p><b>A poll is one database transaction</b> (docs/adr/0021): its engine events are handed to
 * {@link SettlementLedger#applyInOrder} together, which settles them at once if they are all new and ordinary, and
 * one by one otherwise. Every event is decided as if it had been applied alone.
 *
 * <p>Durability is paid once per poll batch, not once per event. The transactions commit without waiting for the disk
 * ({@link PostgresSettlementRepository#deferringDurability()}); after the batch the consumer flushes the
 * database and only then commits the Kafka offsets. The flush is a checked barrier, not just a disk write: it
 * fails if PostgreSQL restarted inside the batch, if any event of the batch is no longer recorded in the
 * database, or if a connection failed in between ({@link DurabilityBarrier}); the consumer then stops like on any
 * other error. A crash can therefore lose only events whose offsets were not committed, and those are delivered
 * again. Deposits are the exception: each one is committed durably
 * before the risk store is credited, because the credit is an effect outside the database.
 *
 * <p>Fail-stop: an event that cannot be applied stops the loop without committing its offset. It is never
 * skipped. The failure is logged at ERROR with the event's type and id, kept in {@link #failure()}, and the
 * {@code onFailure} hook runs once. Whoever wires this consumer into a process must make that hook end the
 * process with a non-zero exit status (and have a supervisor restart it): the consumer itself only stops its
 * loop, and a stopped consumer inside a live process is a silent stall.
 *
 * <p>Where it starts: at the group's committed offsets, or at offset 0 of both topics on the group's first
 * start. A topic whose beginning was deleted, or a committed offset the log no longer covers, is refused
 * ({@link StrictOffsets}, {@code auto.offset.reset=none}) instead of silently skipped into.
 */
public final class SettlementEventConsumer implements Runnable, AutoCloseable {
    private static final Logger LOG = System.getLogger(SettlementEventConsumer.class.getName());

    private final Consumer<String, byte[]> consumer;
    private final StrictOffsets offsets;
    private volatile boolean polled;
    private final String settlementTopic;
    private final String fundsTopic;
    private final SettlementLedger ledger;
    private final SettlementLedger durableLedger;
    private final Map<Integer, SymbolConfig> symbols;
    private final FundsCreditSink creditSink;
    private final Runnable onFailure;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicLong applied = new AtomicLong();
    private volatile Throwable failure;
    private final com.vortex.contracts.kafka.KafkaContact contact;
    /** The record being applied and what it decoded to; only read when reporting a failure. */
    private ConsumerRecord<String, byte[]> currentRecord;
    private String currentEvent;
    /** Engine events of the current poll that were decoded and not yet applied, with where each came from. */
    private final List<LedgerEvent> pending = new ArrayList<>();
    private final List<ConsumerRecord<String, byte[]>> pendingRecords = new ArrayList<>();
    private final List<String> pendingNames = new ArrayList<>();

    /** Without a risk store: deposits are recorded in the ledger only, and a failure is only recorded. */
    public SettlementEventConsumer(final String bootstrapServers, final String groupId, final TopicNames topics,
                                   final PostgresSettlementRepository repo, final Map<Integer, SymbolConfig> symbols) {
        this(bootstrapServers, groupId, topics, repo, symbols, FundsCreditSink.NONE, () -> {
        });
    }

    /**
     * @param creditSink called after each deposit is committed in the ledger; see {@link FundsCreditSink}
     * @param onFailure  run once, on the consumer thread, when the loop stops on an error; it must terminate the
     *                   process with a non-zero exit status (see the class comment)
     */
    public SettlementEventConsumer(final String bootstrapServers, final String groupId, final TopicNames topics,
                                   final PostgresSettlementRepository repo, final Map<Integer, SymbolConfig> symbols,
                                   final FundsCreditSink creditSink, final Runnable onFailure) {
        this(kafkaConsumer(bootstrapServers, groupId), topics, repo.deferringDurability(), repo, symbols,
                creditSink, onFailure);
    }

    /**
     * @param ledger        applies engine events; must be durable after {@link SettlementLedger#flush()}
     * @param durableLedger applies deposits; must be durable when {@code deposit} returns
     */
    SettlementEventConsumer(final Consumer<String, byte[]> consumer, final TopicNames topics,
                            final SettlementLedger ledger, final SettlementLedger durableLedger,
                            final Map<Integer, SymbolConfig> symbols,
                            final FundsCreditSink creditSink, final Runnable onFailure) {
        this(consumer, topics, ledger, durableLedger, symbols, creditSink, onFailure, System::nanoTime);
    }

    /** For tests: with a clock, to show that readiness follows contact with Kafka. */
    SettlementEventConsumer(final Consumer<String, byte[]> consumer, final TopicNames topics,
                            final SettlementLedger ledger, final SettlementLedger durableLedger,
                            final Map<Integer, SymbolConfig> symbols,
                            final FundsCreditSink creditSink, final Runnable onFailure,
                            final java.util.function.LongSupplier nanoClock) {
        this.contact = new com.vortex.contracts.kafka.KafkaContact(consumer, nanoClock);
        this.consumer = Objects.requireNonNull(consumer, "consumer must not be null");
        this.offsets = new StrictOffsets(consumer, "settlement consumer");
        this.settlementTopic = topics.settlementEvents();
        this.fundsTopic = topics.fundsCommands();
        this.ledger = Objects.requireNonNull(ledger, "ledger must not be null");
        this.durableLedger = Objects.requireNonNull(durableLedger, "durableLedger must not be null");
        this.symbols = Map.copyOf(symbols);
        this.creditSink = Objects.requireNonNull(creditSink, "creditSink must not be null");
        this.onFailure = Objects.requireNonNull(onFailure, "onFailure must not be null");
    }

    private static KafkaConsumer<String, byte[]> kafkaConsumer(final String bootstrapServers, final String groupId) {
        final Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        // "none": never reset silently. StrictOffsets decides where a group without an offset starts (offset 0,
        // and only if the log still begins there) and refuses a committed offset the log no longer covers.
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "500");
        return new KafkaConsumer<>(props);
    }

    @Override
    public void run() {
        running.set(true);
        try {
            consumer.subscribe(List.of(settlementTopic, fundsTopic), offsets);
            while (running.get()) {
                final ConsumerRecords<String, byte[]> records = consumer.poll(Duration.ofMillis(50));
                polled = offsets.assigned();
                contact.afterPoll(polled, !records.isEmpty());
                for (final ConsumerRecord<String, byte[]> rec : records) {
                    currentRecord = rec;
                    currentEvent = "undecoded event";
                    try {
                        accept(rec);
                    } catch (final RuntimeException e) {
                        applyPendingBefore(rec);
                        throw e;
                    }
                }
                applyPending();
                currentRecord = null;
                if (!records.isEmpty()) {
                    flushLedger(); // the whole batch on disk first; only then may Kafka forget it
                    consumer.commitSync();
                }
            }
        } catch (final WakeupException e) {
            if (running.get()) {
                fail(e);
            }
        } catch (final RuntimeException e) {
            fail(e); // stop rather than skip: an unapplied ledger event must never be committed past
        } finally {
            polled = false;
        }
    }

    /**
     * True once the consumer holds its partitions (with start offsets that passed {@link StrictOffsets}) and a
     * poll has returned since: it is in the group and reading. False again when it stops or loses the
     * assignment.
     */
    public boolean ready() {
        return polled && offsets.assigned() && failure == null && contact.recent();
    }

    private void fail(final RuntimeException e) {
        failure = e;
        running.set(false);
        final ConsumerRecord<String, byte[]> rec = currentRecord;
        final String where = rec == null
                ? "outside an event (poll, ledger flush or offset commit)"
                : "at " + currentEvent + " (" + rec.topic() + "-" + rec.partition() + " offset " + rec.offset() + ")";
        LOG.log(Level.ERROR, "Settlement consumer stopped " + where + ". The offset was not committed and the "
                + "event will be delivered again on restart; it is never skipped.", e);
        try {
            onFailure.run();
        } catch (final RuntimeException hookFailure) {
            LOG.log(Level.ERROR, "Settlement consumer onFailure hook threw", hookFailure);
        }
    }

    private void queue(final LedgerEvent event) {
        pending.add(event);
        pendingRecords.add(currentRecord);
        pendingNames.add(currentEvent);
    }

    /** Applies what is queued, in order. If it throws, the current record is the one that could not be applied. */
    private void applyPending() {
        if (pending.isEmpty()) {
            return;
        }
        final int[] at = {0};
        try {
            ledger.applyInOrder(pending, i -> {
                at[0] = i;
                currentRecord = pendingRecords.get(i);
                currentEvent = pendingNames.get(i);
            });
            at[0] = pending.size();
        } catch (final SQLException e) {
            throw new IllegalStateException("settlement failed; will retry from the last committed offset", e);
        } finally {
            applied.addAndGet(at[0]);
            pending.clear();
            pendingRecords.clear();
            pendingNames.clear();
        }
    }

    /** A record that cannot be accepted stops the consumer at it: the events before it are applied, as ever. */
    private void applyPendingBefore(final ConsumerRecord<String, byte[]> refused) {
        if (pending.isEmpty()) {
            return; // nothing before it, or it was one of the queued events that failed: already named
        }
        final String event = currentEvent;
        applyPending();
        currentRecord = refused;
        currentEvent = event;
    }

    /** Queues an engine event; applies a deposit at once, after everything queued before it. */
    private void accept(final ConsumerRecord<String, byte[]> rec) {
        final byte[] payload = rec.value();
        final VortexWireCodec.MessageType type = VortexWireCodec.messageType(payload);
        currentEvent = type.name();
        final boolean fromFundsTopic = fundsTopic.equals(rec.topic());
        if (fromFundsTopic != (type == VortexWireCodec.MessageType.FUNDS_DEPOSIT)) {
            // The engine never writes deposits and the funds topic carries nothing else. A frame on the wrong
            // topic means a producer is misconfigured; moving money on its word would be worse than stopping.
            throw new IllegalStateException(type + " is not accepted from topic " + rec.topic());
        }
        try {
            switch (type) {
                case ORDER_HOLD -> {
                    final OrderHoldMessage hold = VortexWireCodec.decodeOrderHold(payload);
                    currentEvent = type + " " + hold.eventId();
                    final SymbolConfig sym = symbol(hold.symbolId());
                    final String asset = "BUY".equals(hold.side()) ? sym.quoteAsset() : sym.baseAsset();
                    queue(new LedgerEvent.Hold(hold.eventId(), hold.orderId(), hold.accountId(), asset, hold.amount()));
                }
                case TRADE_EXECUTED -> {
                    final TradeExecutedMessage trade = VortexWireCodec.decodeTradeExecuted(payload);
                    currentEvent = type + " " + trade.eventId();
                    queue(new LedgerEvent.Trade(trade, symbol(trade.symbolId())));
                }
                case ORDER_LIFECYCLE -> {
                    final OrderLifecycleMessage ev = VortexWireCodec.decodeOrderLifecycle(payload);
                    currentEvent = type + " " + ev.eventId();
                    if (HoldReleaseRule.releasesHold(ev.status(), ev.rejectReason())) {
                        queue(new LedgerEvent.Release("sym-" + ev.symbolId() + "-release-" + ev.orderId(), ev.orderId()));
                    } else {
                        applied.incrementAndGet(); // nothing to do for the ledger
                    }
                }
                case FUNDS_DEPOSIT -> {
                    final FundsDepositMessage dep = VortexWireCodec.decodeFundsDeposit(payload);
                    applyPending();
                    currentRecord = rec;
                    currentEvent = type + " " + dep.eventId();
                    // Ledger first, durably. The return value is deliberately ignored: a redelivered deposit is
                    // already in the ledger, but the crash that caused the redelivery may have come before the credit.
                    durableLedger.deposit(dep.eventId(), dep.accountId(), dep.asset(), dep.amount());
                    creditSink.credit(dep.eventId(), dep.accountId(), dep.asset(), dep.amount());
                    applied.incrementAndGet();
                }
                default -> {
                    applied.incrementAndGet(); // book diffs and commands are not settlement events
                }
            }
        } catch (final SQLException e) {
            throw new IllegalStateException("settlement failed; will retry from the last committed offset", e);
        }
    }

    private void flushLedger() {
        try {
            ledger.flush();
        } catch (final SQLException e) {
            throw new IllegalStateException("ledger flush failed; will retry from the last committed offset", e);
        }
    }

    private SymbolConfig symbol(final int symbolId) {
        final SymbolConfig sym = symbols.get(symbolId);
        if (sym == null) {
            throw new IllegalStateException("no SymbolConfig for symbolId " + symbolId);
        }
        return sym;
    }

    /** Events applied since start (including redelivered ones, which are no-ops in the database). */
    public long appliedCount() {
        return applied.get();
    }

    /** Non-null if the loop stopped because of an error. */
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
