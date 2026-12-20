package com.vortex.app.service;

import com.vortex.contracts.TopicNames;
import com.vortex.contracts.SymbolCatalog;
import com.vortex.contracts.SymbolConfig;
import com.vortex.matching.eventsource.KafkaMatchingConsumerLoop;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;

import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Creates the deployment's Kafka topics with explicit settings and checks them, instead of relying on broker
 * auto-creation and broker defaults (a default {@code retention.ms} of 7 days would silently delete the log
 * the exchange is rebuilt from).
 *
 * <p>Two kinds of topic ({@link #plan}):
 * <ul>
 *   <li>{@code settlement.events} and {@code funds.commands} always have <b>exactly one partition</b>
 *       ({@link #singlePartitionTopics}); the others have {@code VORTEX_TOPIC_PARTITIONS}.</li>
 *   <li><b>Durable</b>, kept for ever ({@code retention.ms=-1}, {@code retention.bytes=-1},
 *       {@code cleanup.policy=delete}): {@code orders.inbound} (the engine replays it to rebuild the book),
 *       {@code settlement.events} and {@code funds.commands} (the ledger and the risk store are rebuilt from
 *       them), the dead-letter topic (evidence), and {@code orderbook.diffs} (market data rebuilds every book
 *       from offset 0; it therefore grows without bound, see ADR 0015).</li>
 *   <li><b>Notification</b>, kept 7 days: {@code trades.executed} and {@code orders.events}. Nothing is rebuilt
 *       from them.</li>
 * </ul>
 * Every topic gets {@code min.insync.replicas = min(2, replication factor)}.
 *
 * <p>{@link #provision} is idempotent: it creates what is missing and corrects configs that differ. It never
 * changes a partition count: orders are routed to an engine by {@code hash(symbol) % partitions}, so adding
 * partitions to a live topic would send a symbol's orders to a different partition than its history.
 */
public final class TopicProvisioner {
    public static final String RETENTION_MS = "retention.ms";
    public static final String RETENTION_BYTES = "retention.bytes";
    public static final String CLEANUP_POLICY = "cleanup.policy";
    public static final String MIN_ISR = "min.insync.replicas";
    public static final long NOTIFICATION_RETENTION_MS = 7L * 24 * 60 * 60 * 1000;

    private static final Logger LOG = System.getLogger(TopicProvisioner.class.getName());
    private static final long TIMEOUT_SECONDS = 30L;

    /** What one topic must look like. {@code durable}: the system of record, never deleted by retention. */
    public record TopicSpec(String name, int partitions, short replication, boolean durable,
                            Map<String, String> configs) {
    }

    private TopicProvisioner() {
    }

    /**
     * An existing topic does not have the layout the deployment needs (its partition count differs from the
     * plan, or two symbols share a partition). Nothing a retry can change: the provisioner fails at once.
     */
    public static final class TopicLayoutException extends IllegalStateException {
        private static final long serialVersionUID = 1L;

        public TopicLayoutException(final String message) {
            super(message);
        }
    }

    /** The largest partition count {@link #requireOnePartitionPerSymbol} suggests. */
    static final int MAX_SUGGESTED_PARTITIONS = 4_096;

    /**
     * Fails unless every configured symbol maps to its own partition of {@code orders.inbound}.
     *
     * <p>An order is written keyed by its symbol, so it lands on partition
     * {@code hash(symbol) % partitions}; the matching engine of a symbol reads exactly that partition
     * ({@link KafkaMatchingConsumerLoop#partitionFor}) and dead-letters every command whose symbol is not its
     * own. If two symbols hash to one partition, each engine reads the other's orders too: every order of
     * either symbol is processed by one engine and written to the dead-letter topic by the other, for ever.
     * Nothing is lost, but the DLQ fills with good orders and stops being evidence of anything.
     *
     * @param partitions the partition count of {@code orders.inbound}
     * @throws TopicLayoutException naming the symbols that collide and a partition count without collisions
     */
    public static void requireOnePartitionPerSymbol(final SymbolCatalog catalog, final String ordersInbound,
                                                    final int partitions) {
        final Map<Integer, List<String>> byPartition = symbolsByPartition(catalog, partitions);
        final List<String> collisions = new ArrayList<>();
        byPartition.forEach((partition, symbols) -> {
            if (symbols.size() > 1) {
                collisions.add(symbols + " -> partition " + partition);
            }
        });
        if (collisions.isEmpty()) {
            return;
        }
        int free = -1;
        for (int n = Math.max(partitions + 1, catalog.all().size()); n <= MAX_SUGGESTED_PARTITIONS; n++) {
            if (symbolsByPartition(catalog, n).values().stream().allMatch(s -> s.size() == 1)) {
                free = n;
                break;
            }
        }
        throw new TopicLayoutException("Refusing to start: with " + partitions + " partitions of " + ordersInbound
                + " these symbols share a partition: " + String.join("; ", collisions) + ". Each matching engine "
                + "reads the whole partition its symbol hashes to and dead-letters every command for another "
                + "symbol, so every order of these symbols would also be written to the DLQ by the other engine. "
                + (free > 0 ? "With " + free + " partitions no two of the configured symbols collide: for a new "
                + "deployment set " + TopicProvisionerMain.PARTITIONS_VAR + "=" + free + " before the topics are "
                + "first created. " : "No partition count up to " + MAX_SUGGESTED_PARTITIONS + " separates them. ")
                + "A topic that already holds orders cannot be repartitioned (a symbol's history would stay "
                + "behind in its old partition): give the colliding symbol a different name instead, or move to a "
                + "new topic set (VORTEX_TOPIC_SUFFIX) and migrate.");
    }

    /** Which configured symbols land on which partition, in configuration order. */
    static Map<Integer, List<String>> symbolsByPartition(final SymbolCatalog catalog, final int partitions) {
        if (partitions <= 0) {
            throw new IllegalArgumentException("partitions must be greater than zero, got: " + partitions);
        }
        final Map<Integer, List<String>> out = new java.util.TreeMap<>();
        for (final SymbolConfig symbol : catalog.all()) {
            out.computeIfAbsent(KafkaMatchingConsumerLoop.partitionFor(symbol.symbol(), partitions),
                    p -> new ArrayList<>()).add(symbol.symbol());
        }
        return out;
    }

    /** How many partitions an existing topic has. */
    public static int partitionCount(final Admin admin, final String topic)
            throws ExecutionException, InterruptedException, TimeoutException {
        final TopicDescription d = describeExisting(admin, List.of(topic)).get(topic);
        if (d == null) {
            throw new IllegalStateException("topic " + topic + " does not exist (run TopicProvisionerMain)");
        }
        return d.partitions().size();
    }

    public static List<TopicSpec> plan(final TopicNames topics, final int partitions, final int replication) {
        if (partitions <= 0) {
            throw new IllegalArgumentException("partitions must be greater than zero, got: " + partitions);
        }
        if (replication <= 0 || replication > Short.MAX_VALUE) {
            throw new IllegalArgumentException("replication factor must be between 1 and " + Short.MAX_VALUE
                    + ", got: " + replication);
        }
        final String minIsr = String.valueOf(Math.min(2, replication));
        final Map<String, String> keepForEver = new LinkedHashMap<>();
        keepForEver.put(RETENTION_MS, "-1");
        keepForEver.put(RETENTION_BYTES, "-1");
        keepForEver.put(CLEANUP_POLICY, "delete"); // never compact: the log is replayed record by record
        keepForEver.put(MIN_ISR, minIsr);
        final Map<String, String> keepAWeek = new LinkedHashMap<>(keepForEver);
        keepAWeek.put(RETENTION_MS, String.valueOf(NOTIFICATION_RETENTION_MS));

        final List<TopicSpec> plan = new ArrayList<>();
        for (final String name : List.of(topics.ordersInbound(), topics.ordersDlq(), topics.orderbookDiffs())) {
            plan.add(new TopicSpec(name, partitions, (short) replication, true, Map.copyOf(keepForEver)));
        }
        for (final String name : singlePartitionTopics(topics)) {
            plan.add(new TopicSpec(name, 1, (short) replication, true, Map.copyOf(keepForEver)));
        }
        for (final String name : List.of(topics.tradesExecuted(), topics.ordersEvents())) {
            plan.add(new TopicSpec(name, partitions, (short) replication, false, Map.copyOf(keepAWeek)));
        }
        return List.copyOf(plan);
    }

    /**
     * The topics that must have exactly one partition whatever {@code VORTEX_TOPIC_PARTITIONS} says:
     * {@code settlement.events} and {@code funds.commands}. The ledger applies them as one totally ordered
     * stream. With several partitions an {@code ORDER_HOLD} for one symbol could be consumed before the trade
     * on another symbol (or the deposit) that put the held funds into the account, and settlement would
     * fail-stop on a hold it cannot cover. The engine writes every settlement event to partition 0.
     */
    public static List<String> singlePartitionTopics(final TopicNames topics) {
        return List.of(topics.settlementEvents(), topics.fundsCommands());
    }

    /**
     * Fails unless each of {@link #singlePartitionTopics} has exactly one partition. Settlement and risk sync
     * call this before consuming: on a topic with more partitions their ordering assumption does not hold.
     */
    public static void requireSinglePartition(final Admin admin, final Collection<String> topics)
            throws ExecutionException, InterruptedException, TimeoutException {
        final Map<String, TopicDescription> existing = describeExisting(admin, topics);
        for (final String topic : topics) {
            final TopicDescription d = existing.get(topic);
            if (d == null) {
                throw new IllegalStateException("topic " + topic + " does not exist (run TopicProvisionerMain)");
            }
            if (d.partitions().size() != 1) {
                throw new IllegalStateException("Refusing to start: topic " + topic + " has " + d.partitions().size()
                        + " partitions and must have exactly 1. It is applied as one ordered stream; across "
                        + "partitions a hold can arrive before the trade or deposit that funds it. Kafka cannot "
                        + "remove partitions: recreate the topic with 1 partition (see docs/RUNBOOK.md).");
            }
        }
    }

    /**
     * Why {@code actual} does not keep its records for ever, as a list of human-readable problems; empty if it
     * does. A missing entry means the value could not be read, which is treated as a problem, not assumed fine.
     */
    public static List<String> retentionProblems(final String topic, final Map<String, String> actual) {
        final List<String> problems = new ArrayList<>();
        final String ms = actual.get(RETENTION_MS);
        if (!"-1".equals(ms)) {
            problems.add(topic + ": " + RETENTION_MS + " is " + ms + ", must be -1 (records older than that are "
                    + "deleted)");
        }
        final String bytes = actual.get(RETENTION_BYTES);
        if (!"-1".equals(bytes)) {
            problems.add(topic + ": " + RETENTION_BYTES + " is " + bytes + ", must be -1 (the oldest records are "
                    + "deleted once a partition is larger)");
        }
        final String policy = actual.get(CLEANUP_POLICY);
        if (!"delete".equals(policy)) {
            problems.add(topic + ": " + CLEANUP_POLICY + " is " + policy + ", must be delete (compaction removes "
                    + "all but the last record per key)");
        }
        return problems;
    }

    /** The config changes needed to turn {@code actual} into {@code wanted}: key to wanted value. */
    public static Map<String, String> configChanges(final Map<String, String> wanted,
                                                    final Map<String, String> actual) {
        final Map<String, String> changes = new LinkedHashMap<>();
        for (final Map.Entry<String, String> e : wanted.entrySet()) {
            if (!e.getValue().equals(actual.get(e.getKey()))) {
                changes.put(e.getKey(), e.getValue());
            }
        }
        return changes;
    }

    /**
     * Creates missing topics and corrects differing configs.
     *
     * @throws TopicLayoutException if an existing topic has a different partition count than planned
     */
    public static void provision(final Admin admin, final List<TopicSpec> plan)
            throws ExecutionException, InterruptedException, TimeoutException {
        final Map<String, TopicDescription> existing = describeExisting(admin, plan.stream().map(TopicSpec::name).toList());
        final List<NewTopic> toCreate = new ArrayList<>();
        for (final TopicSpec spec : plan) {
            final TopicDescription d = existing.get(spec.name());
            if (d == null) {
                toCreate.add(new NewTopic(spec.name(), spec.partitions(), spec.replication()).configs(spec.configs()));
            } else if (d.partitions().size() != spec.partitions()) {
                throw new TopicLayoutException("topic " + spec.name() + " has " + d.partitions().size()
                        + " partitions but the plan says " + spec.partitions() + ". Refusing to change it: "
                        + "orders are routed by hash(symbol) % partitions, so a different count sends a symbol to "
                        + "a partition that does not hold its history, and settlement.events / funds.commands "
                        + "must have exactly 1. For a symbol-partitioned topic set VORTEX_TOPIC_PARTITIONS to "
                        + d.partitions().size() + "; a single-partition topic has to be recreated.");
            }
        }
        for (final NewTopic topic : toCreate) {
            try {
                admin.createTopics(List.of(topic)).all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                LOG.log(Level.INFO, "created topic {0}: {1} partitions, replication {2}, {3}", topic.name(),
                        topic.numPartitions(), topic.replicationFactor(), topic.configs());
            } catch (final ExecutionException e) {
                if (!(e.getCause() instanceof TopicExistsException)) {
                    throw e;
                }
                // another provisioner created it between the describe and the create; its config is checked below
            }
        }

        final Map<String, Map<String, String>> actual = readConfigs(admin, plan.stream().map(TopicSpec::name).toList());
        final Map<ConfigResource, Collection<AlterConfigOp>> alterations = new HashMap<>();
        for (final TopicSpec spec : plan) {
            final Map<String, String> changes = configChanges(spec.configs(), actual.getOrDefault(spec.name(), Map.of()));
            if (changes.isEmpty()) {
                continue;
            }
            final List<AlterConfigOp> ops = new ArrayList<>();
            changes.forEach((k, v) -> ops.add(new AlterConfigOp(new ConfigEntry(k, v), AlterConfigOp.OpType.SET)));
            alterations.put(new ConfigResource(ConfigResource.Type.TOPIC, spec.name()), ops);
            LOG.log(Level.WARNING, "topic {0}: correcting configs {1} (was {2})", spec.name(), changes,
                    actual.get(spec.name()));
        }
        if (!alterations.isEmpty()) {
            admin.incrementalAlterConfigs(alterations).all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        }
    }

    /**
     * Everything wrong with the live topics compared with {@code plan}: missing topics, wrong partition counts,
     * and durable topics that do not keep their records for ever. Empty means the deployment is usable.
     */
    public static List<String> verify(final Admin admin, final List<TopicSpec> plan)
            throws ExecutionException, InterruptedException, TimeoutException {
        final List<String> names = plan.stream().map(TopicSpec::name).toList();
        final Map<String, TopicDescription> existing = describeExisting(admin, names);
        final List<String> problems = new ArrayList<>();
        final List<String> present = new ArrayList<>();
        for (final TopicSpec spec : plan) {
            final TopicDescription d = existing.get(spec.name());
            if (d == null) {
                problems.add(spec.name() + ": topic does not exist (run TopicProvisionerMain)");
            } else {
                present.add(spec.name());
                if (d.partitions().size() != spec.partitions()) {
                    problems.add(spec.name() + ": has " + d.partitions().size() + " partitions, expected "
                            + spec.partitions());
                }
            }
        }
        final Map<String, Map<String, String>> actual = readConfigs(admin, present);
        for (final TopicSpec spec : plan) {
            if (spec.durable() && actual.containsKey(spec.name())) {
                problems.addAll(retentionProblems(spec.name(), actual.get(spec.name())));
            }
        }
        return problems;
    }

    /** Which of {@code topics} do not exist yet. */
    public static List<String> missing(final Admin admin, final Collection<String> topics)
            throws ExecutionException, InterruptedException, TimeoutException {
        final Map<String, TopicDescription> existing = describeExisting(admin, topics);
        return topics.stream().filter(t -> !existing.containsKey(t)).toList();
    }

    /** The retention problems of one existing topic (see {@link #retentionProblems(String, Map)}). */
    public static List<String> retentionProblems(final Admin admin, final String topic)
            throws ExecutionException, InterruptedException, TimeoutException {
        return retentionProblems(topic, readConfigs(admin, List.of(topic)).getOrDefault(topic, Map.of()));
    }

    private static Map<String, TopicDescription> describeExisting(final Admin admin, final Collection<String> names)
            throws ExecutionException, InterruptedException, TimeoutException {
        final Map<String, TopicDescription> out = new HashMap<>();
        final var futures = admin.describeTopics(names).topicNameValues();
        for (final var e : futures.entrySet()) {
            try {
                out.put(e.getKey(), e.getValue().get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            } catch (final ExecutionException ex) {
                if (!(ex.getCause() instanceof UnknownTopicOrPartitionException)) {
                    throw ex;
                }
            }
        }
        return out;
    }

    private static Map<String, Map<String, String>> readConfigs(final Admin admin, final Collection<String> names)
            throws ExecutionException, InterruptedException, TimeoutException {
        if (names.isEmpty()) {
            return Map.of();
        }
        final List<ConfigResource> resources = names.stream()
                .map(n -> new ConfigResource(ConfigResource.Type.TOPIC, n)).toList();
        final Map<ConfigResource, Config> configs = admin.describeConfigs(resources).all()
                .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        final Map<String, Map<String, String>> out = new HashMap<>();
        configs.forEach((resource, config) -> {
            final Map<String, String> values = new HashMap<>();
            for (final ConfigEntry entry : config.entries()) {
                values.put(entry.name(), entry.value());
            }
            out.put(resource.name(), values);
        });
        return out;
    }
}
