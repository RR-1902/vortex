package com.vortex.app.service;

import com.vortex.contracts.SymbolCatalog;
import com.vortex.contracts.SymbolConfig;
import com.vortex.contracts.TopicNames;
import com.vortex.matching.eventsource.KafkaMatchingConsumerLoop;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;

/**
 * Is the system quiet enough to rebuild the risk store from the ledger? Asked of Kafka through the admin API,
 * before the rebuild and again after it ({@link RiskStoreRebuildMain}).
 *
 * <p>Quiet means three things:
 * <ul>
 *   <li><b>The settlement and risk-sync consumers are stopped</b>: their groups have no members. A running risk
 *       sync would write to Redis while it is being rebuilt; a running settlement would move the ledger under
 *       the rebuild's feet and credit deposits into Redis.</li>
 *   <li><b>Both have consumed everything</b>: their committed offsets are at the end of every partition they
 *       read ({@code settlement.events} for both, {@code funds.commands} for settlement). Then the ledger
 *       reflects every event in the log, and risk sync, when it starts again, starts after them, which is
 *       exactly where a store rebuilt from that ledger stands. Events applied twice or not at all are both
 *       impossible.</li>
 *   <li><b>The engine has processed every order in the log</b>: each symbol's matching group has committed the
 *       end of its partition of {@code orders.inbound} (the engine commits only after its outputs are flushed).
 *       An order logged but not yet matched would, after the rebuild, reach the ledger with an
 *       {@code ORDER_HOLD} that Redis never reserved: its trades would credit the counterparty in Redis without
 *       taking anything from it.</li>
 * </ul>
 * What Kafka cannot show is whether a gateway is still taking orders. That is covered by reading every end
 * offset again after the rebuild: if {@code orders.inbound}, {@code settlement.events} or {@code funds.commands}
 * grew while the rebuild ran, the result is reported as not trustworthy.
 */
public final class QuietSystemCheck {
    private static final long TIMEOUT_SECONDS = 30L;

    /** What Kafka says about one consumer group. */
    record Group(String groupId, int members, Map<TopicPartition, Long> committed) {
    }

    /** One group that must be idle and caught up on these partitions; {@code checkMembers} false for assign() groups. */
    record Requirement(String groupId, String role, List<TopicPartition> partitions, boolean checkMembers) {
    }

    private QuietSystemCheck() {
    }

    /** The groups and partitions a rebuild requires to be idle and caught up, for this deployment. */
    static List<Requirement> requirements(final TopicNames topics, final SymbolCatalog catalog,
                                          final int inboundPartitions) {
        final List<Requirement> out = new ArrayList<>();
        out.add(new Requirement(SettlementServiceMain.groupId(topics), "settlement",
                List.of(new TopicPartition(topics.settlementEvents(), 0), new TopicPartition(topics.fundsCommands(), 0)),
                true));
        out.add(new Requirement(RiskSyncServiceMain.groupId(topics), "risk sync",
                List.of(new TopicPartition(topics.settlementEvents(), 0)), true));
        for (final SymbolConfig s : catalog.all()) {
            out.add(new Requirement(MatchingServiceMain.groupId(topics, s), "matching engine for " + s.symbol(),
                    List.of(new TopicPartition(topics.ordersInbound(),
                            KafkaMatchingConsumerLoop.partitionFor(s.symbol(), inboundPartitions))), false));
        }
        return out;
    }

    /**
     * Every reason the system is not quiet, one line each (empty: quiet). Pure: the inputs are what Kafka said.
     *
     * @param ends the end offset of every partition named by the requirements
     */
    static List<String> problems(final List<Requirement> requirements, final Map<String, Group> groups,
                                 final Map<TopicPartition, Long> ends) {
        final List<String> out = new ArrayList<>();
        for (final Requirement r : requirements) {
            final Group g = groups.getOrDefault(r.groupId(), new Group(r.groupId(), 0, Map.of()));
            if (r.checkMembers() && g.members() > 0) {
                out.add(r.role() + " is running: group " + r.groupId() + " has " + g.members() + " member(s). Stop "
                        + "the service (and wait for its group to empty) first");
            }
            for (final TopicPartition tp : r.partitions()) {
                final long end = ends.getOrDefault(tp, -1L);
                final Long committed = g.committed().get(tp);
                if (end < 0L) {
                    out.add(r.role() + ": the end offset of " + tp + " could not be read");
                } else if (committed == null ? end > 0L : committed != end) {
                    out.add(r.role() + " is behind on " + tp + ": committed " + (committed == null ? "nothing" : committed)
                            + ", log end " + end + (committed == null ? "" : " (" + (end - committed) + " records)")
                            + ". Let it catch up before stopping it");
                }
            }
        }
        return out;
    }

    /** End offsets of every partition of these topics, for the before/after comparison. */
    static Map<TopicPartition, Long> endOffsets(final Admin admin, final Collection<String> topics) throws Exception {
        final Map<TopicPartition, OffsetSpec> wanted = new HashMap<>();
        for (final var d : admin.describeTopics(topics).allTopicNames().get(TIMEOUT_SECONDS, TimeUnit.SECONDS).values()) {
            d.partitions().forEach(p -> wanted.put(new TopicPartition(d.name(), p.partition()), OffsetSpec.latest()));
        }
        final Map<TopicPartition, Long> out = new TreeMap<>((a, b) -> a.toString().compareTo(b.toString()));
        admin.listOffsets(wanted).all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .forEach((tp, info) -> out.put(tp, info.offset()));
        return out;
    }

    /** Reads the groups the requirements name. */
    static Map<String, Group> groups(final Admin admin, final List<Requirement> requirements) throws Exception {
        final List<String> ids = requirements.stream().map(Requirement::groupId).distinct().toList();
        final Map<String, ConsumerGroupDescription> described = admin.describeConsumerGroups(ids).all()
                .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        final Map<String, Group> out = new LinkedHashMap<>();
        for (final String id : ids) {
            final Map<TopicPartition, OffsetAndMetadata> committed = admin.listConsumerGroupOffsets(id)
                    .partitionsToOffsetAndMetadata().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            final Map<TopicPartition, Long> offsets = new HashMap<>();
            committed.forEach((tp, om) -> {
                if (om != null) {
                    offsets.put(tp, om.offset());
                }
            });
            final ConsumerGroupDescription d = described.get(id);
            out.put(id, new Group(id, d == null ? 0 : d.members().size(), offsets));
        }
        return out;
    }
}
