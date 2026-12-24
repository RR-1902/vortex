package com.vortex.app.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.vortex.contracts.SymbolCatalog;
import com.vortex.contracts.SymbolConfig;
import com.vortex.contracts.TopicNames;
import com.vortex.contracts.config.Env;
import com.vortex.gateway.RedisPerimeterClient;
import com.vortex.risk.RedisBalanceHoldStore;
import com.vortex.risk.rebuild.LedgerReader;
import com.vortex.risk.rebuild.LedgerState;
import com.vortex.risk.rebuild.RebuildPlan;
import com.vortex.risk.rebuild.RedisRebuildTarget;
import com.vortex.risk.rebuild.RiskStoreRebuild;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.common.TopicPartition;

import java.io.PrintStream;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.sql.Connection;
import java.sql.DriverManager;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * Rebuilds the Redis risk store from the PostgreSQL ledger after Redis was lost (runbook 6.3, ADR 0018).
 *
 * <pre>
 * docker compose --profile app --profile tools run --rm risk-rebuild                 # the real thing
 * docker compose --profile app --profile tools run --rm risk-rebuild \
 *     com.vortex.app.service.RiskStoreRebuildMain --dry-run                          # check, write nothing
 * </pre>
 *
 * <p><b>Refuses to run on a live system</b> ({@link QuietSystemCheck}): the settlement and risk-sync consumer
 * groups must have no members and both must have committed the end of everything they read, and every
 * symbol's engine must have committed the end of its input partition. The end offsets of the order, settlement
 * and funds topics are read again after the writes; if any moved, a gateway (or something else) was writing
 * while the rebuild ran, and the result is reported as untrustworthy (exit 3).
 *
 * <p><b>Refuses to overwrite</b>: if Redis already holds any key the rebuild would write, it lists them and
 * exits 4, unless {@code --force}; then it writes and reports each key it overwrote and how many held a
 * different value. {@code --force} exists to run the rebuild again over its own result (an interrupted run);
 * doing so changes nothing. It is not a way around emptying Redis.
 *
 * <p><b>Refuses an inconsistent ledger</b> (exit 2), before writing anything: an account whose {@code locked}
 * is not the sum of its open holds, holds without an account row, drift between balances and ledger entries,
 * or amounts Redis cannot hold ({@link RebuildPlan}).
 *
 * <p><b>Refuses state the ledger cannot account for</b> (exit 5), {@code --force} or not: a {@code hold:*} key
 * with no open order in the ledger, an idempotency key, a pending intent. They are what a Redis restored from an
 * old backup brings back, and a store rebuilt over them shows money the ledger lacks or reserves twice.
 *
 * <p>Prints one JSON report on stdout (logs on stderr). Exit status: 0 written (or checked, with
 * {@code --dry-run}), 1 an error (unreachable dependency, ...), 2 inconsistent ledger, 3 not quiet, 4 Redis
 * not empty, 5 Redis holds state the ledger cannot account for, 64 bad arguments.
 *
 * <p>Arguments (or environment): {@code --force} ({@code VORTEX_REBUILD_FORCE=true}), {@code --dry-run}
 * ({@code VORTEX_REBUILD_DRY_RUN=true}), {@code --batch-size N} ({@code VORTEX_REBUILD_BATCH_SIZE}, default
 * 1000), {@code --order-id-margin N} ({@code VORTEX_REBUILD_ORDER_ID_MARGIN}, default 0: the order-id sequence
 * is raised to the highest id in the ledger). Connections: {@code VORTEX_KAFKA_BOOTSTRAP}, {@code VORTEX_SYMBOLS},
 * {@code VORTEX_TOPIC_SUFFIX}, {@code VORTEX_DB_URL} / {@code VORTEX_DB_USER} / {@code VORTEX_DB_PASSWORD},
 * {@code VORTEX_REDIS_URL}: the same values as the services.
 */
public final class RiskStoreRebuildMain {
    static final int OK = 0;
    static final int FAILED = 1;
    static final int LEDGER_INCONSISTENT = 2;
    static final int NOT_QUIET = 3;
    static final int REDIS_NOT_EMPTY = 4;
    static final int FOREIGN_STATE = 5;
    static final int USAGE = 64;
    private static final int LISTED = 50;
    private static final Logger LOG = System.getLogger(RiskStoreRebuildMain.class.getName());
    private static final ObjectMapper JSON = new ObjectMapper();

    record Options(boolean force, boolean dryRun, int batchSize, long orderIdMargin) {
    }

    static final class UsageException extends RuntimeException {
        UsageException(final String message) {
            super(message);
        }
    }

    private RiskStoreRebuildMain() {
    }

    public static void main(final String[] args) {
        final int status = run(args, Env.system(), System.out);
        System.out.flush();
        System.exit(status);
    }

    static int run(final String[] args, final Env env, final PrintStream out) {
        final ObjectNode report = JSON.createObjectNode();
        int status;
        try {
            status = rebuild(options(args, env), env, report);
        } catch (final UsageException e) {
            report.put("error", e.getMessage());
            report.put("usage", "RiskStoreRebuildMain [--force] [--dry-run] [--batch-size N] [--order-id-margin N]");
            status = USAGE;
        } catch (final Exception e) {
            LOG.log(Level.ERROR, "risk store rebuild failed", e);
            report.put("error", e.toString());
            status = FAILED;
        }
        report.put("exitStatus", status);
        try {
            out.println(JSON.writerWithDefaultPrettyPrinter().writeValueAsString(report));
        } catch (final Exception e) {
            out.println("{\"exitStatus\":" + status + "}");
        }
        out.flush();
        return status;
    }

    static Options options(final String[] args, final Env env) {
        boolean force = env.getBoolean("VORTEX_REBUILD_FORCE", false);
        boolean dryRun = env.getBoolean("VORTEX_REBUILD_DRY_RUN", false);
        long batch = env.getLong("VORTEX_REBUILD_BATCH_SIZE", 1_000L);
        long margin = env.getLong("VORTEX_REBUILD_ORDER_ID_MARGIN", 0L);
        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--force" -> force = true;
                case "--dry-run" -> dryRun = true;
                case "--batch-size" -> batch = number(args, ++i, "--batch-size");
                case "--order-id-margin" -> margin = number(args, ++i, "--order-id-margin");
                default -> throw new UsageException("unknown argument: " + args[i]);
            }
        }
        if (batch <= 0L || batch > 100_000L) {
            throw new UsageException("the batch size must be between 1 and 100000, got " + batch);
        }
        if (margin < 0L) {
            throw new UsageException("the order id margin must not be negative, got " + margin);
        }
        return new Options(force, dryRun, (int) batch, margin);
    }

    private static long number(final String[] args, final int i, final String name) {
        if (i >= args.length) {
            throw new UsageException(name + " needs a number");
        }
        try {
            return Long.parseLong(args[i]);
        } catch (final NumberFormatException e) {
            throw new UsageException(name + " needs a number, got " + args[i]);
        }
    }

    private static int rebuild(final Options options, final Env env, final ObjectNode report) throws Exception {
        final long t0 = System.nanoTime();
        final String bootstrap = ServiceConfig.kafkaBootstrap(env);
        final SymbolCatalog catalog = ServiceConfig.symbols(env);
        final TopicNames topics = ServiceConfig.topics(env);
        final ServiceConfig.Db db = ServiceConfig.db(env);
        final String redisUrl = ServiceConfig.redisUrl(env);
        report.put("force", options.force());
        report.put("dryRun", options.dryRun());
        report.put("symbols", catalog.all().stream().map(SymbolConfig::symbol).collect(Collectors.joining(",")));
        final List<String> watched = List.of(topics.ordersInbound(), topics.settlementEvents(), topics.fundsCommands());

        try (Admin admin = TopicProvisionerMain.admin(bootstrap)) {
            // 1. Nothing may be running that writes to Redis or the ledger, and nothing may be in flight.
            final List<QuietSystemCheck.Requirement> required = QuietSystemCheck.requirements(topics, catalog,
                    TopicProvisioner.partitionCount(admin, topics.ordersInbound()));
            final Map<TopicPartition, Long> endsBefore = QuietSystemCheck.endOffsets(admin, watched);
            final List<String> notQuiet = QuietSystemCheck.problems(required, QuietSystemCheck.groups(admin, required),
                    endsBefore);
            report.set("logEnds", offsets(endsBefore));
            if (!notQuiet.isEmpty()) {
                notQuiet.forEach(p -> LOG.log(Level.ERROR, "not quiet: {0}", p));
                report.put("status", "NOT_QUIET");
                strings(report.putArray("notQuiet"), notQuiet);
                return NOT_QUIET;
            }

            // 2. The ledger, at one instant.
            final LedgerState ledger;
            try (Connection c = DriverManager.getConnection(db.url(), db.user(), db.password())) {
                ledger = LedgerReader.read(c, LedgerReader.Scope.everything(
                        catalog.all().stream().map(SymbolConfig::symbolId).collect(Collectors.toSet())));
            }
            LOG.log(Level.INFO, "ledger read: {0} balances, {1} open holds, {2} deposits, highest order id {3}",
                    ledger.accounts().size(), ledger.openHolds().size(), ledger.depositEventIds().size(),
                    String.valueOf(ledger.highestOrderId()));

            // 3. Plan, check Redis, write.
            final RiskStoreRebuild.Report result;
            try (RedisRebuildTarget redis = new RedisRebuildTarget(redisUrl, Duration.ofSeconds(60))) {
                result = RiskStoreRebuild.run(ledger, new RebuildPlan.Settings(Instant.now(),
                                RedisBalanceHoldStore.DEFAULT_ORDER_SEEN_TTL,
                                RedisPerimeterClient.DEFAULT_ORDER_SEQUENCE_KEY,
                                GatewayServiceMain.DEMO_ACCOUNT_SEQUENCE_KEY, options.orderIdMargin()),
                        redis, new RiskStoreRebuild.Options(options.force(), options.dryRun(), options.batchSize()));
                describe(report, result);
                if (result.status() == RiskStoreRebuild.Status.WRITTEN) {
                    // Keys the ledger did not produce: idempotency keys and intents, rate-limit windows, holds of
                    // requests that never reached the log. After a FLUSHALL there are none.
                    // Checked before writing (FOREIGN_STATE); counted again afterwards for the report.
                    final ObjectNode left = report.putObject("redisKeysNotFromTheLedger");
                    left.put("holdKeysBeyondThePlan", Math.max(0L, redis.count("hold:*") - result.counts().holds()));
                    left.put("idempotencyKeys", redis.count("idem:*"));
                }
            }
            for (final String w : result.warnings()) {
                LOG.log(Level.WARNING, w);
            }
            for (final String i : result.inconsistencies()) {
                LOG.log(Level.ERROR, "ledger inconsistent: {0}", i);
            }

            // 4. Was it quiet throughout?
            final Map<TopicPartition, Long> endsAfter = QuietSystemCheck.endOffsets(admin, watched);
            final List<String> afterwards = QuietSystemCheck.problems(required,
                    QuietSystemCheck.groups(admin, required), endsAfter);
            if (!endsAfter.equals(endsBefore)) {
                afterwards.add(0, "the logs grew while the rebuild ran (" + offsets(endsBefore) + " -> "
                        + offsets(endsAfter) + "): something was still writing orders, deposits or events");
            }
            report.put("durationMillis", (System.nanoTime() - t0) / 1_000_000L);
            if (!afterwards.isEmpty() && result.status() == RiskStoreRebuild.Status.WRITTEN) {
                afterwards.forEach(p -> LOG.log(Level.ERROR, "NOT QUIET DURING THE REBUILD: {0}", p));
                report.put("status", "NOT_QUIET_DURING_REBUILD");
                strings(report.putArray("notQuiet"), afterwards);
                return NOT_QUIET;
            }
            return switch (result.status()) {
                case WRITTEN, DRY_RUN -> {
                    LOG.log(Level.INFO, "risk store {0}: {1}", result.status() == RiskStoreRebuild.Status.WRITTEN
                            ? "rebuilt" : "checked (dry run, nothing written)", result.counts());
                    yield OK;
                }
                case LEDGER_INCONSISTENT -> LEDGER_INCONSISTENT;
                case TARGET_NOT_EMPTY -> {
                    LOG.log(Level.ERROR, "Redis already holds {0} of the keys the rebuild would write (first: {1}). "
                            + "Nothing was written. Empty Redis first (runbook 6.3, step 4). --force is only for "
                            + "running the rebuild again over its own result (runbook 6.3).",
                            result.present().size(), result.present().keySet().iterator().next());
                    yield REDIS_NOT_EMPTY;
                }
                case FOREIGN_STATE -> {
                    LOG.log(Level.ERROR, "Redis holds {0} item(s) the ledger cannot account for (first: {1}): holds "
                            + "with no open order in the ledger, idempotency keys or pending intents. A store "
                            + "rebuilt over them is wrong, so nothing was written, --force or not. Empty Redis "
                            + "first (runbook 6.3, step 4).", result.foreign().size(), result.foreign().get(0));
                    yield FOREIGN_STATE;
                }
            };
        }
    }

    private static void describe(final ObjectNode report, final RiskStoreRebuild.Report r) {
        report.put("status", r.status().name());
        final ObjectNode counts = report.putObject("written");
        counts.put("balances", r.counts().balances());
        counts.put("holds", r.counts().holds());
        counts.put("orderIdTombstones", r.counts().tombstones());
        counts.put("orderIdTombstonesAlreadyExpired", r.counts().tombstonesExpired());
        counts.put("tradeMarks", r.counts().marks());
        counts.put("tradeMarkFingerprints", r.counts().markFingerprints());
        counts.put("depositMarkers", r.counts().deposits());
        counts.put("sequenceFloors", r.counts().floors());
        report.put("orderIdFloor", r.orderIdFloor());
        report.put("batches", r.batches());
        strings(report.putArray("inconsistencies"), r.inconsistencies());
        strings(report.putArray("warnings"), r.warnings());
        final ObjectNode present = report.putObject("alreadyInRedis");
        present.put("keys", r.present().size());
        present.put("withADifferentValue", r.changed());
        final ObjectNode first = present.putObject("first" + LISTED);
        r.present().entrySet().stream().limit(LISTED).forEach(e -> first.put(e.getKey(), e.getValue()));
        report.put("foreignStateItems", r.foreign().size());
        strings(report.putArray("foreignState"), r.foreign().stream().limit(LISTED).toList());
    }

    private static ObjectNode offsets(final Map<TopicPartition, Long> ends) {
        final ObjectNode n = JSON.createObjectNode();
        ends.forEach((tp, off) -> n.put(tp.toString(), off));
        return n;
    }

    private static void strings(final ArrayNode array, final List<String> values) {
        values.forEach(array::add);
    }
}
