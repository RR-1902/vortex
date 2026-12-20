package com.vortex.app.service;

import com.vortex.contracts.TopicNames;
import com.vortex.contracts.config.Env;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;

import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.List;
import java.util.Map;

/**
 * Run-once job: creates and corrects the deployment's Kafka topics ({@link TopicProvisioner}), then exits 0.
 * Safe to run again at any time. Every other service waits for it and then only verifies.
 *
 * <p>Environment: {@code VORTEX_KAFKA_BOOTSTRAP}, {@code VORTEX_TOPIC_SUFFIX} (optional),
 * {@code VORTEX_TOPIC_PARTITIONS} (default 3), {@code VORTEX_TOPIC_REPLICATION} (default 1; use 3 on a real
 * cluster). Exit status 1 if the topics could not be brought to the planned state.
 */
public final class TopicProvisionerMain {
    public static final String PARTITIONS_VAR = "VORTEX_TOPIC_PARTITIONS";
    public static final String REPLICATION_VAR = "VORTEX_TOPIC_REPLICATION";
    private static final Logger LOG = System.getLogger(TopicProvisionerMain.class.getName());

    private TopicProvisionerMain() {
    }

    public static void main(final String[] args) {
        int status = 0;
        try {
            final Env env = Env.system();
            final List<TopicProvisioner.TopicSpec> plan = plan(env);
            final String bootstrap = ServiceConfig.kafkaBootstrap(env);
            try (Admin admin = admin(bootstrap)) {
                Startup.connect("kafka topics at " + bootstrap, () -> {
                    TopicProvisioner.provision(admin, plan);
                    return Boolean.TRUE;
                });
                final List<String> problems = TopicProvisioner.verify(admin, plan);
                if (!problems.isEmpty()) {
                    throw new IllegalStateException("topics are not in the planned state: " + problems);
                }
            }
            LOG.log(Level.INFO, "topics ready: {0}", plan.stream().map(TopicProvisioner.TopicSpec::name).toList());
        } catch (final Throwable t) {
            LOG.log(Level.ERROR, "topic provisioning failed", t);
            status = 1;
        }
        System.exit(status);
    }

    /** The topic plan this deployment's environment describes; other mains verify against the same plan. */
    public static List<TopicProvisioner.TopicSpec> plan(final Env env) {
        final TopicNames topics = ServiceConfig.topics(env);
        final int partitions = ServiceConfig.positiveInt(env, PARTITIONS_VAR, 3);
        final int replication = ServiceConfig.positiveInt(env, REPLICATION_VAR, 1);
        if (replication > Short.MAX_VALUE) {
            throw new IllegalStateException(REPLICATION_VAR + " is too large: " + replication);
        }
        return TopicProvisioner.plan(topics, partitions, replication);
    }

    public static Admin admin(final String bootstrap) {
        return Admin.create(Map.<String, Object>of(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
                AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 10_000,
                AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 20_000));
    }

    /**
     * Blocks until every topic in {@code names} exists (the provisioner job may still be running), within the
     * usual start-up budget. Used by the long-running services before they subscribe.
     */
    public static void awaitTopics(final Admin admin, final List<String> names) {
        Startup.connect("kafka topics " + names, () -> {
            final List<String> missing = TopicProvisioner.missing(admin, names);
            if (!missing.isEmpty()) {
                throw new IllegalStateException("topics not created yet: " + missing);
            }
            return Boolean.TRUE;
        });
    }
}
