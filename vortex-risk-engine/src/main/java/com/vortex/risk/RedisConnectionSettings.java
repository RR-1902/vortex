package com.vortex.risk;

import io.lettuce.core.ClientOptions;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisURI;
import io.lettuce.core.SocketOptions;
import io.lettuce.core.TimeoutOptions;
import io.lettuce.core.resource.ClientResources;
import io.lettuce.core.resource.DefaultClientResources;

import java.time.Duration;
import java.util.Objects;

/**
 * How long a Redis client of this system waits, and what it does with a command while it has no connection.
 * Every Lettuce client the services create goes through {@link #newClient}; before this existed they used
 * Lettuce's defaults, a 60-second command timeout and commands queued while disconnected, so a gateway request
 * could wait a minute for Redis with a client on the other end of it (chaos finding F2).
 *
 * <p><b>What a timeout means.</b> A command that times out may still have run in Redis: the request reached it
 * and only the reply was late. Every caller of these clients is built for that already: a gateway step that
 * times out leaves its write-ahead intent (or its reserved hold, which the reserve decides once per order id)
 * where the resume path finds it (ADR 0013, ADR 0016 section 4, ADR 0018); a consumer that times out stops
 * without committing its offset and applies the event again after its restart, and every event it applies is
 * idempotent. A late reply is read and discarded by Lettuce (the connection stays in step: TCP does not lose
 * a reply without closing the connection, which clears every command waiting on it).
 *
 * @param connectTimeout          TCP connect plus the connection handshake
 * @param commandTimeout          how long one command may take, from the moment it is issued
 * @param rejectWhileDisconnected {@code true}: while the connection is down (Redis restarting, a reconnect in
 *                                progress) a command fails at once instead of being queued until the
 *                                connection is back or the timeout passes. It also means a command the caller
 *                                has given up on can never be sent later, after the reconnect.
 */
public record RedisConnectionSettings(Duration connectTimeout, Duration commandTimeout,
                                      boolean rejectWhileDisconnected) {
    /**
     * For the gateway, where a client is waiting on every command: two seconds per command, two to connect,
     * and nothing queued while disconnected. An order makes at most six Redis round trips (rate limit, key
     * lookup, order id, claim, reserve, completion), so a Redis that answers nothing costs a client one
     * timeout (the first step fails and the request is answered 503); a Redis that is merely very slow costs at
     * most six. Overridden by {@code VORTEX_REDIS_COMMAND_TIMEOUT_MS} / {@code VORTEX_REDIS_CONNECT_TIMEOUT_MS}.
     */
    public static final RedisConnectionSettings REQUEST_PATH =
            new RedisConnectionSettings(Duration.ofSeconds(2), Duration.ofSeconds(2), true);
    /**
     * For consumers nobody waits on (risk sync, settlement's deposit credit and reconciliation), and the value
     * of every constructor that takes no settings: Lettuce's own defaults, now stated (10 s to connect, 60 s per
     * command, commands queued while reconnecting). A consumer rides out a Redis restart shorter than a minute
     * without stopping; a longer one fails the command, the consumer stops without committing and its service
     * exits and is restarted (fail-stop, ADR 0015).
     */
    public static final RedisConnectionSettings BACKGROUND =
            new RedisConnectionSettings(Duration.ofSeconds(10), Duration.ofSeconds(60), false);

    public RedisConnectionSettings {
        Objects.requireNonNull(connectTimeout, "connectTimeout");
        Objects.requireNonNull(commandTimeout, "commandTimeout");
        if (connectTimeout.isNegative() || connectTimeout.isZero() || commandTimeout.isNegative()
                || commandTimeout.isZero()) {
            throw new IllegalArgumentException("Redis timeouts must be positive: connect " + connectTimeout
                    + ", command " + commandTimeout);
        }
    }

    /**
     * The resources every client shares: event loops, and <b>the JVM's own name resolver</b> instead of Netty's
     * DNS resolver (third review M3). Netty's resolver caches an answer for the record's TTL, 600 seconds for
     * Docker's embedded DNS, so a Redis that comes back at another address (a recreated container, a failover)
     * stays unreachable for up to ten minutes after it is up. The JVM resolver follows
     * {@code networkaddress.cache.ttl} (the services set it to a few seconds at start, and the image sets
     * {@code -Dsun.net.inetaddr.ttl}). Created on first use; never shut down (it lives as long as the process).
     */
    public static ClientResources sharedResources() {
        return Shared.RESOURCES;
    }

    private static final class Shared {
        static final ClientResources RESOURCES = DefaultClientResources.builder()
                .addressResolverGroup(io.netty.resolver.DefaultAddressResolverGroup.INSTANCE)
                .build();
    }

    /** The same settings with other timeouts. */
    public RedisConnectionSettings withTimeouts(final Duration connect, final Duration command) {
        return new RedisConnectionSettings(connect, command, rejectWhileDisconnected);
    }

    /**
     * A client for {@code redisUri} with these settings. Its sync API waits at most {@link #commandTimeout}
     * per command ({@link RedisURI#setTimeout}), the command itself expires after the same time even when it
     * is queued ({@link TimeoutOptions}), and connecting gives up after {@link #connectTimeout}.
     */
    public RedisClient newClient(final String redisUri) {
        final RedisURI uri = RedisURI.create(redisUri);
        uri.setTimeout(commandTimeout);
        final RedisClient client = RedisClient.create(sharedResources(), uri);
        client.setOptions(ClientOptions.builder()
                .autoReconnect(true)
                .socketOptions(SocketOptions.builder().connectTimeout(connectTimeout).build())
                .timeoutOptions(TimeoutOptions.enabled(commandTimeout))
                .disconnectedBehavior(rejectWhileDisconnected
                        ? ClientOptions.DisconnectedBehavior.REJECT_COMMANDS
                        : ClientOptions.DisconnectedBehavior.ACCEPT_COMMANDS)
                .build());
        return client;
    }
}
