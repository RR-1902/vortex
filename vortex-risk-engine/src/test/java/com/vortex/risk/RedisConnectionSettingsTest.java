package com.vortex.risk;

import org.junit.jupiter.api.Test;

import java.net.InetAddress;
import java.net.ServerSocket;
import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The Redis client's waits are bounded by the settings, not by Lettuce's 60-second default. No Redis needed. */
class RedisConnectionSettingsTest {
    @Test
    void timeoutsMustBePositive() {
        assertThrows(IllegalArgumentException.class,
                () -> new RedisConnectionSettings(Duration.ZERO, Duration.ofSeconds(1), true));
        assertThrows(IllegalArgumentException.class,
                () -> new RedisConnectionSettings(Duration.ofSeconds(1), Duration.ofMillis(-1), true));
        assertThrows(NullPointerException.class, () -> new RedisConnectionSettings(null, Duration.ofSeconds(1), true));
    }

    @Test
    void theRequestPathFailsFastAndTheBackgroundKeepsLettucesOwnDefaults() {
        assertEquals(Duration.ofSeconds(2), RedisConnectionSettings.REQUEST_PATH.commandTimeout());
        assertTrue(RedisConnectionSettings.REQUEST_PATH.rejectWhileDisconnected());
        assertEquals(Duration.ofSeconds(60), RedisConnectionSettings.BACKGROUND.commandTimeout());
        assertFalse(RedisConnectionSettings.BACKGROUND.rejectWhileDisconnected());
        final RedisConnectionSettings s = RedisConnectionSettings.REQUEST_PATH
                .withTimeouts(Duration.ofMillis(300), Duration.ofMillis(700));
        assertEquals(Duration.ofMillis(300), s.connectTimeout());
        assertEquals(Duration.ofMillis(700), s.commandTimeout());
        assertTrue(s.rejectWhileDisconnected());
    }

    /**
     * A server that accepts the TCP connection and then never answers (a hung Redis, or a host whose packets go
     * nowhere after the handshake). The store's constructor connects and loads its scripts; with these settings it
     * gives up within about a second instead of waiting for Lettuce's default timeout.
     */
    @Test
    void aRedisThatNeverAnswersIsGivenUpOnWithinTheConfiguredTimeout() throws Exception {
        try (ServerSocket silent = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
            // never accept()ed: the kernel completes the handshake into the backlog and nothing ever replies
            final RedisConnectionSettings settings = new RedisConnectionSettings(Duration.ofSeconds(1),
                    Duration.ofSeconds(1), true);
            final long t0 = System.nanoTime();
            assertTimeoutPreemptively(Duration.ofSeconds(20), () -> assertThrows(RuntimeException.class,
                    () -> new RedisBalanceHoldStore("redis://127.0.0.1:" + silent.getLocalPort(), settings).close()));
            final long ms = (System.nanoTime() - t0) / 1_000_000L;
            assertTrue(ms < 6_000L, "gave up after " + ms + " ms with a 1 s timeout");
            System.out.printf("[F2] silent Redis: gave up after %d ms (timeouts 1 s)%n", ms);
        }
    }

    /** M3 (third review): names are resolved by the JVM (short cache), not by Netty's DNS resolver (600 s). */
    @Test
    void clientsResolveNamesThroughTheJvm() {
        assertTrue(RedisConnectionSettings.sharedResources().addressResolverGroup()
                instanceof io.netty.resolver.DefaultAddressResolverGroup,
                "resolver: " + RedisConnectionSettings.sharedResources().addressResolverGroup());
    }
}
