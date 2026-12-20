package com.vortex.app.service;

import org.junit.jupiter.api.Test;

import java.net.InetAddress;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TrustedProxiesTest {
    private static InetAddress ip(final String literal) {
        return InetAddress.ofLiteral(literal);
    }

    @Test
    void cidrBlocksMatchByPrefixForBothAddressFamilies() {
        final TrustedProxies proxies = TrustedProxies.parse("172.28.0.10/32, 10.1.0.0/16 ,fd00:1::/32, ::1, 192.168.4.0/22");
        assertTrue(proxies.contains(ip("172.28.0.10")));
        assertFalse(proxies.contains(ip("172.28.0.11")));
        assertTrue(proxies.contains(ip("10.1.255.7")));
        assertFalse(proxies.contains(ip("10.2.0.1")));
        assertTrue(proxies.contains(ip("192.168.7.255")));  // /22 covers 4.0 to 7.255
        assertFalse(proxies.contains(ip("192.168.8.0")));
        assertTrue(proxies.contains(ip("fd00:1:ffff::9")));
        assertFalse(proxies.contains(ip("fd00:2::9")));
        assertTrue(proxies.contains(ip("::1")));
        assertFalse(proxies.contains(ip("::2")));
        assertFalse(proxies.contains(null));
        assertFalse(TrustedProxies.NONE.contains(ip("127.0.0.1")));
        assertTrue(TrustedProxies.parse("0.0.0.0/0").contains(ip("203.0.113.5")), "/0 trusts every IPv4 peer");
        assertFalse(TrustedProxies.parse("0.0.0.0/0").contains(ip("2001:db8::1")), "but not an IPv6 one");
    }

    @Test
    void onlyAddressLiteralsAreAcceptedNeverHostNames() {
        for (final String bad : new String[]{"web", "nginx.internal", "10.0.0.0/33", "10.0.0/8", "::1/129",
                "1.2.3.4/", "1.2.3.4/+8", "/24", "999.1.1.1"}) {
            assertThrows(IllegalArgumentException.class, () -> TrustedProxies.parse(bad), bad);
        }
        assertTrue(TrustedProxies.parse(null).isEmpty());
        assertTrue(TrustedProxies.parse(" , ").isEmpty());
        assertNull(TrustedProxies.literal("localhost"), "a name must never be resolved");
        assertNull(TrustedProxies.literal("abc"));
        assertNull(TrustedProxies.literal(""));
    }

    @Test
    void theHeaderIsBelievedOnlyFromATrustedPeer() {
        final TrustedProxies proxies = TrustedProxies.parse("172.28.0.10");
        // Through the proxy: the client is who the proxy says.
        assertEquals("203.0.113.9", proxies.clientKey(ip("172.28.0.10"), "203.0.113.9"));
        assertEquals("203.0.113.9", proxies.clientKey(ip("172.28.0.10"), "  203.0.113.9 "));
        // Directly, or through anything else: the header is only a claim, and is ignored.
        assertEquals("198.51.100.7", proxies.clientKey(ip("198.51.100.7"), "203.0.113.9"));
        assertEquals("172.28.0.11", proxies.clientKey(ip("172.28.0.11"), "203.0.113.9"));
        assertEquals("198.51.100.7", TrustedProxies.NONE.clientKey(ip("198.51.100.7"), "203.0.113.9"));
        // From the proxy but not an address: fall back to the proxy's own address rather than trust junk.
        assertEquals("172.28.0.10", proxies.clientKey(ip("172.28.0.10"), "unknown"));
        assertEquals("172.28.0.10", proxies.clientKey(ip("172.28.0.10"), "203.0.113.9, 10.0.0.1"));
        assertEquals("172.28.0.10", proxies.clientKey(ip("172.28.0.10"), null));
        assertEquals("unknown", proxies.clientKey(null, "203.0.113.9"));
    }

    /** One subscriber usually holds a whole /64: every address in it is the same client. */
    @Test
    void ipv6ClientsAreKeyedByTheirSlash64AndIpv4ClientsByAddress() {
        assertEquals("2001:db8:1:2::/64", TrustedProxies.limitKey(ip("2001:db8:1:2::1")));
        assertEquals("2001:db8:1:2::/64", TrustedProxies.limitKey(ip("2001:db8:1:2:ffff:ffff:ffff:ffff")));
        assertEquals("2001:db8:1:3::/64", TrustedProxies.limitKey(ip("2001:db8:1:3::1")));
        assertEquals("0:0:0:0::/64", TrustedProxies.limitKey(ip("::1")));
        assertEquals("203.0.113.9", TrustedProxies.limitKey(ip("203.0.113.9")));
        // An IPv4 client that arrives IPv4-mapped is the same IPv4 client.
        assertEquals("203.0.113.9", TrustedProxies.limitKey(ip("::ffff:203.0.113.9")));

        final TrustedProxies proxies = TrustedProxies.parse("172.28.0.10");
        assertEquals(proxies.clientKey(ip("172.28.0.10"), "2001:db8:1:2::1"),
                proxies.clientKey(ip("172.28.0.10"), "2001:db8:1:2:aaaa::5"));
    }
}
