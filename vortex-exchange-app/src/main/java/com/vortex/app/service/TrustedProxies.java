package com.vortex.app.service;

import java.net.Inet4Address;
import java.net.InetAddress;
import java.util.ArrayList;
import java.util.List;

/**
 * Which peers are allowed to tell the gateway who the client is, and how a client address becomes a rate-limit
 * key.
 *
 * <p><b>Trust.</b> {@code X-Real-IP} is only a claim. If it is believed from anyone, a client picks a new
 * "address" for every request and the per-address limits (demo sessions, admin-token attempts) limit nothing.
 * It is believed only when the TCP connection itself comes from one of the configured proxies (CIDR blocks);
 * from anyone else the header is ignored and the connection's address is used. A boolean "trust the header"
 * cannot express this: it trusts the header on <em>every</em> connection, including ones that reached the
 * gateway directly.
 *
 * <p><b>Keys.</b> An IPv4 client is keyed by its address. An IPv6 client is keyed by its /64: a single
 * subscriber is normally given a whole /64 (2^64 addresses), so limiting per address would let one machine
 * walk through as many "clients" as it likes.
 */
public final class TrustedProxies {
    public static final TrustedProxies NONE = new TrustedProxies(List.of(), "");

    private record Block(byte[] network, int prefixBits) {
        boolean contains(final byte[] address) {
            if (address.length != network.length) {
                return false;
            }
            for (int bit = 0; bit < prefixBits; bit += 8) {
                final int remaining = Math.min(8, prefixBits - bit);
                final int mask = (0xFF << (8 - remaining)) & 0xFF;
                if ((address[bit / 8] & mask) != (network[bit / 8] & mask)) {
                    return false;
                }
            }
            return true;
        }
    }

    private static final java.util.regex.Pattern IPV4 =
            java.util.regex.Pattern.compile("\\d{1,3}\\.\\d{1,3}\\.\\d{1,3}\\.\\d{1,3}");

    private final List<Block> blocks;
    private final String spec;

    private TrustedProxies(final List<Block> blocks, final String spec) {
        this.blocks = List.copyOf(blocks);
        this.spec = spec;
    }

    /**
     * Parses a comma-separated list of CIDR blocks or single addresses, IPv4 or IPv6 literals only (no host
     * names: resolving one at start-up would trust whatever DNS said that day). Blank means {@link #NONE}.
     *
     * @throws IllegalArgumentException naming the entry that is not valid
     */
    public static TrustedProxies parse(final String spec) {
        final List<Block> blocks = new ArrayList<>();
        final List<String> shown = new ArrayList<>();
        for (final String raw : (spec == null ? "" : spec).split(",")) {
            final String entry = raw.trim();
            if (entry.isEmpty()) {
                continue;
            }
            final int slash = entry.indexOf('/');
            final InetAddress address = literal(slash < 0 ? entry : entry.substring(0, slash));
            if (address == null) {
                throw new IllegalArgumentException("not an IP address or CIDR block: " + entry);
            }
            final int bits = address.getAddress().length * 8;
            int prefix = bits;
            if (slash >= 0) {
                try {
                    prefix = Integer.parseInt(entry.substring(slash + 1));
                } catch (final NumberFormatException e) {
                    prefix = -1;
                }
                if (prefix < 0 || prefix > bits || !entry.substring(slash + 1).matches("[0-9]{1,3}")) {
                    throw new IllegalArgumentException("prefix length must be 0.." + bits + " in: " + entry);
                }
            }
            blocks.add(new Block(address.getAddress(), prefix));
            shown.add(address.getHostAddress() + "/" + prefix);
        }
        return blocks.isEmpty() ? NONE : new TrustedProxies(blocks, String.join(",", shown));
    }

    /** An IP literal as an address, or {@code null}; never a DNS lookup. An IPv4-mapped IPv6 literal is IPv4. */
    static InetAddress literal(final String text) {
        if (text == null || text.isEmpty() || text.length() > 45) {
            return null;
        }
        // IPv4 only in its full dotted form: the JDK also reads "10.1" and "10.0.0" (old inet_aton shorthands),
        // which nobody means when they write a proxy address.
        if (text.indexOf(':') < 0 && !IPV4.matcher(text).matches()) {
            return null;
        }
        try {
            return InetAddress.ofLiteral(text);
        } catch (final IllegalArgumentException e) {
            return null;
        }
    }

    public boolean isEmpty() {
        return blocks.isEmpty();
    }

    /** Is the peer of this connection one of the trusted proxies? */
    public boolean contains(final InetAddress peer) {
        if (peer == null) {
            return false;
        }
        final byte[] address = peer.getAddress();
        for (final Block block : blocks) {
            if (block.contains(address)) {
                return true;
            }
        }
        return false;
    }

    /**
     * The address requests from this connection are counted under: the {@code X-Real-IP} value if the peer is
     * a trusted proxy and the value is an IP literal, otherwise the peer itself. The result is the rate-limit
     * key ({@link #limitKey}).
     *
     * @param peer        the remote address of the TCP connection ({@code null} if unknown)
     * @param realIpHeader the {@code X-Real-IP} header, or {@code null}
     */
    public String clientKey(final InetAddress peer, final String realIpHeader) {
        if (realIpHeader != null && contains(peer)) {
            final InetAddress claimed = literal(realIpHeader.trim());
            if (claimed != null) {
                return limitKey(claimed);
            }
        }
        return peer == null ? "unknown" : limitKey(peer);
    }

    /** An IPv4 address as itself; an IPv6 address as its /64 network, e.g. {@code 2001:db8:1:2::/64}. */
    public static String limitKey(final InetAddress address) {
        if (address instanceof Inet4Address) {
            return address.getHostAddress();
        }
        final byte[] b = address.getAddress();
        final StringBuilder sb = new StringBuilder(24);
        for (int i = 0; i < 8; i += 2) {
            sb.append(Integer.toHexString(((b[i] & 0xFF) << 8) | (b[i + 1] & 0xFF))).append(':');
        }
        return sb.append(":/64").toString();
    }

    @Override
    public String toString() {
        return blocks.isEmpty() ? "none" : spec;
    }
}
