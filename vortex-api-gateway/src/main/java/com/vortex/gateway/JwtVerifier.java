package com.vortex.gateway;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.Base64;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Stateless HMAC-SHA256 (HS256) JWT verifier using constant-time signature comparison.
 * Rejects weak secrets (&lt; 32 bytes), non-HS256 headers, tampered signatures, and expired tokens.
 */
public final class JwtVerifier {
    private static final String HMAC_SHA256 = "HmacSHA256";
    private static final Base64.Encoder B64_ENC = Base64.getUrlEncoder().withoutPadding();
    private static final Base64.Decoder B64_DEC = Base64.getUrlDecoder();
    private static final Pattern SUB_PATTERN = Pattern.compile("\"sub\"\\s*:\\s*\"([^\"]+)\"");
    private static final Pattern EXP_PATTERN = Pattern.compile("\"exp\"\\s*:\\s*(\\d+)");

    public record VerifiedPrincipal(long accountId, long expiresAtEpochSec) {
    }

    private final byte[] secret;

    public JwtVerifier(final byte[] secret) {
        if (secret == null || secret.length < 32) {
            throw new IllegalArgumentException("JWT HS256 secret must be at least 32 bytes");
        }
        this.secret = secret.clone();
    }

    public Optional<VerifiedPrincipal> verify(final String authorizationHeader, final Instant now) {
        if (authorizationHeader == null || !authorizationHeader.startsWith("Bearer ")) {
            return Optional.empty();
        }
        final String token = authorizationHeader.substring(7).trim();
        final String[] parts = token.split("\\.");
        if (parts.length != 3) {
            return Optional.empty();
        }

        final String headerJson;
        final String payloadJson;
        final byte[] signature;
        try {
            headerJson = new String(B64_DEC.decode(parts[0]), StandardCharsets.UTF_8);
            payloadJson = new String(B64_DEC.decode(parts[1]), StandardCharsets.UTF_8);
            signature = B64_DEC.decode(parts[2]);
        } catch (final IllegalArgumentException e) {
            return Optional.empty();
        }

        if (!headerJson.contains("\"alg\":\"HS256\"")) {
            return Optional.empty();
        }

        final byte[] expectedSig = sign(parts[0] + "." + parts[1]);
        if (!MessageDigest.isEqual(expectedSig, signature)) {
            return Optional.empty();
        }

        final Matcher subMatcher = SUB_PATTERN.matcher(payloadJson);
        final Matcher expMatcher = EXP_PATTERN.matcher(payloadJson);
        if (!subMatcher.find() || !expMatcher.find()) {
            return Optional.empty();
        }

        final long accountId;
        final long exp;
        try {
            accountId = Long.parseLong(subMatcher.group(1));
            exp = Long.parseLong(expMatcher.group(1));
        } catch (final NumberFormatException e) {
            return Optional.empty();
        }

        if (accountId <= 0L || now.getEpochSecond() >= exp) {
            return Optional.empty();
        }
        return Optional.of(new VerifiedPrincipal(accountId, exp));
    }

    public String issueToken(final long accountId, final Instant expiresAt) {
        final String header = B64_ENC.encodeToString("{\"alg\":\"HS256\",\"typ\":\"JWT\"}".getBytes(StandardCharsets.UTF_8));
        final String payload = B64_ENC.encodeToString(
                ("{\"sub\":\"" + accountId + "\",\"exp\":" + expiresAt.getEpochSecond() + "}")
                        .getBytes(StandardCharsets.UTF_8));
        final String signingInput = header + "." + payload;
        final String sig = B64_ENC.encodeToString(sign(signingInput));
        return signingInput + "." + sig;
    }

    private byte[] sign(final String signingInput) {
        try {
            final Mac mac = Mac.getInstance(HMAC_SHA256);
            mac.init(new SecretKeySpec(secret, HMAC_SHA256));
            return mac.doFinal(signingInput.getBytes(StandardCharsets.UTF_8));
        } catch (final GeneralSecurityException e) {
            throw new IllegalStateException("HMAC-SHA256 signing failed", e);
        }
    }
}
