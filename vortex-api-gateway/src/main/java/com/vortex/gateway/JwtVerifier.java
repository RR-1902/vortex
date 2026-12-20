package com.vortex.gateway;

import com.fasterxml.jackson.databind.JsonNode;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.Base64;
import java.util.Optional;
import java.util.regex.Pattern;

/**
 * Stateless HMAC-SHA256 (HS256) JWT verifier.
 *
 * <p>Order of checks, each a hard reject: exactly three unpadded base64url segments and nothing else; the
 * header is a JSON object whose {@code alg} is exactly the string {@code HS256}; the signature over the raw
 * {@code header.payload} characters matches in constant time; only then is the payload parsed: {@code sub} a
 * string of digits naming a positive account id, {@code exp} an integer in the future, {@code nbf} (if present)
 * an integer not in the future. Header and payload are read with a real JSON parser ({@link StrictJson}), so
 * text inside a nested value can never be mistaken for a claim.
 */
public final class JwtVerifier {
    private static final String HMAC_SHA256 = "HmacSHA256";
    private static final Base64.Encoder B64_ENC = Base64.getUrlEncoder().withoutPadding();
    private static final Base64.Decoder B64_DEC = Base64.getUrlDecoder();
    private static final Pattern BASE64URL_SEGMENT = Pattern.compile("[A-Za-z0-9_-]+");
    private static final Pattern ACCOUNT_ID = Pattern.compile("[0-9]{1,19}");
    private static final String BEARER = "Bearer ";
    private static final int MAX_TOKEN_LENGTH = 4096;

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
        if (authorizationHeader == null || !authorizationHeader.startsWith(BEARER)
                || authorizationHeader.length() > BEARER.length() + MAX_TOKEN_LENGTH) {
            return Optional.empty();
        }
        final String token = authorizationHeader.substring(BEARER.length());
        final String[] parts = token.split("\\.", -1); // -1: keep empty trailing segments so "a.b.c." is 4 parts
        if (parts.length != 3) {
            return Optional.empty();
        }
        for (final String part : parts) {
            if (!BASE64URL_SEGMENT.matcher(part).matches()) {
                return Optional.empty();
            }
        }

        final byte[] headerBytes;
        final byte[] payloadBytes;
        final byte[] signature;
        try {
            headerBytes = B64_DEC.decode(parts[0]);
            payloadBytes = B64_DEC.decode(parts[1]);
            signature = B64_DEC.decode(parts[2]);
        } catch (final IllegalArgumentException e) {
            return Optional.empty();
        }
        // One signature has one spelling: refuse encodings whose unused trailing bits are not zero.
        if (!B64_ENC.encodeToString(signature).equals(parts[2])) {
            return Optional.empty();
        }

        final Optional<JsonNode> header = StrictJson.parseObject(headerBytes);
        if (header.isEmpty()) {
            return Optional.empty();
        }
        final JsonNode alg = header.get().get("alg");
        if (alg == null || !alg.isTextual() || !"HS256".equals(alg.textValue())) {
            return Optional.empty();
        }

        // Nothing in the payload is looked at until the signature over the raw segments has been verified.
        final byte[] expectedSig = sign(parts[0] + "." + parts[1]);
        if (!MessageDigest.isEqual(expectedSig, signature)) {
            return Optional.empty();
        }

        final Optional<JsonNode> payload = StrictJson.parseObject(payloadBytes);
        if (payload.isEmpty()) {
            return Optional.empty();
        }
        final JsonNode sub = payload.get().get("sub");
        final JsonNode exp = payload.get().get("exp");
        final JsonNode nbf = payload.get().get("nbf");
        if (sub == null || !sub.isTextual() || !ACCOUNT_ID.matcher(sub.textValue()).matches()
                || !StrictJson.isLong(exp) || (nbf != null && !StrictJson.isLong(nbf))) {
            return Optional.empty();
        }
        final long accountId;
        try {
            accountId = Long.parseLong(sub.textValue());
        } catch (final NumberFormatException e) { // 19 digits can still exceed Long.MAX_VALUE
            return Optional.empty();
        }
        final long nowSec = now.getEpochSecond();
        if (accountId <= 0L || nowSec >= exp.longValue() || (nbf != null && nowSec < nbf.longValue())) {
            return Optional.empty();
        }
        return Optional.of(new VerifiedPrincipal(accountId, exp.longValue()));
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

    /** Signs arbitrary header and payload JSON. Package-private: only for building tokens in tests. */
    String signRaw(final String headerJson, final String payloadJson) {
        final String signingInput = B64_ENC.encodeToString(headerJson.getBytes(StandardCharsets.UTF_8)) + "."
                + B64_ENC.encodeToString(payloadJson.getBytes(StandardCharsets.UTF_8));
        return signingInput + "." + B64_ENC.encodeToString(sign(signingInput));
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
