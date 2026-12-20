package com.vortex.gateway;

import org.junit.jupiter.api.Test;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Base64;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Every token here except the "forged" ones is signed with the real key, so a rejection is caused by the
 * property under test and not by a bad signature.
 */
class JwtVerifierTest {
    private static final byte[] SECRET = "vortex-jwt-verifier-test-key-32-bytes!!".getBytes(StandardCharsets.UTF_8);
    private static final Instant NOW = Instant.ofEpochSecond(1_700_000_000L);
    private static final long EXP = NOW.getEpochSecond() + 60;
    private static final String HS256 = "{\"alg\":\"HS256\",\"typ\":\"JWT\"}";

    private final JwtVerifier jwt = new JwtVerifier(SECRET);

    private String signed(final String headerJson, final String payloadJson) {
        return "Bearer " + jwt.signRaw(headerJson, payloadJson);
    }

    private void assertRejected(final String authorization, final String why) {
        assertTrue(jwt.verify(authorization, NOW).isEmpty(), why);
    }

    private void assertPayloadRejected(final String payloadJson) {
        assertRejected(signed(HS256, payloadJson), "payload must be rejected: " + payloadJson);
    }

    @Test
    void acceptsAWellFormedTokenAndReadsItsClaims() {
        final var principal = jwt.verify("Bearer " + jwt.issueToken(42L, Instant.ofEpochSecond(EXP)), NOW);
        assertEquals(42L, principal.orElseThrow().accountId());
        assertEquals(EXP, principal.orElseThrow().expiresAtEpochSec());
        // Claim order, whitespace and extra claims are irrelevant to a real parser.
        final var spaced = jwt.verify(signed("{ \"typ\":\"JWT\", \"alg\" : \"HS256\" }",
                "{ \"iss\":\"vortex\", \"exp\" : " + EXP + ", \"sub\" : \"9\" }"), NOW);
        assertEquals(9L, spaced.orElseThrow().accountId());
    }

    @Test
    void rejectsExpiredAndNotYetValidTokens() {
        assertRejected(signed(HS256, "{\"sub\":\"7\",\"exp\":" + NOW.getEpochSecond() + "}"), "exp == now is expired");
        assertRejected(signed(HS256, "{\"sub\":\"7\",\"exp\":" + (NOW.getEpochSecond() - 1) + "}"), "expired");
        assertRejected(signed(HS256, "{\"sub\":\"7\",\"exp\":" + EXP + ",\"nbf\":" + (NOW.getEpochSecond() + 1) + "}"),
                "nbf in the future");
        assertTrue(jwt.verify(signed(HS256, "{\"sub\":\"7\",\"exp\":" + EXP + ",\"nbf\":" + NOW.getEpochSecond() + "}"),
                NOW).isPresent(), "nbf == now is valid");
        assertPayloadRejected("{\"sub\":\"7\",\"exp\":" + EXP + ",\"nbf\":\"" + NOW.getEpochSecond() + "\"}");
    }

    @Test
    void algMustBeExactlyTheStringHs256() {
        final String payload = "{\"sub\":\"7\",\"exp\":" + EXP + "}";
        assertRejected(signed("{\"alg\":\"none\",\"typ\":\"JWT\"}", payload), "alg none");
        assertRejected(signed("{\"alg\":\"HS512\"}", payload), "another algorithm");
        assertRejected(signed("{\"alg\":\"hs256\"}", payload), "case matters");
        assertRejected(signed("{\"typ\":\"JWT\"}", payload), "alg missing");
        assertRejected(signed("{\"alg\":[\"HS256\"]}", payload), "alg not a string");
        assertRejected(signed("{\"alg\":null}", payload), "alg null");
        assertRejected(signed("[\"alg\",\"HS256\"]", payload), "header not an object");
        assertRejected(signed("{\"alg\":\"HS256\",\"alg\":\"none\"}", payload), "duplicate alg");
        // The old check was headerJson.contains("\"alg\":\"HS256\""): this header satisfied it.
        assertRejected(signed("{\"alg\":\"none\",\"x\":{\"alg\":\"HS256\"}}", payload),
                "HS256 appearing inside a nested value is not the algorithm");
    }

    @Test
    void anUnsignedAlgNoneTokenIsRejected() {
        final Base64.Encoder enc = Base64.getUrlEncoder().withoutPadding();
        final String header = enc.encodeToString("{\"alg\":\"none\"}".getBytes(StandardCharsets.UTF_8));
        final String payload = enc.encodeToString(("{\"sub\":\"7\",\"exp\":" + EXP + "}").getBytes(StandardCharsets.UTF_8));
        assertRejected("Bearer " + header + "." + payload + ".", "empty signature");
        assertRejected("Bearer " + header + "." + payload, "two segments");
    }

    @Test
    void claimsAreReadFromTheTopLevelObjectOnly() {
        // The old verifier ran the regex "sub"\s*:\s*"([^"]+)" over the raw payload and took the first match:
        // it authenticated both of these as account 999.
        final var real = jwt.verify(signed(HS256, "{\"meta\":{\"sub\":\"999\"},\"sub\":\"7\",\"exp\":" + EXP + "}"), NOW);
        assertEquals(7L, real.orElseThrow().accountId(), "the nested sub is not the subject");
        assertPayloadRejected("{\"meta\":{\"sub\":\"999\",\"exp\":" + EXP + "},\"exp\":" + EXP + "}");
        assertPayloadRejected("{\"sub\":\"7\",\"meta\":{\"exp\":" + EXP + "}}");
        // Text that merely looks like a claim inside a string value changes nothing.
        final var quoted = jwt.verify(signed(HS256,
                "{\"note\":\"\\\"sub\\\":\\\"999\\\"\",\"sub\":\"7\",\"exp\":" + EXP + "}"), NOW);
        assertEquals(7L, quoted.orElseThrow().accountId());
    }

    @Test
    void subMustBeAStringOfDigitsNamingAPositiveAccount() {
        for (final String sub : new String[]{"7", "\"0\"", "\"-7\"", "\"+7\"", "\"7a\"", "\" 7\"", "\"7.0\"", "\"\"",
                "\"99999999999999999999\"", "\"9223372036854775808\"", "null", "[\"7\"]", "{\"id\":\"7\"}", "true"}) {
            assertPayloadRejected("{\"sub\":" + sub + ",\"exp\":" + EXP + "}");
        }
        assertPayloadRejected("{\"exp\":" + EXP + "}");
        assertPayloadRejected("{\"sub\":\"7\",\"sub\":\"8\",\"exp\":" + EXP + "}");
        assertTrue(jwt.verify(signed(HS256, "{\"sub\":\"9223372036854775807\",\"exp\":" + EXP + "}"), NOW).isPresent());
    }

    @Test
    void expMustBeAnIntegralNumber() {
        for (final String exp : new String[]{"\"" + EXP + "\"", EXP + ".0", EXP + ".5", "1.8e9", "null", "true",
                "[" + EXP + "]", "99999999999999999999999"}) {
            assertPayloadRejected("{\"sub\":\"7\",\"exp\":" + exp + "}");
        }
        assertPayloadRejected("{\"sub\":\"7\"}");
    }

    @Test
    void payloadMustBeExactlyOneJsonObject() {
        final String ok = "{\"sub\":\"7\",\"exp\":" + EXP + "}";
        assertPayloadRejected(ok + "{}");
        assertPayloadRejected(ok + " garbage");
        assertPayloadRejected("[" + ok + "]");
        assertPayloadRejected("");
        assertPayloadRejected("not json");
    }

    @Test
    void rejectsAnythingThatIsNotThreeCleanBase64UrlSegments() {
        final String token = jwt.issueToken(7L, Instant.ofEpochSecond(EXP));
        assertTrue(jwt.verify("Bearer " + token, NOW).isPresent());

        assertRejected(null, "no header");
        assertRejected(token, "no Bearer prefix");
        assertRejected("bearer " + token, "wrong prefix case");
        assertRejected("Bearer  " + token, "leading space in the token");
        assertRejected("Bearer " + token + " ", "trailing space");
        assertRejected("Bearer " + token + "\n", "trailing newline");
        assertRejected("Bearer " + token + ".", "trailing empty fourth segment");
        assertRejected("Bearer " + token + ".AAAA", "fourth segment");
        assertRejected("Bearer " + token + "=", "padding");
        assertRejected("Bearer " + token + "AA", "extra signature bytes");
        final String[] p = token.split("\\.");
        assertRejected("Bearer " + p[0] + "." + p[1], "two segments");
        assertRejected("Bearer " + p[0] + ".." + p[2], "empty payload segment");
        assertRejected("Bearer " + p[0] + "." + p[1].replace(p[1].charAt(3), '+') + "." + p[2], "'+' is not base64url");
        assertRejected("Bearer " + p[0] + "." + p[1] + "." + p[2].substring(0, p[2].length() - 1) + "/",
                "'/' is not base64url");
        assertRejected("Bearer " + "A".repeat(5_000), "oversized token");
    }

    @Test
    void rejectsASecondSpellingOfTheSameSignature() {
        // 32 signature bytes encode to 43 characters; the last one carries 2 unused bits. Java's decoder ignores
        // them, so without an explicit check two different strings would be the same valid token.
        final String token = jwt.issueToken(7L, Instant.ofEpochSecond(EXP));
        final String alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
        final int last = alphabet.indexOf(token.charAt(token.length() - 1));
        assertEquals(0, last & 3, "a canonical encoding leaves the unused bits zero");
        final String respelled = token.substring(0, token.length() - 1) + alphabet.charAt(last + 1);
        assertNotEquals(token, respelled);
        assertRejected("Bearer " + respelled, "non-canonical signature encoding");
    }

    @Test
    void rejectsATamperedPayloadAndATokenSignedWithAnotherKey() throws Exception {
        final String token = jwt.issueToken(7L, Instant.ofEpochSecond(EXP));
        final String[] p = token.split("\\.");
        final Base64.Encoder enc = Base64.getUrlEncoder().withoutPadding();
        final String forgedPayload = enc.encodeToString(
                ("{\"sub\":\"8\",\"exp\":" + EXP + "}").getBytes(StandardCharsets.UTF_8));
        assertRejected("Bearer " + p[0] + "." + forgedPayload + "." + p[2], "payload changed after signing");

        final Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec("some-other-32-byte-signing-key-000000".getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
        final String otherSig = enc.encodeToString(mac.doFinal((p[0] + "." + p[1]).getBytes(StandardCharsets.UTF_8)));
        assertRejected("Bearer " + p[0] + "." + p[1] + "." + otherSig, "signed with a different key");
    }
}
