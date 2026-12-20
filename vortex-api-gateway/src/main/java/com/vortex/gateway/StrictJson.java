package com.vortex.gateway;

import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.util.Optional;

/**
 * The one JSON parser configuration used for untrusted input (JWT segments, HTTP request bodies):
 * a real parser, with duplicate object keys and anything after the first value rejected, so there is exactly
 * one way to read a document and no second value an attacker can hide behind the first.
 */
public final class StrictJson {
    private static final ObjectMapper MAPPER = JsonMapper.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .build();

    private StrictJson() {
    }

    /** Parses {@code bytes} as exactly one JSON object; empty for anything else. */
    public static Optional<JsonNode> parseObject(final byte[] bytes) {
        try {
            final JsonNode node = MAPPER.readTree(bytes);
            return node != null && node.isObject() ? Optional.of(node) : Optional.empty();
        } catch (final IOException e) {
            return Optional.empty();
        }
    }

    /** A JSON integer that fits a {@code long}: not a string, not a float (even {@code 1.0}), not out of range. */
    public static boolean isLong(final JsonNode node) {
        return node != null && node.isIntegralNumber() && node.canConvertToLong();
    }

    /** Serialises a string as a JSON string literal, quotes included. */
    public static String quote(final String value) {
        return MAPPER.getNodeFactory().textNode(value).toString();
    }
}
