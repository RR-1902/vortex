package com.vortex.gateway;

import com.vortex.contracts.OrderCommandMessage;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/**
 * What a request <em>is</em>, as the client sent it, reduced to a SHA-256: the thing an Idempotency-Key is
 * bound to. Two requests with the same key and the same fingerprint are one request sent twice; the same key
 * with a different fingerprint is a different request that must not be answered with the first one's outcome.
 *
 * <p>Included: command type, symbol, side, order type, time in force, STP mode, price, quantity, the
 * market-buy cap, and for a cancel the order id it targets. Left out on purpose: the account (it is part of
 * the stored key), the event id, timestamps and the client's sequence number (a client rebuilding a retry
 * changes them), the symbol id and, for a new order, the order id (both are assigned by the gateway).
 */
final class RequestFingerprint {
    private static final int VERSION = 1;

    private RequestFingerprint() {
    }

    /** 64 lower-case hex characters. */
    static String of(final OrderCommandMessage request, final long marketBuyMaxNotional) {
        final boolean cancel = "CANCEL_ORDER".equals(request.commandType());
        final ByteArrayOutputStream bytes = new ByteArrayOutputStream(128);
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            // Length-prefixed strings and fixed-width numbers: no two different requests share an encoding.
            out.writeByte(VERSION);
            out.writeUTF(String.valueOf(request.commandType()));
            out.writeUTF(String.valueOf(request.symbol()));
            out.writeUTF(String.valueOf(request.side()));
            out.writeUTF(String.valueOf(request.orderType()));
            out.writeUTF(String.valueOf(request.timeInForce()));
            out.writeUTF(String.valueOf(request.stpMode()));
            out.writeLong(request.price());
            out.writeLong(request.quantity());
            out.writeLong(marketBuyMaxNotional);
            out.writeLong(cancel ? request.orderId() : 0L);
        } catch (final IOException e) {
            throw new IllegalStateException(e); // a ByteArrayOutputStream does not fail
        }
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes.toByteArray()));
        } catch (final NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is required of every Java runtime", e);
        }
    }
}
