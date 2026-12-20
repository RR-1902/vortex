package com.vortex.contracts;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

/**
 * Zero-reflection, versioned big-endian binary codec for Kafka event payloads.
 * Uses a 2-byte magic header ({@code VX}), 1-byte version, and 1-byte message type tag.
 * Throws {@link IllegalArgumentException} on malformed/truncated payloads so consumers can route to DLQ.
 */
public final class VortexWireCodec {
    private static final byte MAGIC_0 = 'V';
    private static final byte MAGIC_1 = 'X';
    private static final byte VERSION = 1;

    private static final byte TYPE_ORDER_COMMAND = 1;
    private static final byte TYPE_TRADE_EXECUTED = 2;
    private static final byte TYPE_ORDER_LIFECYCLE = 3;
    private static final byte TYPE_BOOK_DIFF = 4;
    private static final byte TYPE_ORDER_HOLD = 5;
    private static final byte TYPE_FUNDS_DEPOSIT = 6;

    /** Payload kinds, read from the header without decoding the body. */
    public enum MessageType {
        ORDER_COMMAND, TRADE_EXECUTED, ORDER_LIFECYCLE, BOOK_DIFF, ORDER_HOLD, FUNDS_DEPOSIT
    }

    private static final int MAX_STRING_BYTES = 1024;

    private VortexWireCodec() {
    }

    /** Reads the type tag so a consumer of a mixed stream knows which decoder to call. */
    public static MessageType messageType(final byte[] bytes) {
        if (bytes == null || bytes.length < 4 || bytes[0] != MAGIC_0 || bytes[1] != MAGIC_1 || bytes[2] != VERSION) {
            throw new IllegalArgumentException("Not a Vortex v" + VERSION + " payload");
        }
        return switch (bytes[3]) {
            case TYPE_ORDER_COMMAND -> MessageType.ORDER_COMMAND;
            case TYPE_TRADE_EXECUTED -> MessageType.TRADE_EXECUTED;
            case TYPE_ORDER_LIFECYCLE -> MessageType.ORDER_LIFECYCLE;
            case TYPE_BOOK_DIFF -> MessageType.BOOK_DIFF;
            case TYPE_ORDER_HOLD -> MessageType.ORDER_HOLD;
            case TYPE_FUNDS_DEPOSIT -> MessageType.FUNDS_DEPOSIT;
            default -> throw new IllegalArgumentException("Unknown message type " + bytes[3]);
        };
    }

    public static byte[] encodeOrderHold(final OrderHoldMessage m) {
        final byte[] eventId = utf8(m.eventId());
        final byte[] side = utf8(m.side());
        final int size = 4 + strLen(eventId) + 8 + 8 + 4 + strLen(side) + 8 + 8;
        final ByteBuffer buf = ByteBuffer.allocate(size);
        writeHeader(buf, TYPE_ORDER_HOLD);
        putStr(buf, eventId);
        buf.putLong(m.orderId());
        buf.putLong(m.accountId());
        buf.putInt(m.symbolId());
        putStr(buf, side);
        buf.putLong(m.amount());
        buf.putLong(m.sequence());
        return buf.array();
    }

    public static OrderHoldMessage decodeOrderHold(final byte[] bytes) {
        final ByteBuffer buf = wrapAndValidateHeader(bytes, TYPE_ORDER_HOLD);
        final String eventId = getStr(buf);
        final long orderId = getLong(buf);
        final long accountId = getLong(buf);
        final int symbolId = getInt(buf);
        final String side = getStr(buf);
        final long amount = getLong(buf);
        final long sequence = getLong(buf);
        ensureFullyConsumed(buf);
        return new OrderHoldMessage(eventId, orderId, accountId, symbolId, side, amount, sequence);
    }

    public static byte[] encodeFundsDeposit(final FundsDepositMessage m) {
        final byte[] eventId = utf8(m.eventId());
        final byte[] asset = utf8(m.asset());
        final int size = 4 + strLen(eventId) + 8 + strLen(asset) + 8 + 8;
        final ByteBuffer buf = ByteBuffer.allocate(size);
        writeHeader(buf, TYPE_FUNDS_DEPOSIT);
        putStr(buf, eventId);
        buf.putLong(m.accountId());
        putStr(buf, asset);
        buf.putLong(m.amount());
        buf.putLong(m.timestampNanos());
        return buf.array();
    }

    /** Also rejects a well-formed frame whose values break {@link FundsDepositMessage}'s rules. */
    public static FundsDepositMessage decodeFundsDeposit(final byte[] bytes) {
        final ByteBuffer buf = wrapAndValidateHeader(bytes, TYPE_FUNDS_DEPOSIT);
        final String eventId = getStr(buf);
        final long accountId = getLong(buf);
        final String asset = getStr(buf);
        final long amount = getLong(buf);
        final long timestampNanos = getLong(buf);
        ensureFullyConsumed(buf);
        return new FundsDepositMessage(eventId, accountId, asset, amount, timestampNanos);
    }

    public static byte[] encodeOrderCommand(final OrderCommandMessage m) {
        final byte[] eventId = utf8(m.eventId());
        final byte[] commandType = utf8(m.commandType());
        final byte[] symbol = utf8(m.symbol());
        final byte[] side = utf8(m.side());
        final byte[] orderType = utf8(m.orderType());
        final byte[] tif = utf8(m.timeInForce());
        final byte[] stp = utf8(m.stpMode());

        final int size = 4
                + strLen(eventId) + strLen(commandType) + 4 + strLen(symbol)
                + 8 + 8
                + strLen(side) + strLen(orderType) + strLen(tif) + strLen(stp)
                + 8 + 8 + 8 + 8;
        final ByteBuffer buf = ByteBuffer.allocate(size);
        writeHeader(buf, TYPE_ORDER_COMMAND);
        putStr(buf, eventId);
        putStr(buf, commandType);
        buf.putInt(m.symbolId());
        putStr(buf, symbol);
        buf.putLong(m.orderId());
        buf.putLong(m.accountId());
        putStr(buf, side);
        putStr(buf, orderType);
        putStr(buf, tif);
        putStr(buf, stp);
        buf.putLong(m.price());
        buf.putLong(m.quantity());
        buf.putLong(m.submitTimeNanos());
        buf.putLong(m.clientSequence());
        return buf.array();
    }

    public static OrderCommandMessage decodeOrderCommand(final byte[] bytes) {
        final ByteBuffer buf = wrapAndValidateHeader(bytes, TYPE_ORDER_COMMAND);
        final String eventId = getStr(buf);
        final String commandType = getStr(buf);
        final int symbolId = getInt(buf);
        final String symbol = getStr(buf);
        final long orderId = getLong(buf);
        final long accountId = getLong(buf);
        final String side = getStr(buf);
        final String orderType = getStr(buf);
        final String tif = getStr(buf);
        final String stp = getStr(buf);
        final long price = getLong(buf);
        final long quantity = getLong(buf);
        final long submitTimeNanos = getLong(buf);
        final long clientSequence = getLong(buf);
        ensureFullyConsumed(buf);
        return new OrderCommandMessage(eventId, commandType, symbolId, symbol, orderId, accountId,
                side, orderType, tif, stp, price, quantity, submitTimeNanos, clientSequence);
    }

    public static byte[] encodeTradeExecuted(final TradeExecutedMessage m) {
        final byte[] eventId = utf8(m.eventId());
        final byte[] side = utf8(m.aggressorSide());
        final int size = 4 + strLen(eventId) + 8 + 4 + 8 * 8 + strLen(side) + 8 * 2;
        final ByteBuffer buf = ByteBuffer.allocate(size);
        writeHeader(buf, TYPE_TRADE_EXECUTED);
        putStr(buf, eventId);
        buf.putLong(m.tradeId());
        buf.putInt(m.symbolId());
        buf.putLong(m.buyOrderId());
        buf.putLong(m.sellOrderId());
        buf.putLong(m.buyerAccountId());
        buf.putLong(m.sellerAccountId());
        buf.putLong(m.makerOrderId());
        buf.putLong(m.takerOrderId());
        buf.putLong(m.price());
        buf.putLong(m.quantity());
        putStr(buf, side);
        buf.putLong(m.timestampNanos());
        buf.putLong(m.sequence());
        return buf.array();
    }

    public static TradeExecutedMessage decodeTradeExecuted(final byte[] bytes) {
        final ByteBuffer buf = wrapAndValidateHeader(bytes, TYPE_TRADE_EXECUTED);
        final String eventId = getStr(buf);
        final long tradeId = getLong(buf);
        final int symbolId = getInt(buf);
        final long buyOrderId = getLong(buf);
        final long sellOrderId = getLong(buf);
        final long buyerAccountId = getLong(buf);
        final long sellerAccountId = getLong(buf);
        final long makerOrderId = getLong(buf);
        final long takerOrderId = getLong(buf);
        final long price = getLong(buf);
        final long quantity = getLong(buf);
        final String side = getStr(buf);
        final long timestampNanos = getLong(buf);
        final long sequence = getLong(buf);
        ensureFullyConsumed(buf);
        return new TradeExecutedMessage(eventId, tradeId, symbolId, buyOrderId, sellOrderId,
                buyerAccountId, sellerAccountId, makerOrderId, takerOrderId,
                price, quantity, side, timestampNanos, sequence);
    }

    public static byte[] encodeOrderLifecycle(final OrderLifecycleMessage m) {
        final byte[] eventId = utf8(m.eventId());
        final byte[] side = utf8(m.side());
        final byte[] status = utf8(m.status());
        final byte[] rejectReason = utf8(m.rejectReason());
        final int size = 4 + strLen(eventId) + 8 + 8 + 4
                + strLen(side) + strLen(status) + strLen(rejectReason)
                + 8 * 6;
        final ByteBuffer buf = ByteBuffer.allocate(size);
        writeHeader(buf, TYPE_ORDER_LIFECYCLE);
        putStr(buf, eventId);
        buf.putLong(m.orderId());
        buf.putLong(m.accountId());
        buf.putInt(m.symbolId());
        putStr(buf, side);
        putStr(buf, status);
        putStr(buf, rejectReason);
        buf.putLong(m.price());
        buf.putLong(m.originalQty());
        buf.putLong(m.filledQty());
        buf.putLong(m.remainingQty());
        buf.putLong(m.timestampNanos());
        buf.putLong(m.sequence());
        return buf.array();
    }

    public static OrderLifecycleMessage decodeOrderLifecycle(final byte[] bytes) {
        final ByteBuffer buf = wrapAndValidateHeader(bytes, TYPE_ORDER_LIFECYCLE);
        final String eventId = getStr(buf);
        final long orderId = getLong(buf);
        final long accountId = getLong(buf);
        final int symbolId = getInt(buf);
        final String side = getStr(buf);
        final String status = getStr(buf);
        final String rejectReason = getStr(buf);
        final long price = getLong(buf);
        final long originalQty = getLong(buf);
        final long filledQty = getLong(buf);
        final long remainingQty = getLong(buf);
        final long timestampNanos = getLong(buf);
        final long sequence = getLong(buf);
        ensureFullyConsumed(buf);
        return new OrderLifecycleMessage(eventId, orderId, accountId, symbolId, side, status, rejectReason,
                price, originalQty, filledQty, remainingQty, timestampNanos, sequence);
    }

    public static byte[] encodeBookDiff(final BookDiffMessage m) {
        final byte[] side = utf8(m.side());
        final int size = 4 + 4 + strLen(side) + 8 + 8 + 4 + 8 + 8;
        final ByteBuffer buf = ByteBuffer.allocate(size);
        writeHeader(buf, TYPE_BOOK_DIFF);
        buf.putInt(m.symbolId());
        putStr(buf, side);
        buf.putLong(m.price());
        buf.putLong(m.newTotalQty());
        buf.putInt(m.orderCount());
        buf.putLong(m.timestampNanos());
        buf.putLong(m.sequence());
        return buf.array();
    }

    public static BookDiffMessage decodeBookDiff(final byte[] bytes) {
        final ByteBuffer buf = wrapAndValidateHeader(bytes, TYPE_BOOK_DIFF);
        final int symbolId = getInt(buf);
        final String side = getStr(buf);
        final long price = getLong(buf);
        final long newTotalQty = getLong(buf);
        final int orderCount = getInt(buf);
        final long timestampNanos = getLong(buf);
        final long sequence = getLong(buf);
        ensureFullyConsumed(buf);
        return new BookDiffMessage(symbolId, side, price, newTotalQty, orderCount, timestampNanos, sequence);
    }

    private static void writeHeader(final ByteBuffer buf, final byte type) {
        buf.put(MAGIC_0);
        buf.put(MAGIC_1);
        buf.put(VERSION);
        buf.put(type);
    }

    private static ByteBuffer wrapAndValidateHeader(final byte[] bytes, final byte expectedType) {
        if (bytes == null || bytes.length < 4) {
            throw new IllegalArgumentException("Truncated Vortex wire frame");
        }
        final ByteBuffer buf = ByteBuffer.wrap(bytes);
        if (buf.get() != MAGIC_0 || buf.get() != MAGIC_1) {
            throw new IllegalArgumentException("Invalid Vortex wire magic header");
        }
        final byte version = buf.get();
        if (version != VERSION) {
            throw new IllegalArgumentException("Unsupported Vortex wire version: " + version);
        }
        final byte type = buf.get();
        if (type != expectedType) {
            throw new IllegalArgumentException("Unexpected message type: expected " + expectedType + ", got " + type);
        }
        return buf;
    }

    private static byte[] utf8(final String s) {
        if (s == null) {
            return null;
        }
        final byte[] encoded = s.getBytes(StandardCharsets.UTF_8);
        if (encoded.length > MAX_STRING_BYTES) {
            throw new IllegalArgumentException("String exceeds max wire length: " + encoded.length);
        }
        return encoded;
    }

    private static int strLen(final byte[] bytes) {
        return 4 + (bytes == null ? 0 : bytes.length);
    }

    private static void putStr(final ByteBuffer buf, final byte[] bytes) {
        if (bytes == null) {
            buf.putInt(-1);
        } else {
            buf.putInt(bytes.length);
            buf.put(bytes);
        }
    }

    private static String getStr(final ByteBuffer buf) {
        if (buf.remaining() < 4) {
            throw new IllegalArgumentException("Truncated string length");
        }
        final int len = buf.getInt();
        if (len == -1) {
            return null;
        }
        if (len < 0 || len > MAX_STRING_BYTES || len > buf.remaining()) {
            throw new IllegalArgumentException("Invalid string length: " + len);
        }
        final byte[] data = new byte[len];
        buf.get(data);
        return new String(data, StandardCharsets.UTF_8);
    }

    private static int getInt(final ByteBuffer buf) {
        if (buf.remaining() < 4) {
            throw new IllegalArgumentException("Truncated int field");
        }
        return buf.getInt();
    }

    private static long getLong(final ByteBuffer buf) {
        if (buf.remaining() < 8) {
            throw new IllegalArgumentException("Truncated long field");
        }
        return buf.getLong();
    }

    private static void ensureFullyConsumed(final ByteBuffer buf) {
        if (buf.hasRemaining()) {
            throw new IllegalArgumentException("Unexpected trailing bytes: " + buf.remaining());
        }
    }
}
