package com.vortex.contracts;

import org.junit.jupiter.api.Test;

import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class VortexWireCodecTest {

    @Test
    void roundTripsAllMessageTypes() {
        final OrderCommandMessage cmd = new OrderCommandMessage(
                "evt-1", "NEW_ORDER", 1, "BTC-USD", 42L, 7L,
                "BUY", "LIMIT", "GTC", "CANCEL_RESTING", 50_000_00L, 10L, 12345L, 99L);
        assertEquals(cmd, VortexWireCodec.decodeOrderCommand(VortexWireCodec.encodeOrderCommand(cmd)));

        final TradeExecutedMessage trade = new TradeExecutedMessage(
                "trd-1", 100L, 1, 42L, 43L, 7L, 8L, 43L, 42L, 50_000_00L, 5L, "BUY", 12346L, 1L);
        assertEquals(trade, VortexWireCodec.decodeTradeExecuted(VortexWireCodec.encodeTradeExecuted(trade)));

        final OrderLifecycleMessage life = new OrderLifecycleMessage(
                "ord-1", 42L, 7L, 1, "BUY", "PARTIALLY_FILLED", "NONE", 50_000_00L, 10L, 5L, 5L, 12346L, 1L);
        assertEquals(life, VortexWireCodec.decodeOrderLifecycle(VortexWireCodec.encodeOrderLifecycle(life)));

        final BookDiffMessage diff = new BookDiffMessage(1, "BUY", 50_000_00L, 5L, 1, 12346L, 1L);
        assertEquals(diff, VortexWireCodec.decodeBookDiff(VortexWireCodec.encodeBookDiff(diff)));

        final OrderHoldMessage hold = new OrderHoldMessage("sym-1-hold-7", 7L, 42L, 1, "BUY", 1_000L, 9L);
        final byte[] holdBytes = VortexWireCodec.encodeOrderHold(hold);
        assertEquals(hold, VortexWireCodec.decodeOrderHold(holdBytes));
        assertEquals(VortexWireCodec.MessageType.ORDER_HOLD, VortexWireCodec.messageType(holdBytes));
        assertEquals(VortexWireCodec.MessageType.TRADE_EXECUTED,
                VortexWireCodec.messageType(VortexWireCodec.encodeTradeExecuted(trade)));
        assertThrows(IllegalArgumentException.class, () -> VortexWireCodec.messageType(new byte[]{'V', 'X', 1, 99}));
    }

    @Test
    void roundTripsFundsDepositAndRejectsCorruptFrames() {
        final FundsDepositMessage dep = new FundsDepositMessage("dep-42-0001", 42L, "USD", 1_000_000L, 12347L);
        final byte[] encoded = VortexWireCodec.encodeFundsDeposit(dep);
        assertEquals(dep, VortexWireCodec.decodeFundsDeposit(encoded));
        assertEquals(VortexWireCodec.MessageType.FUNDS_DEPOSIT, VortexWireCodec.messageType(encoded));

        final byte[] unknownType = Arrays.copyOf(encoded, encoded.length);
        unknownType[3] = 7;
        assertThrows(IllegalArgumentException.class, () -> VortexWireCodec.messageType(unknownType));
        assertThrows(IllegalArgumentException.class, () -> VortexWireCodec.decodeFundsDeposit(unknownType));

        // every proper prefix is rejected, wherever the cut falls (header, string length, string body, long)
        for (int len = 0; len < encoded.length; len++) {
            final byte[] truncated = Arrays.copyOf(encoded, len);
            assertThrows(IllegalArgumentException.class, () -> VortexWireCodec.decodeFundsDeposit(truncated));
        }
        final byte[] trailing = Arrays.copyOf(encoded, encoded.length + 1);
        assertThrows(IllegalArgumentException.class, () -> VortexWireCodec.decodeFundsDeposit(trailing));
        assertThrows(IllegalArgumentException.class, () -> VortexWireCodec.decodeFundsDeposit(
                VortexWireCodec.encodeOrderHold(new OrderHoldMessage("h", 1L, 2L, 1, "BUY", 5L, 1L))));
    }

    @Test
    void fundsDepositRejectsValuesTheLedgerCannotStore() {
        assertThrows(IllegalArgumentException.class, () -> new FundsDepositMessage("e", 1L, "USD", 0L, 1L));
        assertThrows(IllegalArgumentException.class, () -> new FundsDepositMessage("e", 1L, "USD", -5L, 1L));
        assertThrows(IllegalArgumentException.class, () -> new FundsDepositMessage("e", 0L, "USD", 5L, 1L));
        assertThrows(IllegalArgumentException.class, () -> new FundsDepositMessage("e", 1L, " ", 5L, 1L));
        assertThrows(IllegalArgumentException.class, () -> new FundsDepositMessage("e", 1L, null, 5L, 1L));
        assertThrows(IllegalArgumentException.class, () -> new FundsDepositMessage("e", 1L, "A".repeat(17), 5L, 1L));
        assertThrows(IllegalArgumentException.class, () -> new FundsDepositMessage("", 1L, "USD", 5L, 1L));
        assertThrows(IllegalArgumentException.class, () -> new FundsDepositMessage(null, 1L, "USD", 5L, 1L));
        assertThrows(IllegalArgumentException.class, () -> new FundsDepositMessage("e".repeat(129), 1L, "USD", 5L, 1L));
        new FundsDepositMessage("e".repeat(128), 1L, "A".repeat(16), 1L, 0L); // the limits themselves are allowed

        // a frame that is well formed on the wire but carries a non-positive amount must not decode
        final byte[] encoded = VortexWireCodec.encodeFundsDeposit(new FundsDepositMessage("e", 1L, "USD", 5L, 1L));
        java.nio.ByteBuffer.wrap(encoded).putLong(encoded.length - 16, -5L);
        assertThrows(IllegalArgumentException.class, () -> VortexWireCodec.decodeFundsDeposit(encoded));
    }

    @Test
    void topicSetsIncludeFundsCommandsWithTheSameSuffixRule() {
        assertEquals("funds.commands", TopicNames.defaults().fundsCommands());
        assertEquals("funds.commands.run7", TopicNames.withSuffix("run7").fundsCommands());
        assertEquals("settlement.events.run7", TopicNames.withSuffix("run7").settlementEvents());
    }

    @Test
    void rejectsMalformedOrCorruptedFramesForDlqRouting() {
        final byte[] encoded = VortexWireCodec.encodeBookDiff(
                new BookDiffMessage(1, "SELL", 100L, 0L, 0, 1L, 1L));

        assertThrows(IllegalArgumentException.class, () -> VortexWireCodec.decodeBookDiff(new byte[2]));
        assertThrows(IllegalArgumentException.class, () -> VortexWireCodec.decodeOrderCommand(encoded));

        final byte[] truncated = Arrays.copyOf(encoded, encoded.length - 3);
        assertThrows(IllegalArgumentException.class, () -> VortexWireCodec.decodeBookDiff(truncated));

        final byte[] trailing = Arrays.copyOf(encoded, encoded.length + 1);
        assertThrows(IllegalArgumentException.class, () -> VortexWireCodec.decodeBookDiff(trailing));

        final byte[] badMagic = Arrays.copyOf(encoded, encoded.length);
        badMagic[0] = 'X';
        assertThrows(IllegalArgumentException.class, () -> VortexWireCodec.decodeBookDiff(badMagic));
    }
}
