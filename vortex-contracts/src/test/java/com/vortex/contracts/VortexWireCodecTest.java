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
