package com.ronin.swisstable;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ControlByteTest {

    @Test
    void emptyHasHighBit() {
        assertEquals((byte) 0x80, ControlByte.EMPTY);
        assertTrue(ControlByte.isEmpty(ControlByte.EMPTY));
        assertFalse(ControlByte.isFull(ControlByte.EMPTY));
    }

    @Test
    void deletedHasHighBit() {
        assertEquals((byte) 0xFE, ControlByte.DELETED);
        assertTrue(ControlByte.isDeleted(ControlByte.DELETED));
        assertFalse(ControlByte.isFull(ControlByte.DELETED));
    }

    @Test
    void sentinelDistinct() {
        assertEquals((byte) 0xFF, ControlByte.SENTINEL);
        assertFalse(ControlByte.isFull(ControlByte.SENTINEL));
    }

    @Test
    void fingerprintMasksHighBit() {
        for (long h : new long[]{0L, 1L, 0x7FL, 0xFFL, 0xFFFF_FFFF_FFFF_FFFFL}) {
            byte h2 = ControlByte.h2(h);
            assertTrue((h2 & 0x80) == 0, "h2 must have cleared top bit, got " + h2);
            assertTrue(ControlByte.isFull(h2), "h2 byte should count as 'full'");
        }
    }

    @Test
    void fullBytesAreAllLow7Bit() {
        for (int v = 0; v < 128; v++) {
            assertTrue(ControlByte.isFull((byte) v));
        }
        for (int v = 128; v < 256; v++) {
            assertFalse(ControlByte.isFull((byte) v));
        }
    }
}
