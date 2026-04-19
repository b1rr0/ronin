package com.ronin.swisstable;

/**
 * Control byte encoding for a Swiss Table.
 * <p>
 * Each slot has a parallel control byte:
 * <ul>
 *   <li>{@code 0b10000000} — EMPTY (slot never held a key)</li>
 *   <li>{@code 0b11111110} — DELETED (tombstone)</li>
 *   <li>{@code 0b11111111} — SENTINEL (end-of-table marker, unused here)</li>
 *   <li>{@code 0b0XXXXXXX} — occupied, low 7 bits hold the H2 fingerprint</li>
 * </ul>
 * The invariant is: high bit = 0 means "slot is full, H2 is in the low 7 bits".
 */
public final class ControlByte {
    public static final byte EMPTY = (byte) 0x80;
    public static final byte DELETED = (byte) 0xFE;
    public static final byte SENTINEL = (byte) 0xFF;

    private ControlByte() {}

    public static boolean isFull(byte c) {
        return (c & 0x80) == 0;
    }

    public static boolean isEmpty(byte c) {
        return c == EMPTY;
    }

    public static boolean isDeleted(byte c) {
        return c == DELETED;
    }

    /** Fingerprint — lowest 7 bits of the mixed hash. */
    public static byte h2(long hash) {
        return (byte) (hash & 0x7F);
    }
}
