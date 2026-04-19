package com.ronin.swisstable;

import jdk.incubator.vector.ByteVector;
import jdk.incubator.vector.VectorOperators;
import jdk.incubator.vector.VectorSpecies;

/**
 * 16-slot group probe. A Swiss Table scans 16 control bytes at once, turning
 * each lookup into a single SIMD compare.
 * <p>
 * Primary path uses the incubator Vector API ({@link ByteVector#SPECIES_128},
 * 16 lanes of {@code byte}) — on x86 this JITs to {@code pcmpeqb + pmovmskb};
 * on AArch64 to the equivalent NEON sequence.
 * <p>
 * A scalar fallback is provided for pedagogical purposes — it is also what
 * the JIT falls back to when the Vector API doesn't lower to SIMD (small
 * CPUs, older JDKs). To run without the incubator module, replace the
 * Vector calls with the scalar versions.
 * <p>
 * Requires {@code --add-modules jdk.incubator.vector} at build and run time.
 */
public final class Group {

    /** Number of slots per group. Must match {@link ByteVector#SPECIES_128} length. */
    public static final int SIZE = 16;

    private static final VectorSpecies<Byte> SPECIES = ByteVector.SPECIES_128;

    private Group() {}

    /**
     * Returns a 16-bit mask whose bit {@code i} is set iff
     * {@code controls[groupIndex*16 + i] == h2}.
     */
    public static int matchH2(byte[] controls, int groupIndex, byte h2) {
        int base = groupIndex << 4;
        ByteVector group = ByteVector.fromArray(SPECIES, controls, base);
        return (int) group.compare(VectorOperators.EQ, h2).toLong();
    }

    /**
     * Returns a 16-bit mask whose bit {@code i} is set iff
     * {@code controls[groupIndex*16 + i] == EMPTY}.
     */
    public static int matchEmpty(byte[] controls, int groupIndex) {
        return matchH2(controls, groupIndex, ControlByte.EMPTY);
    }

    /**
     * Returns a 16-bit mask whose bit {@code i} is set iff the byte's high
     * bit is set — i.e. the slot is EMPTY, DELETED, or SENTINEL (free for
     * re-insertion).
     */
    public static int matchEmptyOrDeleted(byte[] controls, int groupIndex) {
        int base = groupIndex << 4;
        ByteVector group = ByteVector.fromArray(SPECIES, controls, base);
        // byte < 0 (signed) iff high bit is set iff slot is EMPTY/DELETED/SENTINEL
        return (int) group.compare(VectorOperators.LT, (byte) 0).toLong();
    }

    // --- Scalar helpers (kept for clarity and tests) --------------------------

    static int scalarMatchH2(byte[] controls, int groupIndex, byte h2) {
        int base = groupIndex << 4;
        int mask = 0;
        for (int i = 0; i < SIZE; i++) {
            if (controls[base + i] == h2) mask |= (1 << i);
        }
        return mask;
    }

    static int scalarMatchEmpty(byte[] controls, int groupIndex) {
        return scalarMatchH2(controls, groupIndex, ControlByte.EMPTY);
    }

    static int scalarMatchEmptyOrDeleted(byte[] controls, int groupIndex) {
        int base = groupIndex << 4;
        int mask = 0;
        for (int i = 0; i < SIZE; i++) {
            if ((controls[base + i] & 0x80) != 0) mask |= (1 << i);
        }
        return mask;
    }
}
