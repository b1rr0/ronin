package com.ronin.swisstable;

/**
 * Hash mixing. Java's {@link Object#hashCode()} is notoriously weak for some
 * types (String in particular clusters badly in the low bits), so we apply a
 * diffusion step before splitting into H1 / H2.
 * <p>
 * The mixer is the finalizer from MurmurHash3 / SplittableRandom — a few xor-
 * shifts and multiplies, good enough to decorrelate neighbouring hash codes.
 */
public final class Hashing {

    private static final long MIX_C1 = 0xBF58476D1CE4E5B9L;
    private static final long MIX_C2 = 0x94D049BB133111EBL;

    private Hashing() {}

    /** Mix a 32-bit user hashCode into a 64-bit value with good diffusion. */
    public static long mix(int hashCode) {
        long h = (long) hashCode & 0xFFFFFFFFL;
        h = (h ^ (h >>> 30)) * MIX_C1;
        h = (h ^ (h >>> 27)) * MIX_C2;
        h = h ^ (h >>> 31);
        return h;
    }

    /** Group selector — everything above the low 7 bits. */
    public static long h1(long hash) {
        return hash >>> 7;
    }
}
