package com.ronin.swisstable.benchmark;

import com.ronin.swisstable.SwissTable;
import org.openjdk.jol.info.GraphLayout;

import java.util.HashMap;

/**
 * Compares the retained heap of {@link HashMap} against {@link SwissTable}
 * for a reference workload of one million {@code String→Long} entries.
 * <p>
 * Run:
 * <pre>
 *   mvn clean package
 *   java --add-modules jdk.incubator.vector \
 *        -cp target/benchmarks.jar \
 *        com.ronin.swisstable.benchmark.MemoryFootprint
 * </pre>
 */
public final class MemoryFootprint {

    private static final int N = 1_000_000;

    public static void main(String[] args) {
        HashMap<String, Long> hm = new HashMap<>(N * 2);
        SwissTable<String, Long> st = new SwissTable<>(N);

        long seed = 0x9E3779B97F4A7C15L;
        for (int i = 0; i < N; i++) {
            seed = mix64(seed);
            String k = Long.toUnsignedString(seed, 16);
            Long v = seed;
            hm.put(k, v);
            st.put(k, v);
        }

        System.out.println("=== HashMap (" + N + " entries) ===");
        System.out.println(GraphLayout.parseInstance(hm).toFootprint());

        System.out.println();
        System.out.println("=== SwissTable (" + N + " entries) ===");
        System.out.println(GraphLayout.parseInstance(st).toFootprint());
    }

    private static long mix64(long z) {
        z = (z ^ (z >>> 30)) * 0xBF58476D1CE4E5B9L;
        z = (z ^ (z >>> 27)) * 0x94D049BB133111EBL;
        return z ^ (z >>> 31);
    }

    private MemoryFootprint() {}
}
