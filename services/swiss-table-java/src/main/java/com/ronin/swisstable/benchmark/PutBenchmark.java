package com.ronin.swisstable.benchmark;

import com.ronin.swisstable.SwissTable;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

import java.util.HashMap;
import java.util.concurrent.TimeUnit;

/**
 * Measures steady-state {@code put} latency. Each invocation rebuilds a fresh
 * map and populates it to {@code size} entries, so the per-op timing includes
 * allocation, hashing, probing and rehashing.
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 10, time = 1)
@Fork(value = 2, jvmArgsAppend = {"--add-modules", "jdk.incubator.vector"})
@State(Scope.Benchmark)
public class PutBenchmark {

    @Param({"1000", "100000"})
    public int size;

    private Long[] keys;

    @Setup(Level.Trial)
    public void genKeys() {
        keys = new Long[size];
        long seed = 0xDEADBEEFCAFEBABEL;
        for (int i = 0; i < size; i++) {
            seed = mix64(seed);
            keys[i] = seed;
        }
    }

    private static long mix64(long z) {
        z = (z ^ (z >>> 30)) * 0xBF58476D1CE4E5B9L;
        z = (z ^ (z >>> 27)) * 0x94D049BB133111EBL;
        return z ^ (z >>> 31);
    }

    @Benchmark
    public void hashMapPutAll(Blackhole bh) {
        HashMap<Long, Long> m = new HashMap<>(size * 2);
        for (Long k : keys) m.put(k, k);
        bh.consume(m);
    }

    @Benchmark
    public void swissTablePutAll(Blackhole bh) {
        SwissTable<Long, Long> m = new SwissTable<>(size);
        for (Long k : keys) m.put(k, k);
        bh.consume(m);
    }
}
