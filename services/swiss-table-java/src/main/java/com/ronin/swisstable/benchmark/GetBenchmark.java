package com.ronin.swisstable.benchmark;

import com.ronin.swisstable.SwissTable;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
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
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Measures lookup latency of {@link SwissTable} against {@link HashMap}.
 * Both maps are populated with the same {@code Long} keys.
 * <p>
 * Run:
 * <pre>
 *   mvn clean package
 *   java --add-modules jdk.incubator.vector -jar target/benchmarks.jar GetBenchmark
 * </pre>
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 10, time = 1)
@Fork(value = 2, jvmArgsAppend = {"--add-modules", "jdk.incubator.vector"})
@State(Scope.Benchmark)
public class GetBenchmark {

    @Param({"1000", "100000", "10000000"})
    public int size;

    private HashMap<Long, Long> hashMap;
    private SwissTable<Long, Long> swissTable;

    private Long[] hitKeys;   // keys present in the map
    private Long[] missKeys;  // keys known to be absent

    private int hitIdx;
    private int missIdx;

    @Setup
    public void setUp() {
        hashMap = new HashMap<>(size * 2);
        swissTable = new SwissTable<>(size);

        // Deterministic splitmix64 key stream.
        long seed = 0x9E3779B97F4A7C15L;
        hitKeys = new Long[size];
        for (int i = 0; i < size; i++) {
            seed = mix64(seed);
            Long k = seed;
            hitKeys[i] = k;
            hashMap.put(k, k);
            swissTable.put(k, k);
        }

        // Miss keys — offset by a large constant so they don't collide.
        missKeys = new Long[size];
        long m = 0xD1B54A32D192ED03L;
        for (int i = 0; i < size; i++) {
            m = mix64(m);
            missKeys[i] = m ^ 0xAAAAAAAAAAAAAAAAL;
        }
    }

    private int nextHitIdx() {
        int i = hitIdx + 1;
        if (i >= hitKeys.length) i = 0;
        hitIdx = i;
        return i;
    }

    private int nextMissIdx() {
        int i = missIdx + 1;
        if (i >= missKeys.length) i = 0;
        missIdx = i;
        return i;
    }

    private static long mix64(long z) {
        z = (z ^ (z >>> 30)) * 0xBF58476D1CE4E5B9L;
        z = (z ^ (z >>> 27)) * 0x94D049BB133111EBL;
        return z ^ (z >>> 31);
    }

    @Benchmark
    public void hashMapGetHit(Blackhole bh) {
        bh.consume(hashMap.get(hitKeys[nextHitIdx()]));
    }

    @Benchmark
    public void swissTableGetHit(Blackhole bh) {
        bh.consume(swissTable.get(hitKeys[nextHitIdx()]));
    }

    @Benchmark
    public void hashMapGetMiss(Blackhole bh) {
        bh.consume(hashMap.get(missKeys[nextMissIdx()]));
    }

    @Benchmark
    public void swissTableGetMiss(Blackhole bh) {
        bh.consume(swissTable.get(missKeys[nextMissIdx()]));
    }

    // Silence unused-type warnings / keep Map visible for reflection tools.
    @SuppressWarnings("unused")
    private Map<Long, Long> mapView() {
        return hashMap;
    }
}
