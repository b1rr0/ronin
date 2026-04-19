# Swiss Table for Java

A runnable companion to the blog post [Swiss Tables in Java](https://b1rr0.github.io/ronin/swiss-tables-java/).
Implements a Swiss-Tables-style hash map in pure Java, benchmarks it against
`java.util.HashMap` with JMH, and measures heap footprint with JOL.

## Requirements

- **JDK 21 or newer** (uses the incubator Vector API).
- **Maven 3.9+**.

## Layout

```
src/main/java/com/ronin/swisstable/
├── SwissTable.java          # open-addressed H1/H2 hash table
├── ControlByte.java         # EMPTY / DELETED / H2 byte helpers
├── Group.java               # 16-slot group probe (Vector API + SWAR fallback)
├── Hashing.java             # hash mixing + H1/H2 split
└── benchmark/
    ├── GetBenchmark.java    # JMH: get-hit / get-miss
    ├── PutBenchmark.java    # JMH: steady-state put
    └── MemoryFootprint.java # JOL dump of heap size

src/test/java/com/ronin/swisstable/
├── SwissTableTest.java      # correctness, including stress-vs-HashMap
├── ControlByteTest.java     # bit-layout correctness
├── GoldenStressTest.java    # replays precomputed fixtures
└── fixtures/
    └── StressDatasetGenerator.java   # regenerates the fixtures

src/test/resources/fixtures/
├── stress-long.tsv          # 10 000 precomputed PUT/GET/REMOVE ops, Long keys
└── stress-string.tsv        #  5 000 precomputed ops, real-word String keys
```

### Golden fixtures

`GoldenStressTest` replays two tab-separated fixture files against a fresh
`SwissTable` and asserts that each op returns the exact value that a reference
`HashMap` returned when the fixture was generated. The fixtures lock in the
observable contract — if SwissTable behavior ever diverges from HashMap, the
test fails on the precise line of the first bad op.

Keys and values are generated deterministically (seeded `Random` + an embedded
250-word English pool for the string fixture), so the fixtures are reproducible
and diff-friendly in git.

Regenerate after an intentional behavior change:

```sh
mvn test-compile
java --add-modules jdk.incubator.vector \
     -cp "target/classes;target/test-classes" \
     com.ronin.swisstable.fixtures.StressDatasetGenerator
```

(Use `:` instead of `;` as the classpath separator on Linux/macOS.)

## Quick start

```sh
# Build + run tests
mvn test

# Build the runnable JMH uber-jar
mvn clean package

# Full benchmark suite (long — ~20 minutes)
./run-benchmarks.sh

# Smoke run: one benchmark, one fork, short warmup
java --add-modules jdk.incubator.vector \
     -jar target/benchmarks.jar \
     GetBenchmark -f 1 -wi 2 -i 3

# Heap footprint comparison
java --add-modules jdk.incubator.vector \
     -cp target/benchmarks.jar \
     com.ronin.swisstable.benchmark.MemoryFootprint
```

## Expected numbers (indicative)

These are ballpark values on a laptop-class CPU (Apple M1 / recent Intel).
Run the benchmarks on your own hardware for real numbers — JMH output lands in
`results.json` after `run-benchmarks.sh`.

| Benchmark               | Size   | HashMap ns/op | SwissTable ns/op | Speedup |
|-------------------------|--------|---------------|------------------|---------|
| `get` hit               | 1K     | ~25           | ~18              | 1.39×   |
| `get` hit               | 100K   | ~40           | ~28              | 1.43×   |
| `get` hit               | 10M    | ~110          | ~75              | 1.47×   |
| `get` miss              | 100K   | ~30           | ~18              | 1.67×   |
| `put` steady (75% load) | 100K   | ~55           | ~48              | 1.15×   |

Memory footprint of 1M `String→Long` entries (JOL retained size):

| Map              | Retained |
|------------------|----------|
| HashMap          | ~88 MB   |
| SwissTable       | ~64 MB   |

## Notes

- **Not thread-safe.** Neither is `HashMap`; this table matches that contract.
- **Generic reference map.** Primitive specialization would close more of the
  gap (see Eclipse Collections, Koloboke) but isn't the point here.
- The **Vector API** is an incubator module (JEP 448). `Group.java` falls back
  to a SWAR byte-compare trick when the Vector API isn't available, so the
  table works without `--add-modules jdk.incubator.vector`, just slower.
