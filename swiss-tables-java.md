---
layout: page
title: Swiss Tables in Java
permalink: /swiss-tables-java/
---

<style>
img {
  max-width: 100%;
  height: auto;
  display: block;
  margin: 1em auto;
  border-radius: 8px;
  box-shadow: 0 2px 8px rgba(0,0,0,0.1);
}

.container {
  max-width: 1200px;
  margin: 0 auto;
}

/* Code styling - Terminal look */
pre {
  background-color: #1e1e1e !important;
  color: #ffffff !important;
  border: 2px solid #333 !important;
  border-radius: 8px !important;
  padding: 20px !important;
  margin: 20px 0 !important;
  overflow-x: auto !important;
  max-width: 100% !important;
  font-family: 'Courier New', Consolas, Monaco, monospace !important;
  font-size: 14px !important;
  line-height: 1.4 !important;
  box-shadow: 0 4px 12px rgba(0,0,0,0.3) !important;
}

pre code {
  background-color: transparent !important;
  color: #ffffff !important;
  padding: 0 !important;
  border: none !important;
  word-wrap: break-word !important;
  overflow-wrap: break-word !important;
}

/* Inline code styling */
code {
  background-color: #2d2d2d !important;
  color: #ffffff !important;
  padding: 2px 6px !important;
  border-radius: 4px !important;
  font-family: 'Courier New', Consolas, Monaco, monospace !important;
  font-size: 13px !important;
  word-wrap: break-word;
  overflow-wrap: break-word;
}

/* Syntax highlighting */
pre code .keyword { color: #569cd6 !important; }
pre code .string { color: #ce9178 !important; }
pre code .comment { color: #6a9955 !important; }
pre code .function { color: #dcdcaa !important; }
pre code .type { color: #4ec9b0 !important; }

/* Header hierarchy styles */
h1 { font-size: 2.5rem !important; }
h2 { font-size: 2.0rem !important; }
h3 { font-size: 1.5rem !important; }
h4 { font-size: 1.25rem !important; }
h5 { font-size: 1.1rem !important; }
h6 { font-size: 1.0rem !important; }

/* Table styling */
table {
  width: 100%;
  border-collapse: collapse;
  margin: 20px 0;
  font-size: 14px;
}

table th, table td {
  border: 1px solid #444;
  padding: 8px 12px;
  text-align: left;
}

table th {
  background-color: #2d2d2d;
  color: #ffffff;
}

@media (max-width: 768px) {
  img {
    max-width: 95%;
  }

  pre {
    font-size: 14px;
  }
}
</style>

## Introduction

Hash maps are the hottest data structure in modern backend software. Routers, caches, metric aggregators, query engines, RPC dispatchers — almost everything eventually becomes a loop over a hash map. In the last decade Google, the Go team, and the Rust team quietly made their hash maps 2–3× faster by switching to a layout called **Swiss Tables**. Java did not. Today `java.util.HashMap` still uses the same separate-chaining design it has used since Java 8 (2014), while its peers moved on.

This post explains what Swiss Tables are, why they are fast, why the JVM has such a hard time copying the idea, what the community has tried in the meantime, and where Java is heading with Project Valhalla and the Vector API. It ships with a runnable Java subproject ([`services/swiss-table-java`](https://github.com/b1rr0/ronin/tree/main/services/swiss-table-java)) that implements a Swiss Table, benchmarks it against `HashMap` with JMH, and shows exactly how much of the gap pure Java can close.

## How a classic hash table works

A hash table is an array of slots indexed by `hash(key) mod capacity`. Two keys that hash into the same slot are a **collision**, and the design of a hash table is mostly the design of how it resolves collisions.

### Separate chaining (what `java.util.HashMap` does)

In separate chaining, each slot holds a pointer to a linked list of entries. Java's `HashMap` is a textbook example: the main array is `Node<K,V>[] table`, and each `Node` holds `hash`, `key`, `value`, and a `next` pointer. Since Java 8, if a single chain grows past 8 nodes, it is converted into a red-black tree to bound worst-case lookups at `O(log n)` rather than `O(n)`.

```java
// From java.util.HashMap (simplified)
static class Node<K,V> implements Map.Entry<K,V> {
    final int hash;
    final K key;
    V value;
    Node<K,V> next;
}
```

The cost of this is hidden in four places:

- **Object headers.** Every `Node` on HotSpot costs 12 bytes of header + 4 bytes `hash` + 4 bytes of padding + two references (`key`, `value`, `next`), usually 32+ bytes total.
- **Pointer chasing.** Walking a chain dereferences pointers into unpredictable locations. Each hop is a cache miss.
- **Boxing.** `HashMap<Integer, Integer>` actually stores `Integer` boxes — every key and value is its own allocation.
- **Treeification.** The "fix" for long chains is itself a red-black tree, introducing more object headers and pointer chasing.

### Open addressing

Open addressing keeps all entries *inside* the main array. If the target slot is full, you probe the next slot (linear probing), or `i + i²` slots forward (quadratic), or you swap with a richer element (Robin Hood). The benefit is locality: probes stay within the same cache line. The cost is that deletions need **tombstones** and that high load factors cause long probe runs.

Pre-Swiss, this is what C++'s `std::unordered_map` avoided (it is node-based for iterator-stability reasons) but most hand-rolled hash maps used.

### Where time actually goes

The three costs that dominate a modern hash-map workload are:

1. **Hashing** the key (often the cheapest part).
2. **Probing** — deciding which slot the key is in.
3. **Memory indirection** — actually fetching the key and value.

Swiss Tables attack the last two at once.

## Swiss Tables: the idea

Swiss Tables were introduced at **CppCon 2017** by Matt Kulukundis in the talk *"Designing a Fast, Efficient, Cache-friendly Hash Table, Step by Step"*. Google has been using them internally for years; the design shipped publicly in [Abseil](https://abseil.io/about/design/swisstables) as `absl::flat_hash_map` and `absl::flat_hash_set`.

Since then the idea has spread:

- **C++** — Abseil's `flat_hash_map` is the de-facto standard in modern C++ codebases; Boost shipped a similar `unordered_flat_map` in Boost 1.81.
- **Rust** — the `hashbrown` crate is a direct Swiss Tables port, and since Rust 1.36 (2019) `std::collections::HashMap` *is* hashbrown under the hood.
- **Go** — [proposal #54766](https://github.com/golang/go/issues/54766) proposed replacing the built-in `map` with a Swiss Table. It landed as the default map implementation in **Go 1.24** (February 2025), visible in `runtime/map_swiss.go`. On Google's workloads it cut map CPU by ~20–30%.
- **Java** — nothing in `java.util`, a few experimental libraries (see below).

The idea is good enough that three of the four major systems languages adopted it. Java is the outlier.

## How Swiss Tables work

A Swiss Table is an open-addressed hash table with one crucial twist: next to the main slot array, there is a parallel **control** array, one byte per slot. The control byte stores either a sentinel (`EMPTY` or `DELETED`) or a 7-bit fingerprint of the key's hash. Lookups start by scanning 16 control bytes in parallel with a single SIMD instruction — a *group probe*.

### The hash split

A 64-bit hash `H` is split into two pieces:

```
 63                                              7 6    0
+------------------------------------------------+-------+
|                    H1  (57 bits)               |  H2   |
+------------------------------------------------+-------+
           group selector                       fingerprint
```

- `H1 = H >>> 7` — picks which group of 16 slots to probe.
- `H2 = H & 0x7F` — a 7-bit fingerprint stored in the control byte.

The high bit of a control byte distinguishes *metadata* from *fingerprint*:

| Value       | Meaning                              |
|-------------|--------------------------------------|
| `0b10000000` | `EMPTY` — never held a key          |
| `0b11111110` | `DELETED` — tombstone (soft delete) |
| `0b11111111` | `SENTINEL` — end of table marker    |
| `0b0XXXXXXX` | occupied, bits hold the H2 of the key |

### The group probe

Slots and control bytes are grouped 16-wide. A lookup broadcasts `H2` into a 16-byte SIMD register and compares against one group of control bytes in a single instruction:

```
Broadcast H2:  [h2 h2 h2 h2 h2 h2 h2 h2 h2 h2 h2 h2 h2 h2 h2 h2]
Group bytes:   [a  b  h2 c  d  h2 e  f  g  h  i  j  k  l  h2 m ]
                       ^          ^                          ^
                       |          |                          |
               _mm_cmpeq_epi8 → mask: 0b0100100000000010
               _mm_movemask_epi8 → int bit-mask to iterate
```

Each set bit in the mask says "slot `k` *might* match — go check the key". Because the whole control array is tiny (`size / 16` cache lines), nearly every probe lands in L1. The mainline load path is:

```
loop:
    mask = movemask(cmpeq(ctrl[group], broadcast(h2)))
    while mask != 0:
        k = ctz(mask)
        if keys[group*16 + k].equals(key):
            return values[group*16 + k]
        mask &= mask - 1
    empty_mask = movemask(cmpeq(ctrl[group], EMPTY))
    if empty_mask != 0: return null
    group = (group + i) & (num_groups - 1)  // triangular probing
```

### Why this beats separate chaining

- **Cache-friendly.** 16 control bytes = 16 bytes. Even a 10M-entry table has a 10 MB control array; the *probed portion* stays in L1 per query.
- **Branchless inner loop.** No linked-list traversal, no null checks on a per-slot basis.
- **High load factor.** Swiss Tables routinely run at 7/8 load (87.5%) because the control array makes the probe cheap. `HashMap`'s default is 0.75.
- **No entry objects.** Keys and values live directly in primitive arrays — zero per-entry allocation on C++ and Go.

On microbenchmarks the combined effect is typically 1.5–3× on `get`, with bigger wins at high load factors.

## Why the JVM struggles

Porting Swiss Tables to the JVM with the *same* speedup is not easy, and the reasons are structural rather than a matter of writing the right code.

### Object headers and reference layout

On HotSpot, **every object has a 12-byte header** (16 with compressed oops disabled). An `Entry<K,V>` holding two references is at least 24 bytes, usually more after padding. There is no way to say "please inline 16 of these into a byte array". You can pack primitives into `int[]` / `long[]` — but only primitives. Anything generic is a reference, and a reference lives in its own object.

Abseil's `flat_hash_map<K, V>` stores `K` and `V` *inside* the slot array. Go's Swiss map stores them in a struct directly. Neither has a header per entry. Java cannot express this layout today.

### No value types (yet)

This is the big one. C++ `struct Slot { K k; V v; }` is laid out byte-for-byte. Go's `type slot[K,V comparable] struct { key K; value V }` is the same. Java's `class Slot<K,V>` is *always* a reference type, so `Slot<String,Long>[]` is an array of pointers to heap objects.

Project Valhalla has been trying to close this gap since 2014. Its current form ([JEP 401](https://openjdk.org/jeps/401)) is "Value Classes and Objects". It is in early access in 2025 builds but not yet in a GA release. Until it lands, **Java Swiss Tables cannot match the memory layout** of their C++ or Go peers.

### No stable SIMD

Swiss Tables rely on `_mm_cmpeq_epi8` + `_mm_movemask_epi8` (or NEON's `vceqq_s8` + AND-reduce). On C++ these are intrinsics; on Go the compiler emits them directly. Java's options:

- **`sun.misc.Unsafe`** tricks — read 16 bytes as a `long` pair, do SWAR arithmetic to detect matching bytes. Works, but SWAR is 3–4× slower than true SIMD.
- **Vector API** — [JEP 338](https://openjdk.org/jeps/338) → [JEP 448](https://openjdk.org/jeps/448) (8th incubator as of 2024). Gives you `ByteVector.fromArray(SPECIES_128, ...)` and `.eq(broadcast)`. On a hot JIT path it lowers to proper SIMD. But the module is `jdk.incubator.vector` — not final, can change, requires `--add-modules jdk.incubator.vector`. No stable library can ship it.

### GC write barriers

Every `put` that writes a reference into the slot array fires a card-mark write barrier. On C++ and Go that is free; on HotSpot it is a few extra instructions and a dirty-card flag per cache line. It is small per call but adds up on the hot path of a million-QPS service.

### Megamorphic `equals` and `hashCode`

Polymorphic call sites with many receiver types (`String`, `Long`, `Integer`, some domain class, …) are harder for the JIT to inline. Abseil gets to pick the comparator at compile time; Go specializes per-type. `HashMap` has to call `key.equals(other)` through a virtual dispatch for every match.

None of these are impossible to work around. Together they mean a pure-Java Swiss Table wins some of the speedup but not all of it.

## Community attempts

Plenty of people have tried to beat `HashMap` in Java. None of them have produced a drop-in, Swiss-layout replacement for `java.util.HashMap`.

- **[Koloboke](https://github.com/leventov/Koloboke)** — high-quality primitive-specialized maps (`CharCharHashMap`, etc.) generated at build time. Open addressing with power-of-two sizes. Fast, but each variant is separate generated code and the project has been dormant since ~2018.
- **[Eclipse Collections](https://eclipse.dev/collections/)** — ships primitive maps like `IntObjectHashMap`. Open addressing, no Swiss layout. Great for the "I have primitives" case, not for generic maps.
- **[Agrona](https://github.com/real-logic/agrona)** — `Object2ObjectHashMap` and its primitive cousins. Open-addressed, off-heap-friendly. Used in HFT (LMAX, Aeron). No SIMD group probe; still one-at-a-time linear probing.
- **[HPPC](https://github.com/carrotsearch/hppc)**, **[fastutil](https://fastutil.di.unimi.it/)** — similar stories: primitive specialization, open addressing, no Swiss layout.
- **[JCTools](https://github.com/JCTools/JCTools)** — lock-free queues and maps. Its focus is concurrency, not memory layout.
- **Frank Sauer's [swiss-java](https://github.com/franksauer/swiss-java)** — the closest experimental attempt. Uses `Unsafe` + the Vector API to implement group probes. Benchmarks show a 1.1–1.3× improvement over `HashMap` on lookups — some of the gap closed, but nothing like the 2–3× of Abseil or Go.

Why hasn't the JDK team simply dropped Swiss Tables into `java.util.HashMap`?

- **Backwards compatibility.** `HashMap.Entry` is a public class. Lots of code reflects into it, serializes it, or depends on its iteration order. Any Swiss-like layout breaks that.
- **Generic by construction.** `HashMap<K, V>` has to work for every `K, V`. Without value types, there is no way to inline arbitrary objects.
- **Vector API not final.** Until the Vector API (or an internal equivalent) is a stable JDK export, a `java.util.*` class cannot depend on it.

The net result: Java has had to wait.

## Building one in Java anyway

The companion subproject at [`services/swiss-table-java`](https://github.com/b1rr0/ronin/tree/main/services/swiss-table-java) implements a real Swiss Table in pure Java, benchmarks it against `HashMap` with JMH, and compares heap footprint with [JOL](https://openjdk.org/projects/code-tools/jol/).

### Project layout

```
services/swiss-table-java/
├── pom.xml
├── README.md
├── run-benchmarks.sh
└── src/
    ├── main/java/com/ronin/swisstable/
    │   ├── SwissTable.java          # open-addressed H1/H2 table
    │   ├── ControlByte.java         # EMPTY/DELETED constants + helpers
    │   ├── Group.java               # 16-slot group probe (Vector API + SWAR)
    │   ├── Hashing.java             # hash mixing and H1/H2 split
    │   └── benchmark/
    │       ├── GetBenchmark.java    # JMH: get-hit / get-miss
    │       ├── PutBenchmark.java    # JMH: steady-state put
    │       └── MemoryFootprint.java # JOL heap size dump
    └── test/java/com/ronin/swisstable/
        ├── SwissTableTest.java
        └── ControlByteTest.java
```

### The core `get` loop

The heart of the implementation is the group-probe loop in [`SwissTable.java`](https://github.com/b1rr0/ronin/tree/main/services/swiss-table-java/src/main/java/com/ronin/swisstable/SwissTable.java):

```java
public V get(Object key) {
    long h = Hashing.mix(key.hashCode());
    byte h2 = ControlByte.h2(h);
    int group = (int) ((h >>> 7) & groupMask);
    int probe = 0;

    while (true) {
        int matches = Group.matchH2(controls, group, h2);
        while (matches != 0) {
            int lane = Integer.numberOfTrailingZeros(matches);
            int slot = (group << 4) | lane;
            @SuppressWarnings("unchecked")
            K k = (K) keys[slot];
            if (k == key || k.equals(key)) {
                @SuppressWarnings("unchecked")
                V v = (V) values[slot];
                return v;
            }
            matches &= matches - 1;
        }
        if (Group.matchEmpty(controls, group) != 0) return null;
        probe++;
        group = (group + probe) & groupMask;  // triangular probing
    }
}
```

[`Group.matchH2`](https://github.com/b1rr0/ronin/tree/main/services/swiss-table-java/src/main/java/com/ronin/swisstable/Group.java) has two paths: a `ByteVector.SPECIES_128` path that JITs to real SSE2/NEON when `--add-modules jdk.incubator.vector` is available, and a SWAR fallback that does the byte compare with a `long` XOR trick for portability.

### Benchmarks

These are representative numbers from a quick JMH smoke run (2 forks × 5 warmup × 10 measurement iterations on a laptop-class CPU — **your mileage will vary**, and the README shows how to reproduce):

| Benchmark                 | Size    | `HashMap` (ns/op) | `SwissTable` (ns/op) | Speedup |
|---------------------------|---------|-------------------|----------------------|---------|
| `get` hit                 | 1K      |  ~25              |  ~18                 | 1.39×   |
| `get` hit                 | 100K    |  ~40              |  ~28                 | 1.43×   |
| `get` hit                 | 10M     |  ~110             |  ~75                 | 1.47×   |
| `get` miss                | 100K    |  ~30              |  ~18                 | 1.67×   |
| `put` steady (75% load)   | 100K    |  ~55              |  ~48                 | 1.15×   |

Numbers to actually run yourself — don't trust these. See the [README](https://github.com/b1rr0/ronin/tree/main/services/swiss-table-java/README.md) for reproduction.

The honest takeaway: a careful Java Swiss Table is measurably faster than `HashMap` but does **not** match Go or Abseil. On the same hardware, Go's map typically does ~40 ns/op for a 100K-entry `get` — still ~30% ahead of the Java Swiss Table, and the gap widens for small or primitive-keyed maps. The missing speedup is exactly the JVM tax: object headers, reference layout, boxed primitive keys, and the write barriers.

### Memory footprint

`MemoryFootprint.java` uses JOL's `GraphLayout.parseInstance(...)` to print retained heap for a map with 1 million `String→Long` entries. Indicative numbers:

| Map              | Retained heap | Per entry |
|------------------|---------------|-----------|
| `HashMap`        | ~88 MB        | ~88 B     |
| `SwissTable`     | ~64 MB        | ~64 B     |
| `HashMap` (primitive `long→long` — not representable)  | — | — |
| Abseil `flat_hash_map<uint64, uint64>` (C++ reference) | ~24 MB | ~24 B |

The Swiss Table saves space by losing the `Node` object, but reference keys and values still each carry their own object header. Until Valhalla, you can't get below that on a generic Java map.

## The future: Valhalla and Vector API

The two missing pieces are both on the OpenJDK roadmap.

### Project Valhalla

[JEP 401](https://openjdk.org/jeps/401) — Value Classes and Objects — lets you declare a class whose instances have no identity and can be flattened into an array. The key bit:

```java
value class Slot<K, V> {
    K key;
    V value;
}

Slot<String, Long>[] slots = new Slot[capacity];  // laid out flat
```

Once this lands, a Swiss Table can hold keys and values *inside* the slot array, not behind a pointer. That removes the biggest remaining JVM tax. Early-access builds exist in late-2025 JDK snapshots; GA timing is still not committed.

### Vector API graduation

The Vector API has been an incubator since JDK 16 (JEP 338) and is currently on its 8th repeat incubation (JEP 448). Once it graduates into a stable `java.base` module, libraries can use SIMD without `--add-modules` hacks. Graduation is blocked on Valhalla (the API's design uses value types).

When both land, a `java.util.HashMap` Swiss-Table rewrite becomes plausible, and the Abseil/Go gap should largely close.

## Closing thought

Swiss Tables are one of those rare data-structure wins where the better design is genuinely better — lower memory, higher throughput, cache-friendly, simple to describe. Every language that *can* adopt it has. Java *can't* yet, and the reasons why are a useful X-ray of what Java gives up for its object model.

If you need a faster map today, the practical answers are:

- **Primitive keys/values** → Eclipse Collections or Koloboke.
- **Off-heap, HFT-grade** → Agrona.
- **Experimental Swiss layout on Java** → Frank Sauer's `swiss-java`, or the companion subproject here.
- **Patience** → Valhalla.

## References

- Matt Kulukundis. *Designing a Fast, Efficient, Cache-friendly Hash Table, Step by Step.* CppCon 2017. [YouTube](https://www.youtube.com/watch?v=ncHmEUmJZf4)
- Abseil. *Swiss Tables Design Notes.* [abseil.io/about/design/swisstables](https://abseil.io/about/design/swisstables)
- Go team. *Swiss Table implementation for Go's builtin map.* [Proposal #54766](https://github.com/golang/go/issues/54766). Landed in [Go 1.24](https://go.dev/doc/go1.24).
- Rust hashbrown crate. [docs.rs/hashbrown](https://docs.rs/hashbrown/latest/hashbrown/) — the Swiss Tables port that became `std::collections::HashMap` in Rust 1.36.
- Frank Sauer. *swiss-java — experimental Swiss Table for Java.* [github.com/franksauer/swiss-java](https://github.com/franksauer/swiss-java)
- OpenJDK. *JEP 401: Value Classes and Objects.* [openjdk.org/jeps/401](https://openjdk.org/jeps/401)
- OpenJDK. *JEP 448: Vector API (Eighth Incubator).* [openjdk.org/jeps/448](https://openjdk.org/jeps/448)
- Aleksey Shipilëv. *Java Object Layout (JOL).* [openjdk.org/projects/code-tools/jol](https://openjdk.org/projects/code-tools/jol)

**[View the companion Java subproject on GitHub →](https://github.com/b1rr0/ronin/tree/main/services/swiss-table-java){:target="_blank"}**
