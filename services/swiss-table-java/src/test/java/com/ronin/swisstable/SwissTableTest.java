package com.ronin.swisstable;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Random;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SwissTableTest {

    @Test
    void putAndGetSingle() {
        SwissTable<String, Integer> t = new SwissTable<>();
        assertNull(t.put("a", 1));
        assertEquals(1, t.get("a"));
        assertEquals(1, t.size());
        assertTrue(t.containsKey("a"));
    }

    @Test
    void putReplacesValue() {
        SwissTable<String, Integer> t = new SwissTable<>();
        t.put("a", 1);
        assertEquals(1, t.put("a", 2));
        assertEquals(2, t.get("a"));
        assertEquals(1, t.size());
    }

    @Test
    void getAbsentReturnsNull() {
        SwissTable<String, Integer> t = new SwissTable<>();
        assertNull(t.get("missing"));
        assertFalse(t.containsKey("missing"));
    }

    @Test
    void removeTombstonesAndAllowsReinsert() {
        SwissTable<String, Integer> t = new SwissTable<>();
        t.put("a", 1);
        t.put("b", 2);
        t.put("c", 3);
        assertEquals(2, t.remove("b"));
        assertNull(t.get("b"));
        assertEquals(2, t.size());
        // reinsert and verify
        assertNull(t.put("b", 22));
        assertEquals(22, t.get("b"));
    }

    @Test
    void nullKeyRejected() {
        SwissTable<String, Integer> t = new SwissTable<>();
        assertThrows(NullPointerException.class, () -> t.put(null, 1));
        assertThrows(NullPointerException.class, () -> t.get(null));
    }

    @Test
    void nullValueRejected() {
        SwissTable<String, Integer> t = new SwissTable<>();
        assertThrows(NullPointerException.class, () -> t.put("a", null));
    }

    @Test
    void resizeKeepsEntries() {
        SwissTable<Integer, Integer> t = new SwissTable<>(8);
        int n = 10_000;
        for (int i = 0; i < n; i++) t.put(i, i * 7);
        assertEquals(n, t.size());
        for (int i = 0; i < n; i++) {
            assertEquals(i * 7, t.get(i), "missing key " + i);
        }
        assertTrue(t.capacity() >= n);
    }

    @Test
    void forEachVisitsAllEntries() {
        SwissTable<Integer, Integer> t = new SwissTable<>();
        for (int i = 0; i < 100; i++) t.put(i, i);
        Set<Integer> seen = new HashSet<>();
        t.forEach((k, v) -> {
            assertEquals(k, v);
            seen.add(k);
        });
        assertEquals(100, seen.size());
    }

    @Test
    void clearEmptiesTable() {
        SwissTable<Integer, Integer> t = new SwissTable<>();
        for (int i = 0; i < 100; i++) t.put(i, i);
        t.clear();
        assertEquals(0, t.size());
        for (int i = 0; i < 100; i++) assertNull(t.get(i));
    }

    @Test
    void collidingKeysAreIndependent() {
        // HashKey always reports the same hashCode → forces probes
        SwissTable<HashKey, Integer> t = new SwissTable<>();
        for (int i = 0; i < 50; i++) t.put(new HashKey(i), i);
        for (int i = 0; i < 50; i++) {
            assertEquals(i, t.get(new HashKey(i)), "colliding key " + i + " lost");
        }
    }

    @Test
    void stressAgainstHashMap() {
        long seed = 0xC0FFEEL;
        Random rng = new Random(seed);
        HashMap<Long, Long> ref = new HashMap<>();
        SwissTable<Long, Long> t = new SwissTable<>();

        int ops = 100_000;
        for (int i = 0; i < ops; i++) {
            long key = rng.nextLong() & 0x3FFF;      // 16K distinct keys → lots of replacement
            int op = rng.nextInt(10);
            if (op < 6) {
                Long v = rng.nextLong();
                Long a = ref.put(key, v);
                Long b = t.put(key, v);
                assertEquals(a, b, "put disagree at op " + i);
            } else if (op < 9) {
                Long a = ref.get(key);
                Long b = t.get(key);
                assertEquals(a, b, "get disagree at op " + i);
            } else {
                Long a = ref.remove(key);
                Long b = t.remove(key);
                assertEquals(a, b, "remove disagree at op " + i);
            }
            assertEquals(ref.size(), t.size(), "size disagree at op " + i);
        }

        // Final full consistency check
        for (var e : ref.entrySet()) {
            assertEquals(e.getValue(), t.get(e.getKey()));
        }
    }

    /** Always-collide key — stresses the probe path. */
    private record HashKey(int id) {
        @Override public int hashCode() { return 42; }
    }
}
