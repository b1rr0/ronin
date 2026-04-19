package com.ronin.swisstable;

import java.util.Arrays;
import java.util.Objects;
import java.util.function.BiConsumer;

/**
 * A Swiss-Tables-style open-addressed hash map.
 * <p>
 * The design follows Abseil's {@code flat_hash_map}:
 * <ul>
 *   <li>A parallel {@link #controls} byte array, one byte per slot, holds
 *       either a 7-bit fingerprint (H2) of the key's mixed hash, or an EMPTY
 *       / DELETED marker.</li>
 *   <li>Slots are organised into groups of {@link Group#SIZE}. Lookups compare
 *       the fingerprint against 16 control bytes at once with a single SIMD
 *       compare (see {@link Group}).</li>
 *   <li>Collision resolution uses triangular probing over whole groups:
 *       {@code group = (group + probe) & groupMask}, {@code probe += 1}.</li>
 *   <li>The table resizes when the load factor reaches 7/8.</li>
 * </ul>
 * <p>
 * Null keys and null values are rejected with a {@link NullPointerException}.
 * This map is <b>not</b> thread-safe.
 */
public final class SwissTable<K, V> {

    private static final int MIN_GROUPS = 2;           // 32 slots
    private static final int LOAD_FACTOR_NUM = 7;
    private static final int LOAD_FACTOR_DEN = 8;

    private byte[] controls;
    private Object[] keys;
    private Object[] values;

    private int groupMask;   // numGroups - 1
    private int size;        // live entries
    private int growthLeft;  // inserts remaining before resize

    public SwissTable() {
        this(MIN_GROUPS);
    }

    public SwissTable(int initialCapacity) {
        int requestedGroups = Math.max(MIN_GROUPS, (initialCapacity + Group.SIZE - 1) / Group.SIZE);
        allocate(roundUpPow2(requestedGroups));
    }

    private static int roundUpPow2(int n) {
        if (n <= 1) return 1;
        int highest = Integer.highestOneBit(n - 1);
        return highest << 1;
    }

    private void allocate(int numGroups) {
        int cap = numGroups * Group.SIZE;
        this.controls = new byte[cap];
        Arrays.fill(this.controls, ControlByte.EMPTY);
        this.keys = new Object[cap];
        this.values = new Object[cap];
        this.groupMask = numGroups - 1;
        this.size = 0;
        this.growthLeft = (cap * LOAD_FACTOR_NUM) / LOAD_FACTOR_DEN;
    }

    public int size() {
        return size;
    }

    public boolean isEmpty() {
        return size == 0;
    }

    @SuppressWarnings("unchecked")
    public V get(Object key) {
        Objects.requireNonNull(key, "key");
        long h = Hashing.mix(key.hashCode());
        byte h2 = ControlByte.h2(h);
        int group = (int) (Hashing.h1(h) & groupMask);
        int probe = 0;

        while (true) {
            int matches = Group.matchH2(controls, group, h2);
            while (matches != 0) {
                int lane = Integer.numberOfTrailingZeros(matches);
                int slot = (group << 4) | lane;
                Object k = keys[slot];
                if (k == key || (k != null && k.equals(key))) {
                    return (V) values[slot];
                }
                matches &= matches - 1;
            }
            if (Group.matchEmpty(controls, group) != 0) {
                return null;
            }
            probe++;
            group = (group + probe) & groupMask;
        }
    }

    public boolean containsKey(Object key) {
        Objects.requireNonNull(key, "key");
        long h = Hashing.mix(key.hashCode());
        byte h2 = ControlByte.h2(h);
        int group = (int) (Hashing.h1(h) & groupMask);
        int probe = 0;

        while (true) {
            int matches = Group.matchH2(controls, group, h2);
            while (matches != 0) {
                int lane = Integer.numberOfTrailingZeros(matches);
                int slot = (group << 4) | lane;
                Object k = keys[slot];
                if (k == key || (k != null && k.equals(key))) {
                    return true;
                }
                matches &= matches - 1;
            }
            if (Group.matchEmpty(controls, group) != 0) {
                return false;
            }
            probe++;
            group = (group + probe) & groupMask;
        }
    }

    @SuppressWarnings("unchecked")
    public V put(K key, V value) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(value, "value");

        if (growthLeft <= 0) {
            resize((groupMask + 1) << 1);
        }

        long h = Hashing.mix(key.hashCode());
        byte h2 = ControlByte.h2(h);
        int group = (int) (Hashing.h1(h) & groupMask);
        int probe = 0;

        // Track first empty-or-deleted slot we see — we'll insert there if the
        // key isn't already in the table.
        int insertGroup = -1;
        int insertLane = -1;

        while (true) {
            int matches = Group.matchH2(controls, group, h2);
            while (matches != 0) {
                int lane = Integer.numberOfTrailingZeros(matches);
                int slot = (group << 4) | lane;
                Object k = keys[slot];
                if (k == key || (k != null && k.equals(key))) {
                    V old = (V) values[slot];
                    values[slot] = value;
                    return old;
                }
                matches &= matches - 1;
            }
            if (insertGroup == -1) {
                int free = Group.matchEmptyOrDeleted(controls, group);
                if (free != 0) {
                    insertLane = Integer.numberOfTrailingZeros(free);
                    insertGroup = group;
                }
            }
            if (Group.matchEmpty(controls, group) != 0) {
                // Key is not in the table — we have a valid insert slot by
                // the load-factor invariant.
                int slot = (insertGroup << 4) | insertLane;
                if (controls[slot] == ControlByte.EMPTY) {
                    growthLeft--;
                }
                controls[slot] = h2;
                keys[slot] = key;
                values[slot] = value;
                size++;
                return null;
            }
            probe++;
            group = (group + probe) & groupMask;
        }
    }

    @SuppressWarnings("unchecked")
    public V remove(Object key) {
        Objects.requireNonNull(key, "key");
        long h = Hashing.mix(key.hashCode());
        byte h2 = ControlByte.h2(h);
        int group = (int) (Hashing.h1(h) & groupMask);
        int probe = 0;

        while (true) {
            int matches = Group.matchH2(controls, group, h2);
            while (matches != 0) {
                int lane = Integer.numberOfTrailingZeros(matches);
                int slot = (group << 4) | lane;
                Object k = keys[slot];
                if (k == key || (k != null && k.equals(key))) {
                    V old = (V) values[slot];
                    // If this group already has an EMPTY slot, the probe
                    // sequence ends here and it's safe to mark EMPTY.
                    // Otherwise mark DELETED to preserve probe chains.
                    if (Group.matchEmpty(controls, group) != 0) {
                        controls[slot] = ControlByte.EMPTY;
                        growthLeft++;
                    } else {
                        controls[slot] = ControlByte.DELETED;
                    }
                    keys[slot] = null;
                    values[slot] = null;
                    size--;
                    return old;
                }
                matches &= matches - 1;
            }
            if (Group.matchEmpty(controls, group) != 0) {
                return null;
            }
            probe++;
            group = (group + probe) & groupMask;
        }
    }

    public void clear() {
        Arrays.fill(controls, ControlByte.EMPTY);
        Arrays.fill(keys, null);
        Arrays.fill(values, null);
        size = 0;
        growthLeft = (controls.length * LOAD_FACTOR_NUM) / LOAD_FACTOR_DEN;
    }

    @SuppressWarnings("unchecked")
    public void forEach(BiConsumer<? super K, ? super V> action) {
        Objects.requireNonNull(action);
        for (int i = 0; i < controls.length; i++) {
            if (ControlByte.isFull(controls[i])) {
                action.accept((K) keys[i], (V) values[i]);
            }
        }
    }

    @SuppressWarnings("unchecked")
    private void resize(int newGroups) {
        byte[] oldControls = this.controls;
        Object[] oldKeys = this.keys;
        Object[] oldValues = this.values;

        allocate(newGroups);

        for (int i = 0; i < oldControls.length; i++) {
            if (ControlByte.isFull(oldControls[i])) {
                put((K) oldKeys[i], (V) oldValues[i]);
            }
        }
    }

    // --- Introspection used by tests and benchmarks --------------------------

    /** Number of slots (always a multiple of {@link Group#SIZE}). */
    public int capacity() {
        return controls.length;
    }

    /** Package-visible for {@code MemoryFootprint}. */
    byte[] controlsArray() {
        return controls;
    }
}
