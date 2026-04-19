package com.ronin.swisstable;

import org.junit.jupiter.api.Test;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * Golden-file stress test. Replays a precomputed sequence of
 * {@code PUT / GET / REMOVE} ops against a fresh {@link SwissTable} and
 * asserts that every op produces the same return value that a reference
 * {@link java.util.HashMap} produced when the fixture was generated.
 * <p>
 * Fixtures live in {@code src/test/resources/fixtures/} and are produced by
 * {@link com.ronin.swisstable.fixtures.StressDatasetGenerator}. If SwissTable
 * behavior ever diverges from HashMap, these tests fail on the exact line
 * number of the first diverging op — much easier to debug than a live
 * randomized diff.
 */
class GoldenStressTest {

    @Test
    void longFixture() throws IOException {
        replay("/fixtures/stress-long.tsv", Long::parseLong, Long::parseLong);
    }

    @Test
    void stringFixture() throws IOException {
        replay("/fixtures/stress-string.tsv", Function.identity(), Long::parseLong);
    }

    private <K, V> void replay(
            String resource,
            Function<String, K> parseKey,
            Function<String, V> parseValue) throws IOException {

        SwissTable<K, V> table = new SwissTable<>();
        InputStream in = getClass().getResourceAsStream(resource);
        assertNotNull(in, "fixture not found on classpath: " + resource);

        int lineNumber = 0;
        int ops = 0;
        try (BufferedReader r = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
            String line;
            while ((line = r.readLine()) != null) {
                lineNumber++;
                if (line.isBlank() || line.startsWith("#")) continue;

                String[] parts = line.split("\t", -1);
                if (parts.length != 4) {
                    throw new IllegalStateException(
                        resource + ":" + lineNumber + " expected 4 columns, got " + parts.length);
                }

                String op = parts[0];
                K key = parseKey.apply(parts[1]);
                String expectedStr = parts[3];
                V expected = "null".equals(expectedStr) ? null : parseValue.apply(expectedStr);

                switch (op) {
                    case "PUT" -> {
                        V val = parseValue.apply(parts[2]);
                        V actual = table.put(key, val);
                        assertEquals(expected, actual,
                            () -> resource + ":" + lineNumber + " PUT key=" + key);
                    }
                    case "GET" -> {
                        V actual = table.get(key);
                        assertEquals(expected, actual,
                            () -> resource + ":" + lineNumber + " GET key=" + key);
                    }
                    case "REMOVE" -> {
                        V actual = table.remove(key);
                        assertEquals(expected, actual,
                            () -> resource + ":" + lineNumber + " REMOVE key=" + key);
                    }
                    default -> throw new IllegalStateException(
                        resource + ":" + lineNumber + " unknown op: " + op);
                }
                ops++;
            }
        }

        // Sanity: the fixture did some actual work.
        org.junit.jupiter.api.Assertions.assertTrue(ops > 0, "fixture was empty");
    }
}
