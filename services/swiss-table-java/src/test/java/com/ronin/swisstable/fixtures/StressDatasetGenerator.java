package com.ronin.swisstable.fixtures;

import java.io.IOException;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Random;

/**
 * Generates deterministic golden-file fixtures for {@code GoldenStressTest}.
 * <p>
 * Each fixture is a tab-separated file with one op per line:
 * <pre>
 *   PUT     &lt;key&gt;   &lt;value&gt;   &lt;previous-or-null&gt;
 *   GET     &lt;key&gt;   -         &lt;current-or-null&gt;
 *   REMOVE  &lt;key&gt;   -         &lt;previous-or-null&gt;
 * </pre>
 * Expected values are computed by running the ops against a reference
 * {@link HashMap}, so the fixture locks in the behavior the SwissTable must
 * match forever.
 * <p>
 * Regenerate (from the {@code services/swiss-table-java} directory):
 * <pre>
 *   mvn test-compile
 *   java --add-modules jdk.incubator.vector \
 *        -cp target/test-classes:target/classes \
 *        com.ronin.swisstable.fixtures.StressDatasetGenerator
 * </pre>
 */
public final class StressDatasetGenerator {

    /** 256 common English nouns — used to make the string fixture look like real data. */
    private static final String[] WORD_POOL = {
        "alpha","beta","gamma","delta","epsilon","zeta","eta","theta","iota","kappa",
        "lambda","mu","nu","xi","omicron","pi","rho","sigma","tau","upsilon",
        "phi","chi","psi","omega","apple","banana","cherry","date","elderberry","fig",
        "grape","honeydew","kiwi","lemon","mango","nectarine","orange","peach","quince","raspberry",
        "strawberry","tangerine","ugli","vanilla","watermelon","xigua","yam","zucchini","red","orange2",
        "yellow","green","blue","indigo","violet","white","black","grey","brown","pink",
        "january","february","march","april","may","june","july","august","september","october",
        "november","december","monday","tuesday","wednesday","thursday","friday","saturday","sunday","weekend",
        "spring","summer","autumn","winter","north","south","east","west","up","down",
        "left","right","front","back","inside","outside","above","below","near","far",
        "river","lake","ocean","sea","stream","creek","pond","bay","gulf","strait",
        "mountain","hill","valley","canyon","plateau","plain","desert","forest","jungle","tundra",
        "cat","dog","bird","fish","horse","cow","pig","sheep","goat","chicken",
        "duck","goose","turkey","rabbit","hamster","mouse","rat","squirrel","deer","bear",
        "lion","tiger","elephant","giraffe","zebra","kangaroo","panda","koala","sloth","otter",
        "eagle","hawk","falcon","owl","sparrow","robin","finch","swallow","crow","raven",
        "salmon","trout","tuna","cod","bass","pike","shark","whale","dolphin","seal",
        "oak","pine","maple","birch","elm","cedar","willow","poplar","aspen","redwood",
        "rose","tulip","daisy","lily","orchid","sunflower","daffodil","violet2","iris","peony",
        "hammer","wrench","screwdriver","pliers","saw","drill","chisel","file","ruler","level",
        "table","chair","desk","sofa","bed","shelf","dresser","mirror","lamp","clock",
        "hat","coat","shirt","pants","shoes","socks","gloves","scarf","belt","tie",
        "book","page","chapter","word","letter","paragraph","sentence","line","title","index",
        "music","song","note","chord","beat","rhythm","melody","harmony","verse","chorus",
        "bread","cheese","butter","milk","egg","flour","sugar","salt","pepper","oil",
        "rice","pasta","soup","salad","pizza","burger","sandwich","cake","pie","cookie",
        "engine","wheel","tire","brake","clutch","gear","mirror2","bumper","hood","trunk"
    };

    private static final int LONG_OPS = 10_000;
    private static final int STRING_OPS = 5_000;
    private static final long LONG_SEED = 0xC0FFEE42L;
    private static final long STRING_SEED = 0xCAFEBABEL;

    public static void main(String[] args) throws IOException {
        Path outDir = Path.of("src", "test", "resources", "fixtures");
        Files.createDirectories(outDir);

        generateLong(outDir.resolve("stress-long.tsv"), LONG_OPS, LONG_SEED);
        generateString(outDir.resolve("stress-string.tsv"), STRING_OPS, STRING_SEED);

        System.out.println("Wrote " + outDir.toAbsolutePath());
    }

    private static void generateLong(Path out, int ops, long seed) throws IOException {
        HashMap<Long, Long> ref = new HashMap<>();
        Random rng = new Random(seed);
        try (PrintWriter w = new PrintWriter(Files.newBufferedWriter(out, StandardCharsets.UTF_8))) {
            w.println("# SwissTable stress fixture — Long keys");
            w.println("# ops=" + ops + " seed=0x" + Long.toHexString(seed));
            w.println("# format: op<TAB>key<TAB>value<TAB>expected ('null' = absent, '-' = not applicable)");
            for (int i = 0; i < ops; i++) {
                long k = rng.nextLong() & 0x3FFF;           // ~16k key space → lots of collisions/replacements
                int op = rng.nextInt(10);
                if (op < 6) {
                    long v = rng.nextLong();
                    Long prev = ref.put(k, v);
                    w.println("PUT\t" + k + "\t" + v + "\t" + (prev == null ? "null" : prev));
                } else if (op < 9) {
                    Long got = ref.get(k);
                    w.println("GET\t" + k + "\t-\t" + (got == null ? "null" : got));
                } else {
                    Long prev = ref.remove(k);
                    w.println("REMOVE\t" + k + "\t-\t" + (prev == null ? "null" : prev));
                }
            }
        }
        System.out.println("  stress-long.tsv   — " + ops + " ops, final refSize=" + ref.size());
    }

    private static void generateString(Path out, int ops, long seed) throws IOException {
        HashMap<String, Long> ref = new HashMap<>();
        Random rng = new Random(seed);
        try (PrintWriter w = new PrintWriter(Files.newBufferedWriter(out, StandardCharsets.UTF_8))) {
            w.println("# SwissTable stress fixture — String keys drawn from a real English word pool");
            w.println("# ops=" + ops + " seed=0x" + Long.toHexString(seed));
            w.println("# format: op<TAB>key<TAB>value<TAB>expected");
            for (int i = 0; i < ops; i++) {
                String k = randomKey(rng);
                int op = rng.nextInt(10);
                if (op < 6) {
                    long v = rng.nextLong();
                    Long prev = ref.put(k, v);
                    w.println("PUT\t" + k + "\t" + v + "\t" + (prev == null ? "null" : prev));
                } else if (op < 9) {
                    Long got = ref.get(k);
                    w.println("GET\t" + k + "\t-\t" + (got == null ? "null" : got));
                } else {
                    Long prev = ref.remove(k);
                    w.println("REMOVE\t" + k + "\t-\t" + (prev == null ? "null" : prev));
                }
            }
        }
        System.out.println("  stress-string.tsv — " + ops + " ops, final refSize=" + ref.size());
    }

    /** word[-word][-word]  — a short compound string, biased toward short keys. */
    private static String randomKey(Random rng) {
        int parts = 1 + rng.nextInt(3);
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < parts; i++) {
            if (i > 0) sb.append('-');
            sb.append(WORD_POOL[rng.nextInt(WORD_POOL.length)]);
        }
        return sb.toString();
    }

    private StressDatasetGenerator() {}
}
