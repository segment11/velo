package io.velo.jmh;

import java.util.concurrent.TimeUnit;

import org.apache.commons.collections4.map.LRUMap;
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
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.OptionsBuilder;

/**
 * Benchmarks and reports hit rate for OneSlot KV LRU admission sampling (admit 1 in N misses)
 * without modifying commons-collections4 LRUMap.
 * Simulates both uniform random cold10 and skewed hot20 (80% traffic to 5% keys).
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 2, time = 1)
@Measurement(iterations = 3, time = 1)
@Fork(1)
@State(Scope.Thread)
@Threads(1)
public class BenchmarkKvLruAdmission {
    private static final int WAL_GROUPS = 8192;
    private static final int CAP_PER_GROUP = 12;
    private static final int KEYS_PER_GROUP = 120; // 10% capacity
    private static final int OPS_MASK = (1 << 17) - 1; // 131,072 ops

    @Param({"1", "2", "4", "8"})
    int admitEveryN = 1;

    @Param({"cold10_uniform", "skewed_hot80"})
    String pattern = "cold10_uniform";

    private int[] accessGroup;
    private String[] accessKey;
    private int cursor;
    private long missCounter;
    private long hits;
    private long misses;
    private long puts;
    private byte[] srcEncoded;
    private LRUMap<String, byte[]>[] lrus;

    @SuppressWarnings("unchecked")
    @Setup
    public void setup() {
        srcEncoded = new byte[132];
        String[][] keyPool = new String[WAL_GROUPS][KEYS_PER_GROUP];
        lrus = new LRUMap[WAL_GROUPS];
        for (int g = 0; g < WAL_GROUPS; g++) {
            lrus[g] = new LRUMap<>(CAP_PER_GROUP);
            for (int k = 0; k < KEYS_PER_GROUP; k++) {
                keyPool[g][k] = "memtier-" + g + "-" + k;
            }
            // Pre-fill steady state
            for (int k = 0; k < CAP_PER_GROUP; k++) {
                lrus[g].put(keyPool[g][k], new byte[132]);
            }
        }

        accessGroup = new int[OPS_MASK + 1];
        accessKey = new String[OPS_MASK + 1];
        long rng = 0x9E3779B97F4A7C15L;
        for (int i = 0; i <= OPS_MASK; i++) {
            rng = splitMix64(rng);
            int g = (int) (rng >>> 32) & (WAL_GROUPS - 1);
            rng = splitMix64(rng);
            int k;
            if ("skewed_hot80".equals(pattern) && Long.remainderUnsigned(rng, 100) < 80) {
                rng = splitMix64(rng);
                k = (int) Long.remainderUnsigned(rng, 6); // 5% of keys get 80% of traffic
            } else {
                rng = splitMix64(rng);
                k = (int) Long.remainderUnsigned(rng, KEYS_PER_GROUP);
            }
            accessGroup[i] = g;
            accessKey[i] = keyPool[g][k];
        }
        cursor = 0;
        missCounter = 0;
        hits = 0;
        misses = 0;
        puts = 0;
    }

    @TearDown
    public void tearDown() {
        long total = hits + misses;
        if (total > 0) {
            System.out.printf("  [STATS] pattern=%s admitEveryN=%d hitRate=%.2f%% puts=%d/%d (%.1f%% of misses)%n",
                    pattern, admitEveryN, hits * 100.0 / total, puts, misses,
                    misses > 0 ? puts * 100.0 / misses : 0.0);
        }
    }

    private static long splitMix64(long z) {
        z += 0x9E3779B97F4A7C15L;
        z = (z ^ (z >>> 30)) * 0xBF58476D1CE4E5B9L;
        z = (z ^ (z >>> 27)) * 0x94D049BB133111EBL;
        return z ^ (z >>> 31);
    }

    @Benchmark
    public byte[] getWithAdmission() {
        int i = cursor++ & OPS_MASK;
        LRUMap<String, byte[]> lru = lrus[accessGroup[i]];
        String key = accessKey[i];
        byte[] v = lru.get(key);
        if (v != null) {
            hits++;
            return v;
        }
        misses++;
        // Simulate cv.encode() allocation + lru.put when admitted
        if (admitEveryN <= 1 || (++missCounter % admitEveryN) == 0) {
            puts++;
            byte[] encoded = srcEncoded.clone();
            lru.put(key, encoded);
            return encoded;
        }
        return srcEncoded;
    }

    public static void main(String[] args) throws RunnerException {
        var opt = new OptionsBuilder()
                .include(BenchmarkKvLruAdmission.class.getSimpleName())
                .build();
        new Runner(opt).run();
    }
}
