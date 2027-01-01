package io.velo.jmh;

import io.velo.KeyHash;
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

import java.util.concurrent.TimeUnit;

/**
 * Benchmarks the keyHash-only per-WAL-group KV LRU idea against the current
 * commons-collections4 {@link LRUMap} baseline.
 * <p>
 * Variants:
 * <ul>
 *   <li>{@code commonsLRUMap}: current production structure, {@code LRUMap<String, byte[]>}</li>
 *   <li>{@code fixedArrayClockHashOnly}: flat long[] keyHash array + Clock (visited bits) eviction,
 *       no String storage and no String compare</li>
 *   <li>{@code fixedArrayClockVerify}: same structure + String[N] keys and {@code equals} verify on
 *       hash hit (only paid on the ~hit path)</li>
 *   <li>{@code setAssoc8WayHashOnly}: set-associative ({@code sets = cap>=16 ? cap/8 : 1},
 *       {@code ways = cap/sets}) + per-set Clock, hash-only</li>
 *   <li>{@code setAssoc8WayVerify}: same set-associative, with String equals verify</li>
 * </ul>
 * Query keys are independent {@code new String(...)} copies of the stored keys so the
 * {@code String.equals} identity fast path cannot hide the verify cost.
 * Access sequence covers the full key space (4M pre-generated ops vs ~983K keys), so hit rates
 * are not inflated by a tiny ring buffer.
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 2, time = 1)
@Measurement(iterations = 3, time = 1)
@Fork(1)
@State(Scope.Thread)
@Threads(1)
public class BenchmarkKvLruKeyHash {
    private static final int WAL_GROUPS = 8192;
    private static final int KEYS_PER_GROUP = 120;
    private static final int OPS = 1 << 22;
    private static final int OPS_MASK = OPS - 1;
    private static final byte[] VALUE = new byte[132];

    @Param({"12", "16", "64"})
    int capacity;

    @Param({"cold10_uniform", "skewed_hot80", "warm90"})
    String pattern = "cold10_uniform";

    private static final class Shared {
        final String pattern;
        final String[][] keys;
        final String[][] queryKeys;
        final long[][] hashes;
        final int[] accessGroup;
        final short[] accessKey;
        final long[] accessHash;

        Shared(String pattern) {
            this.pattern = pattern;
            keys = new String[WAL_GROUPS][KEYS_PER_GROUP];
            queryKeys = new String[WAL_GROUPS][KEYS_PER_GROUP];
            hashes = new long[WAL_GROUPS][KEYS_PER_GROUP];
            for (int g = 0; g < WAL_GROUPS; g++) {
                for (int k = 0; k < KEYS_PER_GROUP; k++) {
                    String key = "memtier-" + g + "-" + k;
                    keys[g][k] = key;
                    queryKeys[g][k] = new String(key);
                    hashes[g][k] = KeyHash.hash(key.getBytes());
                }
            }
            accessGroup = new int[OPS];
            accessKey = new short[OPS];
            accessHash = new long[OPS];
            long rng = 0x9E3779B97F4A7C15L;
            for (int i = 0; i < OPS; i++) {
                rng = splitMix64(rng);
                int g = (int) (rng >>> 32) & (WAL_GROUPS - 1);
                rng = splitMix64(rng);
                int r100 = (int) Long.remainderUnsigned(rng, 100);
                rng = splitMix64(rng);
                int k;
                if ("skewed_hot80".equals(pattern) && r100 < 80) {
                    k = (int) Long.remainderUnsigned(rng, 6);
                } else if ("warm90".equals(pattern) && r100 < 90) {
                    k = (int) Long.remainderUnsigned(rng, 4);
                } else {
                    k = (int) Long.remainderUnsigned(rng, KEYS_PER_GROUP);
                }
                accessGroup[i] = g;
                accessKey[i] = (short) k;
                accessHash[i] = hashes[g][k];
            }
        }
    }

    private static volatile Shared SHARED;

    private static Shared shared(String pattern) {
        Shared s = SHARED;
        if (s == null || !s.pattern.equals(pattern)) {
            synchronized (BenchmarkKvLruKeyHash.class) {
                s = SHARED;
                if (s == null || !s.pattern.equals(pattern)) {
                    s = new Shared(pattern);
                    SHARED = s;
                }
            }
        }
        return s;
    }

    private static long splitMix64(long z) {
        z += 0x9E3779B97F4A7C15L;
        z = (z ^ (z >>> 30)) * 0xBF58476D1CE4E5B9L;
        z = (z ^ (z >>> 27)) * 0x94D049BB133111EBL;
        return z ^ (z >>> 31);
    }

    private static long fullMask(int cap) {
        return cap >= 64 ? -1L : (1L << cap) - 1L;
    }

    /**
     * Flat fixed-size array with Clock (second-chance) eviction. Zero element moves.
     * keys[] is used only in verify mode (null when hash-only).
     */
    private static final class FixedArrayClock {
        final int cap;
        final boolean verify;
        final long full;
        final long[] hashes;
        final String[] keys;
        final byte[][] values;
        long occupiedBits;
        long visitedBits;
        int hand;

        FixedArrayClock(int cap, boolean verify) {
            this.cap = cap;
            this.verify = verify;
            this.full = fullMask(cap);
            this.hashes = new long[cap];
            this.keys = new String[cap];
            this.values = new byte[cap][];
        }

        byte[] get(long h, String qk) {
            long bits = occupiedBits;
            final long[] hs = hashes;
            final String[] ks = keys;
            final byte[][] vs = values;
            while (bits != 0) {
                int i = Long.numberOfTrailingZeros(bits);
                if (hs[i] == h && (!verify || qk.equals(ks[i]))) {
                    visitedBits |= (1L << i);
                    return vs[i];
                }
                bits &= bits - 1;
            }
            return null;
        }

        void put(long h, String storedKey, byte[] v) {
            long occ = occupiedBits;
            if (occ != full) {
                int i = Long.numberOfTrailingZeros(~occ);
                occupiedBits = occ | (1L << i);
                hashes[i] = h;
                if (verify) keys[i] = storedKey;
                values[i] = v;
                visitedBits |= (1L << i);
                return;
            }
            int i = hand;
            long vis = visitedBits;
            while ((vis & (1L << i)) != 0) {
                vis &= ~(1L << i);
                i++;
                if (i == cap) i = 0;
            }
            visitedBits = vis | (1L << i);
            hand = i + 1 == cap ? 0 : i + 1;
            hashes[i] = h;
            if (verify) keys[i] = storedKey;
            values[i] = v;
        }
    }

    /**
     * Set-associative (sets = cap>=16 ? cap/8 : 1, ways = cap/sets) with per-set Clock.
     */
    private static final class SetAssoc8Way {
        final int sets;
        final int ways;
        final boolean verify;
        final long full;
        final long[] hashes;
        final String[] keys;
        final byte[][] values;
        final long[] occupiedBits;
        final long[] visitedBits;
        final int[] hand;

        SetAssoc8Way(int cap, boolean verify) {
            this.sets = cap >= 16 ? cap / 8 : 1;
            this.ways = cap / sets;
            this.verify = verify;
            this.full = fullMask(ways);
            int len = sets * ways;
            this.hashes = new long[len];
            this.keys = new String[len];
            this.values = new byte[len][];
            this.occupiedBits = new long[sets];
            this.visitedBits = new long[sets];
            this.hand = new int[sets];
        }

        int setOf(long h) {
            return sets == 1 ? 0 : (int) ((h ^ (h >>> 32)) & (sets - 1));
        }

        byte[] get(long h, String qk) {
            int set = sets == 1 ? 0 : (int) ((h ^ (h >>> 32)) & (sets - 1));
            int base = set * ways;
            long bits = occupiedBits[set];
            final long[] hs = hashes;
            final String[] ks = keys;
            final byte[][] vs = values;
            while (bits != 0) {
                int way = Long.numberOfTrailingZeros(bits);
                int i = base + way;
                if (hs[i] == h && (!verify || qk.equals(ks[i]))) {
                    visitedBits[set] |= (1L << way);
                    return vs[i];
                }
                bits &= bits - 1;
            }
            return null;
        }

        void put(long h, String storedKey, byte[] v) {
            int set = sets == 1 ? 0 : (int) ((h ^ (h >>> 32)) & (sets - 1));
            int base = set * ways;
            long occ = occupiedBits[set];
            if (occ != full) {
                int way = Long.numberOfTrailingZeros(~occ);
                occupiedBits[set] = occ | (1L << way);
                int i = base + way;
                hashes[i] = h;
                if (verify) keys[i] = storedKey;
                values[i] = v;
                visitedBits[set] |= (1L << way);
                return;
            }
            int way = hand[set];
            long vis = visitedBits[set];
            while ((vis & (1L << way)) != 0) {
                vis &= ~(1L << way);
                way++;
                if (way == ways) way = 0;
            }
            visitedBits[set] = vis | (1L << way);
            hand[set] = way + 1 == ways ? 0 : way + 1;
            int i = base + way;
            hashes[i] = h;
            if (verify) keys[i] = storedKey;
            values[i] = v;
        }
    }

    @SuppressWarnings("unchecked")
    private LRUMap<String, byte[]>[] lrus;
    private FixedArrayClock[] fixedHashOnly;
    private FixedArrayClock[] fixedVerify;
    private SetAssoc8Way[] setAssocHashOnly;
    private SetAssoc8Way[] setAssocVerify;
    private Shared shared;

    private long hits;
    private long misses;
    private int cursor;

    @SuppressWarnings("unchecked")
    @Setup
    public void setup() {
        shared = shared(pattern);
        lrus = new LRUMap[WAL_GROUPS];
        fixedHashOnly = new FixedArrayClock[WAL_GROUPS];
        fixedVerify = new FixedArrayClock[WAL_GROUPS];
        setAssocHashOnly = new SetAssoc8Way[WAL_GROUPS];
        setAssocVerify = new SetAssoc8Way[WAL_GROUPS];
        for (int g = 0; g < WAL_GROUPS; g++) {
            lrus[g] = new LRUMap<>(capacity);
            fixedHashOnly[g] = new FixedArrayClock(capacity, false);
            fixedVerify[g] = new FixedArrayClock(capacity, true);
            setAssocHashOnly[g] = new SetAssoc8Way(capacity, false);
            setAssocVerify[g] = new SetAssoc8Way(capacity, true);
        }
        hits = 0;
        misses = 0;
        cursor = 0;
    }

    @TearDown
    public void tearDown() {
        long total = hits + misses;
        if (total > 0) {
            System.out.printf("  [STATS] cap=%d pattern=%s hitRate=%.2f%% hits=%d misses=%d%n",
                    capacity, pattern, hits * 100.0 / total, hits, misses);
        }
    }

    @Benchmark
    public byte[] commonsLRUMap() {
        int i = cursor++ & OPS_MASK;
        int g = shared.accessGroup[i];
        int k = shared.accessKey[i];
        String qk = shared.queryKeys[g][k];
        LRUMap<String, byte[]> lru = lrus[g];
        byte[] v = lru.get(qk);
        if (v != null) {
            hits++;
            return v;
        }
        misses++;
        lru.put(shared.keys[g][k], VALUE);
        return VALUE;
    }

    @Benchmark
    public byte[] fixedArrayClockHashOnly() {
        int i = cursor++ & OPS_MASK;
        int g = shared.accessGroup[i];
        FixedArrayClock c = fixedHashOnly[g];
        byte[] v = c.get(shared.accessHash[i], null);
        if (v != null) {
            hits++;
            return v;
        }
        misses++;
        c.put(shared.accessHash[i], null, VALUE);
        return VALUE;
    }

    @Benchmark
    public byte[] fixedArrayClockVerify() {
        int i = cursor++ & OPS_MASK;
        int g = shared.accessGroup[i];
        int k = shared.accessKey[i];
        FixedArrayClock c = fixedVerify[g];
        byte[] v = c.get(shared.accessHash[i], shared.queryKeys[g][k]);
        if (v != null) {
            hits++;
            return v;
        }
        misses++;
        c.put(shared.accessHash[i], shared.keys[g][k], VALUE);
        return VALUE;
    }

    @Benchmark
    public byte[] setAssoc8WayHashOnly() {
        int i = cursor++ & OPS_MASK;
        int g = shared.accessGroup[i];
        SetAssoc8Way c = setAssocHashOnly[g];
        byte[] v = c.get(shared.accessHash[i], null);
        if (v != null) {
            hits++;
            return v;
        }
        misses++;
        c.put(shared.accessHash[i], null, VALUE);
        return VALUE;
    }

    @Benchmark
    public byte[] setAssoc8WayVerify() {
        int i = cursor++ & OPS_MASK;
        int g = shared.accessGroup[i];
        int k = shared.accessKey[i];
        SetAssoc8Way c = setAssocVerify[g];
        byte[] v = c.get(shared.accessHash[i], shared.queryKeys[g][k]);
        if (v != null) {
            hits++;
            return v;
        }
        misses++;
        c.put(shared.accessHash[i], shared.keys[g][k], VALUE);
        return VALUE;
    }

    public static void main(String[] args) throws RunnerException {
        var opt = new OptionsBuilder()
                .include(BenchmarkKvLruKeyHash.class.getSimpleName())
                .build();
        new Runner(opt).run();
    }
}
