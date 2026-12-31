package io.velo.jmh;

import java.util.HashMap;
import java.util.concurrent.TimeUnit;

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
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.OptionsBuilder;

/**
 * Benchmarks Wal.getV lookup strategies under the real OneSlot shape:
 * 8,192 WAL groups, ~122 keys/group (~1M keys/slot), random access across groups.
 * Compares:
 *   1. currentDualHashMap (shortValues then values, both checked)
 *   2. valuesFirstShortCircuit (values checked first, return on hit)
 *   3. presizedHashMap (loadFactor=0.5f, pre-sized to reduce chain depth)
 *   4. openAddressingFlat (flat linear-probing arrays, no HashMap$Node hop)
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 2, time = 2)
@Measurement(iterations = 3, time = 2)
@Fork(1)
@State(Scope.Thread)
@Threads(1)
public class BenchmarkWalLookup {
    private static final int WAL_GROUPS = 8192;
    private static final int KEYS_PER_GROUP = 122;
    private static final int OPS_MASK = (1 << 16) - 1;

    private static final class DummyV {
        final long seq;

        DummyV(long seq) {
            this.seq = seq;
        }
    }

    @Param({"warm100", "mixed40"})
    String pattern = "warm100";

    private int[] accessGroup;
    private String[] accessKey;
    private int cursor;

    private HashMap<String, DummyV>[] shortMaps;
    private HashMap<String, DummyV>[] valueMaps;
    private HashMap<String, DummyV>[] presizedValueMaps;
    private FlatOpenMap[] flatValueMaps;

    @SuppressWarnings("unchecked")
    @Setup
    public void setup() {
        shortMaps = new HashMap[WAL_GROUPS];
        valueMaps = new HashMap[WAL_GROUPS];
        presizedValueMaps = new HashMap[WAL_GROUPS];
        flatValueMaps = new FlatOpenMap[WAL_GROUPS];

        String[][] hitKeys = new String[WAL_GROUPS][KEYS_PER_GROUP];
        for (int g = 0; g < WAL_GROUPS; g++) {
            HashMap<String, DummyV> sm = new HashMap<>();
            HashMap<String, DummyV> vm = new HashMap<>();
            HashMap<String, DummyV> pm = new HashMap<>(512, 0.5f);
            FlatOpenMap fm = new FlatOpenMap(256);

            // Put 10% in shortMaps so both maps are non-empty on mixed workloads
            for (int k = 0; k < KEYS_PER_GROUP; k++) {
                String key = "memtier-" + g + "-" + k;
                hitKeys[g][k] = key;
                DummyV v = new DummyV(k + 1L);
                if (k < 12) {
                    sm.put(key, v);
                } else {
                    vm.put(key, v);
                    pm.put(key, v);
                    fm.put(key, v);
                }
            }
            shortMaps[g] = sm;
            valueMaps[g] = vm;
            presizedValueMaps[g] = pm;
            flatValueMaps[g] = fm;
        }

        accessGroup = new int[OPS_MASK + 1];
        accessKey = new String[OPS_MASK + 1];
        long rng = 0x9E3779B97F4A7C15L;
        for (int i = 0; i <= OPS_MASK; i++) {
            rng = splitMix64(rng);
            int g = (int) (rng >>> 32) & (WAL_GROUPS - 1);
            rng = splitMix64(rng);
            boolean isHit = "warm100".equals(pattern) || (Long.remainderUnsigned(rng, 100) < 40);
            rng = splitMix64(rng);
            int k = (int) Long.remainderUnsigned(rng, KEYS_PER_GROUP);
            accessGroup[i] = g;
            // Use fresh equivalent String instances to match network decode path (uncached hashCode)
            accessKey[i] = isHit ? new String(hitKeys[g][k]) : ("miss-" + g + "-" + k);
        }
        cursor = 0;
    }

    private static long splitMix64(long z) {
        z += 0x9E3779B97F4A7C15L;
        z = (z ^ (z >>> 30)) * 0xBF58476D1CE4E5B9L;
        z = (z ^ (z >>> 27)) * 0x94D049BB133111EBL;
        return z ^ (z >>> 31);
    }

    @Benchmark
    public DummyV currentDualHashMap() {
        int i = cursor++ & OPS_MASK;
        int g = accessGroup[i];
        String key = accessKey[i];
        HashMap<String, DummyV> sm = shortMaps[g];
        HashMap<String, DummyV> vm = valueMaps[g];
        DummyV vShort = sm.isEmpty() ? null : sm.get(key);
        DummyV v = vm.isEmpty() ? null : vm.get(key);
        if (vShort != null) {
            if (v == null || vShort.seq > v.seq) {
                return vShort;
            }
        }
        return v;
    }

    @Benchmark
    public DummyV valuesFirstShortCircuit() {
        int i = cursor++ & OPS_MASK;
        int g = accessGroup[i];
        String key = accessKey[i];
        HashMap<String, DummyV> vm = valueMaps[g];
        if (!vm.isEmpty()) {
            DummyV v = vm.get(key);
            if (v != null) {
                return v;
            }
        }
        HashMap<String, DummyV> sm = shortMaps[g];
        return sm.isEmpty() ? null : sm.get(key);
    }

    @Benchmark
    public DummyV presizedValuesFirst() {
        int i = cursor++ & OPS_MASK;
        int g = accessGroup[i];
        String key = accessKey[i];
        HashMap<String, DummyV> vm = presizedValueMaps[g];
        if (!vm.isEmpty()) {
            DummyV v = vm.get(key);
            if (v != null) {
                return v;
            }
        }
        HashMap<String, DummyV> sm = shortMaps[g];
        return sm.isEmpty() ? null : sm.get(key);
    }

    @Benchmark
    public DummyV openAddressingFlat() {
        int i = cursor++ & OPS_MASK;
        int g = accessGroup[i];
        String key = accessKey[i];
        DummyV v = flatValueMaps[g].get(key);
        if (v != null) {
            return v;
        }
        HashMap<String, DummyV> sm = shortMaps[g];
        return sm.isEmpty() ? null : sm.get(key);
    }

    static final class FlatOpenMap {
        private final String[] keys;
        private final int[] hashes;
        private final DummyV[] values;
        private final int mask;

        FlatOpenMap(int capacityPow2) {
            this.keys = new String[capacityPow2];
            this.hashes = new int[capacityPow2];
            this.values = new DummyV[capacityPow2];
            this.mask = capacityPow2 - 1;
        }

        private static int spread(int h) {
            return h ^ (h >>> 16);
        }

        void put(String key, DummyV value) {
            int h = spread(key.hashCode());
            int idx = h & mask;
            while (true) {
                String k = keys[idx];
                if (k == null) {
                    keys[idx] = key;
                    hashes[idx] = h;
                    values[idx] = value;
                    return;
                }
                if (hashes[idx] == h && key.equals(k)) {
                    values[idx] = value;
                    return;
                }
                idx = (idx + 1) & mask;
            }
        }

        DummyV get(String key) {
            int h = spread(key.hashCode());
            int idx = h & mask;
            while (true) {
                String k = keys[idx];
                if (k == null) {
                    return null;
                }
                if (hashes[idx] == h && key.equals(k)) {
                    return values[idx];
                }
                idx = (idx + 1) & mask;
            }
        }
    }

    public static void main(String[] args) throws RunnerException {
        var opt = new OptionsBuilder()
                .include(BenchmarkWalLookup.class.getSimpleName())
                .build();
        new Runner(opt).run();
    }
}
