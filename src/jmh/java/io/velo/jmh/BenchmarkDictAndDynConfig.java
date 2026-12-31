package io.velo.jmh;

import java.util.concurrent.ConcurrentHashMap;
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
 * Benchmarks DictMap.getDictBySeq (random 9-digit seq keys) and DynConfig boolean flag reads:
 * ConcurrentHashMap lookup vs volatile snapshot array / volatile boolean field.
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 2, time = 1)
@Measurement(iterations = 3, time = 1)
@Fork(1)
@State(Scope.Thread)
@Threads(1)
public class BenchmarkDictAndDynConfig {
    private static final class DummyDict {
        final int seq;

        DummyDict(int seq) {
            this.seq = seq;
        }
    }

    @Param({"1", "4", "16"})
    int dictCount = 4;

    private ConcurrentHashMap<Integer, DummyDict> dictMap;
    private volatile DummyDict[] dictSnapshot;
    private int[] querySeqs;
    private int cursor;

    private ConcurrentHashMap<String, Object> dynData;
    private volatile boolean binlogOn;

    @Setup
    public void setup() {
        dictMap = new ConcurrentHashMap<>();
        DummyDict[] arr = new DummyDict[dictCount];
        querySeqs = new int[1024];
        for (int i = 0; i < dictCount; i++) {
            int seq = (i + 1) * 1_000_000 + 123_456 + i * 7;
            DummyDict d = new DummyDict(seq);
            dictMap.put(seq, d);
            arr[i] = d;
        }
        dictSnapshot = arr;
        for (int i = 0; i < querySeqs.length; i++) {
            querySeqs[i] = arr[i % dictCount].seq;
        }

        dynData = new ConcurrentHashMap<>();
        dynData.put("binlogOn", Boolean.TRUE);
        dynData.put("readonly", Boolean.FALSE);
        dynData.put("canRead", Boolean.TRUE);
        dynData.put("canWrite", Boolean.TRUE);
        binlogOn = true;
        cursor = 0;
    }

    @Benchmark
    public DummyDict dictConcurrentHashMapGet() {
        return dictMap.get(querySeqs[cursor++ & 1023]);
    }

    @Benchmark
    public DummyDict dictVolatileArrayScan() {
        int seq = querySeqs[cursor++ & 1023];
        DummyDict[] arr = dictSnapshot;
        for (DummyDict d : arr) {
            if (d.seq == seq) {
                return d;
            }
        }
        return null;
    }

    @Benchmark
    public boolean dynConfigConcurrentHashMapGet() {
        Object obj = dynData.get("binlogOn");
        return obj != null && (boolean) obj;
    }

    @Benchmark
    public boolean dynConfigVolatileField() {
        return binlogOn;
    }

    public static void main(String[] args) throws RunnerException {
        var opt = new OptionsBuilder()
                .include(BenchmarkDictAndDynConfig.class.getSimpleName())
                .build();
        new Runner(opt).run();
    }
}
