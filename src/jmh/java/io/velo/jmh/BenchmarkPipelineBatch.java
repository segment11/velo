package io.velo.jmh;

import java.util.ArrayList;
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
 * Benchmarks pipeline batch assembly (16 commands across N slot workers):
 *   - current: new ArrayList[workers], new ArrayList<>(8), new PendingSlotTask, new Object[n], new Exception[n]
 *   - slotBatch: ThreadLocal outer SlotBatch[], parallel int[]/Object[] batch arrays, lazy Exception[]
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 2, time = 1)
@Measurement(iterations = 3, time = 1)
@Fork(1)
@State(Scope.Thread)
@Threads(1)
public class BenchmarkPipelineBatch {
    private static final int WORKERS = 4;
    private static final int PIPELINE_SIZE = 16;

    private record PendingSlotTask(int index, Object request) {
    }

    private static final class SlotBatch {
        final int[] indices;
        final Object[] requests;
        final Object[] results;
        Exception[] errors;
        int size;

        SlotBatch(int initialCapacity) {
            this.indices = new int[initialCapacity];
            this.requests = new Object[initialCapacity];
            this.results = new Object[initialCapacity];
        }

        void add(int index, Object request) {
            indices[size] = index;
            requests[size] = request;
            size++;
        }
    }

    @Param({"1", "4"})
    int activeWorkers = 4;

    private Object[] requests;
    private int[] workerForReq;
    private Object dummyReply;
    private final ThreadLocal<SlotBatch[]> outerScratch = ThreadLocal.withInitial(() -> new SlotBatch[WORKERS]);

    @Setup
    public void setup() {
        requests = new Object[PIPELINE_SIZE];
        workerForReq = new int[PIPELINE_SIZE];
        dummyReply = new Object();
        for (int i = 0; i < PIPELINE_SIZE; i++) {
            requests[i] = new Object();
            workerForReq[i] = i % activeWorkers;
        }
    }

    @Benchmark
    public int currentArrayListAndRecords() {
        @SuppressWarnings("unchecked")
        ArrayList<PendingSlotTask>[] pendingByWorker = new ArrayList[WORKERS];
        for (int i = 0; i < PIPELINE_SIZE; i++) {
            int w = workerForReq[i];
            var batch = pendingByWorker[w];
            if (batch == null) {
                batch = new ArrayList<>(8);
                pendingByWorker[w] = batch;
            }
            batch.add(new PendingSlotTask(i, requests[i]));
        }

        int checksum = 0;
        for (int w = 0; w < WORKERS; w++) {
            var batch = pendingByWorker[w];
            if (batch == null) {
                continue;
            }
            int n = batch.size();
            var results = new Object[n];
            var errors = new Exception[n];
            for (int k = 0; k < n; k++) {
                results[k] = dummyReply;
            }
            for (int k = 0; k < n; k++) {
                if (errors[k] == null && results[k] != null) {
                    checksum += batch.get(k).index();
                }
            }
        }
        return checksum;
    }

    @Benchmark
    public int slotBatchParallelArrays() {
        SlotBatch[] pendingByWorker = outerScratch.get();
        int batchInitCap = activeWorkers == 1 ? PIPELINE_SIZE : 8;
        for (int i = 0; i < PIPELINE_SIZE; i++) {
            int w = workerForReq[i];
            var batch = pendingByWorker[w];
            if (batch == null) {
                batch = new SlotBatch(batchInitCap);
                pendingByWorker[w] = batch;
            }
            batch.add(i, requests[i]);
        }

        int checksum = 0;
        for (int w = 0; w < WORKERS; w++) {
            var batch = pendingByWorker[w];
            if (batch == null) {
                continue;
            }
            pendingByWorker[w] = null;
            int n = batch.size;
            var results = batch.results;
            for (int k = 0; k < n; k++) {
                results[k] = dummyReply;
            }
            var errors = batch.errors;
            for (int k = 0; k < n; k++) {
                if ((errors == null || errors[k] == null) && results[k] != null) {
                    checksum += batch.indices[k];
                }
            }
        }
        return checksum;
    }

    public static void main(String[] args) throws RunnerException {
        var opt = new OptionsBuilder()
                .include(BenchmarkPipelineBatch.class.getSimpleName())
                .build();
        new Runner(opt).run();
    }
}
