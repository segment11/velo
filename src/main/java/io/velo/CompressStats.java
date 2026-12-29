package io.velo;

import java.util.HashMap;
import java.util.List;

import org.jetbrains.annotations.VisibleForTesting;

import io.velo.metric.SimpleGauge;

/**
 * Represents compression statistics for monitoring and analysis.
 * Tracks various metrics related to compression and decompression processes.
 *
 * <p>Field semantics:
 * <ul>
 *   <li>{@code rawCount} — count of items handled but NOT compressed
 *   <li>{@code compressedCount} — count of items that were compressed
 *   <li>{@code totalInputLength} — total bytes of all input (compressed + non-compressed)
 *   <li>{@code compressedTotalLength} — total bytes of compressed output
 * </ul>
 *
 * <p>The counters are owned by one slot worker: every mutation goes through an owner-checked mutator, while the
 * Prometheus raw getter, the {@code @VisibleForTesting} getters and {@link #cleanUp()} stay unchecked because they
 * are read from any thread.
 */
public class CompressStats {
    private final Runnable metricsUnregister;

    /**
     * The slot worker that owns these counters, or null when they are unbound (test fixtures).
     */
    private volatile ShardOwner owner;

    /**
     * Binds these counters to their owning slot worker. Called once during startup, after the owners are bound.
     *
     * @param owner the owning slot worker's owner
     */
    public void bindOwner(ShardOwner owner) {
        this.owner = owner;
    }

    /**
     * Count of items handled but NOT compressed.
     */
    private long rawCount = 0;

    /**
     * Count of items that were compressed.
     */
    private long compressedCount = 0;

    /**
     * Total bytes of all input data (compressed + non-compressed).
     */
    private long totalInputLength = 0;

    /**
     * Total length of compressed data in bytes.
     */
    private long compressedTotalLength = 0;

    /**
     * Total time spent on compression in microseconds.
     */
    private long compressedCostTimeTotalUs = 0;

    /**
     * Total count of decompressed data items processed.
     */
    private long decompressedCount = 0;

    /**
     * Total time spent on decompression in nanoseconds.
     */
    private long decompressedCostTimeTotalNs = 0;

    /**
     * Counts one item that was handled but not compressed.
     *
     * @throws OwnershipViolationException when bound and the calling thread is not the owner thread
     */
    public void incRaw() {
        var o = owner;
        if (o != null) {
            o.check("CompressStats.incRaw");
        }
        rawCount++;
    }

    /**
     * Counts one item that was compressed.
     *
     * @throws OwnershipViolationException when bound and the calling thread is not the owner thread
     */
    public void incCompressedCount() {
        var o = owner;
        if (o != null) {
            o.check("CompressStats.incCompressedCount");
        }
        compressedCount++;
    }

    /**
     * Adds the input length of one handled item.
     *
     * @param length the input length in bytes
     * @throws OwnershipViolationException when bound and the calling thread is not the owner thread
     */
    public void addTotalInputLength(long length) {
        var o = owner;
        if (o != null) {
            o.check("CompressStats.addTotalInputLength");
        }
        totalInputLength += length;
    }

    /**
     * Adds the length of one compressed output.
     *
     * @param length the compressed length in bytes
     * @throws OwnershipViolationException when bound and the calling thread is not the owner thread
     */
    public void addCompressedTotalLength(long length) {
        var o = owner;
        if (o != null) {
            o.check("CompressStats.addCompressedTotalLength");
        }
        compressedTotalLength += length;
    }

    /**
     * Adds the time spent on one compression.
     *
     * @param costTimeUs the compression cost in microseconds
     * @throws OwnershipViolationException when bound and the calling thread is not the owner thread
     */
    public void addCompressedCostTimeTotalUs(long costTimeUs) {
        var o = owner;
        if (o != null) {
            o.check("CompressStats.addCompressedCostTimeTotalUs");
        }
        compressedCostTimeTotalUs += costTimeUs;
    }

    /**
     * Counts one decompressed item.
     *
     * @throws OwnershipViolationException when bound and the calling thread is not the owner thread
     */
    public void incDecompressedCount() {
        var o = owner;
        if (o != null) {
            o.check("CompressStats.incDecompressedCount");
        }
        decompressedCount++;
    }

    /**
     * Adds the time spent on one decompression.
     *
     * @param costTimeNs the decompression cost in nanoseconds
     * @throws OwnershipViolationException when bound and the calling thread is not the owner thread
     */
    public void addDecompressedCostTimeTotalNs(long costTimeNs) {
        var o = owner;
        if (o != null) {
            o.check("CompressStats.addDecompressedCostTimeTotalNs");
        }
        decompressedCostTimeTotalNs += costTimeNs;
    }

    /**
     * Returns the count of items handled but not compressed.
     *
     * @return the count of items handled but not compressed
     */
    @VisibleForTesting
    public long rawCount() {
        return rawCount;
    }

    /**
     * Returns the count of items that were compressed.
     *
     * @return the count of items that were compressed
     */
    @VisibleForTesting
    public long compressedCount() {
        return compressedCount;
    }

    /**
     * Returns the total bytes of all input data.
     *
     * @return the total bytes of all input data
     */
    @VisibleForTesting
    public long totalInputLength() {
        return totalInputLength;
    }

    /**
     * Returns the total length of compressed data in bytes.
     *
     * @return the total length of compressed data in bytes
     */
    @VisibleForTesting
    public long compressedTotalLength() {
        return compressedTotalLength;
    }

    /**
     * Returns the total time spent on compression in microseconds.
     *
     * @return the total time spent on compression in microseconds
     */
    @VisibleForTesting
    public long compressedCostTimeTotalUs() {
        return compressedCostTimeTotalUs;
    }

    /**
     * Returns the total count of decompressed items.
     *
     * @return the total count of decompressed items
     */
    @VisibleForTesting
    public long decompressedCount() {
        return decompressedCount;
    }

    /**
     * Returns the total time spent on decompression in nanoseconds.
     *
     * @return the total time spent on decompression in nanoseconds
     */
    @VisibleForTesting
    public long decompressedCostTimeTotalNs() {
        return decompressedCostTimeTotalNs;
    }

    /**
     * Initializes a new instance of the CompressStats class with the specified name and prefix.
     *
     * @param name   the name of the statistics instance
     * @param prefix the prefix used for metric labels
     */
    public CompressStats(String name, String prefix) {
        metricsUnregister = compressStatsGauge.addRawGetter(() -> {
            var labelValues = List.of(name);

            var map = new HashMap<String, SimpleGauge.ValueWithLabelValues>();

            // raw_count and total_input_length track all input — emit whenever there is any data
            if (totalInputLength() > 0) {
                map.put(prefix + "raw_count", new SimpleGauge.ValueWithLabelValues((double) rawCount(), labelValues));
                map.put(prefix + "total_input_length", new SimpleGauge.ValueWithLabelValues((double) totalInputLength(), labelValues));
            }

            if (compressedCount() > 0) {
                map.put(prefix + "compressed_count", new SimpleGauge.ValueWithLabelValues((double) compressedCount(), labelValues));
                map.put(prefix + "compressed_cost_time_total_ms", new SimpleGauge.ValueWithLabelValues((double) compressedCostTimeTotalUs() / 1000, labelValues));
                double costTAvg = (double) compressedCostTimeTotalUs() / compressedCount();
                map.put(prefix + "compressed_cost_time_avg_us", new SimpleGauge.ValueWithLabelValues(costTAvg, labelValues));
                map.put(prefix + "compressed_total_length", new SimpleGauge.ValueWithLabelValues((double) compressedTotalLength(), labelValues));
                map.put(prefix + "compression_ratio", new SimpleGauge.ValueWithLabelValues((double) compressedTotalLength() / totalInputLength(), labelValues));
            }

            if (decompressedCount() > 0) {
                map.put(prefix + "decompressed_count", new SimpleGauge.ValueWithLabelValues((double) decompressedCount(), labelValues));
                map.put(prefix + "decompressed_cost_time_total_ms", new SimpleGauge.ValueWithLabelValues((double) decompressedCostTimeTotalNs() / 1000 / 1000, labelValues));
                double decompressedCostTAvg = (double) decompressedCostTimeTotalNs() / decompressedCount();
                map.put(prefix + "decompressed_cost_time_avg_ns", new SimpleGauge.ValueWithLabelValues(decompressedCostTAvg, labelValues));
            }

            return map;
        });
    }

    /** Unregisters the metrics collected by this instance. */
    public void cleanUp() {
        metricsUnregister.run();
    }

    /**
     * Static gauge for compress stats.
     */
    @VisibleForTesting
    final static SimpleGauge compressStatsGauge = new SimpleGauge("compress_stats", "Net worker request handle compress stats.",
            "name");

    static {
        compressStatsGauge.register();
    }
}
