package io.velo;

import java.util.List;

/**
 * Immutable snapshot of one worker's worker-owned services. Safe to capture across a shard boundary.
 * <p>
 * Every {@link SlotHub} entry point takes one of these as an explicit fallback, so a slot whose
 * {@code RequestHandler} is not bound — the shape of essentially the whole existing spec family —
 * still resolves a {@link ShardContext} instead of throwing.
 *
 * @param snowFlake              the sequence generator of the owning worker
 * @param compressStats          the compression statistics collector of the owning worker
 * @param trainSampleJob         the dictionary training job of the owning worker
 * @param sampleToTrainList      the collected key-value samples of the owning worker
 * @param trainSampleListMaxSize the max sample list size before training is triggered
 */
public record ShardServices(SnowFlake snowFlake, CompressStats compressStats, TrainSampleJob trainSampleJob,
                            List<TrainSampleJob.TrainSampleKV> sampleToTrainList, int trainSampleListMaxSize) {

    /**
     * Services for a caller whose body touches no worker-owned service — only {@code ctx.slot()}.
     * <p>
     * Every component is null / empty on purpose: no live owner-less {@link SnowFlake} that would
     * silently mint sequence numbers if a write path ever reached it. {@code ShardStorage} reads each
     * component through a {@code require(...)} that throws {@link IllegalStateException} on null, so a
     * misuse fails loudly instead of corrupting data.
     *
     * @return the all-null services
     */
    public static ShardServices unbound() {
        return new ShardServices(null, null, null, List.of(), 0);
    }
}
