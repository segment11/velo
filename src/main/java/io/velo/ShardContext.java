package io.velo;

import java.util.List;

import org.jetbrains.annotations.Nullable;

import io.velo.persist.OneSlot;

/**
 * The target worker's view, handed to a {@link ShardFn} as a parameter.
 * <p>
 * {@code slot} and {@code owner} may both be null: the byPass / uninitialized-slot wrapper path
 * builds a context without touching {@code localPersist.oneSlot(...)}, which would NPE when
 * {@code oneSlots} is null.
 *
 * @param slot     the target slot, or null on the byPass / uninitialized path
 * @param owner    the target slot's owner, or null when there is no slot or no bound owner
 * @param services the resolved worker-owned services
 */
public record ShardContext(@Nullable OneSlot slot, @Nullable ShardOwner owner, ShardServices services) {

    /**
     * The single factory.
     * <p>
     * Resolves each of the five components <b>independently</b>: the bound handler's value when the
     * handler is non-null <b>and</b> that component is non-null, else the fallback's — exactly
     * {@code BaseCommand.set}'s per-service resolution. A whole-handler resolution would silently
     * change a spec's stats / sequence source.
     *
     * @param slot     the target slot, or null
     * @param fallback the services to fall back to per component
     * @return the context
     */
    public static ShardContext of(@Nullable OneSlot slot, ShardServices fallback) {
        var handler = slot != null ? slot.getRequestHandler() : null;
        if (handler == null) {
            return new ShardContext(slot, slot != null ? slot.owner() : null, fallback);
        }
        if (handler.cachedServices != null
                && handler.cachedServices.snowFlake() == handler.snowFlake
                && handler.cachedServices.compressStats() == handler.compressStats
                && handler.cachedServices.trainSampleJob() == handler.trainSampleJob) {
            return new ShardContext(slot, slot.owner(), handler.cachedServices);
        }
        // Exactly BaseCommand.set's per-service resolution (BaseCommand.java:1191-1195): the three
        // nullable references fall back when the handler's own value is null, while the final
        // sampleToTrainList and the int trainSampleListMaxSize are taken from the handler as-is.
        var services = new ShardServices(
                handler.snowFlake != null ? handler.snowFlake : fallback.snowFlake(),
                handler.compressStats != null ? handler.compressStats : fallback.compressStats(),
                handler.trainSampleJob != null ? handler.trainSampleJob : fallback.trainSampleJob(),
                handler.sampleToTrainList,
                handler.trainSampleListMaxSize);
        return new ShardContext(slot, slot.owner(), services);
    }

    /**
     * Returns the resolved sequence generator.
     *
     * @return the resolved sequence generator
     */
    public SnowFlake snowFlake() {
        return services.snowFlake();
    }

    /**
     * Returns the resolved compression statistics collector.
     *
     * @return the resolved compression statistics collector
     */
    public CompressStats compressStats() {
        return services.compressStats();
    }

    /**
     * Returns the resolved dictionary training job.
     *
     * @return the resolved dictionary training job
     */
    public TrainSampleJob trainSampleJob() {
        return services.trainSampleJob();
    }

    /**
     * Returns the resolved sample list.
     *
     * @return the resolved sample list
     */
    public List<TrainSampleJob.TrainSampleKV> sampleToTrainList() {
        return services.sampleToTrainList();
    }

    /**
     * Returns the resolved max sample list size.
     *
     * @return the resolved max sample list size
     */
    public int trainSampleListMaxSize() {
        return services.trainSampleListMaxSize();
    }
}
