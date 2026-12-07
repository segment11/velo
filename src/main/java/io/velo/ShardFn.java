package io.velo;

/**
 * A hand-off function: the only thing that crosses a shard boundary.
 * <p>
 * It receives the target worker's {@link ShardContext} as a <b>parameter</b>, so it never captures a
 * {@code BaseCommand} instance. It may read effectively-final locals, statics, an immutable
 * {@link ShardServices} snapshot and an immutable {@code ShardOpts} value, but capturing a
 * {@code BaseCommand} or a {@code RequestHandler} is what the R1 capture check rejects.
 *
 * @param <T> the result type
 */
@FunctionalInterface
public interface ShardFn<T> {
    /**
     * Runs on the target slot's owner thread.
     *
     * @param ctx the target worker's context
     * @return the result
     * @throws Exception when the work fails; the caller turns it into a failed promise
     */
    T apply(ShardContext ctx) throws Exception;
}
