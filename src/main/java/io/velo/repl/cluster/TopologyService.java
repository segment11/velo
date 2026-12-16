package io.velo.repl.cluster;

import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.UnaryOperator;

/**
 * The single writer of the control-plane topology and the publisher of its immutable snapshot.
 * <p>
 * Canonical shards and epochs live here, confined to the one daemon {@code topology-writer} thread. Every
 * mutation — {@link #apply(UnaryOperator)} asynchronously or {@link #applyOnWriterThread(UnaryOperator)}
 * synchronously — is serialised on that thread and follows the same chain: mutate the builder, persist the
 * mutated state, and only on success publish a fresh {@link TopologySnapshot} (readable by any thread
 * without locking) and hand the committed state back to {@link MultiShard}.
 */
public class TopologyService implements AutoCloseable {

    /**
     * The name of the single writer thread; mutation state is confined to it.
     */
    public static final String WRITER_THREAD_NAME = "topology-writer";

    private static final Logger log = LoggerFactory.getLogger(TopologyService.class);

    /**
     * Persists the canonical topology. Called on the writer thread before anything is published, so a
     * failing persist leaves the published snapshot untouched.
     */
    @FunctionalInterface
    public interface PersistHook {
        /**
         * Persists the given topology state.
         *
         * @param shards              the shards to persist
         * @param clusterMyEpoch      the my epoch to persist
         * @param clusterCurrentEpoch the current epoch to persist
         * @throws IOException when the persistence fails
         */
        void persist(@NotNull List<Shard> shards, int clusterMyEpoch, int clusterCurrentEpoch) throws IOException;
    }

    /**
     * The canonical state of a committed mutation, safe to hand to other threads: the shard list is a
     * defensive copy holding the same live {@link Shard} instances.
     *
     * @param shards              the committed shards
     * @param clusterMyEpoch      the committed my epoch
     * @param clusterCurrentEpoch the committed current epoch
     */
    public record CommittedTopology(@NotNull List<Shard> shards, int clusterMyEpoch, int clusterCurrentEpoch) {
    }

    private final AtomicReference<TopologySnapshot> snapshotRef;
    private final PersistHook persistHook;
    private final ExecutorService writerExecutor;

    // canonical state — confined to the topology-writer thread
    private List<Shard> canonicalShards = new ArrayList<>();
    private int canonicalMyEpoch;
    private int canonicalCurrentEpoch;
    private long canonicalVersion;
    private MigrationState canonicalMigration = MigrationState.EMPTY;

    private Consumer<CommittedTopology> onCommitted;

    /**
     * Constructs the service with its single writer thread and the given persist hook.
     *
     * @param persistHook the hook persisting the canonical state on the writer thread
     */
    public TopologyService(@NotNull PersistHook persistHook) {
        this.persistHook = persistHook;
        this.snapshotRef = new AtomicReference<>(TopologySnapshot.empty());
        this.writerExecutor = Executors.newSingleThreadExecutor(r -> {
            var thread = new Thread(r, WRITER_THREAD_NAME);
            thread.setDaemon(true);
            return thread;
        });
    }

    /**
     * Registers the callback run on the writer thread after every committed apply, so
     * {@link MultiShard} can write the committed state back into its own fields. The callback must follow
     * the strict lock order {@code topology-writer -> MultiShard monitor}: it may take the
     * {@code MultiShard} monitor because the writer never holds it while waiting on anything else.
     *
     * @param onCommitted the callback receiving the committed topology
     */
    void setOnCommitted(@NotNull Consumer<CommittedTopology> onCommitted) {
        this.onCommitted = onCommitted;
    }

    /**
     * Returns the currently published snapshot, without locking and without waiting on the writer.
     *
     * @return the current snapshot, never null
     */
    public @NotNull TopologySnapshot current() {
        return snapshotRef.get();
    }

    /**
     * Seeds the canonical state and publishes its snapshot without persisting — used when the metadata was
     * already loaded from {@code nodes.json} and after an in-memory-only test mutation.
     *
     * @param shards              the shards to seed from
     * @param clusterMyEpoch      the my epoch to seed
     * @param clusterCurrentEpoch the current epoch to seed
     */
    public void seedCanonical(@NotNull List<Shard> shards, int clusterMyEpoch, int clusterCurrentEpoch) {
        runOnWriterAndWait(() -> {
            var builder = new TopologyBuilder(shards, clusterMyEpoch, clusterCurrentEpoch, canonicalMigration);
            canonicalShards = builder.shards();
            canonicalMyEpoch = clusterMyEpoch;
            canonicalCurrentEpoch = clusterCurrentEpoch;
            canonicalVersion++;
            snapshotRef.set(builder.buildSnapshot(canonicalVersion, clusterMyEpoch, clusterCurrentEpoch));
            return null;
        });
    }

    /**
     * Applies the mutation asynchronously on the writer thread: the operator mutates the builder, the
     * mutated state is persisted and — only on success — published and handed to the commit callback.
     * The operator may return null to reject the mutation without persisting or publishing.
     *
     * @param operator the mutation to apply
     * @return a future of the committed topology, or a future of null when the mutation was rejected
     */
    public @NotNull CompletableFuture<@Nullable CommittedTopology> apply(
            @NotNull UnaryOperator<TopologyBuilder> operator) {
        var future = new CompletableFuture<CommittedTopology>();
        writerExecutor.submit(() -> {
            try {
                future.complete(applyOnWriter(operator));
            } catch (Throwable t) {
                future.completeExceptionally(t);
            }
        });
        return future;
    }

    /**
     * Applies the mutation on the writer thread and waits for it, so the caller's exception and error
     * semantics are preserved: an {@link IOException} from the persist surfaces synchronously and neither
     * the published snapshot nor the committed state changes. The caller must not hold a monitor whose
     * acquisition on the writer thread could deadlock — take snapshots before calling and commit
     * afterwards (see {@code MultiShard}'s mutation methods).
     *
     * @param operator the mutation to apply
     * @return the committed topology, or null when the operator rejected the mutation
     * @throws IOException when persisting the mutated state fails
     */
    public @Nullable CommittedTopology applyOnWriterThread(@NotNull UnaryOperator<TopologyBuilder> operator)
            throws IOException {
        var future = apply(operator);
        try {
            return future.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted while waiting on " + WRITER_THREAD_NAME, e);
        } catch (ExecutionException e) {
            var cause = e.getCause();
            if (cause instanceof IOException ioException) {
                throw ioException;
            }
            if (cause instanceof RuntimeException runtimeException) {
                throw runtimeException;
            }
            throw new RuntimeException(cause);
        }
    }

    /**
     * Updates the transient migration state on the writer thread and publishes a fresh snapshot — without
     * persisting anything: the migration flags are transient, {@code nodes.json} never carries them. The
     * operator reads the current state and returns the new one, which makes the four-field
     * read-modify-write of a migration hand-off atomic.
     *
     * @param operator the migration mutation to apply
     * @return a future of the snapshot carrying the updated migration state
     */
    public @NotNull CompletableFuture<TopologySnapshot> updateMigration(
            @NotNull UnaryOperator<MigrationState> operator) {
        var future = new CompletableFuture<TopologySnapshot>();
        writerExecutor.submit(() -> {
            try {
                canonicalMigration = operator.apply(canonicalMigration);
                canonicalVersion++;
                var previous = snapshotRef.get();
                var updated = new TopologySnapshot(canonicalVersion, previous.clusterMyEpoch(),
                        previous.clusterCurrentEpoch(), previous.shards(), previous.slotToShard(),
                        previous.mySelf(), canonicalMigration);
                snapshotRef.set(updated);
                future.complete(updated);
            } catch (Throwable t) {
                future.completeExceptionally(t);
            }
        });
        return future;
    }

    /**
     * Shuts the writer thread down cleanly, waiting for an in-flight mutation to finish.
     */
    @Override
    public void close() {
        writerExecutor.shutdown();
        try {
            if (!writerExecutor.awaitTermination(5, TimeUnit.SECONDS)) {
                writerExecutor.shutdownNow();
            }
        } catch (InterruptedException e) {
            writerExecutor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    private <T> T runOnWriterAndWait(@NotNull java.util.concurrent.Callable<T> task) {
        var future = writerExecutor.submit(task);
        try {
            return future.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted while waiting on " + WRITER_THREAD_NAME, e);
        } catch (ExecutionException e) {
            var cause = e.getCause();
            if (cause instanceof RuntimeException runtimeException) {
                throw runtimeException;
            }
            throw new RuntimeException(cause);
        }
    }

    private @Nullable CommittedTopology applyOnWriter(@NotNull UnaryOperator<TopologyBuilder> operator)
            throws IOException {
        var builder = new TopologyBuilder(canonicalShards, canonicalMyEpoch, canonicalCurrentEpoch,
                canonicalMigration);
        var next = operator.apply(builder);
        if (next == null) {
            return null;
        }

        int persistedMyEpoch = next.bumpMyEpochOnPersist() ? next.clusterMyEpoch() + 1 : next.clusterMyEpoch();
        persistHook.persist(next.shards(), persistedMyEpoch, next.clusterCurrentEpoch());

        canonicalShards = next.shards();
        canonicalMyEpoch = persistedMyEpoch;
        canonicalCurrentEpoch = next.clusterCurrentEpoch();
        canonicalMigration = next.migration();
        canonicalVersion++;
        snapshotRef.set(next.buildSnapshot(canonicalVersion, canonicalMyEpoch, canonicalCurrentEpoch));

        // the slot re-initialisation fans out to each slot owner after the snapshot is published, on the
        // writer thread — it never blocks this thread and never runs on a caller's worker
        var localPersist = io.velo.persist.LocalPersist.getInstance();
        localPersist.initSlotsAgainAfterMultiShardLoadedOrChangedAsync();

        var committed = new CommittedTopology(List.copyOf(canonicalShards), canonicalMyEpoch, canonicalCurrentEpoch);
        var callback = onCommitted;
        if (callback != null) {
            callback.accept(committed);
        }
        return committed;
    }
}
