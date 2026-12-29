package io.velo.repl.cluster;

import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

/**
 * The mutation view of the canonical topology, confined to the {@code topology-writer} thread while a
 * mutation runs. An operator passed to {@link TopologyService#applyOnWriterThread(UnaryOperator)} or
 * {@link TopologyService#apply(UnaryOperator)} mutates this builder; the service then persists the mutated
 * state and, only on success, publishes the {@link TopologySnapshot} built from it.
 * <p>
 * Returning {@code null} from the operator rejects the mutation: nothing is persisted, nothing is published
 * and {@code applyOnWriterThread} returns {@code null}.
 */
public final class TopologyBuilder {

    private final List<Shard> shards;
    private int clusterMyEpoch;
    private int clusterCurrentEpoch;
    private boolean bumpMyEpochOnPersist;
    @NotNull
    private MigrationState migration;

    TopologyBuilder(@NotNull Collection<Shard> shards, int clusterMyEpoch, int clusterCurrentEpoch,
                    @NotNull MigrationState migration) {
        this.shards = new ArrayList<>(shards);
        this.clusterMyEpoch = clusterMyEpoch;
        this.clusterCurrentEpoch = clusterCurrentEpoch;
        this.migration = migration;
    }

    /**
     * The mutable shard list of this mutation, writer-thread-confined.
     *
     * @return the live mutable list of the builder
     */
    public @NotNull List<Shard> shards() {
        return shards;
    }

    /**
     * Returns the canonical my epoch this mutation started from.
     *
     * @return the canonical my epoch this mutation started from
     */
    public int clusterMyEpoch() {
        return clusterMyEpoch;
    }

    /**
     * Returns the canonical current epoch this mutation started from.
     *
     * @return the canonical current epoch this mutation started from
     */
    public int clusterCurrentEpoch() {
        return clusterCurrentEpoch;
    }

    /**
     * Replaces the shard list of this mutation with the given shards, keeping the shard instances.
     *
     * @param newShards the shards to publish
     */
    public void replaceShards(@NotNull Collection<Shard> newShards) {
        shards.clear();
        shards.addAll(newShards);
    }

    /**
     * Appends one shard to this mutation.
     *
     * @param shard the shard to add
     */
    public void addShard(@NotNull Shard shard) {
        shards.add(shard);
    }

    /**
     * Sets the cluster current epoch this mutation persists.
     *
     * @param clusterCurrentEpoch the new current epoch
     */
    public void setClusterCurrentEpoch(int clusterCurrentEpoch) {
        this.clusterCurrentEpoch = clusterCurrentEpoch;
    }

    /**
     * Zeroes both cluster epochs, as a full reset does.
     */
    public void resetEpochs() {
        this.clusterMyEpoch = 0;
        this.clusterCurrentEpoch = 0;
    }

    /**
     * Marks that the persisted my epoch is the canonical my epoch plus one — the bump
     * {@code MultiShard.saveMeta(boolean)} applies on every successful persist.
     *
     * @param bumpMyEpochOnPersist true to bump my epoch on persist
     */
    public void setBumpMyEpochOnPersist(boolean bumpMyEpochOnPersist) {
        this.bumpMyEpochOnPersist = bumpMyEpochOnPersist;
    }

    /**
     * The transient migration state this mutation carries.
     *
     * @return the current migration state of the builder
     */
    public @NotNull MigrationState migration() {
        return migration;
    }

    /**
     * Replaces (or adds) one shard's transient migration state on this mutation.
     *
     * @param shardMigration the shard migration to set
     */
    public void setShardMigration(@NotNull MigrationState.ShardMigration shardMigration) {
        this.migration = migration.withShardMigration(shardMigration);
    }

    /**
     * Returns whether my epoch should be bumped when persisting.
     *
     * @return the marked my-epoch bump, resolved at persist time by {@link TopologyService}
     */
    public boolean bumpMyEpochOnPersist() {
        return bumpMyEpochOnPersist;
    }

    /**
     * Builds the immutable snapshot of this mutation — only called by {@link TopologyService} after the
     * mutated state was persisted, with the committed (post-bump) epochs and the current transient
     * migration state.
     *
     * @param version             the monotonically increasing publish version
     * @param myEpochToPublish    the committed my epoch to publish
     * @param currentEpochToPublish the committed current epoch to publish
     * @return the snapshot to publish, carrying this builder's migration state
     */
    @NotNull TopologySnapshot buildSnapshot(long version, int myEpochToPublish, int currentEpochToPublish) {
        var shardViews = new ArrayList<ShardView>(shards.size());
        for (int i = 0; i < shards.size(); i++) {
            shardViews.add(new ShardView(i, shards.get(i)));
        }
        var slotToShard = new ShardView[MultiShard.TO_CLIENT_SLOT_NUMBER];
        ShardView mySelf = null;
        for (var shardView : shardViews) {
            for (var range : shardView.slotRanges()) {
                for (int slot = range.begin; slot <= range.end; slot++) {
                    slotToShard[slot] = shardView;
                }
            }
            if (shardView.mySelfNode() != null) {
                mySelf = shardView;
            }
        }
        return new TopologySnapshot(version, myEpochToPublish, currentEpochToPublish,
                List.copyOf(shardViews), slotToShard, mySelf, migration);
    }
}
