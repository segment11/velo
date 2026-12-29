package io.velo.repl.cluster;

import java.util.List;

import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/**
 * The immutable, published cluster topology. Readers on any thread take a {@code TopologySnapshot} via
 * {@link TopologyService#current()} without locking; mutations serialize on the {@code topology-writer}
 * thread and publish a fresh snapshot only after the metadata was persisted.
 *
 * @param version             monotonically increasing publish counter of the service
 * @param clusterMyEpoch      this node's cluster epoch at publish time
 * @param clusterCurrentEpoch the cluster's current epoch at publish time
 * @param shards              the shard views, defensively copied at publish time
 * @param slotToShard         client-slot to shard-view lookup, sized {@code MultiShard.TO_CLIENT_SLOT_NUMBER}
 * @param mySelf              the shard view containing the local node, or null when none
 * @param migration           the transient, never-persisted migration flags at publish time
 */
public record TopologySnapshot(long version, int clusterMyEpoch, int clusterCurrentEpoch,
                               @NotNull List<ShardView> shards, @NotNull ShardView[] slotToShard,
                               @Nullable ShardView mySelf, @NotNull MigrationState migration) {

    /**
     * Returns the snapshot published before any topology was loaded: version 0, no shards, no my-self view.
     *
     * @return the empty topology snapshot
     */
    public static @NotNull TopologySnapshot empty() {
        return new TopologySnapshot(0L, 0, 0, List.of(), new ShardView[MultiShard.TO_CLIENT_SLOT_NUMBER],
                null, MigrationState.EMPTY);
    }

    /**
     * Returns the first (smallest) client slot across all shards.
     *
     * @return the first client slot, or null when no shard owns any slot
     */
    public @Nullable Integer firstToClientSlot() {
        Integer min = null;
        for (var shardView : shards) {
            for (var range : shardView.slotRanges()) {
                if (min == null || range.begin < min) {
                    min = range.begin;
                }
            }
        }
        return min;
    }

    /**
     * Returns the last (largest) client slot across all shards.
     *
     * @return the last client slot, or null when no shard owns any slot
     */
    public @Nullable Integer lastToClientSlot() {
        Integer max = null;
        for (var shardView : shards) {
            for (var range : shardView.slotRanges()) {
                if (max == null || range.end > max) {
                    max = range.end;
                }
            }
        }
        return max;
    }

    /**
     * Returns the smallest client slot that is greater than the given client slot.
     *
     * @param toClientSlot the reference client slot
     * @return the next client slot, or null when none
     */
    public @Nullable Integer nextToClientSlot(int toClientSlot) {
        Integer min = null;
        for (var shardView : shards) {
            for (var range : shardView.slotRanges()) {
                if (range.begin > toClientSlot && (min == null || range.begin < min)) {
                    min = range.begin;
                }
            }
        }
        return min;
    }
}
