package io.velo.repl.cluster;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/**
 * The transient, per-shard migration flags of the published topology — the {@code importMigratingSlot} /
 * {@code exportMigratingSlot} / {@code migratingToHost} / {@code migratingToPort} values of every shard
 * ({@code Shard}'s plain fields), carried on the {@link TopologySnapshot} instead of the persisted
 * {@code nodes.json}.
 * <p>
 * Immutable: a mutation reads the current state inside a {@link TopologyService#updateMigration(UnaryOperator)}
 * operator and publishes a new instance, so the four-field read-modify-write of a migration hand-off stays
 * atomic on the {@code topology-writer} thread.
 *
 * @param shards per-shard transient migration entries
 */
public record MigrationState(@NotNull List<ShardMigration> shards) {

    /**
     * The state before any migration flag was set: no shard carries migration data.
     */
    public static final MigrationState EMPTY = new MigrationState(List.of());

    private static final Comparator<ShardMigration> BY_SHARD_INDEX =
            Comparator.comparingInt(ShardMigration::shardIndex);

    /**
     * The transient migration flags of one shard, keyed by its position in the published snapshot.
     *
     * @param shardIndex         the shard position in the published snapshot
     * @param importMigratingSlot the client slot being imported, or {@link Shard#NO_MIGRATING_SLOT}
     * @param exportMigratingSlot the client slot being exported, or {@link Shard#NO_MIGRATING_SLOT}
     * @param migratingToHost     the migration target host, or null when not exporting
     * @param migratingToPort     the migration target port
     */
    public record ShardMigration(int shardIndex, int importMigratingSlot, int exportMigratingSlot,
                                 @Nullable String migratingToHost, int migratingToPort) {

        /**
         * Returns the default state of a shard that carries no migration: both slots unset, no target.
         *
         * @param shardIndex the shard position in the published snapshot
         * @return the default shard migration state
         */
        public static @NotNull ShardMigration defaultValue(int shardIndex) {
            return new ShardMigration(shardIndex, Shard.NO_MIGRATING_SLOT, Shard.NO_MIGRATING_SLOT, null, 0);
        }

        /**
         * Whether this shard carries no migration at all.
         *
         * @return true when neither an import nor an export is in flight
         */
        public boolean isNoMigration() {
            return importMigratingSlot == Shard.NO_MIGRATING_SLOT
                    && exportMigratingSlot == Shard.NO_MIGRATING_SLOT
                    && migratingToHost == null;
        }
    }

    /**
     * Returns the migration state of one shard, or the default when the shard never carried migration data.
     *
     * @param shardIndex the shard position in the published snapshot
     * @return the shard's migration state, never null
     */
    public @NotNull ShardMigration shardMigration(int shardIndex) {
        for (var migration : shards) {
            if (migration.shardIndex() == shardIndex) {
                return migration;
            }
        }
        return ShardMigration.defaultValue(shardIndex);
    }

    /**
     * Publishes a new state with the given shard's migration replaced (or added), keeping the list sorted
     * by shard index.
     *
     * @param replacement the shard migration to set
     * @return a new immutable state carrying the replacement
     */
    public @NotNull MigrationState withShardMigration(@NotNull ShardMigration replacement) {
        var list = new ArrayList<ShardMigration>(shards.size() + 1);
        boolean replaced = false;
        for (var migration : shards) {
            if (migration.shardIndex() == replacement.shardIndex()) {
                list.add(replacement);
                replaced = true;
            } else {
                list.add(migration);
            }
        }
        if (!replaced) {
            list.add(replacement);
        }
        list.sort(BY_SHARD_INDEX);
        return new MigrationState(List.copyOf(list));
    }
}
