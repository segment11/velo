package io.velo.repl.cluster;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.velo.ConfForGlobal;
import io.velo.Utils;
import io.velo.persist.LocalPersist;
import org.apache.commons.io.FileUtils;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;
import org.jetbrains.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 * Manages multiple shards in the cluster.
 */
public class MultiShard implements AutoCloseable {
    /**
     * The total number of client-facing slots, matching Redis cluster's slot count.
     */
    public static final short TO_CLIENT_SLOT_NUMBER = 16384;

    /**
     * Converts a client slot to the inner (sharded) slot index.
     *
     * @param toClientSlot the client slot
     * @return the inner slot index
     */
    public static short asInnerSlotByToClientSlot(int toClientSlot) {
        return (short) (toClientSlot / (TO_CLIENT_SLOT_NUMBER / ConfForGlobal.slotNumber));
    }

    /**
     * Checks whether the given client slot should be skipped (not handled by this node).
     *
     * @param toClientSlot the client slot
     * @return true if the client slot should be skipped
     */
    public static boolean isToClientSlotSkip(int toClientSlot) {
        return toClientSlot % (TO_CLIENT_SLOT_NUMBER / ConfForGlobal.slotNumber) != 0;
    }

    /*
refer to redis cluster nodes.conf
7ce84f442ac179271dac46ce4f3f2feb73d3a0e4 :0@0 myself,master - 0 0 0 connected
vars currentEpoch 0 lastVoteEpoch 0
     */
    static final String metaFileName = "nodes.json";

    private final File persistDir;

    private final ArrayList<Shard> shards = new ArrayList<>();

    private final TopologyService topologyService;

    /**
     * Returns the topology service owning the canonical topology and publishing its immutable snapshot.
     *
     * @return the topology service of this multi shard
     */
    public @NotNull TopologyService getTopologyService() {
        return topologyService;
    }

    /**
     * Returns the list of shards.
     *
     * @return the list of shards
     */
    public @NotNull ArrayList<Shard> getShards() {
        return shards;
    }

    /**
     * Returns the shard that owns the given client slot.
     *
     * @param toClientSlot the client slot
     * @return the owning shard, or null if none
     */
    public synchronized @Nullable Shard getShardBySlot(int toClientSlot) {
        for (var shard : shards) {
            if (shard.contains(toClientSlot)) {
                return shard;
            }
        }

        return null;
    }

    private static final Logger log = LoggerFactory.getLogger(MultiShard.class);
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    /**
     * Constructs a MultiShard, loading persisted metadata and adding the local node if needed.
     *
     * @param persistDir the directory where cluster metadata is persisted
     * @throws IOException if loading or saving metadata fails
     */
    public MultiShard(@NotNull File persistDir) throws IOException {
        this.persistDir = persistDir;
        // the service is created before the metadata is loaded, so every later mutation already serialises
        // on the topology-writer thread
        this.topologyService = new TopologyService(this::persistMeta);
        this.topologyService.setOnCommitted(this::syncFromWriter);
        loadMeta();
        seedTopologyFromLocalState();
        addMySelfIfNeed(true);
    }

    /**
     * Shuts the topology service down cleanly — the writer thread finishes an in-flight mutation first.
     */
    @Override
    public void close() {
        topologyService.close();
    }

    /**
     * Seeds the canonical topology and publishes its snapshot from the current local state, without
     * persisting. Test only — production mutations publish through the writer chain.
     */
    @TestOnly
    public void syncSnapshotForTest() {
        seedTopologyFromLocalState();
    }

    private void seedTopologyFromLocalState() {
        List<Shard> shardsCopy;
        int myEpoch;
        int currentEpoch;
        synchronized (this) {
            shardsCopy = new ArrayList<>(shards);
            myEpoch = clusterMyEpoch;
            currentEpoch = clusterCurrentEpoch;
        }
        topologyService.seedCanonical(shardsCopy, myEpoch, currentEpoch);
    }

    /**
     * Snapshots the live shard list under this multi shard's monitor, before any wait on the writer.
     *
     * @return the shallow copy of the live shards, same shard instances
     */
    private @NotNull ArrayList<Shard> snapshotShards() {
        synchronized (this) {
            return new ArrayList<>(shards);
        }
    }

    /**
     * Commits a succeeded mutation back into the local fields under this multi shard's monitor, briefly
     * and non-blocking — nothing here waits on the writer, which has already finished its chain.
     *
     * @param committed the committed topology, or null when the mutation was rejected
     */
    private void syncFromWriter(@Nullable TopologyService.CommittedTopology committed) {
        if (committed == null) {
            return;
        }
        synchronized (this) {
            shards.clear();
            shards.addAll(committed.shards());
            clusterMyEpoch = committed.clusterMyEpoch();
            clusterCurrentEpoch = committed.clusterCurrentEpoch();
        }
    }

    /**
     * Re-initializes the slots on the calling thread after a succeeded mutation. Task 18 moves this
     * fan-out onto the topology-writer thread.
     */
    private void initSlotsAgainOnCallingThread() throws IOException {
        var localPersist = LocalPersist.getInstance();
        localPersist.initSlotsAgainAfterMultiShardLoadedOrChanged();
    }

    /**
     * Resets all shards to only the local node, optionally resetting cluster epochs.
     *
     * @param isResetEpoch whether to reset the cluster epochs to zero
     * @throws IOException if saving metadata fails
     */
    public void reset(boolean isResetEpoch) throws IOException {
        var committed = topologyService.applyOnWriterThread(builder -> {
            // a reset starts from scratch: only the local node's fresh shard remains
            builder.replaceShards(List.of());
            if (isResetEpoch) {
                builder.resetEpochs();
            }
            addMySelfToBuilder(builder);
            builder.setBumpMyEpochOnPersist(!isResetEpoch);
            return builder;
        });
        syncFromWriter(committed);
        initSlotsAgainOnCallingThread();
    }

    /**
     * Adds the local node as the only master of a fresh shard, when the mutation has no shard yet.
     *
     * @param builder the mutation builder, writer-thread-confined
     */
    private static void addMySelfToBuilder(@NotNull TopologyBuilder builder) {
        if (builder.shards().isEmpty()) {
            var shard = new Shard();
            builder.addShard(shard);

            var node = new Node();
            var hostAndPort = ConfForGlobal.announcedHostPort();
//            if (hostAndPort == null) {
//                throw new RuntimeException("Repl clusterx parse host and port failed=" + ConfForGlobal.netListenAddress);
//            }
            node.setMaster(true);
            node.host = hostAndPort.host;
            node.port = hostAndPort.port;
            node.setMySelf(true);
            // with blank slot range

            shard.getNodes().add(node);
        }
    }

    private void addMySelfIfNeed(boolean bumpMyEpoch) throws IOException {
        var base = snapshotShards();
        // exactly the old semantics: when a shard already exists, nothing is persisted and no epoch bumps
        if (!base.isEmpty()) {
            return;
        }

        var committed = topologyService.applyOnWriterThread(builder -> {
            builder.replaceShards(base);
            addMySelfToBuilder(builder);
            builder.setBumpMyEpochOnPersist(bumpMyEpoch);
            return builder;
        });
        syncFromWriter(committed);
        initSlotsAgainOnCallingThread();
    }

    /**
     * Returns the shard that contains the local node.
     *
     * @return the local node's shard, or null if none
     */
    public synchronized @Nullable Shard mySelfShard() {
        for (var shard : shards) {
            for (var node : shard.getNodes()) {
                if (node.isMySelf()) {
                    return shard;
                }
            }
        }
        return null;
    }

    @VisibleForTesting
    synchronized void loadMeta() throws IOException {
        var metaFile = new File(persistDir, metaFileName);
        if (!metaFile.exists()) {
            log.warn("Repl clusterx meta file not found={}", metaFile);
            return;
        }

        var metaJson = FileUtils.readFileToString(metaFile, StandardCharsets.UTF_8);

        var tmp = OBJECT_MAPPER.readValue(metaJson, TmpForJson.class);
        shards.clear();
        shards.addAll(tmp.getShards());
        clusterMyEpoch = tmp.getClusterMyEpoch();
        clusterCurrentEpoch = tmp.getClusterCurrentEpoch();
        log.warn("Repl clusterx meta loaded, shards size={}", shards.size());

    }

    /**
     * Replaces all shards with the provided list and updates the cluster version.
     * The update is applied only if {@code clusterVersion} is not older than the current epoch; a strictly
     * lower version is ignored so a reordered/delayed controller broadcast cannot roll topology back. An
     * equal version is accepted (idempotent) so a duplicate or retried broadcast still applies cleanly.
     *
     * @param shardsNew      the new list of shards
     * @param clusterVersion the new cluster version (current epoch)
     * @return true if applied, false if ignored as stale
     * @throws IOException if saving metadata fails
     */
    public boolean refreshAllShards(@NotNull ArrayList<Shard> shardsNew, int clusterVersion) throws IOException {
        var committed = topologyService.applyOnWriterThread(builder -> {
            if (clusterVersion < builder.clusterCurrentEpoch()) {
                log.warn("Repl clusterx ignore stale setnodes cluster version={}, current epoch={}",
                        clusterVersion, builder.clusterCurrentEpoch());
                return null;
            }
            builder.replaceShards(shardsNew);
            builder.setClusterCurrentEpoch(clusterVersion);
            builder.setBumpMyEpochOnPersist(true);
            return builder;
        });
        if (committed == null) {
            return false;
        }
        syncFromWriter(committed);
        initSlotsAgainOnCallingThread();
        return true;
    }

    /**
     * Updates the cluster version and persists metadata. A non-zero version is applied only if it is not
     * older than the current epoch; a strictly lower non-zero version is ignored. A zero version leaves
     * the epoch unchanged (but still persists, bumping {@code clusterMyEpoch}).
     *
     * @param clusterVersion the new cluster version, or 0 to leave it unchanged
     * @throws IOException if saving metadata fails
     */
    public void updateClusterVersion(int clusterVersion) throws IOException {
        // the persist always carries the live shard list, exactly as saveMeta always did
        var base = snapshotShards();
        var committed = topologyService.applyOnWriterThread(builder -> {
            builder.replaceShards(base);
            if (clusterVersion != 0) {
                if (clusterVersion < builder.clusterCurrentEpoch()) {
                    log.warn("Repl clusterx ignore stale setslot cluster version={}, current epoch={}",
                            clusterVersion, builder.clusterCurrentEpoch());
                    return null;
                }
                builder.setClusterCurrentEpoch(clusterVersion);
            }
            builder.setBumpMyEpochOnPersist(true);
            return builder;
        });
        if (committed == null) {
            return;
        }
        syncFromWriter(committed);
        initSlotsAgainOnCallingThread();
    }

    /**
     * Returns this node's cluster epoch.
     *
     * @return the cluster my epoch
     */
    public int getClusterMyEpoch() {
        return clusterMyEpoch;
    }

    /**
     * Returns the current cluster epoch.
     *
     * @return the cluster current epoch
     */
    public int getClusterCurrentEpoch() {
        return clusterCurrentEpoch;
    }

    private volatile int clusterMyEpoch;

    private volatile int clusterCurrentEpoch;

    /**
     * Persists the current cluster metadata to disk and re-initializes slots.
     *
     * @throws IOException if writing metadata fails
     */
    public void saveMeta() throws IOException {
        saveMeta(true);
    }

    private void saveMeta(boolean bumpMyEpoch) throws IOException {
        var base = snapshotShards();
        var committed = topologyService.applyOnWriterThread(builder -> {
            builder.replaceShards(base);
            builder.setBumpMyEpochOnPersist(bumpMyEpoch);
            return builder;
        });
        syncFromWriter(committed);
        initSlotsAgainOnCallingThread();
    }

    /**
     * Async twin of {@link #saveMeta()} for Groovy command callers: submits the same persisting mutation to
     * the writer thread and returns immediately, so a slot worker never waits on the writer.
     *
     * @return a future of the committed topology
     */
    public @NotNull CompletableFuture<TopologyService.CommittedTopology> saveMetaAsync() {
        var base = snapshotShards();
        return topologyService.apply(builder -> {
            builder.replaceShards(base);
            builder.setBumpMyEpochOnPersist(true);
            return builder;
        });
    }

    /**
     * Persists the given topology state to {@code nodes.json} — the {@link TopologyService} persist hook,
     * running on the {@code topology-writer} thread.
     *
     * @param shardsToSave        the shards to persist
     * @param nextMyEpoch         the my epoch to persist
     * @param nextCurrentEpoch    the current epoch to persist
     * @throws IOException if writing metadata fails
     */
    private void persistMeta(@NotNull List<Shard> shardsToSave, int nextMyEpoch, int nextCurrentEpoch)
            throws IOException {
        var tmp = new TmpForJson();
        tmp.setShards(new ArrayList<>(shardsToSave));
        tmp.setClusterMyEpoch(nextMyEpoch);
        tmp.setClusterCurrentEpoch(nextCurrentEpoch);

        var metaBytes = OBJECT_MAPPER.writeValueAsBytes(tmp);
        var metaFile = new File(persistDir, metaFileName);
        Utils.writeAtomically(metaFile, metaBytes);
        log.warn("Repl clusterx meta saved, shards size={}", shardsToSave.size());
    }

    /**
     * Returns the first (smallest) client slot across all shards.
     *
     * @return the first client slot, or null if none
     */
    public synchronized @Nullable Integer firstToClientSlot() {
        Integer min = null;
        for (var shard : shards) {
            var list = shard.getMultiSlotRange().getList();
            if (list.isEmpty()) {
                continue;
            }

            var firstSlot = list.getFirst().getBegin();
            if (min == null || firstSlot < min) {
                min = firstSlot;
            }
        }
        return min;
    }

    /**
     * Returns the last (largest) client slot across all shards.
     *
     * @return the last client slot, or null if none
     */
    public synchronized @Nullable Integer lastToClientSlot() {
        Integer max = null;
        for (var shard : shards) {
            var list = shard.getMultiSlotRange().getList();
            if (list.isEmpty()) {
                continue;
            }

            var lastSlot = list.getLast().getEnd();
            if (max == null || lastSlot > max) {
                max = lastSlot;
            }
        }
        return max;
    }

    /**
     * Returns the smallest client slot that is greater than the given client slot.
     *
     * @param toClientSlot the reference client slot
     * @return the next client slot, or null if none
     */
    public synchronized @Nullable Integer nextToClientSlot(int toClientSlot) {
        Integer min = null;
        for (var shard : shards) {
            var list = shard.getMultiSlotRange().getList();
            if (list.isEmpty()) {
                continue;
            }

            var firstSlot = list.getFirst().begin;
            if (firstSlot > toClientSlot) {
                if (min == null || firstSlot < min) {
                    min = firstSlot;
                }
            }
        }
        return min;
    }
}
