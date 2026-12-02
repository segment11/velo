package io.velo.repl.cluster;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.velo.ConfForGlobal;
import io.velo.persist.LocalPersist;
import org.apache.commons.io.FileUtils;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;

/**
 * Manages multiple shards in the cluster.
 */
public class MultiShard {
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
        loadMeta();
        addMySelfIfNeed(true);
    }

    /**
     * Resets all shards to only the local node, optionally resetting cluster epochs.
     *
     * @param isResetEpoch whether to reset the cluster epochs to zero
     * @throws IOException if saving metadata fails
     */
    public synchronized void reset(boolean isResetEpoch) throws IOException {
        var prevShards = new ArrayList<>(shards);
        int prevMyEpoch = clusterMyEpoch;
        int prevCurrentEpoch = clusterCurrentEpoch;
        try {
            if (isResetEpoch) {
                clusterMyEpoch = 0;
                clusterCurrentEpoch = 0;
            }
            shards.clear();
            addMySelfIfNeed(!isResetEpoch);
        } catch (IOException e) {
            shards.clear();
            shards.addAll(prevShards);
            clusterMyEpoch = prevMyEpoch;
            clusterCurrentEpoch = prevCurrentEpoch;
            throw e;
        }
    }

    private void addMySelfIfNeed(boolean bumpMyEpoch) throws IOException {
        if (shards.isEmpty()) {
            var shard = new Shard();
            shards.add(shard);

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

            saveMeta(bumpMyEpoch);
        }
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
    public synchronized boolean refreshAllShards(@NotNull ArrayList<Shard> shardsNew, int clusterVersion) throws IOException {
        if (clusterVersion < clusterCurrentEpoch) {
            log.warn("Repl clusterx ignore stale setnodes cluster version={}, current epoch={}", clusterVersion, clusterCurrentEpoch);
            return false;
        }

        var prevShards = new ArrayList<>(shards);
        int prevCurrentEpoch = clusterCurrentEpoch;
        shards.clear();
        shards.addAll(shardsNew);
        clusterCurrentEpoch = clusterVersion;
        try {
            saveMeta();
        } catch (IOException e) {
            shards.clear();
            shards.addAll(prevShards);
            clusterCurrentEpoch = prevCurrentEpoch;
            throw e;
        }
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
    public synchronized void updateClusterVersion(int clusterVersion) throws IOException {
        int prevCurrentEpoch = clusterCurrentEpoch;
        if (clusterVersion != 0) {
            if (clusterVersion < clusterCurrentEpoch) {
                log.warn("Repl clusterx ignore stale setslot cluster version={}, current epoch={}", clusterVersion, clusterCurrentEpoch);
                return;
            }
            clusterCurrentEpoch = clusterVersion;
        }

        try {
            saveMeta();
        } catch (IOException e) {
            clusterCurrentEpoch = prevCurrentEpoch;
            throw e;
        }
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
    public synchronized void saveMeta() throws IOException {
        saveMeta(true);
    }

    private void saveMeta(boolean bumpMyEpoch) throws IOException {
        int nextMyEpoch = bumpMyEpoch ? clusterMyEpoch + 1 : clusterMyEpoch;

        var tmp = new TmpForJson();
        tmp.setShards(shards);
        tmp.setClusterMyEpoch(nextMyEpoch);
        tmp.setClusterCurrentEpoch(clusterCurrentEpoch);

        var metaBytes = OBJECT_MAPPER.writeValueAsBytes(tmp);
        var metaFile = new File(persistDir, metaFileName);
        writeAtomically(metaFile, metaBytes);
        clusterMyEpoch = nextMyEpoch;
        log.warn("Repl clusterx meta saved, shards size={}", shards.size());

        var localPersist = LocalPersist.getInstance();
        localPersist.initSlotsAgainAfterMultiShardLoadedOrChanged();
    }

    private static void writeAtomically(File targetFile, byte[] bytes) throws IOException {
        var parentDir = targetFile.getParentFile();
        if (parentDir != null && !parentDir.exists()) {
            Files.createDirectories(parentDir.toPath());
        }
        var tmpFile = new File(parentDir, targetFile.getName() + ".tmp");
        var tmpPath = tmpFile.toPath();
        var targetPath = targetFile.toPath();
        try (var ch = FileChannel.open(tmpPath,
                StandardOpenOption.WRITE, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING)) {
            var buf = ByteBuffer.wrap(bytes);
            while (buf.hasRemaining()) {
                ch.write(buf);
            }
            ch.force(true);
        }
        try {
            Files.move(tmpPath, targetPath, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (AtomicMoveNotSupportedException e) {
            Files.move(tmpPath, targetPath, StandardCopyOption.REPLACE_EXISTING);
        }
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
