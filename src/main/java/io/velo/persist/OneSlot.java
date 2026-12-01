package io.velo.persist;

import io.activej.async.callback.AsyncComputation;
import io.activej.common.function.RunnableEx;
import io.activej.common.function.SupplierEx;
import io.activej.config.Config;
import io.activej.eventloop.Eventloop;
import io.activej.promise.Promise;
import io.activej.promise.SettablePromise;
import io.activej.reactor.Reactor;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.velo.*;
import io.velo.command.BlockingList;
import io.velo.command.BlockingZSet;
import io.velo.metric.InSlotMetricCollector;
import io.velo.metric.SimpleGauge;
import io.velo.monitor.BigKeyTopK;
import io.velo.repl.*;
import io.velo.repl.content.RawBytesContent;
import io.velo.repl.incremental.XBigStrings;
import io.velo.repl.incremental.XFlush;
import io.velo.repl.incremental.XUpdateSeq;
import io.velo.repl.incremental.XWalV;
import io.velo.task.ITask;
import io.velo.task.TaskChain;
import org.apache.commons.collections4.map.LRUMap;
import org.apache.commons.io.FileUtils;
import org.apache.lucene.util.RamUsageEstimator;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;
import org.jetbrains.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.lang.management.ManagementFactory;
import java.lang.management.OperatingSystemMXBean;
import java.nio.ByteBuffer;
import java.util.*;
import java.util.concurrent.CompletableFuture;

import static io.activej.config.converter.ConfigConverters.ofBoolean;
import static io.velo.persist.Chunk.SegmentFlag;
import static io.velo.persist.FdReadWrite.BATCH_ONCE_SEGMENT_COUNT_FOR_MERGE;
import static io.velo.persist.SegmentBatch2.SEGMENT_HEADER_LENGTH;

/**
 * Core per-slot persistence facade. A single {@code OneSlot} owns all state for one hash slot:
 * the key loader, WAL array, chunk segments, big-string files, dynamic config, binlog, and
 * replication pairs. All data access is serialized onto the slot worker event loop thread.
 */
public class OneSlot implements InMemoryEstimate, InSlotMetricCollector, NeedCleanUp, HandlerWhenCvExpiredOrDeleted {
    /**
     * Test-only constructor wiring an existing key loader and WAL to a slot.
     *
     * @param slot      the slot index
     * @param slotDir   the slot directory
     * @param keyLoader the key loader to use
     * @param wal       the single WAL to use
     * @throws IOException if initialization fails
     */
    @TestOnly
    public OneSlot(short slot, File slotDir, KeyLoader keyLoader, Wal wal) throws IOException {
        this.slot = slot;
        this.slotStr = String.valueOf(slot);
        this.slotDir = slotDir;
        this.slotNumber = 1;

        this.keyLoader = keyLoader;
        this.snowFlake = new SnowFlake(1, 1);
        this.chunkSegmentLength = 4096;

        this.bigStringFiles = new BigStringFiles(slot, slotDir);
        handlersRegisteredList.add(bigStringFiles);

        this.dynConfig = null;
        this.walGroupNumber = 1;
        this.walArray = new Wal[]{wal};
        this.raf = null;
        this.rafShortValue = null;
        this.masterUuid = 0L;

        this.metaChunkSegmentFlagSeq = new MetaChunkSegmentFlagSeq(slot, slotDir);
        this.metaChunkSegmentIndex = new MetaChunkSegmentIndex(slot, slotDir);

        this.binlog = null;
        this.bigKeyTopK = null;
    }

    /**
     * Test-only constructor that creates an empty slot with no backing storage.
     *
     * @param slot the slot index
     */
    @TestOnly
    public OneSlot(short slot) {
        this(slot, null);
    }

    /**
     * Test-only constructor that creates an empty slot bound to the given event loop.
     *
     * @param slot      the slot index
     * @param eventloop the event loop to bind to
     */
    @TestOnly
    OneSlot(short slot, Eventloop eventloop) {
        this.slot = slot;
        this.slotStr = String.valueOf(slot);
        this.slotDir = null;
        this.slotNumber = 1;

        this.keyLoader = null;
        this.snowFlake = null;
        this.chunkSegmentLength = 4096;

        this.bigStringFiles = null;
        this.dynConfig = null;
        this.walGroupNumber = 1;
        this.walArray = new Wal[0];
        this.raf = null;
        this.rafShortValue = null;
        this.masterUuid = 0L;

        this.metaChunkSegmentFlagSeq = null;
        this.metaChunkSegmentIndex = null;

        this.binlog = null;
        this.bigKeyTopK = null;

        this.slotWorkerEventloop = eventloop;
    }

    /**
     * Production constructor that creates and initializes all persistence components for the slot.
     *
     * @param slot          the slot index
     * @param slotNumber    the total number of slots
     * @param snowFlake     the snowflake ID generator
     * @param persistDir    the root persist directory
     * @param persistConfig the persist configuration
     * @throws IOException if any component cannot be initialized
     */
    public OneSlot(short slot, short slotNumber,
                   @NotNull SnowFlake snowFlake,
                   @NotNull File persistDir,
                   @NotNull Config persistConfig) throws IOException {
        this(slot, slotNumber, snowFlake, persistDir, persistConfig.get(ofBoolean(), "binlogOn", false));
    }

    /**
     * Production constructor for slots created after startup. ActiveJ's protected Config cannot be
     * read at that point, so startup code passes the already-resolved settings.
     *
     * @param slot       the slot index
     * @param slotNumber the total number of slots
     * @param snowFlake  the snowflake ID generator
     * @param persistDir the root persist directory
     * @param binlogOn   whether binlog should be enabled for this slot
     * @throws IOException if any component cannot be initialized
     */
    public OneSlot(short slot, short slotNumber,
                   @NotNull SnowFlake snowFlake,
                   @NotNull File persistDir,
                   boolean binlogOn) throws IOException {
        this.chunkSegmentLength = ConfForSlot.global.confChunk.segmentLength;

        this.slot = slot;
        this.slotStr = String.valueOf(slot);
        this.slotNumber = slotNumber;
        this.snowFlake = snowFlake;

        var volumeDirPath = ConfVolumeDirsForSlot.getVolumeDirBySlot(slot);
        if (volumeDirPath != null) {
            // already exists
            var volumeDir = new File(volumeDirPath);
            this.slotDir = new File(volumeDir, "slot-" + slot);
        } else {
            this.slotDir = new File(persistDir, "slot-" + slot);
        }

        if (!slotDir.exists()) {
            if (!slotDir.mkdirs()) {
                throw new IOException("Create slot dir error, slot=" + slot);
            }
        }

        this.bigStringFiles = new BigStringFiles(slot, slotDir);
        handlersRegisteredList.add(bigStringFiles);

        var dynConfigFile = new File(slotDir, DYN_CONFIG_FILE_NAME);
        this.dynConfig = new DynConfig(slot, dynConfigFile, this);

        var masterUuidSaved = dynConfig.getMasterUuid();
        if (masterUuidSaved != null) {
            this.masterUuid = masterUuidSaved;
        } else {
            this.masterUuid = snowFlake.nextId();
            dynConfig.setMasterUuid(masterUuid);
        }

        this.dynConfig.setBinlogOn(binlogOn);
        log.warn("Binlog on={}", this.dynConfig.isBinlogOn());

        this.walGroupNumber = Wal.calcWalGroupNumber();
        this.walArray = new Wal[walGroupNumber];
        log.info("One slot wal group number={}, slot={}", walGroupNumber, slot);

        var walSharedFile = new File(slotDir, "wal.dat");
        if (!walSharedFile.exists()) {
            FileUtils.touch(walSharedFile);
        }
        this.raf = new RandomAccessFile(walSharedFile, "rw");
        var lruMemoryRequireMBWriteInWal = walSharedFile.length() / 1024 / 1024;
        log.info("LRU prepare, type={}, MB={}, slot={}", LRUPrepareBytesStats.Type.kv_write_in_wal, lruMemoryRequireMBWriteInWal, slot);
        LRUPrepareBytesStats.add(LRUPrepareBytesStats.Type.kv_write_in_wal, slotStr, (int) lruMemoryRequireMBWriteInWal, false);
        this.walWriteIndex = this.raf.length();

        var walSharedFileShortValue = new File(slotDir, "wal-short-value.dat");
        if (!walSharedFileShortValue.exists()) {
            FileUtils.touch(walSharedFileShortValue);
        }
        this.rafShortValue = new RandomAccessFile(walSharedFileShortValue, "rw");
        var lruMemoryRequireMBWriteInWal2 = walSharedFileShortValue.length() / 1024 / 1024;
        log.info("LRU prepare, type={}, short value, MB={}, slot={}", LRUPrepareBytesStats.Type.kv_write_in_wal, lruMemoryRequireMBWriteInWal2, slot);
        LRUPrepareBytesStats.add(LRUPrepareBytesStats.Type.kv_write_in_wal, slotStr, (int) lruMemoryRequireMBWriteInWal2, false);
        this.walShortValueWriteIndex = this.rafShortValue.length();

        long initMemoryN = 0;
        for (int i = 0; i < walGroupNumber; i++) {
            var wal = new Wal(slot, this, i, raf, rafShortValue, snowFlake);
            walArray[i] = wal;
            initMemoryN += wal.initMemoryN;
        }

        int initMemoryMB = (int) (initMemoryN / 1024 / 1024);
        log.info("Static memory init, type={}, MB={}, slot={}", StaticMemoryPrepareBytesStats.Type.wal_cache_init, initMemoryMB, slot);
        StaticMemoryPrepareBytesStats.add(StaticMemoryPrepareBytesStats.Type.wal_cache_init, initMemoryMB, false);

        initLRU(false);

        this.keyLoader = new KeyLoader(slot, ConfForSlot.global.confBucket.bucketsPerSlot, slotDir, snowFlake, this);
        // meta data
        this.metaChunkSegmentFlagSeq = new MetaChunkSegmentFlagSeq(slot, slotDir);
        this.metaChunkSegmentIndex = new MetaChunkSegmentIndex(slot, slotDir);

        this.binlog = new Binlog(slot, slotDir, dynConfig);
        initBigKeyTopK(10);

        this.initTasks();
    }

    @Override
    public long estimate(@NotNull StringBuilder sb) {
        long size = 0;
        long size1 = inMemorySizeOfLRU();
        sb.append("One slot lru: ").append(size1).append("\n");
        size += size1;
        size += keyLoader.estimate(sb);
        size += chunk.estimate(sb);
        size += bigStringFiles.estimate(sb);
        size += metaChunkSegmentFlagSeq.estimate(sb);
        size += binlog.estimate(sb);
        for (var wal : walArray) {
            size += wal.estimate(sb);
        }
        return size;
    }

    /**
     * Initializes the per-WAL-group LRU caches of key to compressed-value-encoded bytes,
     * sized from configuration and accounting for the reserved memory.
     *
     * @param doRemoveForStats whether to remove any previously registered prepare-bytes stats first
     */
    public void initLRU(boolean doRemoveForStats) {
        int maxSizeForAllWalGroups = ConfForSlot.global.lruKeyAndCompressedValueEncoded.maxSize;
        var maxSizeForEachWalGroup = maxSizeForAllWalGroups / walGroupNumber;
        if (maxSizeForEachWalGroup < 10) {
            maxSizeForEachWalGroup = 10;
        }
        final var maybeOneCompressedValueEncodedLength = 200;
        var lruMemoryRequireMBReadGroupByWalGroup = maxSizeForAllWalGroups * maybeOneCompressedValueEncodedLength / 1024 / 1024;
        log.info("LRU max size for each wal group={}, all wal group number={}, maybe one compressed value encoded length is {}B, memory require={}MB, slot={}",
                maxSizeForEachWalGroup,
                walGroupNumber,
                maybeOneCompressedValueEncodedLength,
                lruMemoryRequireMBReadGroupByWalGroup,
                slot);
        log.info("LRU prepare, type={}, MB={}, slot={}", LRUPrepareBytesStats.Type.kv_read_group_by_wal_group, lruMemoryRequireMBReadGroupByWalGroup, slot);
        if (doRemoveForStats) {
            LRUPrepareBytesStats.removeOne(LRUPrepareBytesStats.Type.kv_read_group_by_wal_group, slotStr);
        }
        LRUPrepareBytesStats.add(LRUPrepareBytesStats.Type.kv_read_group_by_wal_group, slotStr, lruMemoryRequireMBReadGroupByWalGroup, false);

        for (int walGroupIndex = 0; walGroupIndex < walGroupNumber; walGroupIndex++) {
            LRUMap<String, byte[]> lru = new LRUMap<>(maxSizeForEachWalGroup);
            kvByWalGroupIndexLRU.put(walGroupIndex, lru);
        }
    }


    @Override
    public String toString() {
        return "OneSlot{" +
                "slot=" + slot +
                ", slotNumber=" + slotNumber +
                ", slotDir=" + slotDir +
                '}';
    }

    private static final Logger log = LoggerFactory.getLogger(OneSlot.class);

    @VisibleForTesting
    static final double HEALTH_WARN_CHUNK_SEGMENT_FILL_RATE = 0.80D;

    @VisibleForTesting
    static final int HEALTH_WARN_KEY_BUCKET_KEY_COUNT_MAX = KeyBucket.INIT_CAPACITY * KeyLoader.MAX_SPLIT_NUMBER * 9 / 10;

    @VisibleForTesting
    static final int HEALTH_WARN_KEY_BUCKET_SKEW_MIN_MAX_COUNT = KeyBucket.INIT_CAPACITY;

    @VisibleForTesting
    static final double HEALTH_WARN_KEY_BUCKET_SKEW_RATIO = 100.0D;

    private final long masterUuid;

    /**
     * Returns the (fixed) master UUID of the node owning this slot.
     *
     * @return the master UUID
     */
    public long getMasterUuid() {
        return masterUuid;
    }

    private final ArrayList<ReplPair> replPairs = new ArrayList<>();

    /**
     * Returns the live replication pairs. Visible for testing.
     *
     * @return the list of replication pairs
     */
    @VisibleForTesting
    public ArrayList<ReplPair> getReplPairs() {
        return replPairs;
    }

    /**
     * Returns whether this slot is currently acting as a slave to some master.
     *
     * @return true if there is at least one non-bye slave-side repl pair
     */
    public boolean isAsSlave() {
        boolean isAsSlave = false;
        for (var replPair : replPairs) {
            if (replPair.isSendBye()) {
                continue;
            }

            if (replPair.isAsMaster()) {
                continue;
            }

            isAsSlave = true;
            break;
        }
        return isAsSlave;
    }

    /**
     * Returns the list of replication pairs where this node acts as master.
     *
     * @return the slave replication pairs (self as master)
     */
    public @NotNull ArrayList<ReplPair> getSlaveReplPairListSelfAsMaster() {
        ArrayList<ReplPair> list = new ArrayList<>();
        for (var replPair : replPairs) {
            if (replPair.isSendBye()) {
                continue;
            }

            if (replPair.isAsMaster()) {
                list.add(replPair);
            }
        }
        return list;
    }

    @VisibleForTesting
    final LinkedList<ReplPair> delayNeedCloseReplPairs = new LinkedList<>();

    /**
     * Adds a replication pair to the delayed-close list so it can be reaped later.
     *
     * @param replPair the replication pair to close later
     */
    public void addDelayNeedCloseReplPair(@NotNull ReplPair replPair) {
        for (var existing : delayNeedCloseReplPairs) {
            if (existing == replPair) {
                return;
            }
        }
        replPair.setPutToDelayListToRemoveTimeMillis(System.currentTimeMillis());
        delayNeedCloseReplPairs.add(replPair);
    }

    /**
     * Closes and drops every replication pair immediately, for slot release/teardown. Unlike the delay-close
     * reaper (which waits {@code replDelayCloseTimeoutSeconds} so a failover can still reclaim a pair), a slot
     * being released is going away, so its pairs — both already byed (in the delay-close list) and any still
     * active — are closed now; otherwise the reaper would never run once the slot is unregistered from its task
     * runnable, stranding the byed sockets. Must run on this slot's worker thread.
     */
    public void closeAllReplPairsForRelease() {
        checkCurrentThreadId();

        for (var replPair : delayNeedCloseReplPairs) {
            replPair.close();
        }
        delayNeedCloseReplPairs.clear();

        for (var replPair : replPairs) {
            if (!replPair.isSendBye()) {
                replPair.bye();
            }
            replPair.close();
        }
        replPairs.clear();
    }

    @TestOnly
    private boolean doMockWhenCreateReplPairAsSlave = false;

    /**
     * Toggles mocking when creating a slave-side replication pair (skips network init). Test only.
     *
     * @param doMockWhenCreateReplPairAsSlave whether to mock slave repl pair creation
     */
    public void setDoMockWhenCreateReplPairAsSlave(boolean doMockWhenCreateReplPairAsSlave) {
        this.doMockWhenCreateReplPairAsSlave = doMockWhenCreateReplPairAsSlave;
    }


    /**
     * Creates and registers a slave-side replication pair connecting to the given master host and port.
     *
     * @param host the master host
     * @param port the master port
     * @return the created replication pair
     */
    public ReplPair createReplPairAsSlave(@NotNull String host, int port) {
        var replPair = new ReplPair(slot, false, host, port);
        replPair.setSlaveUuid(masterUuid);

        if (dynConfig != null) {
            replPair.setConnectTimeoutMillis(dynConfig.getLongValue("repl_connect_timeout_millis", 5000));
        }

        if (doMockWhenCreateReplPairAsSlave) {
            log.info("Repl create repl pair as slave, mock, host={}, port={}, slot={}", host, port, slot);
        } else {
            replPair.initAsSlave(slotWorkerEventloop, requestHandler);
            log.warn("Repl create repl pair as slave, host={}, port={}, slot={}", host, port, slot);
        }
        replPairs.add(replPair);
        return replPair;
    }

    /**
     * Closes all slave-side replication pairs (this node as slave).
     *
     * @return true if at least one slave-side repl pair was closed
     */
    public boolean removeReplPairAsSlave() {
        boolean isSelfSlave = false;
        for (var replPair : replPairs) {
            if (replPair.isSendBye()) {
                continue;
            }

            if (replPair.isAsMaster()) {
                continue;
            }

            log.warn("Repl remove repl pair as slave, host={}, port={}, slot={}", replPair.getHost(), replPair.getPort(), slot);
            replPair.bye();
            addDelayNeedCloseReplPair(replPair);
            isSelfSlave = true;
        }

        // 2N scale-up: when a slave stream's repl pair is torn down, drop its readiness so the
        // global read gate closes. Guarded by isAsSlaveScaleUp() so equal-slot teardown never touches
        // the gate (a stale array from a prior 2N session must not affect a later equal-slot session).
        if (isSelfSlave) {
            var localPersist = LocalPersist.getInstance();
            if (localPersist.isAsSlaveScaleUp()) {
                localPersist.publishStreamReadyAndRefreshGate(slot, false);
            }
        }

        return isSelfSlave;
    }

    /**
     * Close every active master-side repl pair, used when this node is demoted from master to slave.
     * Without this the demoted node keeps servicing old downstream replicas as if it were still their master.
     *
     * @return true if at least one master-side repl pair was closed
     */
    public boolean removeReplPairAsMaster() {
        boolean isSelfMaster = false;
        for (var replPair : replPairs) {
            if (replPair.isSendBye()) {
                continue;
            }

            if (!replPair.isAsMaster()) {
                continue;
            }

            log.warn("Repl remove repl pair as master, host={}, port={}, slot={}", replPair.getHost(), replPair.getPort(), slot);
            replPair.bye();
            addDelayNeedCloseReplPair(replPair);
            isSelfMaster = true;
        }

        return isSelfMaster;
    }

    /**
     * Returns the master-side replication pair for the given slave UUID.
     *
     * @param slaveUuid the slave's UUID
     * @return the matching repl pair, or null if none
     */
    public @Nullable ReplPair getReplPairAsMaster(long slaveUuid) {
        var list = getReplPairAsMasterList();
        return list.stream().filter(one -> one.getSlaveUuid() == slaveUuid).findFirst().orElse(null);
    }

    /**
     * Returns the first master-side replication pair, if any.
     *
     * @return the first repl pair, or null if none
     */
    public @Nullable ReplPair getFirstReplPairAsMaster() {
        var list = getReplPairAsMasterList();
        return list.isEmpty() ? null : list.getFirst();
    }

    /**
     * Returns the list of active master-side replication pairs (this node as master).
     *
     * @return the master-side repl pairs
     */
    public @NotNull ArrayList<ReplPair> getReplPairAsMasterList() {
        ArrayList<ReplPair> list = new ArrayList<>();
        for (var replPair : replPairs) {
            if (replPair.isSendBye()) {
                continue;
            }

            if (!replPair.isAsMaster()) {
                continue;
            }

            list.add(replPair);
        }
        return list;
    }

    /**
     * Returns the slave-side replication pair whose master UUID matches the given value.
     *
     * @param slaveUuid the slave UUID to match against repl pair master UUID
     * @return the matching repl pair, or null if none
     */
    public @Nullable ReplPair getReplPairAsSlave(long slaveUuid) {
        for (var replPair : replPairs) {
            if (replPair.isSendBye()) {
                continue;
            }

            if (replPair.isAsMaster()) {
                continue;
            }

            if (replPair.getSlaveUuid() != slaveUuid) {
                continue;
            }

            return replPair;
        }
        return null;
    }

    /**
     * Returns the single slave-side replication pair matching this node's master UUID.
     *
     * @return the only slave-side repl pair, or null if none
     */
    public @Nullable ReplPair getOnlyOneReplPairAsSlave() {
        return getReplPairAsSlave(masterUuid);
    }

    /**
     * Creates a master-side replication pair for the given slave if it does not already exist.
     *
     * @param slaveUuid the slave's UUID
     * @param host      the slave host
     * @param port      the slave port
     * @return the existing or newly created repl pair
     */
    public @NotNull ReplPair createIfNotExistReplPairAsMaster(long slaveUuid, String host, int port) {
        var replPair = new ReplPair(slot, true, host, port);
        replPair.setSlaveUuid(slaveUuid);
        replPair.setMasterUuid(masterUuid);

        if (dynConfig != null) {
            replPair.setConnectTimeoutMillis(dynConfig.getLongValue("repl_connect_timeout_millis", 5000));
        }

        for (var replPair1 : replPairs) {
            if (replPair1.isSendBye()) {
                continue;
            }
            if (replPair1.equals(replPair)) {
                log.warn("Repl pair as master already exists, host={}, port={}, slot={}", host, port, slot);
                return replPair1;
            }
        }

        log.warn("Repl create repl pair as master, host={}, port={}, slot={}", host, port, slot);
        replPairs.add(replPair);
        return replPair;
    }

    /**
     * Sets the slot worker event loop that owns this slot's data.
     *
     * @param slotWorkerEventloop the slot worker event loop
     */
    public void setSlotWorkerEventloop(Eventloop slotWorkerEventloop) {
        this.slotWorkerEventloop = slotWorkerEventloop;
    }

    private volatile Eventloop slotWorkerEventloop;

    /**
     * Sets the request handler used for replication pair initialization.
     *
     * @param requestHandler the request handler
     */
    public void setRequestHandler(@NotNull RequestHandler requestHandler) {
        this.requestHandler = requestHandler;
    }

    private volatile RequestHandler requestHandler;

    /**
     * Whether the current thread owns this slot, ie. whether it may read and write it directly.
     * A write from another thread is rejected by the ownership guard, see {@link #asyncRun}.
     *
     * @return true when the current thread is the slot owner thread
     */
    public boolean isOwnedByCurrentThread() {
        return Thread.currentThread().threadId() == threadIdProtectedForSafe;
    }

    /**
     * Runs the given runnable on this slot's event loop thread, inline if already on it.
     *
     * @param runnableEx the work to run
     * @return a promise completing when the runnable finishes
     */
    public Promise<Void> asyncRun(@NotNull RunnableEx runnableEx) {
        var threadId = Thread.currentThread().threadId();
        if (threadId == threadIdProtectedForSafe) {
            try {
                runnableEx.run();
                return Promise.complete();
            } catch (Exception e) {
                return Promise.ofException(e);
            }
        }

        // Production path: caller is on a reactor (slot worker / network worker eventloop).
        // Promise.ofFuture captures the caller's reactor and bounces completion callbacks
        // back to it, so callbacks run on the caller's thread (preserving single-thread
        // invariants of per-reactor state such as ReplPair fields and metaChunkSegmentIndex).
        if (Reactor.getCurrentReactorOrNull() != null) {
            return Promise.ofFuture(slotWorkerEventloop.submit(runnableEx));
        }

        // Fallback for callers not on a reactor (unit tests). Completion fires on the
        // target slot's eventloop thread; polling from the test thread via
        // settablePromise.getResult() is safe because the test drives a single flow.
        SettablePromise<Void> promise = new SettablePromise<>();
        slotWorkerEventloop.execute(() -> {
            try {
                runnableEx.run();
                promise.set(null);
            } catch (Exception e) {
                promise.setException(e);
            }
        });
        return promise;
    }

    /**
     * Executes the given runnable on this slot's event loop thread, inline if already on it.
     *
     * @param runnable the work to run
     */
    public void asyncExecute(@NotNull Runnable runnable) {
        var threadId = Thread.currentThread().threadId();
        if (threadId == threadIdProtectedForSafe) {
            try {
                runnable.run();
                return;
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }

        slotWorkerEventloop.execute(runnable);
    }

    /**
     * Calls the given supplier on this slot's event loop thread, inline if already on it,
     * returning its result via a promise.
     *
     * @param supplierEx the supplier to call
     * @param <T>        the result type
     * @return a promise completing with the supplier's result
     */
    public <T> Promise<T> asyncCall(@NotNull SupplierEx<T> supplierEx) {
        var threadId = Thread.currentThread().threadId();
        if (threadId == threadIdProtectedForSafe) {
            try {
                return Promise.of(supplierEx.get());
            } catch (Exception e) {
                return Promise.ofException(e);
            }
        }

        if (Reactor.getCurrentReactorOrNull() != null) {
            return Promise.ofFuture(slotWorkerEventloop.submit(AsyncComputation.of(supplierEx)));
        }

        SettablePromise<T> promise = new SettablePromise<>();
        slotWorkerEventloop.execute(() -> {
            try {
                promise.set(supplierEx.get());
            } catch (Exception e) {
                promise.setException(e);
            }
        });
        return promise;
    }

    /**
     * Schedules the given runnable to run on this slot's event loop after the given delay.
     * Hands off via {@link Eventloop#execute} when called from a foreign thread because
     * {@link Eventloop#delay} mutates an unsynchronized priority queue.
     *
     * @param millis   the delay in milliseconds
     * @param runnable the work to run
     */
    public void delayRun(int millis, @NotNull Runnable runnable) {
        var loop = slotWorkerEventloop;
        // for unit test
        if (loop == null) {
            return;
        }

        if (Reactor.getCurrentReactorOrNull() == loop) {
            loop.delay(millis, runnable);
            return;
        }

        loop.execute(() -> loop.delay(millis, runnable));
    }

    final ArrayList<HandlerWhenCvExpiredOrDeleted> handlersRegisteredList = new ArrayList<>();

    @Override
    public void handleWhenCvExpiredOrDeleted(@NotNull String key, @Nullable CompressedValue shortStringCv, @Nullable PersistValueMeta pvm) {
        if (bigKeyTopK != null) {
            bigKeyTopK.remove(key);
        }
        for (var handler : handlersRegisteredList) {
            handler.handleWhenCvExpiredOrDeleted(key, shortStringCv, pvm);
        }
    }

    private final short slot;
    private final String slotStr;
    private final short slotNumber;

    /**
     * Returns this slot's index.
     *
     * @return the slot index
     */
    public short slot() {
        return slot;
    }

    private final int chunkSegmentLength;

    final SnowFlake snowFlake;

    /**
     * Returns the snowflake ID generator used by this slot.
     *
     * @return the snowflake instance
     */
    public SnowFlake getSnowFlake() {
        return snowFlake;
    }

    private final File slotDir;

    /**
     * Returns the on-disk directory for this slot.
     *
     * @return the slot directory
     */
    public File getSlotDir() {
        return slotDir;
    }

    final BigStringFiles bigStringFiles;

    /**
     * Returns the big-string files manager for this slot.
     *
     * @return the big-string files manager
     */
    public BigStringFiles getBigStringFiles() {
        return bigStringFiles;
    }

    /**
     * Returns the directory holding this slot's big-string files.
     *
     * @return the big-string directory
     */
    public File getBigStringDir() {
        return bigStringFiles.bigStringDir;
    }

    private final Map<Integer, LRUMap<String, byte[]>> kvByWalGroupIndexLRU = new HashMap<>();

    @TestOnly
    void clearKvInLRU(int walGroupIndex) {
        var map = kvByWalGroupIndexLRU.get(walGroupIndex);
        if (map != null) {
            map.clear();
        }
    }

    /**
     * Returns the total number of cached entries across all WAL-group LRU caches.
     *
     * @return the total LRU entry count
     */
    public int kvByWalGroupIndexLRUCountTotal() {
        int n = 0;
        for (var lru : kvByWalGroupIndexLRU.values()) {
            n += lru.size();
        }
        return n;
    }

    /**
     * Returns the estimated in-memory size in bytes of all WAL-group LRU caches.
     *
     * @return the estimated in-memory size of the LRU caches
     */
    public long inMemorySizeOfLRU() {
        long size = 0;
        for (var lru : kvByWalGroupIndexLRU.values()) {
            size += RamUsageEstimator.sizeOfMap(lru);
        }
        return size;
    }

    @VisibleForTesting
    int lruClearedCount = 0;

    /**
     * Returns a random key from the given WAL group's LRU cache, or null if empty.
     *
     * @param walGroupIndex the WAL group index
     * @return a random key, or null if the cache is empty
     */
    public String randomKeyInLRU(int walGroupIndex) {
        var lru = kvByWalGroupIndexLRU.get(walGroupIndex);
        if (lru == null || lru.isEmpty()) {
            return null;
        }

        var random = new Random();
        var skipN = random.nextInt(lru.size());
        int count = 0;
        for (var key : lru.keySet()) {
            if (count == skipN) {
                return key;
            }
            count++;
        }
        return null;
    }

    int clearKvInTargetWalGroupIndexLRU(int walGroupIndex) {
        var lru = kvByWalGroupIndexLRU.get(walGroupIndex);
        if (lru == null) {
            return 0;
        }

        int n = lru.size();
        lru.clear();
        if (walGroupIndex == 0) {
            lruClearedCount++;
            if (lruClearedCount % 10 == 0) {
                log.info("KV LRU cleared for wal group index={}, I am alive, act normal", walGroupIndex);
            }
        }
        return n;
    }

    /**
     * Puts an encoded compressed value into the given WAL group's LRU cache. Test only.
     *
     * @param walGroupIndex the WAL group index
     * @param key           the key
     * @param cvEncoded     the encoded compressed value bytes
     */
    @TestOnly
    public void putKvInTargetWalGroupIndexLRU(int walGroupIndex, @NotNull String key, byte[] cvEncoded) {
        var lru = kvByWalGroupIndexLRU.get(walGroupIndex);
        if (lru == null) {
            return;
        }

        lru.put(key, cvEncoded);
    }

    @VisibleForTesting
    long kvLRUHitTotal = 0;
    @VisibleForTesting
    long kvLRUMissTotal = 0;
    @VisibleForTesting
    long kvLRUCvEncodedLengthTotal = 0;

    @VisibleForTesting
    long kvWalHitTotal = 0;
    @VisibleForTesting
    long kvWalCvEncodedLengthTotal = 0;

    private static final String DYN_CONFIG_FILE_NAME = "dyn-config.json";

    private final DynConfig dynConfig;

    /**
     * Returns the dynamic (runtime-updatable) configuration for this slot.
     *
     * @return the dynamic config
     */
    public DynConfig getDynConfig() {
        return dynConfig;
    }

    /**
     * Updates a single dynamic configuration key/value, persisting the change.
     *
     * @param key         the config key
     * @param valueString the new value as a string
     * @return true if the update succeeded
     * @throws IOException if the updated config cannot be persisted
     */
    public boolean updateDynConfig(@NotNull String key, @NotNull String valueString) throws IOException {
        if (key.equals("testKey")) {
            dynConfig.setTestKey(Integer.parseInt(valueString));
        } else {
            dynConfig.update(key, valueString);
        }
        return true;
    }

    /**
     * Returns whether this slot is in readonly mode (writes rejected).
     *
     * @return true if readonly
     */
    public boolean isReadonly() {
        return dynConfig.isReadonly();
    }

    /**
     * Sets the readonly flag and persists it.
     *
     * @param readonly the new readonly flag
     * @throws IOException if the flag cannot be persisted
     */
    public void setReadonly(boolean readonly) throws IOException {
        dynConfig.setReadonly(readonly);
    }

    /**
     * Returns whether this slot is allowed to serve reads.
     *
     * @return true if reads are allowed
     */
    public boolean isCanRead() {
        return dynConfig.isCanRead();
    }

    /**
     * Sets the can-read flag and persists it.
     *
     * @param canRead the new can-read flag
     * @throws IOException if the flag cannot be persisted
     */
    public void setCanRead(boolean canRead) throws IOException {
        dynConfig.setCanRead(canRead);
    }

    private final int walGroupNumber;

    /**
     * Gets the number of WAL groups in this slot.
     *
     * @return the WAL group count
     */
    public int getWalGroupNumber() {
        return walGroupNumber;
    }

    // index is group index
    private final Wal[] walArray;

    private long walWriteIndex;
    private long walShortValueWriteIndex;

    CompletableFuture<Boolean> walLazyReadFromFile() {
        var waitF = new CompletableFuture<Boolean>();
        // just run once
        new Thread(() -> {
            log.info("Start a single thread to read wal from file or load saved file when pure memory, slot={}", slot);
            try {
                for (var wal : walArray) {
                    wal.lazyReadFromFile();
                }

                waitF.complete(true);
            } catch (IOException e) {
                log.error("Wal lazy read from file or load saved file when pure memory error for slot=" + slot, e);
                waitF.completeExceptionally(e);
            } finally {
                log.info("End a single thread to read wal from file or load saved file when pure memory, slot={}", slot);
            }
        }).start();
        return waitF;
    }

    /**
     * Returns the WAL owning the given bucket index.
     *
     * @param bucketIndex the bucket index
     * @return the WAL for that bucket's group
     */
    public Wal getWalByBucketIndex(int bucketIndex) {
        var walGroupIndex = Wal.calcWalGroupIndex(bucketIndex);
        return walArray[walGroupIndex];
    }

    /**
     * Returns the WAL for the given WAL group index.
     *
     * @param walGroupIndex the WAL group index
     * @return the WAL for that group
     */
    public Wal getWalByGroupIndex(int walGroupIndex) {
        return walArray[walGroupIndex];
    }

    private final RandomAccessFile raf;
    private final RandomAccessFile rafShortValue;

    final KeyLoader keyLoader;

    /**
     * Returns the key loader for this slot.
     *
     * @return the key loader
     */
    public KeyLoader getKeyLoader() {
        return keyLoader;
    }

    /**
     * Returns the number of key buckets in this slot.
     *
     * @return the number of buckets per slot
     */
    public int getBucketsPerSlot() {
        return keyLoader != null ? keyLoader.bucketsPerSlot : ConfForSlot.global.confBucket.bucketsPerSlot;
    }

    /**
     * Returns the total number of keys currently buffered across all WALs.
     *
     * @return the total WAL key count
     */
    public long getWalKeyCount() {
        long r = 0;
        for (var wal : walArray) {
            r += wal.getKeyCount();
        }
        return r;
    }

    /**
     * Returns the total number of keys in this slot (persisted plus WAL-buffered).
     *
     * @return the total key count
     */
    public long getAllKeyCount() {
        // for unit test
        if (keyLoader == null) {
            return 0;
        }
        return keyLoader.getKeyCount() + getWalKeyCount();
    }

    Chunk chunk;

    /**
     * Returns the chunk segment store for this slot.
     *
     * @return the chunk
     */
    public Chunk getChunk() {
        return chunk;
    }

    MetaChunkSegmentFlagSeq metaChunkSegmentFlagSeq;

    /**
     * Returns the per-segment flag/sequence metadata store.
     *
     * @return the meta chunk segment flag seq
     */
    public MetaChunkSegmentFlagSeq getMetaChunkSegmentFlagSeq() {
        return metaChunkSegmentFlagSeq;
    }

    @VisibleForTesting
    MetaChunkSegmentIndex metaChunkSegmentIndex;

    /**
     * Returns the chunk segment index metadata store.
     *
     * @return the meta chunk segment index
     */
    public MetaChunkSegmentIndex getMetaChunkSegmentIndex() {
        return metaChunkSegmentIndex;
    }

    /**
     * Returns the current chunk write segment index. Visible for testing.
     *
     * @return the current write segment index
     */
    @TestOnly
    int getChunkWriteSegmentIndexInt() {
        return metaChunkSegmentIndex.get();
    }

    /**
     * Sets the chunk write segment index in metadata only.
     *
     * @param segmentIndex the new segment index
     */
    public void setMetaChunkSegmentIndexInt(int segmentIndex) {
        setMetaChunkSegmentIndexInt(segmentIndex, false);
    }

    /**
     * Sets the chunk write segment index, optionally also updating the chunk's write cursor.
     *
     * @param segmentIndex            the new segment index
     * @param updateChunkSegmentIndex whether to sync the chunk's in-memory write cursor
     */
    public void setMetaChunkSegmentIndexInt(int segmentIndex, boolean updateChunkSegmentIndex) {
        if (segmentIndex < 0 || segmentIndex > chunk.maxSegmentIndex) {
            throw new IllegalArgumentException("Segment index out of bound, s=" + slot + ", i=" + segmentIndex);
        }

        metaChunkSegmentIndex.set(segmentIndex);
        if (updateChunkSegmentIndex) {
            chunk.setSegmentIndex(segmentIndex);
        }
    }

    /**
     * Syncs the chunk's in-memory write cursor from the persisted segment index.
     */
    public void updateChunkSegmentIndexFromMeta() {
        chunk.setSegmentIndex(metaChunkSegmentIndex.get());
    }

    private Binlog binlog;

    /**
     * Returns the replication binlog for this slot.
     *
     * @return the binlog
     */
    public Binlog getBinlog() {
        return binlog;
    }

    /**
     * Sets the replication binlog. Test only.
     *
     * @param binlog the binlog to use
     */
    @TestOnly
    public void setBinlog(@NotNull Binlog binlog) {
        this.binlog = binlog;
    }

    /**
     * Appends a binlog content entry, if a binlog is present.
     *
     * @param content the content to append
     */
    public void appendBinlog(@NotNull BinlogContent content) {
        if (binlog != null) {
            try {
                binlog.append(content);
            } catch (IOException e) {
                throw new RuntimeException("Append binlog error, slot=" + slot, e);
            }
        }
    }

    private BigKeyTopK bigKeyTopK;

    /**
     * Returns the big-key top-k monitor for this slot.
     *
     * @return the big-key top-k monitor
     */
    public BigKeyTopK getBigKeyTopK() {
        return bigKeyTopK;
    }

    void initBigKeyTopK(int k) {
        if (bigKeyTopK == null || bigKeyTopK.getK() != k) {
            bigKeyTopK = new BigKeyTopK(k);
        }
    }

    /**
     * Records (or removes) a key in the big-key monitor based on its value length.
     *
     * @param key              the key
     * @param valueBytesLength the value length in bytes
     */
    public void monitorBigKeyByValueLength(String key, int valueBytesLength) {
        if (bigKeyTopK == null) {
            return;
        }
        if (valueBytesLength >= ConfForGlobal.bigKeyLengthCheckMinSize) {
            bigKeyTopK.add(key, valueBytesLength);
        } else {
            bigKeyTopK.remove(key);
        }
    }

    private final TaskChain taskChain = new TaskChain();

    /**
     * Returns the task chain that runs periodic maintenance tasks for this slot.
     *
     * @return the task chain
     */
    public TaskChain getTaskChain() {
        return taskChain;
    }

    /**
     * Runs one tick of periodic tasks, including the task chain and chunk-file truncation checks.
     *
     * @param loopCount the current loop count
     */
    public void doTask(long loopCount) {
        if (MultiWorkerServer.isStopping) {
            return;
        }

        taskChain.doTask(loopCount);

        var canTruncateFdIndex = metaChunkSegmentFlagSeq.canTruncateFdIndex;
        if (canTruncateFdIndex != -1) {
            truncateChunkFile(canTruncateFdIndex);
        }

        // delete expired big string files in wal, only when master role
        // execute once every 100ms
        if (!isAsSlave() && loopCount % 10 == 0) {
            var wal = walArray[Math.floorMod(loopCount, walArray.length)];
            // wal == null for unit test
            if (wal != null) {
                try {
                    var count = wal.intervalDeleteExpiredBigStringFiles();
                    if (count > 0 || wal.groupIndex == 0) {
                        log.debug("Wal interval delete expired big string files, slot={}, group index={}, refer big string files count={}",
                                slot, wal.groupIndex, count);
                    }
                } catch (Exception e) {
                    log.error("Wal interval delete expired big string files error, slot={}, group index={}",
                            slot, wal.groupIndex, e);
                }
            }
        }

        // execute once every 10ms
        try {
            intervalDeleteOverwriteBigStringFiles();
        } catch (Exception e) {
            log.error("Interval delete overwrite big string files error, slot={}", slot, e);
        }
    }

    @VisibleForTesting
    final LinkedList<BigStringFiles.IdWithKey> delayToDeleteBigStringFileIds = new LinkedList<>();

    CompletableFuture<Integer> initCheck() {
        var waitF = new CompletableFuture<Integer>();
        // just run once
        new Thread(() -> {
            log.info("Start a single thread to do init check, slot={}", slot);
            try {
                int n = 0;
                // delete big string files those are overwritten
                if (bigStringFiles.bigStringFilesCount > 0) {
                    for (int i : bigStringFiles.bucketIndexesWhenFirstServerStart) {
                        n += intervalDeleteOverwriteBigStringFiles(i);
                    }
                }
                log.info("Init check delete overwrite big string files count={}", n);
                // no use after init check
                bigStringFiles.bucketIndexesWhenFirstServerStart.clear();
                waitF.complete(n);
            } catch (Exception e) {
                log.error("Init check error for slot=" + slot, e);
                waitF.completeExceptionally(e);
            } finally {
                log.info("End slot do init check, slot={}", slot);
            }
        }).start();
        return waitF;
    }

    @VisibleForTesting
    int deleteOverwriteBigStringFilesLastBucketIndex = 0;

    @TestOnly
    boolean intervalDeleteOverwriteBigStringFilesForceThrowForTest = false;

    @TestOnly
    boolean resetAsSlaveForceThrowAfterFenceForTest = false;

    @TestOnly
    boolean commitPreparedAsMasterForceThrowForTest = false;

    /**
     * @param value true to inject a demotion failure immediately after fencing
     */
    @TestOnly
    public void setResetAsSlaveForceThrowAfterFenceForTest(boolean value) {
        resetAsSlaveForceThrowAfterFenceForTest = value;
    }

    /**
     * @param value true to inject a prepared-promotion commit failure
     */
    @TestOnly
    public void setCommitPreparedAsMasterForceThrowForTest(boolean value) {
        commitPreparedAsMasterForceThrowForTest = value;
    }

    void intervalDeleteOverwriteBigStringFiles() {
        // unit test
        if (keyLoader == null) {
            return;
        }
        if (intervalDeleteOverwriteBigStringFilesForceThrowForTest) {
            throw new RuntimeException("intervalDeleteOverwriteBigStringFiles forced throw for test");
        }

        intervalDeleteOverwriteBigStringFiles(deleteOverwriteBigStringFilesLastBucketIndex);
        deleteOverwriteBigStringFilesLastBucketIndex++;
        if (deleteOverwriteBigStringFilesLastBucketIndex >= keyLoader.bucketsPerSlot) {
            deleteOverwriteBigStringFilesLastBucketIndex = 0;
        }
    }

    int intervalDeleteOverwriteBigStringFiles(int targetBucketIndex) {
        if (!delayToDeleteBigStringFileIds.isEmpty()) {
            var oneId = delayToDeleteBigStringFileIds.removeFirst();
            var isDeleted = bigStringFiles.deleteBigStringFileIfExist(oneId.uuid(), oneId.bucketIndex(), oneId.keyHash());
            if (!isDeleted) {
                log.warn("Big string file delete returned false, will retry next tick, uuid={}, key={}, slot={}, bucket index={}",
                        oneId.uuid(), oneId.key(), slot, oneId.bucketIndex());
                delayToDeleteBigStringFileIds.addLast(oneId);
            }
        }

        int count = 0;

        var idList = bigStringFiles.getBigStringFileIdList(targetBucketIndex);
        for (var id : idList) {
            if (bigStringFiles.containsUuid(id.uuid())) {
                continue;
            }
            delayToDeleteBigStringFileIds.add(new BigStringFiles.IdWithKey(id.uuid(), targetBucketIndex, id.keyHash(), ""));
            count++;
        }

        if (count > 0 && targetBucketIndex % 16384 == 0) {
            log.info("Interval delete overwrite big string files, slot={}, bucket index={}, count={}", slot, targetBucketIndex, count);
        }

        return count;
    }

    void truncateChunkFile(int fdIndex) {
        // when do task interval unit test
        if (chunk == null) {
            return;
        }

        var fdLength = chunk.fdLengths[fdIndex];
        if (fdLength != 0L) {
            var fd = chunk.fdReadWriteArray[fdIndex];
            fd.truncate();
            chunk.fdLengths[fdIndex] = 0L;
        }
        metaChunkSegmentFlagSeq.canTruncateFdIndex = -1;
    }

    private void initTasks() {
        taskChain.add(new ITask() {
            private long loopCount = 0;

            @Override
            public String name() {
                return "repl pair slave ping";
            }

            @Override
            public void run() {
                // do log every 1000s
                if (loopCount % (100 * 1000) == 0) {
                    log.info("Task {} run, slot={}, loop count={}", name(), slot, loopCount);
                }

                handleReplPairSubTasks();

                checkHealthyAndWarn();
            }

            private void handleReplPairSubTasks() {
                boolean isAsMaster = false;
                for (var replPair : replPairs) {
                    if (replPair.isSendBye()) {
                        continue;
                    }

                    // update link-up sliding window
                    replPair.isLinkUp();

                    if (!replPair.isAsMaster()) {
                        // only slave needs to send ping
                        replPair.ping();

                        var toFetchBigStringId = replPair.doingFetchBigStringId();
                        if (toFetchBigStringId != null) {
                            var keyBytes = Wal.keyBytes(toFetchBigStringId.key());
                            var bytes = new byte[8 + 4 + keyBytes.length];
                            var buffer = ByteBuffer.wrap(bytes);
                            buffer.putLong(toFetchBigStringId.uuid());
                            buffer.putInt(keyBytes.length);
                            buffer.put(keyBytes);
                            replPair.write(ReplType.incremental_big_string, new RawBytesContent(bytes));
                            log.info("Repl do fetch incremental big string, to server={}, uuid={}, key={}, slot={}",
                                    replPair.getHostAndPort(), toFetchBigStringId.uuid(), toFetchBigStringId.key(), slot);
                        }
                    } else {
                        isAsMaster = true;
                    }
                }

                // add update seq binlog every 100ms
                if (isAsMaster && loopCount % 10 == 0) {
                    var xUpdateSeq = new XUpdateSeq(snowFlake.getLastNextId(), System.currentTimeMillis());
                    appendBinlog(xUpdateSeq);
                }

                if (!delayNeedCloseReplPairs.isEmpty()) {
                    var first = delayNeedCloseReplPairs.getFirst();
                    // delay replDelayCloseTimeoutSeconds so a failover-triggered resetAsMaster
                    // can still find and tear the pair down before the reaper removes it.
                    if (System.currentTimeMillis() - first.getPutToDelayListToRemoveTimeMillis()
                            > 1000L * ConfForGlobal.replDelayCloseTimeoutSeconds) {
                        var needCloseReplPair = delayNeedCloseReplPairs.pop();
                        needCloseReplPair.close();

                        var it = replPairs.iterator();
                        while (it.hasNext()) {
                            var replPair = it.next();
                            if (replPair == needCloseReplPair) {
                                it.remove();
                                log.warn("Remove repl pair after bye, to server={}, slot={}", replPair.getHostAndPort(), slot);
                                break;
                            }
                        }
                    }
                }
            }

            private void checkHealthyAndWarn() {
                // check every 10m
                if (loopCount % (100 * 600) != 0) {
                    return;
                }

                var warnings = collectHealthWarnings();
                if (warnings.isEmpty()) {
                    log.info("Slot health no warn, slot={}", slot);
                } else {
                    log.warn("Slot health warn, slot={}, {}", slot, String.join("; ", warnings));
                }
            }

            @Override
            public void setLoopCount(long loopCount) {
                this.loopCount = loopCount;
            }

            // do every 100 loop, 1s
            @Override
            public int executeOnceAfterLoopCount() {
                return 100;
            }
        });
    }

    @VisibleForTesting
    List<String> collectHealthWarnings() {
        var warnings = new ArrayList<String>(2);

        if (chunk != null && metaChunkSegmentFlagSeq != null) {
            var maxSegmentNumber = chunk.maxSegmentIndex + 1;
            var reusableSegmentCount = metaChunkSegmentFlagSeq.countReusableSegments();
            var usedSegmentCount = Math.max(0, maxSegmentNumber - reusableSegmentCount);
            var fillRate = usedSegmentCount / (double) maxSegmentNumber;
            if (fillRate >= HEALTH_WARN_CHUNK_SEGMENT_FILL_RATE) {
                warnings.add(String.format(Locale.ROOT,
                        "chunk_segment_fill_rate=%.6f, chunk_segment_used_count=%d, " +
                                "chunk_segment_reusable_count=%d, chunk_segment_max_count=%d, threshold=%.2f",
                        fillRate, usedSegmentCount, reusableSegmentCount, maxSegmentNumber,
                        HEALTH_WARN_CHUNK_SEGMENT_FILL_RATE));
            }
        }

        if (keyLoader != null) {
            var keyCountSkew = keyLoader.calcKeyCountSkew();
            if (keyCountSkew != null) {
                if (keyCountSkew.keyCountMax() >= HEALTH_WARN_KEY_BUCKET_KEY_COUNT_MAX) {
                    warnings.add(String.format(Locale.ROOT,
                            "key_bucket_key_count_max=%d, threshold=%d, key_bucket_bucket_count=%d, calc_cost_ms=%.6f",
                            keyCountSkew.keyCountMax(), HEALTH_WARN_KEY_BUCKET_KEY_COUNT_MAX,
                            keyCountSkew.bucketCount(), keyCountSkew.calcCostMs()));
                } else if (keyCountSkew.keyCountMax() >= HEALTH_WARN_KEY_BUCKET_SKEW_MIN_MAX_COUNT &&
                        keyCountSkew.skewRatioMaxToAvg() >= HEALTH_WARN_KEY_BUCKET_SKEW_RATIO) {
                    warnings.add(String.format(Locale.ROOT,
                            "key_bucket_skew_ratio_max_to_avg=%.6f, threshold=%.2f, " +
                                    "key_bucket_key_count_max=%d, key_bucket_key_count_avg=%.6f, calc_cost_ms=%.6f",
                            keyCountSkew.skewRatioMaxToAvg(), HEALTH_WARN_KEY_BUCKET_SKEW_RATIO,
                            keyCountSkew.keyCountMax(), keyCountSkew.keyCountAvg(), keyCountSkew.calcCostMs()));
                }
            }
        }

        return warnings;
    }

    void debugMode() {
        taskChain.add(new ITask() {
            private long loopCount = 0;

            @Override
            public String name() {
                return "debug";
            }

            @Override
            public void run() {
                // reduce log
                var localPersist = LocalPersist.getInstance();
                var firstOneSlot = localPersist.firstOneSlot();
                if (firstOneSlot != null && slot == firstOneSlot.slot) {
                    log.info("Debug task run, slot={}, loop count={}", slot, loopCount);
                }
            }

            @Override
            public void setLoopCount(long loopCount) {
                this.loopCount = loopCount;
            }

            // do every 1000 loop, 10s
            @Override
            public int executeOnceAfterLoopCount() {
                return 1000;
            }
        });
    }

    private void checkCurrentThreadId() {
        var threadId = Thread.currentThread().threadId();
        if (threadId != threadIdProtectedForSafe) {
            throw new IllegalStateException("Thread id not match, thread id=" + threadId + ", thread id protected for safe=" + threadIdProtectedForSafe);
        }
    }

    /**
     * Returns the absolute expiry timestamp for the key, checking WAL, LRU cache, and key loader in order.
     *
     * @param key         the key
     * @param bucketIndex the bucket index
     * @param keyHash     the key hash
     * @return the expiry timestamp in millis, or null if the key is absent or expired
     */
    public Long getExpireAt(String key, int bucketIndex, long keyHash) {
        checkCurrentThreadId();

        var walGroupIndex = Wal.calcWalGroupIndex(bucketIndex);
        var targetWal = walArray[walGroupIndex];
        var v = targetWal.getV(key);
        if (v != null) {
            kvWalHitTotal++;
            kvWalCvEncodedLengthTotal += v.cvEncoded().length;

            // write batch kv is the newest
            if (CompressedValue.isDeleted(v.cvEncoded())) {
                return null;
            }
            if (v.isExpired()) {
                return null;
            }

            return v.expireAt();
        }

        // from lru cache
        var lru = kvByWalGroupIndexLRU.get(walGroupIndex);
        var cvEncodedBytesFromLRU = lru.get(key);
        if (cvEncodedBytesFromLRU != null) {
            kvLRUHitTotal++;
            kvLRUCvEncodedLengthTotal += cvEncodedBytesFromLRU.length;

            var expireAt = CompressedValue.onlyReadExpireAt(cvEncodedBytesFromLRU);
            var isExpired = expireAt != CompressedValue.NO_EXPIRE && expireAt < System.currentTimeMillis();
            return isExpired ? null : expireAt;
        }

        kvLRUMissTotal++;
        return keyLoader.getExpireAt(bucketIndex, key, keyHash);
    }

    /**
     * Warms up the key-bucket read cache by reading all key buckets from file on a dedicated thread.
     *
     * @return a future completing with the number of key buckets read
     */
    public CompletableFuture<Integer> warmUp() {
        var waitF = new CompletableFuture<Integer>();
        // just run once
        new Thread(() -> {
            log.info("Start a single thread to read all key buckets from file for better cache hit, slot={}", slot);
            try {
                int n = keyLoader.warmUp();
                waitF.complete(n);
            } catch (Exception e) {
                log.error("Slot read all key buckets from file for better cache hit error for slot=" + slot, e);
                waitF.completeExceptionally(e);
            } finally {
                log.info("End slot read all key buckets from file for better cache hit, slot={}", slot);
            }
        }).start();
        return waitF;
    }

    /**
     * Gets the short type byte of a key without reading the whole value.
     *
     * @param key         the key
     * @param bucketIndex the bucket index
     * @param keyHash     the key hash
     * @return the short type byte, see {@link KeyLoader#transferToShortType(int)}, or -1 if the
     *         key does not exist
     */
    public byte getShortType(String key, int bucketIndex, long keyHash) {
        checkCurrentThreadId();

        var isExpiredFlagArray = new boolean[1];
        var cvEncodedFromWal = getFromWal(key, bucketIndex, isExpiredFlagArray);
        if (isExpiredFlagArray[0]) {
            return -1;
        }

        if (cvEncodedFromWal != null) {
            kvWalHitTotal++;
            kvWalCvEncodedLengthTotal += cvEncodedFromWal.length;

            // write batch kv is the newest
            if (CompressedValue.isDeleted(cvEncodedFromWal)) {
                return -1;
            }
            var spType = CompressedValue.onlyReadSpType(cvEncodedFromWal);
            return KeyLoader.transferToShortType(spType);
        }

        // from lru cache
        var walGroupIndex = Wal.calcWalGroupIndex(bucketIndex);
        var lru = kvByWalGroupIndexLRU.get(walGroupIndex);
        var cvEncodedBytesFromLRU = lru.get(key);
        if (cvEncodedBytesFromLRU != null) {
            kvLRUHitTotal++;
            kvLRUCvEncodedLengthTotal += cvEncodedBytesFromLRU.length;

            var spType = CompressedValue.onlyReadSpType(cvEncodedBytesFromLRU);
            return KeyLoader.transferToShortType(spType);
        }

        kvLRUMissTotal++;

        var valueBytesWithExpireAtAndSeq = keyLoader.getValueXByKey(bucketIndex, key, keyHash);
        if (valueBytesWithExpireAtAndSeq == null) {
            return -1;
        }
        var valueBytes = valueBytesWithExpireAtAndSeq.valueBytes();
        if (PersistValueMeta.isPvm(valueBytes)) {
            var pvm = PersistValueMeta.decode(valueBytes);
            return pvm.shortType;
        } else {
            // short string or number
            return KeyLoader.typeAsByteString;
        }
    }

    /**
     * Result of a get, holding either a Netty byte buffer of encoded compressed-value bytes
     * or a decoded in-memory compressed value (for short values).
     *
     * @param buf the encoded bytes buffer, or null
     * @param cv  the decoded compressed value, or null
     */
    public record BufOrCompressedValue(@Nullable ByteBuf buf, @Nullable CompressedValue cv) {
    }

    /**
     * Loads the value for the key, checking WAL, LRU cache, and persisted segments in order.
     *
     * @param key         the key
     * @param bucketIndex the bucket index
     * @param keyHash     the key hash
     * @return the value as a buffer or compressed value, or null if absent or expired
     */
    public BufOrCompressedValue get(String key, int bucketIndex, long keyHash) {
        checkCurrentThreadId();

        var isExpiredFlagArray = new boolean[1];
        var cvEncodedFromWal = getFromWal(key, bucketIndex, isExpiredFlagArray);
        if (cvEncodedFromWal != null) {
            kvWalHitTotal++;
            kvWalCvEncodedLengthTotal += cvEncodedFromWal.length;

            // write batch kv is the newest
            if (CompressedValue.isDeleted(cvEncodedFromWal)) {
                return null;
            }
            return new BufOrCompressedValue(Unpooled.wrappedBuffer(cvEncodedFromWal), null);
        }

        if (isExpiredFlagArray[0]) {
            return null;
        }

        // from lru cache
        var walGroupIndex = Wal.calcWalGroupIndex(bucketIndex);
        var lru = kvByWalGroupIndexLRU.get(walGroupIndex);
        var cvEncodedBytesFromLRU = lru.get(key);
        if (cvEncodedBytesFromLRU != null) {
            kvLRUHitTotal++;
            kvLRUCvEncodedLengthTotal += cvEncodedBytesFromLRU.length;

            return new BufOrCompressedValue(Unpooled.wrappedBuffer(cvEncodedBytesFromLRU), null);
        }

        kvLRUMissTotal++;

        var valueBytesWithExpireAtAndSeq = keyLoader.getValueXByKey(bucketIndex, key, keyHash);
        if (valueBytesWithExpireAtAndSeq == null) {
            return null;
        }

        var expireAt = valueBytesWithExpireAtAndSeq.expireAt();
        if (expireAt != CompressedValue.NO_EXPIRE && expireAt < System.currentTimeMillis()) {
            if (bigKeyTopK != null) {
                bigKeyTopK.remove(key);
            }
            return null;
        }

        var valueBytes = valueBytesWithExpireAtAndSeq.valueBytes();
        if (!PersistValueMeta.isPvm(valueBytes)) {
            // short value, just return, CompressedValue can decode
            lru.put(key, valueBytes);
            return new BufOrCompressedValue(Unpooled.wrappedBuffer(valueBytes), null);
        }

        var pvm = PersistValueMeta.decode(valueBytes);
        if (pvm.segmentIndex > chunk.getMaxSegmentIndex()) {
            throw new PersistValueMetaCorruptedException("segmentIndex exceeds max segment index: " + pvm.segmentIndex + ", max=" + chunk.getMaxSegmentIndex());
        }
        var segmentBytes = getSegmentBytesBySegmentIndex(pvm.segmentIndex);
        if (segmentBytes == null) {
            throw new IllegalStateException("Load persisted segment bytes error, pvm=" + pvm);
        }

        if (SegmentBatch2.isSegmentBytesTight(segmentBytes, 0)) {
            segmentBytes = SegmentBatch.decompressSegmentBytesFromOneSubBlock(slot, segmentBytes, pvm, chunk);
        }
        var nettyBuf = Unpooled.wrappedBuffer(segmentBytes);
//        SegmentBatch2.iterateFromSegmentBytes(segmentBytes, new SegmentBatch2.ForDebugCvCallback());

//        // crc check
//        var segmentSeq = buf.readLong();
//        var cvCount = buf.readInt();
//        var segmentMaskedValue = buf.readInt();
//        buf.skipBytes(SEGMENT_HEADER_LENGTH);

        nettyBuf.readerIndex(pvm.segmentOffset);

        // skip key header or check key
        var keyLength = nettyBuf.readShort();
        if (keyLength > CompressedValue.KEY_MAX_LENGTH || keyLength <= 0) {
            throw new IllegalStateException("Key length error, key length=" + keyLength);
        }

        var keyBytesRead = new byte[keyLength];
        nettyBuf.readBytes(keyBytesRead);

        var keyBytes = Wal.keyBytes(key);
        if (!Arrays.equals(keyBytesRead, keyBytes)) {
            throw new IllegalStateException("Key not match, key=" + key + ", key persisted=" + Wal.keyString(keyBytesRead));
        }

        // set to lru cache, just target bytes
        var cv = CompressedValue.decode(nettyBuf, keyBytes, keyHash);
        lru.put(key, cv.encode());

        return new BufOrCompressedValue(null, cv);
    }

    /**
     * Decodes a {@link CompressedValue} from raw {@link KeyBucket} value bytes, resolving
     * {@link PersistValueMeta} pointers against this slot's {@link Chunk} when needed.
     *
     * @param key        the key string
     * @param keyHash    the 64-bit key hash
     * @param valueBytes the raw value bytes stored in the key bucket
     * @return the decoded {@link CompressedValue}, or {@code null} if the referenced segment is unavailable
     */
    public @Nullable CompressedValue readCompressedValueFromBucketValue(@NotNull String key, long keyHash, @NotNull byte[] valueBytes) {
        checkCurrentThreadId();

        var keyBytes = Wal.keyBytes(key);
        if (!PersistValueMeta.isPvm(valueBytes)) {
            return CompressedValue.decode(valueBytes, keyBytes, keyHash);
        }

        var pvm = PersistValueMeta.decode(valueBytes);
        if (chunk == null || pvm.segmentIndex < 0 || pvm.segmentIndex > chunk.getMaxSegmentIndex()) {
            log.warn("Skip bucket entry with invalid segment index: slot={}, key={}, pvm={}", slot, key, pvm);
            return null;
        }
        var segmentBytes = chunk.readOneSegment(pvm.segmentIndex, false);
        if (segmentBytes == null) {
            log.warn("Skip bucket entry with missing segment bytes: slot={}, key={}, pvm={}", slot, key, pvm);
            return null;
        }

        if (SegmentBatch2.isSegmentBytesTight(segmentBytes, 0)) {
            segmentBytes = SegmentBatch.decompressSegmentBytesFromOneSubBlock(slot, segmentBytes, pvm, chunk);
        }
        if (pvm.segmentOffset < 0 || pvm.segmentOffset + Short.BYTES > segmentBytes.length) {
            log.warn("Skip bucket entry with out-of-bounds segment offset: slot={}, key={}, offset={}, segmentLen={}",
                    slot, key, pvm.segmentOffset, segmentBytes.length);
            return null;
        }
        var nettyBuf = Unpooled.wrappedBuffer(segmentBytes);
        nettyBuf.readerIndex(pvm.segmentOffset);

        var keyLength = nettyBuf.readShort();
        if (keyLength > CompressedValue.KEY_MAX_LENGTH || keyLength <= 0 || nettyBuf.readableBytes() < keyLength) {
            log.warn("Skip bucket entry with invalid persisted key length: slot={}, key={}, keyLength={}",
                    slot, key, keyLength);
            return null;
        }

        var keyBytesRead = new byte[keyLength];
        nettyBuf.readBytes(keyBytesRead);
        if (!Arrays.equals(keyBytesRead, keyBytes)) {
            log.warn("Skip bucket entry with mismatched persisted key: slot={}, key={}, persistedKey={}",
                    slot, key, Wal.keyString(keyBytesRead));
            return null;
        }

        return CompressedValue.decode(nettyBuf, keyBytes, keyHash);
    }

    /**
     * Returns whether a persisted entry for {@code key} currently exists in this slot's key buckets.
     *
     * @param bucketIndex the bucket index
     * @param key         the key string
     * @param keyHash     the 64-bit key hash
     * @return {@code true} if an entry exists in {@link KeyLoader} for this key
     */
    public boolean hasKeyInKeyBuckets(int bucketIndex, @NotNull String key, long keyHash) {
        checkCurrentThreadId();
        return keyLoader != null && keyLoader.getExpireAtAndSeqByKey(bucketIndex, key, keyHash) != null;
    }

    byte[] getOnlyKeyBytesFromSegment(PersistValueMeta pvm) {
        var segmentBytes = getSegmentBytesBySegmentIndex(pvm.segmentIndex);
        if (segmentBytes == null) {
            return null;
        }

        byte[] rawSegmentBytes;
        if (SegmentBatch2.isSegmentBytesTight(segmentBytes, 0)) {
            rawSegmentBytes = SegmentBatch.decompressSegmentBytesFromOneSubBlock(slot, segmentBytes, pvm, chunk);
        } else {
            rawSegmentBytes = segmentBytes;
        }

        var nettyBuf = Unpooled.wrappedBuffer(rawSegmentBytes);
        nettyBuf.readerIndex(pvm.segmentOffset);

        // skip key header or check key
        var keyLength = nettyBuf.readShort();
        if (keyLength > CompressedValue.KEY_MAX_LENGTH || keyLength <= 0) {
            throw new IllegalStateException("Key length error, key length=" + keyLength);
        }

        var keyBytes = new byte[keyLength];
        nettyBuf.readBytes(keyBytes);
        return keyBytes;
    }

    byte[] getFromWal(@NotNull String key, int bucketIndex, boolean[] isExpiredFlagArray) {
        checkCurrentThreadId();

        var walGroupIndex = Wal.calcWalGroupIndex(bucketIndex);
        var targetWal = walArray[walGroupIndex];
        var v = targetWal.getV(key);
        if (v == null) {
            return null;
        }
        if (v.isExpired()) {
            if (bigKeyTopK != null) {
                bigKeyTopK.remove(key);
            }
            isExpiredFlagArray[0] = true;
            return null;
        }
        return v.cvEncoded();
    }

    private byte[] getSegmentBytesBySegmentIndex(int segmentIndex) {
        return chunk.readOneSegment(segmentIndex);
    }

    /**
     * Returns whether the key exists and is not expired or deleted.
     *
     * @param key         the key
     * @param bucketIndex the bucket index
     * @param keyHash     the key hash
     * @return true if the key exists
     */
    public boolean exists(@NotNull String key, int bucketIndex, long keyHash) {
        checkCurrentThreadId();

        var isExpiredFlagArray = new boolean[1];
        var cvEncodedFromWal = getFromWal(key, bucketIndex, isExpiredFlagArray);
        if (cvEncodedFromWal != null) {
            // write batch kv is the newest
            // note: isDeleted true branch is dead code for current delete path (EXPIRE_NOW=-1 always expires first),
            // but isDeleted() IS executed for every normal WAL entry (JaCoCo confirms). see bug_17 doc.
            return !CompressedValue.isDeleted(cvEncodedFromWal);
        }

        if (isExpiredFlagArray[0]) {
            return false;
        }

        var expireAtAndSeq = keyLoader.getExpireAtAndSeqByKey(bucketIndex, key, keyHash);
        if (expireAtAndSeq == null) {
            if (bigKeyTopK != null) {
                bigKeyTopK.remove(key);
            }
            return false;
        }
        return !expireAtAndSeq.isExpired();
    }

    /**
     * Removes the key if it exists, appending a delete to the WAL and binlog.
     *
     * @param key         the key
     * @param bucketIndex the bucket index
     * @param keyHash     the key hash
     * @return true if the key existed and was removed
     */
    public boolean remove(@NotNull String key, int bucketIndex, long keyHash) {
        checkCurrentThreadId();

        if (exists(key, bucketIndex, keyHash)) {
            removeDelay(key, bucketIndex, keyHash);
            return true;
        } else {
            return false;
        }
    }

    /**
     * Unconditionally appends a delayed delete for the key to the WAL and binlog.
     *
     * @param key         the key
     * @param bucketIndex the bucket index
     * @param keyHash     the key hash
     */
    public void removeDelay(@NotNull String key, int bucketIndex, long keyHash) {
        checkCurrentThreadId();

        if (bigKeyTopK != null) {
            bigKeyTopK.remove(key);
        }

        var walGroupIndex = Wal.calcWalGroupIndex(bucketIndex);
        var targetWal = walArray[walGroupIndex];

        var overwrittenBigStringUuid = getCurrentBigStringUuid(targetWal, key, bucketIndex, keyHash);

        var putResult = targetWal.removeDelay(key, bucketIndex, keyHash, lastPersistTimeMs);

        boolean isBinlogAppended = false;
        if (putResult.needPersist()) {
            if (putResult.needPutV() == null) {
                var xWalV = new XWalV(putResult.v(), putResult.isValueShort());
                appendBinlog(xWalV);
                isBinlogAppended = true;
            }

            doPersist(walGroupIndex, key, putResult);
        }

        if (overwrittenBigStringUuid != null) {
            var currentBigStringUuid = bigStringFiles.getBigStringUuid(key);
            if (!overwrittenBigStringUuid.equals(currentBigStringUuid)) {
                delayToDeleteBigStringFileIds.add(new BigStringFiles.IdWithKey(overwrittenBigStringUuid, bucketIndex, keyHash, key));
            }
        }

        if (!isBinlogAppended) {
            var xWalV = new XWalV(putResult.v(), putResult.isValueShort());
            appendBinlog(xWalV);
        }
    }

    /**
     * Appends a delayed delete tombstone at the exact given sequence number only when no existing
     * value in WAL or key buckets has an equal or larger sequence number.
     *
     * @param key            the key to remove
     * @param bucketIndex    the bucket index
     * @param keyHash        the 64-bit key hash
     * @param seq            the tombstone sequence number
     * @param ignoreReadonly whether to bypass the readonly check
     * @return {@code true} if the tombstone was written, {@code false} if an equal or newer entry already exists
     */
    public boolean removeIfSeqBigger(@NotNull String key, int bucketIndex, long keyHash, long seq, boolean ignoreReadonly) {
        checkCurrentThreadId();

        if (isReadonly() && !ignoreReadonly) {
            throw new ReadonlyException();
        }

        var walGroupIndex = Wal.calcWalGroupIndex(bucketIndex);
        var targetWal = walArray[walGroupIndex];
        var walV = targetWal.getV(key);
        if (walV != null && walV.seq() >= seq) {
            return false;
        }

        if (keyLoader != null) {
            var expireAtAndSeq = keyLoader.getExpireAtAndSeqByKey(bucketIndex, key, keyHash);
            if (expireAtAndSeq != null && expireAtAndSeq.seq() >= seq) {
                return false;
            }
        }

        if (bigKeyTopK != null) {
            bigKeyTopK.remove(key);
        }

        var overwrittenBigStringUuid = getCurrentBigStringUuid(targetWal, key, bucketIndex, keyHash);

        byte[] encoded = {CompressedValue.SP_FLAG_DELETE_TMP};
        var v = new Wal.V(seq, bucketIndex, keyHash, CompressedValue.EXPIRE_NOW,
                CompressedValue.NULL_DICT_SEQ, key, encoded, false);
        var putResult = targetWal.put(true, key, v, lastPersistTimeMs);

        boolean isBinlogAppended = false;
        if (putResult.needPersist()) {
            if (putResult.needPutV() == null) {
                appendBinlog(new XWalV(putResult.v(), putResult.isValueShort()));
                isBinlogAppended = true;
            }
            doPersist(walGroupIndex, key, putResult);
        }

        if (overwrittenBigStringUuid != null) {
            var currentBigStringUuid = bigStringFiles.getBigStringUuid(key);
            if (!overwrittenBigStringUuid.equals(currentBigStringUuid)) {
                delayToDeleteBigStringFileIds.add(new BigStringFiles.IdWithKey(overwrittenBigStringUuid, bucketIndex, keyHash, key));
            }
        }

        if (!isBinlogAppended) {
            appendBinlog(new XWalV(putResult.v(), putResult.isValueShort()));
        }
        return true;
    }

    volatile long threadIdProtectedForSafe = -1;

    /**
     * Binds this slot's thread ownership guard to the given thread ID. Test only.
     *
     * @param threadId the owning thread ID
     */
    @TestOnly
    public void setSlotWorkerThreadId(long threadId) {
        this.threadIdProtectedForSafe = threadId;
    }

    @VisibleForTesting
    long ttlTotalInSecond = 0;
    @VisibleForTesting
    long putCountTotal = 0;

    /**
     * Returns the average TTL in seconds across all puts recorded so far.
     *
     * @return the average TTL in seconds, or 0 if no puts
     */
    public double getAvgTtlInSecond() {
        if (putCountTotal == 0) {
            return 0;
        }

        return (double) ttlTotalInSecond / putCountTotal;
    }

    /**
     * Puts a compressed value, rejecting writes when readonly.
     *
     * @param key         the key
     * @param bucketIndex the bucket index
     * @param cv          the compressed value
     */
    public void put(@NotNull String key, int bucketIndex, @NotNull CompressedValue cv) {
        put(key, bucketIndex, cv, false, false);
    }

    /**
     * Puts a compressed value, optionally bypassing the readonly check.
     *
     * @param key            the key
     * @param bucketIndex    the bucket index
     * @param cv             the compressed value
     * @param ignoreReadonly whether to bypass the readonly check
     */
    public void put(@NotNull String key, int bucketIndex, @NotNull CompressedValue cv, boolean ignoreReadonly) {
        put(key, bucketIndex, cv, false, ignoreReadonly);
    }

    /**
     * Puts the compressed value only when no current value has an equal or larger sequence.
     *
     * @param key            the key
     * @param bucketIndex    the bucket index
     * @param cv             the compressed value
     * @param ignoreReadonly whether to bypass the readonly check
     * @return true when the value was written, false when an equal or newer value already exists
     */
    public boolean putIfSeqBigger(@NotNull String key, int bucketIndex, @NotNull CompressedValue cv, boolean ignoreReadonly) {
        return putIfSeqBigger(key, bucketIndex, cv, ignoreReadonly, true);
    }

    /**
     * Puts the compressed value only when no current value has an equal or larger sequence,
     * optionally suppressing binlog append (e.g. when a dual-role migration target defers
     * relaying {@link XBigStrings} until the backing big-string file is written).
     *
     * @param key            the key
     * @param bucketIndex    the bucket index
     * @param cv             the compressed value
     * @param ignoreReadonly whether to bypass the readonly check
     * @param appendToBinlog whether to append the put to this slot's binlog
     * @return true when the value was written, false when an equal or newer value already exists
     */
    public boolean putIfSeqBigger(@NotNull String key, int bucketIndex, @NotNull CompressedValue cv,
                                  boolean ignoreReadonly, boolean appendToBinlog) {
        checkCurrentThreadId();

        if (isReadonly() && !ignoreReadonly) {
            throw new ReadonlyException();
        }

        var walGroupIndex = Wal.calcWalGroupIndex(bucketIndex);
        var targetWal = walArray[walGroupIndex];
        var walV = targetWal.getV(key);
        if (walV != null && walV.seq() >= cv.getSeq()) {
            return false;
        }

        var expireAtAndSeq = keyLoader.getExpireAtAndSeqByKey(bucketIndex, key, cv.getKeyHash());
        if (expireAtAndSeq != null && expireAtAndSeq.seq() >= cv.getSeq()) {
            return false;
        }

        put(key, bucketIndex, cv, false, ignoreReadonly, appendToBinlog);
        return true;
    }

    /**
     * Puts a compressed value, marking it as merge-originated and optionally bypassing readonly.
     *
     * @param key            the key
     * @param bucketIndex    the bucket index
     * @param cv             the compressed value
     * @param isFromMerge    whether this put originates from a background merge
     * @param ignoreReadonly whether to bypass the readonly check
     */
    public void put(@NotNull String key, int bucketIndex, @NotNull CompressedValue cv, boolean isFromMerge, boolean ignoreReadonly) {
        put(key, bucketIndex, cv, isFromMerge, ignoreReadonly, true);
    }

    private void put(@NotNull String key, int bucketIndex, @NotNull CompressedValue cv,
                     boolean isFromMerge, boolean ignoreReadonly, boolean appendToBinlog) {
        checkCurrentThreadId();

        // before put check for better performance, todo
        if (isReadonly() && !ignoreReadonly) {
            throw new ReadonlyException();
        }

        putCountTotal++;
        if (!cv.noExpire()) {
            ttlTotalInSecond += (cv.getExpireAt() - System.currentTimeMillis()) / 1000;
        }

        var walGroupIndex = Wal.calcWalGroupIndex(bucketIndex);
        var targetWal = walArray[walGroupIndex];
        Long overwrittenBigStringUuid = null;

        var isValueShort = cv.isShortString();
        Wal.V v;
        XBigStrings xBigStrings = null;
        // is use faster kv style, save short string in key buckets, not short string save key and value in record log
        if (isValueShort) {
            byte[] cvEncoded;
            if (cv.isTypeNumber()) {
                cvEncoded = cv.encodeAsNumber();
            } else if (cv.isBigString()) {
                overwrittenBigStringUuid = getCurrentBigStringUuid(targetWal, key, bucketIndex, cv.getKeyHash());
                cvEncoded = cv.encode();
            } else {
                cvEncoded = cv.encodeAsShortString();
            }

            v = new Wal.V(cv.getSeq(), bucketIndex, cv.getKeyHash(), cv.getExpireAt(), cv.getDictSeqOrSpType(),
                    key, cvEncoded, isFromMerge);

            // for metrics update
            if (walShortValueWriteIndex < targetWal.fileToWriteIndex) {
                walShortValueWriteIndex = targetWal.fileToWriteIndex;
            }
        } else {
            var cvEncodedLength = cv.encodedLength();
            var persistLength = Wal.V.persistLength(Wal.keyBytes(key).length, cvEncodedLength);
            boolean isPersistLengthOverSegmentLength = persistLength + SEGMENT_HEADER_LENGTH > chunkSegmentLength;

            // for big string, use single file
            // NOT A BUG: "kerry-test-big-string-" is a deliberate test-prefix gate kept in production intentionally.
            if (isPersistLengthOverSegmentLength || key.contains("kerry-test-big-string-")) {
                overwrittenBigStringUuid = getCurrentBigStringUuid(targetWal, key, bucketIndex, cv.getKeyHash());
                var bigStringUuid = snowFlake.nextId();
                var bytes = cv.getCompressedData();
                var isWriteOk = bigStringFiles.writeBigStringBytes(bigStringUuid, bucketIndex, cv.getKeyHash(), bytes);
                if (!isWriteOk) {
                    throw new RuntimeException("Write big string file error, uuid=" + bigStringUuid + ", key=" + key);
                }

                var cvAsBigString = new CompressedValue();
                cvAsBigString.setSeq(cv.getSeq());
                cvAsBigString.setKeyHash(cv.getKeyHash());
                cvAsBigString.setExpireAt(cv.getExpireAt());
                cvAsBigString.setDictSeqOrSpType(CompressedValue.SP_TYPE_BIG_STRING);
                cvAsBigString.setCompressedDataAsBigString(bigStringUuid, cv.getDictSeqOrSpType());

                var cvBigStringEncoded = cvAsBigString.encode();
                xBigStrings = new XBigStrings(bigStringUuid, bucketIndex, cv.getKeyHash(), key, cvBigStringEncoded);

                v = new Wal.V(cv.getSeq(), bucketIndex, cv.getKeyHash(), cv.getExpireAt(), CompressedValue.SP_TYPE_BIG_STRING,
                        key, cvBigStringEncoded, isFromMerge);

                isValueShort = true;

                // for metrics update
                if (walShortValueWriteIndex < targetWal.fileToWriteIndex) {
                    walShortValueWriteIndex = targetWal.fileToWriteIndex;
                }
            } else {
                overwrittenBigStringUuid = getCurrentBigStringUuid(targetWal, key, bucketIndex, cv.getKeyHash());
                var cvEncoded = cv.encode();
                v = new Wal.V(cv.getSeq(), bucketIndex, cv.getKeyHash(), cv.getExpireAt(), cv.getDictSeqOrSpType(),
                        key, cvEncoded, isFromMerge);

                // for metrics update
                if (walWriteIndex < targetWal.fileToWriteIndex) {
                    walWriteIndex = targetWal.fileToWriteIndex;
                }
            }
        }

        var putResult = targetWal.put(isValueShort, key, v, lastPersistTimeMs);

        boolean isBinlogAppended = !appendToBinlog;
        if (putResult.needPersist()) {
            if (putResult.needPutV() == null && !isBinlogAppended) {
                if (xBigStrings != null) {
                    appendBinlog(xBigStrings);
                }
                var xWalV = new XWalV(putResult.v(), isValueShort);
                appendBinlog(xWalV);
                isBinlogAppended = true;
            }

            try {
                doPersist(walGroupIndex, key, putResult);
            } catch (RuntimeException e) {
                if (xBigStrings != null && putResult.needPutV() != null) {
                    delayToDeleteBigStringFileIds.add(new BigStringFiles.IdWithKey(
                            xBigStrings.getUuid(), bucketIndex, cv.getKeyHash(), key));
                    isBinlogAppended = true;
                }
                throw e;
            }
        }

        if (overwrittenBigStringUuid != null) {
            var currentBigStringUuid = bigStringFiles.getBigStringUuid(key);
            if (!overwrittenBigStringUuid.equals(currentBigStringUuid)) {
                delayToDeleteBigStringFileIds.add(new BigStringFiles.IdWithKey(overwrittenBigStringUuid, bucketIndex, cv.getKeyHash(), key));
            }
        }

        // Warning: this trailing binlog append is outside the doPersist try/catch above.
        // On the needPutV != null path (WAL buffer full), if appendBinlog throws here,
        // the put already succeeded (data is durable in WAL + chunk) but the exception
        // propagates to the caller — the client sees a false error and the binlog is
        // missing this entry, causing a replication gap until full resync.
        if (!isBinlogAppended) {
            if (xBigStrings != null) {
                appendBinlog(xBigStrings);
            }
            var xWalV = new XWalV(putResult.v(), isValueShort);
            appendBinlog(xWalV);
        }
    }

    private Long getCurrentBigStringUuid(@NotNull Wal targetWal, @NotNull String key, int bucketIndex, long keyHash) {
        var walV = targetWal.getV(key);
        if (walV != null) {
            if (walV.isRemove() || walV.isExpired()) {
                return null;
            }
            return getBigStringUuidIfStored(walV.cvEncoded());
        }

        return bigStringFiles.getBigStringUuid(key);
    }

    private Long getBigStringUuidIfStored(byte[] valueBytes) {
        if (valueBytes.length < 28 || PersistValueMeta.isPvm(valueBytes)) {
            return null;
        }
        if (CompressedValue.onlyReadSpType(valueBytes) != CompressedValue.SP_TYPE_BIG_STRING) {
            return null;
        }
        return CompressedValue.getBigStringMetaUuid(valueBytes);
    }

    private long lastPersistTimeMs = 0L;

    @TestOnly
    boolean doPersistForceThrowForTest = false;

    /**
     * Persists a single WAL put result to the chunk segments and clears the WAL buffer,
     * handling overflow entries that did not fit in the previous batch.
     *
     * @param walGroupIndex the WAL group index
     * @param key           the key being persisted
     * @param putResult     the put result to persist
     */
    public void doPersist(int walGroupIndex, @NotNull String key, @NotNull Wal.PutResult putResult) {
        if (doPersistForceThrowForTest) {
            throw new RuntimeException("doPersist forced throw for test");
        }
        var targetWal = walArray[walGroupIndex];
        putValueToWal(putResult.isValueShort(), targetWal);
        lastPersistTimeMs = System.currentTimeMillis();

        if (putResult.isValueShort()) {
            targetWal.clearShortValues();
        } else {
            targetWal.clearValues();
        }

        var needPutV = putResult.needPutV();
        if (needPutV != null) {
            var putResultAfterPersist = targetWal.put(putResult.isValueShort(), key, needPutV, lastPersistTimeMs);
            // only one Wal.V encode length should less than one wal group file buffer size
            assert !putResultAfterPersist.needPersist();
        }
    }

    /**
     * Toggles bulk-load mode across all WALs, deferring persistence for higher ingest throughput.
     *
     * @param bulkLoad whether bulk-load mode is on
     */
    public void setBulkLoad(boolean bulkLoad) {
        for (var wal : walArray) {
            wal.bulkLoad = bulkLoad;
        }
    }

    /**
     * Resets WAL write positions after a bulk load completes.
     */
    public void resetWritePositionAfterBulkLoad() {
        for (var wal : walArray) {
            wal.resetWritePositionAfterBulkLoad();
        }
    }

    /**
     * Flushes the slot: clears all WALs, LRU caches, chunk segments, big-string files,
     * key loader, and binlog, returning the slot to an empty state and appending an XFlush.
     */
    @SlaveNeedReplay
    @SlaveReplay
    public void flush() {
        checkCurrentThreadId();

        log.warn("One slot flush, s={}", slot);

        for (var wal : walArray) {
            wal.clear(false);
        }

        for (var lru : kvByWalGroupIndexLRU.values()) {
            lru.clear();
        }

        // truncate all wal raf file
        if (raf != null) {
            try {
                raf.setLength(0);
                walWriteIndex = 0L;
            } catch (IOException e) {
                throw new RuntimeException("Flush wal raf error", e);
            }
        }

        if (this.rafShortValue != null) {
            try {
                rafShortValue.setLength(0);
                walShortValueWriteIndex = 0L;
            } catch (IOException e) {
                throw new RuntimeException("Flush wal short value raf error", e);
            }
        }

        for (var wal : walArray) {
            wal.resetWritePositionsOnly(false);
            wal.resetWritePositionsOnly(true);
        }

        if (this.metaChunkSegmentFlagSeq != null) {
            this.metaChunkSegmentFlagSeq.clear();
        }
        if (this.metaChunkSegmentIndex != null) {
            this.metaChunkSegmentIndex.clear();
        }

        if (this.chunk != null) {
            this.chunk.resetAsFlush();
            this.chunk.truncateAll();
        }

        if (this.bigStringFiles != null) {
            this.bigStringFiles.deleteAllBigStringFiles();
        }
        var slavePair = getOnlyOneReplPairAsSlave();
        if (slavePair != null) {
            slavePair.clearAllExistsBigStringSentIds();
        }

        if (this.keyLoader != null) {
            try {
                this.keyLoader.flush();
            } catch (Exception e) {
                throw new RuntimeException("Flush key loader error", e);
            }
        }

        if (this.binlog != null) {
            this.binlog.truncateAll();
        }

        if (bigKeyTopK != null) {
            bigKeyTopK = new BigKeyTopK(bigKeyTopK.getK());
        }

        var xFlush = new XFlush();
        appendBinlog(xFlush);
    }

    /**
     * Initializes file descriptors for the key loader and chunk store, and registers maintenance tasks.
     *
     * @throws IOException if opening backing files fails
     */
    public void initFds() throws IOException {
        this.keyLoader.initFds();

        // do every 10ms
        // for truncate file to save ssd space
        taskChain.add(metaChunkSegmentFlagSeq);
        // for delete expired big string files
        taskChain.add(keyLoader);

        // chunk
        initChunk();
    }

    private void initChunk() throws IOException {
        this.chunk = new Chunk(slot, slotDir, this);
        chunk.initFds();

        updateChunkSegmentIndexFromMeta();
    }

    /**
     * Returns whether any segment in the given range holds live data.
     *
     * @param beginSegmentIndex the first segment index
     * @param segmentCount      the number of segments to check
     * @return true if at least one segment in the range is non-reusable
     */
    public boolean hasData(int beginSegmentIndex, int segmentCount) {
        final boolean[] hasDataArray = {false};
        metaChunkSegmentFlagSeq.iterateRange(beginSegmentIndex, segmentCount, (segmentIndex, flagByte, seq, walGroupIndex) -> {
            if (hasDataArray[0]) {
                return false;
            }

            if (!Chunk.isSegmentReusable(flagByte)) {
                hasDataArray[0] = true;
                return false;
            }

            return true;
        });
        return hasDataArray[0];
    }

    byte[] readForMerge(int beginSegmentIndex, int segmentCount) {
        checkCurrentThreadId();

        if (!hasData(beginSegmentIndex, segmentCount)) {
            return null;
        }

        return chunk.readForMerge(beginSegmentIndex, segmentCount);
    }

    /**
     * Reads raw segment bytes for replication, only if the range has data.
     *
     * @param beginSegmentIndex the first segment index
     * @return the raw segment bytes, or null if the range has no data
     */
    public byte[] readForRepl(int beginSegmentIndex) {
        checkCurrentThreadId();

        if (!hasData(beginSegmentIndex, ConfForSlot.global.confChunk.onceReadSegmentCountWhenRepl)) {
            return null;
        }

        return chunk.readForRepl(beginSegmentIndex);
    }

    @Override
    public void cleanUp() {
        checkCurrentThreadId();

        // close wal raf
        if (raf != null) {
            try {
                raf.close();
                System.out.println("Close wal raf success, slot=" + slot);
            } catch (IOException e) {
                System.err.println("Close wal raf error, slot=" + slot);
            }
        }

        if (rafShortValue != null) {
            try {
                rafShortValue.close();
                System.out.println("Close wal short value raf success, slot=" + slot);
            } catch (IOException e) {
                System.err.println("Close wal short raf error, slot=" + slot);
            }
        }

        if (metaChunkSegmentFlagSeq != null) {
            metaChunkSegmentFlagSeq.cleanUp();
        }

        if (metaChunkSegmentIndex != null) {
            metaChunkSegmentIndex.cleanUp();
        }

        if (chunk != null) {
            chunk.cleanUp();
        }

        // big string files, need not close, it read write a single file each time

        if (keyLoader != null) {
            keyLoader.cleanUp();
        }

        if (binlog != null) {
            binlog.cleanUp();
        }

        for (var replPair : replPairs) {
            replPair.bye();
            // no reactor anymore
//            replPair.close();
        }
    }

    @VisibleForTesting
    record BeforePersistWalExtFromMerge(@NotNull ArrayList<Integer> segmentIndexList,
                                        @NotNull ArrayList<SegmentBatch2.CvWithKeyAndSegmentOffset> cvList,
                                        @NotNull ArrayList<Integer> updatedFlagPersistedSegmentIndexList,
                                        int markerIdx) {
        boolean isEmpty() {
            return segmentIndexList.isEmpty();
        }
    }

    @VisibleForTesting
    BeforePersistWalExtFromMerge readSomeSegmentsBeforePersistWal(int walGroupIndex) {
        final int[] firstSegmentIndexWithReadSegmentCountArray = metaChunkSegmentFlagSeq.findThoseNeedToMerge(walGroupIndex);
        if (firstSegmentIndexWithReadSegmentCountArray[0] == -1) {
            return null;
        }

        var firstSegmentIndex = firstSegmentIndexWithReadSegmentCountArray[0];
        var segmentCount = firstSegmentIndexWithReadSegmentCountArray[1];
        var markerIdx = firstSegmentIndexWithReadSegmentCountArray[2];
        var segmentBytesBatchRead = readForMerge(firstSegmentIndex, segmentCount);

        ArrayList<Integer> segmentIndexList = new ArrayList<>();
        ArrayList<SegmentBatch2.CvWithKeyAndSegmentOffset> cvList = new ArrayList<>(BATCH_ONCE_SEGMENT_COUNT_FOR_MERGE * 10);
        ArrayList<Integer> updatedFlagPersistedSegmentIndexList = new ArrayList<>();

        for (int i = 0; i < segmentCount; i++) {
            var segmentIndex = firstSegmentIndex + i;
            int relativeOffsetInBatchBytes = i * chunkSegmentLength;

            // refer to Chunk.ONCE_PREPARE_SEGMENT_COUNT
            // last segments not write at all, need skip
            if (segmentBytesBatchRead == null || relativeOffsetInBatchBytes >= segmentBytesBatchRead.length) {
                setSegmentMergeFlag(segmentIndex, Chunk.SEGMENT_FLAG_REUSABLE, 0L, 0);
                updatedFlagPersistedSegmentIndexList.add(segmentIndex);

                continue;
            }

            SegmentBatch2.readToCvList(cvList, segmentBytesBatchRead, relativeOffsetInBatchBytes, chunkSegmentLength, segmentIndex, slot);
            segmentIndexList.add(segmentIndex);
        }

        return new BeforePersistWalExtFromMerge(segmentIndexList, cvList, updatedFlagPersistedSegmentIndexList, markerIdx);
    }

    @VisibleForTesting
    long extCvListCheckCountTotal = 0;
    @VisibleForTesting
    long extCvValidCountTotal = 0;
    @VisibleForTesting
    long extCvInvalidCountTotal = 0;

    void putValueToWal(boolean isShortValue, @NotNull Wal targetWal) {
        var walGroupIndex = targetWal.groupIndex;
        if (isShortValue) {
            keyLoader.persistShortValueListBatchInOneWalGroup(walGroupIndex, targetWal.delayToKeyBucketShortValues.values());
            return;
        }

        var delayToKeyBucketShortValues = targetWal.delayToKeyBucketShortValues;
        var delayToKeyBucketValues = targetWal.delayToKeyBucketValues;

        var list = new ArrayList<>(delayToKeyBucketValues.values());
        // sort by bucket index for future merge better
        list.sort(Comparator.comparingInt(Wal.V::bucketIndex));

        var ext = readSomeSegmentsBeforePersistWal(walGroupIndex);

        KeyBucketsInOneWalGroup keyBucketsInOneWalGroup = null;
        if (ext != null) {
            extCvListCheckCountTotal++;

            var cvList = ext.cvList;
            var cvListCount = cvList.size();

            int validCount = 0;
            // remove those wal exist
            cvList.removeIf(one -> delayToKeyBucketShortValues.containsKey(one.key()) || delayToKeyBucketValues.containsKey(one.key()));
            if (!cvList.isEmpty()) {
                // remove those expired or updated
                keyBucketsInOneWalGroup = new KeyBucketsInOneWalGroup(slot, walGroupIndex, keyLoader);

                for (var one : cvList) {
                    var cv = one.cv();
                    var bucketIndex = KeyHash.bucketIndex(cv.getKeyHash());
                    var extWalGroupIndex = Wal.calcWalGroupIndex(bucketIndex);
                    if (extWalGroupIndex != walGroupIndex) {
                        throw new IllegalStateException("Wal group index not match, s=" + slot + ", wal group index=" + walGroupIndex + ", ext wal group index=" + extWalGroupIndex);
                    }

                    var expireAtAndSeq = keyBucketsInOneWalGroup.getExpireAtAndSeq(bucketIndex, one.key(), cv.getKeyHash());
                    var isThisKeyExpired = expireAtAndSeq == null || expireAtAndSeq.isExpired();
                    if (isThisKeyExpired) {
                        continue;
                    }

                    var isThisKeyUpdated = expireAtAndSeq.seq() != cv.getSeq();
                    if (isThisKeyUpdated) {
                        continue;
                    }

                    list.add(new Wal.V(cv.getSeq(), bucketIndex, cv.getKeyHash(), cv.getExpireAt(), cv.getDictSeqOrSpType(),
                            one.key(), cv.encode(), true));
                    validCount++;
                }
            }
            int invalidCount = cvListCount - validCount;
            extCvValidCountTotal += validCount;
            extCvInvalidCountTotal += invalidCount;
        }

        if (list.size() > 1000 * 4) {
            log.warn("Ready to persist wal with merged valid cv list, too large, s={}, wal group index={}, list size={}",
                    slot, walGroupIndex, list.size());
        }

        chunk.persist(walGroupIndex, list, keyBucketsInOneWalGroup);

        if (ext != null && !ext.isEmpty()) {
            var segmentIndexList = ext.segmentIndexList;
            // continuous segment index
            assert (segmentIndexList.getLast() - segmentIndexList.getFirst() == segmentIndexList.size() - 1);

            setSegmentMergeFlagBatch(segmentIndexList.getFirst(), segmentIndexList.size(),
                    Chunk.SEGMENT_FLAG_REUSABLE, null, walGroupIndex);

            metaChunkSegmentFlagSeq.commitMergedRangeWithMarkerIdx(walGroupIndex, segmentIndexList.getFirst(), segmentIndexList.size(), ext.markerIdx());
        }
    }

    /**
     * Rebuilds one WAL group's key-bucket index from chunk segments.
     *
     * @param walGroupIndex the WAL group index to rebuild
     * @param mode          the rebuild mode (preview or apply)
     * @return the rebuild result with scan counts
     */
    public ChunkWalGroupRebuilder.RebuildResult rebuildKeyBucketsFromChunk(int walGroupIndex,
                                                                           ChunkWalGroupRebuilder.Mode mode) {
        return new ChunkWalGroupRebuilder(slot, this).rebuild(walGroupIndex, mode);
    }

    private void checkSegmentIndex(int segmentIndex) {
        if (segmentIndex < 0 || segmentIndex > chunk.maxSegmentIndex) {
            throw new IllegalStateException("Segment index out of bound, s=" + slot + ", i=" + segmentIndex);
        }
    }

    private void checkBeginSegmentIndex(int beginSegmentIndex, int segmentCount) {
        if (beginSegmentIndex < 0 || beginSegmentIndex + segmentCount - 1 > chunk.maxSegmentIndex) {
            throw new IllegalStateException("Begin segment index out of bound, s=" + slot + ", i=" + beginSegmentIndex + ", c=" + segmentCount);
        }
    }

    @TestOnly
    SegmentFlag getSegmentMergeFlag(int segmentIndex) {
        checkSegmentIndex(segmentIndex);
        return metaChunkSegmentFlagSeq.getSegmentMergeFlag(segmentIndex);
    }

    /**
     * Updates a single segment's merge flag, preserving its existing WAL group index. Test only.
     *
     * @param segmentIndex the segment index
     * @param flagByte     the new flag byte
     * @param segmentSeq   the new segment sequence
     */
    @TestOnly
    public void updateSegmentMergeFlag(int segmentIndex, byte flagByte, long segmentSeq) {
        var segmentFlag = getSegmentMergeFlag(segmentIndex);
        setSegmentMergeFlag(segmentIndex, flagByte, segmentSeq, segmentFlag.walGroupIndex());
    }

    /**
     * Sets a single segment's merge flag with the given WAL group index.
     *
     * @param segmentIndex  the segment index
     * @param flagByte      the new flag byte
     * @param segmentSeq    the new segment sequence
     * @param walGroupIndex the WAL group index owning the segment
     */
    public void setSegmentMergeFlag(int segmentIndex, byte flagByte, long segmentSeq, int walGroupIndex) {
        checkSegmentIndex(segmentIndex);
        metaChunkSegmentFlagSeq.setSegmentMergeFlag(segmentIndex, flagByte, segmentSeq, walGroupIndex);
    }

    /**
     * Sets the merge flag for a contiguous range of segments in a batch.
     *
     * @param beginSegmentIndex the first segment index
     * @param segmentCount      the number of segments
     * @param flagByte          the new flag byte
     * @param segmentSeqList    per-segment sequence numbers, or null
     * @param walGroupIndex     the WAL group index owning the segments
     */
    public void setSegmentMergeFlagBatch(int beginSegmentIndex,
                                         int segmentCount,
                                         byte flagByte,
                                         @Nullable List<Long> segmentSeqList,
                                         int walGroupIndex) {
        checkBeginSegmentIndex(beginSegmentIndex, segmentCount);
        metaChunkSegmentFlagSeq.setSegmentMergeFlagBatch(beginSegmentIndex, segmentCount,
                flagByte, segmentSeqList, walGroupIndex);
    }

    /**
     * Resets this slot to act as a master: re-opens the binlog at the last master position,
     * clears slave catch-up state, and disables readonly.
     *
     * @throws IOException if the binlog or config cannot be updated
     */
    @MasterReset
    public void resetAsMaster() throws IOException {
        var target = metaChunkSegmentIndex.getMasterBinlogFileIndexAndOffset();
        prepareAsMaster(target.fileIndex(), target.offset());
        commitPreparedAsMaster();
    }

    /**
     * Performs all fallible promotion work while the slot remains externally fenced.
     *
     * @param fileIndex immutable binlog file index captured for the transition epoch
     * @param offset    immutable binlog offset captured for the transition epoch
     * @throws IOException if binlog rebasing or durable metadata clearing fails
     */
    public void prepareAsMaster(int fileIndex, long offset) throws IOException {
        log.warn("Repl prepare as master, slot={}", slot);
        var marginOffset = Binlog.marginFileOffset(offset);
        binlog.reopenAtFileIndexAndMarginOffset(fileIndex, marginOffset);
        binlog.moveToNextSegment(true);
        metaChunkSegmentIndex.clearMasterBinlogFileIndexAndOffset();
        log.warn("Repl prepared binlog as master, file index={}, offset={}, slot={}", fileIndex, marginOffset, slot);
    }

    /**
     * Publishes a prepared promotion. Fallible preparation must have completed first.
     *
     * @throws IOException if the role flags cannot be persisted
     */
    public void commitPreparedAsMaster() throws IOException {
        if (commitPreparedAsMasterForceThrowForTest) {
            throw new IOException("Commit prepared master forced failure");
        }
        if (isReadonly()) {
            setReadonly(false);
        }
        if (!isCanRead()) {
            setCanRead(true);
        }
        log.warn("Repl commit prepared master role, slot={}", slot);
    }

    /**
     * Resets this slot to act as a slave of the given master: clears catch-up state,
     * drops master-side repl pairs, connects to the master, and enables readonly.
     *
     * @param host the master host
     * @param port the master port
     * @throws IOException if the binlog or config cannot be updated
     */
    @SlaveReset
    public void resetAsSlave(@NotNull String host, int port) throws IOException {
        resetAsSlave(host, port, true);
    }

    /**
     * Resets this slot to act as a slave of the given master. When {@code openReplStream} is false,
     * the slot is put into the slave state (readonly, not readable, binlog off) but does NOT open a
     * replication stream to the master — used for extra target slots in 2N scale-up mode whose data
     * arrives via fan-out from stream slots rather than their own master connection.
     *
     * @param host           the master host
     * @param port           the master port
     * @param openReplStream true to create a slave-side ReplPair and connect; false for no-stream target slots
     * @throws IOException if the binlog or config cannot be updated
     */
    @SlaveReset
    public void resetAsSlave(@NotNull String host, int port, boolean openReplStream) throws IOException {
        prepareAsSlave(host, port, openReplStream);
    }

    /**
     * Fences writes first, then performs the fallible durable work needed for demotion.
     *
     * @param host           upstream master host
     * @param port           upstream master port
     * @param openReplStream true to create an upstream replication stream
     * @throws IOException if fencing, binlog movement, pair changes, or configuration persistence fails
     */
    public void prepareAsSlave(@NotNull String host, int port, boolean openReplStream) throws IOException {
        if (!isReadonly()) {
            setReadonly(true);
        }
        if (isCanRead()) {
            setCanRead(false);
        }
        if (resetAsSlaveForceThrowAfterFenceForTest) {
            throw new IOException("Reset as slave forced failure after fence");
        }

        var existing = getOnlyOneReplPairAsSlave();
        if (existing != null && existing.getHost().equals(host) && existing.getPort() == port) {
            dynConfig.setBinlogOn(false);
            return;
        }

        metaChunkSegmentIndex.clearMasterBinlogFileIndexAndOffset();
        binlog.moveToNextSegment();
        removeReplPairAsMaster();

        if (existing != null && (!existing.getHost().equals(host) || existing.getPort() != port)) {
            removeReplPairAsSlave();
            existing = null;
        }
        if (openReplStream && existing == null) {
            createReplPairAsSlave(host, port);
        }

        dynConfig.setBinlogOn(false);
        log.warn("Repl prepared slave role, slot={}", slot);
    }

    /**
     * Adds an <b>upstream</b> replication link — this slot fetches data from {@code host:port} — while
     * <b>keeping its downstream links</b> (its own shard's replicas) and <b>keeping its binlog enabled</b>, so
     * the imported data can be relayed downstream. Used by slot migration ({@code migrate_from}), where this
     * slot stays its shard's master while temporarily importing a slot from another shard.
     * <p>
     * Contrast with {@link #resetAsSlave}, which fully swaps roles for failover: it drops the downstream links
     * and disables the binlog. The dual-role split is: {@code addUpstream} = "add an upstream, keep the
     * downstream"; {@code resetAsSlave} = "drop the downstream, swap to an upstream".
     * <p>
     * The slot is set readonly and not-readable while importing; {@link #dropUpstream} promotes it at cutover.
     *
     * @param host the upstream (migration source) host
     * @param port the upstream (migration source) port
     * @throws IOException if the binlog or config cannot be updated
     */
    public void addUpstream(@NotNull String host, int port) throws IOException {
        // clear old catch-up state so the import fetches from the beginning, for data consistency
        metaChunkSegmentIndex.clearMasterBinlogFileIndexAndOffset();
        binlog.moveToNextSegment();
        log.warn("Repl add upstream: clear fetched binlog file index and offset, slot={}", slot);

        // KEEP downstream links (do NOT removeReplPairAsMaster) so replicas keep following this slot
        createReplPairAsSlave(host, port);

        if (!isReadonly()) {
            setReadonly(true);
        }
        if (isCanRead()) {
            setCanRead(false);
        }

        // KEEP binlog ON (unlike resetAsSlave) so the import relays to downstream replicas
        if (!dynConfig.isBinlogOn()) {
            dynConfig.setBinlogOn(true);
        }
        log.warn("Repl add upstream: readonly true, not readable, downstream and binlog kept, slot={}", slot);
    }

    /**
     * Drops the <b>upstream</b> link added by {@link #addUpstream} and promotes this slot back to a plain
     * master, keeping the downstream links that were never removed. Used at migration cutover; because the
     * downstream links stayed up, the replicas are already near-synced.
     *
     * @throws IOException if the binlog or config cannot be updated
     */
    public void dropUpstream() throws IOException {
        removeReplPairAsSlave();

        // done importing from the source — clear our catch-up-from-source bookkeeping
        metaChunkSegmentIndex.clearMasterBinlogFileIndexAndOffset();

        // Soft promote: unlike resetAsMaster, do NOT rebase/reopen the binlog. Downstream replicas have been
        // following this slot's binlog throughout the import, and this slot's masterUuid is stable (final), so
        // keeping the same binlog position lets them continue seamlessly at cutover with no full re-fetch.
        if (isReadonly()) {
            setReadonly(false);
        }
        if (!isCanRead()) {
            setCanRead(true);
        }
        log.warn("Repl drop upstream: soft-promoted to master, binlog continuity kept, downstream kept, slot={}", slot);
    }

    /**
     * @return true if this slot currently has an upstream link (it is fetching from a master / migration source)
     */
    public boolean hasUpstream() {
        return getOnlyOneReplPairAsSlave() != null;
    }

    /**
     * @return true if this slot has an upstream that has finished importing (caught up). Used to decide whether a
     * migration import target may serve the slot to a downstream replica yet: only once it actually holds the
     * data, so the replica's fetch completes instead of stalling against a still-importing (empty) slot.
     */
    public boolean hasCaughtUpUpstream() {
        var upstream = getOnlyOneReplPairAsSlave();
        return upstream != null && upstream.isAllCaughtUp();
    }

    /**
     * @return true if this slot currently serves at least one downstream replica
     */
    public boolean hasDownstream() {
        return !getReplPairAsMasterList().isEmpty();
    }

    /**
     * @return true if every downstream replica has caught up (vacuously true when there is no downstream). Used
     * at migration cutover to gate promotion until the migrated slot has a synced replica (no durability window).
     */
    public boolean downstreamAllCaughtUp() {
        for (var replPair : getReplPairAsMasterList()) {
            if (!replPair.isAllCaughtUp()) {
                return false;
            }
        }
        return true;
    }

    private final static OperatingSystemMXBean osBean = ManagementFactory.getOperatingSystemMXBean();

    private final DictMap dictMap = DictMap.getInstance();

    /**
     * Global gauge for collecting global metrics.
     * Metrics collected here are shared across all slots.
     */
    @VisibleForTesting
    final static SimpleGauge globalGauge = new SimpleGauge("global", "Global metrics.", "slot");

    static {
        globalGauge.register();
    }

    void clearGlobalMetricsCollect() {
        globalGauge.clearRawGetterList();
    }

    void addGlobalMetricsCollect() {
        log.warn("Init global metrics collect, slot={}", slot);
        globalGauge.clearRawGetterList();
        globalGauge.addRawGetter(() -> {
            var map = new HashMap<String, SimpleGauge.ValueWithLabelValues>();

            // only the first slot shows global metrics
            var localPersist = LocalPersist.getInstance();
            var firstOneSlot = localPersist.firstOneSlot();
            if (firstOneSlot == null || slot != firstOneSlot.slot) {
                return map;
            }

            // global use slot -1
            var labelValues = List.of("-1");

            // only show global
            map.put("global_up_time", new SimpleGauge.ValueWithLabelValues((double) MultiWorkerServer.UP_TIME, labelValues));
            map.put("global_dict_size", new SimpleGauge.ValueWithLabelValues((double) dictMap.dictSize(), labelValues));
            // global config for one slot
            map.put("global_estimate_key_number", new SimpleGauge.ValueWithLabelValues((double) ConfForGlobal.estimateKeyNumber, labelValues));
            map.put("global_slot_number", new SimpleGauge.ValueWithLabelValues((double) slotNumber, labelValues));
            map.put("global_net_workers", new SimpleGauge.ValueWithLabelValues((double) ConfForGlobal.netWorkers, labelValues));
            map.put("global_slot_workers", new SimpleGauge.ValueWithLabelValues((double) ConfForGlobal.slotWorkers, labelValues));

            map.put("global_key_buckets_per_slot", new SimpleGauge.ValueWithLabelValues((double) ConfForSlot.global.confBucket.bucketsPerSlot, labelValues));
            map.put("global_key_initial_split_number", new SimpleGauge.ValueWithLabelValues((double) ConfForSlot.global.confBucket.initialSplitNumber, labelValues));
            map.put("global_key_bucket_once_scan_max_loop_count", new SimpleGauge.ValueWithLabelValues((double) ConfForSlot.global.confBucket.onceScanMaxLoopCount, labelValues));

            map.put("global_chunk_segment_number_per_fd", new SimpleGauge.ValueWithLabelValues((double) ConfForSlot.global.confChunk.segmentNumberPerFd, labelValues));
            map.put("global_chunk_fd_per_chunk", new SimpleGauge.ValueWithLabelValues((double) ConfForSlot.global.confChunk.fdPerChunk, labelValues));
            map.put("global_chunk_segment_length", new SimpleGauge.ValueWithLabelValues((double) ConfForSlot.global.confChunk.segmentLength, labelValues));

            map.put("global_wal_one_charge_bucket_number", new SimpleGauge.ValueWithLabelValues((double) ConfForSlot.global.confWal.oneChargeBucketNumber, labelValues));
            map.put("global_key_wal_once_scan_max_loop_count", new SimpleGauge.ValueWithLabelValues((double) ConfForSlot.global.confWal.onceScanMaxLoopCount, labelValues));

            // connected clients
            var socketInspector = MultiWorkerServer.STATIC_GLOBAL_V.socketInspector;
            map.put("global_connected_client_count", new SimpleGauge.ValueWithLabelValues((double) socketInspector.connectedClientCount(), labelValues));
            map.put("global_subscribe_client_count", new SimpleGauge.ValueWithLabelValues((double) socketInspector.subscribeClientCount(), labelValues));
            map.put("global_blocking_client_count", new SimpleGauge.ValueWithLabelValues(
                    (double) (BlockingList.blockingClientCount() + BlockingZSet.blockingClientCount()), labelValues));

            // net in / out bytes
            map.put("global_net_in_bytes", new SimpleGauge.ValueWithLabelValues((double) socketInspector.netInBytesLength(), labelValues));
            map.put("global_net_out_bytes", new SimpleGauge.ValueWithLabelValues((double) socketInspector.netOutBytesLength(), labelValues));

            // lru prepare bytes
            map.put("lru_prepare_mb_fd_key_bucket_all_slots", new SimpleGauge.ValueWithLabelValues(
                    (double) LRUPrepareBytesStats.sum(LRUPrepareBytesStats.Type.fd_key_bucket), labelValues));
            map.put("lru_prepare_mb_fd_chunk_data_all_slots", new SimpleGauge.ValueWithLabelValues(
                    (double) LRUPrepareBytesStats.sum(LRUPrepareBytesStats.Type.fd_chunk_data), labelValues));
            map.put("lru_prepare_mb_kv_read_group_by_wal_group_all_slots", new SimpleGauge.ValueWithLabelValues(
                    (double) LRUPrepareBytesStats.sum(LRUPrepareBytesStats.Type.kv_read_group_by_wal_group), labelValues));
            map.put("lru_prepare_mb_kv_write_in_wal_all_slots", new SimpleGauge.ValueWithLabelValues(
                    (double) LRUPrepareBytesStats.sum(LRUPrepareBytesStats.Type.kv_write_in_wal), labelValues));
            map.put("lru_prepare_mb_kv_big_string_all_slots", new SimpleGauge.ValueWithLabelValues(
                    (double) LRUPrepareBytesStats.sum(LRUPrepareBytesStats.Type.big_string), labelValues));
            map.put("lru_prepare_mb_chunk_segment_merged_cv_buffer_all_slots", new SimpleGauge.ValueWithLabelValues(
                    (double) LRUPrepareBytesStats.sum(LRUPrepareBytesStats.Type.chunk_segment_merged_cv_buffer), labelValues));

            map.put("lru_prepare_mb_all", new SimpleGauge.ValueWithLabelValues(
                    (double) LRUPrepareBytesStats.sum(), labelValues));

            map.put("static_memory_prepare_mb_wal_cache_all_slots", new SimpleGauge.ValueWithLabelValues(
                    (double) StaticMemoryPrepareBytesStats.sum(StaticMemoryPrepareBytesStats.Type.wal_cache), labelValues));
            map.put("static_memory_prepare_mb_wal_cache_init_all_slots", new SimpleGauge.ValueWithLabelValues(
                    (double) StaticMemoryPrepareBytesStats.sum(StaticMemoryPrepareBytesStats.Type.wal_cache_init), labelValues));
            map.put("static_memory_prepare_mb_meta_chunk_segment_flag_seq_all_slots", new SimpleGauge.ValueWithLabelValues(
                    (double) StaticMemoryPrepareBytesStats.sum(StaticMemoryPrepareBytesStats.Type.meta_chunk_segment_flag_seq), labelValues));
            map.put("static_memory_prepare_mb_fd_read_write_buffer_all_slots", new SimpleGauge.ValueWithLabelValues(
                    (double) StaticMemoryPrepareBytesStats.sum(StaticMemoryPrepareBytesStats.Type.fd_read_write_buffer), labelValues));

            map.put("global_system_load_average", new SimpleGauge.ValueWithLabelValues(osBean.getSystemLoadAverage(), labelValues));

            return map;
        });
    }

    @Override
    public Map<String, Double> collect() {
        var map = new TreeMap<String, Double>();

        if (snowFlake != null) {
            map.put("slot_last_seq", (double) snowFlake.getLastNextId());
        }

        if (walArray != null && walArray.length > 0) {
            map.put("wal_key_count", (double) getWalKeyCount());
            map.put("wal_disk_usage", (double) (walWriteIndex + walShortValueWriteIndex));

            // only show first wal group
            var firstWalGroup = walArray[0];
            map.put("wal_group_first_delay_values_size", (double) firstWalGroup.delayToKeyBucketValues.size());
            map.put("wal_group_first_delay_short_values_size", (double) firstWalGroup.delayToKeyBucketShortValues.size());
            map.put("wal_group_first_need_persist_count_total", (double) firstWalGroup.needPersistCountTotal);
            map.put("wal_group_first_need_persist_kv_count_total", (double) firstWalGroup.needPersistKvCountTotal);
            map.put("wal_group_first_need_persist_offset_total", (double) firstWalGroup.needPersistOffsetTotal);
        }

        if (keyLoader != null) {
            map.putAll(keyLoader.collect());
        }

        if (chunk != null) {
            map.putAll(chunk.collect());
        }

        if (metaChunkSegmentFlagSeq != null) {
            map.put("segment_marker_soft_drop_count_total",
                    (double) metaChunkSegmentFlagSeq.markerSoftDropCountTotal);
        }

        if (bigStringFiles != null) {
            map.putAll(bigStringFiles.collect());
            map.put("big_string_files_disk_usage", (double) bigStringFiles.diskUsage);

            if (bigStringFiles.readFileCountTotal > 0) {
                map.put("big_string_files_read_file_count", (double) bigStringFiles.readFileCountTotal);
                map.put("big_string_files_read_file_cost_us_avg", (double) bigStringFiles.readFileCostTotalUs / bigStringFiles.readFileCountTotal);
                map.put("big_string_files_read_byte_length_avg", (double) bigStringFiles.readByteLengthTotal / bigStringFiles.readFileCountTotal);
            }

            if (bigStringFiles.writeFileCountTotal > 0) {
                map.put("big_string_files_write_file_count", (double) bigStringFiles.writeFileCountTotal);
                map.put("big_string_files_write_file_cost_us_avg", (double) bigStringFiles.writeFileCostTotalUs / bigStringFiles.writeFileCountTotal);
                map.put("big_string_files_write_byte_length_avg", (double) bigStringFiles.writeByteLengthTotal / bigStringFiles.writeFileCountTotal);
            }

            if (bigStringFiles.deleteFileCountTotal > 0) {
                map.put("big_string_files_delete_file_count", (double) bigStringFiles.deleteFileCountTotal);
                map.put("big_string_files_delete_file_cost_us_avg", (double) bigStringFiles.deleteFileCostTotalUs / bigStringFiles.deleteFileCountTotal);
                map.put("big_string_files_delete_byte_length_avg", (double) bigStringFiles.deleteByteLengthTotal / bigStringFiles.deleteFileCountTotal);
            }

            map.put("big_string_files_delay_to_delete_count", (double) delayToDeleteBigStringFileIds.size());
        }

        if (binlog != null) {
            map.put("binlog_current_offset_from_the_beginning", (double) binlog.currentReplOffset());
            map.put("binlog_disk_usage", (double) binlog.getDiskUsage());
            map.put("binlog_segment_read_time_avg_us", binlog.getReadTimeAvgUs());
        }

        if (bigKeyTopK != null) {
            map.put("big_key_count", (double) bigKeyTopK.sizeIfBiggerThan(ConfForGlobal.bigKeyLengthCheckMinSize));
        }

        var hitMissTotal = kvLRUHitTotal + kvLRUMissTotal;
        if (hitMissTotal > 0) {
            map.put("slot_kv_lru_hit_total", (double) kvLRUHitTotal);
            map.put("slot_kv_lru_miss_total", (double) kvLRUMissTotal);
            map.put("slot_kv_lru_hit_ratio", (double) kvLRUHitTotal / hitMissTotal);
            map.put("slot_kv_lru_current_count_total", (double) kvByWalGroupIndexLRUCountTotal());
        }

        if (kvLRUHitTotal > 0) {
            var kvLRUCvEncodedLengthAvg = (double) kvLRUCvEncodedLengthTotal / kvLRUHitTotal;
            map.put("slot_kv_lru_cv_encoded_length_avg", kvLRUCvEncodedLengthAvg);
        }

        if (kvWalHitTotal > 0) {
            map.put("slot_kv_wal_hit_total", (double) kvWalHitTotal);
            var kvWalCvEncodedLengthAvg = (double) kvWalCvEncodedLengthTotal / kvWalHitTotal;
            map.put("slot_kv_wal_cv_encoded_length_avg", kvWalCvEncodedLengthAvg);
        }

        var replPairAsSlave = getOnlyOneReplPairAsSlave();
        if (replPairAsSlave != null) {
            map.put("repl_as_slave_is_all_caught_up", (double) (replPairAsSlave.isAllCaughtUp() ? 1 : 0));
            map.put("repl_as_slave_catch_up_last_seq", (double) replPairAsSlave.getSlaveCatchUpLastSeq());
            map.put("repl_as_slave_catch_up_last_time_millis_in_master", (double) replPairAsSlave.getSlaveCatchUpLastTimeMillisInMaster());
            map.put("repl_as_slave_catch_up_last_time_millis_diff", (double) replPairAsSlave.getSlaveCatchUpLastTimeMillisDiff());
            map.put("repl_as_slave_is_link_up", (double) (replPairAsSlave.isLinkUpAnyOk() ? 1 : 0));
            map.put("repl_as_slave_fetched_bytes_total", (double) replPairAsSlave.getFetchedBytesLengthTotal());
            map.put("repl_as_slave_is_master_readonly", (double) (replPairAsSlave.isMasterReadonly() ? 1 : 0));
            map.put("repl_as_slave_is_master_can_not_connect", (double) (replPairAsSlave.isMasterCanNotConnect() ? 1 : 0));

            var slaveFo = replPairAsSlave.getSlaveLastCatchUpBinlogFileIndexAndOffset();
            if (slaveFo != null) {
                map.put("repl_as_slave_last_catch_up_binlog_file_index", (double) slaveFo.fileIndex());
                map.put("repl_as_slave_last_catch_up_binlog_offset", (double) slaveFo.offset());
            }

            var masterFo = replPairAsSlave.getMasterBinlogCurrentFileIndexAndOffset();
            if (masterFo != null) {
                map.put("repl_as_slave_master_binlog_current_file_index", (double) masterFo.fileIndex());
                map.put("repl_as_slave_master_binlog_current_offset", (double) masterFo.offset());
            }
        }

        var replPairAsMasterList = getReplPairAsMasterList();
        if (!replPairAsMasterList.isEmpty()) {
            map.put("repl_as_master_repl_pair_size", (double) replPairAsMasterList.size());

            for (int i = 0; i < replPairAsMasterList.size(); i++) {
                var replPairAsMaster = replPairAsMasterList.get(i);
                map.put("repl_as_master_repl_pair_" + i + "_is_all_caught_up", (double) (replPairAsMaster.isAllCaughtUp() ? 1 : 0));
                map.put("repl_as_master_repl_pair_" + i + "_is_link_up", (double) (replPairAsMaster.isLinkUpAnyOk() ? 1 : 0));
                map.put("repl_as_master_repl_pair_" + i + "_fetched_bytes_total", (double) replPairAsMaster.getFetchedBytesLengthTotal());

                var slaveFo = replPairAsMaster.getSlaveLastCatchUpBinlogFileIndexAndOffset();
                if (slaveFo != null) {
                    map.put("repl_as_master_repl_pair_" + i + "_slave_last_catch_up_binlog_file_index", (double) slaveFo.fileIndex());
                    map.put("repl_as_master_repl_pair_" + i + "_slave_last_catch_up_binlog_offset", (double) slaveFo.offset());
                }
            }
        }

        map.put("slot_avg_ttl_in_second", getAvgTtlInSecond());

        if (extCvListCheckCountTotal > 0) {
            map.put("slot_ext_cv_list_check_count_total", (double) extCvListCheckCountTotal);
            map.put("slot_ext_cv_valid_count_total", (double) extCvValidCountTotal);
            map.put("slot_ext_cv_invalid_count_total", (double) extCvInvalidCountTotal);
            map.put("slot_ext_cv_invalid_once_check", (double) extCvInvalidCountTotal / extCvListCheckCountTotal);

            var sum = extCvValidCountTotal + extCvInvalidCountTotal;
            if (sum > 0) {
                map.put("slot_ext_cv_invalid_ratio", (double) extCvInvalidCountTotal / sum);
            }
        }

        return map;
    }
}
