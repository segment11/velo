package io.velo.persist;

import io.velo.ShardServices;
import io.velo.SlotHub;
import com.kenai.jffi.PageManager;
import io.activej.config.Config;
import io.activej.eventloop.Eventloop;
import io.activej.promise.Promise;
import io.activej.promise.Promises;
import io.activej.promise.SettablePromise;
import io.velo.ConfForGlobal;
import io.velo.ConfVolumeDirsForSlot;
import io.velo.NeedCleanUp;
import io.velo.RequestHandler;
import io.velo.ConfForSlot;
import io.velo.ShardOwner;
import io.velo.SnowFlake;
import io.velo.SocketInspector;
import io.velo.persist.index.IndexHandlerPool;
import io.velo.repl.RoleTransitionState;
import io.velo.Utils;
import io.velo.repl.cluster.MultiShard;
import io.velo.repl.cluster.SlotRange;
import io.velo.repl.cluster.TopologyService;
import io.velo.repl.v2.LocalPersistSlotRoleOperations;
import io.velo.repl.v2.ReplFlowMonitor;
import io.velo.repl.v2.RoleController;
import io.velo.reply.AsyncReply;
import io.velo.reply.Reply;
import io.velo.task.TaskRunnable;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.function.Function;

import static io.activej.config.converter.ConfigConverters.ofBoolean;

/**
 * Manages local storage and operations for the persistence layer.
 */
public class LocalPersist implements NeedCleanUp {
    /**
     * The size of a page in bytes, defined by the system's page manager.
     */
    public static final int PAGE_SIZE = (int) PageManager.getInstance().pageSize();

    /**
     * The protection flags for memory pages, allowing read and write only (non-executable W^X).
     */
    public static final int PROTECTION = PageManager.PROT_READ | PageManager.PROT_WRITE;

    /**
     * The default number of slots used for data distribution.
     */
    public static final short DEFAULT_SLOT_NUMBER = 4;

    // 1024 slots, one slot max 100 million keys, 100 million * 1024 = 102.4 billion keys
    // one slot cost 50-100GB, all cost will be 50-100TB
    /**
     * The maximum number of slots allowed.
     * This is set to 1024, allowing for a large number of keys across slots.
     */
    public static final short MAX_SLOT_NUMBER = 1024;

    /**
     * Singleton instance of LocalPersist.
     * Ensures that only one instance is created and used throughout the application.
     */
    private static final LocalPersist instance = new LocalPersist();

    /**
     * Returns the singleton {@code LocalPersist} instance.
     *
     * @return the singleton instance
     */
    public static LocalPersist getInstance() {
        return instance;
    }

    private static final Logger log = LoggerFactory.getLogger(LocalPersist.class);

    /**
     * Sentinel for {@code initSlotsAgainAfterMultiShardLoadedOrChangedAsync}: no slot carries the first
     * client slot, so no owner applies the first-slot dyn config.
     */
    private static final short NO_FIRST_SLOT = -1;

    private LocalPersist() {
    }

    // Volatile copy-on-write array: ensureOneSlotInitialized(short) clones before publishing a new
    // slot so lock-free readers (oneSlot(short), initializedOneSlots()) see a fully initialized slot.
    // Test-only helpers addOneSlot/addOneSlotForTest2 mutate in place and are single-threaded only.
    private volatile OneSlot[] oneSlots;

    // saved by initSlots(...) so ensureOneSlotInitialized(short) can construct slots lazily later
    private byte slotWorkersForSnowFlake;
    private short slotNumber;
    private SnowFlake[] snowFlakes;
    private boolean binlogOn;

    // runtime worker binding, populated by initSlotRuntimeBindings(...) / initSlotTaskRunnables(...)
    // volatile: written by the launcher thread during startup (after scheduler arming), read by slot
    // worker reactors (including slot-worker-0 during ClusterxCommand lazy init)
    private volatile Eventloop[] slotWorkerEventloopArray;
    private volatile RequestHandler[] requestHandlerArray;
    private volatile ShardOwner[] slotWorkerOwners;
    private volatile TaskRunnable[] slotTaskRunnables;

    /**
     * Returns the backing array of slots.
     *
     * @return the array of OneSlot instances
     */
    public OneSlot[] oneSlots() {
        return oneSlots;
    }

    /**
     * Returns the slot at the specified index.
     *
     * @param slot the index of the slot to retrieve
     * @return the OneSlot instance at the specified index
     */
    public OneSlot oneSlot(short slot) {
        return oneSlots[slot];
    }

    /**
     * Returns whether the slot at the given index has been initialized.
     *
     * @param slot the slot index
     * @return true if the OneSlot at the given index has been constructed (non-null)
     */
    public boolean isOneSlotInitialized(short slot) {
        return oneSlots != null && slot >= 0 && slot < oneSlots.length && oneSlots[slot] != null;
    }

    /**
     * Returns the slot numbers of all currently initialized slots.
     *
     * @return a snapshot list of the slot numbers of all currently constructed (non-null) OneSlot instances
     */
    public List<Short> initializedSlotNumbers() {
        var list = new ArrayList<Short>();
        if (oneSlots == null) {
            return list;
        }
        for (var oneSlot : oneSlots) {
            if (oneSlot != null) {
                list.add(oneSlot.slot());
            }
        }
        return list;
    }

    /**
     * Returns all currently initialized slot instances.
     *
     * @return a snapshot list of all currently constructed (non-null) OneSlot instances
     */
    public ArrayList<OneSlot> initializedOneSlots() {
        var list = new ArrayList<OneSlot>();
        if (oneSlots == null) {
            return list;
        }
        for (var oneSlot : oneSlots) {
            if (oneSlot != null) {
                list.add(oneSlot);
            }
        }
        return list;
    }

    /**
     * Construct and publish the OneSlot for the given slot if it has not been initialized yet.
     * Thread-safe via the monitor + volatile copy-on-write publication. Runtime binding happens
     * before the volatile publish so readers see a bound slot; scheduler registration happens after.
     *
     * @param slot the slot index
     * @return the OneSlot for the slot
     * @throws IOException              if initFds fails
     * @throws IllegalArgumentException if the slot is out of range
     */
    public synchronized OneSlot ensureOneSlotInitialized(short slot) throws IOException {
        if (slot < 0 || oneSlots == null || slot >= oneSlots.length) {
            throw new IllegalArgumentException("Invalid slot=" + slot);
        }
        var existing = oneSlots[slot];
        if (existing != null) {
            return existing;
        }

        var i = slot % slotWorkersForSnowFlake;
        var oneSlot = new OneSlot(slot, slotNumber, snowFlakes[i], persistDir, binlogOn);
        oneSlot.initFds();
        if (isDebugMode) {
            oneSlot.debugMode();
        }
        bindOneSlotIfInitialized(oneSlot);

        var newSlots = oneSlots.clone();
        newSlots[slot] = oneSlot;
        oneSlots = newSlots;
        registerOneSlotWithTaskRunnableIfInitialized(oneSlot);
        return oneSlot;
    }

    /**
     * Releases an inner slot this node has shed (e.g. the source of a migration after {@code setslot} moved the
     * slot away): closes its repl pairs, stops its {@code doTask}, releases its files/fds, and publishes a null
     * {@code oneSlots[slot]} — restoring the lazy-init invariant that only owned slots are initialized and
     * reclaiming the slot's memory/fds. A later migrate-back re-creates it via {@link #ensureOneSlotInitialized}.
     * <p>
     * The always-initialized fallback inner slot 0 (the lazy-init barrier) is never released. Must be called on
     * the slot's own worker thread (its {@code cleanUp} asserts that); the caller (the setslot cleanup) already
     * runs on that thread. Idempotent: a no-op when the slot is already null or is slot 0.
     *
     * @param slot the inner slot to release
     */
    public synchronized void releaseOneSlot(short slot) {
        if (slot == 0) {
            // the lazy-init fallback/barrier slot is always kept initialized
            return;
        }
        if (oneSlots == null || slot < 0 || slot >= oneSlots.length) {
            return;
        }
        var existing = oneSlots[slot];
        if (existing == null) {
            return;
        }

        // close any upstream session and all downstream replica sessions immediately
        existing.closeReplicationForRelease();
        // stop the task runnable from driving this slot's doTask
        if (slotTaskRunnables != null) {
            var taskRunnable = slotTaskRunnables[slot % slotTaskRunnables.length];
            if (taskRunnable != null) {
                taskRunnable.removeOneSlot(existing);
            }
        }
        // release files / fds (runs on this slot's worker thread)
        existing.cleanUp();
        LRUPrepareBytesStats.removeBySlot(slot);

        // publish the null (copy-on-write) — restores "unowned == null" that lazy-init readers already tolerate
        var newSlots = oneSlots.clone();
        newSlots[slot] = null;
        oneSlots = newSlots;
        log.warn("Released shed one slot={}", slot);
    }

    private void bindOneSlotIfInitialized(@NotNull OneSlot oneSlot) {
        if (slotWorkerOwners == null) {
            return;
        }
        int i = oneSlot.slot() % slotWorkerOwners.length;
        oneSlot.setOwner(slotWorkerOwners[i]);
        if (slotWorkerEventloopArray != null) {
            oneSlot.setSlotWorkerEventloop(slotWorkerEventloopArray[i]);
        }
        if (requestHandlerArray != null) {
            oneSlot.setRequestHandler(requestHandlerArray[i]);
        }
    }

    private void registerOneSlotWithTaskRunnableIfInitialized(@NotNull OneSlot oneSlot) {
        if (slotTaskRunnables == null) {
            return;
        }
        int i = oneSlot.slot() % slotTaskRunnables.length;
        var taskRunnable = slotTaskRunnables[i];
        if (taskRunnable != null) {
            taskRunnable.addOneSlotIfCharged(oneSlot);
        }
    }

    /**
     * Store the worker runtime binding arrays and bind every currently initialized slot.
     * Called once during {@link io.velo.MultiWorkerServer} startup. Lazy slots created later bind
     * themselves via {@link #ensureOneSlotInitialized(short)}.
     *
     * @param slotWorkerEventloopArray eventloop per slot worker
     * @param requestHandlerArray      request handler per slot worker
     * @param slotWorkerOwners         shard owner per slot worker
     */
    public void initSlotRuntimeBindings(@NotNull Eventloop[] slotWorkerEventloopArray,
                                        @NotNull RequestHandler[] requestHandlerArray,
                                        @NotNull ShardOwner[] slotWorkerOwners) {
        this.slotWorkerEventloopArray = slotWorkerEventloopArray;
        this.requestHandlerArray = requestHandlerArray;
        this.slotWorkerOwners = slotWorkerOwners;
        for (var oneSlot : initializedOneSlots()) {
            bindOneSlotIfInitialized(oneSlot);
        }
    }

    /**
     * Store the per-worker task runnables and register every currently initialized slot with its
     * worker. Slots created later register themselves via {@link #ensureOneSlotInitialized(short)}.
     *
     * @param slotTaskRunnables task runnable per slot worker
     */
    public void initSlotTaskRunnables(@NotNull TaskRunnable[] slotTaskRunnables) {
        this.slotTaskRunnables = slotTaskRunnables;
        for (var oneSlot : initializedOneSlots()) {
            registerOneSlotWithTaskRunnableIfInitialized(oneSlot);
        }
    }


    /**
     * Adds a slot bound to the given event loop. Test only.
     *
     * @param slot      the index of the slot to add
     * @param eventloop the Eventloop instance associated with the new slot
     */
    @TestOnly
    public void addOneSlot(short slot, @NotNull Eventloop eventloop) {
        // Test-only: mutates oneSlots[slot] in place. Exempt from the production copy-on-write
        // publication rule because it is single-threaded test setup. Do not copy this pattern.
        try {
            Thread.sleep(100);
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }

        var oneSlot = new OneSlot(slot, eventloop);
        assert eventloop.getEventloopThread() != null;
        oneSlot.setOwner(ShardOwner.forTestThreadId(0, eventloop.getEventloopThread().threadId()));

        if (oneSlots == null || slot >= oneSlots.length) {
            var newSlots = new OneSlot[slot + 1];
            if (oneSlots != null) {
                System.arraycopy(oneSlots, 0, newSlots, 0, oneSlots.length);
            }
            oneSlots = newSlots;
        }
        oneSlots[slot] = oneSlot;
    }

    /**
     * Adds a bare slot instance at the given index. Test only.
     *
     * @param slot the index of the slot to add
     */
    @TestOnly
    public void addOneSlotForTest2(short slot) {
        // Test-only: mutates oneSlots[slot] in place. Exempt from the production copy-on-write
        // publication rule because it is single-threaded test setup. Do not copy this pattern.
        var oneSlot = new OneSlot(slot);

        if (oneSlots == null || slot >= oneSlots.length) {
            var newSlots = new OneSlot[slot + 1];
            if (oneSlots != null) {
                System.arraycopy(oneSlots, 0, newSlots, 0, oneSlots.length);
            }
            oneSlots = newSlots;
        }
        oneSlots[slot] = oneSlot;
    }

    private File persistDir;
    private Config persistConfig;

    /**
     * Returns the persistence root directory.
     *
     * @return the persistence root directory, or {@code null} if not initialized
     */
    public File getPersistDir() {
        return persistDir;
    }

    private volatile boolean roleTransitionWriteFenced;
    private RoleTransitionState.Store roleTransitionStore;
    private final ReplFlowMonitor replFlowMonitor =
            new ReplFlowMonitor(() -> ConfForSlot.global.confRepl.maxReplTransferBytesPerSecond);

    /**
     * Returns the node-wide replication bandwidth monitor and rate limiter.
     *
     * @return node-wide replication bandwidth monitor and rate limiter
     */
    public ReplFlowMonitor getReplFlowMonitor() {
        return replFlowMonitor;
    }

    /**
     * Returns the durable node role-transition store.
     *
     * @return durable node role-transition store
     */
    public RoleTransitionState.Store getRoleTransitionStore() {
        return roleTransitionStore;
    }

    /**
     * Returns whether a node-level role transition currently fences client writes.
     *
     * @return true when a node-level role transition currently fences client writes
     */
    public boolean isRoleTransitionWriteFenced() {
        return roleTransitionWriteFenced || RoleController.getInstance().isWriteFenced();
    }

    /**
     * Enables or clears the node-level role-transition write fence.
     *
     * @param roleTransitionWriteFenced true to fence client writes across every initialized slot
     */
    public void setRoleTransitionWriteFenced(boolean roleTransitionWriteFenced) {
        this.roleTransitionWriteFenced = roleTransitionWriteFenced;
    }

    /**
     * Initializes local slots using {@code netWorkers} as the snowflake worker count.
     *
     * @param netWorkers    the number of network workers
     * @param slotNumber    the number of slots to initialize
     * @param snowFlakes    the array of SnowFlake instances for generating unique identifiers
     * @param persistDir    the directory for persistence storage
     * @param persistConfig the configuration for persistence
     * @throws IOException if an I/O error occurs during initialization
     */
    public void initSlots(byte netWorkers, short slotNumber,
                          @NotNull SnowFlake[] snowFlakes,
                          @NotNull File persistDir,
                          @NotNull Config persistConfig) throws IOException {
        initSlots(netWorkers, slotNumber, snowFlakes, persistDir, persistConfig, netWorkers);
    }

    /**
     * Initializes local slots, cluster metadata, and role-transition state from disk.
     *
     * @param netWorkers              the number of network workers
     * @param slotNumber              the number of slots to initialize
     * @param snowFlakes              the array of SnowFlake instances, one per slot worker
     * @param persistDir              the directory for persistence storage
     * @param persistConfig           the configuration for persistence
     * @param slotWorkersForSnowFlake the number of slot workers, i.e. the modulus for slot -> snow flake
     * @throws IOException if an I/O error occurs during initialization
     */
    public void initSlots(byte netWorkers, short slotNumber,
                          @NotNull SnowFlake[] snowFlakes,
                          @NotNull File persistDir,
                          @NotNull Config persistConfig,
                          byte slotWorkersForSnowFlake) throws IOException {
        this.persistDir = persistDir;
        this.persistConfig = persistConfig;

        this.roleTransitionStore = new RoleTransitionState.Store(persistDir);
        var pendingRoleTransition = roleTransitionStore.load();
        roleTransitionWriteFenced = pendingRoleTransition != null
                && pendingRoleTransition.phase() != RoleTransitionState.Phase.STABLE
                && pendingRoleTransition.phase() != RoleTransitionState.Phase.ABORTED;

        this.slotWorkersForSnowFlake = slotWorkersForSnowFlake;
        this.slotNumber = slotNumber;
        this.snowFlakes = snowFlakes;

        ConfVolumeDirsForSlot.initFromConfig(persistConfig, slotNumber);
        binlogOn = persistConfig.get(ofBoolean(), "binlogOn", false);
        isHashSaveMemberTogether = persistConfig.get(ofBoolean(), "isHashSaveMemberTogether", true);

        this.oneSlots = new OneSlot[slotNumber];

        // load cluster metadata before deciding which slots to initialize
        if (this.multiShard != null) {
            // shut the prior service's writer thread down before overwriting the handle
            this.multiShard.close();
        }
        this.multiShard = new MultiShard(persistDir);

        var localSlots = localAssignedInnerSlots();
        if (ConfForGlobal.clusterEnabled && !localSlots.isEmpty()) {
            for (var slot : localSlots) {
                ensureOneSlotInitialized(slot);
            }
        } else {
            for (short slot = 0; slot < slotNumber; slot++) {
                ensureOneSlotInitialized(slot);
            }
        }

        this.initSlotsAgainAfterMultiShardLoadedOrChanged();
        RoleController.getInstance().configure(new LocalPersistSlotRoleOperations(this));
    }

    /**
     * Compute the inner slots this local node owns based on persisted cluster metadata.
     * Each inner slot maps to a block of {@code TO_CLIENT_SLOT_NUMBER / slotNumber} client slots;
     * only client-slot boundaries aligned to that block size map to a real inner slot.
     *
     * @return a sorted set of owned inner slot indexes (empty if cluster disabled or no ownership)
     */
    private TreeSet<Short> localAssignedInnerSlots() {
        var slots = new TreeSet<Short>();
        if (!ConfForGlobal.clusterEnabled || multiShard == null) {
            return slots;
        }
        var mySelf = multiShard.getTopologyService().current().mySelf();
        if (mySelf == null || mySelf.slotRanges().isEmpty()) {
            // Keep a minimal local slot available before cluster ownership metadata assigns real slots.
            slots.add((short) 0);
            return slots;
        }

        return innerSlotsForClientSlotRanges(mySelf.slotRanges());
    }

    /**
     * Whether this node's shard genuinely owns the given inner slot (as a master would serve it to a downstream
     * replica). Unlike {@link #localAssignedInnerSlots()} this never falls back to slot 0: a node with no cluster
     * ownership does not "serve" its always-initialized fallback slot. When the cluster is disabled every slot is
     * served, preserving plain master-slave replication behavior.
     *
     * @param innerSlot the inner slot index
     * @return true if the cluster is disabled, or this node's shard owns the inner slot's client-slot block
     */
    public boolean isInnerSlotOwnedByMySelfShard(short innerSlot) {
        if (!ConfForGlobal.clusterEnabled || multiShard == null) {
            return true;
        }
        var mySelf = multiShard.getTopologyService().current().mySelf();
        if (mySelf == null || mySelf.slotRanges().isEmpty()) {
            return false;
        }
        return innerSlotsForClientSlotRanges(mySelf.slotRanges()).contains(innerSlot);
    }

    /**
     * Resolves a list of client-slot ranges to the inner slot indexes they cover. Each inner slot owns a contiguous
     * block of {@link MultiShard#TO_CLIENT_SLOT_NUMBER} / {@link ConfForGlobal#slotNumber} client slots, so only
     * client-slot boundaries aligned to that block size map to a real inner slot.
     *
     * @param ranges the client-slot ranges to map
     * @return a sorted set of inner slot indexes covered by the given ranges
     */
    public static @NotNull TreeSet<Short> innerSlotsForClientSlotRanges(@NotNull List<SlotRange> ranges) {
        var slots = new TreeSet<Short>();
        var step = MultiShard.TO_CLIENT_SLOT_NUMBER / ConfForGlobal.slotNumber;
        for (var range : ranges) {
            var firstBoundary = ((range.getBegin() + step - 1) / step) * step;
            for (int toClientSlot = firstBoundary; toClientSlot <= range.getEnd(); toClientSlot += step) {
                slots.add(MultiShard.asInnerSlotByToClientSlot(toClientSlot));
            }
        }
        return slots;
    }

    /**
     * Re-initialises every initialised slot after the cluster topology changed: clears each slot's global
     * metrics collector and re-applies the first slot's dyn config. The synchronous init-time path — used
     * before any slot worker event loop is bound, where the calling thread owns every slot.
     *
     * @throws IOException if an I/O error occurs during reinitialization
     */
    public void initSlotsAgainAfterMultiShardLoadedOrChanged() throws IOException {
        for (var oneSlot : initializedOneSlots()) {
            oneSlot.clearGlobalMetricsCollect();
        }

        var firstOneSlot = firstOneSlot();
        if (firstOneSlot != null) {
            applyFirstSlotDynConfig(firstOneSlot);
        }
    }

    /**
     * Async twin of {@link #initSlotsAgainAfterMultiShardLoadedOrChanged()} for the writer thread: fans the
     * re-initialisation out to each slot's owner via {@link SlotHub#invokeAllFuture}, so no foreign slot's
     * metrics or dyn config is ever touched from the calling thread. {@code firstOneSlot()} is resolved once,
     * lock-free from the published {@code TopologySnapshot}, on the calling thread before the fan-out.
     *
     * @return a future completing when every slot owner ran its part
     */
    public CompletableFuture<Void> initSlotsAgainAfterMultiShardLoadedOrChangedAsync() {
        var slots = initializedSlotNumbers();
        if (slots.isEmpty()) {
            // no initialised slot — first is provably null, nothing to fan out
            return CompletableFuture.completedFuture(null);
        }

        var first = firstOneSlot();
        short firstSlot = first == null ? NO_FIRST_SLOT : first.slot();
        return SlotHub.invokeAllFuture(slots, ShardServices.unbound(), ctx -> {
            ctx.slot().clearGlobalMetricsCollect();
            if (ctx.slot().slot() == firstSlot) {
                applyFirstSlotDynConfig(ctx.slot());
            }
            return null;
        }).thenApply(r -> null);
    }

    /**
     * Applies the init dyn config items to the first slot and re-arms its global metrics collector. Null
     * tolerant: with no first slot there is no dyn config target (preserving the old skip behaviour).
     *
     * @param first the first slot, or null when the topology assigns this node nothing
     * @throws IOException if writing the dyn config fails
     */
    void applyFirstSlotDynConfig(@Nullable OneSlot first) throws IOException {
        if (first == null) {
            return;
        }
        first.addGlobalMetricsCollect();

        if (!ConfForGlobal.initDynConfigItems.isEmpty()) {
            for (var entry : ConfForGlobal.initDynConfigItems.entrySet()) {
                first.getDynConfig().update(entry.getKey(), entry.getValue());
            }
        }
    }

    /**
     * Reloads WAL files lazily for all initialized slots.
     *
     * @return true if all WAL reads were successful, false otherwise
     */
    public boolean walLazyRead() {
        var beginT = System.currentTimeMillis();
        var slots = initializedOneSlots();
        CompletableFuture<Boolean>[] fArray = new CompletableFuture[slots.size()];
        for (int i = 0; i < slots.size(); i++) {
            var oneSlot = slots.get(i);
            fArray[i] = oneSlot.walLazyReadFromFile();
        }

        log.info("Wait for all slots wal read from file done");
        var isEveryOk = awaitAllFutures(fArray, "wal read from file");
        var endT = System.currentTimeMillis();
        log.info("All slots wal read from file done, cost={}ms, ok={}", endT - beginT, isEveryOk);
        return isEveryOk;
    }

    /**
     * Runs startup integrity checks across all initialized slots.
     *
     * @return true if all slot init check ok, false otherwise
     */
    public boolean initCheck() {
        var beginT = System.currentTimeMillis();
        var slots = initializedOneSlots();
        CompletableFuture<Integer>[] fArray = new CompletableFuture[slots.size()];
        for (int i = 0; i < slots.size(); i++) {
            var oneSlot = slots.get(i);
            fArray[i] = oneSlot.initCheck();
        }

        log.info("Wait for all slots init check");
        var isEveryOk = awaitAllFutures(fArray, "init check");
        var endT = System.currentTimeMillis();
        log.info("All slots init check done, cost={}ms, ok={}", endT - beginT, isEveryOk);
        return isEveryOk;
    }

    /**
     * Warms up key-bucket caches across all initialized slots.
     *
     * @return true if warm up was successful for all slots, false otherwise
     */
    public boolean warmUp() {
        var beginT = System.currentTimeMillis();
        var slots = initializedOneSlots();
        CompletableFuture<Integer>[] fArray = new CompletableFuture[slots.size()];
        for (int i = 0; i < slots.size(); i++) {
            var oneSlot = slots.get(i);
            fArray[i] = oneSlot.warmUp();
        }

        log.info("Wait for all slots key buckets read from file done");
        var isEveryOk = awaitAllFutures(fArray, "key buckets warm up");
        var endT = System.currentTimeMillis();
        log.info("All slots key buckets read from file done, cost={}ms, ok={}", endT - beginT, isEveryOk);
        return isEveryOk;
    }

    static boolean awaitAllFutures(CompletableFuture<?>[] fArray, String opName) {
        try {
            CompletableFuture.allOf(fArray).join();
        } catch (CompletionException e) {
            log.error("Slot {} failed", opName, e);
        }

        for (var f : fArray) {
            if (f.isCompletedExceptionally()) {
                return false;
            }
        }
        return true;
    }

    private boolean isHashSaveMemberTogether;

    /**
     * Returns whether hash members are stored together.
     *
     * @return true if hash saving is set to save members together, false otherwise
     */
    public boolean getIsHashSaveMemberTogether() {
        return isHashSaveMemberTogether;
    }

    /**
     * Sets whether hash members are stored together. Test only.
     *
     * @param hashSaveMemberTogether the flag value to set
     */
    @TestOnly
    public void setHashSaveMemberTogether(boolean hashSaveMemberTogether) {
        isHashSaveMemberTogether = hashSaveMemberTogether;
    }

    private boolean isDebugMode = false;

    /**
     * Returns whether debug mode is enabled.
     *
     * @return true if in debug mode, false otherwise
     */
    public boolean isDebugMode() {
        return isDebugMode;
    }

    /**
     * Enables debug mode for this instance and all owned slots.
     */
    public void debugMode() {
        isDebugMode = true;
        for (var oneSlot : initializedOneSlots()) {
            oneSlot.debugMode();
        }
    }

    /**
     * Rebinds a slot's ownership guard to the given thread ID. Test only; production binds owners at startup.
     *
     * @param slot     the index of the slot
     * @param threadId the new thread ID to set
     */
    @TestOnly
    public void fixSlotThreadId(short slot, long threadId) {
        oneSlots[slot].setOwner(ShardOwner.forTestThreadId(0, threadId));
        log.warn("Fix slot thread id, s={}, tid={}", slot, threadId);
    }

    /**
     * Returns the first slot owned by the current thread.
     *
     * @return the first OneSlot associated with the current thread
     * @throws IllegalStateException if no slot is associated with the current thread
     */
    public OneSlot currentThreadFirstOneSlot() {
        for (var oneSlot : initializedOneSlots()) {
            if (oneSlot.isOwnedByCurrentThread()) {
                return oneSlot;
            }
        }
        throw new IllegalStateException("No one slot for current thread");
    }

    /**
     * Gets all the slots that are owned by the current thread, one slot worker thread owns all of its slots.
     *
     * @return the slots owned by the current thread
     */
    public ArrayList<OneSlot> currentThreadSlots() {
        var list = new ArrayList<OneSlot>();
        for (var oneSlot : initializedOneSlots()) {
            if (oneSlot.isOwnedByCurrentThread()) {
                list.add(oneSlot);
            }
        }
        return list;
    }

    /**
     * Returns the first slot assigned to handle client requests.
     *
     * @return the first OneSlot to handle client requests, or null if not found
     */
    public @Nullable OneSlot firstOneSlot() {
        // for unit test
        if (oneSlots == null) {
            return null;
        }

        if (!ConfForGlobal.clusterEnabled) {
            return oneSlots[0];
        }

        var topologyService = multiShard == null ? null : multiShard.getTopologyService();
        var toClientSlot = topologyService == null ? null : topologyService.current().firstToClientSlot();
        return getInnerOneSlotByToClientSlot(toClientSlot);
    }

    /**
     * Returns the last slot owned by this instance (in cluster mode, the last to-client slot).
     *
     * @return the last one slot, or null if not owned
     */
    public @Nullable OneSlot lastOneSlot() {
        if (!ConfForGlobal.clusterEnabled) {
            return oneSlots[oneSlots.length - 1];
        }

        var topologyService = multiShard == null ? null : multiShard.getTopologyService();
        var toClientSlot = topologyService == null ? null : topologyService.current().lastToClientSlot();
        return getInnerOneSlotByToClientSlot(toClientSlot);
    }

    /**
     * Returns the slot following the given slot index.
     *
     * @param slot the current slot index
     * @return the next one slot, or null if there is none
     */
    public @Nullable OneSlot nextOneSlot(short slot) {
        if (!ConfForGlobal.clusterEnabled) {
            if (slot < 0 || slot + 1 >= oneSlots.length) {
                return null;
            }
            return oneSlots[slot + 1];
        }

        var eachInnerSlotChargeToClientSlotNumber = MultiShard.TO_CLIENT_SLOT_NUMBER / ConfForGlobal.slotNumber;
        var topologyService = multiShard == null ? null : multiShard.getTopologyService();
        var toClientSlotNext = topologyService == null ? null
                : topologyService.current().nextToClientSlot(slot * eachInnerSlotChargeToClientSlotNumber);
        if (toClientSlotNext == null) {
            return null;
        }
        return getInnerOneSlotByToClientSlot(toClientSlotNext);
    }

    @Nullable
    private OneSlot getInnerOneSlotByToClientSlot(Integer toClientSlot) {
        if (toClientSlot == null) {
            return null;
        }

        var slot = MultiShard.asInnerSlotByToClientSlot(toClientSlot);
        if (slot < 0 || oneSlots == null || slot >= oneSlots.length) {
            return null;
        }
        return oneSlots[slot];
    }

    private IndexHandlerPool indexHandlerPool;

    /**
     * Sets the index handler pool. Test only.
     *
     * @param indexHandlerPool the index handler pool
     */
    @TestOnly
    public void setIndexHandlerPool(IndexHandlerPool indexHandlerPool) {
        this.indexHandlerPool = indexHandlerPool;
    }

    /**
     * Returns the index handler pool.
     *
     * @return the IndexHandlerPool instance
     */
    public IndexHandlerPool getIndexHandlerPool() {
        return indexHandlerPool;
    }

    /**
     * Starts the index handler pool if it has not been started yet.
     *
     * @throws IOException if an I/O error occurs during startup
     */
    public void startIndexHandlerPool() throws IOException {
        if (this.indexHandlerPool != null) {
            return;
        }
        this.indexHandlerPool = new IndexHandlerPool(ConfForGlobal.indexWorkers, persistDir, persistConfig);
        this.indexHandlerPool.start();
    }

    private MultiShard multiShard;

    /**
     * Returns the multi-shard cluster metadata service.
     *
     * @return the MultiShard instance
     */
    public MultiShard getMultiShard() {
        return multiShard;
    }

    /**
     * Returns the topology service publishing the immutable cluster topology snapshot.
     *
     * @return the topology service, or null when no MultiShard exists yet
     */
    public @Nullable TopologyService getTopologyService() {
        var multiShard = this.multiShard;
        return multiShard != null ? multiShard.getTopologyService() : null;
    }

    private SocketInspector socketInspector;

    /**
     * Returns the socket inspector.
     *
     * @return the SocketInspector instance
     */
    public SocketInspector getSocketInspector() {
        return socketInspector;
    }

    /**
     * Sets the socket inspector.
     *
     * @param socketInspector the SocketInspector instance to set
     */
    public void setSocketInspector(@Nullable SocketInspector socketInspector) {
        this.socketInspector = socketInspector;
    }

    @TestOnly
    @Override
    public void cleanUp() {
        roleTransitionWriteFenced = false;
        if (multiShard != null) {
            multiShard.close();
        }
        for (var oneSlot : initializedOneSlots()) {
            oneSlot.setOwner(ShardOwner.forCurrentThread(0));
            oneSlot.cleanUp();
        }

        if (indexHandlerPool != null) {
            indexHandlerPool.cleanUp();
        }
    }

    /**
     * Resets all internal state to empty. Test only.
     */
    @TestOnly
    public void resetForTest() {
        oneSlots = new OneSlot[0];
        if (multiShard != null) {
            multiShard.close();
        }
        multiShard = null;
        persistDir = null;
        persistConfig = null;
        roleTransitionStore = null;
        roleTransitionWriteFenced = false;
        indexHandlerPool = null;

        // lazy-init cached state — must be cleared so a later test session does not construct
        // slots with stale worker bindings / task runnables from a previous session
        slotWorkersForSnowFlake = 0;
        slotNumber = 0;
        snowFlakes = null;
        binlogOn = false;
        slotWorkerEventloopArray = null;
        requestHandlerArray = null;
        slotWorkerOwners = null;
        slotTaskRunnables = null;
    }

    /**
     * Clears the owned slots array to empty. Test only.
     */
    @TestOnly
    public void clearOneSlotsForTest() {
        this.oneSlots = new OneSlot[0];
    }

    /**
     * Asynchronously cleans up all slot-owned persistence resources by submitting
     * cleanup work to each slot's owning eventloop thread. This avoids rewriting
     * {@code ShardOwner} and ensures resources are closed only after
     * the owning slot worker has drained in-flight work.
     *
     * @return a {@link CompletableFuture} that completes when all slot cleanups are done
     */
    public CompletableFuture<Void> cleanUpAsync() {
        // Called from MultiWorkerServer.onStop on the launcher thread, i.e. off-reactor, fanning out to
        // every slot-worker loop: invokeAllFuture is the off-reactor primitive, and its CompletableFuture
        // aggregation is thread-safe across those loops (Promises.all is reactor-confined).
        return SlotHub.invokeAllFuture(initializedSlotNumbers(), ShardServices.unbound(), ctx -> {
            ctx.slot().cleanUp();
            return null;
        }).thenApply(r -> {
            if (indexHandlerPool != null) {
                indexHandlerPool.cleanUp();
            }
            return null;
        });
    }
}
