package io.velo.repl.v2;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.velo.HostAndPort;
import io.velo.NeedCleanUp;
import io.velo.repl.RoleTransitionState;

/**
 * Node-level replication role controller for Velo Replication v2.
 *
 * <p>Replaces the ZooKeeper-based v1 leader selector with a zero-ZooKeeper, 2-phase
 * {@link RoleTransitionState} state machine ({@code PREPARING -> PREPARED -> COMMITTING -> STABLE})
 * with node-wide write fencing, startup crash recovery, {@code FAILED_FENCED} same-direction
 * retry, and per-slot dual-role cluster migration hooks ({@link #attachUpstream} /
 * {@link #detachUpstream}).
 */
public class RoleController implements NeedCleanUp {
    private static final Logger log = LoggerFactory.getLogger(RoleController.class);

    /** Failover state string when no failover or role transition is active. */
    public static final String NO_FAILOVER = "no-failover";
    /** Failover state string while a promotion to master is executing. */
    public static final String FAILOVER_PROMOTION_IN_PROGRESS = "promotion-in-progress";
    /** Failover state string while waiting for replica synchronization. */
    public static final String FAILOVER_WAITING_FOR_SYNC = "waiting-for-sync";
    /** Failover state string while demoting to slave. */
    public static final String FAILOVER_WAITING_FOR_PROMOTION = "waiting-for-promotion";
    /** Failover state string when a commit-phase failure left the node write-fenced. */
    public static final String FAILOVER_FAILED_FENCED = "failed-fenced";

    /** Node-level replication role. */
    public enum Role {
        MASTER,
        SLAVE
    }

    /**
     * Slot-level operations required by {@link RoleController}.
     *
     * <p>Decouples the 2-phase role transition state machine from {@code LocalPersist} / {@code OneSlot}
     * so transitions can be unit-tested deterministically in isolation.
     */
    public interface SlotRoleOperations {
        /**
         * Returns the ordered array of initialized slot indices owned by this node.
         *
         * @return initialized slot indices
         */
        short[] initializedSlots();

        /**
         * Returns whether the given slot still requires promotion to master.
         *
         * <p>Implementations must return {@code true} whenever a slot still has an upstream session,
         * is marked readonly, or has {@code canRead == false}.
         *
         * @param slot slot index
         * @return {@code true} if the slot needs promotion
         */
        boolean needsPromotion(short slot);

        /**
         * Returns whether the given slot is already an active readonly replica of {@code (host, port)}
         * with no downstream replicas.
         *
         * @param slot slot index
         * @param host upstream host
         * @param port upstream port
         * @return {@code true} if the slot already matches the slave target
         */
        boolean isSlaveOf(short slot, @NotNull String host, int port);

        /**
         * Generates a non-zero 64-bit replication identifier for promotion rebase on the given slot.
         *
         * @param slot slot index
         * @return non-zero replication identifier
         */
        long generateNewReplId(short slot);

        /**
         * Dispatches a task onto the worker thread owning {@code slot}.
         *
         * @param slot slot index
         * @param task runnable to execute on the slot worker
         */
        void runOnSlot(short slot, @NotNull Runnable task);

        /**
         * Sets or clears the write fence on the given slot.
         *
         * @param slot   slot index
         * @param fenced {@code true} to fence writes, {@code false} to lift the fence
         */
        void fenceSlotWrites(short slot, boolean fenced);

        /**
         * Prepares the slot for master promotion by detaching upstream replication while keeping
         * the slot readonly until commit.
         *
         * @param slot slot index
         */
        void prepareSlotForMaster(short slot);

        /**
         * Commits the slot as master by rebasing its sequence binlog to {@code newReplId} and
         * enabling writes and reads.
         *
         * @param slot      slot index
         * @param newReplId non-zero replication identifier persisted for this epoch
         */
        void commitSlotAsMaster(short slot, long newReplId);

        /**
         * Prepares the slot for demotion to slave by closing all downstream sessions and marking
         * the slot readonly and unreadable until catch-up completes.
         *
         * @param slot slot index
         */
        void prepareSlotForSlave(short slot);

        /**
         * Commits the slot as a slave of {@code (host, port)}.
         *
         * @param slot slot index
         * @param host upstream host
         * @param port upstream port
         */
        void commitSlotAsSlave(short slot, @NotNull String host, int port);

        /**
         * Attaches an upstream replication session for dual-role cluster migration on a single slot
         * without disturbing downstream replicas.
         *
         * @param slot slot index
         * @param host upstream host
         * @param port upstream port
         */
        void attachSlotUpstream(short slot, @NotNull String host, int port);

        /**
         * Detaches the dual-role migration upstream session on a single slot and restores normal
         * master readability/writability while preserving downstream replicas.
         *
         * @param slot slot index
         */
        void detachSlotUpstream(short slot);

        /**
         * Performs best-effort cleanup on a prepared slot when a transition aborts before commit: restores the
         * slot to the role the transition started from.
         *
         * @param slot             slot index
         * @param failedTargetRole target role of the aborted transition
         * @param priorRole        role and upstream recorded when the transition began, or null when unknown
         */
        void rollbackSlotOnAbort(short slot, @NotNull RoleTransitionState.TargetRole failedTargetRole,
                                 @Nullable RoleTransitionState.PriorRole priorRole);

        /**
         * Checks whether {@code (host, port)} refers to this node's own listen or announced address.
         *
         * @param host target host
         * @param port target port
         * @return {@code true} if the address belongs to this node
         */
        boolean isSelfAddress(@NotNull String host, int port);

        /**
         * Returns the node persistence directory used for durable {@link RoleTransitionState} storage.
         *
         * @return persistence directory
         */
        @NotNull
        File persistDir();
    }

    @FunctionalInterface
    private interface SlotTask {
        void run(short slot) throws Exception;
    }

    private static RoleController instance = new RoleController();

    /**
     * Returns the process-wide singleton {@link RoleController}.
     *
     * @return the singleton controller
     */
    public static synchronized @NotNull RoleController getInstance() {
        return instance;
    }

    /**
     * Replaces the singleton instance for tests.
     *
     * @param controller replacement controller, or {@code null} to install a fresh unconfigured controller
     */
    @TestOnly
    public static synchronized void setInstanceForTest(@Nullable RoleController controller) {
        instance = controller != null ? controller : new RoleController();
    }

    /**
     * Resets the singleton instance to a fresh unconfigured controller for tests.
     */
    @TestOnly
    public static synchronized void resetForTest() {
        instance = new RoleController();
    }

    private record RoleSnapshot(@NotNull Role role, @Nullable HostAndPort masterEndpoint) {
    }

    private final Object transitionLock = new Object();

    private @Nullable SlotRoleOperations ops;
    private @Nullable RoleTransitionState.Store store;

    private volatile @NotNull RoleSnapshot roleSnapshot = new RoleSnapshot(Role.MASTER, null);
    private volatile boolean writeFenced;
    private volatile @NotNull String masterFailoverState = NO_FAILOVER;
    private volatile @Nullable RoleTransitionState currentTransitionState;
    private volatile boolean inProgress;
    private long lastEpoch;

    private RoleController() {
    }

    /**
     * Creates an isolated {@link RoleController} backed by the given slot operations.
     *
     * @param ops slot operations implementation
     */
    public RoleController(@NotNull SlotRoleOperations ops) {
        configure(ops);
    }

    /**
     * Configures or reconfigures the slot operations and durable transition store backing this controller.
     *
     * @param ops slot operations implementation
     */
    public void configure(@NotNull SlotRoleOperations ops) {
        Objects.requireNonNull(ops, "ops must not be null");
        var persistDir = Objects.requireNonNull(ops.persistDir(), "persistDir must not be null");
        synchronized (transitionLock) {
            if (inProgress) {
                throw new IllegalStateException("Cannot configure RoleController while a role transition is in progress");
            }
            this.ops = ops;
            this.store = new RoleTransitionState.Store(persistDir);
            this.currentTransitionState = null;
            this.lastEpoch = 0L;
        }
    }

    /**
     * Exposes the underlying durable transition store for failure-injection tests.
     *
     * @return the durable transition store, or {@code null} if not configured
     */
    @TestOnly
    public @Nullable RoleTransitionState.Store getTransitionStoreForTest() {
        synchronized (transitionLock) {
            return store;
        }
    }

    /**
     * Promotes this node to master without forcing past a conflicting fenced transition.
     *
     * @param cb callback invoked with {@code null} on success or the failure exception
     */
    public void promoteToMaster(@Nullable Consumer<Exception> cb) {
        promoteToMaster(false, cb);
    }

    /**
     * Promotes this node to master using the 2-phase {@link RoleTransitionState} protocol.
     *
     * @param force if {@code true}, allows overriding a conflicting {@code FAILED_FENCED} transition
     * @param cb    callback invoked with {@code null} on success or the failure exception
     */
    public void promoteToMaster(boolean force, @Nullable Consumer<Exception> cb) {
        SlotRoleOperations slotOps = null;
        RoleTransitionState.Store transitionStore = null;
        short[] allSlots = null;
        String prevFailoverState = null;
        RoleTransitionState stateToResumeCommit = null;
        RoleTransitionState initialState = null;
        boolean wasFenced = false;
        boolean immediateDone = false;
        Exception immediateError = null;

        synchronized (transitionLock) {
            if (ops == null || store == null) {
                immediateDone = true;
                immediateError = new IllegalStateException("RoleController SlotRoleOperations not configured");
            } else if (inProgress) {
                immediateDone = true;
                immediateError = new IllegalStateException("Role transition already in progress");
            } else {
                slotOps = ops;
                transitionStore = store;
                RoleTransitionState pending = null;
                try {
                    pending = loadPendingStateLocked(transitionStore);
                } catch (IOException ex) {
                    applyWriteFence(slotOps, slotOps.initializedSlots(), true);
                    masterFailoverState = FAILOVER_FAILED_FENCED;
                    immediateDone = true;
                    immediateError = ex;
                }

                if (!immediateDone) {
                    if (isNonTerminal(pending)
                            && !matchesDirection(pending, RoleTransitionState.TargetRole.MASTER, "", 0)
                            && !force) {
                        immediateDone = true;
                        immediateError = new IllegalStateException(
                                "Cannot promote to MASTER while transition epoch=" + pending.epoch()
                                        + " is " + pending.phase() + " for " + pending.targetRole());
                    } else {
                        allSlots = slotOps.initializedSlots();
                        boolean hasActiveFencedState = writeFenced || isNonTerminal(pending);
                        wasFenced = hasActiveFencedState;

                        if (!hasActiveFencedState && roleSnapshot.role() == Role.MASTER && !anySlotNeedsPromotion(slotOps, allSlots)) {
                            masterFailoverState = NO_FAILOVER;
                            immediateDone = true;
                        } else {
                            prevFailoverState = masterFailoverState;
                            inProgress = true;
                            masterFailoverState = FAILOVER_PROMOTION_IN_PROGRESS;

                            if (pending != null
                                    && isCommitResumablePhase(pending.phase())
                                    && matchesDirection(pending, RoleTransitionState.TargetRole.MASTER, "", 0)
                                    && allSlotsPrepared(allSlots, pending)) {
                                stateToResumeCommit = clearErrorAndSetPhase(pending, RoleTransitionState.Phase.COMMITTING);
                            } else {
                                var binlogTargets = new LinkedHashMap<Short, RoleTransitionState.BinlogTarget>(allSlots.length);
                                for (short slot : allSlots) {
                                    long newReplId;
                                    try {
                                        newReplId = slotOps.generateNewReplId(slot);
                                    } catch (RuntimeException ex) {
                                        inProgress = false;
                                        masterFailoverState = prevFailoverState;
                                        immediateDone = true;
                                        immediateError = ex;
                                        break;
                                    }
                                    if (newReplId == 0L) {
                                        inProgress = false;
                                        masterFailoverState = prevFailoverState;
                                        immediateDone = true;
                                        immediateError = new IllegalStateException(
                                                "Generated replId must be non-zero for slot=" + slot);
                                        break;
                                    }
                                    binlogTargets.put(slot, new RoleTransitionState.BinlogTarget(0, newReplId));
                                }
                                if (!immediateDone) {
                                    long epoch = nextEpochLocked(pending);
                                    initialState = RoleTransitionState.begin(
                                            epoch, RoleTransitionState.TargetRole.MASTER, "", 0, binlogTargets,
                                            currentPriorRole());
                                }
                            }
                        }
                    }
                }
            }
        }

        if (immediateDone) {
            notifyCallback(cb, immediateError);
            return;
        }

        if (stateToResumeCommit != null) {
            resumeCommitFromFenced(slotOps, transitionStore, allSlots, stateToResumeCommit, cb);
        } else {
            runTwoPhaseTransition(slotOps, transitionStore, allSlots, Objects.requireNonNull(initialState),
                    Objects.requireNonNull(prevFailoverState), wasFenced, cb);
        }
    }

    /**
     * Demotes this node to a slave of {@code (host, port)} without forcing past a conflicting fenced transition.
     *
     * @param host upstream master host
     * @param port upstream master port
     * @param cb   callback invoked with {@code null} on success or the failure exception
     */
    public void demoteToSlave(@Nullable String host, int port, @Nullable Consumer<Exception> cb) {
        demoteToSlave(host, port, false, cb);
    }

    /**
     * Demotes this node to a slave of {@code (host, port)} using the 2-phase {@link RoleTransitionState} protocol.
     *
     * @param host  upstream master host
     * @param port  upstream master port
     * @param force if {@code true}, allows overriding a conflicting {@code FAILED_FENCED} transition
     * @param cb    callback invoked with {@code null} on success or the failure exception
     */
    public void demoteToSlave(@Nullable String host, int port, boolean force, @Nullable Consumer<Exception> cb) {
        SlotRoleOperations slotOps = null;
        RoleTransitionState.Store transitionStore = null;
        short[] allSlots = null;
        String prevFailoverState = null;
        RoleTransitionState stateToResumeCommit = null;
        RoleTransitionState initialState = null;
        boolean wasFenced = false;
        boolean immediateDone = false;
        Exception immediateError = null;

        synchronized (transitionLock) {
            if (ops == null || store == null) {
                immediateDone = true;
                immediateError = new IllegalStateException("RoleController SlotRoleOperations not configured");
            } else {
                slotOps = ops;
                transitionStore = store;
                var validationErr = validateUpstreamTarget(slotOps, host, port);
                if (validationErr != null) {
                    immediateDone = true;
                    immediateError = validationErr;
                } else if (inProgress) {
                    immediateDone = true;
                    immediateError = new IllegalStateException("Role transition already in progress");
                } else {
                    RoleTransitionState pending = null;
                    try {
                        pending = loadPendingStateLocked(transitionStore);
                    } catch (IOException ex) {
                        applyWriteFence(slotOps, slotOps.initializedSlots(), true);
                        masterFailoverState = FAILOVER_FAILED_FENCED;
                        immediateDone = true;
                        immediateError = ex;
                    }

                    if (!immediateDone) {
                        var validHost = Objects.requireNonNull(host);
                        if (isNonTerminal(pending)
                                && !matchesDirection(pending, RoleTransitionState.TargetRole.SLAVE, validHost, port)
                                && !force) {
                            immediateDone = true;
                            immediateError = new IllegalStateException(
                                    "Cannot demote to SLAVE " + validHost + ":" + port + " while transition epoch="
                                            + pending.epoch() + " is " + pending.phase() + " for "
                                            + pending.targetRole());
                        } else {
                            allSlots = slotOps.initializedSlots();
                            boolean hasActiveFencedState = writeFenced || isNonTerminal(pending);
                            wasFenced = hasActiveFencedState;

                            var currentSnapshot = roleSnapshot;
                            var currentMaster = currentSnapshot.masterEndpoint();
                            if (!hasActiveFencedState
                                    && currentSnapshot.role() == Role.SLAVE
                                    && currentMaster != null
                                    && validHost.equals(currentMaster.host)
                                    && port == currentMaster.port
                                    && allSlotsSlaveOf(slotOps, allSlots, validHost, port)) {
                                masterFailoverState = NO_FAILOVER;
                                immediateDone = true;
                            } else {
                                prevFailoverState = masterFailoverState;
                                inProgress = true;
                                masterFailoverState = FAILOVER_WAITING_FOR_PROMOTION;

                                if (pending != null
                                        && isCommitResumablePhase(pending.phase())
                                        && matchesDirection(pending, RoleTransitionState.TargetRole.SLAVE, validHost, port)
                                        && allSlotsPrepared(allSlots, pending)) {
                                    stateToResumeCommit = clearErrorAndSetPhase(pending, RoleTransitionState.Phase.COMMITTING);
                                } else {
                                    long epoch = nextEpochLocked(pending);
                                    initialState = RoleTransitionState.begin(
                                            epoch, RoleTransitionState.TargetRole.SLAVE, validHost, port, Map.of(),
                                            currentPriorRole());
                                }
                            }
                        }
                    }
                }
            }
        }

        if (immediateDone) {
            notifyCallback(cb, immediateError);
            return;
        }

        if (stateToResumeCommit != null) {
            resumeCommitFromFenced(slotOps, transitionStore, allSlots, stateToResumeCommit, cb);
        } else {
            runTwoPhaseTransition(slotOps, transitionStore, allSlots, Objects.requireNonNull(initialState),
                    Objects.requireNonNull(prevFailoverState), wasFenced, cb);
        }
    }

    /**
     * Resumes or aborts any unfinished durable {@link RoleTransitionState} on node startup.
     *
     * @param cb callback invoked with {@code null} on clean convergence/abort or an exception if fenced
     */
    public void resumePendingRoleTransition(@Nullable Consumer<Exception> cb) {
        SlotRoleOperations slotOps = null;
        RoleTransitionState.Store transitionStore = null;
        short[] allSlots = null;
        RoleTransitionState loaded = null;
        short[] slotsToReattach = null;
        String reattachHost = null;
        int reattachPort = 0;
        boolean immediateDone = false;
        Exception immediateError = null;

        synchronized (transitionLock) {
            if (ops == null || store == null) {
                immediateDone = true;
                immediateError = new IllegalStateException("RoleController SlotRoleOperations not configured");
            } else if (inProgress) {
                immediateDone = true;
                immediateError = new IllegalStateException("Role transition already in progress");
            } else {
                slotOps = ops;
                transitionStore = store;
                allSlots = slotOps.initializedSlots();

                try {
                    loaded = transitionStore.load();
                } catch (IOException ex) {
                    applyWriteFence(slotOps, allSlots, true);
                    masterFailoverState = FAILOVER_FAILED_FENCED;
                    immediateDone = true;
                    immediateError = ex;
                }

                if (!immediateDone) {
                    if (loaded != null) {
                        currentTransitionState = loaded;
                        lastEpoch = Math.max(lastEpoch, loaded.epoch());
                    }

                    if (loaded == null) {
                        applyWriteFence(slotOps, allSlots, false);
                        masterFailoverState = NO_FAILOVER;
                        immediateDone = true;
                    } else if (loaded.phase() == RoleTransitionState.Phase.ABORTED) {
                        var priorRole = loaded.priorRole();
                        applyPriorRoleState(priorRole);
                        if (priorRole != null && priorRole.role() == RoleTransitionState.TargetRole.SLAVE) {
                            reattachHost = priorRole.upstreamHost();
                            reattachPort = priorRole.upstreamPort();
                            slotsToReattach = slotsNotSlaveOf(slotOps, allSlots, reattachHost, reattachPort);
                        }
                        if (slotsToReattach != null && slotsToReattach.length > 0) {
                            inProgress = true;
                            applyWriteFence(slotOps, allSlots, true);
                        } else {
                            applyWriteFence(slotOps, allSlots, false);
                            masterFailoverState = NO_FAILOVER;
                            immediateDone = true;
                        }
                    } else if (loaded.phase() == RoleTransitionState.Phase.STABLE) {
                        applyStableRoleState(loaded);
                        if (loaded.targetRole() == RoleTransitionState.TargetRole.SLAVE
                                && loaded.upstreamHost() != null
                                && !loaded.upstreamHost().isBlank()
                                && loaded.upstreamPort() > 0) {
                            reattachHost = loaded.upstreamHost();
                            reattachPort = loaded.upstreamPort();
                            slotsToReattach = slotsNotSlaveOf(slotOps, allSlots, reattachHost, reattachPort);
                        }
                        if (slotsToReattach != null && slotsToReattach.length > 0) {
                            inProgress = true;
                            applyWriteFence(slotOps, allSlots, true);
                        } else {
                            applyWriteFence(slotOps, allSlots, false);
                            masterFailoverState = NO_FAILOVER;
                            immediateDone = true;
                        }
                    } else if (loaded.phase() == RoleTransitionState.Phase.FAILED_FENCED) {
                        applyWriteFence(slotOps, allSlots, true);
                        masterFailoverState = FAILOVER_FAILED_FENCED;
                        var msg = "Role transition is FAILED_FENCED for epoch=" + loaded.epoch()
                                + (loaded.error() != null ? ": " + loaded.error() : "");
                        immediateDone = true;
                        immediateError = new IllegalStateException(msg);
                    } else {
                        inProgress = true;
                        applyWriteFence(slotOps, allSlots, true);
                    }
                }
            }
        }

        if (immediateDone) {
            notifyCallback(cb, immediateError);
            return;
        }

        var loadedState = Objects.requireNonNull(loaded);
        if (loadedState.phase() == RoleTransitionState.Phase.STABLE
                || loadedState.phase() == RoleTransitionState.Phase.ABORTED) {
            reattachStableSlaveSlots(slotOps, allSlots, Objects.requireNonNull(slotsToReattach),
                    Objects.requireNonNull(reattachHost), reattachPort, cb);
            return;
        }
        if (loadedState.phase() == RoleTransitionState.Phase.PREPARING) {
            rollbackInterruptedPreparingOnStartup(slotOps, transitionStore, allSlots, loadedState, cb);
            return;
        }

        // PREPARED or COMMITTING: drive commit to completion for remaining uncommitted slots
        masterFailoverState = loadedState.targetRole() == RoleTransitionState.TargetRole.MASTER
                ? FAILOVER_PROMOTION_IN_PROGRESS
                : FAILOVER_WAITING_FOR_PROMOTION;
        var committingState = loadedState.phase() == RoleTransitionState.Phase.COMMITTING
                ? loadedState
                : clearErrorAndSetPhase(loadedState, RoleTransitionState.Phase.COMMITTING);
        resumeCommitFromFenced(slotOps, transitionStore, allSlots, committingState, cb);
    }

    /**
     * Attaches an upstream replication session to a single slot for dual-role cluster migration
     * without changing the node-level {@link Role} or disturbing downstream replicas.
     *
     * @param slot slot index
     * @param host upstream host
     * @param port upstream port
     * @param cb   callback invoked with {@code null} on success or the failure exception
     */
    public void attachUpstream(short slot, @Nullable String host, int port, @Nullable Consumer<Exception> cb) {
        SlotRoleOperations slotOps = null;
        Exception immediateError = null;
        synchronized (transitionLock) {
            if (ops == null) {
                immediateError = new IllegalStateException("RoleController SlotRoleOperations not configured");
            } else {
                slotOps = ops;
                var validationErr = validateUpstreamTarget(slotOps, host, port);
                if (validationErr != null) {
                    immediateError = validationErr;
                } else if (writeFenced || inProgress) {
                    immediateError = new IllegalStateException(
                            "Cannot attach upstream while node is write-fenced or transitioning");
                }
            }
        }

        if (immediateError != null) {
            notifyCallback(cb, immediateError);
            return;
        }

        var finalSlotOps = Objects.requireNonNull(slotOps);
        var validHost = Objects.requireNonNull(host);
        dispatchSingleSlot(finalSlotOps, slot, () -> {
            if (isWriteFenced() || isTransitionInProgress()) {
                throw new IllegalStateException("Cannot attach upstream while node is write-fenced or transitioning");
            }
            finalSlotOps.attachSlotUpstream(slot, validHost, port);
        }, cb);
    }

    /**
     * Detaches the dual-role migration upstream session on a single slot without changing the
     * node-level {@link Role} or disturbing downstream replicas.
     *
     * @param slot slot index
     * @param cb   callback invoked with {@code null} on success or the failure exception
     */
    public void detachUpstream(short slot, @Nullable Consumer<Exception> cb) {
        SlotRoleOperations slotOps = null;
        Exception immediateError = null;
        synchronized (transitionLock) {
            if (ops == null) {
                immediateError = new IllegalStateException("RoleController SlotRoleOperations not configured");
            } else {
                slotOps = ops;
                if (writeFenced || inProgress) {
                    immediateError = new IllegalStateException(
                            "Cannot detach upstream while node is write-fenced or transitioning");
                }
            }
        }

        if (immediateError != null) {
            notifyCallback(cb, immediateError);
            return;
        }

        var finalSlotOps = Objects.requireNonNull(slotOps);
        dispatchSingleSlot(finalSlotOps, slot, () -> {
            if (isWriteFenced() || isTransitionInProgress()) {
                throw new IllegalStateException("Cannot detach upstream while node is write-fenced or transitioning");
            }
            finalSlotOps.detachSlotUpstream(slot);
        }, cb);
    }

    /**
     * Returns the current node-level role.
     *
     * @return {@link Role#MASTER} or {@link Role#SLAVE}
     */
    public @NotNull Role role() {
        return roleSnapshot.role();
    }

    /**
     * Returns whether this node's current role is {@link Role#MASTER}.
     *
     * @return {@code true} if master
     */
    public boolean isMaster() {
        return roleSnapshot.role() == Role.MASTER;
    }

    /**
     * Returns whether this node's current role is {@link Role#SLAVE}.
     *
     * @return {@code true} if slave
     */
    public boolean isSlave() {
        return roleSnapshot.role() == Role.SLAVE;
    }

    /**
     * Returns whether node-wide writes are currently fenced by an active or failed role transition.
     *
     * @return {@code true} if write-fenced
     */
    public boolean isWriteFenced() {
        return writeFenced;
    }

    /**
     * Returns the current upstream master host when in {@link Role#SLAVE}, or {@code null} when master.
     *
     * @return master host or {@code null}
     */
    public @Nullable String masterHost() {
        var endpoint = roleSnapshot.masterEndpoint();
        return endpoint != null ? endpoint.host : null;
    }

    /**
     * Returns the current upstream master port when in {@link Role#SLAVE}, or {@code 0} when master.
     *
     * @return master port or {@code 0}
     */
    public int masterPort() {
        var endpoint = roleSnapshot.masterEndpoint();
        return endpoint != null ? endpoint.port : 0;
    }

    /**
     * Returns the current upstream master endpoint when in {@link Role#SLAVE}, or {@code null} when master.
     *
     * @return master {@link HostAndPort} or {@code null}
     */
    public @Nullable HostAndPort masterHostAndPort() {
        return roleSnapshot.masterEndpoint();
    }

    /**
     * Returns the current Sentinel-compatible {@code master_failover_state} string.
     *
     * @return failover state string
     */
    public @NotNull String masterFailoverState() {
        return masterFailoverState;
    }

    /**
     * Updates the Sentinel-compatible {@code master_failover_state} string.
     *
     * @param state non-null failover state string
     */
    public void setMasterFailoverState(@NotNull String state) {
        this.masterFailoverState = Objects.requireNonNull(state, "state must not be null");
    }

    /**
     * Returns the most recently persisted or loaded {@link RoleTransitionState}, or {@code null} if none.
     *
     * @return current transition state or {@code null}
     */
    public @Nullable RoleTransitionState currentTransitionState() {
        return currentTransitionState;
    }

    /**
     * Returns whether a node-level role transition is currently executing.
     *
     * @return {@code true} if a transition is active
     */
    public boolean isTransitionInProgress() {
        return inProgress;
    }

    @Override
    public void cleanUp() {
        synchronized (transitionLock) {
            inProgress = false;
            writeFenced = false;
            masterFailoverState = NO_FAILOVER;
        }
    }

    private void runTwoPhaseTransition(@NotNull SlotRoleOperations slotOps,
                                       @NotNull RoleTransitionState.Store transitionStore,
                                       short[] allSlots,
                                       @NotNull RoleTransitionState initialState,
                                       @NotNull String prevFailoverState,
                                       boolean wasFenced,
                                       @Nullable Consumer<Exception> cb) {
        try {
            synchronized (transitionLock) {
                transitionStore.save(initialState);
                currentTransitionState = initialState;
            }
        } catch (IOException ex) {
            synchronized (transitionLock) {
                inProgress = false;
                if (wasFenced) {
                    applyWriteFence(slotOps, allSlots, true);
                    masterFailoverState = FAILOVER_FAILED_FENCED;
                } else {
                    masterFailoverState = prevFailoverState;
                }
            }
            notifyCallback(cb, ex);
            return;
        }

        applyWriteFence(slotOps, allSlots, true);

        var attemptedInMemory = ConcurrentHashMap.<Short>newKeySet();
        var prepareError = new AtomicReference<Exception>();
        dispatchOnSlots(slotOps, allSlots, slot -> {
            attemptedInMemory.add(slot);
            if (initialState.targetRole() == RoleTransitionState.TargetRole.MASTER) {
                slotOps.prepareSlotForMaster(slot);
            } else {
                slotOps.prepareSlotForSlave(slot);
            }
            synchronized (transitionLock) {
                var current = Objects.requireNonNull(currentTransitionState);
                var updated = current.withPreparedSlot(slot);
                transitionStore.save(updated);
                currentTransitionState = updated;
            }
        }, prepareError, () -> onPrepareComplete(slotOps, transitionStore, allSlots, attemptedInMemory,
                prevFailoverState, wasFenced, prepareError.get(), cb));
    }

    private void onPrepareComplete(@NotNull SlotRoleOperations slotOps,
                                   @NotNull RoleTransitionState.Store transitionStore,
                                   short[] allSlots,
                                   @NotNull Set<Short> attemptedInMemory,
                                   @NotNull String prevFailoverState,
                                   boolean wasFenced,
                                   @Nullable Exception prepareFailure,
                                   @Nullable Consumer<Exception> cb) {
        if (prepareFailure != null) {
            abortBeforeCommit(slotOps, transitionStore, allSlots, attemptedInMemory,
                    prevFailoverState, wasFenced, prepareFailure, cb);
            return;
        }

        final RoleTransitionState prepared;
        try {
            synchronized (transitionLock) {
                var current = Objects.requireNonNull(currentTransitionState);
                prepared = current.withPhase(RoleTransitionState.Phase.PREPARED);
                transitionStore.save(prepared);
                currentTransitionState = prepared;
            }
        } catch (IOException ex) {
            abortBeforeCommit(slotOps, transitionStore, allSlots, attemptedInMemory,
                    prevFailoverState, wasFenced, ex, cb);
            return;
        }

        try {
            synchronized (transitionLock) {
                var committing = prepared.withPhase(RoleTransitionState.Phase.COMMITTING);
                transitionStore.save(committing);
                currentTransitionState = committing;
            }
        } catch (IOException ex) {
            // PREPARED barrier was already durably crossed; fence without rolling back so retry resumes commit.
            finishFailedFenced(transitionStore, ex, false, cb);
            return;
        }

        executeCommitPhase(slotOps, transitionStore, allSlots, allSlots, cb);
    }

    private void resumeCommitFromFenced(@NotNull SlotRoleOperations slotOps,
                                        @NotNull RoleTransitionState.Store transitionStore,
                                        short[] allSlots,
                                        @NotNull RoleTransitionState committingState,
                                        @Nullable Consumer<Exception> cb) {
        applyWriteFence(slotOps, allSlots, true);
        try {
            synchronized (transitionLock) {
                transitionStore.save(committingState);
                currentTransitionState = committingState;
            }
        } catch (IOException ex) {
            finishFailedFenced(transitionStore, ex, false, cb);
            return;
        }

        var remaining = remainingUncommittedSlots(allSlots, committingState);
        executeCommitPhase(slotOps, transitionStore, allSlots, remaining, cb);
    }

    private void executeCommitPhase(@NotNull SlotRoleOperations slotOps,
                                    @NotNull RoleTransitionState.Store transitionStore,
                                    short[] allSlots,
                                    short[] slotsToCommit,
                                    @Nullable Consumer<Exception> cb) {
        var commitError = new AtomicReference<Exception>();
        dispatchOnSlots(slotOps, slotsToCommit, slot -> {
            final RoleTransitionState snapshot;
            synchronized (transitionLock) {
                snapshot = Objects.requireNonNull(currentTransitionState);
            }
            if (snapshot.targetRole() == RoleTransitionState.TargetRole.MASTER) {
                var target = snapshot.binlogTargets().get(slot);
                long replId = target != null ? target.offset() : slotOps.generateNewReplId(slot);
                if (replId == 0L) {
                    throw new IllegalStateException("Generated replId must be non-zero for slot=" + slot);
                }
                slotOps.commitSlotAsMaster(slot, replId);
            } else {
                slotOps.commitSlotAsSlave(slot, snapshot.upstreamHost(), snapshot.upstreamPort());
            }
            synchronized (transitionLock) {
                var current = Objects.requireNonNull(currentTransitionState);
                var updated = current.withCommittedSlot(slot);
                transitionStore.save(updated);
                currentTransitionState = updated;
            }
        }, commitError, () -> onCommitComplete(slotOps, transitionStore, allSlots, commitError.get(), cb));
    }

    private void onCommitComplete(@NotNull SlotRoleOperations slotOps,
                                  @NotNull RoleTransitionState.Store transitionStore,
                                  short[] allSlots,
                                  @Nullable Exception commitFailure,
                                  @Nullable Consumer<Exception> cb) {
        if (commitFailure != null) {
            finishFailedFenced(transitionStore, commitFailure, false, cb);
            return;
        }

        final RoleTransitionState stableState;
        try {
            synchronized (transitionLock) {
                var current = Objects.requireNonNull(currentTransitionState);
                stableState = clearErrorAndSetPhase(current, RoleTransitionState.Phase.STABLE);
                transitionStore.save(stableState);
                currentTransitionState = stableState;
                applyStableRoleState(stableState);
                applyWriteFence(slotOps, allSlots, false);
                masterFailoverState = NO_FAILOVER;
                inProgress = false;
            }
        } catch (IOException ex) {
            finishFailedFenced(transitionStore, ex, false, cb);
            return;
        }

        log.info("Repl role transition converged to {} epoch={}", stableState.targetRole(), stableState.epoch());
        notifyCallback(cb, null);
    }

    private void abortBeforeCommit(@NotNull SlotRoleOperations slotOps,
                                   @NotNull RoleTransitionState.Store transitionStore,
                                   short[] allSlots,
                                   @NotNull Set<Short> attemptedInMemory,
                                   @NotNull String prevFailoverState,
                                   boolean wasFenced,
                                   @NotNull Exception cause,
                                   @Nullable Consumer<Exception> cb) {
        final short[] slotsToRollback;
        final RoleTransitionState.TargetRole failedTarget;
        final RoleTransitionState.PriorRole priorRole;
        synchronized (transitionLock) {
            var current = Objects.requireNonNull(currentTransitionState);
            var combined = new HashSet<Short>(current.preparedSlots());
            combined.addAll(attemptedInMemory);
            slotsToRollback = toSortedSlotArray(allSlots, combined);
            failedTarget = current.targetRole();
            priorRole = current.priorRole();
        }

        var rollbackError = new AtomicReference<Exception>();
        dispatchOnSlots(slotOps, slotsToRollback,
                slot -> slotOps.rollbackSlotOnAbort(slot, failedTarget, priorRole),
                rollbackError,
                () -> {
                    var rbErr = rollbackError.get();
                    if (rbErr != null) {
                        cause.addSuppressed(rbErr);
                        finishFailedFenced(transitionStore, cause, true, cb);
                        return;
                    }
                    if (wasFenced) {
                        // A retry/override of an already fenced state must never lift the write fence on prepare abort.
                        finishFailedFenced(transitionStore, cause, true, cb);
                        return;
                    }
                    try {
                        synchronized (transitionLock) {
                            var current = Objects.requireNonNull(currentTransitionState);
                            var aborted = current.withError(RoleTransitionState.Phase.ABORTED, formatError(cause));
                            transitionStore.save(aborted);
                            currentTransitionState = aborted;
                            applyPriorRoleState(priorRole);
                            applyWriteFence(slotOps, allSlots, false);
                            masterFailoverState = prevFailoverState;
                            inProgress = false;
                        }
                    } catch (IOException persistErr) {
                        cause.addSuppressed(persistErr);
                        finishFailedFenced(transitionStore, cause, true, cb);
                        return;
                    }
                    notifyCallback(cb, cause);
                });
    }

    private void reattachStableSlaveSlots(@NotNull SlotRoleOperations slotOps,
                                          short[] allSlots,
                                          short[] slotsToReattach,
                                          @NotNull String host,
                                          int port,
                                          @Nullable Consumer<Exception> cb) {
        var reattachError = new AtomicReference<Exception>();
        dispatchOnSlots(slotOps, slotsToReattach,
                slot -> slotOps.commitSlotAsSlave(slot, host, port),
                reattachError,
                () -> {
                    var err = reattachError.get();
                    synchronized (transitionLock) {
                        if (err != null) {
                            applyWriteFence(slotOps, allSlots, true);
                            masterFailoverState = FAILOVER_FAILED_FENCED;
                        } else {
                            applyWriteFence(slotOps, allSlots, false);
                            masterFailoverState = NO_FAILOVER;
                        }
                        inProgress = false;
                    }
                    notifyCallback(cb, err);
                });
    }

    private static short[] slotsNotSlaveOf(@NotNull SlotRoleOperations slotOps,
                                           short[] allSlots,
                                           @NotNull String host,
                                           int port) {
        var missing = new ArrayList<Short>(allSlots.length);
        for (short slot : allSlots) {
            if (!slotOps.isSlaveOf(slot, host, port)) {
                missing.add(slot);
            }
        }
        var result = new short[missing.size()];
        for (int i = 0; i < missing.size(); i++) {
            result[i] = missing.get(i);
        }
        return result;
    }

    private void rollbackInterruptedPreparingOnStartup(@NotNull SlotRoleOperations slotOps,
                                                       @NotNull RoleTransitionState.Store transitionStore,
                                                       short[] allSlots,
                                                       @NotNull RoleTransitionState loaded,
                                                       @Nullable Consumer<Exception> cb) {
        var priorRole = loaded.priorRole();
        // On a slave restart no slot holds an in-memory upstream session yet, so every slot not already
        // attached to priorRole must be re-attached (mirroring Phase.STABLE startup), not only preparedSlots.
        // On an interrupted demotion (target SLAVE), prepareForSlaveRole persists readonly/canRead=false to
        // dyn-config before preparedSlots is saved, so roll back all slots (idempotently) to close the crash window.
        var slotsToRollback = priorRole != null && priorRole.role() == RoleTransitionState.TargetRole.SLAVE
                ? slotsNotSlaveOf(slotOps, allSlots, priorRole.upstreamHost(), priorRole.upstreamPort())
                : (loaded.targetRole() == RoleTransitionState.TargetRole.SLAVE
                        ? allSlots
                        : toSortedSlotArray(allSlots, loaded.preparedSlots()));
        var rollbackError = new AtomicReference<Exception>();
        dispatchOnSlots(slotOps, slotsToRollback,
                slot -> slotOps.rollbackSlotOnAbort(slot, loaded.targetRole(), priorRole),
                rollbackError,
                () -> {
                    var rbErr = rollbackError.get();
                    if (rbErr != null) {
                        finishFailedFenced(transitionStore, rbErr, true, cb);
                        return;
                    }
                    try {
                        synchronized (transitionLock) {
                            var aborted = loaded.withError(
                                    RoleTransitionState.Phase.ABORTED,
                                    "Aborted interrupted PREPARING transition on startup");
                            transitionStore.save(aborted);
                            currentTransitionState = aborted;
                            // the node boots as MASTER: the role it had before the crash is only the recorded one
                            applyPriorRoleState(priorRole);
                            applyWriteFence(slotOps, allSlots, false);
                            masterFailoverState = NO_FAILOVER;
                            inProgress = false;
                        }
                    } catch (IOException persistErr) {
                        finishFailedFenced(transitionStore, persistErr, true, cb);
                        return;
                    }
                    notifyCallback(cb, null);
                });
    }

    private void finishFailedFenced(@NotNull RoleTransitionState.Store transitionStore,
                                    @NotNull Exception error,
                                    boolean clearPreparedSlots,
                                    @Nullable Consumer<Exception> cb) {
        synchronized (transitionLock) {
            var current = currentTransitionState;
            if (current != null) {
                var base = clearPreparedSlots ? withoutPreparedSlots(current) : current;
                var fencedState = base.withError(RoleTransitionState.Phase.FAILED_FENCED, formatError(error));
                currentTransitionState = fencedState;
                try {
                    transitionStore.save(fencedState);
                } catch (IOException persistErr) {
                    error.addSuppressed(persistErr);
                    log.error("Repl persist FAILED_FENCED transition state error", persistErr);
                }
            }
            writeFenced = true;
            masterFailoverState = FAILOVER_FAILED_FENCED;
            inProgress = false;
        }
        notifyCallback(cb, error);
    }

    private void dispatchOnSlots(@NotNull SlotRoleOperations slotOps,
                                 short[] slots,
                                 @NotNull SlotTask action,
                                 @NotNull AtomicReference<Exception> firstError,
                                 @NotNull Runnable onAllDone) {
        if (slots.length == 0) {
            onAllDone.run();
            return;
        }
        var remaining = new AtomicInteger(slots.length);
        for (int i = 0; i < slots.length; i++) {
            short slot = slots[i];
            var taskStarted = new AtomicBoolean(false);
            Runnable task = () -> {
                taskStarted.set(true);
                try {
                    action.run(slot);
                } catch (Exception ex) {
                    firstError.compareAndSet(null, ex);
                } catch (Throwable t) {
                    firstError.compareAndSet(null, new IllegalStateException("Unexpected error on slot=" + slot, t));
                    throw t;
                } finally {
                    if (remaining.decrementAndGet() == 0) {
                        onAllDone.run();
                    }
                }
            };
            try {
                slotOps.runOnSlot(slot, task);
            } catch (Throwable t) {
                int skipped = slots.length - 1 - i;
                if (!taskStarted.get()) {
                    Exception wrapped = t instanceof Exception ex
                            ? ex
                            : new IllegalStateException("Unexpected dispatch error on slot=" + slot, t);
                    firstError.compareAndSet(null, wrapped);
                    int delta = t instanceof Exception ? 1 : 1 + skipped;
                    if (remaining.addAndGet(-delta) == 0) {
                        onAllDone.run();
                    }
                    if (!(t instanceof Exception)) {
                        throw t;
                    }
                } else {
                    if (skipped > 0) {
                        Exception wrapped = t instanceof Exception ex
                                ? ex
                                : new IllegalStateException("Unexpected dispatch error on slot=" + slot, t);
                        firstError.compareAndSet(null, wrapped);
                        if (remaining.addAndGet(-skipped) == 0) {
                            onAllDone.run();
                        }
                    }
                    throw t;
                }
            }
        }
    }

    private void dispatchSingleSlot(@NotNull SlotRoleOperations slotOps,
                                    short slot,
                                    @NotNull Runnable action,
                                    @Nullable Consumer<Exception> cb) {
        var taskStarted = new AtomicBoolean(false);
        try {
            slotOps.runOnSlot(slot, () -> {
                taskStarted.set(true);
                Exception failure = null;
                try {
                    action.run();
                } catch (Exception ex) {
                    failure = ex;
                }
                notifyCallback(cb, failure);
            });
        } catch (RuntimeException ex) {
            if (!taskStarted.get()) {
                notifyCallback(cb, ex);
            } else {
                throw ex;
            }
        }
    }

    private void applyWriteFence(@NotNull SlotRoleOperations slotOps, short[] slots, boolean fenced) {
        writeFenced = fenced;
        for (short slot : slots) {
            try {
                slotOps.fenceSlotWrites(slot, fenced);
            } catch (RuntimeException ex) {
                log.error("Repl fenceSlotWrites failed slot={} fenced={}", slot, fenced, ex);
            }
        }
    }

    private void applyStableRoleState(@NotNull RoleTransitionState stableState) {
        if (stableState.targetRole() == RoleTransitionState.TargetRole.MASTER) {
            roleSnapshot = new RoleSnapshot(Role.MASTER, null);
        } else {
            roleSnapshot = new RoleSnapshot(
                    Role.SLAVE, new HostAndPort(stableState.upstreamHost(), stableState.upstreamPort()));
        }
    }

    /**
     * The role a transition starts from, recorded so that an abort can restore it: the current node role
     * and, for a slave, its upstream (a slave snapshot always carries its endpoint).
     */
    private @NotNull RoleTransitionState.PriorRole currentPriorRole() {
        var snapshot = roleSnapshot;
        var master = snapshot.masterEndpoint();
        if (snapshot.role() == Role.SLAVE && master != null) {
            return new RoleTransitionState.PriorRole(RoleTransitionState.TargetRole.SLAVE, master.host, master.port);
        }
        return new RoleTransitionState.PriorRole(RoleTransitionState.TargetRole.MASTER, "", 0);
    }

    /**
     * Restores the node role a transition started from, after the transition aborted. Nothing to restore
     * for a state written before the prior role was recorded.
     */
    private void applyPriorRoleState(@Nullable RoleTransitionState.PriorRole priorRole) {
        if (priorRole == null) {
            return;
        }
        if (priorRole.role() == RoleTransitionState.TargetRole.MASTER) {
            roleSnapshot = new RoleSnapshot(Role.MASTER, null);
        } else {
            roleSnapshot = new RoleSnapshot(Role.SLAVE, new HostAndPort(priorRole.upstreamHost(), priorRole.upstreamPort()));
        }
    }

    private @Nullable RoleTransitionState loadPendingStateLocked(@NotNull RoleTransitionState.Store transitionStore)
            throws IOException {
        if (currentTransitionState == null) {
            var loaded = transitionStore.load();
            if (loaded != null) {
                currentTransitionState = loaded;
                lastEpoch = Math.max(lastEpoch, loaded.epoch());
            }
        }
        return currentTransitionState;
    }

    private long nextEpochLocked(@Nullable RoleTransitionState existing) {
        long base = existing == null ? 0L : existing.epoch();
        long next = Math.max(lastEpoch, base) + 1L;
        lastEpoch = next;
        return next;
    }

    private static @Nullable IllegalArgumentException validateUpstreamTarget(@NotNull SlotRoleOperations slotOps,
                                                                             @Nullable String host,
                                                                             int port) {
        if (host == null || host.isBlank()) {
            return new IllegalArgumentException("Upstream host must not be blank");
        }
        if (port <= 0 || port > 65535) {
            return new IllegalArgumentException("Upstream port out of range: " + port);
        }
        if (slotOps.isSelfAddress(host, port)) {
            return new IllegalArgumentException("Cannot replicate from self: " + host + ":" + port);
        }
        return null;
    }

    private static boolean anySlotNeedsPromotion(@NotNull SlotRoleOperations slotOps, short[] slots) {
        for (short slot : slots) {
            if (slotOps.needsPromotion(slot)) {
                return true;
            }
        }
        return false;
    }

    private static boolean allSlotsSlaveOf(@NotNull SlotRoleOperations slotOps,
                                           short[] slots,
                                           @NotNull String host,
                                           int port) {
        for (short slot : slots) {
            if (!slotOps.isSlaveOf(slot, host, port)) {
                return false;
            }
        }
        return true;
    }

    private static boolean isNonTerminal(@Nullable RoleTransitionState state) {
        return state != null
                && state.phase() != RoleTransitionState.Phase.STABLE
                && state.phase() != RoleTransitionState.Phase.ABORTED;
    }

    private static boolean isCommitResumablePhase(@NotNull RoleTransitionState.Phase phase) {
        return phase == RoleTransitionState.Phase.FAILED_FENCED
                || phase == RoleTransitionState.Phase.PREPARED
                || phase == RoleTransitionState.Phase.COMMITTING;
    }

    private static boolean matchesDirection(@NotNull RoleTransitionState state,
                                            @NotNull RoleTransitionState.TargetRole targetRole,
                                            @NotNull String host,
                                            int port) {
        if (state.targetRole() != targetRole) {
            return false;
        }
        if (targetRole == RoleTransitionState.TargetRole.MASTER) {
            return true;
        }
        return host.equals(state.upstreamHost()) && port == state.upstreamPort();
    }

    private static boolean allSlotsPrepared(short[] allSlots, @NotNull RoleTransitionState state) {
        for (short slot : allSlots) {
            if (!state.preparedSlots().contains(slot)) {
                return false;
            }
        }
        return true;
    }

    private static short[] remainingUncommittedSlots(short[] allSlots, @NotNull RoleTransitionState state) {
        var remaining = new ArrayList<Short>(allSlots.length);
        for (short slot : allSlots) {
            if (!state.committedSlots().contains(slot)) {
                remaining.add(slot);
            }
        }
        var result = new short[remaining.size()];
        for (int i = 0; i < remaining.size(); i++) {
            result[i] = remaining.get(i);
        }
        return result;
    }

    private static short[] toSortedSlotArray(short[] allSlots, @NotNull Set<Short> subset) {
        var matched = new ArrayList<Short>(subset.size());
        for (short slot : allSlots) {
            if (subset.contains(slot)) {
                matched.add(slot);
            }
        }
        var result = new short[matched.size()];
        for (int i = 0; i < matched.size(); i++) {
            result[i] = matched.get(i);
        }
        return result;
    }

    private static @NotNull RoleTransitionState withoutPreparedSlots(@NotNull RoleTransitionState state) {
        return new RoleTransitionState(
                state.epoch(),
                state.targetRole(),
                state.phase(),
                state.upstreamHost(),
                state.upstreamPort(),
                state.binlogTargets(),
                Set.of(),
                state.committedSlots(),
                state.error(),
                state.priorRole());
    }

    private static @NotNull RoleTransitionState clearErrorAndSetPhase(@NotNull RoleTransitionState state,
                                                                      @NotNull RoleTransitionState.Phase phase) {
        return new RoleTransitionState(
                state.epoch(),
                state.targetRole(),
                phase,
                state.upstreamHost(),
                state.upstreamPort(),
                state.binlogTargets(),
                state.preparedSlots(),
                state.committedSlots(),
                null,
                state.priorRole());
    }

    private static @NotNull String formatError(@NotNull Exception error) {
        var msg = error.getMessage();
        return msg != null && !msg.isBlank() ? error.getClass().getSimpleName() + ": " + msg : error.toString();
    }

    private static void notifyCallback(@Nullable Consumer<Exception> cb, @Nullable Exception ex) {
        if (cb != null) {
            cb.accept(ex);
        }
    }
}
