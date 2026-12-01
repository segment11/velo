package io.velo.repl.v2;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Objects;

import org.jetbrains.annotations.NotNull;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.velo.ConfForGlobal;
import io.velo.persist.LocalPersist;
import io.velo.persist.OneSlot;
import io.velo.repl.RoleTransitionState;

/**
 * Production implementation of {@link RoleController.SlotRoleOperations} backed by
 * {@link LocalPersist} and per-slot {@link OneSlot} instances.
 */
public class LocalPersistSlotRoleOperations implements RoleController.SlotRoleOperations {
    private static final Logger log = LoggerFactory.getLogger(LocalPersistSlotRoleOperations.class);

    private final LocalPersist localPersist;

    /**
     * Creates slot role operations backed by the singleton {@link LocalPersist}.
     */
    public LocalPersistSlotRoleOperations() {
        this(LocalPersist.getInstance());
    }

    /**
     * Creates slot role operations backed by an explicit {@link LocalPersist} instance.
     *
     * @param localPersist persistence facade
     */
    public LocalPersistSlotRoleOperations(@NotNull LocalPersist localPersist) {
        this.localPersist = Objects.requireNonNull(localPersist, "localPersist must not be null");
    }

    @Override
    public short[] initializedSlots() {
        var slots = localPersist.initializedOneSlots();
        var ids = new short[slots.size()];
        for (int i = 0; i < slots.size(); i++) {
            ids[i] = slots.get(i).slot();
        }
        return ids;
    }

    @Override
    public boolean needsPromotion(short slot) {
        var oneSlot = requireSlot(slot);
        return oneSlot.getUpstreamSession() != null || oneSlot.isReadonly() || !oneSlot.isCanRead();
    }

    @Override
    public boolean isSlaveOf(short slot, @NotNull String host, int port) {
        var oneSlot = requireSlot(slot);
        var upstream = oneSlot.getUpstreamSession();
        return upstream != null
                && upstream.state() != UpstreamSession.State.CLOSED
                && host.equals(upstream.masterHost())
                && port == upstream.masterPort()
                && oneSlot.isReadonly()
                && !oneSlot.isHasDownstreamReplicas();
    }

    @Override
    public long generateNewReplId(short slot) {
        var oneSlot = requireSlot(slot);
        var snowFlake = oneSlot.getSnowFlake();
        if (snowFlake != null) {
            long id = snowFlake.nextId();
            if (id != 0L) {
                return id;
            }
        }
        long fallback = System.nanoTime();
        return fallback == 0L ? 1L : fallback;
    }

    @Override
    public void runOnSlot(short slot, @NotNull Runnable task) {
        var oneSlot = requireSlot(slot);
        var loop = oneSlot.getSlotWorkerEventloop();
        if (loop == null || oneSlot.isOwnedByCurrentThread()) {
            task.run();
        } else {
            loop.execute(task);
        }
    }

    @Override
    public void fenceSlotWrites(short slot, boolean fenced) {
        localPersist.setRoleTransitionWriteFenced(fenced);
    }

    @Override
    public void prepareSlotForMaster(short slot) {
        var oneSlot = requireSlot(slot);
        try {
            oneSlot.prepareForMasterRole();
        } catch (IOException e) {
            throw new UncheckedIOException("prepareSlotForMaster failed for slot=" + slot, e);
        }
    }

    @Override
    public void commitSlotAsMaster(short slot, long newReplId) {
        var oneSlot = requireSlot(slot);
        try {
            oneSlot.commitAsMasterRole(newReplId);
        } catch (IOException e) {
            throw new UncheckedIOException("commitSlotAsMaster failed for slot=" + slot, e);
        }
    }

    @Override
    public void prepareSlotForSlave(short slot) {
        var oneSlot = requireSlot(slot);
        try {
            oneSlot.prepareForSlaveRole();
        } catch (IOException e) {
            throw new UncheckedIOException("prepareSlotForSlave failed for slot=" + slot, e);
        }
    }

    @Override
    public void commitSlotAsSlave(short slot, @NotNull String host, int port) {
        var oneSlot = requireSlot(slot);
        try {
            oneSlot.commitAsSlaveRole(host, port);
        } catch (IOException e) {
            throw new UncheckedIOException("commitSlotAsSlave failed for slot=" + slot, e);
        }
    }

    @Override
    public void attachSlotUpstream(short slot, @NotNull String host, int port) {
        var oneSlot = requireSlot(slot);
        try {
            oneSlot.addUpstream(host, port);
        } catch (IOException e) {
            throw new UncheckedIOException("attachSlotUpstream failed for slot=" + slot, e);
        }
    }

    @Override
    public void detachSlotUpstream(short slot) {
        var oneSlot = requireSlot(slot);
        try {
            oneSlot.dropUpstream();
        } catch (IOException e) {
            throw new UncheckedIOException("detachSlotUpstream failed for slot=" + slot, e);
        }
    }

    @Override
    public void rollbackSlotOnAbort(short slot, @NotNull RoleTransitionState.TargetRole failedTargetRole) {
        var oneSlot = requireSlot(slot);
        try {
            if (failedTargetRole == RoleTransitionState.TargetRole.SLAVE) {
                // Demotion aborted before commit: restore master writability/readability/binlog
                var dynConfig = oneSlot.getDynConfig();
                if (dynConfig != null) {
                    if (!dynConfig.isBinlogOn()) {
                        dynConfig.setBinlogOn(true);
                    }
                    if (oneSlot.isReadonly()) {
                        oneSlot.setReadonly(false);
                    }
                    if (!oneSlot.isCanRead()) {
                        oneSlot.setCanRead(true);
                    }
                }
            } else {
                // Promotion aborted before commit: if still configured as a slave, reconnect to previous upstream
                var masterHp = RoleController.getInstance().masterHostAndPort();
                if (masterHp != null && oneSlot.getUpstreamSession() == null) {
                    oneSlot.commitAsSlaveRole(masterHp.host, masterHp.port);
                }
            }
        } catch (IOException e) {
            log.error("rollbackSlotOnAbort failed for slot={}, failedTargetRole={}", slot, failedTargetRole, e);
            throw new UncheckedIOException("rollbackSlotOnAbort failed for slot=" + slot, e);
        }
    }

    @Override
    public boolean isSelfAddress(@NotNull String host, int port) {
        String candidate = host + ":" + port;
        if (candidate.equals(ConfForGlobal.netListenAddress)) {
            return true;
        }
        return candidate.equals(ConfForGlobal.announcedHostPortString());
    }

    @Override
    public @NotNull File persistDir() {
        var dir = localPersist.getPersistDir();
        if (dir == null) {
            throw new IllegalStateException("LocalPersist persistDir is not initialized");
        }
        return dir;
    }

    private @NotNull OneSlot requireSlot(short slot) {
        var oneSlots = localPersist.oneSlots();
        var oneSlot = (oneSlots != null && slot >= 0 && slot < oneSlots.length) ? oneSlots[slot] : null;
        if (oneSlot == null) {
            throw new IllegalStateException("Slot " + slot + " is not initialized");
        }
        return oneSlot;
    }
}
