package io.velo.repl.v2;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.velo.ConfForGlobal;
import io.velo.DictMap;
import io.velo.NeedCleanUp;
import io.velo.persist.OneSlot;
import io.velo.repl.ReplContent;
import io.velo.repl.v2.BinlogPayloadCodec.BigStringRefPayload;
import io.velo.repl.v2.BinlogPayloadCodec.WireBigChunkItem;
import io.velo.repl.v2.BinlogPayloadCodec.WireItem;
import io.velo.repl.v2.BinlogPayloadCodec.WireRecordItem;
import io.velo.repl.v2.ReplPayloads.ByeAckPayload;
import io.velo.repl.v2.ReplPayloads.ErrorPayload;
import io.velo.repl.v2.ReplPayloads.FetchBatchPayload;
import io.velo.repl.v2.ReplPayloads.FetchPayload;
import io.velo.repl.v2.ReplPayloads.HelloPayload;
import io.velo.repl.v2.ReplPayloads.HiMode;
import io.velo.repl.v2.ReplPayloads.HiPayload;
import io.velo.repl.v2.ReplPayloads.SnapshotDataPayload;
import io.velo.repl.v2.ReplPayloads.SnapshotNextPayload;

/**
 * Slot-worker-owned registry managing all connected downstream X-REPL v2 replica sessions,
 * snapshot streaming cursors, long-poll {@code FETCH} waiters, inline big-string expansion,
 * and {@code WAIT} command acknowledgements.
 *
 * <p>All mutating operations are intended to run on the owning slot worker thread.
 */
public class DownstreamRegistry implements NeedCleanUp {
    private static final Logger log = LoggerFactory.getLogger(DownstreamRegistry.class);

    /**
     * Handle for cancelling a scheduled timer or registered {@code WAIT} listener.
     */
    @FunctionalInterface
    public interface Cancellable {
        /** Cancels the associated timer or listener idempotently. */
        void cancel();
    }

    /**
     * Scheduler abstraction used to arm long-poll {@code FETCH} expiration timers without
     * coupling {@link DownstreamRegistry} directly to a specific event loop implementation.
     */
    @FunctionalInterface
    public interface TimerScheduler {
        /**
         * Schedules {@code task} to run after {@code delayMs} milliseconds.
         *
         * @param delayMs delay in milliseconds
         * @param task    callback to execute on expiration
         * @return handle that cancels the scheduled task if it has not yet run
         */
        Cancellable schedule(long delayMs, Runnable task);
    }

    /**
     * Framed X-REPL v2 reply pairing an explicit {@link ReplMessageType} opcode with its wire payload.
     *
     * @param type    the response message opcode
     * @param payload the response wire payload
     */
    public record WireReply(ReplMessageType type, ReplContent payload) {
        /**
         * Validates non-null {@code type} and {@code payload}.
         *
         * @throws IllegalArgumentException if {@code type} or {@code payload} is null
         */
        public WireReply {
            if (type == null) {
                throw new IllegalArgumentException("type must not be null");
            }
            if (payload == null) {
                throw new IllegalArgumentException("payload must not be null");
            }
        }
    }

    /**
     * Result of handling a {@code FETCH} request: either an immediate synchronous {@link SyncResult}
     * (zero future allocation under active writes) or a parked long-poll {@link DeferredResult}.
     */
    public sealed interface HandleResult permits SyncResult, DeferredResult {
    }

    /**
     * Synchronous reply returned immediately without parking a waiter or allocating a future.
     *
     * @param reply the wire reply to transmit immediately
     */
    public record SyncResult(WireReply reply) implements HandleResult {
        /**
         * Validates non-null {@code reply}.
         *
         * @throws IllegalArgumentException if {@code reply} is null
         */
        public SyncResult {
            if (reply == null) {
                throw new IllegalArgumentException("reply must not be null");
            }
        }
    }

    /**
     * Asynchronous long-poll reply completed when new binlog data arrives, the wait timer expires,
     * or the session/fetch is cancelled.
     *
     * @param future future that completes with the wire reply
     */
    public record DeferredResult(CompletableFuture<WireReply> future) implements HandleResult {
        /**
         * Validates non-null {@code future}.
         *
         * @throws IllegalArgumentException if {@code future} is null
         */
        public DeferredResult {
            if (future == null) {
                throw new IllegalArgumentException("future must not be null");
            }
        }
    }

    private final class PendingFetch {
        final long sessionId;
        final long fromLsn;
        final int maxBytes;
        final long parkedReplId;
        final CompletableFuture<WireReply> future = new CompletableFuture<>();
        final AtomicBoolean completed = new AtomicBoolean(false);
        final AtomicBoolean timerCancelled = new AtomicBoolean(false);
        volatile @Nullable Cancellable timerHandle;
        volatile boolean timedOut;

        PendingFetch(long sessionId, long fromLsn, int maxBytes, long parkedReplId) {
            this.sessionId = sessionId;
            this.fromLsn = fromLsn;
            this.maxBytes = maxBytes;
            this.parkedReplId = parkedReplId;
        }

        void setTimerHandle(@Nullable Cancellable handle) {
            this.timerHandle = handle;
            if (completed.get() && !timedOut) {
                cancelTimerOnce();
            }
        }

        void cancelTimerOnce() {
            var handle = this.timerHandle;
            if (handle != null && timerCancelled.compareAndSet(false, true)) {
                try {
                    handle.cancel();
                } catch (RuntimeException e) {
                    log.warn("Failed to cancel fetch timer for slot {}, sessionId={}", oneSlot.slot(), sessionId, e);
                }
            }
        }

        void onDataAvailable() {
            if (!completed.compareAndSet(false, true)) {
                return;
            }
            detachPending(sessionId, this);
            cancelTimerOnce();
            WireReply reply;
            if (binlog.replId() != parkedReplId) {
                reply = errorReply(ReplErrorCode.REPLID_MISMATCH, "Replication ID changed");
            } else if (!serveSlotSupplier.getAsBoolean()) {
                reply = new WireReply(ReplMessageType.FETCH_BATCH,
                        new FetchBatchPayload(binlog.replId(), binlog.headLsn(), fromLsn,
                                oneSlot.isReadonly(), false, new byte[0]));
            } else {
                reply = buildFetchReply(fromLsn, maxBytes);
            }
            future.complete(reply);
        }

        void onTimeout() {
            if (!completed.compareAndSet(false, true)) {
                return;
            }
            timedOut = true;
            detachPending(sessionId, this);
            binlog.cancelWaiter(sessionId);
            if (binlog.replId() != parkedReplId) {
                future.complete(errorReply(ReplErrorCode.REPLID_MISMATCH, "Replication ID changed"));
                return;
            }
            boolean serving = serveSlotSupplier.getAsBoolean();
            future.complete(new WireReply(ReplMessageType.FETCH_BATCH,
                    new FetchBatchPayload(binlog.replId(), binlog.headLsn(), fromLsn,
                            oneSlot.isReadonly(), serving, new byte[0])));
        }

        void onCancelled() {
            if (!completed.compareAndSet(false, true)) {
                return;
            }
            detachPending(sessionId, this);
            cancelTimerOnce();
            boolean rebased = binlog.isRebasing() || binlog.replId() != parkedReplId;
            // A cancelled fetch does not mean the slot stopped being served (the registry was closed by a
            // failover, a demotion prepare or a slot release, or the session was evicted while idle): the slave
            // re-handshakes, and the terminal answer is the next HELLO's to give.
            var code = rebased ? ReplErrorCode.REPLID_MISMATCH : ReplErrorCode.RETRYABLE;
            var message = rebased ? "Binlog rebased while fetch was parked" : "Fetch cancelled";
            future.complete(errorReply(code, message));
        }
    }

    private final class PendingThrottle {
        final long sessionId;
        final CompletableFuture<WireReply> future = new CompletableFuture<>();
        final AtomicBoolean completed = new AtomicBoolean(false);
        volatile @Nullable Cancellable timerHandle;

        PendingThrottle(long sessionId) {
            this.sessionId = sessionId;
        }

        void setTimerHandle(@Nullable Cancellable handle) {
            this.timerHandle = handle;
            if (completed.get()) {
                cancelTimer();
            }
        }

        void cancelTimer() {
            var handle = this.timerHandle;
            this.timerHandle = null;
            if (handle != null) {
                try {
                    handle.cancel();
                } catch (RuntimeException e) {
                    log.warn("Failed to cancel throttle timer for slot {}, sessionId={}", oneSlot.slot(), sessionId, e);
                }
            }
        }

        void onTimerFire(Supplier<@Nullable WireReply> replySupplier, TimerScheduler timerScheduler) {
            if (completed.get()) {
                return;
            }
            this.timerHandle = null;
            final WireReply reply;
            try {
                reply = replySupplier.get();
            } catch (RuntimeException e) {
                if (completed.compareAndSet(false, true)) {
                    pendingThrottles.remove(sessionId, this);
                    future.complete(errorReply(ReplErrorCode.INTERNAL, "Throttled reply failed: " + e.getMessage()));
                }
                return;
            }
            if (reply == null) {
                if (completed.get()) {
                    return;
                }
                long delayMs = flowMonitor != null ? flowMonitor.millisUntilNextWindow() : 1L;
                try {
                    var handle = timerScheduler.schedule(delayMs, () -> onTimerFire(replySupplier, timerScheduler));
                    setTimerHandle(handle);
                } catch (RuntimeException e) {
                    if (completed.compareAndSet(false, true)) {
                        pendingThrottles.remove(sessionId, this);
                        future.complete(errorReply(ReplErrorCode.INTERNAL, "Throttle reschedule failed: " + e.getMessage()));
                    }
                }
                return;
            }
            if (completed.compareAndSet(false, true)) {
                pendingThrottles.remove(sessionId, this);
                future.complete(reply);
            }
        }

        void onCancelled() {
            if (!completed.compareAndSet(false, true)) {
                return;
            }
            pendingThrottles.remove(sessionId, this);
            cancelTimer();
            future.complete(errorReply(ReplErrorCode.RETRYABLE, "Throttled request cancelled"));
        }
    }

    private final OneSlot oneSlot;
    private final SeqBinlog binlog;
    private final short slotNumber;
    private final int bucketsPerSlot;
    private final BooleanSupplier serveSlotSupplier;
    private final LongSupplier clockMs;
    private final int bigStringChunkSize;
    private final @Nullable ReplFlowMonitor flowMonitor;
    private final long catchUpLagBytes;
    private final Supplier<SnapshotReader> snapshotReaderFactory;

    private final LinkedHashMap<Long, DownstreamSession> sessions = new LinkedHashMap<>();
    private volatile List<DownstreamSession> sessionsSnapshotCache = List.of();
    private final HashMap<Long, PendingFetch> pendingFetches = new HashMap<>();
    private final HashMap<Long, PendingThrottle> pendingThrottles = new HashMap<>();
    private final LinkedHashMap<Long, Runnable> ackListeners = new LinkedHashMap<>();
    private final LinkedHashMap<Long, Runnable> closeListeners = new LinkedHashMap<>();

    /**
     * Listener cancellations seen from a thread other than the slot's owner. {@link #ackListeners} and
     * {@link #closeListeners} are plain maps owned by the slot's worker thread, so a foreign-thread
     * {@code cancel()} races the owner's iteration of them.
     */
    private final AtomicInteger foreignThreadCancelCount = new AtomicInteger();
    private long nextWaitListenerId = 1L;

    /**
     * Creates a new downstream registry using global slot count, always-serving predicate,
     * system wall clock, and {@link BigStringStaging#DEFAULT_CHUNK_SIZE}.
     *
     * @param oneSlot the owning slot
     * @param binlog  the slot's sequential binlog
     */
    public DownstreamRegistry(@NotNull OneSlot oneSlot, @NotNull SeqBinlog binlog) {
        this(oneSlot, binlog, ConfForGlobal.slotNumber, () -> true,
                System::currentTimeMillis, BigStringStaging.DEFAULT_CHUNK_SIZE);
    }

    /**
     * Creates a new downstream registry with explicit topology, serving-state predicate, clock,
     * and inline big-string chunk size (suited for both production wiring and deterministic tests).
     *
     * @param oneSlot            the owning slot
     * @param binlog             the slot's sequential binlog
     * @param slotNumber         total configured slot count (must be {@code > 0})
     * @param serveSlotSupplier  supplier indicating whether this node is actively serving this slot
     * @param clockMs            millisecond clock supplier for session activity tracking and idle eviction
     * @param bigStringChunkSize maximum inline big-string chunk size in bytes
     * @throws IllegalArgumentException if {@code slotNumber <= 0} or {@code bigStringChunkSize} is out of bounds
     */
    public DownstreamRegistry(
            @NotNull OneSlot oneSlot,
            @NotNull SeqBinlog binlog,
            short slotNumber,
            @NotNull BooleanSupplier serveSlotSupplier,
            @NotNull LongSupplier clockMs,
            int bigStringChunkSize
    ) {
        this(oneSlot, binlog, slotNumber, serveSlotSupplier, clockMs, bigStringChunkSize,
                null, UpstreamSession.DEFAULT_CATCH_UP_LAG_BYTES);
    }

    /**
     * Creates a new downstream registry with explicit topology, serving-state predicate, clock,
     * inline big-string chunk size, optional node-wide {@link ReplFlowMonitor}, and catch-up lag threshold.
     *
     * @param oneSlot            the owning slot
     * @param binlog             the slot's sequential binlog
     * @param slotNumber         total configured slot count (must be {@code > 0})
     * @param serveSlotSupplier  supplier indicating whether this node is actively serving this slot
     * @param clockMs            millisecond clock supplier for session activity tracking and idle eviction
     * @param bigStringChunkSize maximum inline big-string chunk size in bytes
     * @param flowMonitor        optional node-wide replication bandwidth monitor/limiter ({@code null} = unlimited)
     * @param catchUpLagBytes    byte lag threshold below which live {@code FETCH} bypasses throttling
     * @throws IllegalArgumentException if {@code slotNumber <= 0}, {@code bigStringChunkSize} is out of bounds,
     *                                  or {@code catchUpLagBytes < 0}
     */
    public DownstreamRegistry(
            @NotNull OneSlot oneSlot,
            @NotNull SeqBinlog binlog,
            short slotNumber,
            @NotNull BooleanSupplier serveSlotSupplier,
            @NotNull LongSupplier clockMs,
            int bigStringChunkSize,
            @Nullable ReplFlowMonitor flowMonitor,
            long catchUpLagBytes
    ) {
        this.oneSlot = Objects.requireNonNull(oneSlot, "oneSlot must not be null");
        this.binlog = Objects.requireNonNull(binlog, "binlog must not be null");
        if (slotNumber <= 0) {
            throw new IllegalArgumentException("slotNumber must be > 0, got " + slotNumber);
        }
        this.slotNumber = slotNumber;
        this.bucketsPerSlot = oneSlot.getBucketsPerSlot();
        this.serveSlotSupplier = Objects.requireNonNull(serveSlotSupplier, "serveSlotSupplier must not be null");
        this.clockMs = Objects.requireNonNull(clockMs, "clockMs must not be null");
        if (bigStringChunkSize <= 0 || bigStringChunkSize > WireBigChunkItem.MAX_CHUNK_BYTES) {
            throw new IllegalArgumentException("bigStringChunkSize must be in [1, "
                    + WireBigChunkItem.MAX_CHUNK_BYTES + "], got " + bigStringChunkSize);
        }
        if (catchUpLagBytes < 0L) {
            throw new IllegalArgumentException("catchUpLagBytes must be >= 0, got " + catchUpLagBytes);
        }
        this.bigStringChunkSize = bigStringChunkSize;
        this.flowMonitor = flowMonitor;
        this.catchUpLagBytes = catchUpLagBytes;
        this.snapshotReaderFactory = () -> new SnapshotReader(oneSlot, DictMap.getInstance(), bigStringChunkSize);
    }

    /**
     * Handles a slave-to-master {@link ReplMessageType#HELLO} handshake request.
     *
     * @param sessionId unique session identifier assigned to the downstream connection
     * @param req       decoded {@link HelloPayload}
     * @return {@link ReplMessageType#HI} on success or {@link ReplMessageType#ERROR} on topology/serving rejection
     */
    public WireReply handleHello(long sessionId, @NotNull HelloPayload req) {
        Objects.requireNonNull(req, "req must not be null");

        if (req.slotNumber() != this.slotNumber || req.bucketsPerSlot() != this.bucketsPerSlot) {
            return errorReply(ReplErrorCode.INCOMPATIBLE,
                    "Topology mismatch: expected slotNumber=" + slotNumber
                            + ", bucketsPerSlot=" + bucketsPerSlot
                            + ", got slotNumber=" + req.slotNumber()
                            + ", bucketsPerSlot=" + req.bucketsPerSlot());
        }

        if (!serveSlotSupplier.getAsBoolean()) {
            if (oneSlot.hasUpstream() && !oneSlot.hasCaughtUpUpstream()) {
                // the slot is a migration target that has not caught up yet: it will serve the slot
                // shortly, so the slave should re-handshake instead of giving up on the slot
                return errorReply(ReplErrorCode.RETRYABLE, "Slot " + oneSlot.slot() + " is not serving yet");
            }
            return errorReply(ReplErrorCode.NOT_SERVING, "Slot " + oneSlot.slot() + " is not serving");
        }

        var existing = sessions.get(sessionId);
        if (existing != null) {
            cancelPendingFetch(sessionId);
            cancelPendingThrottle(sessionId);
            existing.setSnapshotCursor(null);
        }

        long currentReplId = binlog.replId();
        var session = new DownstreamSession(sessionId, req.announceAddr(), currentReplId, clockMs.getAsLong());

        long earliestLsn = binlog.earliestLsn();
        long headLsn = binlog.headLsn();
        long secondaryReplId = binlog.replId2();
        long secondReplOffset = binlog.secondReplOffset();

        boolean primaryMatch = req.savedReplId() != 0L
                && req.savedReplId() == currentReplId
                && req.savedLsn() >= earliestLsn
                && req.savedLsn() <= headLsn;
        boolean secondaryMatch = secondaryReplId != 0L
                && req.savedReplId() == secondaryReplId
                && req.savedLsn() >= earliestLsn
                && req.savedLsn() <= secondReplOffset
                && req.savedLsn() <= headLsn;

        HiMode mode;
        long baseLsn;
        if (primaryMatch || secondaryMatch) {
            mode = HiMode.INCREMENTAL;
            baseLsn = req.savedLsn();
            session.setAckedLsn(req.savedLsn());
            session.setInSnapshot(false);
            session.setSnapshotCursor(null);
            sessions.put(sessionId, session);
            refreshSessionsSnapshot();
            notifyWaitListeners();
        } else {
            mode = HiMode.FULL_SNAPSHOT;
            baseLsn = headLsn;
            session.setAckedLsn(0L);
            session.setInSnapshot(true);
            session.setSnapshotCursor(snapshotReaderFactory.get());
            sessions.put(sessionId, session);
            refreshSessionsSnapshot();
        }

        return new WireReply(ReplMessageType.HI,
                new HiPayload(mode, currentReplId, baseLsn, headLsn, oneSlot.isReadonly(), true));
    }

    /**
     * Handles a slave-to-master {@link ReplMessageType#SNAPSHOT_NEXT} pull request.
     *
     * @param sessionId unique session identifier
     * @param req       decoded {@link SnapshotNextPayload}
     * @return {@link ReplMessageType#SNAPSHOT_DATA} or {@link ReplMessageType#ERROR}
     */
    public WireReply handleSnapshotNext(long sessionId, @NotNull SnapshotNextPayload req) {
        var result = handleSnapshotNext(sessionId, req, null);
        return ((SyncResult) result).reply();
    }

    /**
     * Handles a slave-to-master {@link ReplMessageType#SNAPSHOT_NEXT} pull request with optional
     * non-blocking {@link ReplFlowMonitor} pacing via {@code timerScheduler}.
     *
     * @param sessionId      unique session identifier
     * @param req            decoded {@link SnapshotNextPayload}
     * @param timerScheduler optional timer scheduler used to defer when the node-wide transfer budget is exhausted
     * @return {@link SyncResult} or {@link DeferredResult}
     */
    public HandleResult handleSnapshotNext(long sessionId, @NotNull SnapshotNextPayload req,
                                           @Nullable TimerScheduler timerScheduler) {
        Objects.requireNonNull(req, "req must not be null");
        cancelPendingThrottle(sessionId);

        var session = sessions.get(sessionId);
        if (session == null) {
            // the session was dropped (a stale disconnect of an older connection of the same slave
            // purged the registration): the slave re-handshakes instead of losing the slot
            return new SyncResult(errorReply(ReplErrorCode.RETRYABLE, "Unknown session: " + sessionId));
        }

        if (!serveSlotSupplier.getAsBoolean()) {
            onDisconnect(sessionId);
            return new SyncResult(errorReply(ReplErrorCode.NOT_SERVING, "Slot " + oneSlot.slot() + " is not serving"));
        }

        session.touch(clockMs.getAsLong());

        var cursor = session.snapshotCursor();
        if (cursor == null) {
            return new SyncResult(errorReply(ReplErrorCode.INTERNAL, "No active snapshot cursor for session " + sessionId));
        }

        if (flowMonitor != null && flowMonitor.isEnabled()) {
            int allowed = flowMonitor.acquireBudget(req.maxBytes());
            if (allowed == 0 && timerScheduler != null) {
                long delayMs = flowMonitor.millisUntilNextWindow();
                return scheduleThrottled(sessionId, delayMs, timerScheduler,
                        () -> executeDeferredSnapshotNext(sessionId, session, req.maxBytes()));
            }
            int effectiveMax = allowed > 0 ? allowed : req.maxBytes();
            var reply = readSnapshotBatch(session, cursor, effectiveMax);
            if (reply.payload() instanceof SnapshotDataPayload dataPayload) {
                recordFlowUsage(allowed, dataPayload.batchBytes().length);
            }
            return new SyncResult(reply);
        }

        var reply = readSnapshotBatch(session, cursor, req.maxBytes());
        if (flowMonitor != null && reply.payload() instanceof SnapshotDataPayload dataPayload) {
            flowMonitor.recordUnthrottled(dataPayload.batchBytes().length);
        }
        return new SyncResult(reply);
    }

    private @Nullable WireReply executeDeferredSnapshotNext(long sessionId, DownstreamSession expectedSession,
                                                            int requestedMaxBytes) {
        var session = sessions.get(sessionId);
        if (session == null || session != expectedSession) {
            return errorReply(ReplErrorCode.RETRYABLE, "Unknown session: " + sessionId);
        }
        if (!serveSlotSupplier.getAsBoolean()) {
            onDisconnect(sessionId);
            return errorReply(ReplErrorCode.NOT_SERVING, "Slot " + oneSlot.slot() + " is not serving");
        }
        session.touch(clockMs.getAsLong());
        var cursor = session.snapshotCursor();
        if (cursor == null) {
            return errorReply(ReplErrorCode.INTERNAL, "No active snapshot cursor for session " + sessionId);
        }
        int allowed = 0;
        int effectiveMax = requestedMaxBytes;
        if (flowMonitor != null && flowMonitor.isEnabled()) {
            allowed = flowMonitor.acquireBudget(requestedMaxBytes);
            if (allowed == 0) {
                return null;
            }
            effectiveMax = allowed;
        }
        var reply = readSnapshotBatch(session, cursor, effectiveMax);
        if (reply.payload() instanceof SnapshotDataPayload dataPayload) {
            recordFlowUsage(allowed, dataPayload.batchBytes().length);
        }
        return reply;
    }

    private WireReply readSnapshotBatch(DownstreamSession session, SnapshotReader cursor, int maxBytes) {
        var batch = cursor.nextBatch(maxBytes);
        byte[] batchBytes = batch.encode();
        if (batch.done()) {
            session.setSnapshotCursor(null);
            session.setInSnapshot(false);
        }
        return new WireReply(ReplMessageType.SNAPSHOT_DATA, new SnapshotDataPayload(batch.done(), batchBytes));
    }

    /**
     * Handles a slave-to-master {@link ReplMessageType#FETCH} long-poll request.
     *
     * <p>Returns a {@link SyncResult} immediately whenever data is already available, {@code waitMs == 0},
     * the slot stopped serving, or an error condition is detected. Parks a {@link SeqBinlog.FetchWaiter}
     * and schedules an expiration timer via {@code timerScheduler} only when {@code fromLsn == headLsn}
     * and {@code waitMs > 0}.
     *
     * @param sessionId      unique session identifier
     * @param req            decoded {@link FetchPayload}
     * @param timerScheduler timer scheduler used when parking a long-poll waiter (required when {@code waitMs > 0})
     * @return {@link SyncResult} or {@link DeferredResult}
     */
    public HandleResult handleFetch(long sessionId, @NotNull FetchPayload req, @Nullable TimerScheduler timerScheduler) {
        Objects.requireNonNull(req, "req must not be null");

        var session = sessions.get(sessionId);
        if (session == null) {
            // the session was dropped (a stale disconnect of an older connection of the same slave
            // purged the registration): the slave re-handshakes instead of losing the slot
            return new SyncResult(errorReply(ReplErrorCode.RETRYABLE, "Unknown session: " + sessionId));
        }

        if (session.replId() != binlog.replId()) {
            // the binlog was rebased since this session's HELLO: fromLsn is an offset in the old stream, so it
            // is neither an acknowledgement of this one nor a position to read from - the slave re-handshakes
            onDisconnect(sessionId);
            return new SyncResult(errorReply(ReplErrorCode.REPLID_MISMATCH, "Replication ID changed"));
        }

        session.touch(clockMs.getAsLong());
        cancelPendingFetch(sessionId);
        cancelPendingThrottle(sessionId);

        if (!serveSlotSupplier.getAsBoolean()) {
            return new SyncResult(new WireReply(ReplMessageType.FETCH_BATCH,
                    new FetchBatchPayload(binlog.replId(), binlog.headLsn(), req.fromLsn(),
                            oneSlot.isReadonly(), false, new byte[0])));
        }

        long earliestLsn = binlog.earliestLsn();
        if (req.fromLsn() < earliestLsn) {
            return new SyncResult(errorReply(ReplErrorCode.LSN_EXPIRED,
                    "Requested LSN " + req.fromLsn() + " is older than earliestLsn " + earliestLsn));
        }

        long headLsn = binlog.headLsn();
        if (req.fromLsn() > headLsn) {
            return new SyncResult(errorReply(ReplErrorCode.REPLID_MISMATCH,
                    "Requested LSN " + req.fromLsn() + " exceeds headLsn " + headLsn));
        }

        if (session.isInSnapshot()) {
            session.setSnapshotCursor(null);
            session.setInSnapshot(false);
        }

        session.setAckedLsn(Math.max(session.ackedLsn(), req.fromLsn()));
        notifyWaitListeners();

        // Re-verify session, serving state, and binlog head in case a WAIT callback mutated state re-entrantly.
        if (sessions.get(sessionId) != session) {
            // the session was closed under this request: retryable, like any other session loss
            return new SyncResult(errorReply(ReplErrorCode.RETRYABLE, "Session closed: " + sessionId));
        }

        headLsn = binlog.headLsn();
        if (!serveSlotSupplier.getAsBoolean()) {
            return new SyncResult(new WireReply(ReplMessageType.FETCH_BATCH,
                    new FetchBatchPayload(binlog.replId(), headLsn, req.fromLsn(),
                            oneSlot.isReadonly(), false, new byte[0])));
        }

        if (req.fromLsn() > headLsn) {
            return new SyncResult(errorReply(ReplErrorCode.REPLID_MISMATCH,
                    "Requested LSN " + req.fromLsn() + " exceeds headLsn " + headLsn));
        }

        if (req.fromLsn() < headLsn) {
            boolean catchingUp = (headLsn - req.fromLsn()) > catchUpLagBytes;
            if (catchingUp && flowMonitor != null && flowMonitor.isEnabled()) {
                int allowed = flowMonitor.acquireBudget(req.maxBytes());
                if (allowed == 0 && timerScheduler != null) {
                    long delayMs = flowMonitor.millisUntilNextWindow();
                    long expectedReplId = binlog.replId();
                    return scheduleThrottled(sessionId, delayMs, timerScheduler,
                            () -> executeDeferredFetch(sessionId, session, req.fromLsn(), req.maxBytes(), expectedReplId));
                }
                int effectiveMax = allowed > 0 ? allowed : req.maxBytes();
                var reply = buildFetchReply(req.fromLsn(), effectiveMax);
                if (reply.payload() instanceof FetchBatchPayload batchPayload) {
                    recordFlowUsage(allowed, batchPayload.recordBytes().length);
                }
                return new SyncResult(reply);
            }
            var reply = buildFetchReply(req.fromLsn(), req.maxBytes());
            if (flowMonitor != null && reply.payload() instanceof FetchBatchPayload batchPayload) {
                flowMonitor.recordUnthrottled(batchPayload.recordBytes().length);
            }
            return new SyncResult(reply);
        }

        // Caught up: fromLsn == headLsn
        if (req.waitMs() == 0) {
            return new SyncResult(new WireReply(ReplMessageType.FETCH_BATCH,
                    new FetchBatchPayload(binlog.replId(), headLsn, req.fromLsn(),
                            oneSlot.isReadonly(), true, new byte[0])));
        }

        if (timerScheduler == null) {
            throw new IllegalArgumentException("timerScheduler must not be null when waitMs > 0");
        }

        var pending = new PendingFetch(sessionId, req.fromLsn(), req.maxBytes(), binlog.replId());
        pendingFetches.put(sessionId, pending);
        session.setHasPendingWaiter(true);

        try {
            binlog.parkWaiter(sessionId, new SeqBinlog.FetchWaiter() {
                @Override
                public void onDataAvailable() {
                    pending.onDataAvailable();
                }

                @Override
                public void onCancelled() {
                    pending.onCancelled();
                }
            });
        } catch (RuntimeException e) {
            detachPending(sessionId, pending);
            return new SyncResult(errorReply(ReplErrorCode.INTERNAL, "Failed to park fetch waiter: " + e.getMessage()));
        }

        try {
            var handle = timerScheduler.schedule(req.waitMs(), pending::onTimeout);
            pending.setTimerHandle(handle);
        } catch (RuntimeException e) {
            cancelPendingFetch(sessionId);
            throw e;
        }

        return new DeferredResult(pending.future);
    }

    /**
     * Handles a graceful {@link ReplMessageType#BYE} teardown request from a downstream replica.
     *
     * @param sessionId unique session identifier
     * @return {@link ReplMessageType#BYE_ACK}
     */
    public WireReply handleBye(long sessionId) {
        onDisconnect(sessionId);
        return new WireReply(ReplMessageType.BYE_ACK, ByeAckPayload.INSTANCE);
    }

    /**
     * Immediately removes a downstream session and cancels any parked long-poll waiter or timer.
     *
     * @param sessionId unique session identifier
     */
    public void onDisconnect(long sessionId) {
        cancelPendingFetch(sessionId);
        cancelPendingThrottle(sessionId);
        var removed = sessions.remove(sessionId);
        if (removed != null) {
            removed.setSnapshotCursor(null);
            removed.setHasPendingWaiter(false);
            refreshSessionsSnapshot();
        }
    }

    /**
     * Returns the identities of the connected replicas that have acknowledged at least {@code targetLsn}.
     * <p>
     * The identity is the announced {@code host:port}, so a replica with more than one session counts once.
     * A session from before a rebase (another {@code replId}) has not acknowledged anything of the current
     * stream, whatever its {@code ackedLsn} says, and is not counted.
     * The immutable session snapshot is read, so the call is safe from any thread.
     *
     * @param targetLsn minimum acknowledged LSN required
     * @return the set of replica identities at or above {@code targetLsn}
     */
    public @NotNull Set<String> replicasAtOrAbove(long targetLsn) {
        var identities = new HashSet<String>();
        long currentReplId = binlog.replId();
        for (var session : sessionsSnapshotCache) {
            if (!session.isInSnapshot() && session.replId() == currentReplId && session.ackedLsn() >= targetLsn) {
                identities.add(replicaIdentity(session));
            }
        }
        return identities;
    }

    /**
     * The identity of the replica of a downstream session: the announced {@code host:port}, or the session id
     * when the replica did not announce an address.
     *
     * @param session the downstream session
     * @return the identity of the replica behind that session
     */
    public static @NotNull String replicaIdentity(@NotNull DownstreamSession session) {
        String addr = session.announceAddr();
        return (addr != null && !addr.isEmpty()) ? addr : ("session:" + session.sessionId());
    }

    /**
     * Registers a listener that is invoked on every acknowledgement of the slot, so a waiter can re-evaluate
     * its replica count whenever a replica makes progress.
     * <p>
     * The listener runs on the slot's worker thread, the same thread that owns the registry, and so must its
     * cancellation: the returned {@link Cancellable} is owner-thread-confined — invoke {@code cancel()} on the
     * slot's worker thread (a waiter on another thread posts the cancellation to the owner), never from
     * another thread.
     *
     * @param onAck the callback invoked on every ack
     * @return a handle to cancel the listener, on the slot's worker thread
     */
    public @NotNull Cancellable registerAckListener(@NotNull Runnable onAck) {
        Objects.requireNonNull(onAck, "onAck must not be null");

        long id = nextWaitListenerId++;
        ackListeners.put(id, onAck);
        return () -> {
            countCancelIfForeignThread();
            ackListeners.remove(id);
        };
    }

    /**
     * Registers a listener that is invoked when the registry is closed, ie. on demotion or failover, so a waiter
     * can answer with the current replica count instead of blocking until its timeout.
     * <p>
     * The listener runs on the slot's worker thread, the same thread that owns the registry, and so must its
     * cancellation: the returned {@link Cancellable} is owner-thread-confined — invoke {@code cancel()} on the
     * slot's worker thread, never from another thread.
     *
     * @param onClose the callback invoked when the registry is closed
     * @return a handle to cancel the listener, on the slot's worker thread
     */
    public @NotNull Cancellable registerCloseListener(@NotNull Runnable onClose) {
        Objects.requireNonNull(onClose, "onClose must not be null");

        long id = nextWaitListenerId++;
        closeListeners.put(id, onClose);
        return () -> {
            countCancelIfForeignThread();
            closeListeners.remove(id);
        };
    }

    private void countCancelIfForeignThread() {
        if (!oneSlot.isOwnedByCurrentThread()) {
            foreignThreadCancelCount.incrementAndGet();
        }
    }

    /**
     * Returns the number of registered ack and close listeners.
     *
     * @return the number of registered ack and close listeners — the event-driven {@code WAIT} waiters this
     * slot still carries
     */
    @TestOnly
    public int ackAndCloseListenerCount() {
        return ackListeners.size() + closeListeners.size();
    }

    /**
     * Returns how many listener cancellations were seen from a thread other than the slot's owner.
     *
     * @return how many listener cancellations were seen from a thread other than the slot's owner
     */
    @TestOnly
    public int foreignThreadCancelCount() {
        return foreignThreadCancelCount.get();
    }

    /**
     * Returns the owning slot index.
     *
     * @return slot index
     */
    public short slot() {
        return oneSlot.slot();
    }

    /**
     * Returns the current number of active downstream sessions.
     *
     * @return active session count
     */
    public int sessionCount() {
        return sessionsSnapshotCache.size();
    }

    /**
     * Returns the number of currently parked long-poll {@code FETCH} waiters.
     *
     * @return parked fetch count
     */
    public int pendingFetchCount() {
        return pendingFetches.size();
    }

    /**
     * Looks up a connected downstream session by its unique session ID.
     *
     * @param sessionId unique session identifier
     * @return the session, or {@code null} if not registered
     */
    public @Nullable DownstreamSession getSession(long sessionId) {
        return sessions.get(sessionId);
    }

    /**
     * Returns an immutable snapshot of all currently connected downstream sessions.
     *
     * @return immutable list of sessions
     */
    public List<DownstreamSession> sessionsSnapshot() {
        return sessionsSnapshotCache;
    }

    private void refreshSessionsSnapshot() {
        this.sessionsSnapshotCache = List.copyOf(sessions.values());
    }

    /**
     * Evicts all sessions whose inactivity duration strictly exceeds {@code idleTimeoutMs},
     * cancelling their parked waiters and timers immediately.
     *
     * @param idleTimeoutMs maximum idle time in milliseconds (must be {@code >= 0})
     * @return number of evicted sessions
     * @throws IllegalArgumentException if {@code idleTimeoutMs < 0}
     */
    public int evictStaleSessions(long idleTimeoutMs) {
        if (idleTimeoutMs < 0) {
            throw new IllegalArgumentException("idleTimeoutMs must be >= 0, got " + idleTimeoutMs);
        }
        long now = clockMs.getAsLong();
        var staleIds = new ArrayList<Long>();
        for (var session : sessions.values()) {
            if (now - session.lastActiveMs() > idleTimeoutMs) {
                staleIds.add(session.sessionId());
            }
        }
        for (var id : staleIds) {
            onDisconnect(id);
        }
        return staleIds.size();
    }

    /**
     * Cancels all parked long-poll waiters and timers, removes all sessions, and clears all {@code WAIT} listeners.
     */
    public void closeAll() {
        var sessionIds = new ArrayList<>(sessions.keySet());
        for (var id : sessionIds) {
            onDisconnect(id);
        }
        var remainingPendingIds = new ArrayList<>(pendingFetches.keySet());
        for (var id : remainingPendingIds) {
            cancelPendingFetch(id);
        }
        var remainingThrottleIds = new ArrayList<>(pendingThrottles.keySet());
        for (var id : remainingThrottleIds) {
            cancelPendingThrottle(id);
        }
        sessions.clear();
        refreshSessionsSnapshot();
        var pendingAckListeners = new ArrayList<>(ackListeners.values());
        ackListeners.clear();
        for (var listener : pendingAckListeners) {
            try {
                listener.run();
            } catch (RuntimeException e) {
                log.warn("WAIT ack listener callback failed on closeAll for slot {}", oneSlot.slot(), e);
            }
        }
        var pendingCloseListeners = new ArrayList<>(closeListeners.values());
        closeListeners.clear();
        for (var listener : pendingCloseListeners) {
            try {
                listener.run();
            } catch (RuntimeException e) {
                log.warn("WAIT close listener callback failed on closeAll for slot {}", oneSlot.slot(), e);
            }
        }
    }

    @Override
    public void cleanUp() {
        closeAll();
    }

    private WireReply buildFetchReply(long fromLsn, int maxBytes) {
        try {
            var readResult = binlog.readBatch(fromLsn, maxBytes);
            if (readResult.expired()) {
                return errorReply(ReplErrorCode.LSN_EXPIRED,
                        "Requested LSN " + fromLsn + " is older than earliestLsn " + binlog.earliestLsn());
            }
            var expanded = expandReadBatch(fromLsn, readResult.bytes(), maxBytes);
            return new WireReply(ReplMessageType.FETCH_BATCH,
                    new FetchBatchPayload(binlog.replId(), binlog.headLsn(), expanded.nextLsn(),
                            oneSlot.isReadonly(), serveSlotSupplier.getAsBoolean(), expanded.wireBytes()));
        } catch (IOException | RuntimeException e) {
            log.error("Failed to read/expand binlog batch for slot {}, fromLsn={}", oneSlot.slot(), fromLsn, e);
            return errorReply(ReplErrorCode.INTERNAL, "Failed to read binlog batch: " + e.getMessage());
        }
    }

    /**
     * The body of one {@code FETCH_BATCH}: the encoded wire items, and the LSN that follows the last
     * on-disk record they stand for.
     */
    private record ExpandedBatch(byte[] wireBytes, long nextLsn) {
    }

    /**
     * Expands the framed records of one {@link SeqBinlog#readBatch} into the wire item stream of a
     * {@code FETCH_BATCH}, every {@code BIG_STRING_REF} preceded by the inline chunks of its value.
     *
     * <p>The read is already bounded by {@code maxBytes} on disk, but a {@code BIG_STRING_REF} is about a
     * hundred bytes of metadata on disk while its value is up to 1 MiB on the wire, so the budget is enforced
     * again on the expanded size: a record is left to the next {@code FETCH}, together with everything after
     * it, when its unit would push the batch past {@code maxBytes}. The unit of inclusion is one record with
     * all of its chunks (the slave rejects a batch that ends with an incomplete big-string transfer), and the
     * first unit is always included so a replica always progresses; a batch is therefore at most one big
     * string plus framing. {@code nextLsn} is recomputed over the on-disk bytes of the included records, a
     * stale reference that puts nothing on the wire included.
     */
    private ExpandedBatch expandReadBatch(long fromLsn, byte[] framedRecords, int maxBytes) {
        var buf = ByteBuffer.wrap(framedRecords);
        var wireItems = new ArrayList<WireItem>();
        long wireBytes = 0L;
        long nextLsn = fromLsn;

        while (buf.hasRemaining()) {
            var rec = SeqBinlogRecord.decode(buf);
            if (wireBytes > 0
                    && wireBytes + BinlogPayloadCodec.WIRE_ITEM_HEADER_LENGTH + rec.payload().length > maxBytes) {
                // not even the bare record fits: do not read a big string that cannot be sent either
                break;
            }

            var unit = expandRecord(rec);
            long unitBytes = 0L;
            for (var item : unit) {
                unitBytes += BinlogPayloadCodec.wireItemEncodedLength(item);
            }
            if (wireBytes > 0 && wireBytes + unitBytes > maxBytes) {
                break;
            }

            wireItems.addAll(unit);
            wireBytes += unitBytes;
            nextLsn += rec.encodedLength();
        }

        return new ExpandedBatch(BinlogPayloadCodec.encodeWireItems(wireItems), nextLsn);
    }

    /**
     * The wire items of one binlog record: the inline chunks of its big string when it is a
     * {@code BIG_STRING_REF} whose file still exists, then the record itself.
     */
    private List<WireItem> expandRecord(SeqBinlogRecord rec) {
        if (rec.type() != SeqBinlogRecord.Type.BIG_STRING_REF) {
            return List.of(WireRecordItem.fromRecord(rec));
        }

        var ref = BigStringRefPayload.decode(rec.payload());
        var bigStringFiles = oneSlot.getBigStringFiles();
        byte[] data = bigStringFiles == null
                ? null
                : bigStringFiles.getBigStringBytes(ref.uuid(), ref.bucketIndex(), ref.keyHash(), false);
        if (data == null) {
            log.debug("Skip stale BIG_STRING_REF in FETCH_BATCH: file missing, slot={}, key={}, uuid={}, bucketIndex={}",
                    oneSlot.slot(), ref.key(), ref.uuid(), ref.bucketIndex());
            return List.of();
        }

        var items = new ArrayList<WireItem>();
        if (data.length == 0) {
            items.add(new WireBigChunkItem(ref.uuid(), ref.bucketIndex(), ref.keyHash(), 0, 0, new byte[0]));
        } else {
            for (int offset = 0; offset < data.length; offset += bigStringChunkSize) {
                int len = Math.min(bigStringChunkSize, data.length - offset);
                byte[] chunk = Arrays.copyOfRange(data, offset, offset + len);
                items.add(new WireBigChunkItem(
                        ref.uuid(), ref.bucketIndex(), ref.keyHash(), data.length, offset, chunk));
            }
        }
        items.add(WireRecordItem.fromRecord(rec));
        return items;
    }

    private DeferredResult scheduleThrottled(long sessionId, long delayMs, TimerScheduler timerScheduler,
                                             Supplier<@Nullable WireReply> replySupplier) {
        var pending = new PendingThrottle(sessionId);
        pendingThrottles.put(sessionId, pending);
        try {
            var handle = timerScheduler.schedule(delayMs, () -> pending.onTimerFire(replySupplier, timerScheduler));
            pending.setTimerHandle(handle);
        } catch (RuntimeException e) {
            cancelPendingThrottle(sessionId);
            throw e;
        }
        return new DeferredResult(pending.future);
    }

    private @Nullable WireReply executeDeferredFetch(long sessionId, DownstreamSession expectedSession,
                                                     long fromLsn, int requestedMaxBytes, long expectedReplId) {
        var session = sessions.get(sessionId);
        if (session == null || session != expectedSession) {
            return errorReply(ReplErrorCode.RETRYABLE, "Unknown session: " + sessionId);
        }
        if (binlog.replId() != expectedReplId || session.replId() != binlog.replId()) {
            onDisconnect(sessionId);
            return errorReply(ReplErrorCode.REPLID_MISMATCH, "Replication ID changed");
        }
        if (!serveSlotSupplier.getAsBoolean()) {
            return new WireReply(ReplMessageType.FETCH_BATCH,
                    new FetchBatchPayload(binlog.replId(), binlog.headLsn(), fromLsn,
                            oneSlot.isReadonly(), false, new byte[0]));
        }
        if (fromLsn > binlog.headLsn()) {
            return errorReply(ReplErrorCode.REPLID_MISMATCH,
                    "Requested LSN " + fromLsn + " exceeds headLsn " + binlog.headLsn());
        }
        int allowed = 0;
        int effectiveMax = requestedMaxBytes;
        if (flowMonitor != null && flowMonitor.isEnabled()) {
            allowed = flowMonitor.acquireBudget(requestedMaxBytes);
            if (allowed == 0) {
                return null;
            }
            effectiveMax = allowed;
        }
        var reply = buildFetchReply(fromLsn, effectiveMax);
        if (reply.payload() instanceof FetchBatchPayload batchPayload) {
            recordFlowUsage(allowed, batchPayload.recordBytes().length);
        }
        return reply;
    }

    private void recordFlowUsage(int allowed, int actualBytes) {
        if (flowMonitor == null) {
            return;
        }
        if (allowed > 0) {
            if (actualBytes < allowed) {
                flowMonitor.refund(allowed - actualBytes);
            } else if (actualBytes > allowed) {
                flowMonitor.recordUnthrottled(actualBytes - allowed);
            }
        } else {
            flowMonitor.recordUnthrottled(actualBytes);
        }
    }

    private void cancelPendingThrottle(long sessionId) {
        var pending = pendingThrottles.remove(sessionId);
        if (pending != null) {
            pending.onCancelled();
        }
    }

    private void cancelPendingFetch(long sessionId) {
        var pending = pendingFetches.remove(sessionId);
        var session = sessions.get(sessionId);
        if (session != null) {
            session.setHasPendingWaiter(false);
        }
        binlog.cancelWaiter(sessionId);
        if (pending != null) {
            pending.onCancelled();
        }
    }

    private void detachPending(long sessionId, PendingFetch pending) {
        pendingFetches.remove(sessionId, pending);
        var session = sessions.get(sessionId);
        if (session != null) {
            session.setHasPendingWaiter(false);
        }
    }

    private void notifyWaitListeners() {
        if (!ackListeners.isEmpty()) {
            var ackSnapshot = new ArrayList<>(ackListeners.values());
            for (var listener : ackSnapshot) {
                try {
                    listener.run();
                } catch (RuntimeException e) {
                    log.warn("WAIT ack listener callback failed for slot {}", oneSlot.slot(), e);
                }
            }
        }
    }

    private static WireReply errorReply(ReplErrorCode code, String message) {
        return new WireReply(ReplMessageType.ERROR, new ErrorPayload(code, message));
    }
}
