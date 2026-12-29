package io.velo.repl.v2;

import java.io.IOException;
import java.util.Objects;
import java.util.concurrent.ThreadLocalRandom;

import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.velo.CompressedValue;
import io.velo.Dict;
import io.velo.DictMap;
import io.velo.NeedCleanUp;
import io.velo.command.AGroup;
import io.velo.persist.OneSlot;
import io.velo.persist.Wal;
import io.velo.repl.ReplContent;
import io.velo.repl.v2.BinlogPayloadCodec.AclUpdatePayload;
import io.velo.repl.v2.BinlogPayloadCodec.BigStringRefPayload;
import io.velo.repl.v2.BinlogPayloadCodec.DictPayload;
import io.velo.repl.v2.BinlogPayloadCodec.DynConfigPayload;
import io.velo.repl.v2.BinlogPayloadCodec.FlushPayload;
import io.velo.repl.v2.BinlogPayloadCodec.UpdateSeqPayload;
import io.velo.repl.v2.BinlogPayloadCodec.WalPutPayload;
import io.velo.repl.v2.BinlogPayloadCodec.WireBigChunkItem;
import io.velo.repl.v2.BinlogPayloadCodec.WireItem;
import io.velo.repl.v2.BinlogPayloadCodec.WireRecordItem;
import io.velo.repl.v2.DownstreamRegistry.Cancellable;
import io.velo.repl.v2.DownstreamRegistry.TimerScheduler;
import io.velo.repl.v2.ReplPayloads.ByeAckPayload;
import io.velo.repl.v2.ReplPayloads.ByePayload;
import io.velo.repl.v2.ReplPayloads.ErrorPayload;
import io.velo.repl.v2.ReplPayloads.FetchBatchPayload;
import io.velo.repl.v2.ReplPayloads.FetchPayload;
import io.velo.repl.v2.ReplPayloads.HelloPayload;
import io.velo.repl.v2.ReplPayloads.HiMode;
import io.velo.repl.v2.ReplPayloads.HiPayload;
import io.velo.repl.v2.ReplPayloads.SnapshotDataPayload;
import io.velo.repl.v2.ReplPayloads.SnapshotNextPayload;
import io.velo.reply.ErrorReply;

/**
 * Slot-worker-owned upstream replication session implementing the X-REPL v2 client state machine,
 * exponential reconnect backoff, single readiness invariant, and optional dual-role migration relay.
 *
 * <p>All methods are intended to run on the owning slot worker thread; this class is not thread-safe
 * for concurrent access.
 */
public class UpstreamSession implements NeedCleanUp {

    /** Default soft byte budget for each {@code SNAPSHOT_NEXT} batch (1 MiB). */
    public static final int DEFAULT_SNAPSHOT_MAX_BYTES = 1024 * 1024;

    /** Default soft byte budget for each {@code FETCH} batch (1 MiB). */
    public static final int DEFAULT_FETCH_MAX_BYTES = 1024 * 1024;

    /** Default server-side long-poll wait duration in milliseconds (1 s). */
    public static final int DEFAULT_FETCH_WAIT_MS = 1000;

    /** Default grace window added to {@code fetchWaitMs} for client-side request timeout (4 s). */
    public static final long DEFAULT_FETCH_TIMEOUT_GRACE_MS = 4000L;

    /** Initial reconnect backoff delay in milliseconds (200 ms). */
    public static final long INITIAL_BACKOFF_MS = 200L;

    /** Maximum reconnect backoff delay cap in milliseconds (5 s). */
    public static final long MAX_BACKOFF_MS = 5000L;

    /** Default maximum LSN byte lag considered caught up for read readiness (64 KiB). */
    public static final long DEFAULT_CATCH_UP_LAG_BYTES = 64 * 1024L;

    private static final Logger log = LoggerFactory.getLogger(UpstreamSession.class);

    /**
     * Explicit lifecycle states of an {@link UpstreamSession}.
     */
    public enum State {
        /** Constructed but not yet started. */
        INIT,
        /** Connecting to upstream master and awaiting {@code HI}. */
        HANDSHAKING,
        /** Streaming a full logical snapshot via {@code SNAPSHOT_NEXT}/{@code SNAPSHOT_DATA}. */
        SNAPSHOT,
        /** Long-polling incremental binlog records via {@code FETCH}/{@code FETCH_BATCH}. */
        STREAMING,
        /** Permanently closed terminal state. */
        CLOSED
    }

    /**
     * Persistence hook for saving and clearing the slave's {@code (replId, appliedLsn)} checkpoint.
     */
    public interface CheckpointStore {
        /**
         * Loads the persisted replication stream ID, or {@code 0} if none is saved.
         *
         * @return persisted replication ID
         */
        long loadReplId();

        /**
         * Loads the persisted applied LSN, or {@code 0} if none is saved.
         *
         * @return persisted applied LSN
         */
        long loadAppliedLsn();

        /**
         * Persists the given {@code (replId, appliedLsn)} checkpoint.
         *
         * @param replId     replication stream ID
         * @param appliedLsn last fully applied LSN
         */
        void save(long replId, long appliedLsn);

        /**
         * Clears any persisted checkpoint state.
         */
        void clear();
    }

    private final OneSlot oneSlot;
    private final short slot;
    private final short slotNumber;
    private final String masterHost;
    private final int masterPort;
    private final String announceAddr;
    private final long sessionId;

    private final UpstreamTransport transport;
    private final CheckpointStore checkpointStore;
    private final TimerScheduler timerScheduler;
    private final DictMap dictMap;
    private final BigStringStaging bigStringStaging;
    private final SnapshotApplier snapshotApplier;
    private final @Nullable SeqBinlog relayBinlog;
    private final @Nullable Runnable onClosedCallback;

    private final int snapshotMaxBytes;
    private final int fetchMaxBytes;
    private final int fetchWaitMs;
    private final long fetchTimeoutGraceMs;
    private final long catchUpLagBytes;

    private volatile State state = State.INIT;
    private volatile long savedReplId;
    private long savedAppliedLsn;
    private volatile long appliedLsn;
    private volatile long activeReplId;
    private long pendingBaseLsn;
    private volatile long lastMasterHeadLsn;
    private volatile long lastMasterSeq;
    private volatile long lastMasterTimeMillis;
    private volatile boolean masterReadonly;
    private volatile boolean caughtUp;
    private long currentBackoffMs;

    private boolean inFlightRequest;
    private long requestGeneration;
    private long connectGeneration;
    private long reconnectGeneration;
    private @Nullable Cancellable requestTimeoutTimer;
    private @Nullable Cancellable reconnectTimer;
    private boolean closedCallbackInvoked;

    /**
     * Creates a new {@link UpstreamSession} with default protocol budgets, random non-zero session ID,
     * {@link DictMap#getInstance()}, and no downstream relay binlog.
     *
     * @param oneSlot         owning slot
     * @param slotNumber      configured total slot count (must be {@code > 0})
     * @param masterHost      upstream master host (must not be blank)
     * @param masterPort      upstream master port (must be {@code > 0})
     * @param announceAddr    announced {@code host:port} for this slave (must not be null)
     * @param transport       outbound transport abstraction
     * @param checkpointStore persistence hook for {@code (replId, appliedLsn)}
     * @param timerScheduler  scheduler for request timeouts and reconnect backoff timers
     */
    public UpstreamSession(
            @NotNull OneSlot oneSlot,
            short slotNumber,
            @NotNull String masterHost,
            int masterPort,
            @NotNull String announceAddr,
            @NotNull UpstreamTransport transport,
            @NotNull CheckpointStore checkpointStore,
            @NotNull TimerScheduler timerScheduler
    ) {
        this(oneSlot, slotNumber, masterHost, masterPort, announceAddr,
                transport, checkpointStore, timerScheduler,
                0L, DictMap.getInstance(), null, null,
                DEFAULT_SNAPSHOT_MAX_BYTES, DEFAULT_FETCH_MAX_BYTES,
                DEFAULT_FETCH_WAIT_MS, DEFAULT_FETCH_TIMEOUT_GRACE_MS,
                DEFAULT_CATCH_UP_LAG_BYTES, null);
    }

    /**
     * Creates a new {@link UpstreamSession} with explicit configuration parameters.
     *
     * @param oneSlot             owning slot
     * @param slotNumber          configured total slot count (must be {@code > 0})
     * @param masterHost          upstream master host (must not be blank)
     * @param masterPort          upstream master port (must be {@code > 0})
     * @param announceAddr        announced {@code host:port} for this slave (must not be null)
     * @param transport           outbound transport abstraction
     * @param checkpointStore     persistence hook for {@code (replId, appliedLsn)}
     * @param timerScheduler      scheduler for request timeouts and reconnect backoff timers
     * @param sessionId           explicit session ID, or {@code 0} to generate a fresh random non-zero ID
     * @param dictMap             dictionary map to update when applying {@code DICT} items
     * @param relayBinlog         optional downstream {@link SeqBinlog} sink for dual-role migration relay
     *                            (pass {@code null} when {@link OneSlot} owns binlog logging directly)
     * @param onClosedCallback    optional one-shot callback invoked when transitioning to {@link State#CLOSED}
     * @param snapshotMaxBytes    soft byte budget for {@code SNAPSHOT_NEXT} batches (must be {@code > 0})
     * @param fetchMaxBytes       soft byte budget for {@code FETCH} batches (must be {@code > 0})
     * @param fetchWaitMs         server long-poll wait duration in milliseconds (must be {@code >= 0})
     * @param fetchTimeoutGraceMs extra grace duration in milliseconds added to {@code fetchWaitMs} (must be {@code >= 0})
     * @param catchUpLagBytes     maximum byte lag {@code headLsn - appliedLsn} considered caught up (must be {@code >= 0})
     * @param bigStringStaging    optional explicit {@link BigStringStaging} (if {@code null}, created from {@code oneSlot})
     */
    public UpstreamSession(
            @NotNull OneSlot oneSlot,
            short slotNumber,
            @NotNull String masterHost,
            int masterPort,
            @NotNull String announceAddr,
            @NotNull UpstreamTransport transport,
            @NotNull CheckpointStore checkpointStore,
            @NotNull TimerScheduler timerScheduler,
            long sessionId,
            @NotNull DictMap dictMap,
            @Nullable SeqBinlog relayBinlog,
            @Nullable Runnable onClosedCallback,
            int snapshotMaxBytes,
            int fetchMaxBytes,
            int fetchWaitMs,
            long fetchTimeoutGraceMs,
            long catchUpLagBytes,
            @Nullable BigStringStaging bigStringStaging
    ) {
        this.oneSlot = Objects.requireNonNull(oneSlot, "oneSlot must not be null");
        this.slot = oneSlot.slot();
        if (slotNumber <= 0) {
            throw new IllegalArgumentException("slotNumber must be > 0, got " + slotNumber);
        }
        this.slotNumber = slotNumber;
        if (masterHost == null || masterHost.isBlank()) {
            throw new IllegalArgumentException("masterHost must not be null or blank");
        }
        this.masterHost = masterHost;
        if (masterPort <= 0 || masterPort > 65535) {
            throw new IllegalArgumentException("masterPort must be in [1, 65535], got " + masterPort);
        }
        this.masterPort = masterPort;
        this.announceAddr = Objects.requireNonNull(announceAddr, "announceAddr must not be null");
        this.transport = Objects.requireNonNull(transport, "transport must not be null");
        this.checkpointStore = Objects.requireNonNull(checkpointStore, "checkpointStore must not be null");
        this.timerScheduler = Objects.requireNonNull(timerScheduler, "timerScheduler must not be null");
        this.dictMap = Objects.requireNonNull(dictMap, "dictMap must not be null");
        this.relayBinlog = relayBinlog;
        this.onClosedCallback = onClosedCallback;

        if (snapshotMaxBytes <= 0) {
            throw new IllegalArgumentException("snapshotMaxBytes must be > 0, got " + snapshotMaxBytes);
        }
        if (fetchMaxBytes <= 0) {
            throw new IllegalArgumentException("fetchMaxBytes must be > 0, got " + fetchMaxBytes);
        }
        if (fetchWaitMs < 0) {
            throw new IllegalArgumentException("fetchWaitMs must be >= 0, got " + fetchWaitMs);
        }
        if (fetchTimeoutGraceMs < 0) {
            throw new IllegalArgumentException("fetchTimeoutGraceMs must be >= 0, got " + fetchTimeoutGraceMs);
        }
        if (catchUpLagBytes < 0) {
            throw new IllegalArgumentException("catchUpLagBytes must be >= 0, got " + catchUpLagBytes);
        }
        this.snapshotMaxBytes = snapshotMaxBytes;
        this.fetchMaxBytes = fetchMaxBytes;
        this.fetchWaitMs = fetchWaitMs;
        this.fetchTimeoutGraceMs = fetchTimeoutGraceMs;
        this.catchUpLagBytes = catchUpLagBytes;

        this.sessionId = sessionId != 0L ? sessionId : generateSessionId();
        this.bigStringStaging = bigStringStaging != null
                ? bigStringStaging
                : new BigStringStaging(oneSlot.getBigStringFiles());
        this.snapshotApplier = new SnapshotApplier(oneSlot, this.bigStringStaging, this.dictMap);

        this.savedReplId = checkpointStore.loadReplId();
        this.savedAppliedLsn = Math.max(0L, checkpointStore.loadAppliedLsn());
        this.appliedLsn = this.savedAppliedLsn;
    }

    /**
     * Starts this upstream session by transitioning from {@link State#INIT} to {@link State#HANDSHAKING}.
     * No-op if already started or closed.
     */
    public void start() {
        if (state == State.INIT) {
            transitionTo(State.HANDSHAKING);
        }
    }

    /**
     * Permanently closes this session, best-effort sending {@code BYE} if connected,
     * closing the transport, cancelling timers, and purging any staged temporary files.
     */
    public void close() {
        transitionTo(State.CLOSED);
    }

    @Override
    public void cleanUp() {
        close();
    }

    /**
     * Dispatches an inbound X-REPL v2 frame delivered by the transport layer.
     *
     * @param frameSessionId session ID carried in the frame header
     * @param type           explicit message opcode
     * @param payloadBytes   raw payload bytes
     */
    public void onMessage(long frameSessionId, @Nullable ReplMessageType type, @Nullable byte[] payloadBytes) {
        if (state == State.INIT || state == State.CLOSED || reconnectTimer != null) {
            return;
        }
        if (frameSessionId != this.sessionId) {
            log.debug("Ignoring stale frame with sessionId={}, expected={}, type={}, slot={}",
                    frameSessionId, sessionId, type, slot);
            return;
        }
        if (type == null || payloadBytes == null) {
            log.warn("Ignoring malformed frame with null type or payload for slot {}, sessionId={}", slot, sessionId);
            return;
        }

        switch (type) {
            case HI -> handleHi(payloadBytes);
            case SNAPSHOT_DATA -> handleSnapshotData(payloadBytes);
            case FETCH_BATCH -> handleFetchBatch(payloadBytes);
            case ERROR -> handleError(payloadBytes);
            case BYE -> handleBye();
            case BYE_ACK -> handleByeAck();
            default -> log.warn("Ignoring unexpected inbound request opcode {} in state {} for slot {}, sessionId={}",
                    type, state, slot, sessionId);
        }
    }

    /**
     * Returns the current state machine state.
     *
     * @return current state
     */
    public State state() {
        return state;
    }

    /**
     * Returns this session's unique non-zero 64-bit identifier.
     *
     * @return session identifier
     */
    public long sessionId() {
        return sessionId;
    }

    /**
     * Returns whether this replica is currently caught up within {@code catchUpLagBytes}.
     *
     * @return {@code true} if caught up
     */
    public boolean isCaughtUp() {
        return caughtUp;
    }

    /**
     * Returns the last fully applied binlog LSN.
     *
     * @return applied LSN
     */
    public long appliedLsn() {
        return appliedLsn;
    }

    /**
     * Returns the persisted replication stream ID, or {@code 0} if not established.
     *
     * @return replication stream ID
     */
    public long replId() {
        return savedReplId;
    }

    /**
     * Returns the latest master head LSN observed in {@code HI} or {@code FETCH_BATCH}.
     *
     * @return last observed master head LSN
     */
    public long lastMasterHeadLsn() {
        return lastMasterHeadLsn;
    }

    /**
     * Returns whether the upstream master reported itself as read-only.
     *
     * @return {@code true} if master is read-only
     */
    public boolean isMasterReadonly() {
        return masterReadonly;
    }

    /**
     * Returns the upstream master host.
     *
     * @return master host
     */
    public String masterHost() {
        return masterHost;
    }

    /**
     * Returns the upstream master port.
     *
     * @return master port
     */
    public int masterPort() {
        return masterPort;
    }

    /**
     * Returns the owning slot index.
     *
     * @return slot index
     */
    public short slot() {
        return slot;
    }

    /**
     * Returns the current exponential reconnect backoff delay in milliseconds, or {@code 0} when healthy.
     *
     * @return current backoff delay in milliseconds
     */
    public long currentBackoffMs() {
        return currentBackoffMs;
    }

    /**
     * Returns the last master sequence number received via {@code UPDATE_SEQ}.
     *
     * @return last master sequence number
     */
    public long lastMasterSeq() {
        return lastMasterSeq;
    }

    /**
     * Returns the last master wall-clock timestamp received via {@code UPDATE_SEQ}.
     *
     * @return last master timestamp in milliseconds
     */
    public long lastMasterTimeMillis() {
        return lastMasterTimeMillis;
    }

    /**
     * Returns whether a protocol request is currently in flight awaiting a response from the master.
     *
     * @return {@code true} if a request is in flight
     */
    public boolean isInFlightRequest() {
        return inFlightRequest;
    }

    private void transitionTo(State next) {
        if (state == State.CLOSED) {
            return;
        }
        if (next == State.CLOSED) {
            closeInternal(true);
            return;
        }

        cancelRequestTimeoutTimer();
        cancelReconnectTimer();
        this.state = next;

        switch (next) {
            case HANDSHAKING -> {
                this.caughtUp = false;
                setSlotCanRead(false);
                bigStringStaging.purgeAll();
                this.inFlightRequest = false;
                if (transport.isConnected()) {
                    sendHello();
                } else {
                    connectTransport();
                }
            }
            case SNAPSHOT -> {
                this.caughtUp = false;
                setSlotCanRead(false);
                bigStringStaging.purgeAll();
                oneSlot.flush(false);
                clearCheckpoint();
                this.inFlightRequest = false;
                sendSnapshotNext();
            }
            case STREAMING -> {
                this.currentBackoffMs = 0L;
                bigStringStaging.purgeAll();
                this.inFlightRequest = false;
                sendFetch();
            }
            default -> throw new IllegalStateException("Unsupported target state: " + next);
        }
    }

    private void closeInternal(boolean sendBye) {
        if (state == State.CLOSED) {
            return;
        }
        cancelRequestTimeoutTimer();
        cancelReconnectTimer();
        this.state = State.CLOSED;
        this.inFlightRequest = false;
        this.requestGeneration++;
        this.connectGeneration++;
        this.caughtUp = false;
        setSlotCanRead(false);

        if (sendBye && transport.isConnected()) {
            try {
                transport.send(sessionId, slot, ReplMessageType.BYE, ByePayload.INSTANCE);
            } catch (RuntimeException e) {
                log.debug("Failed to send BYE during close for slot {}, sessionId={}", slot, sessionId, e);
            }
        }
        try {
            transport.close();
        } catch (RuntimeException e) {
            log.debug("Failed to close transport for slot {}, sessionId={}", slot, sessionId, e);
        }
        bigStringStaging.purgeAll();

        if (onClosedCallback != null && !closedCallbackInvoked) {
            closedCallbackInvoked = true;
            try {
                onClosedCallback.run();
            } catch (RuntimeException e) {
                log.warn("onClosedCallback failed for slot {}, sessionId={}", slot, sessionId, e);
            }
        }
    }

    private void connectTransport() {
        long attemptGen = ++connectGeneration;
        long connectReqToken = ++requestGeneration;
        try {
            transport.connect(
                    masterHost,
                    masterPort,
                    () -> onTransportConnected(attemptGen),
                    cause -> onTransportDisconnected(attemptGen, cause));
        } catch (RuntimeException e) {
            log.warn("Transport connect threw for slot {}, sessionId={}, master={}:{}",
                    slot, sessionId, masterHost, masterPort, e);
            if (state != State.CLOSED && connectGeneration == attemptGen) {
                scheduleReconnect();
            }
            return;
        }

        // If connect is asynchronous (neither callback fired synchronously), arm a connect timeout.
        if (state == State.HANDSHAKING
                && connectGeneration == attemptGen
                && requestGeneration == connectReqToken
                && !transport.isConnected()
                && reconnectTimer == null) {
            armRequestTimeoutTimer(connectReqToken);
        }
    }

    private void onTransportConnected(long gen) {
        if (state != State.HANDSHAKING || gen != connectGeneration) {
            return;
        }
        sendHello();
    }

    private void onTransportDisconnected(long gen, @Nullable Throwable cause) {
        if (state == State.CLOSED || gen != connectGeneration) {
            return;
        }
        log.warn("Upstream transport disconnected for slot {}, sessionId={}, state={}, master={}:{}, cause={}",
                slot, sessionId, state, masterHost, masterPort, cause);
        scheduleReconnect();
    }

    private void sendHello() {
        var payload = new HelloPayload(
                slotNumber,
                oneSlot.getBucketsPerSlot(),
                announceAddr,
                savedReplId,
                savedAppliedLsn);
        sendRequest(ReplMessageType.HELLO, payload);
    }

    private void sendSnapshotNext() {
        sendRequest(ReplMessageType.SNAPSHOT_NEXT, new SnapshotNextPayload(snapshotMaxBytes));
    }

    private void sendFetch() {
        sendRequest(ReplMessageType.FETCH, new FetchPayload(appliedLsn, fetchMaxBytes, fetchWaitMs));
    }

    private void sendRequest(ReplMessageType type, ReplContent payload) {
        if (state == State.CLOSED) {
            return;
        }
        cancelRequestTimeoutTimer();
        long reqToken = ++requestGeneration;
        this.inFlightRequest = true;
        armRequestTimeoutTimer(reqToken);
        try {
            transport.send(sessionId, slot, type, payload);
        } catch (RuntimeException e) {
            log.warn("Failed to send {} for slot {}, sessionId={}", type, slot, sessionId, e);
            if (state != State.CLOSED && requestGeneration == reqToken) {
                scheduleReconnect();
            }
        }
    }

    private void handleHi(byte[] payloadBytes) {
        if (state != State.HANDSHAKING || !inFlightRequest) {
            log.warn("Ignoring unexpected HI in state {} (inFlight={}) for slot {}, sessionId={}",
                    state, inFlightRequest, slot, sessionId);
            return;
        }
        cancelRequestTimeoutTimer();
        this.inFlightRequest = false;

        HiPayload hi;
        try {
            hi = HiPayload.decode(payloadBytes);
        } catch (RuntimeException e) {
            log.error("Failed to decode HI for slot {}, sessionId={}", slot, sessionId, e);
            scheduleReconnect();
            return;
        }

        this.masterReadonly = hi.masterReadonly();
        this.lastMasterHeadLsn = hi.headLsn();

        if (!hi.serveSlot()) {
            log.info("Master reported serveSlot=false in HI for slot {}, sessionId={}; closing", slot, sessionId);
            transitionTo(State.CLOSED);
            return;
        }

        this.activeReplId = hi.replId();
        this.pendingBaseLsn = hi.baseLsn();

        if (hi.mode() == HiMode.FULL_SNAPSHOT) {
            transitionTo(State.SNAPSHOT);
        } else {
            var backlog = replicaBacklogBinlog();
            if (backlog != null) {
                try {
                    alignReplicaBacklogOnIncremental(backlog, hi.replId(), hi.baseLsn());
                } catch (IOException | RuntimeException e) {
                    log.error("Failed to align replica SeqBinlog on HI(INCREMENTAL) for slot {}, sessionId={}",
                            slot, sessionId, e);
                    scheduleReconnect();
                    return;
                }
            }
            if (!persistCheckpoint(hi.replId(), hi.baseLsn())) {
                return;
            }
            transitionTo(State.STREAMING);
        }
    }

    private void handleSnapshotData(byte[] payloadBytes) {
        if (state != State.SNAPSHOT || !inFlightRequest) {
            log.warn("Ignoring unexpected SNAPSHOT_DATA in state {} (inFlight={}) for slot {}, sessionId={}",
                    state, inFlightRequest, slot, sessionId);
            return;
        }
        cancelRequestTimeoutTimer();
        this.inFlightRequest = false;

        boolean done;
        try {
            var data = SnapshotDataPayload.decode(payloadBytes);
            boolean batchDone = snapshotApplier.applyBatch(data.batchBytes());
            if (data.done() != batchDone) {
                throw new IOException("Mismatched SNAPSHOT_DATA done flag: payload=" + data.done()
                        + ", batch=" + batchDone);
            }
            if (data.done()) {
                var backlog = replicaBacklogBinlog();
                if (backlog != null) {
                    backlog.resetTo(this.activeReplId, this.pendingBaseLsn);
                } else if (relayBinlog != null) {
                    relayBinlog.rebase(0L);
                } else if (oneSlot.getDynConfig() != null && oneSlot.getDynConfig().isBinlogOn()
                        && oneSlot.getSeqBinlog() != null) {
                    oneSlot.getSeqBinlog().rebase(0L);
                }
            }
            done = data.done();
        } catch (IOException | RuntimeException e) {
            log.error("Failed to apply SNAPSHOT_DATA for slot {}, sessionId={}", slot, sessionId, e);
            bigStringStaging.purgeAll();
            scheduleReconnect();
            return;
        }

        if (done) {
            if (!persistCheckpoint(this.activeReplId, this.pendingBaseLsn)) {
                return;
            }
            transitionTo(State.STREAMING);
        } else {
            sendSnapshotNext();
        }
    }

    private void handleFetchBatch(byte[] payloadBytes) {
        if (state != State.STREAMING || !inFlightRequest) {
            log.warn("Ignoring unexpected FETCH_BATCH in state {} (inFlight={}) for slot {}, sessionId={}",
                    state, inFlightRequest, slot, sessionId);
            return;
        }
        cancelRequestTimeoutTimer();
        this.inFlightRequest = false;

        FetchBatchPayload batch;
        try {
            batch = FetchBatchPayload.decode(payloadBytes);
        } catch (RuntimeException e) {
            log.error("Failed to decode FETCH_BATCH for slot {}, sessionId={}", slot, sessionId, e);
            scheduleReconnect();
            return;
        }

        if (batch.replId() != this.savedReplId) {
            log.warn("FETCH_BATCH replId mismatch for slot {}, sessionId={}: expected={}, got={}; re-handshaking",
                    slot, sessionId, savedReplId, batch.replId());
            transitionTo(State.HANDSHAKING);
            return;
        }

        if (batch.nextLsn() < this.appliedLsn || batch.nextLsn() > batch.headLsn()) {
            log.error("FETCH_BATCH invalid nextLsn for slot {}, sessionId={}: appliedLsn={}, nextLsn={}, headLsn={}",
                    slot, sessionId, appliedLsn, batch.nextLsn(), batch.headLsn());
            scheduleReconnect();
            return;
        }

        if (batch.recordBytes().length > 0) {
            try {
                var wireItems = BinlogPayloadCodec.decodeWireItems(batch.recordBytes());
                for (WireItem item : wireItems) {
                    switch (item) {
                        case WireBigChunkItem chunk -> bigStringStaging.acceptChunk(
                                chunk.uuid(),
                                chunk.bucketIndex(),
                                chunk.keyHash(),
                                chunk.totalLen(),
                                chunk.offset(),
                                chunk.bytes());
                        case WireRecordItem rec -> {
                            if (bigStringStaging.hasInFlight()) {
                                throw new IOException("FETCH_BATCH encountered " + rec.type()
                                        + " while big-string chunk transfer is still in flight");
                            }
                            applyRecordItem(rec);
                        }
                    }
                }
                if (bigStringStaging.hasInFlight()) {
                    throw new IOException("FETCH_BATCH ended with incomplete big-string transfer");
                }
            } catch (IOException | RuntimeException e) {
                log.error("Failed to apply FETCH_BATCH for slot {}, sessionId={}, appliedLsn={}",
                        slot, sessionId, appliedLsn, e);
                bigStringStaging.purgeAll();
                scheduleReconnect();
                return;
            }
        }

        var backlog = replicaBacklogBinlog();
        if (backlog != null && backlog.headLsn() != batch.nextLsn()) {
            try {
                backlog.resetTo(this.savedReplId, batch.nextLsn());
            } catch (IOException | RuntimeException e) {
                log.error("Failed to realign replica SeqBinlog to nextLsn={} for slot {}, sessionId={}",
                        batch.nextLsn(), slot, sessionId, e);
                scheduleReconnect();
                return;
            }
        }

        this.masterReadonly = batch.masterReadonly();
        this.lastMasterHeadLsn = batch.headLsn();
        if (!persistCheckpoint(this.savedReplId, batch.nextLsn())) {
            return;
        }

        if (!batch.serveSlot()) {
            log.info("Master reported serveSlot=false in FETCH_BATCH for slot {}, sessionId={}; closing",
                    slot, sessionId);
            transitionTo(State.CLOSED);
            return;
        }

        boolean nowCaughtUp = (batch.headLsn() - this.appliedLsn) <= catchUpLagBytes;
        this.caughtUp = nowCaughtUp;
        setSlotCanRead(nowCaughtUp);

        sendFetch();
    }

    private @Nullable SeqBinlog replicaBacklogBinlog() {
        if (relayBinlog != null) {
            return null;
        }
        var dynConfig = oneSlot.getDynConfig();
        if (dynConfig == null || dynConfig.isBinlogOn()) {
            return null;
        }
        return oneSlot.getSeqBinlog();
    }

    private void alignReplicaBacklogOnIncremental(SeqBinlog backlog, long masterReplId, long baseLsn) throws IOException {
        if (backlog.replId() == masterReplId && backlog.headLsn() == baseLsn) {
            return;
        }
        if (backlog.headLsn() == baseLsn && backlog.replId() != 0L) {
            backlog.shiftReplId(masterReplId);
        } else {
            backlog.resetTo(masterReplId, baseLsn);
        }
    }

    private void applyRecordItem(WireRecordItem rec) throws IOException {
        var backlog = replicaBacklogBinlog();
        switch (rec.type()) {
            case WAL_PUT -> {
                var walPut = WalPutPayload.decode(rec.payload());
                boolean applied;
                if (walPut.isRemove() || CompressedValue.isDeleted(walPut.cvEncoded())) {
                    applied = oneSlot.removeIfSeqBigger(
                            walPut.key(), walPut.bucketIndex(), walPut.keyHash(), walPut.seq(), true);
                } else {
                    var cv = CompressedValue.decode(
                            walPut.cvEncoded(), Wal.keyBytes(walPut.key()), walPut.keyHash());
                    if (cv.getCompressedData() == null) {
                        cv.setCompressedData(new byte[0]);
                    }
                    applied = oneSlot.putIfSeqBigger(walPut.key(), walPut.bucketIndex(), cv, true);
                }
                if (backlog != null) {
                    backlog.append(rec.toRecord());
                } else if (applied && relayBinlog != null) {
                    relayBinlog.append(rec.toRecord());
                }
            }
            case BIG_STRING_REF -> {
                var ref = BigStringRefPayload.decode(rec.payload());
                var cv = CompressedValue.decode(ref.cvEncoded(), Wal.keyBytes(ref.key()), ref.keyHash());
                if (cv.getCompressedData() == null) {
                    cv.setCompressedData(new byte[0]);
                }
                boolean applied = oneSlot.putIfSeqBigger(ref.key(), ref.bucketIndex(), cv, true);
                if (!applied) {
                    var bigStringFiles = oneSlot.getBigStringFiles();
                    if (bigStringFiles != null && !bigStringFiles.containsUuid(ref.uuid())) {
                        bigStringFiles.deleteBigStringFileIfExist(ref.uuid(), ref.bucketIndex(), ref.keyHash());
                    }
                }
                if (backlog != null) {
                    backlog.append(rec.toRecord());
                } else if (applied && relayBinlog != null) {
                    relayBinlog.append(rec.toRecord());
                }
            }
            case DICT -> {
                var dictPayload = DictPayload.decode(rec.payload());
                if (dictPayload.seq() != Dict.SELF_ZSTD_DICT_SEQ) {
                    var dict = new Dict(dictPayload.dictBytes());
                    dict.setSeq(dictPayload.seq());
                    dict.setKeyPrefixOrSuffix(dictPayload.keyPrefixOrSuffix());
                    dictMap.putDictIfNotExist(dictPayload.keyPrefixOrSuffix(), dict);
                }
                if (backlog != null) {
                    backlog.append(rec.toRecord());
                } else if (relayBinlog != null) {
                    relayBinlog.append(rec.toRecord());
                }
            }
            case DYN_CONFIG -> {
                var dynCfg = DynConfigPayload.decode(rec.payload());
                oneSlot.getDynConfig().update(dynCfg.key(), dynCfg.value());
                if (backlog != null) {
                    backlog.append(rec.toRecord());
                } else if (relayBinlog != null) {
                    relayBinlog.append(rec.toRecord());
                }
            }
            case ACL_UPDATE -> {
                var aclUpdate = AclUpdatePayload.decode(rec.payload());
                var aGroup = new AGroup("acl", null, null);
                for (var line : aclUpdate.lines()) {
                    var reply = aGroup.execute(line);
                    if (reply instanceof ErrorReply e) {
                        throw new IllegalStateException("Apply acl update error: " + e.getMessage());
                    }
                }
                if (backlog != null) {
                    backlog.append(rec.toRecord());
                } else if (relayBinlog != null) {
                    relayBinlog.append(rec.toRecord());
                }
            }
            case FLUSH -> {
                FlushPayload.decode(rec.payload());
                oneSlot.flush();
                if (backlog != null) {
                    backlog.onFlushDb();
                } else if (relayBinlog != null) {
                    relayBinlog.onFlushDb();
                }
            }
            case UPDATE_SEQ -> {
                var updateSeq = UpdateSeqPayload.decode(rec.payload());
                this.lastMasterSeq = updateSeq.seq();
                this.lastMasterTimeMillis = updateSeq.timeMillis();
                if (backlog != null) {
                    backlog.append(rec.toRecord());
                } else if (relayBinlog != null) {
                    relayBinlog.append(rec.toRecord());
                }
            }
        }
    }

    private void handleError(byte[] payloadBytes) {
        if (!inFlightRequest) {
            log.warn("Ignoring unexpected ERROR without in-flight request in state {} for slot {}, sessionId={}",
                    state, slot, sessionId);
            return;
        }
        cancelRequestTimeoutTimer();
        this.inFlightRequest = false;

        ErrorPayload err;
        try {
            err = ErrorPayload.decode(payloadBytes);
        } catch (RuntimeException e) {
            log.error("Failed to decode ERROR frame for slot {}, sessionId={}", slot, sessionId, e);
            scheduleReconnect();
            return;
        }

        switch (err.code()) {
            case LSN_EXPIRED -> {
                log.warn("Received {} from master ({}:{}) for slot {}, sessionId={}: {}; resetting checkpoint",
                        err.code(), masterHost, masterPort, slot, sessionId, err.message());
                clearCheckpoint();
                transitionTo(State.HANDSHAKING);
            }
            case REPLID_MISMATCH -> {
                // Keep saved (replId, appliedLsn) for the re-handshake so HELLO can match PSYNC2 replId2
                // after SeqBinlog.shiftReplId(); if the master truly rebased, HI(FULL_SNAPSHOT) clears it.
                log.warn("Received {} from master ({}:{}) for slot {}, sessionId={}: {}; re-handshaking",
                        err.code(), masterHost, masterPort, slot, sessionId, err.message());
                transitionTo(State.HANDSHAKING);
            }
            case NOT_SERVING -> {
                log.error("Received fatal {} from master ({}:{}) for slot {}, sessionId={}: {}; closing session",
                        err.code(), masterHost, masterPort, slot, sessionId, err.message());
                transitionTo(State.CLOSED);
            }
            case RETRYABLE -> {
                // The master is not serving the slot yet (a migration target that has not caught up), it does
                // not know this session (a registration race between two connections of the same slave), or it
                // cancelled a parked fetch (a failover, a demotion prepare or a slot release closed the registry,
                // or the session was evicted while idle). All are transient: re-handshake instead of losing the
                // slot for good; a master that stopped serving the slot says so at the next HELLO.
                log.warn("Received {} from master ({}:{}) for slot {}, sessionId={}: {}; re-handshaking",
                        err.code(), masterHost, masterPort, slot, sessionId, err.message());
                scheduleReconnect();
            }
            case INCOMPATIBLE -> {
                log.error("Received fatal {} from master ({}:{}) for slot {}, sessionId={}: {}; closing session",
                        err.code(), masterHost, masterPort, slot, sessionId, err.message());
                transitionTo(State.CLOSED);
            }
            case INTERNAL -> {
                log.error("Received INTERNAL error from master ({}:{}) for slot {}, sessionId={}: {}; reconnecting",
                        masterHost, masterPort, slot, sessionId, err.message());
                scheduleReconnect();
            }
        }
    }

    private void handleBye() {
        if (transport.isConnected()) {
            try {
                transport.send(sessionId, slot, ReplMessageType.BYE_ACK, ByeAckPayload.INSTANCE);
            } catch (RuntimeException e) {
                log.debug("Failed to send BYE_ACK for slot {}, sessionId={}", slot, sessionId, e);
            }
        }
        closeInternal(false);
    }

    private void handleByeAck() {
        closeInternal(false);
    }

    private void scheduleReconnect() {
        if (state == State.CLOSED) {
            return;
        }
        cancelRequestTimeoutTimer();
        cancelReconnectTimer();
        this.inFlightRequest = false;
        this.requestGeneration++;
        this.connectGeneration++;

        this.caughtUp = false;
        setSlotCanRead(false);
        bigStringStaging.purgeAll();

        try {
            transport.close();
        } catch (RuntimeException e) {
            log.debug("Failed to close transport before reconnect for slot {}, sessionId={}", slot, sessionId, e);
        }

        this.currentBackoffMs = (this.currentBackoffMs == 0L)
                ? INITIAL_BACKOFF_MS
                : Math.min(MAX_BACKOFF_MS, this.currentBackoffMs * 2L);

        log.info("Scheduling upstream reconnect in {} ms for slot {}, sessionId={}, master={}:{}",
                currentBackoffMs, slot, sessionId, masterHost, masterPort);

        long reconnectToken = ++this.reconnectGeneration;
        this.reconnectTimer = timerScheduler.schedule(this.currentBackoffMs, () -> {
            if (state == State.CLOSED || reconnectGeneration != reconnectToken) {
                return;
            }
            this.reconnectTimer = null;
            transitionTo(State.HANDSHAKING);
        });
    }

    private void armRequestTimeoutTimer(long reqToken) {
        long timeoutMs = (long) fetchWaitMs + fetchTimeoutGraceMs;
        this.requestTimeoutTimer = timerScheduler.schedule(timeoutMs, () -> {
            if (state == State.CLOSED || requestGeneration != reqToken) {
                return;
            }
            this.requestTimeoutTimer = null;
            log.warn("Upstream request timed out after {} ms in state {} for slot {}, sessionId={}, master={}:{}",
                    timeoutMs, state, slot, sessionId, masterHost, masterPort);
            scheduleReconnect();
        });
    }

    private void cancelRequestTimeoutTimer() {
        var timer = this.requestTimeoutTimer;
        this.requestTimeoutTimer = null;
        if (timer != null) {
            try {
                timer.cancel();
            } catch (RuntimeException e) {
                log.debug("Failed to cancel request timeout timer for slot {}, sessionId={}", slot, sessionId, e);
            }
        }
    }

    private void cancelReconnectTimer() {
        this.reconnectGeneration++;
        var timer = this.reconnectTimer;
        this.reconnectTimer = null;
        if (timer != null) {
            try {
                timer.cancel();
            } catch (RuntimeException e) {
                log.debug("Failed to cancel reconnect timer for slot {}, sessionId={}", slot, sessionId, e);
            }
        }
    }

    private boolean persistCheckpoint(long newReplId, long newLsn) {
        try {
            checkpointStore.save(newReplId, newLsn);
        } catch (RuntimeException e) {
            log.error("Failed to save checkpoint (replId={}, appliedLsn={}) for slot {}, sessionId={}",
                    newReplId, newLsn, slot, sessionId, e);
            scheduleReconnect();
            return false;
        }
        this.savedReplId = newReplId;
        this.savedAppliedLsn = newLsn;
        this.appliedLsn = newLsn;
        return true;
    }

    private void clearCheckpoint() {
        checkpointStore.clear();
        this.savedReplId = 0L;
        this.savedAppliedLsn = 0L;
        this.appliedLsn = 0L;
    }

    private void setSlotCanRead(boolean canRead) {
        if (oneSlot.isCanRead() == canRead) {
            return;
        }
        try {
            oneSlot.setCanRead(canRead);
        } catch (IOException e) {
            log.error("Failed to update canRead={} for slot {}, sessionId={}", canRead, slot, sessionId, e);
        }
    }

    private static long generateSessionId() {
        long id = ThreadLocalRandom.current().nextLong();
        return id == 0L ? 1L : id;
    }
}
