package io.velo.repl.v2;

import java.util.Objects;

import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/**
 * Represents one connected downstream replica session managed by {@link DownstreamRegistry}.
 *
 * <p>Sessions are keyed strictly by their unique {@code long sessionId} rather than by announced
 * {@code host:port} address, so multiple downstream connections sharing an {@code announceAddr}
 * never collide.
 */
public final class DownstreamSession {
    private final long sessionId;
    private final String announceAddr;
    private final long replId;
    private volatile long ackedLsn;
    private volatile long lastActiveMs;
    private volatile boolean inSnapshot;
    private @Nullable SnapshotReader snapshotCursor;
    private boolean hasPendingWaiter;

    /**
     * Creates a new downstream session.
     *
     * @param sessionId    unique session identifier
     * @param announceAddr replica announced {@code host:port} string (must not be {@code null})
     * @param replId       replication stream ID the session was created under, ie. the master's {@code replId}
     *                     at {@code HELLO}; {@code ackedLsn} is an offset in that stream
     * @param nowMs        creation timestamp in epoch milliseconds
     */
    DownstreamSession(long sessionId, @NotNull String announceAddr, long replId, long nowMs) {
        this.sessionId = sessionId;
        this.announceAddr = Objects.requireNonNull(announceAddr, "announceAddr must not be null");
        this.replId = replId;
        this.lastActiveMs = nowMs;
    }

    /**
     * Returns the replication stream ID this session was created under at {@code HELLO}; {@link #ackedLsn()}
     * is an offset in that stream. It differs from the master's current {@code replId} once the master
     * rebased its binlog, ie. when the acknowledgement is stale.
     *
     * @return the replication stream ID of this session
     */
    public long replId() {
        return replId;
    }

    /**
     * Returns this session's unique identifier.
     *
     * @return the unique session ID
     */
    public long sessionId() {
        return sessionId;
    }

    /**
     * Returns the replica's announced {@code host:port} address for observability.
     *
     * @return the announced address string
     */
    public String announceAddr() {
        return announceAddr;
    }

    /**
     * Returns the highest LSN acknowledged by this downstream replica via {@code HELLO} or {@code FETCH}.
     *
     * @return the acknowledged LSN
     */
    public long ackedLsn() {
        return ackedLsn;
    }

    void setAckedLsn(long ackedLsn) {
        this.ackedLsn = ackedLsn;
    }

    /**
     * Returns the timestamp (in milliseconds) of the last request received on this session.
     *
     * @return last activity timestamp in milliseconds
     */
    public long lastActiveMs() {
        return lastActiveMs;
    }

    void touch(long nowMs) {
        this.lastActiveMs = nowMs;
    }

    /**
     * Returns whether this session is currently streaming an initial full snapshot.
     *
     * @return {@code true} while streaming a full snapshot, {@code false} during incremental replication
     */
    public boolean isInSnapshot() {
        return inSnapshot;
    }

    /**
     * Updates whether this session is currently streaming an initial full snapshot.
     *
     * @param inSnapshot {@code true} if streaming a snapshot, {@code false} otherwise
     */
    public void setInSnapshot(boolean inSnapshot) {
        this.inSnapshot = inSnapshot;
    }

    @Nullable SnapshotReader snapshotCursor() {
        return snapshotCursor;
    }

    void setSnapshotCursor(@Nullable SnapshotReader snapshotCursor) {
        this.snapshotCursor = snapshotCursor;
    }

    /**
     * Returns whether this session currently has a parked long-poll {@code FETCH} waiter.
     *
     * @return {@code true} if a long-poll {@code FETCH} is currently parked
     */
    public boolean hasPendingWaiter() {
        return hasPendingWaiter;
    }

    void setHasPendingWaiter(boolean hasPendingWaiter) {
        this.hasPendingWaiter = hasPendingWaiter;
    }

    @Override
    public String toString() {
        return "DownstreamSession{"
                + "sessionId=" + sessionId
                + ", announceAddr='" + announceAddr + '\''
                + ", ackedLsn=" + ackedLsn
                + ", inSnapshot=" + inSnapshot
                + '}';
    }
}
