package io.velo;

import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import io.activej.eventloop.Eventloop;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import io.velo.repl.v2.UpstreamSession;

/**
 * A class to store user-specific data for a socket connection in the Velo system.
 * This class holds various metadata and configuration settings related to a client connection.
 */
public class VeloUserDataInSocket {
    /**
     * Monotonic client id assigned by {@link SocketInspector#onConnect(TcpSocket)}.
     * Defaults to 0 until stamping occurs. Unlike {@code socket.hashCode()} this is unique
     * for the lifetime of the server, so {@code CLIENT KILL ID <n>} cannot misfire on a hash collision.
     */
    volatile long clientId = 0L;

    /**
     * Returns the monotonic client id assigned at connect time.
     *
     * @return the monotonic client id, or 0 if not yet stamped
     */
    public long getClientId() {
        return clientId;
    }

    /**
     * Sets the monotonic client id assigned at connect time.
     *
     * @param clientId the monotonic client id assigned at connect time
     */
    public void setClientId(long clientId) {
        this.clientId = clientId;
    }

    /**
     * The time when the client was established.
     */
    final long connectedTimeMillis = System.currentTimeMillis();

    /**
     * Returns the connect-time epoch milliseconds.
     *
     * @return the connect-time epoch millis, used by {@code CLIENT KILL MAXAGE}
     */
    public long getConnectedTimeMillis() {
        return connectedTimeMillis;
    }

    /**
     * The time when the last command was sent.
     */
    volatile long lastSendCommandTimeMillis = System.currentTimeMillis();

    /**
     * The last command sent by the client.
     */
    volatile String lastSendCommand = null;

    /**
     * The number of commands sent by the client.
     */
    volatile long sendCommandCount = 0;

    /**
     * Per-slot write position bound to the slot's binlog replication stream ID.
     *
     * @param replId the binlog replication stream ID, or {@code 0} when unknown/unbound
     * @param lsn    the binlog LSN after the write
     */
    public record SlotLsn(long replId, long lsn) {
    }

    /**
     * The last binlog LSN written by the client per slot, used by {@code WAIT}.
     * <p>
     * A cross slot write is done by several slot workers at the same time and the writes complete in
     * completion order, not in pipeline order, so the table is written concurrently and keeps the highest
     * LSN of every slot.
     */
    private final ConcurrentHashMap<Short, SlotLsn> lastLsnBySlot = new ConcurrentHashMap<>();

    /**
     * Returns an immutable snapshot of the last written LSN per slot.
     *
     * @return an immutable snapshot of the last written LSN per slot
     */
    public @NotNull Map<Short, Long> getLastLsnBySlot() {
        if (lastLsnBySlot.isEmpty()) {
            return Map.of();
        }
        var copy = new HashMap<Short, Long>(lastLsnBySlot.size());
        for (var entry : lastLsnBySlot.entrySet()) {
            copy.put(entry.getKey(), entry.getValue().lsn());
        }
        return Map.copyOf(copy);
    }

    /**
     * Returns an immutable snapshot of the last written {@link SlotLsn} per slot.
     *
     * @return an immutable snapshot of the last written {@link SlotLsn} per slot
     */
    public @NotNull Map<Short, SlotLsn> getLastSlotLsnBySlot() {
        return Map.copyOf(lastLsnBySlot);
    }

    /**
     * Records the LSN written on the given slot, keeping the highest LSN of every slot.
     *
     * @param slot the slot the write happened on
     * @param lsn  the binlog LSN after the write
     */
    public void recordLastLsn(short slot, long lsn) {
        recordLastLsn(slot, 0L, lsn);
    }

    /**
     * Records the LSN written on the given slot under the given replication stream ID.
     * Same {@code replId} keeps the maximum LSN; a different {@code replId} (after {@code SeqBinlog.rebase})
     * replaces the superseded entry.
     *
     * @param slot   the slot the write happened on
     * @param replId the binlog replication stream ID, or {@code 0} when unbound
     * @param lsn    the binlog LSN after the write
     */
    public void recordLastLsn(short slot, long replId, long lsn) {
        lastLsnBySlot.merge(slot, new SlotLsn(replId, lsn),
                (existing, incoming) -> existing.replId() == incoming.replId()
                        ? new SlotLsn(existing.replId(), Math.max(existing.lsn(), incoming.lsn()))
                        : incoming);
    }

    /**
     * Drops the recorded write LSNs of the given slots — the entries a {@code WAIT} found unsatisfiable. That
     * {@code WAIT} answered by rule for them; dropping them lets the later {@code WAIT}s of the connection reflect
     * its live slots. Only the net worker calls this, when it produces that {@code WAIT}'s reply.
     *
     * @param slots the slots whose entries are dropped
     */
    public void dropLastLsnBySlot(@NotNull Collection<Short> slots) {
        for (var slot : slots) {
            lastLsnBySlot.remove(slot);
        }
    }

    /**
     * Drops the recorded write LSNs, the {@code WAIT} reply was produced for them.
     */
    public void clearLastLsnBySlot() {
        lastLsnBySlot.clear();
    }

    /**
     * The number of bytes sent from the client.
     */
    volatile long netInBytesLength = 0;
    /**
     * The number of bytes sent to the client.
     */
    volatile long netOutBytesLength = 0;

    /**
     * The authenticated user associated with the socket connection.
     */
    volatile String authUser = null;

    /**
     * Indicates whether the connection uses RESP3 protocol.
     */
    volatile boolean isResp3 = false;

    /**
     * The name of the library used by the client.
     */
    volatile String libName = null;

    /**
     * Sets the name of the library used by the client.
     *
     * @param libName the name of the library used by the client
     */
    public void setLibName(String libName) {
        this.libName = libName;
    }

    /**
     * The version of the library used by the client.
     */
    volatile String libVer = null;

    /**
     * Sets the version of the library used by the client.
     *
     * @param libVer the version of the library used by the client
     */
    public void setLibVer(String libVer) {
        this.libVer = libVer;
    }

    /**
     * Indicates whether the connection is read-only.
     */
    volatile boolean isConnectionReadonly = false;

    /**
     * Whether the socket should be closed after the next reply is written — the Velo
     * equivalent of Redis {@code CLIENT CLOSE_AFTER_REPLY}, used by {@code CLIENT KILL}
     * when the calling client kills itself so the {@code +OK} reply is not lost.
     *
     * <p>{@code volatile}: the flag is set on the worker that handles {@code CLIENT KILL} and read
     * on the worker that writes the reply. Those are usually the same thread, but when the reply of
     * an earlier command is still queued the reader is the socket's net worker, so the write has to
     * be visible across threads. It is always cleared by the thread that consumed it, and the close
     * itself is submitted to the socket's reactor, which adds the happens-before for the close.
     */
    volatile boolean closeAfterReply = false;

    /**
     * Checks whether the socket should be closed after the next reply is written.
     *
     * @return whether the socket should be closed after the next reply is written
     */
    public boolean isCloseAfterReply() {
        return closeAfterReply;
    }

    /**
     * Sets whether the socket should be closed after the next reply is written.
     *
     * @param closeAfterReply whether the socket should be closed after the next reply is written
     */
    public void setCloseAfterReply(boolean closeAfterReply) {
        this.closeAfterReply = closeAfterReply;
    }

    /**
     * Enum to represent the reply mode for the socket connection.
     */
    public enum ReplyMode {
        /** Normal mode: send replies to commands. */
        on,
        /** Off mode: suppress all command replies. */
        off,
        /** Skip mode: skip the reply for the next command only. */
        skip;

        /**
         * Converts a string to the corresponding ReplyMode enum value.
         *
         * @param str the string representation of the reply mode
         * @return the ReplyMode enum value
         */
        public static ReplyMode from(String str) {
            return switch (str) {
                case "off" -> off;
                case "skip" -> skip;
                default -> on;
            };
        }
    }

    /**
     * The current reply mode for the socket connection.
     */
    volatile ReplyMode replyMode = ReplyMode.on;

    /**
     * Sets the reply mode for the socket connection.
     *
     * @param replyMode the new reply mode
     */
    public void setReplyMode(ReplyMode replyMode) {
        this.replyMode = replyMode;
    }

    /**
     * Returns the current reply mode (test only).
     *
     * @return the reply mode
     */
    @TestOnly
    public ReplyMode getReplyMode() {
        return replyMode;
    }

    /**
     * The last scan assign cursor used in the socket connection.
     */
    private volatile long lastScanAssignCursor = 0;

    /**
     * Returns the last scan assign cursor.
     *
     * @return the last scan assign cursor
     */
    public long getLastScanAssignCursor() {
        return lastScanAssignCursor;
    }

    /**
     * Sets the last scan assign cursor.
     *
     * @param lastScanAssignCursor the new last scan assign cursor
     */
    public void setLastScanAssignCursor(long lastScanAssignCursor) {
        this.lastScanAssignCursor = lastScanAssignCursor;
    }

    /**
     * The beginning scan sequence for the socket connection.
     */
    private volatile long beginScanSeq = 0;

    /**
     * Returns the beginning scan sequence.
     *
     * @return the beginning scan sequence
     */
    public long getBeginScanSeq() {
        return beginScanSeq;
    }

    /**
     * Sets the beginning scan sequence.
     *
     * @param beginScanSeq the new beginning scan sequence
     */
    public void setBeginScanSeq(long beginScanSeq) {
        this.beginScanSeq = beginScanSeq;
    }

    /**
     * The name of the client associated with the socket connection.
     */
    private volatile String clientName;

    /**
     * Returns the name of the client.
     *
     * @return the name of the client
     */
    public String getClientName() {
        return clientName;
    }

    /**
     * Sets the name of the client.
     *
     * @param clientName the new name of the client
     */
    public void setClientName(String clientName) {
        this.clientName = clientName;
    }

    /**
     * The {@link UpstreamSession} owning this outbound slave-to-master TCP client socket, or {@code null}.
     */
    @Nullable
    volatile UpstreamSession upstreamSessionInTcpClient = null;

    /**
     * Returns the {@link UpstreamSession} for an outbound slave TCP client socket.
     *
     * @return the {@link UpstreamSession}, or {@code null} for normal client sockets
     */
    public @Nullable UpstreamSession getUpstreamSessionInTcpClient() {
        return upstreamSessionInTcpClient;
    }

    /**
     * Downstream session ID registered on this inbound master-side replication socket via {@code HELLO}, or {@code 0}.
     */
    private volatile long downstreamSessionId = 0L;

    /**
     * Owning slot index for {@link #downstreamSessionId}, or {@code -1} if unset.
     */
    private volatile short downstreamSlot = -1;

    /**
     * Returns the downstream replication session ID bound to this socket.
     *
     * @return the downstream replication session ID, or {@code 0} if none
     */
    public long getDownstreamSessionId() {
        return downstreamSessionId;
    }

    /**
     * Sets the downstream replication session ID bound to this socket.
     *
     * @param downstreamSessionId the downstream replication session ID bound to this socket
     */
    public void setDownstreamSessionId(long downstreamSessionId) {
        this.downstreamSessionId = downstreamSessionId;
    }

    /**
     * Returns the slot index bound to {@link #getDownstreamSessionId()}.
     *
     * @return the bound slot index, or {@code -1} if none
     */
    public short getDownstreamSlot() {
        return downstreamSlot;
    }

    /**
     * Sets the slot index bound to {@link #getDownstreamSessionId()}.
     *
     * @param downstreamSlot the slot index bound to {@link #getDownstreamSessionId()}
     */
    public void setDownstreamSlot(short downstreamSlot) {
        this.downstreamSlot = downstreamSlot;
    }

    volatile Eventloop netWorkerEventloop;

    /**
     * Constructs a new instance of VeloUserDataInSocket with default values.
     */
    public VeloUserDataInSocket() {
    }

    /**
     * Constructs a new instance of VeloUserDataInSocket for an outbound slave TCP client socket.
     *
     * @param upstreamSessionInTcpClient the {@link UpstreamSession} owning the outbound connection
     */
    public VeloUserDataInSocket(@Nullable UpstreamSession upstreamSessionInTcpClient) {
        this.upstreamSessionInTcpClient = upstreamSessionInTcpClient;
    }
}