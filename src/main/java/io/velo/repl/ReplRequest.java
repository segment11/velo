package io.velo.repl;

import java.util.Arrays;

import io.netty.buffer.ByteBuf;
import org.jetbrains.annotations.TestOnly;

import io.velo.repl.v2.ReplMessageType;

/**
 * Represents a decoded frame in the X-REPL v2 replication protocol.
 */
public class ReplRequest {
    private long sessionId;
    private short slot;
    private ReplMessageType type;
    private int expectLength;
    private byte[] data;
    private int dataLength;

    /**
     * Gets the replication session identifier.
     *
     * @return the session identifier
     */
    public long getSessionId() {
        return sessionId;
    }

    /**
     * Gets the slot index.
     *
     * @return the slot index
     */
    public short getSlot() {
        return slot;
    }

    /**
     * Gets the replication message type.
     *
     * @return the message type
     */
    public ReplMessageType getType() {
        return type;
    }

    /**
     * Gets the payload bytes.
     *
     * @return the payload bytes
     */
    public byte[] getData() {
        return isFullyRead() ? data : Arrays.copyOf(data, dataLength);
    }

    /**
     * Gets the backing payload array directly without copying. Test only.
     *
     * @return the raw backing payload array
     */
    @TestOnly
    public byte[] getRawData() {
        return data;
    }

    /**
     * Sets the replication session identifier (test only).
     *
     * @param sessionId the session identifier
     */
    @TestOnly
    public void setSessionId(long sessionId) {
        this.sessionId = sessionId;
    }

    /**
     * Sets the slot index (test only).
     *
     * @param slot the slot index
     */
    @TestOnly
    public void setSlot(short slot) {
        this.slot = slot;
    }

    /**
     * Sets the replication message type (test only).
     *
     * @param type the message type
     */
    @TestOnly
    public void setType(ReplMessageType type) {
        this.type = type;
    }

    /**
     * Sets the payload bytes (test only).
     *
     * @param data the payload bytes
     */
    @TestOnly
    public void setData(byte[] data) {
        this.data = data;
        this.dataLength = data.length;
        this.expectLength = data.length;
    }

    /**
     * Creates a new decoded or partially decoded X-REPL v2 frame.
     *
     * @param sessionId    the replication session identifier
     * @param slot         the slot index
     * @param type         the message type
     * @param data         the initially read payload bytes
     * @param expectLength the expected total payload length (may be {@code 0} for empty payloads such as {@code BYE})
     */
    public ReplRequest(long sessionId, short slot, ReplMessageType type, byte[] data, int expectLength) {
        if (expectLength < 0) {
            throw new IllegalArgumentException("Repl request expected length should be non-negative");
        }
        if (data.length > expectLength) {
            throw new IllegalArgumentException("Repl request data length exceeds expected length");
        }

        this.sessionId = sessionId;
        this.slot = slot;
        this.type = type;
        this.expectLength = expectLength;
        this.dataLength = data.length;

        if (data.length == expectLength) {
            this.data = data;
        } else {
            this.data = new byte[expectLength];
            System.arraycopy(data, 0, this.data, 0, data.length);
        }
    }

    /**
     * Checks if the request payload is fully read.
     *
     * @return true if the request is fully read, false otherwise
     */
    public boolean isFullyRead() {
        return dataLength == expectLength;
    }

    /**
     * Gets the number of bytes left to read.
     *
     * @return the number of bytes left to read
     */
    public int leftToRead() {
        return expectLength - dataLength;
    }

    /**
     * Appends the next {@code n} payload bytes from {@code nettyBuf}.
     *
     * @param nettyBuf the source of bytes to read
     * @param n        the number of bytes to read
     */
    public void nextRead(ByteBuf nettyBuf, int n) {
        if (n <= 0) {
            throw new IllegalArgumentException("Repl request next read length should be positive");
        }
        if (dataLength + n > expectLength) {
            throw new IllegalArgumentException("Repl request next read exceeds expected length");
        }
        nettyBuf.readBytes(data, dataLength, n);
        dataLength += n;
    }

    /**
     * Creates a shallow copy of this request.
     *
     * @return a copy of the request
     */
    public ReplRequest copyShadow() {
        return new ReplRequest(sessionId, slot, type, getData(), expectLength);
    }
}
