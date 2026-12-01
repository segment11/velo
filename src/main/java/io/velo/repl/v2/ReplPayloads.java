package io.velo.repl.v2;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

import io.activej.bytebuf.ByteBuf;

import io.velo.repl.ReplContent;

/**
 * Wire payload records and binary codecs for all X-REPL v2 protocol messages.
 *
 * <p>Every payload implements {@link ReplContent} for direct framing into ActiveJ {@link ByteBuf}s,
 * exposes a convenience {@code encode()} method, and provides a strict {@code decode(byte[])}
 * method validating bounds, enum/boolean encodings, and absence of trailing bytes.
 */
public final class ReplPayloads {

    private ReplPayloads() {
    }

    /**
     * Handshake synchronization mode selected by the master in {@link HiPayload}.
     */
    public enum HiMode {
        /** Slave can resume incrementally from {@code baseLsn} via {@code FETCH}. */
        INCREMENTAL((byte) 1),

        /** Slave must stream a full logical snapshot via {@code SNAPSHOT_NEXT} before {@code FETCH}. */
        FULL_SNAPSHOT((byte) 2);

        /** Explicit 1-byte wire code. */
        public final byte code;

        HiMode(byte code) {
            this.code = code;
        }

        /**
         * Resolves a {@link HiMode} from its 1-byte wire code.
         *
         * @param code the 1-byte wire code
         * @return the matching {@link HiMode}
         * @throws IllegalArgumentException if {@code code} is not a recognized mode
         */
        public static HiMode fromCode(byte code) {
            return switch (code) {
                case 1 -> INCREMENTAL;
                case 2 -> FULL_SNAPSHOT;
                default -> throw new IllegalArgumentException("Unknown X-REPL v2 HiMode code: " + code);
            };
        }
    }

    /**
     * Slave-to-master {@link ReplMessageType#HELLO} handshake payload.
     *
     * @param slotNumber     slave configured slot count (must be {@code > 0})
     * @param bucketsPerSlot slave configured buckets per slot (must be {@code > 0})
     * @param announceAddr   slave announced {@code host:port} string (must not be {@code null})
     * @param savedReplId    last persisted replication ID (or {@code 0} if none)
     * @param savedLsn       last persisted applied LSN (must be {@code >= 0})
     */
    public record HelloPayload(
            short slotNumber,
            int bucketsPerSlot,
            String announceAddr,
            long savedReplId,
            long savedLsn
    ) implements ReplContent {

        /**
         * Validates handshake payload invariants.
         *
         * @throws IllegalArgumentException if any field violates protocol constraints
         */
        public HelloPayload {
            if (slotNumber <= 0) {
                throw new IllegalArgumentException("slotNumber must be > 0, got " + slotNumber);
            }
            if (bucketsPerSlot <= 0) {
                throw new IllegalArgumentException("bucketsPerSlot must be > 0, got " + bucketsPerSlot);
            }
            if (announceAddr == null) {
                throw new IllegalArgumentException("announceAddr must not be null");
            }
            if (savedLsn < 0) {
                throw new IllegalArgumentException("savedLsn must be >= 0, got " + savedLsn);
            }
        }

        @Override
        public int encodeLength() {
            return 2 + 4 + 4 + utf8EncodedLength(announceAddr) + 8 + 8;
        }

        @Override
        public void encodeTo(ByteBuf toBuf) {
            var addrBytes = announceAddr.getBytes(StandardCharsets.UTF_8);
            toBuf.writeShort(slotNumber);
            toBuf.writeInt(bucketsPerSlot);
            toBuf.writeInt(addrBytes.length);
            toBuf.write(addrBytes);
            toBuf.writeLong(savedReplId);
            toBuf.writeLong(savedLsn);
        }

        /**
         * Encodes this payload into a newly allocated byte array.
         *
         * @return the encoded wire bytes
         */
        public byte[] encode() {
            return encodeContent(this);
        }

        /**
         * Decodes a {@link HelloPayload} from its wire representation.
         *
         * @param bytes the encoded wire bytes
         * @return the decoded payload
         * @throws IllegalArgumentException if {@code bytes} is null, truncated, malformed, or has trailing bytes
         */
        public static HelloPayload decode(byte[] bytes) {
            var buf = wrapNonNull(bytes, "HelloPayload");
            requireRemaining(buf, 2 + 4, "HelloPayload header");
            short slotNumber = buf.getShort();
            int bucketsPerSlot = buf.getInt();
            var addr = readUtf8String(buf, "HelloPayload announceAddr");
            requireRemaining(buf, 8 + 8, "HelloPayload lsn fields");
            long savedReplId = buf.getLong();
            long savedLsn = buf.getLong();
            requireNoTrailingBytes(buf, "HelloPayload");
            return new HelloPayload(slotNumber, bucketsPerSlot, addr, savedReplId, savedLsn);
        }
    }

    /**
     * Master-to-slave {@link ReplMessageType#HI} handshake response payload.
     *
     * @param mode           synchronization mode selected by the master
     * @param replId         master's current replication ID
     * @param baseLsn        LSN at which incremental {@code FETCH} should begin
     * @param headLsn        master's current head LSN
     * @param masterReadonly whether the master is currently read-only
     * @param serveSlot      whether the master is actively serving this slot
     */
    public record HiPayload(
            HiMode mode,
            long replId,
            long baseLsn,
            long headLsn,
            boolean masterReadonly,
            boolean serveSlot
    ) implements ReplContent {

        private static final int ENCODED_LENGTH = 1 + 8 + 8 + 8 + 1 + 1;

        /**
         * Validates {@link HiPayload} invariants.
         *
         * @throws IllegalArgumentException if {@code mode} is null or any LSN is negative
         */
        public HiPayload {
            if (mode == null) {
                throw new IllegalArgumentException("mode must not be null");
            }
            if (baseLsn < 0) {
                throw new IllegalArgumentException("baseLsn must be >= 0, got " + baseLsn);
            }
            if (headLsn < 0) {
                throw new IllegalArgumentException("headLsn must be >= 0, got " + headLsn);
            }
        }

        @Override
        public int encodeLength() {
            return ENCODED_LENGTH;
        }

        @Override
        public void encodeTo(ByteBuf toBuf) {
            toBuf.writeByte(mode.code);
            toBuf.writeLong(replId);
            toBuf.writeLong(baseLsn);
            toBuf.writeLong(headLsn);
            toBuf.writeByte(masterReadonly ? (byte) 1 : (byte) 0);
            toBuf.writeByte(serveSlot ? (byte) 1 : (byte) 0);
        }

        /**
         * Encodes this payload into a newly allocated byte array.
         *
         * @return the encoded wire bytes
         */
        public byte[] encode() {
            return encodeContent(this);
        }

        /**
         * Decodes a {@link HiPayload} from its wire representation.
         *
         * @param bytes the encoded wire bytes
         * @return the decoded payload
         * @throws IllegalArgumentException if {@code bytes} is null, truncated, malformed, or has trailing bytes
         */
        public static HiPayload decode(byte[] bytes) {
            var buf = wrapExactLength(bytes, ENCODED_LENGTH, "HiPayload");
            var mode = HiMode.fromCode(buf.get());
            long replId = buf.getLong();
            long baseLsn = buf.getLong();
            long headLsn = buf.getLong();
            boolean masterReadonly = readBoolean(buf, "HiPayload masterReadonly");
            boolean serveSlot = readBoolean(buf, "HiPayload serveSlot");
            return new HiPayload(mode, replId, baseLsn, headLsn, masterReadonly, serveSlot);
        }
    }

    /**
     * Slave-to-master {@link ReplMessageType#SNAPSHOT_NEXT} pull request payload.
     *
     * @param maxBytes soft byte budget for the returned snapshot batch (must be {@code > 0})
     */
    public record SnapshotNextPayload(int maxBytes) implements ReplContent {

        private static final int ENCODED_LENGTH = 4;

        /**
         * Validates that {@code maxBytes} is positive.
         *
         * @throws IllegalArgumentException if {@code maxBytes <= 0}
         */
        public SnapshotNextPayload {
            if (maxBytes <= 0) {
                throw new IllegalArgumentException("maxBytes must be > 0, got " + maxBytes);
            }
        }

        @Override
        public int encodeLength() {
            return ENCODED_LENGTH;
        }

        @Override
        public void encodeTo(ByteBuf toBuf) {
            toBuf.writeInt(maxBytes);
        }

        /**
         * Encodes this payload into a newly allocated byte array.
         *
         * @return the encoded wire bytes
         */
        public byte[] encode() {
            return encodeContent(this);
        }

        /**
         * Decodes a {@link SnapshotNextPayload} from its wire representation.
         *
         * @param bytes the encoded wire bytes
         * @return the decoded payload
         * @throws IllegalArgumentException if {@code bytes} is null, not 4 bytes, or has non-positive {@code maxBytes}
         */
        public static SnapshotNextPayload decode(byte[] bytes) {
            var buf = wrapExactLength(bytes, ENCODED_LENGTH, "SnapshotNextPayload");
            return new SnapshotNextPayload(buf.getInt());
        }
    }

    /**
     * Master-to-slave {@link ReplMessageType#SNAPSHOT_DATA} response payload.
     *
     * @param done       {@code true} when this batch completes the logical snapshot
     * @param batchBytes encoded {@link SnapshotItem.SnapshotBatch} bytes (or empty array)
     */
    public record SnapshotDataPayload(boolean done, byte[] batchBytes) implements ReplContent {

        /**
         * Validates non-null {@code batchBytes}.
         *
         * @throws IllegalArgumentException if {@code batchBytes} is null
         */
        public SnapshotDataPayload {
            if (batchBytes == null) {
                throw new IllegalArgumentException("batchBytes must not be null");
            }
        }

        @Override
        public int encodeLength() {
            return 1 + 4 + batchBytes.length;
        }

        @Override
        public void encodeTo(ByteBuf toBuf) {
            toBuf.writeByte(done ? (byte) 1 : (byte) 0);
            toBuf.writeInt(batchBytes.length);
            toBuf.write(batchBytes);
        }

        /**
         * Encodes this payload into a newly allocated byte array.
         *
         * @return the encoded wire bytes
         */
        public byte[] encode() {
            return encodeContent(this);
        }

        /**
         * Decodes a {@link SnapshotDataPayload} from its wire representation.
         *
         * @param bytes the encoded wire bytes
         * @return the decoded payload
         * @throws IllegalArgumentException if {@code bytes} is null, truncated, malformed, or has trailing bytes
         */
        public static SnapshotDataPayload decode(byte[] bytes) {
            var buf = wrapNonNull(bytes, "SnapshotDataPayload");
            requireRemaining(buf, 1, "SnapshotDataPayload done");
            boolean done = readBoolean(buf, "SnapshotDataPayload done");
            var batchBytes = readLengthPrefixedBytes(buf, "SnapshotDataPayload batchBytes");
            requireNoTrailingBytes(buf, "SnapshotDataPayload");
            return new SnapshotDataPayload(done, batchBytes);
        }
    }

    /**
     * Slave-to-master {@link ReplMessageType#FETCH} long-poll request payload.
     *
     * @param fromLsn  next LSN requested (also implicitly acknowledges all records before {@code fromLsn})
     * @param maxBytes soft byte budget for the returned batch (must be {@code > 0})
     * @param waitMs   maximum long-poll wait duration in milliseconds when caught up (must be {@code >= 0})
     */
    public record FetchPayload(long fromLsn, int maxBytes, int waitMs) implements ReplContent {

        private static final int ENCODED_LENGTH = 8 + 4 + 4;

        /**
         * Validates fetch request invariants.
         *
         * @throws IllegalArgumentException if {@code fromLsn < 0}, {@code maxBytes <= 0}, or {@code waitMs < 0}
         */
        public FetchPayload {
            if (fromLsn < 0) {
                throw new IllegalArgumentException("fromLsn must be >= 0, got " + fromLsn);
            }
            if (maxBytes <= 0) {
                throw new IllegalArgumentException("maxBytes must be > 0, got " + maxBytes);
            }
            if (waitMs < 0) {
                throw new IllegalArgumentException("waitMs must be >= 0, got " + waitMs);
            }
        }

        @Override
        public int encodeLength() {
            return ENCODED_LENGTH;
        }

        @Override
        public void encodeTo(ByteBuf toBuf) {
            toBuf.writeLong(fromLsn);
            toBuf.writeInt(maxBytes);
            toBuf.writeInt(waitMs);
        }

        /**
         * Encodes this payload into a newly allocated byte array.
         *
         * @return the encoded wire bytes
         */
        public byte[] encode() {
            return encodeContent(this);
        }

        /**
         * Decodes a {@link FetchPayload} from its wire representation.
         *
         * @param bytes the encoded wire bytes
         * @return the decoded payload
         * @throws IllegalArgumentException if {@code bytes} is null, wrong length, or violates field invariants
         */
        public static FetchPayload decode(byte[] bytes) {
            var buf = wrapExactLength(bytes, ENCODED_LENGTH, "FetchPayload");
            long fromLsn = buf.getLong();
            int maxBytes = buf.getInt();
            int waitMs = buf.getInt();
            return new FetchPayload(fromLsn, maxBytes, waitMs);
        }
    }

    /**
     * Master-to-slave {@link ReplMessageType#FETCH_BATCH} incremental binlog response payload.
     *
     * @param replId         master's current replication ID
     * @param headLsn        master's current head LSN
     * @param nextLsn        next LSN for the slave's subsequent {@code FETCH} request
     * @param masterReadonly whether the master is currently read-only
     * @param serveSlot      whether the master is actively serving this slot
     * @param recordBytes    encoded wire item stream (see {@link BinlogPayloadCodec#decodeWireItems(byte[])})
     */
    public record FetchBatchPayload(
            long replId,
            long headLsn,
            long nextLsn,
            boolean masterReadonly,
            boolean serveSlot,
            byte[] recordBytes
    ) implements ReplContent {

        private static final int FIXED_HEADER_LENGTH = 8 + 8 + 8 + 1 + 1;

        /**
         * Validates {@link FetchBatchPayload} invariants.
         *
         * @throws IllegalArgumentException if {@code headLsn < 0}, {@code nextLsn < 0}, or {@code recordBytes} is null
         */
        public FetchBatchPayload {
            if (headLsn < 0) {
                throw new IllegalArgumentException("headLsn must be >= 0, got " + headLsn);
            }
            if (nextLsn < 0) {
                throw new IllegalArgumentException("nextLsn must be >= 0, got " + nextLsn);
            }
            if (recordBytes == null) {
                throw new IllegalArgumentException("recordBytes must not be null");
            }
        }

        @Override
        public int encodeLength() {
            return FIXED_HEADER_LENGTH + 4 + recordBytes.length;
        }

        @Override
        public void encodeTo(ByteBuf toBuf) {
            toBuf.writeLong(replId);
            toBuf.writeLong(headLsn);
            toBuf.writeLong(nextLsn);
            toBuf.writeByte(masterReadonly ? (byte) 1 : (byte) 0);
            toBuf.writeByte(serveSlot ? (byte) 1 : (byte) 0);
            toBuf.writeInt(recordBytes.length);
            toBuf.write(recordBytes);
        }

        /**
         * Encodes this payload into a newly allocated byte array.
         *
         * @return the encoded wire bytes
         */
        public byte[] encode() {
            return encodeContent(this);
        }

        /**
         * Decodes a {@link FetchBatchPayload} from its wire representation.
         *
         * @param bytes the encoded wire bytes
         * @return the decoded payload
         * @throws IllegalArgumentException if {@code bytes} is null, truncated, malformed, or has trailing bytes
         */
        public static FetchBatchPayload decode(byte[] bytes) {
            var buf = wrapNonNull(bytes, "FetchBatchPayload");
            requireRemaining(buf, FIXED_HEADER_LENGTH, "FetchBatchPayload header");
            long replId = buf.getLong();
            long headLsn = buf.getLong();
            long nextLsn = buf.getLong();
            boolean masterReadonly = readBoolean(buf, "FetchBatchPayload masterReadonly");
            boolean serveSlot = readBoolean(buf, "FetchBatchPayload serveSlot");
            var recordBytes = readLengthPrefixedBytes(buf, "FetchBatchPayload recordBytes");
            requireNoTrailingBytes(buf, "FetchBatchPayload");
            return new FetchBatchPayload(replId, headLsn, nextLsn, masterReadonly, serveSlot, recordBytes);
        }
    }

    /**
     * Bidirectional 0-byte {@link ReplMessageType#BYE} teardown request payload.
     */
    public record ByePayload() implements ReplContent {
        /** Shared singleton instance for the 0-byte {@code BYE} payload. */
        public static final ByePayload INSTANCE = new ByePayload();

        private static final byte[] EMPTY_BYTES = new byte[0];

        @Override
        public int encodeLength() {
            return 0;
        }

        @Override
        public void encodeTo(ByteBuf toBuf) {
            // 0-byte payload
        }

        /**
         * Encodes this payload into a 0-length byte array.
         *
         * @return an empty byte array
         */
        public byte[] encode() {
            return EMPTY_BYTES;
        }

        /**
         * Decodes a 0-byte {@link ByePayload}.
         *
         * @param bytes must be non-null and 0 bytes long
         * @return {@link #INSTANCE}
         * @throws IllegalArgumentException if {@code bytes} is null or non-empty
         */
        public static ByePayload decode(byte[] bytes) {
            wrapExactLength(bytes, 0, "ByePayload");
            return INSTANCE;
        }
    }

    /**
     * Bidirectional 0-byte {@link ReplMessageType#BYE_ACK} teardown acknowledgement payload.
     */
    public record ByeAckPayload() implements ReplContent {
        /** Shared singleton instance for the 0-byte {@code BYE_ACK} payload. */
        public static final ByeAckPayload INSTANCE = new ByeAckPayload();

        private static final byte[] EMPTY_BYTES = new byte[0];

        @Override
        public int encodeLength() {
            return 0;
        }

        @Override
        public void encodeTo(ByteBuf toBuf) {
            // 0-byte payload
        }

        /**
         * Encodes this payload into a 0-length byte array.
         *
         * @return an empty byte array
         */
        public byte[] encode() {
            return EMPTY_BYTES;
        }

        /**
         * Decodes a 0-byte {@link ByeAckPayload}.
         *
         * @param bytes must be non-null and 0 bytes long
         * @return {@link #INSTANCE}
         * @throws IllegalArgumentException if {@code bytes} is null or non-empty
         */
        public static ByeAckPayload decode(byte[] bytes) {
            wrapExactLength(bytes, 0, "ByeAckPayload");
            return INSTANCE;
        }
    }

    /**
     * Master-to-slave {@link ReplMessageType#ERROR} structured error response payload.
     *
     * @param code    the structured error code (must not be {@code null})
     * @param message human-readable error message (must not be {@code null})
     */
    public record ErrorPayload(ReplErrorCode code, String message) implements ReplContent {

        /**
         * Validates non-null {@code code} and {@code message}.
         *
         * @throws IllegalArgumentException if {@code code} or {@code message} is null
         */
        public ErrorPayload {
            if (code == null) {
                throw new IllegalArgumentException("code must not be null");
            }
            if (message == null) {
                throw new IllegalArgumentException("message must not be null");
            }
        }

        @Override
        public int encodeLength() {
            return 1 + 4 + utf8EncodedLength(message);
        }

        @Override
        public void encodeTo(ByteBuf toBuf) {
            var messageBytes = message.getBytes(StandardCharsets.UTF_8);
            toBuf.writeByte(code.code);
            toBuf.writeInt(messageBytes.length);
            toBuf.write(messageBytes);
        }

        /**
         * Encodes this payload into a newly allocated byte array.
         *
         * @return the encoded wire bytes
         */
        public byte[] encode() {
            return encodeContent(this);
        }

        /**
         * Decodes an {@link ErrorPayload} from its wire representation.
         *
         * @param bytes the encoded wire bytes
         * @return the decoded payload
         * @throws IllegalArgumentException if {@code bytes} is null, truncated, malformed, or has trailing bytes
         */
        public static ErrorPayload decode(byte[] bytes) {
            var buf = wrapNonNull(bytes, "ErrorPayload");
            requireRemaining(buf, 1, "ErrorPayload code");
            var code = ReplErrorCode.fromCode(buf.get());
            var message = readUtf8String(buf, "ErrorPayload message");
            requireNoTrailingBytes(buf, "ErrorPayload");
            return new ErrorPayload(code, message);
        }
    }

    private static byte[] encodeContent(ReplContent content) {
        var bytes = new byte[content.encodeLength()];
        var buf = ByteBuf.wrapForWriting(bytes);
        content.encodeTo(buf);
        return bytes;
    }

    static int utf8EncodedLength(String s) {
        int len = 0;
        int n = s.length();
        for (int i = 0; i < n; i++) {
            char c = s.charAt(i);
            if (c < 0x80) {
                len += 1;
            } else if (c < 0x800) {
                len += 2;
            } else if (Character.isHighSurrogate(c) && i + 1 < n && Character.isLowSurrogate(s.charAt(i + 1))) {
                len += 4;
                i++;
            } else if (Character.isSurrogate(c)) {
                len += 1;
            } else {
                len += 3;
            }
        }
        return len;
    }

    static ByteBuffer wrapNonNull(byte[] bytes, String typeName) {
        if (bytes == null) {
            throw new IllegalArgumentException(typeName + " bytes must not be null");
        }
        return ByteBuffer.wrap(bytes);
    }

    static ByteBuffer wrapExactLength(byte[] bytes, int expectedLen, String typeName) {
        if (bytes == null || bytes.length != expectedLen) {
            throw new IllegalArgumentException(typeName + " expected " + expectedLen + " bytes, got "
                    + (bytes == null ? -1 : bytes.length));
        }
        return ByteBuffer.wrap(bytes);
    }

    static void requireRemaining(ByteBuffer buf, int needed, String fieldName) {
        if (buf.remaining() < needed) {
            throw new IllegalArgumentException("Truncated " + fieldName + ": needed=" + needed
                    + ", remaining=" + buf.remaining());
        }
    }

    static void requireNoTrailingBytes(ByteBuffer buf, String typeName) {
        if (buf.hasRemaining()) {
            throw new IllegalArgumentException("Trailing bytes in " + typeName + ": " + buf.remaining());
        }
    }

    static boolean readBoolean(ByteBuffer buf, String fieldName) {
        byte value = buf.get();
        if (value == 0) {
            return false;
        }
        if (value == 1) {
            return true;
        }
        throw new IllegalArgumentException("Invalid boolean byte for " + fieldName + ": " + value);
    }

    static byte[] readLengthPrefixedBytes(ByteBuffer buf, String fieldName) {
        requireRemaining(buf, 4, fieldName + " length");
        int len = buf.getInt();
        if (len < 0 || len > buf.remaining()) {
            throw new IllegalArgumentException("Invalid " + fieldName + " length: " + len
                    + ", remaining=" + buf.remaining());
        }
        var result = new byte[len];
        buf.get(result);
        return result;
    }

    static String readUtf8String(ByteBuffer buf, String fieldName) {
        return new String(readLengthPrefixedBytes(buf, fieldName), StandardCharsets.UTF_8);
    }
}
