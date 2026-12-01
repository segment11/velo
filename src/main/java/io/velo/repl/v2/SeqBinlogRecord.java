package io.velo.repl.v2;

import java.nio.ByteBuffer;
import java.util.zip.CRC32;

import org.jetbrains.annotations.Nullable;

/**
 * Self-framed binary log record for Velo Replication v2 sequential binlog files.
 *
 * <p>Binary layout (big-endian):
 * {@code [4B payloadLen][1B recordType][payload][4B crc32]}
 * where {@code crc32} is computed over {@code [4B payloadLen][1B recordType][payload]}.
 *
 * @param type    the record type
 * @param payload the record payload bytes
 */
public record SeqBinlogRecord(Type type, byte[] payload) {
    /** Fixed header length in bytes: 4-byte payload length + 1-byte record type. */
    public static final int HEADER_LENGTH = 5;

    /** Fixed trailing CRC32 checksum length in bytes. */
    public static final int CRC_LENGTH = 4;

    /** Maximum allowed payload length in bytes (64 MiB). */
    public static final int MAX_PAYLOAD_LENGTH = 64 * 1024 * 1024;

    /**
     * Compact constructor validating record invariants.
     *
     * @throws IllegalArgumentException if {@code type} or {@code payload} is null, or payload exceeds {@link #MAX_PAYLOAD_LENGTH}
     */
    public SeqBinlogRecord {
        if (type == null) {
            throw new IllegalArgumentException("Record type must not be null");
        }
        if (payload == null) {
            throw new IllegalArgumentException("Record payload must not be null");
        }
        if (payload.length > MAX_PAYLOAD_LENGTH) {
            throw new IllegalArgumentException("Record payload length exceeds max: " + payload.length);
        }
    }

    /**
     * Record types written into Velo Replication v2 sequential binlog files.
     */
    public enum Type {
        /** WAL entry put/delete mutation. */
        WAL_PUT((byte) 1),
        /** Reference to a persisted big-string value. */
        BIG_STRING_REF((byte) 2),
        /** Zstd dictionary update. */
        DICT((byte) 3),
        /** Dynamic configuration update. */
        DYN_CONFIG((byte) 4),
        /** ACL configuration update. */
        ACL_UPDATE((byte) 5),
        /** Slot/database flush marker. */
        FLUSH((byte) 6),
        /** Sequence/epoch update marker. */
        UPDATE_SEQ((byte) 7);

        /** Wire format 1-byte type code. */
        public final byte code;

        Type(byte code) {
            this.code = code;
        }

        /**
         * Resolves a {@link Type} from its 1-byte wire code.
         *
         * @param code the 1-byte wire code
         * @return the matching {@link Type}
         * @throws CorruptRecordException if the code does not match any known type
         */
        public static Type fromCode(byte code) {
            return switch (code) {
                case 1 -> WAL_PUT;
                case 2 -> BIG_STRING_REF;
                case 3 -> DICT;
                case 4 -> DYN_CONFIG;
                case 5 -> ACL_UPDATE;
                case 6 -> FLUSH;
                case 7 -> UPDATE_SEQ;
                default -> throw new CorruptRecordException("Unknown binlog record type code: " + code);
            };
        }
    }

    /**
     * Exception thrown when a binlog record frame is malformed, truncated (for strict decode), or fails CRC32 validation.
     */
    public static class CorruptRecordException extends RuntimeException {
        /**
         * Creates a new corrupt record exception with the given detail message.
         *
         * @param message description of the corruption
         */
        public CorruptRecordException(String message) {
            super(message);
        }
    }

    /**
     * Returns the total encoded frame size in bytes for a given payload length.
     *
     * @param payloadLen payload length in bytes
     * @return total encoded byte length including header and trailing CRC32
     */
    public static int encodedLength(int payloadLen) {
        return HEADER_LENGTH + payloadLen + CRC_LENGTH;
    }

    /**
     * Returns the total encoded frame size in bytes for this record.
     *
     * @return total encoded byte length including header and trailing CRC32
     */
    public int encodedLength() {
        return encodedLength(payload.length);
    }

    /**
     * Encodes this record into a newly allocated framed byte array.
     *
     * @return framed bytes {@code [4B payloadLen][1B typeCode][payload][4B crc32]}
     */
    public byte[] encode() {
        var encoded = new byte[encodedLength()];
        var buf = ByteBuffer.wrap(encoded);
        buf.putInt(payload.length);
        buf.put(type.code);
        buf.put(payload);

        var crc = new CRC32();
        crc.update(encoded, 0, HEADER_LENGTH + payload.length);
        buf.putInt((int) crc.getValue());
        return encoded;
    }

    /**
     * Attempts to decode one record from the given buffer without consuming bytes if the frame is incomplete.
     *
     * <p>If fewer bytes than a complete record are available (truncated header or truncated body/CRC),
     * {@code buf.position()} is left unchanged and {@code null} is returned. If the header contains an
     * invalid payload length or unknown type code, or if the CRC32 check fails, {@code buf.position()}
     * is restored and {@link CorruptRecordException} is thrown.
     *
     * @param buf source buffer positioned at the start of a record
     * @return the decoded record, or {@code null} if the buffer does not yet contain a complete frame
     * @throws CorruptRecordException if the record header is invalid or the CRC32 checksum mismatches
     */
    public static @Nullable SeqBinlogRecord tryDecode(ByteBuffer buf) {
        if (buf.remaining() < HEADER_LENGTH) {
            return null;
        }

        int startPos = buf.position();
        var header = new byte[HEADER_LENGTH];
        buf.get(header);

        int payloadLen = readIntBigEndian(header, 0);
        byte typeCode = header[4];

        if (payloadLen < 0 || payloadLen > MAX_PAYLOAD_LENGTH) {
            buf.position(startPos);
            throw new CorruptRecordException("Invalid binlog record payload length: " + payloadLen);
        }

        Type type;
        try {
            type = Type.fromCode(typeCode);
        } catch (CorruptRecordException e) {
            buf.position(startPos);
            throw e;
        }

        if (buf.remaining() < payloadLen + CRC_LENGTH) {
            buf.position(startPos);
            return null;
        }

        var payload = new byte[payloadLen];
        buf.get(payload);

        var crcBytes = new byte[CRC_LENGTH];
        buf.get(crcBytes);
        int expectedCrc = readIntBigEndian(crcBytes, 0);

        var crc = new CRC32();
        crc.update(header);
        crc.update(payload);
        int actualCrc = (int) crc.getValue();
        if (actualCrc != expectedCrc) {
            buf.position(startPos);
            throw new CorruptRecordException(
                    "Binlog record CRC32 mismatch: expected=" + Integer.toHexString(expectedCrc)
                            + ", actual=" + Integer.toHexString(actualCrc));
        }

        return new SeqBinlogRecord(type, payload);
    }

    /**
     * Strictly decodes one complete record from the given buffer.
     *
     * @param buf source buffer positioned at the start of a record
     * @return the decoded record
     * @throws CorruptRecordException if the buffer contains an incomplete or corrupt record
     */
    public static SeqBinlogRecord decode(ByteBuffer buf) {
        var record = tryDecode(buf);
        if (record == null) {
            throw new CorruptRecordException("Incomplete binlog record");
        }
        return record;
    }

    private static int readIntBigEndian(byte[] bytes, int offset) {
        return ((bytes[offset] & 0xFF) << 24)
                | ((bytes[offset + 1] & 0xFF) << 16)
                | ((bytes[offset + 2] & 0xFF) << 8)
                | (bytes[offset + 3] & 0xFF);
    }
}
