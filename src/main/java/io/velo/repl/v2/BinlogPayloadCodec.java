package io.velo.repl.v2;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import static io.velo.repl.v2.ReplPayloads.readBoolean;
import static io.velo.repl.v2.ReplPayloads.readLengthPrefixedBytes;
import static io.velo.repl.v2.ReplPayloads.readUtf8String;
import static io.velo.repl.v2.ReplPayloads.requireNoTrailingBytes;
import static io.velo.repl.v2.ReplPayloads.requireRemaining;
import static io.velo.repl.v2.ReplPayloads.utf8EncodedLength;
import static io.velo.repl.v2.ReplPayloads.wrapExactLength;
import static io.velo.repl.v2.ReplPayloads.wrapNonNull;

/**
 * Binary payload codecs for the seven on-disk {@link SeqBinlogRecord.Type} record payloads and
 * the wire-only {@code FETCH_BATCH} item stream (which adds inline {@link #WIRE_TAG_BIG_CHUNK} items).
 */
public final class BinlogPayloadCodec {

    /** Wire tag for inline big-string chunks emitted before {@link SeqBinlogRecord.Type#BIG_STRING_REF}. */
    public static final byte WIRE_TAG_BIG_CHUNK = 10;

    /** Fixed wire item frame header length: 4-byte payload length + 1-byte wire tag. */
    public static final int WIRE_ITEM_HEADER_LENGTH = 5;

    private static final int WAL_PUT_FIXED_LENGTH = 8 + 4 + 8 + 8 + 4 + 1;
    private static final int BIG_STRING_REF_FIXED_LENGTH = 8 + 8 + 4 + 8 + 8 + 4;
    private static final int BIG_CHUNK_FIXED_LENGTH = 8 + 4 + 8 + 4 + 4 + 4;
    private static final int UPDATE_SEQ_ENCODED_LENGTH = 8 + 8;

    private BinlogPayloadCodec() {
    }

    /**
     * On-disk payload for {@link SeqBinlogRecord.Type#WAL_PUT} (both key puts and delete tombstones).
     *
     * @param seq         monotonic sequence number
     * @param bucketIndex owning bucket index (must be {@code >= 0})
     * @param keyHash     64-bit hash of {@code key}
     * @param expireAt    absolute expiry timestamp in millis, {@code NO_EXPIRE}, or {@code EXPIRE_NOW}
     * @param spType      special type or Zstd dictionary sequence number
     * @param key         UTF-8 key string (must not be {@code null})
     * @param cvEncoded   encoded {@link io.velo.CompressedValue} bytes or delete marker (must not be {@code null})
     * @param isRemove    {@code true} if this record represents a delete tombstone
     */
    public record WalPutPayload(
            long seq,
            int bucketIndex,
            long keyHash,
            long expireAt,
            int spType,
            String key,
            byte[] cvEncoded,
            boolean isRemove
    ) {
        /**
         * Validates {@link WalPutPayload} invariants.
         *
         * @throws IllegalArgumentException if {@code bucketIndex < 0}, {@code key} is null, or {@code cvEncoded} is null
         */
        public WalPutPayload {
            if (bucketIndex < 0) {
                throw new IllegalArgumentException("bucketIndex must be >= 0, got " + bucketIndex);
            }
            if (key == null) {
                throw new IllegalArgumentException("key must not be null");
            }
            if (cvEncoded == null) {
                throw new IllegalArgumentException("cvEncoded must not be null");
            }
        }

        /**
         * Encodes this payload into its binary representation.
         *
         * @return the encoded payload bytes
         */
        public byte[] encode() {
            var keyBytes = key.getBytes(StandardCharsets.UTF_8);
            var bytes = new byte[WAL_PUT_FIXED_LENGTH + 4 + keyBytes.length + 4 + cvEncoded.length];
            var buf = ByteBuffer.wrap(bytes);
            buf.putLong(seq);
            buf.putInt(bucketIndex);
            buf.putLong(keyHash);
            buf.putLong(expireAt);
            buf.putInt(spType);
            buf.put(isRemove ? (byte) 1 : (byte) 0);
            buf.putInt(keyBytes.length);
            buf.put(keyBytes);
            buf.putInt(cvEncoded.length);
            buf.put(cvEncoded);
            return bytes;
        }

        /**
         * Wraps this encoded payload into a {@link SeqBinlogRecord} of type {@link SeqBinlogRecord.Type#WAL_PUT}.
         *
         * @return the framed binlog record
         */
        public SeqBinlogRecord toRecord() {
            return new SeqBinlogRecord(SeqBinlogRecord.Type.WAL_PUT, encode());
        }

        /**
         * Decodes a {@link WalPutPayload} from its binary representation.
         *
         * @param bytes the encoded payload bytes
         * @return the decoded payload
         * @throws IllegalArgumentException if {@code bytes} is null, truncated, malformed, or has trailing bytes
         */
        public static WalPutPayload decode(byte[] bytes) {
            var buf = wrapNonNull(bytes, "WalPutPayload");
            requireRemaining(buf, WAL_PUT_FIXED_LENGTH, "WalPutPayload header");
            long seq = buf.getLong();
            int bucketIndex = buf.getInt();
            long keyHash = buf.getLong();
            long expireAt = buf.getLong();
            int spType = buf.getInt();
            boolean isRemove = readBoolean(buf, "WalPutPayload isRemove");
            var key = readUtf8String(buf, "WalPutPayload key");
            var cvEncoded = readLengthPrefixedBytes(buf, "WalPutPayload cvEncoded");
            requireNoTrailingBytes(buf, "WalPutPayload");
            return new WalPutPayload(seq, bucketIndex, keyHash, expireAt, spType, key, cvEncoded, isRemove);
        }
    }

    /**
     * On-disk payload for {@link SeqBinlogRecord.Type#BIG_STRING_REF} referencing a persisted big-string file.
     *
     * @param uuid        big-string file UUID
     * @param seq         monotonic sequence number
     * @param bucketIndex owning bucket index (must be {@code >= 0})
     * @param keyHash     64-bit hash of {@code key}
     * @param expireAt    absolute expiry timestamp in millis or {@code NO_EXPIRE}
     * @param spType      special type or Zstd dictionary sequence number
     * @param key         UTF-8 key string (must not be {@code null})
     * @param cvEncoded   encoded {@link io.velo.CompressedValue} metadata bytes (must not be {@code null})
     */
    public record BigStringRefPayload(
            long uuid,
            long seq,
            int bucketIndex,
            long keyHash,
            long expireAt,
            int spType,
            String key,
            byte[] cvEncoded
    ) {
        /**
         * Validates {@link BigStringRefPayload} invariants.
         *
         * @throws IllegalArgumentException if {@code bucketIndex < 0}, {@code key} is null, or {@code cvEncoded} is null
         */
        public BigStringRefPayload {
            if (bucketIndex < 0) {
                throw new IllegalArgumentException("bucketIndex must be >= 0, got " + bucketIndex);
            }
            if (key == null) {
                throw new IllegalArgumentException("key must not be null");
            }
            if (cvEncoded == null) {
                throw new IllegalArgumentException("cvEncoded must not be null");
            }
        }

        /**
         * Encodes this payload into its binary representation.
         *
         * @return the encoded payload bytes
         */
        public byte[] encode() {
            var keyBytes = key.getBytes(StandardCharsets.UTF_8);
            var bytes = new byte[BIG_STRING_REF_FIXED_LENGTH + 4 + keyBytes.length + 4 + cvEncoded.length];
            var buf = ByteBuffer.wrap(bytes);
            buf.putLong(uuid);
            buf.putLong(seq);
            buf.putInt(bucketIndex);
            buf.putLong(keyHash);
            buf.putLong(expireAt);
            buf.putInt(spType);
            buf.putInt(keyBytes.length);
            buf.put(keyBytes);
            buf.putInt(cvEncoded.length);
            buf.put(cvEncoded);
            return bytes;
        }

        /**
         * Wraps this encoded payload into a {@link SeqBinlogRecord} of type
         * {@link SeqBinlogRecord.Type#BIG_STRING_REF}.
         *
         * @return the framed binlog record
         */
        public SeqBinlogRecord toRecord() {
            return new SeqBinlogRecord(SeqBinlogRecord.Type.BIG_STRING_REF, encode());
        }

        /**
         * Decodes a {@link BigStringRefPayload} from its binary representation.
         *
         * @param bytes the encoded payload bytes
         * @return the decoded payload
         * @throws IllegalArgumentException if {@code bytes} is null, truncated, malformed, or has trailing bytes
         */
        public static BigStringRefPayload decode(byte[] bytes) {
            var buf = wrapNonNull(bytes, "BigStringRefPayload");
            requireRemaining(buf, BIG_STRING_REF_FIXED_LENGTH, "BigStringRefPayload header");
            long uuid = buf.getLong();
            long seq = buf.getLong();
            int bucketIndex = buf.getInt();
            long keyHash = buf.getLong();
            long expireAt = buf.getLong();
            int spType = buf.getInt();
            var key = readUtf8String(buf, "BigStringRefPayload key");
            var cvEncoded = readLengthPrefixedBytes(buf, "BigStringRefPayload cvEncoded");
            requireNoTrailingBytes(buf, "BigStringRefPayload");
            return new BigStringRefPayload(uuid, seq, bucketIndex, keyHash, expireAt, spType, key, cvEncoded);
        }
    }

    /**
     * On-disk payload for {@link SeqBinlogRecord.Type#DICT}.
     *
     * @param keyPrefixOrSuffix key prefix or suffix associated with the dictionary (must not be {@code null})
     * @param seq               dictionary sequence number
     * @param dictBytes         raw Zstd dictionary bytes (must not be {@code null})
     */
    public record DictPayload(String keyPrefixOrSuffix, int seq, byte[] dictBytes) {

        /**
         * Validates non-null dictionary metadata and payload bytes.
         *
         * @throws IllegalArgumentException if {@code keyPrefixOrSuffix} or {@code dictBytes} is null
         */
        public DictPayload {
            if (keyPrefixOrSuffix == null) {
                throw new IllegalArgumentException("keyPrefixOrSuffix must not be null");
            }
            if (dictBytes == null) {
                throw new IllegalArgumentException("dictBytes must not be null");
            }
        }

        /**
         * Encodes this payload into its binary representation.
         *
         * @return the encoded payload bytes
         */
        public byte[] encode() {
            var prefixBytes = keyPrefixOrSuffix.getBytes(StandardCharsets.UTF_8);
            var bytes = new byte[4 + prefixBytes.length + 4 + 4 + dictBytes.length];
            var buf = ByteBuffer.wrap(bytes);
            buf.putInt(prefixBytes.length);
            buf.put(prefixBytes);
            buf.putInt(seq);
            buf.putInt(dictBytes.length);
            buf.put(dictBytes);
            return bytes;
        }

        /**
         * Wraps this encoded payload into a {@link SeqBinlogRecord} of type {@link SeqBinlogRecord.Type#DICT}.
         *
         * @return the framed binlog record
         */
        public SeqBinlogRecord toRecord() {
            return new SeqBinlogRecord(SeqBinlogRecord.Type.DICT, encode());
        }

        /**
         * Decodes a {@link DictPayload} from its binary representation.
         *
         * @param bytes the encoded payload bytes
         * @return the decoded payload
         * @throws IllegalArgumentException if {@code bytes} is null, truncated, malformed, or has trailing bytes
         */
        public static DictPayload decode(byte[] bytes) {
            var buf = wrapNonNull(bytes, "DictPayload");
            var prefix = readUtf8String(buf, "DictPayload keyPrefixOrSuffix");
            requireRemaining(buf, 4, "DictPayload seq");
            int seq = buf.getInt();
            var dictBytes = readLengthPrefixedBytes(buf, "DictPayload dictBytes");
            requireNoTrailingBytes(buf, "DictPayload");
            return new DictPayload(prefix, seq, dictBytes);
        }
    }

    /**
     * On-disk payload for {@link SeqBinlogRecord.Type#DYN_CONFIG}.
     *
     * @param key   dynamic configuration key (must not be {@code null})
     * @param value dynamic configuration value (must not be {@code null})
     */
    public record DynConfigPayload(String key, String value) {

        /**
         * Validates non-null key and value.
         *
         * @throws IllegalArgumentException if {@code key} or {@code value} is null
         */
        public DynConfigPayload {
            if (key == null) {
                throw new IllegalArgumentException("key must not be null");
            }
            if (value == null) {
                throw new IllegalArgumentException("value must not be null");
            }
        }

        /**
         * Encodes this payload into its binary representation.
         *
         * @return the encoded payload bytes
         */
        public byte[] encode() {
            var keyBytes = key.getBytes(StandardCharsets.UTF_8);
            var valueBytes = value.getBytes(StandardCharsets.UTF_8);
            var bytes = new byte[4 + keyBytes.length + 4 + valueBytes.length];
            var buf = ByteBuffer.wrap(bytes);
            buf.putInt(keyBytes.length);
            buf.put(keyBytes);
            buf.putInt(valueBytes.length);
            buf.put(valueBytes);
            return bytes;
        }

        /**
         * Wraps this encoded payload into a {@link SeqBinlogRecord} of type {@link SeqBinlogRecord.Type#DYN_CONFIG}.
         *
         * @return the framed binlog record
         */
        public SeqBinlogRecord toRecord() {
            return new SeqBinlogRecord(SeqBinlogRecord.Type.DYN_CONFIG, encode());
        }

        /**
         * Decodes a {@link DynConfigPayload} from its binary representation.
         *
         * @param bytes the encoded payload bytes
         * @return the decoded payload
         * @throws IllegalArgumentException if {@code bytes} is null, truncated, malformed, or has trailing bytes
         */
        public static DynConfigPayload decode(byte[] bytes) {
            var buf = wrapNonNull(bytes, "DynConfigPayload");
            var key = readUtf8String(buf, "DynConfigPayload key");
            var value = readUtf8String(buf, "DynConfigPayload value");
            requireNoTrailingBytes(buf, "DynConfigPayload");
            return new DynConfigPayload(key, value);
        }
    }

    /**
     * On-disk payload for {@link SeqBinlogRecord.Type#ACL_UPDATE}.
     *
     * <p>Stores one or more raw ACL command lines (matching {@link io.velo.repl.incremental.XAclUpdate},
     * where single commands emit 1 line and {@code ACL LOAD} emits multiple {@code acl deluser}/{@code acl setuser}
     * lines).
     *
     * @param lines non-empty immutable list of ACL command lines
     */
    public record AclUpdatePayload(List<String> lines) {

        /**
         * Validates that {@code lines} is non-empty and contains no {@code null} entries.
         *
         * @throws IllegalArgumentException if {@code lines} is null, empty, or contains a null element
         */
        public AclUpdatePayload {
            if (lines == null || lines.isEmpty()) {
                throw new IllegalArgumentException("ACL update lines must not be null or empty");
            }
            for (var line : lines) {
                if (line == null) {
                    throw new IllegalArgumentException("ACL update line must not be null");
                }
            }
            lines = List.copyOf(lines);
        }

        /**
         * Convenience constructor for a single ACL command line.
         *
         * @param rawLine the single ACL command line (must not be {@code null})
         * @throws IllegalArgumentException if {@code rawLine} is null
         */
        public AclUpdatePayload(String rawLine) {
            this(singleLineList(rawLine));
        }

        private static List<String> singleLineList(String rawLine) {
            if (rawLine == null) {
                throw new IllegalArgumentException("ACL update line must not be null");
            }
            return List.of(rawLine);
        }

        /**
         * Encodes this payload into its binary representation.
         *
         * @return the encoded payload bytes
         * @throws IllegalArgumentException if the encoded payload length exceeds {@link SeqBinlogRecord#MAX_PAYLOAD_LENGTH}
         */
        public byte[] encode() {
            long total = 4L;
            for (var line : lines) {
                total += 4L + utf8EncodedLength(line);
                if (total > SeqBinlogRecord.MAX_PAYLOAD_LENGTH) {
                    throw new IllegalArgumentException("AclUpdatePayload encoded length exceeds max: " + total);
                }
            }
            var bytes = new byte[(int) total];
            var buf = ByteBuffer.wrap(bytes);
            buf.putInt(lines.size());
            for (var line : lines) {
                var lineBytes = line.getBytes(StandardCharsets.UTF_8);
                buf.putInt(lineBytes.length);
                buf.put(lineBytes);
            }
            return bytes;
        }

        /**
         * Wraps this encoded payload into a {@link SeqBinlogRecord} of type {@link SeqBinlogRecord.Type#ACL_UPDATE}.
         *
         * @return the framed binlog record
         */
        public SeqBinlogRecord toRecord() {
            return new SeqBinlogRecord(SeqBinlogRecord.Type.ACL_UPDATE, encode());
        }

        /**
         * Decodes an {@link AclUpdatePayload} from its binary representation.
         *
         * @param bytes the encoded payload bytes
         * @return the decoded payload
         * @throws IllegalArgumentException if {@code bytes} is null, truncated, malformed, or has trailing bytes
         */
        public static AclUpdatePayload decode(byte[] bytes) {
            var buf = wrapNonNull(bytes, "AclUpdatePayload");
            requireRemaining(buf, 4, "AclUpdatePayload lineCount");
            int lineCount = buf.getInt();
            if (lineCount <= 0) {
                throw new IllegalArgumentException("AclUpdatePayload lineCount must be > 0, got " + lineCount);
            }
            var lines = new ArrayList<String>(Math.min(lineCount, 1024));
            for (int i = 0; i < lineCount; i++) {
                lines.add(readUtf8String(buf, "AclUpdatePayload line"));
            }
            requireNoTrailingBytes(buf, "AclUpdatePayload");
            return new AclUpdatePayload(lines);
        }
    }

    /**
     * On-disk 0-byte payload for {@link SeqBinlogRecord.Type#FLUSH}.
     */
    public record FlushPayload() {
        /** Shared singleton instance for the 0-byte {@code FLUSH} payload. */
        public static final FlushPayload INSTANCE = new FlushPayload();

        private static final byte[] EMPTY_BYTES = new byte[0];

        /**
         * Encodes this payload into a 0-length byte array.
         *
         * @return an empty byte array
         */
        public byte[] encode() {
            return EMPTY_BYTES;
        }

        /**
         * Wraps this payload into a {@link SeqBinlogRecord} of type {@link SeqBinlogRecord.Type#FLUSH}.
         *
         * @return the framed binlog record
         */
        public SeqBinlogRecord toRecord() {
            return new SeqBinlogRecord(SeqBinlogRecord.Type.FLUSH, EMPTY_BYTES);
        }

        /**
         * Decodes a 0-byte {@link FlushPayload}.
         *
         * @param bytes must be non-null and 0 bytes long
         * @return {@link #INSTANCE}
         * @throws IllegalArgumentException if {@code bytes} is null or non-empty
         */
        public static FlushPayload decode(byte[] bytes) {
            wrapExactLength(bytes, 0, "FlushPayload");
            return INSTANCE;
        }
    }

    /**
     * On-disk payload for {@link SeqBinlogRecord.Type#UPDATE_SEQ}
     * (matching {@link io.velo.repl.incremental.XUpdateSeq}).
     *
     * @param seq        last master sequence number (must be {@code >= 0})
     * @param timeMillis master wall-clock timestamp in milliseconds (must be {@code >= 0})
     */
    public record UpdateSeqPayload(long seq, long timeMillis) {

        /**
         * Validates non-negative {@code seq} and {@code timeMillis}.
         *
         * @throws IllegalArgumentException if {@code seq < 0} or {@code timeMillis < 0}
         */
        public UpdateSeqPayload {
            if (seq < 0) {
                throw new IllegalArgumentException("seq must be >= 0, got " + seq);
            }
            if (timeMillis < 0) {
                throw new IllegalArgumentException("timeMillis must be >= 0, got " + timeMillis);
            }
        }

        /**
         * Encodes this payload into its 16-byte binary representation.
         *
         * @return the encoded payload bytes
         */
        public byte[] encode() {
            var bytes = new byte[UPDATE_SEQ_ENCODED_LENGTH];
            var buf = ByteBuffer.wrap(bytes);
            buf.putLong(seq);
            buf.putLong(timeMillis);
            return bytes;
        }

        /**
         * Wraps this encoded payload into a {@link SeqBinlogRecord} of type {@link SeqBinlogRecord.Type#UPDATE_SEQ}.
         *
         * @return the framed binlog record
         */
        public SeqBinlogRecord toRecord() {
            return new SeqBinlogRecord(SeqBinlogRecord.Type.UPDATE_SEQ, encode());
        }

        /**
         * Decodes an {@link UpdateSeqPayload} from its 16-byte binary representation.
         *
         * @param bytes the encoded payload bytes
         * @return the decoded payload
         * @throws IllegalArgumentException if {@code bytes} is null, not 16 bytes, or contains negative values
         */
        public static UpdateSeqPayload decode(byte[] bytes) {
            var buf = wrapExactLength(bytes, UPDATE_SEQ_ENCODED_LENGTH, "UpdateSeqPayload");
            return new UpdateSeqPayload(buf.getLong(), buf.getLong());
        }
    }

    /**
     * Wire item carried inside {@link ReplPayloads.FetchBatchPayload#recordBytes()}.
     *
     * <p>Binary layout per item: {@code [4B payloadLen][1B wireTag][payload]} where {@code wireTag} is
     * either a {@link SeqBinlogRecord.Type#code} ({@code 1..7}) or {@link #WIRE_TAG_BIG_CHUNK} ({@code 10}).
     */
    public sealed interface WireItem permits WireRecordItem, WireBigChunkItem {
    }

    /**
     * Wire item carrying an on-disk {@link SeqBinlogRecord} directly without re-encoding its payload.
     *
     * @param type    the binlog record type
     * @param payload the raw on-disk record payload bytes
     */
    public record WireRecordItem(SeqBinlogRecord.Type type, byte[] payload) implements WireItem {

        /**
         * Validates non-null type, non-null payload, and payload size bound.
         *
         * @throws IllegalArgumentException if {@code type} or {@code payload} is null or exceeds max length
         */
        public WireRecordItem {
            if (type == null) {
                throw new IllegalArgumentException("WireRecordItem type must not be null");
            }
            if (payload == null) {
                throw new IllegalArgumentException("WireRecordItem payload must not be null");
            }
            if (payload.length > SeqBinlogRecord.MAX_PAYLOAD_LENGTH) {
                throw new IllegalArgumentException("WireRecordItem payload exceeds max length: " + payload.length);
            }
        }

        /**
         * Wraps an existing {@link SeqBinlogRecord} as a {@link WireRecordItem} with zero payload copying.
         *
         * @param record the source binlog record
         * @return a wire item referencing the record's type and payload
         * @throws IllegalArgumentException if {@code record} is null
         */
        public static WireRecordItem fromRecord(SeqBinlogRecord record) {
            if (record == null) {
                throw new IllegalArgumentException("record must not be null");
            }
            return new WireRecordItem(record.type(), record.payload());
        }

        /**
         * Converts this wire item back into a {@link SeqBinlogRecord}.
         *
         * @return the corresponding {@link SeqBinlogRecord}
         */
        public SeqBinlogRecord toRecord() {
            return new SeqBinlogRecord(type, payload);
        }
    }

    /**
     * Wire-only inline big-string chunk emitted immediately before {@link SeqBinlogRecord.Type#BIG_STRING_REF}
     * inside {@link ReplPayloads.FetchBatchPayload#recordBytes()}.
     *
     * @param uuid        big-string file UUID
     * @param bucketIndex owning bucket index (must be {@code >= 0})
     * @param keyHash     64-bit hash of the owning key
     * @param totalLen    total byte length of the full big-string payload (must be {@code >= 0})
     * @param offset      byte offset of this chunk within the full payload (must be {@code >= 0})
     * @param bytes       chunk bytes (must not be {@code null}; {@code offset + bytes.length <= totalLen})
     */
    public record WireBigChunkItem(
            long uuid,
            int bucketIndex,
            long keyHash,
            int totalLen,
            int offset,
            byte[] bytes
    ) implements WireItem {

        /** Maximum chunk byte length that fits within {@link SeqBinlogRecord#MAX_PAYLOAD_LENGTH}. */
        public static final int MAX_CHUNK_BYTES = SeqBinlogRecord.MAX_PAYLOAD_LENGTH - BIG_CHUNK_FIXED_LENGTH;

        /**
         * Validates chunk bounds and non-null byte array.
         *
         * @throws IllegalArgumentException if any invariant is violated
         */
        public WireBigChunkItem {
            if (bucketIndex < 0) {
                throw new IllegalArgumentException("bucketIndex must be >= 0, got " + bucketIndex);
            }
            if (totalLen < 0) {
                throw new IllegalArgumentException("totalLen must be >= 0, got " + totalLen);
            }
            if (offset < 0) {
                throw new IllegalArgumentException("offset must be >= 0, got " + offset);
            }
            if (bytes == null) {
                throw new IllegalArgumentException("bytes must not be null");
            }
            if (bytes.length > MAX_CHUNK_BYTES) {
                throw new IllegalArgumentException("Chunk bytes length exceeds max (" + MAX_CHUNK_BYTES
                        + "): " + bytes.length);
            }
            if ((long) offset + bytes.length > totalLen) {
                throw new IllegalArgumentException("Chunk range exceeds totalLen: offset=" + offset
                        + ", len=" + bytes.length + ", totalLen=" + totalLen);
            }
        }

        /**
         * Returns the encoded inner payload length (excluding the 5-byte wire item frame header).
         *
         * @return inner payload length in bytes
         */
        public int payloadLength() {
            return BIG_CHUNK_FIXED_LENGTH + bytes.length;
        }

        /**
         * Encodes the inner payload of this big-string chunk.
         *
         * @return the encoded inner payload bytes
         */
        public byte[] encode() {
            var encoded = new byte[payloadLength()];
            var buf = ByteBuffer.wrap(encoded);
            writeInnerPayload(buf);
            return encoded;
        }

        private void writeInnerPayload(ByteBuffer buf) {
            buf.putLong(uuid);
            buf.putInt(bucketIndex);
            buf.putLong(keyHash);
            buf.putInt(totalLen);
            buf.putInt(offset);
            buf.putInt(bytes.length);
            buf.put(bytes);
        }

        /**
         * Decodes a {@link WireBigChunkItem} from its inner wire payload bytes.
         *
         * @param bytes the inner payload bytes
         * @return the decoded chunk item
         * @throws IllegalArgumentException if {@code bytes} is null, truncated, malformed, or has trailing bytes
         */
        public static WireBigChunkItem decode(byte[] bytes) {
            var buf = wrapNonNull(bytes, "WireBigChunkItem");
            requireRemaining(buf, BIG_CHUNK_FIXED_LENGTH, "WireBigChunkItem header");
            long uuid = buf.getLong();
            int bucketIndex = buf.getInt();
            long keyHash = buf.getLong();
            int totalLen = buf.getInt();
            int offset = buf.getInt();
            int chunkLen = buf.getInt();
            if (chunkLen < 0 || chunkLen > buf.remaining()) {
                throw new IllegalArgumentException("Invalid WireBigChunkItem bytes length: " + chunkLen
                        + ", remaining=" + buf.remaining());
            }
            var chunkBytes = new byte[chunkLen];
            buf.get(chunkBytes);
            requireNoTrailingBytes(buf, "WireBigChunkItem");
            return new WireBigChunkItem(uuid, bucketIndex, keyHash, totalLen, offset, chunkBytes);
        }
    }

    /**
     * Returns the exact encoded wire byte length of a single {@link WireItem}, including its
     * 5-byte {@code [4B payloadLen][1B wireTag]} header.
     *
     * @param item the wire item to measure
     * @return encoded length in bytes
     * @throws IllegalArgumentException if {@code item} is null
     */
    public static int wireItemEncodedLength(WireItem item) {
        if (item == null) {
            throw new IllegalArgumentException("item must not be null");
        }
        return switch (item) {
            case WireRecordItem r -> WIRE_ITEM_HEADER_LENGTH + r.payload().length;
            case WireBigChunkItem c -> WIRE_ITEM_HEADER_LENGTH + c.payloadLength();
        };
    }

    /**
     * Encodes a single {@link WireItem} into {@code [4B payloadLen][1B wireTag][payload]}.
     *
     * @param item the wire item to encode
     * @return the encoded wire bytes
     * @throws IllegalArgumentException if {@code item} is null
     */
    public static byte[] encodeWireItem(WireItem item) {
        int len = wireItemEncodedLength(item);
        var encoded = new byte[len];
        writeWireItem(ByteBuffer.wrap(encoded), item);
        return encoded;
    }

    /**
     * Encodes an ordered list of {@link WireItem}s into a contiguous byte stream for
     * {@link ReplPayloads.FetchBatchPayload#recordBytes()}.
     *
     * @param items ordered list of wire items
     * @return concatenated wire bytes (empty array when {@code items} is empty)
     * @throws IllegalArgumentException if {@code items} is null, contains a null element, or exceeds max size
     */
    public static byte[] encodeWireItems(List<WireItem> items) {
        if (items == null) {
            throw new IllegalArgumentException("items must not be null");
        }
        if (items.isEmpty()) {
            return new byte[0];
        }

        long totalSize = 0;
        for (var item : items) {
            totalSize += wireItemEncodedLength(item);
        }
        if (totalSize > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("Wire item stream size exceeds Integer.MAX_VALUE: " + totalSize);
        }

        var encoded = new byte[(int) totalSize];
        var buf = ByteBuffer.wrap(encoded);
        for (var item : items) {
            writeWireItem(buf, item);
        }
        return encoded;
    }

    private static void writeWireItem(ByteBuffer buf, WireItem item) {
        switch (item) {
            case WireRecordItem r -> {
                buf.putInt(r.payload().length);
                buf.put(r.type().code);
                buf.put(r.payload());
            }
            case WireBigChunkItem c -> {
                buf.putInt(c.payloadLength());
                buf.put(WIRE_TAG_BIG_CHUNK);
                c.writeInnerPayload(buf);
            }
        }
    }

    /**
     * Decodes a contiguous wire item stream from {@link ReplPayloads.FetchBatchPayload#recordBytes()}.
     *
     * @param bytes the encoded wire stream bytes
     * @return immutable ordered list of decoded {@link WireItem}s
     * @throws IllegalArgumentException if {@code bytes} is null, truncated, contains an unknown tag, or has corrupt payloads
     */
    public static List<WireItem> decodeWireItems(byte[] bytes) {
        var buf = wrapNonNull(bytes, "WireItem stream");
        if (!buf.hasRemaining()) {
            return List.of();
        }

        var items = new ArrayList<WireItem>();
        while (buf.hasRemaining()) {
            requireRemaining(buf, WIRE_ITEM_HEADER_LENGTH, "WireItem header");
            int payloadLen = buf.getInt();
            byte wireTag = buf.get();
            if (payloadLen < 0 || payloadLen > SeqBinlogRecord.MAX_PAYLOAD_LENGTH || payloadLen > buf.remaining()) {
                throw new IllegalArgumentException("Invalid WireItem payloadLen: " + payloadLen
                        + ", remaining=" + buf.remaining());
            }
            var payload = new byte[payloadLen];
            buf.get(payload);
            if (wireTag == WIRE_TAG_BIG_CHUNK) {
                items.add(WireBigChunkItem.decode(payload));
            } else {
                items.add(new WireRecordItem(typeFromWireTag(wireTag), payload));
            }
        }
        return List.copyOf(items);
    }

    private static SeqBinlogRecord.Type typeFromWireTag(byte wireTag) {
        try {
            return SeqBinlogRecord.Type.fromCode(wireTag);
        } catch (SeqBinlogRecord.CorruptRecordException e) {
            throw new IllegalArgumentException("Unknown wire item tag: " + wireTag, e);
        }
    }
}
