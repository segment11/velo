package io.velo.repl.v2;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

import org.jetbrains.annotations.NotNull;

/**
 * Logical snapshot transfer items for Velo replication v2.
 *
 * <p>A snapshot stream consists of ordered {@link SnapshotBatch} frames carrying Zstd dictionaries
 * ({@link DictItem}), inline chunked big-string payloads ({@link BigChunkItem}), and key-value
 * entries or WAL delete tombstones ({@link KvEntryItem}).
 */
public sealed interface SnapshotItem
        permits SnapshotItem.DictItem, SnapshotItem.BigChunkItem, SnapshotItem.KvEntryItem {

    /** Wire tag for {@link DictItem}. */
    byte TAG_DICT = 1;

    /** Wire tag for {@link BigChunkItem}. */
    byte TAG_BIG_CHUNK = 2;

    /** Wire tag for {@link KvEntryItem}. */
    byte TAG_KV_ENTRY = 3;

    /**
     * A Zstd compression dictionary entry preserving its original key prefix/suffix and sequence number.
     *
     * @param keyPrefixOrSuffix the key prefix or suffix associated with this dictionary
     * @param seq               the dictionary sequence number
     * @param dictBytes         the raw Zstd dictionary bytes
     */
    record DictItem(@NotNull String keyPrefixOrSuffix, int seq, @NotNull byte[] dictBytes) implements SnapshotItem {
        /**
         * Validates non-null dictionary metadata and payload bytes.
         */
        public DictItem {
            Objects.requireNonNull(keyPrefixOrSuffix, "keyPrefixOrSuffix must not be null");
            Objects.requireNonNull(dictBytes, "dictBytes must not be null");
        }
    }

    /**
     * A single ordered chunk of a big-string payload staged via {@link BigStringStaging}.
     *
     * @param uuid        the big-string UUID
     * @param bucketIndex the owning bucket index
     * @param keyHash     the 64-bit hash of the owning key
     * @param totalLen    the total byte length of the full big-string payload
     * @param offset      the byte offset of this chunk within the full payload
     * @param bytes       the chunk payload bytes
     */
    record BigChunkItem(long uuid, int bucketIndex, long keyHash,
                        int totalLen, int offset, @NotNull byte[] bytes) implements SnapshotItem {
        /**
         * Validates non-null chunk bytes.
         */
        public BigChunkItem {
            Objects.requireNonNull(bytes, "bytes must not be null");
        }
    }

    /**
     * A key-value entry or WAL delete tombstone.
     *
     * @param seq         the monotonic sequence number of the entry
     * @param bucketIndex the owning bucket index
     * @param keyHash     the 64-bit hash of the key
     * @param expireAt    the absolute expiry timestamp in millis, {@code NO_EXPIRE}, or {@code EXPIRE_NOW}
     * @param spType      the special type or Zstd dictionary sequence number
     * @param key         the UTF-8 key string
     * @param cvEncoded   the encoded {@link io.velo.CompressedValue} bytes or delete tombstone marker
     */
    record KvEntryItem(long seq, int bucketIndex, long keyHash, long expireAt,
                       int spType, @NotNull String key, @NotNull byte[] cvEncoded) implements SnapshotItem {
        /**
         * Validates non-null key and encoded value bytes.
         */
        public KvEntryItem {
            Objects.requireNonNull(key, "key must not be null");
            Objects.requireNonNull(cvEncoded, "cvEncoded must not be null");
        }
    }

    /**
     * A paginated wire batch of {@link SnapshotItem}s.
     *
     * @param done  {@code true} if this is the final batch of the snapshot
     * @param items ordered list of snapshot items in this batch
     */
    record SnapshotBatch(boolean done, @NotNull List<SnapshotItem> items) {
        /** Fixed batch header size in bytes: 1-byte done flag + 4-byte item count. */
        public static final int BATCH_HEADER_SIZE = 1 + 4;

        private static final int BIG_CHUNK_FIXED_SIZE = 8 + 4 + 8 + 4 + 4 + 4;
        private static final int KV_ENTRY_FIXED_SIZE = 8 + 4 + 8 + 8 + 4;

        /**
         * Validates non-null item list.
         */
        public SnapshotBatch {
            Objects.requireNonNull(items, "items must not be null");
        }

        /**
         * Returns the exact encoded wire byte size of a single {@link SnapshotItem}.
         *
         * @param item the snapshot item to measure
         * @return exact encoded byte length including its 1-byte wire tag
         */
        public static int estimateEncodedSize(@NotNull SnapshotItem item) {
            Objects.requireNonNull(item, "item must not be null");
            return switch (item) {
                case DictItem d -> 1 + 4 + utf8EncodedLength(d.keyPrefixOrSuffix()) + 4 + 4 + d.dictBytes().length;
                case BigChunkItem b -> 1 + BIG_CHUNK_FIXED_SIZE + b.bytes().length;
                case KvEntryItem k -> 1 + KV_ENTRY_FIXED_SIZE + 4 + utf8EncodedLength(k.key()) + 4 + k.cvEncoded().length;
            };
        }

        private static int utf8EncodedLength(String s) {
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

        /**
         * Serializes this batch into its binary wire representation.
         *
         * @return the encoded byte array
         */
        public byte[] encode() {
            long totalSize = BATCH_HEADER_SIZE;
            for (var item : items) {
                totalSize += estimateEncodedSize(item);
            }
            if (totalSize > Integer.MAX_VALUE) {
                throw new IllegalArgumentException("SnapshotBatch encoded size exceeds Integer.MAX_VALUE: " + totalSize);
            }

            var bytes = new byte[(int) totalSize];
            var buf = ByteBuffer.wrap(bytes);
            buf.put(done ? (byte) 1 : (byte) 0);
            buf.putInt(items.size());

            for (var item : items) {
                switch (item) {
                    case DictItem d -> {
                        var prefixBytes = d.keyPrefixOrSuffix().getBytes(StandardCharsets.UTF_8);
                        buf.put(TAG_DICT);
                        buf.putInt(prefixBytes.length);
                        buf.put(prefixBytes);
                        buf.putInt(d.seq());
                        buf.putInt(d.dictBytes().length);
                        buf.put(d.dictBytes());
                    }
                    case BigChunkItem b -> {
                        buf.put(TAG_BIG_CHUNK);
                        buf.putLong(b.uuid());
                        buf.putInt(b.bucketIndex());
                        buf.putLong(b.keyHash());
                        buf.putInt(b.totalLen());
                        buf.putInt(b.offset());
                        buf.putInt(b.bytes().length);
                        buf.put(b.bytes());
                    }
                    case KvEntryItem k -> {
                        var keyBytes = k.key().getBytes(StandardCharsets.UTF_8);
                        buf.put(TAG_KV_ENTRY);
                        buf.putLong(k.seq());
                        buf.putInt(k.bucketIndex());
                        buf.putLong(k.keyHash());
                        buf.putLong(k.expireAt());
                        buf.putInt(k.spType());
                        buf.putInt(keyBytes.length);
                        buf.put(keyBytes);
                        buf.putInt(k.cvEncoded().length);
                        buf.put(k.cvEncoded());
                    }
                }
            }
            return bytes;
        }

        /**
         * Decodes a {@link SnapshotBatch} from its binary wire representation, validating all
         * tag codes, length bounds, and trailing bytes.
         *
         * @param bytes the encoded wire bytes
         * @return the decoded {@link SnapshotBatch}
         * @throws IllegalArgumentException if the input is null, malformed, truncated, or has trailing bytes
         */
        public static SnapshotBatch decode(byte[] bytes) {
            if (bytes == null || bytes.length < BATCH_HEADER_SIZE) {
                throw new IllegalArgumentException("SnapshotBatch bytes null or too short: "
                        + (bytes == null ? -1 : bytes.length));
            }

            var buf = ByteBuffer.wrap(bytes);
            byte doneByte = buf.get();
            if (doneByte != 0 && doneByte != 1) {
                throw new IllegalArgumentException("Invalid SnapshotBatch done flag: " + doneByte);
            }
            boolean done = doneByte == 1;

            int itemCount = buf.getInt();
            if (itemCount < 0) {
                throw new IllegalArgumentException("Negative SnapshotBatch itemCount: " + itemCount);
            }

            var items = new ArrayList<SnapshotItem>(Math.min(itemCount, 1024));
            for (int i = 0; i < itemCount; i++) {
                requireRemaining(buf, 1, "item tag");
                byte tag = buf.get();
                switch (tag) {
                    case TAG_DICT -> items.add(decodeDictItem(buf));
                    case TAG_BIG_CHUNK -> items.add(decodeBigChunkItem(buf));
                    case TAG_KV_ENTRY -> items.add(decodeKvEntryItem(buf));
                    default -> throw new IllegalArgumentException("Unknown SnapshotItem tag: " + tag);
                }
            }

            if (buf.hasRemaining()) {
                throw new IllegalArgumentException("Trailing bytes in SnapshotBatch: " + buf.remaining());
            }

            return new SnapshotBatch(done, List.copyOf(items));
        }

        private static DictItem decodeDictItem(ByteBuffer buf) {
            var prefixBytes = readLengthPrefixedBytes(buf, "DictItem keyPrefixOrSuffix");
            requireRemaining(buf, 4, "DictItem seq");
            int seq = buf.getInt();
            var dictBytes = readLengthPrefixedBytes(buf, "DictItem dictBytes");
            return new DictItem(new String(prefixBytes, StandardCharsets.UTF_8), seq, dictBytes);
        }

        private static BigChunkItem decodeBigChunkItem(ByteBuffer buf) {
            requireRemaining(buf, BIG_CHUNK_FIXED_SIZE, "BigChunkItem header");
            long uuid = buf.getLong();
            int bucketIndex = buf.getInt();
            long keyHash = buf.getLong();
            int totalLen = buf.getInt();
            int offset = buf.getInt();
            int chunkLen = buf.getInt();
            if (totalLen < 0) {
                throw new IllegalArgumentException("Negative BigChunkItem totalLen: " + totalLen);
            }
            if (offset < 0) {
                throw new IllegalArgumentException("Negative BigChunkItem offset: " + offset);
            }
            if (chunkLen < 0 || chunkLen > buf.remaining()) {
                throw new IllegalArgumentException("Invalid BigChunkItem bytes length: " + chunkLen
                        + ", remaining=" + buf.remaining());
            }
            var chunkBytes = new byte[chunkLen];
            buf.get(chunkBytes);
            return new BigChunkItem(uuid, bucketIndex, keyHash, totalLen, offset, chunkBytes);
        }

        private static KvEntryItem decodeKvEntryItem(ByteBuffer buf) {
            requireRemaining(buf, KV_ENTRY_FIXED_SIZE, "KvEntryItem header");
            long seq = buf.getLong();
            int bucketIndex = buf.getInt();
            long keyHash = buf.getLong();
            long expireAt = buf.getLong();
            int spType = buf.getInt();
            var keyBytes = readLengthPrefixedBytes(buf, "KvEntryItem key");
            var cvEncoded = readLengthPrefixedBytes(buf, "KvEntryItem cvEncoded");
            return new KvEntryItem(seq, bucketIndex, keyHash, expireAt, spType,
                    new String(keyBytes, StandardCharsets.UTF_8), cvEncoded);
        }

        private static byte[] readLengthPrefixedBytes(ByteBuffer buf, String fieldName) {
            requireRemaining(buf, 4, fieldName + " length");
            int len = buf.getInt();
            if (len < 0 || len > buf.remaining()) {
                throw new IllegalArgumentException("Invalid " + fieldName + " length: " + len
                        + ", remaining=" + buf.remaining());
            }
            var bytes = new byte[len];
            buf.get(bytes);
            return bytes;
        }

        private static void requireRemaining(ByteBuffer buf, int needed, String fieldName) {
            if (buf.remaining() < needed) {
                throw new IllegalArgumentException("Truncated SnapshotBatch while reading " + fieldName
                        + ": needed=" + needed + ", remaining=" + buf.remaining());
            }
        }
    }
}
