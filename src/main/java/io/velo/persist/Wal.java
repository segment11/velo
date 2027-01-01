package io.velo.persist;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;

import org.apache.lucene.util.RamUsageEstimator;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;
import org.jetbrains.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.velo.CompressedValue;
import io.velo.ConfForSlot;
import io.velo.NullableOnlyTest;
import io.velo.SnowFlake;
import io.velo.Utils;

import static io.velo.CompressedValue.NO_EXPIRE;

/**
 * Write-Ahead Log (WAL) implementation for persistent storage of operation logs.
 */
public class Wal implements InMemoryEstimate {
    /**
     * Encodes a key string to its UTF-8 bytes.
     *
     * @param key the key string
     * @return the UTF-8 encoded key bytes
     */
    public static byte[] keyBytes(String key) {
        return key.getBytes(StandardCharsets.UTF_8);
    }

    /**
     * Decodes UTF-8 key bytes back into a key string.
     *
     * @param keyBytes the UTF-8 encoded key bytes
     * @return the decoded key string
     */
    public static String keyString(byte[] keyBytes) {
        return new String(keyBytes, StandardCharsets.UTF_8);
    }

    /**
     * A single write-ahead log entry.
     *
     * @param seq         the monotonically increasing sequence number
     * @param bucketIndex the bucket index the key belongs to
     * @param keyHash     the hash of the key
     * @param expireAt    the absolute expiry timestamp in millis, or {@link CompressedValue#NO_EXPIRE}
     * @param spType      the sub-type/flag packed int
     * @param key         the key string
     * @param cvEncoded   the encoded compressed value bytes
     */
    public record V(long seq, int bucketIndex, long keyHash, long expireAt, int spType,
                    String key, byte[] cvEncoded) implements Comparable<V> {
        /**
         * Returns the UTF-8 encoded key bytes.
         *
         * @return the encoded key bytes
         */
        public byte[] keyBytes() {
            return Wal.keyBytes(key);
        }

        /**
         * Returns whether this entry is a delete tombstone.
         *
         * @return {@code true} if this entry represents a deletion
         */
        public boolean isRemove() {
            return CompressedValue.isDeleted(cvEncoded);
        }

        /**
         * Returns whether this entry has expired relative to the current wall clock.
         *
         * @return {@code true} if expired
         */
        public boolean isExpired() {
            return expireAt != NO_EXPIRE && expireAt < System.currentTimeMillis();
        }

        @Override
        public @NotNull String toString() {
            return "V{" +
                    ", seq=" + seq +
                    ", bucketIndex=" + bucketIndex +
                    ", key='" + key + '\'' +
                    ", expireAt=" + expireAt +
                    ", cvEncoded.length=" + cvEncoded.length +
                    '}';
        }

        /**
         * Returns the persisted byte length including the key header and key bytes.
         *
         * @return the persist length
         */
        public int persistLength() {
            // include key
            return persistLength(keyBytes());
        }

        /**
         * Returns the persisted byte length using pre-encoded key bytes.
         *
         * @param keyBytes the pre-encoded key bytes, use {@link #keyBytes()} result to avoid re-encoding
         * @return the persist length
         */
        public int persistLength(byte[] keyBytes) {
            // include key
            return CompressedValue.KEY_HEADER_LENGTH + keyBytes.length + cvEncoded.length;
        }

        /**
         * Returns the persisted byte length for the given key and encoded value lengths.
         *
         * @param keyLength the key byte length
         * @param cvEncodedLength the encoded value byte length
         * @return the persist length
         */
        public static int persistLength(int keyLength, int cvEncodedLength) {
            // include key
            return CompressedValue.KEY_HEADER_LENGTH + keyLength + cvEncodedLength;
        }

        /**
         * The length of the encoded header for this log entry.
         * seq long + bucketIndex int + keyHash long + expireAt long + spType int + keyLength short + key bytes + cvEncodedLength int + cvEncoded bytes
         */
        @VisibleForTesting
        static final int ENCODED_HEADER_LENGTH = 8 + 4 + 8 + 8 + 4 + 2 + 4;

        /**
         * Calculates the total encoded length of this log entry.
         *
         * @return the total encoded length of this log entry
         */
        public int encodeLength() {
            return encodeLength(keyBytes());
        }

        /**
         * Calculates the total encoded length of this log entry using pre-encoded key bytes.
         *
         * @param keyBytes the pre-encoded key bytes, use {@link #keyBytes()} result to avoid re-encoding
         * @return the total encoded length of this log entry
         */
        public int encodeLength(byte[] keyBytes) {
            int vLength = ENCODED_HEADER_LENGTH + keyBytes.length + cvEncoded.length;
            return 4 + vLength;
        }

        /**
         * Encodes this log entry into a byte array.
         *
         * @param isEndAppend0ForBreak whether to append a 4-byte zero sentinel
         * @return the encoded log entry bytes
         */
        public byte[] encode(boolean isEndAppend0ForBreak) {
            return encode(isEndAppend0ForBreak, keyBytes());
        }

        /**
         * Encodes this log entry using pre-encoded key bytes.
         *
         * @param isEndAppend0ForBreak whether to append a 4-byte zero sentinel
         * @param keyBytes             the pre-encoded key bytes, use {@link #keyBytes()} result to avoid re-encoding
         * @return the encoded log entry bytes
         */
        public byte[] encode(boolean isEndAppend0ForBreak, byte[] keyBytes) {
            int vLength = ENCODED_HEADER_LENGTH + keyBytes.length + cvEncoded.length;
            // 4 -> vLength
            var bytes = new byte[4 + vLength + (isEndAppend0ForBreak ? 4 : 0)];
            var buffer = ByteBuffer.wrap(bytes);

            buffer.putInt(vLength);
            buffer.putLong(seq);
            buffer.putInt(bucketIndex);
            buffer.putLong(keyHash);
            buffer.putLong(expireAt);
            buffer.putInt(spType);
            buffer.putShort((short) keyBytes.length);
            buffer.put(keyBytes);
            buffer.putInt(cvEncoded.length);
            buffer.put(cvEncoded);
            if (isEndAppend0ForBreak) {
                buffer.putInt(0);
            }
            return bytes;
        }

        /**
         * Decodes a single WAL entry from the given stream.
         *
         * @param is the input stream to read from
         * @return the decoded WAL entry, or {@code null} at EOF or sentinel
         * @throws IOException if an I/O error occurs
         */
        public static V decode(DataInputStream is) throws IOException {
            if (is.available() < 4) {
                return null;
            }

            var vLength = is.readInt();
            if (vLength == 0) {
                return null;
            }

            var seq = is.readLong();
            var bucketIndex = is.readInt();
            var keyHash = is.readLong();
            var expireAt = is.readLong();
            var spType = is.readInt();
            var keyLength = is.readShort();

            if (keyLength > CompressedValue.KEY_MAX_LENGTH || keyLength <= 0) {
                throw new IllegalStateException("Key length error, key length=" + keyLength);
            }

            var keyBytes = new byte[keyLength];
            var n = is.read(keyBytes);
            if (n != keyLength) {
                throw new IllegalStateException("Read key bytes error, key length=" + keyLength + ", read length=" + n);
            }
            var cvEncodedLength = is.readInt();
            if (cvEncodedLength <= 0) {
                throw new IllegalStateException("CV encoded length error, cv encoded length=" + cvEncodedLength);
            }
            if (cvEncodedLength > vLength - ENCODED_HEADER_LENGTH - keyLength) {
                throw new IllegalStateException("CV encoded length exceeds record, cv encoded length=" + cvEncodedLength);
            }
            var cvEncoded = new byte[cvEncodedLength];
            var n2 = is.read(cvEncoded);
            if (n2 != cvEncodedLength) {
                throw new IllegalStateException("Read cv encoded bytes error, cv encoded length=" + cvEncodedLength + ", read length=" + n2);
            }

            if (vLength != ENCODED_HEADER_LENGTH + keyLength + cvEncodedLength) {
                throw new IllegalStateException("Invalid length=" + vLength);
            }

            return new V(seq, bucketIndex, keyHash, expireAt, spType, keyString(keyBytes), cvEncoded);
        }

        @Override
        public int compareTo(@NotNull Wal.V o) {
            return Long.compare(this.seq, o.seq);
        }
    }

    /**
     * Represents the result of a put operation in the WAL.
     *
     * @param needPersist  whether the WAL group should be persisted now
     * @param isValueShort whether the entry targets the short-value WAL
     * @param v            the WAL entry that was written or rejected
     * @param needPutV     the entry to re-put after persisting, or {@code null} if already stored
     * @param offset       the byte offset where the entry was written
     */
    public record PutResult(boolean needPersist, boolean isValueShort, @NotNull V v, @Nullable V needPutV, int offset) {
    }

    long initMemoryN = 0;

    /**
     * Creates a WAL instance for one WAL group within a slot.
     *
     * @param slot                    the slot identifier
     * @param oneSlot                 the owning slot instance
     * @param groupIndex              the group index
     * @param walSharedFile           the shared file for long values
     * @param walSharedFileShortValue the shared file for short values
     * @param snowFlake               the SnowFlake instance for generating unique IDs
     * @throws IOException if an I/O error occurs
     */
    public Wal(short slot, OneSlot oneSlot, int groupIndex,
               @NullableOnlyTest RandomAccessFile walSharedFile,
               @NullableOnlyTest RandomAccessFile walSharedFileShortValue,
               @NotNull SnowFlake snowFlake) throws IOException {
        this.slot = slot;
        this.oneSlot = oneSlot;
        this.groupIndex = groupIndex;
        this.walSharedFile = walSharedFile;
        this.walSharedFileShortValue = walSharedFileShortValue;
        this.snowFlake = snowFlake;

        var confWal = ConfForSlot.global != null ? ConfForSlot.global.confWal : null;
        this.delayToKeyBucketValues = new HashMap<>(
                initialValueMapCapacity(confWal != null ? confWal.valueSizeTrigger : 16), 0.5f);
        this.delayToKeyBucketShortValues = new HashMap<>(
                initialValueMapCapacity(confWal != null ? confWal.shortValueSizeTrigger : 16), 0.5f);

        this.fileToWriteIndex = (long) ONE_GROUP_BUFFER_SIZE * (groupIndex + 1);
    }

    void lazyReadFromFile() throws IOException {
        var n1 = readWal(walSharedFile, delayToKeyBucketValues, false);
        var n2 = readWal(walSharedFileShortValue, delayToKeyBucketShortValues, true);

        mergeAfterReload();

        refreshBigStringUuidMap();
        var bsf = oneSlot.getBigStringFiles();
        if (bsf != null && oneSlot.keyLoader != null && oneSlot.keyLoader.metaKeyBucketSplitNumber != null) {
            bsf.populateFromKeyBuckets(oneSlot.keyLoader, groupIndex);
        }
        initMemoryN += RamUsageEstimator.sizeOfMap(delayToKeyBucketValues);
        initMemoryN += RamUsageEstimator.sizeOfMap(delayToKeyBucketShortValues);

        // reduce log
        if (slot == 0 && groupIndex == 0) {
            log.info("Read wal file success, slot={}, group index={}, value size={}, short value size={}, init memory n={}KB",
                    slot, groupIndex, n1, n2, initMemoryN / 1024);
        }
    }

    /**
     * Appends the memory estimate for this WAL group to the given builder.
     *
     * @param sb the StringBuilder to append the memory usage estimate
     * @return the estimated memory usage in bytes
     */
    @Override
    public long estimate(@NotNull StringBuilder sb) {
        // skip primitive fields
        long size1 = RamUsageEstimator.sizeOfMap(delayToKeyBucketValues);
        long size2 = RamUsageEstimator.sizeOfMap(delayToKeyBucketShortValues);
        if (groupIndex % 4096 == 0) {
            sb.append("Wal group index: ").append(groupIndex).append(", delay to save values: ").append(size1).append("\n");
            sb.append("Wal group index: ").append(groupIndex).append(", delay to save short values: ").append(size2).append("\n");
        }
        return size1 + size2;
    }

    @Override
    public String toString() {
        return "Wal{" +
                "slot=" + slot +
                ", groupIndex=" + groupIndex +
                ", value.size=" + delayToKeyBucketValues.size() +
                ", shortValue.size=" + delayToKeyBucketShortValues.size() +
                '}';
    }

    /**
     * The buffer size for each WAL group, set to 64K in the shared file.
     * Chunk batch write 4 segments, each segment has 3 or 4 sub blocks, each blocks may contain 10-40 keys, 64K is enough for 1 batch about 100-200 keys.
     * The smaller, latency will be better, MAX_WAL_GROUP_NUMBER will be larger, wal memory will be larger
     */
    public static int ONE_GROUP_BUFFER_SIZE = LocalPersist.PAGE_SIZE * 16;
    /**
     * A readonly byte array representing empty bytes for one WAL group.
     */
    public static byte[] EMPTY_BYTES_FOR_ONE_GROUP = new byte[ONE_GROUP_BUFFER_SIZE];

    /**
     * Valid configurations for the number of buckets per charge.
     * For latency, do not configure too large.
     */
    public static final List<Integer> VALID_ONE_CHARGE_BUCKET_NUMBER_LIST = List.of(16, 32, 64);

    private static final Logger log = LoggerFactory.getLogger(Wal.class);

    // current wal group write position in target group of wal file
    @VisibleForTesting
    int writePosition;
    @VisibleForTesting
    int writePositionShortValue;

    /**
     * Returns the current write position in the main value WAL group. Test only.
     *
     * @return the current write position
     */
    @TestOnly
    public int getWritePosition() {
        return writePosition;
    }

    /**
     * Returns the current write position in the short value WAL group. Test only.
     *
     * @return the current write position for short values
     */
    @TestOnly
    public int getWritePositionShortValue() {
        return writePositionShortValue;
    }

    private final short slot;
    private final OneSlot oneSlot;
    final int groupIndex;

    /**
     * Returns the WAL group index.
     *
     * @return the WAL group index
     */
    public int getGroupIndex() {
        return groupIndex;
    }

    /**
     * Returns the WAL group index containing the given bucket index.
     *
     * @param bucketIndex the bucket index
     * @return the WAL group index
     */
    public static int calcWalGroupIndex(int bucketIndex) {
        return bucketIndex / ConfForSlot.global.confWal.oneChargeBucketNumber;
    }


    /**
     * Returns the total number of WAL groups per slot.
     *
     * @return the total number of WAL groups
     */
    public static int calcWalGroupNumber() {
        return ConfForSlot.global.confBucket.bucketsPerSlot / ConfForSlot.global.confWal.oneChargeBucketNumber;
    }

    private final RandomAccessFile walSharedFile;
    private final RandomAccessFile walSharedFileShortValue;
    private final SnowFlake snowFlake;

    HashMap<String, V> delayToKeyBucketValues;
    HashMap<String, V> delayToKeyBucketShortValues;

    /**
     * Per-Wal bulk-load flag. When true, {@link #put} skips the WAL file write
     * and the value is only kept in the delay-to-key-bucket maps.
     * Set to true before ingest, reset to false by {@link #resetWritePositionAfterBulkLoad()}.
     * Normal writes to slots that have finished their ingest are not affected.
     */
    public volatile boolean bulkLoad = false;

    final long fileToWriteIndex;

    /**
     * Returns the total number of buffered keys in this WAL group.
     *
     * @return the number of keys in the WAL
     */
    public int getKeyCount() {
        return delayToKeyBucketValues.size() + delayToKeyBucketShortValues.size();
    }

    /**
     * Returns a point-in-time list of all buffered entries (live values and delete tombstones)
     * across both short-value and regular-value WAL maps, deduplicated by key keeping the
     * entry with the highest sequence number.
     *
     * @return deduplicated list of buffered WAL entries sorted ascending by sequence number
     */
    public @NotNull List<V> snapshotEntries() {
        if (delayToKeyBucketShortValues.isEmpty() && delayToKeyBucketValues.isEmpty()) {
            return List.of();
        }

        var merged = HashMap.<String, V>newHashMap(delayToKeyBucketShortValues.size() + delayToKeyBucketValues.size());
        merged.putAll(delayToKeyBucketShortValues);
        for (var entry : delayToKeyBucketValues.entrySet()) {
            merged.merge(entry.getKey(), entry.getValue(), (a, b) -> a.seq() >= b.seq() ? a : b);
        }
        var list = new ArrayList<V>(merged.values());
        list.sort(Comparator.comparingLong(V::seq));
        return list;
    }

    /**
     * @param ltSeq the sequence number to filter keys, for those seq need less than ltSeq
     * @return the keys in the WAL
     */
    HashSet<String> inWalKeysFormScan(long ltSeq) {
        HashSet<String> set = new HashSet<>();
        for (var entry : delayToKeyBucketValues.entrySet()) {
            var v = entry.getValue();
            if (v.seq < ltSeq) {
                set.add(entry.getKey());
            }
        }
        for (var entry : delayToKeyBucketShortValues.entrySet()) {
            var v = entry.getValue();
            if (v.seq < ltSeq) {
                set.add(entry.getKey());
            }
        }
        return set;
    }

    /**
     * Scans buffered WAL entries matching the given filters.
     *
     * @param skipCount    the number of keys to skip
     * @param typeAsByte   value type, see {@link KeyLoader#typeAsByteIgnore}
     * @param matchPattern the pattern to match against keys
     * @param count        the maximum number of keys to return
     * @param beginScanSeq the sequence number set when begin scanning from
     * @return the KeyLoader.ScanCursorWithReturnKeys instance containing the scan results
     */
    public @NotNull KeyLoader.ScanCursorWithReturnKeys scan(final short skipCount,
                                                            final byte typeAsByte,
                                                            final @Nullable String matchPattern,
                                                            final int count,
                                                            final long beginScanSeq) {
        final ArrayList<String> keys = new ArrayList<>(Utils.nearestPowerOfTwo(count));
        if (delayToKeyBucketShortValues.isEmpty() && delayToKeyBucketValues.isEmpty()) {
            return scanCursorForNextWalGroup(keys);
        }

        var allValues = new HashMap<String, V>();
        allValues.putAll(delayToKeyBucketShortValues);
        allValues.putAll(delayToKeyBucketValues);

        // stable order and snapshot filter: only keys existed when the scan began participate in
        // the positional cursor. keys added after the scan began are excluded before counting
        // positions, so concurrent inserts can not shift the resume position and cause duplicates
        var snapshotKeys = new ArrayList<String>(allValues.size());
        for (var entry : allValues.entrySet()) {
            if (entry.getValue().seq <= beginScanSeq) {
                snapshotKeys.add(entry.getKey());
            }
        }
        Collections.sort(snapshotKeys);

        short tmpSkipCount = skipCount;
        short removedOrExpiredOrNotMatchedCount = 0;

        for (var key : snapshotKeys) {
            if (tmpSkipCount > 0) {
                tmpSkipCount--;
                continue;
            }

            var v = allValues.get(key);

            if (v.isRemove() || v.isExpired()) {
                removedOrExpiredOrNotMatchedCount++;
                continue;
            }

            if (!KeyLoader.isKeyMatch(key, matchPattern)) {
                removedOrExpiredOrNotMatchedCount++;
                continue;
            }

            if (typeAsByte != KeyLoader.typeAsByteIgnore) {
                var spType = CompressedValue.onlyReadSpType(v.cvEncoded);
                var shortType = KeyLoader.transferToShortType(spType);
                if (shortType != typeAsByte) {
                    removedOrExpiredOrNotMatchedCount++;
                    continue;
                }
            }

            keys.add(key);
            if (keys.size() >= count) {
                break;
            }
        }

        var nextTimeSkipCount = skipCount + removedOrExpiredOrNotMatchedCount + keys.size();
        var isIteratedAll = nextTimeSkipCount >= snapshotKeys.size();
        if (!isIteratedAll) {
            var scanCursor = new ScanCursor(slot, groupIndex, (short) nextTimeSkipCount, (short) 0, (byte) 0, (byte) 0);
            return new KeyLoader.ScanCursorWithReturnKeys(scanCursor, keys);
        } else {
            return scanCursorForNextWalGroup(keys);
        }
    }

    private KeyLoader.@NotNull ScanCursorWithReturnKeys scanCursorForNextWalGroup(ArrayList<String> keys) {
        var isLastWalGroup = groupIndex == calcWalGroupNumber() - 1;
        ScanCursor scanCursor;
        if (isLastWalGroup) {
            // wal iterate end, next phase is key buckets scan from wal group 0
            // keep walGroupIndex 0, do not leak the last wal group index, otherwise the resumed
            // scan would start key buckets at the last wal group and skip all earlier groups
            scanCursor = new ScanCursor(slot, 0, ScanCursor.ONE_WAL_SKIP_COUNT_ITERATE_END, (short) 0, (byte) 0, (byte) 0);
        } else {
            scanCursor = new ScanCursor(slot, groupIndex + 1, (short) 0, (short) 0, (byte) 0, (byte) 0);
        }
        return new KeyLoader.ScanCursorWithReturnKeys(scanCursor, keys);
    }

    private long targetGroupBeginOffset() {
        return (long) ONE_GROUP_BUFFER_SIZE * groupIndex;
    }

    @VisibleForTesting
    int readWal(@NullableOnlyTest RandomAccessFile fromWalFile, @NotNull HashMap<String, V> toMap, boolean isShortValue) throws IOException {
        // for unit test
        if (fromWalFile == null) {
            return 0;
        }

        var targetGroupBeginOffset = targetGroupBeginOffset();

        var readBytes = new byte[ONE_GROUP_BUFFER_SIZE];
        int readN = fromWalFile.getChannel().read(ByteBuffer.wrap(readBytes), targetGroupBeginOffset);
        if (readN == -1) {
            return 0;
        }

        return readBytesToList(toMap, isShortValue, readBytes, 0, ONE_GROUP_BUFFER_SIZE);
    }

    @TestOnly
    int readFromSavedBytes(byte[] readBytes, boolean isShortValue) throws IOException {
        return readBytesToList(isShortValue ? delayToKeyBucketShortValues : delayToKeyBucketValues, isShortValue, readBytes, 0, readBytes.length);
    }

    byte[] writeToSavedBytes(boolean isShortValue, boolean isEndAppend0ForBreak) throws IOException {
        var map = isShortValue ? delayToKeyBucketShortValues : delayToKeyBucketValues;

        var bos = new ByteArrayOutputStream();
        for (var entry : map.entrySet()) {
            var encoded = entry.getValue().encode(false);
            bos.write(encoded);
        }

        // for read break
        if (isEndAppend0ForBreak) {
            bos.write(new byte[4]);
        }

        return bos.toByteArray();
    }

    private int readBytesToList(@NotNull HashMap<String, V> toMap, boolean isShortValue, byte[] readBytes, int offset, int length) throws IOException {
        int n = 0;
        int position = 0;
        long lastSeq = 0;
        var is = new DataInputStream(new ByteArrayInputStream(readBytes, offset, length));
        while (true) {
            var v = V.decode(is);
            if (v == null) {
                break;
            }

            toMap.put(v.key, v);
            lastSeq = v.seq;
            position += v.encodeLength();
            n++;

        }

        if (isShortValue) {
            writePositionShortValue = position;
        } else {
            writePosition = position;
        }
        return n;
    }

    @Nullable
    private BigStringFiles bigStringFiles() {
        if (oneSlot == null) return null;
        return oneSlot.getBigStringFiles();
    }

    private void refreshBigStringUuidMap() {
        var bsf = bigStringFiles();
        if (bsf == null) return;
        // mergeAfterReload() already resolved cross-map conflicts — entry.getValue() is authoritative
        for (var entry : delayToKeyBucketShortValues.entrySet()) {
            bsf.updateUuidFromEncoded(entry.getKey(), entry.getValue().cvEncoded);
        }
    }

    private void mergeAfterReload() {
        var keysInBoth = new ArrayList<String>();
        for (var key : delayToKeyBucketShortValues.keySet()) {
            if (delayToKeyBucketValues.containsKey(key)) {
                keysInBoth.add(key);
            }
        }
        for (var key : keysInBoth) {
            var vShort = delayToKeyBucketShortValues.get(key);
            var v = delayToKeyBucketValues.get(key);
            if (vShort.seq > v.seq) {
                delayToKeyBucketValues.remove(key);
            } else {
                delayToKeyBucketShortValues.remove(key);
            }
        }
    }

    private void resetWal(boolean isShortValue) {
        var targetGroupBeginOffset = targetGroupBeginOffset();

        var raf = isShortValue ? walSharedFileShortValue : walSharedFile;
        try {
            raf.getChannel().write(ByteBuffer.wrap(EMPTY_BYTES_FOR_ONE_GROUP), targetGroupBeginOffset);
        } catch (IOException e) {
            log.error("Truncate wal group error", e);
            throw new RuntimeException("Truncate wal group error", e);
        }

        resetWritePositionsOnly(isShortValue);
    }

    void resetWritePositionsOnly(boolean isShortValue) {
        if (isShortValue) {
            writePositionShortValue = 0;
        } else {
            writePosition = 0;
        }
    }

    /**
     * Clears both value and short-value buffers and resets the WAL files. Test only.
     */
    @TestOnly
    public void clear() {
        clear(true);
    }

    /**
     * @param writeBytes0ToRaf whether to write empty bytes to file. Skip this when pure memory mode.
     */
    void clear(boolean writeBytes0ToRaf) {
        delayToKeyBucketValues.clear();
        delayToKeyBucketShortValues.clear();

        if (writeBytes0ToRaf) {
            resetWal(false);
            resetWal(true);
        }

        if (groupIndex % 1024 == 0) {
            log.info("Clear wal, slot={}, group index={}", slot, groupIndex);
        }
    }

    @VisibleForTesting
    long clearShortValuesCount = 0;
    @VisibleForTesting
    long clearValuesCount = 0;

    /**
     * Clears the short-value buffer and resets the short-value WAL file.
     */
    public void clearShortValues() {
        delayToKeyBucketShortValues.clear();
        resetWal(true);

        clearShortValuesCount++;
        if (clearShortValuesCount % 1000 == 0) {
            log.info("Clear short values, slot={}, group index={}, count={}", slot, groupIndex, clearShortValuesCount);
        }
    }

    /**
     * Clears the main value buffer and resets the main value WAL file.
     */
    public void clearValues() {
        delayToKeyBucketValues.clear();
        resetWal(false);

        clearValuesCount++;
        if (clearValuesCount % 1000 == 0) {
            log.info("Clear values, slot={}, group index={}, count={}", slot, groupIndex, clearValuesCount);
        }
    }

    /**
     * @param key the key to retrieve
     * @return the encoded value, or null if not found
     */
    byte[] get(@NotNull String key) {
        var v = getV(key);
        if (v == null) {
            return null;
        }
        return v.cvEncoded;
    }

    @VisibleForTesting
    static int initialValueMapCapacity(int trigger) {
        if (trigger <= 8) {
            return 16;
        }
        int target = Math.min(trigger * 2, 1 << 16);
        int highest = Integer.highestOneBit(target - 1);
        return highest << 1;
    }

    /**
     * @param key the key to retrieve
     * @return the value, or null if not found
     */
    V getV(@NotNull String key) {
        if (!delayToKeyBucketValues.isEmpty()) {
            var v = delayToKeyBucketValues.get(key);
            if (v != null) {
                return v;
            }
        }
        return delayToKeyBucketShortValues.isEmpty() ? null : delayToKeyBucketShortValues.get(key);
    }

    /**
     * @param key               the key to remove
     * @param bucketIndex       the bucket index
     * @param keyHash           the hash of the key
     * @param lastPersistTimeMs the last persist time in milliseconds
     * @return the result of the removal operation
     */
    PutResult removeDelay(@NotNull String key, int bucketIndex, long keyHash, long lastPersistTimeMs) {
        byte[] encoded = {CompressedValue.SP_FLAG_DELETE_TMP};
        var v = new V(snowFlake.nextId(), bucketIndex, keyHash, CompressedValue.EXPIRE_NOW,
                CompressedValue.NULL_DICT_SEQ, key, encoded);

        return put(true, key, v, lastPersistTimeMs);
    }

    @TestOnly
    boolean exists(@NotNull String key) {
        var vShort = delayToKeyBucketShortValues.get(key);
        if (vShort != null) {
            // already removed
            return !vShort.isRemove();
        } else {
            return delayToKeyBucketValues.get(key) != null;
        }
    }

    boolean hasKey(@NotNull String key) {
        return delayToKeyBucketValues.containsKey(key) || delayToKeyBucketShortValues.containsKey(key);
    }

    // stats
    long needPersistCountTotal = 0;
    long needPersistKvCountTotal = 0;
    long needPersistOffsetTotal = 0;

    /**
     * Writes an entry directly from replication or recovery at the specified WAL offset.
     *
     * @param v            the log entry to put
     * @param isValueShort whether the value is short
     * @param offset       the offset to write at
     */
    public void putFromX(@NotNull V v, boolean isValueShort, int offset) {
        var targetGroupBeginOffset = targetGroupBeginOffset();
        var keyBytes = v.keyBytes();
        putVToFile(v, isValueShort, offset, targetGroupBeginOffset, keyBytes);

        // update write position
        var encodeLength = v.encodeLength(keyBytes);
        if (isValueShort) {
            writePositionShortValue = offset + encodeLength;
        } else {
            writePosition = offset + encodeLength;
        }

        if (isValueShort) {
            delayToKeyBucketShortValues.put(v.key, v);
            delayToKeyBucketValues.remove(v.key);
        } else {
            delayToKeyBucketValues.put(v.key, v);
            delayToKeyBucketShortValues.remove(v.key);
        }
    }

    private void putVToFile(@NotNull V v, boolean isValueShort, int offset, long targetGroupBeginOffset, byte[] keyBytes) {
        var raf = isValueShort ? walSharedFileShortValue : walSharedFile;
        try {
            var encoded = offset + v.encodeLength(keyBytes) < ONE_GROUP_BUFFER_SIZE - 4
                    ? v.encode(true, keyBytes)
                    : v.encode(false, keyBytes);
            raf.getChannel().write(ByteBuffer.wrap(encoded), targetGroupBeginOffset + offset);
        } catch (IOException e) {
            log.error("Write to file error", e);
            throw new RuntimeException("Write to file error=" + e.getMessage());
        }
    }

    /**
     * @param isValueShort whether the value is short
     * @return the new offset
     */
    private int rewriteOneGroup(boolean isValueShort) {
        try {
            var writeBytes = writeToSavedBytes(isValueShort, true);
            assert writeBytes.length > 4 && writeBytes.length <= ONE_GROUP_BUFFER_SIZE;

            // 4 bytes for int 0
            int newOffset = writeBytes.length - 4;
            var targetGroupBeginOffset = targetGroupBeginOffset();
            if (isValueShort) {
                walSharedFileShortValue.getChannel().write(ByteBuffer.wrap(writeBytes), targetGroupBeginOffset);
                writePositionShortValue = newOffset;
            } else {
                walSharedFile.getChannel().write(ByteBuffer.wrap(writeBytes), targetGroupBeginOffset);
                writePosition = newOffset;
            }

            return newOffset;
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    @VisibleForTesting
    boolean isOnRewrite = true;

    void resetWritePositionAfterBulkLoad() {
        var targetGroupBeginOffset = targetGroupBeginOffset();

        resetWal(false);
        if (!delayToKeyBucketValues.isEmpty()) {
            int offset = 0;
            for (var entry : delayToKeyBucketValues.entrySet()) {
                var v = entry.getValue();
                var keyBytes = v.keyBytes();
                putVToFile(v, false, offset, targetGroupBeginOffset, keyBytes);
                var encodeLength = v.encodeLength(keyBytes);
                offset += encodeLength;
                assert offset < ONE_GROUP_BUFFER_SIZE;
            }
            writePosition = offset;
        }

        resetWal(true);
        if (!delayToKeyBucketShortValues.isEmpty()) {
            int offset = 0;
            for (var entry : delayToKeyBucketShortValues.entrySet()) {
                var v = entry.getValue();
                var keyBytes = v.keyBytes();
                putVToFile(v, true, offset, targetGroupBeginOffset, keyBytes);
                var encodeLength = v.encodeLength(keyBytes);
                offset += encodeLength;
                assert offset < ONE_GROUP_BUFFER_SIZE;
            }
            writePositionShortValue = offset;
        }

        bulkLoad = false;
    }

    /**
     * Appends an entry to this WAL group with default last persist time.
     *
     * @param isValueShort whether the value is short
     * @param key          the key to put
     * @param v            the log entry to put
     * @return the result of the put operation
     */
    public PutResult put(boolean isValueShort, @NotNull String key, @NotNull V v) {
        return put(isValueShort, key, v, 0L);
    }

    /**
     * Appends an entry to this WAL group and reports whether persistence is triggered.
     *
     * @param isValueShort      whether the value is short
     * @param key               the key to put
     * @param v                 the log entry to put
     * @param lastPersistTimeMs the last persist time in milliseconds
     * @return the result of the put operation
     */
    public PutResult put(boolean isValueShort, @NotNull String key, @NotNull V v, long lastPersistTimeMs) {
        var targetGroupBeginOffset = targetGroupBeginOffset();
        var offset = isValueShort ? writePositionShortValue : writePosition;
        var keyBytes = v.keyBytes();

        var encodeLength = v.encodeLength(keyBytes);
        if (offset + encodeLength > ONE_GROUP_BUFFER_SIZE) {
            boolean needPersist = true;
            var keyCount = isValueShort ? delayToKeyBucketShortValues.size() : delayToKeyBucketValues.size();
            // hot data, keep in wal
            if (keyCount < (isValueShort ? ConfForSlot.global.confWal.shortValueSizeTrigger / 10 : ConfForSlot.global.confWal.valueSizeTrigger / 10) && isOnRewrite) {
                var newOffset = rewriteOneGroup(isValueShort);
                if (newOffset + encodeLength > ONE_GROUP_BUFFER_SIZE) {
                    needPersistCountTotal++;
                    needPersistKvCountTotal += keyCount;
                    needPersistOffsetTotal += offset;

                    return new PutResult(true, isValueShort, v, v, 0);
                }

                needPersist = false;
                offset = newOffset;
            }

            if (needPersist) {
                needPersistCountTotal++;
                needPersistKvCountTotal += keyCount;
                needPersistOffsetTotal += offset;

                return new PutResult(true, isValueShort, v, v, 0);
            }
        }

        // bulk load need not wal write
        if (!bulkLoad) {
            putVToFile(v, isValueShort, offset, targetGroupBeginOffset, keyBytes);
        }
        if (isValueShort) {
            writePositionShortValue += encodeLength;
        } else {
            writePosition += encodeLength;
        }

        BigStringFiles bsf = bigStringFiles();

        if (isValueShort) {
            delayToKeyBucketShortValues.put(key, v);
            delayToKeyBucketValues.remove(key);

            var needPersist = checkNeedPersistAndUpdateStats(
                    delayToKeyBucketShortValues.size(), ConfForSlot.global.confWal.shortValueSizeTrigger,
                    lastPersistTimeMs, writePositionShortValue);

            if (bsf != null) bsf.updateUuidFromEncoded(v.key, v.cvEncoded);

            return new PutResult(needPersist, true, v, null, needPersist ? 0 : offset);
        }

        delayToKeyBucketValues.put(key, v);
        delayToKeyBucketShortValues.remove(key);
        if (bsf != null) bsf.removeBigStringUuid(key);

        var needPersist = checkNeedPersistAndUpdateStats(
                delayToKeyBucketValues.size(), ConfForSlot.global.confWal.valueSizeTrigger,
                lastPersistTimeMs, writePosition);

        if (!needPersist) {
            if (bsf != null) bsf.updateUuidFromEncoded(v.key, v.cvEncoded);
        }

        return new PutResult(needPersist, false, v, null, needPersist ? 0 : offset);
    }

    /**
     * Checks the need-persist triggers after one append and updates the need-persist stats when
     * triggered. Trigger order: size at or over the trigger, or size over the rate-scaled trigger
     * when the time since the last persist exceeds the minimal interval.
     *
     * @param size              the wal group delayed values size after this append
     * @param trigger           the size trigger config value
     * @param lastPersistTimeMs the last persist time in milliseconds
     * @param writePositionNow  the wal group write position after this append
     * @return true if the wal group should be persisted now
     */
    private boolean checkNeedPersistAndUpdateStats(int size, int trigger, long lastPersistTimeMs, long writePositionNow) {
        var confWal = ConfForSlot.global.confWal;
        boolean needPersist = size >= trigger;
        if (!needPersist
                && size >= trigger * confWal.checkAtLeastDoPersistOnceSizeRate
                && System.currentTimeMillis() - lastPersistTimeMs > confWal.atLeastDoPersistOnceIntervalMs) {
            needPersist = true;
        }

        if (needPersist) {
            needPersistCountTotal++;
            needPersistKvCountTotal += size;
            needPersistOffsetTotal += writePositionNow;
        }
        return needPersist;
    }

    int intervalDeleteExpiredBigStringFiles() {
        int count = 0;
        final long currentTimeMillis = System.currentTimeMillis();

        for (var entry : delayToKeyBucketShortValues.entrySet()) {
            var v = entry.getValue();
            if (v.expireAt != NO_EXPIRE && v.expireAt < currentTimeMillis) {
                // check if is big string
                var spType = CompressedValue.onlyReadSpType(v.cvEncoded);
                if (spType == CompressedValue.SP_TYPE_BIG_STRING) {
                    var cv = CompressedValue.decode(v.cvEncoded, v.keyBytes(), v.keyHash);
                    assert oneSlot.bigStringFiles != null;
                    oneSlot.bigStringFiles.handleWhenCvExpiredOrDeleted(entry.getKey(), cv, null);

                    count++;
                }
            }
        }

        return count;
    }

    /**
     * Serializes this WAL group's files for replication to a slave.
     *
     * @return the byte array representation of this WAL group
     * @throws IOException if an I/O error occurs
     */
    public byte[] toSlaveExistsOneWalGroupBytes() throws IOException {
        if (delayToKeyBucketValues.isEmpty() && delayToKeyBucketShortValues.isEmpty()) {
            return null;
        }

        // encoded length
        // 4 bytes for group index
        // 4 bytes for one group buffer size
        // value encoded + short value encoded
        int realDataOffset = 4 + 4;
        int n = realDataOffset + ONE_GROUP_BUFFER_SIZE * 2;

        var bytes = new byte[n];
        var buffer = ByteBuffer.wrap(bytes);
        buffer.putInt(groupIndex);
        buffer.putInt(ONE_GROUP_BUFFER_SIZE);

        var targetGroupBeginOffset = targetGroupBeginOffset();

        walSharedFile.getChannel().read(ByteBuffer.wrap(bytes, realDataOffset, ONE_GROUP_BUFFER_SIZE), targetGroupBeginOffset);
        walSharedFileShortValue.getChannel().read(ByteBuffer.wrap(bytes, realDataOffset + ONE_GROUP_BUFFER_SIZE, ONE_GROUP_BUFFER_SIZE), targetGroupBeginOffset);

        return bytes;
    }

    /**
     * Callback for handling each log entry decoded from a master's WAL group bytes.
     */
    public interface FromMasterVCallback {
        /**
         * Handles a decoded WAL entry received from the master.
         *
         * @param isShortValue whether the entry lives in the short-value WAL file
         * @param key          the key for the entry
         * @param v            the decoded log entry
         */
        void handle(boolean isShortValue, String key, V v);
    }

    /**
     * Decodes a master's serialized WAL group bytes and passes each entry to the callback.
     *
     * @param bytes  the byte array to decode
     * @param handle the callback invoked for each decoded entry
     * @throws IOException if an I/O error occurs
     */
    public void fromMasterExistsOneWalGroupBytes(byte[] bytes, FromMasterVCallback handle) throws IOException {
        var buffer = ByteBuffer.wrap(bytes);
        // remote master wal group
        var groupIndex = buffer.getInt();
        var oneGroupBufferSize = buffer.getInt();

        int realDataOffset = 4 + 4;

        var tmpValues = new HashMap<String, V>();
        var tmpShortValues = new HashMap<String, V>();

        var n1 = readBytesToList(tmpValues, false, bytes, realDataOffset, oneGroupBufferSize);
        var n2 = readBytesToList(tmpShortValues, true, bytes, realDataOffset + oneGroupBufferSize, oneGroupBufferSize);
        if (groupIndex % 1024 == 0) {
            log.warn("Repl slave fetch wal group success, group index={}, value size={}, short value size={}, slot={}",
                    groupIndex, n1, n2, slot);
        }

        for (var entry : tmpValues.entrySet()) {
            handle.handle(false, entry.getKey(), entry.getValue());
        }
        for (var entry : tmpShortValues.entrySet()) {
            handle.handle(true, entry.getKey(), entry.getValue());
        }
    }
}
