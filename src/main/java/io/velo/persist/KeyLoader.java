package io.velo.persist;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;

import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;
import org.jetbrains.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.velo.CompressedValue;
import io.velo.ConfForSlot;
import io.velo.KeyHash;
import io.velo.NeedCleanUp;
import io.velo.Slice;
import io.velo.SnowFlake;
import io.velo.Utils;
import io.velo.metric.InSlotMetricCollector;
import io.velo.task.ITask;

/**
 * Manages key-value storage in a specific slot.
 */
public class KeyLoader implements InMemoryEstimate, InSlotMetricCollector, NeedCleanUp, ITask {
    /**
     * The number of pages per bucket. Each bucket is composed of this number of pages.
     */
    private static final int PAGE_NUMBER_PER_BUCKET = 1;

    /**
     * The cost size of a single key bucket, calculated as the number of pages per bucket times the page size.
     */
    public static final int KEY_BUCKET_ONE_COST_SIZE = PAGE_NUMBER_PER_BUCKET * LocalPersist.PAGE_SIZE;

    /**
     * @param slot           slot index
     * @param bucketsPerSlot the number of buckets in the slot
     * @param slotDir        directory of the slot
     * @param snowFlake      Snowflake instance used for generating unique identifiers
     */
    @TestOnly
    KeyLoader(short slot, int bucketsPerSlot, @NotNull File slotDir, @NotNull SnowFlake snowFlake) {
        this(slot, bucketsPerSlot, slotDir, snowFlake, null);
    }

    /**
     * Creates a key loader managing key buckets for the given slot.
     *
     * @param slot           slot index
     * @param bucketsPerSlot the number of buckets in the slot
     * @param slotDir        directory of the slot
     * @param snowFlake      Snowflake instance used for generating unique identifiers
     * @param oneSlot        OneSlot instance representing this slot
     */
    public KeyLoader(short slot, int bucketsPerSlot, @NotNull File slotDir, @NotNull SnowFlake snowFlake, @Nullable OneSlot oneSlot) {
        this.slot = slot;
        this.bucketsPerSlot = bucketsPerSlot;
        this.slotDir = slotDir;
        this.snowFlake = snowFlake;

        this.oneSlot = oneSlot;
        this.cvExpiredOrDeletedCallBack = new KeyBucket.CvExpiredOrDeletedCallBack() {
            @Override
            public void handle(@NotNull String key, @NotNull CompressedValue shortStringCv) {
                // for unit test
                if (oneSlot == null) {
                    log.warn("Short value cv expired, type={}, slot={}", shortStringCv.getDictSeqOrSpType(), slot);
                    return;
                }
                oneSlot.handleWhenCvExpiredOrDeleted(key, shortStringCv, null);
            }

            @Override
            public void handle(@NotNull String key, @NotNull PersistValueMeta pvm) {
                // for unit test
                if (oneSlot == null) {
                    log.warn("Cv expired, pvm={}, slot={}", pvm, slot);
                    return;
                }
                oneSlot.handleWhenCvExpiredOrDeleted(key, null, pvm);
            }
        };
    }

    /**
     * @return the string representation of the KeyLoader
     */
    @Override
    public String toString() {
        return "KeyLoader{" +
                "slot=" + slot +
                ", bucketsPerSlot=" + bucketsPerSlot +
                '}';
    }

    /**
     * @param sb the string builder to append the memory usage details
     * @return the total estimated memory usage
     */
    @Override
    public long estimate(@NotNull StringBuilder sb) {
        long size = 0;
        size += metaKeyBucketSplitNumber.estimate(sb);
        size += statKeyCountInBuckets.estimate(sb);

        for (var fdReadWrite : fdReadWriteArray) {
            if (fdReadWrite != null) {
                size += fdReadWrite.estimate(sb);
            }
        }
        return size;
    }

    /**
     * The slot number.
     */
    private final short slot;

    /**
     * The number of buckets in the slot.
     */
    final int bucketsPerSlot;

    /**
     * The directory of the slot.
     */
    private final File slotDir;

    /**
     * The Snowflake instance used for generating unique identifiers.
     */
    final SnowFlake snowFlake;

    /**
     * The OneSlot instance representing this slot.
     */
    private final OneSlot oneSlot;

    /**
     * The callback for handling expired or deleted compressed values.
     */
    final KeyBucket.CvExpiredOrDeletedCallBack cvExpiredOrDeletedCallBack;

    /**
     * The meta key bucket split number manager.
     */
    @VisibleForTesting
    MetaKeyBucketSplitNumber metaKeyBucketSplitNumber;

    /**
     * @param beginBucketIndex the starting bucket index
     * @param bucketCount      the number of buckets in the batch
     * @return the batch of meta key bucket split numbers
     */
    byte[] getMetaKeyBucketSplitNumberBatch(int beginBucketIndex, int bucketCount) {
        if (beginBucketIndex < 0 || beginBucketIndex >= bucketsPerSlot) {
            throw new IllegalArgumentException("Begin bucket index out of range, slot=" + slot + ", begin bucket index=" + beginBucketIndex);
        }
        return metaKeyBucketSplitNumber.getBatch(beginBucketIndex, bucketCount);
    }

    /**
     * @param beginBucketIndex the starting bucket index
     * @param splitNumberArray the new split numbers
     * @return true if the split numbers were updated, false otherwise
     */
    @VisibleForTesting
    boolean updateMetaKeyBucketSplitNumberBatchIfChanged(int beginBucketIndex, byte[] splitNumberArray) {
        if (beginBucketIndex < 0 || beginBucketIndex >= bucketsPerSlot) {
            throw new IllegalArgumentException("Begin bucket index out of range, slot=" + slot + ", begin bucket index=" + beginBucketIndex);
        }

        // if not change, need not an extra ssd io
        // even though random access file use os page cache
        var currentBytes = metaKeyBucketSplitNumber.getBatch(beginBucketIndex, splitNumberArray.length);
        if (Arrays.equals(currentBytes, splitNumberArray)) {
            return false;
        }

        metaKeyBucketSplitNumber.setBatch(beginBucketIndex, splitNumberArray);
        return true;
    }

    /**
     * @param bucketIndex the bucket index
     * @param splitNumber the split number
     */
    @TestOnly
    void setMetaKeyBucketSplitNumber(int bucketIndex, byte splitNumber) {
        if (bucketIndex < 0 || bucketIndex >= bucketsPerSlot) {
            throw new IllegalArgumentException("Bucket index out of range, slot=" + slot + ", begin bucket index=" + bucketIndex);
        }
        metaKeyBucketSplitNumber.set(bucketIndex, splitNumber);
    }

    // split 2 times, 1 * 3 * 3 = 9
    // when get bigger, batch persist pvm, will slot stall and read all 9 files, read and write perf will be bad
    // end to end read perf ok, because only read one key bucket and lru cache
    // increase buckets per slot value, then will split fewer times, but will cost more wal memory
    // or decrease wal delay persist value size, then will once put less key values, may be better for latency
    /**
     * The maximum number of splits.
     */
    public static final byte MAX_SPLIT_NUMBER = 9;

    /**
     * The step size for splits.
     */
    static final int SPLIT_MULTI_STEP = 3;

    // you can change here, the bigger, key buckets will split more times, like load factor
    // compare to KeyBucket.INIT_CAPACITY

    /**
     * The array of file descriptor read/write managers, indexed by split index.
     */
    @VisibleForTesting
    KeyBucketFdReadWrite[] fdReadWriteArray;

    /**
     * The logger for this class.
     */
    private static final Logger log = LoggerFactory.getLogger(KeyLoader.class);

    /**
     * The stat key count in buckets manager.
     */
    private StatKeyCountInBuckets statKeyCountInBuckets;

    /**
     * Returns the persisted key count for the given bucket index.
     *
     * @param bucketIndex the bucket index
     * @return the key count
     */
    public short getKeyCountInBucketIndex(int bucketIndex) {
        if (bucketIndex < 0 || bucketIndex >= bucketsPerSlot) {
            throw new IllegalArgumentException("Bucket index out of range, slot=" + slot + ", bucket index=" + bucketIndex);
        }
        return statKeyCountInBuckets.getKeyCountForBucketIndex(bucketIndex);
    }

    /**
     * Returns the total persisted key count across all buckets in this slot.
     *
     * @return the total key count
     */
    public long getKeyCount() {
        // for unit test
        if (statKeyCountInBuckets == null) {
            return 0L;
        }
        return statKeyCountInBuckets.getKeyCount();
    }

    /**
     * Returns a formatted key-count skew report for manage commands.
     *
     * @return a line-oriented key-count skew report for manage commands
     */
    public String describeKeyCountSkew() {
        if (statKeyCountInBuckets == null) {
            return "";
        }
        return statKeyCountInBuckets.describeKeyCountSkew();
    }

    /**
     * Calculates key-count skew across all buckets in this slot.
     *
     * @return key-count skew snapshot, or null when key-count stats are not initialized
     */
    public StatKeyCountInBuckets.KeyCountSkew calcKeyCountSkew() {
        if (statKeyCountInBuckets == null) {
            return null;
        }
        return statKeyCountInBuckets.calcKeyCountSkew();
    }

    /**
     * Updates the persisted key counts for a contiguous batch of buckets.
     *
     * @param walGroupIndex    the WAL group index
     * @param beginBucketIndex the starting bucket index
     * @param keyCountArray    the new key counts
     */
    public void updateKeyCountBatch(int walGroupIndex, int beginBucketIndex, short[] keyCountArray) {
        if (beginBucketIndex < 0 || beginBucketIndex + keyCountArray.length > bucketsPerSlot) {
            throw new IllegalArgumentException("Begin bucket index out of range, slot=" + slot + ", begin bucket index=" + beginBucketIndex);
        }
        statKeyCountInBuckets.setKeyCountBatch(walGroupIndex, beginBucketIndex, keyCountArray);
    }

    /**
     * Initializes metadata files and backing key-bucket file descriptors for this slot.
     *
     * @throws IOException if an I/O error occurs
     */
    public void initFds() throws IOException {
        this.metaKeyBucketSplitNumber = new MetaKeyBucketSplitNumber(slot, slotDir);
        this.statKeyCountInBuckets = new StatKeyCountInBuckets(slot, slotDir);

        this.fdReadWriteArray = new KeyBucketFdReadWrite[MAX_SPLIT_NUMBER];

        var maxSplitNumber = metaKeyBucketSplitNumber.maxSplitNumber();
        this.initFds(maxSplitNumber);
    }

    /**
     * @param splitNumber the number of splits to initialize FDs for
     */
    @VisibleForTesting
    void initFds(byte splitNumber) {
        for (int splitIndex = 0; splitIndex < splitNumber; splitIndex++) {
            if (fdReadWriteArray[splitIndex] != null) {
                continue;
            }

            var file = new File(slotDir, "key-bucket-split-" + splitIndex + ".dat");

            // prometheus metric labels use _ instead of -
            var name = "key_bucket_split_" + splitIndex + "_slot_" + slot;
            KeyBucketFdReadWrite fdReadWrite;
            try {
                fdReadWrite = new KeyBucketFdReadWrite(name, file);
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
            fdReadWrite.initByteBuffers(splitIndex);

            fdReadWriteArray[splitIndex] = fdReadWrite;
        }
        log.info("Persist key bucket files fd opened, split number={}, slot={}", splitNumber, slot);
    }

    @Override
    public void cleanUp() {
        if (fdReadWriteArray != null) {
            for (var fdReadWrite : fdReadWriteArray) {
                if (fdReadWrite != null) {
                    fdReadWrite.cleanUp();
                }
            }
        }

        if (metaKeyBucketSplitNumber != null) {
            metaKeyBucketSplitNumber.cleanUp();
        }

        if (statKeyCountInBuckets != null) {
            statKeyCountInBuckets.cleanUp();
        }
    }

    /**
     * @param bytes    the byte array containing the key bucket data
     * @param position the starting position within the byte array
     * @return true if the data is valid, false otherwise
     */
    @VisibleForTesting
    boolean isBytesValidAsKeyBucket(byte[] bytes, int position) {
        if (bytes == null) {
            return false;
        }

        // init is 0, not write yet
        var firstLong = ByteBuffer.wrap(bytes, position, 8).getLong();
        return firstLong != 0;
    }

    /**
     * @param bucketIndex the bucket index
     * @return the calculated position
     */
    static int getPositionInSharedBytes(int bucketIndex) {
        int firstBucketIndexInTargetWalGroup;
        var mod = bucketIndex % ConfForSlot.global.confWal.oneChargeBucketNumber;
        if (mod != 0) {
            firstBucketIndexInTargetWalGroup = bucketIndex - mod;
        } else {
            firstBucketIndexInTargetWalGroup = bucketIndex;
        }

        return (bucketIndex - firstBucketIndexInTargetWalGroup) * KEY_BUCKET_ONE_COST_SIZE;
    }

    /**
     * Short type byte indicating the key's type should be ignored / not yet classified.
     */
    public static final byte typeAsByteIgnore = 0;
    /**
     * Short type byte for string (and geo / bloom filter) keys.
     */
    public static final byte typeAsByteString = 1;
    /**
     * Short type byte for list keys.
     */
    public static final byte typeAsByteList = 2;
    /**
     * Short type byte for set keys.
     */
    public static final byte typeAsByteSet = 3;
    /**
     * Short type byte for sorted set keys.
     */
    public static final byte typeAsByteZSet = 4;
    /**
     * Short type byte for hash keys.
     */
    public static final byte typeAsByteHash = 5;
    /**
     * Short type byte for stream keys.
     */
    public static final byte typeAsByteStream = 6;

    /**
     * Maps a {@code CompressedValue} special type to its scan short-type byte.
     *
     * @param spType the CompressedValue type
     * @return the corresponding short type byte
     */
    public static byte transferToShortType(int spType) {
        if (CompressedValue.isTypeString(spType) || CompressedValue.isGeo(spType) || CompressedValue.isBloomFilter(spType)) {
            return typeAsByteString;
        } else if (CompressedValue.isList(spType)) {
            return typeAsByteList;
        } else if (CompressedValue.isSet(spType)) {
            return typeAsByteSet;
        } else if (CompressedValue.isZSet(spType)) {
            return typeAsByteZSet;
        } else if (CompressedValue.isHash(spType)) {
            return typeAsByteHash;
        } else if (CompressedValue.isStream(spType)) {
            return typeAsByteStream;
        } else {
            return typeAsByteIgnore;
        }
    }

    /**
     * Returns whether a key matches the given Redis glob pattern.
     *
     * @param key          the key to check
     * @param matchPattern the pattern to match against
     * @return true if the key matches the pattern, false otherwise
     */
    public static boolean isKeyMatch(@NotNull String key, @Nullable String matchPattern) {
        if (matchPattern == null) {
            return true;
        }

        if ("*".equals(matchPattern)) {
            return true;
        }

        // fast path for the scan hot path: prefix pattern like 'user:*' with no other
        // glob metacharacter is a plain startsWith, avoid the recursive matcher
        if (matchPattern.length() > 1 && matchPattern.charAt(matchPattern.length() - 1) == '*') {
            var prefix = matchPattern.substring(0, matchPattern.length() - 1);
            var isSimplePrefix = true;
            for (int i = 0; i < prefix.length(); i++) {
                char c = prefix.charAt(i);
                if (c == '*' || c == '?' || c == '[' || c == '\\') {
                    isSimplePrefix = false;
                    break;
                }
            }
            if (isSimplePrefix) {
                return key.startsWith(prefix);
            }
        }

        return stringMatchLen(matchPattern, key, false);
    }

    /**
     * Port of redis stringmatchlen, supports {@code *} {@code ?} {@code [...]} {@code ^} and backslash escapes.
     *
     * @param pattern the glob pattern
     * @param string  the string to match
     * @param nocase  whether to compare case-insensitively
     * @return true if the whole string matches the pattern
     */
    @VisibleForTesting
    static boolean stringMatchLen(@NotNull String pattern, @NotNull String string, boolean nocase) {
        return stringMatchImpl(pattern, 0, string, 0, nocase);
    }

    private static boolean stringMatchImpl(@NotNull String pattern, int patternPos,
                                           @NotNull String string, int stringPos, boolean nocase) {
        var patternLen = pattern.length();
        var stringLen = string.length();
        while (patternPos < patternLen && stringPos < stringLen) {
            switch (pattern.charAt(patternPos)) {
                case '*' -> {
                    while (patternPos < patternLen && pattern.charAt(patternPos) == '*') {
                        patternPos++;
                    }
                    if (patternPos == patternLen) {
                        return true;
                    }
                    for (int i = stringPos; i <= stringLen; i++) {
                        if (stringMatchImpl(pattern, patternPos, string, i, nocase)) {
                            return true;
                        }
                    }
                    return false;
                }
                case '?' -> {
                    patternPos++;
                    stringPos++;
                }
                case '[' -> {
                    patternPos++;
                    var not = false;
                    if (patternPos < patternLen && pattern.charAt(patternPos) == '^') {
                        not = true;
                        patternPos++;
                    }
                    var match = false;
                    while (patternPos < patternLen && pattern.charAt(patternPos) != ']') {
                        if (patternPos + 2 < patternLen && pattern.charAt(patternPos + 1) == '-') {
                            var start = pattern.charAt(patternPos);
                            var end = pattern.charAt(patternPos + 2);
                            var c = string.charAt(stringPos);
                            if (start > end) {
                                char t = start;
                                start = end;
                                end = t;
                            }
                            if (nocase) {
                                start = Character.toLowerCase(start);
                                end = Character.toLowerCase(end);
                                c = Character.toLowerCase(c);
                            }
                            match |= c >= start && c <= end;
                            patternPos += 3;
                        } else {
                            match |= singleCharMatch(pattern.charAt(patternPos), string.charAt(stringPos), nocase);
                            patternPos++;
                        }
                    }
                    if (patternPos < patternLen && pattern.charAt(patternPos) == ']') {
                        patternPos++;
                    }
                    if (not) {
                        match = !match;
                    }
                    if (!match) {
                        return false;
                    }
                    stringPos++;
                }
                case '\\' -> {
                    if (patternPos + 1 < patternLen) {
                        patternPos++;
                    }
                    if (!singleCharMatch(pattern.charAt(patternPos), string.charAt(stringPos), nocase)) {
                        return false;
                    }
                    patternPos++;
                    stringPos++;
                }
                default -> {
                    if (!singleCharMatch(pattern.charAt(patternPos), string.charAt(stringPos), nocase)) {
                        return false;
                    }
                    patternPos++;
                    stringPos++;
                }
            }
        }
        while (patternPos < patternLen && pattern.charAt(patternPos) == '*') {
            patternPos++;
        }
        return patternPos == patternLen && stringPos == stringLen;
    }

    private static boolean singleCharMatch(char a, char b, boolean nocase) {
        if (nocase) {
            return Character.toLowerCase(a) == Character.toLowerCase(b);
        }
        return a == b;
    }

    /**
     * @param keys          the list to populate with keys
     * @param walGroupIndex the WAL group index
     * @param splitIndex    the split index
     * @param skipCount     the number of entries to skip inside the resume bucket
     * @param bucketOrdinal the resume physical bucket ordinal inside the WAL group
     * @param typeAsByte    the type filter as a byte
     * @param matchPattern  the key match pattern
     * @param countArray    the remaining count / real scan count array
     * @param beginScanSeq  the sequence number to start scanning from
     * @param inWalKeys     the set of keys already in the WAL
     * @return the ScanCursor indicating the next scan position, or null if no more keys are found
     */
    private ScanCursor readKeysToList(final @NotNull ArrayList<String> keys,
                                      final int walGroupIndex,
                                      final byte splitIndex,
                                      final short skipCount,
                                      final byte bucketOrdinal,
                                      final byte typeAsByte,
                                      final @Nullable String matchPattern,
                                      final int[] countArray,
                                      final long beginScanSeq,
                                      HashSet<String> inWalKeys) {
        // Per-call "real scan" flag. The caller at KeyLoader.java:570 bumps scanLoopCount when
        // this is > 0, so it must be reset at function entry - otherwise a previous real scan
        // would make every subsequent early-return path (no data in this split) be counted as
        // a real scan, exhausting onceScanMaxLoopCount prematurely and cutting scans short.
        countArray[1] = 0;

        var keyCountThisWalGroup = statKeyCountInBuckets.getKeyCountForOneWalGroup(walGroupIndex);
        if (keyCountThisWalGroup == 0) {
            return null;
        }

        var beginBucketIndex = walGroupIndex * ConfForSlot.global.confWal.oneChargeBucketNumber;
        var sharedBytes = readBatchInOneWalGroup(splitIndex, beginBucketIndex);
        if (sharedBytes == null) {
            return null;
        }

        for (int i = 0; i < ConfForSlot.global.confWal.oneChargeBucketNumber; i++) {
            // buckets before the resume bucket ordinal are already scanned in a previous call
            if (i < bucketOrdinal) {
                continue;
            }

            var bucketIndex = beginBucketIndex + i;
            var position = getPositionInSharedBytes(bucketIndex);
            if (position >= sharedBytes.length) {
                continue;
            }

            if (!isBytesValidAsKeyBucket(sharedBytes, position)) {
                continue;
            }

            var splitNumber = metaKeyBucketSplitNumber.get(bucketIndex);
            // Strict construction on the SCAN hot path. The splitNumber here was repaired
            // by readBeforePutBatch at the last write batch; if it disagrees with the data
            // now, the metadata is stale from a newer crash window and a write batch
            // (which triggers readBeforePutBatch) is needed to repair.
            var keyBucket = new KeyBucket(slot, bucketIndex, splitIndex, splitNumber, sharedBytes, position, snowFlake);
            // Only count buckets that actually hold live keys. Cleared-but-valid buckets (size=0
            // but lastUpdateSeq non-zero from encode) used to bump the flag too, which made
            // empty splits look like real scans and short-circuited the outer loop.
            if (keyBucket.size > 0) {
                countArray[1]++;
            }

            // the skip position belongs to the resume bucket only, do not re-apply it to every bucket
            final short[] tmpSkipCount = {i == bucketOrdinal ? skipCount : 0};
            final short[] addedKeyCount = {0};
            final short[] expiredOrNotMatchedCount = {0};
            final short[] postScanStartSkippedCount = {0};
            final long currentTimeMillis = System.currentTimeMillis();
            keyBucket.iterate((keyHash, expireAt, seq, key, valueBytes) -> {
                if (tmpSkipCount[0] > 0) {
                    tmpSkipCount[0]--;
                    return;
                }

                // skip expired
                if (expireAt != CompressedValue.NO_EXPIRE && expireAt < currentTimeMillis) {
                    expiredOrNotMatchedCount[0]++;
                    return;
                }

                if (!isKeyMatch(key, matchPattern)) {
                    expiredOrNotMatchedCount[0]++;
                    return;
                }

                if (inWalKeys.contains(key)) {
                    expiredOrNotMatchedCount[0]++;
                    return;
                }

                if (typeAsByte != typeAsByteIgnore) {
                    if (PersistValueMeta.isPvm(valueBytes)) {
                        var pvm = PersistValueMeta.decode(valueBytes);
                        if (typeAsByte != pvm.shortType) {
                            expiredOrNotMatchedCount[0]++;
                            return;
                        }
                    } else {
                        // number or short string, is string
                        if (typeAsByte != typeAsByteString) {
                            expiredOrNotMatchedCount[0]++;
                            return;
                        }
                    }
                }

                // skip data that is new added after time do scan
                if (seq > beginScanSeq) {
                    postScanStartSkippedCount[0]++;
                    return;
                }

                if (countArray[0] <= 0) {
                    return;
                }

                addedKeyCount[0]++;
                keys.add(key);
                countArray[0]--;
            });

            if (countArray[0] <= 0) {
                var nextTimeSkipCount = (i == bucketOrdinal ? skipCount : 0)
                        + expiredOrNotMatchedCount[0] + postScanStartSkippedCount[0] + addedKeyCount[0];
                return new ScanCursor(slot, walGroupIndex, ScanCursor.ONE_WAL_SKIP_COUNT_ITERATE_END,
                        (short) nextTimeSkipCount, splitIndex, (byte) i);
            }
        }
        return null;
    }

    /**
     * A record that holds a scan cursor and the list of keys returned by a scan operation.
     *
     * @param scanCursor the cursor for resuming the scan
     * @param keys       the list of keys returned by this scan step
     */
    public record ScanCursorWithReturnKeys(@NotNull ScanCursor scanCursor, @NotNull ArrayList<String> keys) {
    }

    /**
     * Scans keys from key buckets starting at the given cursor position.
     *
     * @param walGroupIndex the WAL group index to start scanning from
     * @param splitIndex    the split index to start scanning from
     * @param bucketOrdinal the resume physical bucket ordinal inside the WAL group
     * @param skipCount     the number of entries to skip inside the resume bucket
     * @param typeAsByte    the type filter as a byte
     * @param matchPattern  the key match pattern
     * @param count         the maximum number of keys to return
     * @param beginScanSeq  the sequence number to start scanning from
     * @return the ScanCursorWithReturnKeys object containing the scan cursor and the list of keys found
     */
    public @NotNull ScanCursorWithReturnKeys scan(final int walGroupIndex,
                                                  final byte splitIndex,
                                                  final byte bucketOrdinal,
                                                  final short skipCount,
                                                  final byte typeAsByte,
                                                  final @Nullable String matchPattern,
                                                  final int count,
                                                  final long beginScanSeq) {
        final ArrayList<String> keys = new ArrayList<>(Utils.nearestPowerOfTwo(count));

        var walGroupNumber = Wal.calcWalGroupNumber();
        var maxSplitNumber = metaKeyBucketSplitNumber.maxSplitNumber();

        // for perf, do not read too many, just return empty key list, redis client will do scan again and use last cursor
        final int onceScanMaxLoopCount = ConfForSlot.global.confBucket.onceScanMaxLoopCount;
        int scanLoopCount = 0;

        // the second is real scan loop count, if size == 0, not real scan, just return
        final int[] countArray = new int[]{count, 0};
        for (int j = walGroupIndex; j < walGroupNumber; j++) {
            final var inWalKeys = oneSlot.getWalByGroupIndex(j).inWalKeysFormScan(beginScanSeq);
            for (int i = 0; i < maxSplitNumber; i++) {
                if (j == walGroupIndex && i < splitIndex) {
                    continue;
                }

                final var isResumePosition = i == splitIndex && j == walGroupIndex;
                final var skipCountInThisWalGroupThisSplitIndex = isResumePosition ? skipCount : 0;
                final var bucketOrdinalInThisWalGroupThisSplitIndex = isResumePosition ? bucketOrdinal : 0;
                var scanCursor = readKeysToList(keys, j, (byte) i, skipCountInThisWalGroupThisSplitIndex,
                        bucketOrdinalInThisWalGroupThisSplitIndex,
                        typeAsByte, matchPattern, countArray, beginScanSeq, inWalKeys);
                if (countArray[1] > 0) {
                    scanLoopCount++;
                }

                // read all, return
                if (scanCursor != null && keys.size() == count) {
                    return new ScanCursorWithReturnKeys(scanCursor, keys);
                }

                if (scanLoopCount >= onceScanMaxLoopCount) {
                    ScanCursor scanCursorResult;
                    var isLastWalGroup = j == walGroupNumber - 1;
                    if (isLastWalGroup) {
                        scanCursorResult = new ScanCursor(slot, j, ScanCursor.ONE_WAL_SKIP_COUNT_ITERATE_END, (short) 0, (byte) (i + 1), (byte) 0);
                    } else {
                        scanCursorResult = new ScanCursor(slot, j + 1, ScanCursor.ONE_WAL_SKIP_COUNT_ITERATE_END, (short) 0, (byte) 0, (byte) 0);
                    }
                    return new ScanCursorWithReturnKeys(scanCursorResult, keys);
                }
            }
        }
        return scanNextSlotCursor(keys);
    }

    private @NotNull ScanCursorWithReturnKeys scanNextSlotCursor(ArrayList<String> keys) {
        var localPersist = LocalPersist.getInstance();
        var lastOneSlot = localPersist.lastOneSlot();
        var isLastSlot = lastOneSlot == null || slot == lastOneSlot.slot();
        if (isLastSlot) {
            return new ScanCursorWithReturnKeys(ScanCursor.END, keys);
        } else {
            var nextOneSlot = localPersist.nextOneSlot(slot);
            if (nextOneSlot == null) {
                return new ScanCursorWithReturnKeys(ScanCursor.END, keys);
            } else {
                var scanCursorResult = new ScanCursor(nextOneSlot.slot(), 0, (short) 0, ScanCursor.ONE_WAL_SKIP_COUNT_ITERATE_END, (byte) 0, (byte) 0);
                return new ScanCursorWithReturnKeys(scanCursorResult, keys);
            }
        }
    }

    /**
     * @param bucketIndex       the bucket index
     * @param splitIndex        the split index
     * @param splitNumber       the split number
     * @param isRefreshLRUCache whether to refresh the LRU cache
     * @return the KeyBucket object, or null if not found
     */
    @VisibleForTesting
    KeyBucket readKeyBucketForSingleKey(int bucketIndex, byte splitIndex, byte splitNumber, boolean isRefreshLRUCache) {
        return readKeyBucketForSingleKey(bucketIndex, splitIndex, splitNumber, isRefreshLRUCache, false);
    }

    private KeyBucket readKeyBucketForSingleKey(int bucketIndex, byte splitIndex, byte splitNumber,
                                                boolean isRefreshLRUCache, boolean isReadOnly) {
        var fdReadWrite = fdReadWriteArray[splitIndex];
        if (fdReadWrite == null) {
            return null;
        }

        var bytes = isReadOnly
                ? fdReadWrite.readOneBucketForReadOnly(bucketIndex, isRefreshLRUCache)
                : fdReadWrite.readOneBucket(bucketIndex, isRefreshLRUCache);
        if (!isBytesValidAsKeyBucket(bytes, 0)) {
            return null;
        }
        // Strict construction: the metadata was repaired by readBeforePutBatch at the
        // last write batch. A mismatch here means we're being hit by a fresh crash
        // window before any subsequent write - surface it as IllegalStateException
        // rather than silently retrying on a hot path.
        var r = new KeyBucket(slot, bucketIndex, splitIndex, splitNumber, bytes, snowFlake);
        r.cvExpiredOrDeletedCallBack = cvExpiredOrDeletedCallBack;
        return r;
    }

    /**
     * @param bucketIndex the bucket index
     * @param key         the key
     * @param keyHash     the hash of the key
     * @return the expiration time, or null if not found
     */
    Long getExpireAt(int bucketIndex, String key, long keyHash) {
        var r = getExpireAtAndSeqByKey(bucketIndex, key, keyHash);
        return r == null ? null : r.expireAt();
    }

    /**
     * @param bucketIndex the bucket index
     * @param key         the key
     * @param keyHash     the hash of the key
     * @return the ExpireAtAndSeq object containing the expiration time and sequence number, or null if not found
     */
    KeyBucket.ExpireAtAndSeq getExpireAtAndSeqByKey(int bucketIndex, String key, long keyHash) {
        var splitNumber = metaKeyBucketSplitNumber.get(bucketIndex);
        var splitIndex = KeyHash.splitIndex(keyHash, splitNumber, bucketIndex);

        var keyBucket = readKeyBucketForSingleKey(bucketIndex, splitIndex, splitNumber, true, true);
        if (keyBucket == null) {
            return null;
        }

        return keyBucket.getExpireAtAndSeqByKey(key, keyHash);
    }

    /**
     * @param bucketIndex the bucket index
     * @param key         the key
     * @param keyHash     the hash of the key
     * @return the ValueBytesWithExpireAtAndSeq object, or null if not found
     */
    KeyBucket.ValueBytesWithExpireAtAndSeq getValueXByKey(int bucketIndex, String key, long keyHash) {
        var splitNumber = metaKeyBucketSplitNumber.get(bucketIndex);
        var splitIndex = KeyHash.splitIndex(keyHash, splitNumber, bucketIndex);

        var keyBucket = readKeyBucketForSingleKey(bucketIndex, splitIndex, splitNumber, true, true);
        if (keyBucket == null) {
            return null;
        }

        return keyBucket.getValueXByKey(key, keyHash);
    }

    /**
     * @return the number of warmed-up file descriptors
     */
    int warmUp() {
        int n = 0;
        for (var fdReadWrite : fdReadWriteArray) {
            if (fdReadWrite == null) {
                continue;
            }
            n += fdReadWrite.warmUp();
        }
        return n;
    }

    /**
     * @param bucketIndex the bucket index
     * @param key         the key
     * @param keyHash     the hash of the key
     * @param expireAt    the expiration time
     * @param seq         the sequence number
     * @param valueBytes  the value bytes
     */
    @TestOnly
    void putValueByKey(int bucketIndex, String key, long keyHash, long expireAt, long seq, byte[] valueBytes) {
        var splitNumber = metaKeyBucketSplitNumber.get(bucketIndex);
        var splitIndex = KeyHash.splitIndex(keyHash, splitNumber, bucketIndex);

        var keyBucket = readKeyBucketForSingleKey(bucketIndex, splitIndex, splitNumber, false);
        if (keyBucket == null) {
            keyBucket = new KeyBucket(slot, bucketIndex, splitIndex, splitNumber, null, snowFlake);
        }

        keyBucket.put(key, keyHash, expireAt, seq, valueBytes);
        updateKeyBucketInner(bucketIndex, keyBucket, true);
    }

    /**
     * Reads all split buckets for the given bucket index.
     *
     * @param bucketIndex the bucket index
     * @return the list of KeyBucket objects
     */
    public ArrayList<KeyBucket> readKeyBuckets(int bucketIndex) {
        var splitNumber = metaKeyBucketSplitNumber.get(bucketIndex);
        ArrayList<KeyBucket> keyBuckets = new ArrayList<>(splitNumber);

        for (int splitIndex = 0; splitIndex < splitNumber; splitIndex++) {
            var fdReadWrite = fdReadWriteArray[splitIndex];
            if (fdReadWrite == null) {
                keyBuckets.add(null);
                continue;
            }

            var bytes = fdReadWrite.readOneBucket(bucketIndex, false);
            if (!isBytesValidAsKeyBucket(bytes, 0)) {
                keyBuckets.add(null);
            } else {
                // Tolerant read: fall back to the embedded split number on crash-window mismatch.
                var keyBucket = KeyBucket.readWithFallback(slot, bucketIndex, (byte) splitIndex, splitNumber, bytes, 0, snowFlake).keyBucket();
                keyBuckets.add(keyBucket);
            }
        }
        return keyBuckets;
    }

    /**
     * Reads all split buckets for the given bucket index and formats them for debugging.
     *
     * @param bucketIndex the bucket index
     * @return the string representation of the key buckets
     */
    @TestOnly
    public String readKeyBucketsToStringForDebug(int bucketIndex) {
        var keyBuckets = readKeyBuckets(bucketIndex);

        var sb = new StringBuilder();
        for (var one : keyBuckets) {
            sb.append(one).append("\n");
        }
        return sb.toString();
    }

    /**
     * @param bucketIndex       the bucket index
     * @param keyBucket         the KeyBucket object to update
     * @param isRefreshLRUCache whether to refresh the LRU cache
     */
    @TestOnly
    private void updateKeyBucketInner(int bucketIndex, @NotNull KeyBucket keyBucket, boolean isRefreshLRUCache) {
        var bytes = keyBucket.encode(true);
        var splitIndex = keyBucket.splitIndex;

        var fdReadWrite = fdReadWriteArray[splitIndex];
        if (fdReadWrite == null) {
            initFds(keyBucket.splitNumber);
            fdReadWrite = fdReadWriteArray[splitIndex];
        }

        fdReadWrite.writeOneBucket(bucketIndex, bytes);
    }

    /**
     * Reads the shared key-bucket bytes for one WAL group and split index.
     *
     * @param splitIndex       the split index
     * @param beginBucketIndex the starting bucket index
     * @return the shared bytes representing the batch of key buckets
     */
    public byte[] readBatchInOneWalGroup(byte splitIndex, int beginBucketIndex) {
        var fdReadWrite = fdReadWriteArray[splitIndex];
        if (fdReadWrite == null) {
            return null;
        }
        return fdReadWrite.readKeyBucketsSharedBytesInOneWalGroup(beginBucketIndex);
    }

    /**
     * @param walGroupIndex the WAL group index
     * @param inner         the KeyBucketsInOneWalGroup object containing the key buckets
     */
    private void doAfterPutAll(int walGroupIndex, @NotNull KeyBucketsInOneWalGroup inner) {
        updateKeyCountBatch(walGroupIndex, inner.beginBucketIndex, inner.keyCountForStatsTmp);

        var sharedBytesList = inner.encodeAfterPutBatch();
        writeSharedBytesList(sharedBytesList, inner.beginBucketIndex);

        updateMetaKeyBucketSplitNumberBatchIfChanged(inner.beginBucketIndex, inner.splitNumberTmp);

        if (oneSlot != null) {
            oneSlot.clearKvInTargetWalGroupIndexLRU(walGroupIndex);
        }
    }

    /**
     * Updates key buckets with persisted value metadata after chunk segments are written.
     *
     * @param walGroupIndex                the WAL group index
     * @param pvmList                      the list of PersistValueMeta objects
     * @param keyBucketsInOneWalGroupGiven the KeyBucketsInOneWalGroup object containing the key buckets, or null
     */
    public void updatePvmListBatchAfterWriteSegments(int walGroupIndex,
                                                     @NotNull ArrayList<PersistValueMeta> pvmList,
                                                     @Nullable KeyBucketsInOneWalGroup keyBucketsInOneWalGroupGiven) {
        var inner = keyBucketsInOneWalGroupGiven != null ? keyBucketsInOneWalGroupGiven :
                new KeyBucketsInOneWalGroup(slot, walGroupIndex, this);
        inner.putAllPvmList(pvmList);

        doAfterPutAll(walGroupIndex, inner);
    }

    /**
     * Replaces persisted value metadata in one WAL group during index rebuild while keeping short values.
     *
     * @param walGroupIndex the WAL group index
     * @param pvmList       the live PVM list rebuilt from chunk records
     */
    public void replacePvmListBatchInOneWalGroupForRebuild(int walGroupIndex,
                                                           @NotNull ArrayList<PersistValueMeta> pvmList) {
        var inner = new KeyBucketsInOneWalGroup(slot, walGroupIndex, this);
        inner.replaceAllPvmListPreserveShortValues(pvmList);

        doAfterPutAll(walGroupIndex, inner);
    }

    /**
     * Persists a batch of short values into the key buckets of one WAL group.
     *
     * @param walGroupIndex  the WAL group index
     * @param shortValueList the collection of short values
     */
    public void persistShortValueListBatchInOneWalGroup(int walGroupIndex,
                                                        @NotNull Collection<Wal.V> shortValueList) {
        var inner = new KeyBucketsInOneWalGroup(slot, walGroupIndex, this);

        inner.putAll(shortValueList);
        doAfterPutAll(walGroupIndex, inner);
    }

    /**
     * Writes shared key-bucket bytes for each non-null split index in a WAL group.
     *
     * @param sharedBytesListBySplitIndex the shared bytes list indexed by split index
     * @param beginBucketIndex            the starting bucket index
     */
    public void writeSharedBytesList(byte[][] sharedBytesListBySplitIndex, int beginBucketIndex) {
        for (int splitIndex = 0; splitIndex < sharedBytesListBySplitIndex.length; splitIndex++) {
            var sharedBytes = sharedBytesListBySplitIndex[splitIndex];
            if (sharedBytes == null) {
                continue;
            }

            if (fdReadWriteArray.length <= splitIndex) {
                var oldFdReadWriteArray = fdReadWriteArray;
                fdReadWriteArray = new KeyBucketFdReadWrite[splitIndex + 1];
                System.arraycopy(oldFdReadWriteArray, 0, fdReadWriteArray, 0, oldFdReadWriteArray.length);
            }

            var fdReadWrite = fdReadWriteArray[splitIndex];
            if (fdReadWrite == null) {
                initFds((byte) (splitIndex + 1));
                fdReadWrite = fdReadWriteArray[splitIndex];
            }

            fdReadWrite.writeSharedBytesForKeyBucketsInOneWalGroup(beginBucketIndex, sharedBytes);
        }
    }

    /**
     * @param bucketIndex the bucket index
     * @param key         the key
     * @param keyHash     the hash of the key
     * @return true if the key was successfully removed, false otherwise
     */
    @TestOnly
    boolean removeSingleKey(int bucketIndex, String key, long keyHash) {
        var splitNumber = metaKeyBucketSplitNumber.get(bucketIndex);
        var splitIndex = KeyHash.splitIndex(keyHash, splitNumber, bucketIndex);

        var keyBucket = readKeyBucketForSingleKey(bucketIndex, splitIndex, splitNumber, false);
        if (keyBucket == null) {
            return false;
        }

        var isDeleted = keyBucket.del(key, keyHash, true);
        if (isDeleted) {
            updateKeyBucketInner(bucketIndex, keyBucket, false);
        }

        return isDeleted;
    }

    /**
     * Encodes all unexpired short-string entries from a bucket into the given slice.
     *
     * @param bucketIndex the bucket index
     * @param slice       the Slice to which the encoded short strings will be written
     */
    public void encodeShortStringListToBuf(int bucketIndex, Slice slice) {
        final long currentTimeMillis = System.currentTimeMillis();

        var keyBuckets = readKeyBuckets(bucketIndex);
        for (var keyBucket : keyBuckets) {
            if (keyBucket == null) {
                continue;
            }

            keyBucket.iterate((keyHash, expireAt, seq, key, valueBytes) -> {
                if (expireAt == CompressedValue.NO_EXPIRE || expireAt > currentTimeMillis) {
                    if (PersistValueMeta.isPvm(valueBytes)) {
                        return;
                    }

                    var keyBytes = Wal.keyBytes(key);
                    int length = 8 + 8 + 8 + 4 + keyBytes.length + 4 + valueBytes.length;
                    slice.writeInt(length);
                    slice.writeLong(seq);
                    slice.writeLong(keyHash);
                    slice.writeLong(expireAt);
                    slice.writeInt(keyBytes.length);
                    slice.writeBytes(keyBytes);
                    slice.writeInt(valueBytes.length);
                    slice.writeBytes(valueBytes);
                }
            });
        }
    }

    /**
     * Decodes encoded short-string entries from the given slice and invokes the callback for each.
     *
     * @param slice    the Slice containing the encoded short strings
     * @param callBack the callback to handle each decoded short string
     */
    public static void decodeShortStringListFromBuf(Slice slice, KeyBucket.IterateCallBack callBack) {
        while (slice.readableBytes() > 0) {
            if (!slice.isReadable(4)) {
                throw new IllegalArgumentException("Repl slave handle error: short string payload length header incomplete");
            }

            var length = slice.readInt();
            if (length < 32) {
                throw new IllegalArgumentException("Repl slave handle error: short string payload length too small=" + length);
            }
            if (!slice.isReadable(length)) {
                throw new IllegalArgumentException("Repl slave handle error: short string payload truncated, need=" + length);
            }

            var readIndexBefore = slice.getReadIndex();

            var seq = slice.readLong();
            var keyHash = slice.readLong();
            var expireAt = slice.readLong();
            var keyLength = slice.readInt();
            if (keyLength < 0) {
                throw new IllegalArgumentException("Repl slave handle error: short string key length invalid=" + keyLength);
            }
            if (keyLength > length - 32 - 4) {
                throw new IllegalArgumentException("Repl slave handle error: short string key length exceeds record, key length=" + keyLength);
            }
            var keyBytes = new byte[keyLength];
            slice.readBytes(keyBytes);
            var valueLength = slice.readInt();
            if (valueLength < 0) {
                throw new IllegalArgumentException("Repl slave handle error: short string value length invalid=" + valueLength);
            }
            if (valueLength != length - 32 - keyLength) {
                throw new IllegalArgumentException("Repl slave handle error: short string value length exceeds record, value length=" + valueLength);
            }
            var valueBytes = new byte[valueLength];
            slice.readBytes(valueBytes);

            var consumedLength = slice.getReadIndex() - readIndexBefore;
            if (consumedLength != length) {
                throw new IllegalArgumentException("Repl slave handle error: short string payload length mismatch=" + length);
            }

            callBack.call(keyHash, expireAt, seq, Wal.keyString(keyBytes), valueBytes);
        }
    }

    @VisibleForTesting
    int intervalDeleteExpiredBigStringFilesLastBucketIndex = 0;

    /**
     * @return the count of deleted big string files
     */
    @VisibleForTesting
    int intervalDeleteExpiredBigStringFiles() {
        // pure memory, todo

        var bucketsPerSlot = ConfForSlot.global.confBucket.bucketsPerSlot;

        final int[] countArray = {0};
        final long currentTimeMillis = System.currentTimeMillis();

        var keyBuckets = readKeyBuckets(intervalDeleteExpiredBigStringFilesLastBucketIndex);
        for (var keyBucket : keyBuckets) {
            if (keyBucket == null) {
                continue;
            }

            keyBucket.iterate((keyHash, expireAt, seq, key, valueBytes) -> {
                if (expireAt != CompressedValue.NO_EXPIRE && expireAt < currentTimeMillis) {
                    if (PersistValueMeta.isPvm(valueBytes)) {
                        return;
                    }
                    var cv = CompressedValue.decode(valueBytes, Wal.keyBytes(key), keyHash);
                    if (cv.isBigString()) {
                        KeyLoader.this.cvExpiredOrDeletedCallBack.handle(key, cv);
                        countArray[0]++;
                    }
                }
            });
        }

        if (countArray[0] > 0 && intervalDeleteExpiredBigStringFilesLastBucketIndex % 16384 == 0) {
            log.info("Key buckets interval delete expired big string files, bucket index={}, slot={}, refer big string files count={}",
                    intervalDeleteExpiredBigStringFilesLastBucketIndex, slot, countArray[0]);
        }

        intervalDeleteExpiredBigStringFilesLastBucketIndex++;
        if (intervalDeleteExpiredBigStringFilesLastBucketIndex >= bucketsPerSlot) {
            intervalDeleteExpiredBigStringFilesLastBucketIndex = 0;
        }

        return countArray[0];
    }

    @Override
    public String name() {
        return "check and delete expired big string files";
    }

    @Override
    public void run() {
        intervalDeleteExpiredBigStringFiles();
    }

    @Override
    public int executeOnceAfterLoopCount() {
        // execute once every 10ms
        return 1;
    }

    /**
     * Clears all key-bucket metadata, key-count stats, and truncates the backing files,
     * effectively resetting the key loader to an empty state.
     */
    public void flush() {
        metaKeyBucketSplitNumber.clear();
        statKeyCountInBuckets.clear();

        for (int splitIndex = 0; splitIndex < MAX_SPLIT_NUMBER; splitIndex++) {
            if (fdReadWriteArray.length <= splitIndex) {
                continue;
            }
            var fdReadWrite = fdReadWriteArray[splitIndex];
            if (fdReadWrite == null) {
                continue;
            }
            fdReadWrite.truncate();
        }
    }

    /**
     * @return the map of metric names to their double values
     */
    @Override
    public Map<String, Double> collect() {
        var map = new HashMap<String, Double>();

        map.put("key_loader_bucket_count", (double) bucketsPerSlot);
        map.put("persist_key_count", (double) getKeyCount());

        var diskUsage = 0L;
        if (fdReadWriteArray != null) {
            for (var fdReadWrite : fdReadWriteArray) {
                if (fdReadWrite != null) {
                    diskUsage += fdReadWrite.writeIndex;
                    map.putAll(fdReadWrite.collect());
                }
            }
        }

        diskUsage += metaKeyBucketSplitNumber.allCapacity;
        diskUsage += statKeyCountInBuckets.allCapacity;
        map.put("key_loader_disk_usage", (double) diskUsage);

        return map;
    }
}
