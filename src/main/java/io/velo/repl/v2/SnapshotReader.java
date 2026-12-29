package io.velo.repl.v2;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Objects;

import org.jetbrains.annotations.NotNull;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.velo.CompressedValue;
import io.velo.Dict;
import io.velo.DictMap;
import io.velo.persist.KeyLoader;
import io.velo.persist.OneSlot;
import io.velo.persist.Wal;
import io.velo.repl.v2.SnapshotItem.BigChunkItem;
import io.velo.repl.v2.SnapshotItem.DictItem;
import io.velo.repl.v2.SnapshotItem.KvEntryItem;
import io.velo.repl.v2.SnapshotItem.SnapshotBatch;

/**
 * Single-phase logical snapshot cursor over a {@link OneSlot}.
 *
 * <p>Advances deterministically through three stages:
 * <ol>
 *   <li>{@code DICTS}: Zstd dictionaries from {@link DictMap}, ordered superseded-first and active-last
 *       (ascending by {@code seq} within each group) while preserving {@code keyPrefixOrSuffix}.</li>
 *   <li>{@code WAL_GROUPS}: Atomic per-WAL-group units across {@code 0..walGroupNumber-1}. Each unit
 *       captures the group's buffered WAL entries first, scans the group's {@code KeyBucket}s, and
 *       enqueues bucket items before the captured WAL items so concurrent {@code doPersist} flushes
 *       between {@code nextBatch} calls can never lose WAL entries or emit WAL before buckets.</li>
 *   <li>{@code DONE}: Terminal state returning empty done batches.</li>
 * </ol>
 *
 * <p>Owned by a single slot worker thread; not thread-safe for concurrent calls.
 */
public class SnapshotReader {
    private static final Logger log = LoggerFactory.getLogger(SnapshotReader.class);

    private enum Stage {
        DICTS,
        WAL_GROUPS,
        DONE
    }

    private record DictEntry(String keyPrefixOrSuffix, Dict dict, boolean isActive) {
    }

    private final OneSlot oneSlot;
    private final DictMap dictMap;
    private final int bigStringChunkSize;
    private final int bucketsPerSlot;
    private final int walGroupNumber;
    private final int oneChargeBucketNumber;

    private Stage stage = Stage.DICTS;
    private int nextWalGroupIndex = 0;
    private final ArrayDeque<SnapshotItem> pendingItems = new ArrayDeque<>();

    /**
     * Creates a new snapshot reader using {@link DictMap#getInstance()} and
     * {@link BigStringStaging#DEFAULT_CHUNK_SIZE}.
     *
     * @param oneSlot the source slot to snapshot
     */
    public SnapshotReader(@NotNull OneSlot oneSlot) {
        this(oneSlot, DictMap.getInstance(), BigStringStaging.DEFAULT_CHUNK_SIZE);
    }

    /**
     * Creates a new snapshot reader with a custom big-string transfer chunk size.
     *
     * @param oneSlot            the source slot to snapshot
     * @param bigStringChunkSize maximum payload size per {@link BigChunkItem} in bytes
     */
    public SnapshotReader(@NotNull OneSlot oneSlot, int bigStringChunkSize) {
        this(oneSlot, DictMap.getInstance(), bigStringChunkSize);
    }

    /**
     * Creates a new snapshot reader with an explicit {@link DictMap} and chunk size.
     *
     * @param oneSlot            the source slot to snapshot
     * @param dictMap            the dictionary map to snapshot in Stage 0
     * @param bigStringChunkSize maximum payload size per {@link BigChunkItem} in bytes
     */
    public SnapshotReader(@NotNull OneSlot oneSlot, @NotNull DictMap dictMap, int bigStringChunkSize) {
        this.oneSlot = Objects.requireNonNull(oneSlot, "oneSlot must not be null");
        this.dictMap = Objects.requireNonNull(dictMap, "dictMap must not be null");
        if (bigStringChunkSize <= 0) {
            throw new IllegalArgumentException("bigStringChunkSize must be > 0, got " + bigStringChunkSize);
        }
        this.bigStringChunkSize = bigStringChunkSize;
        this.bucketsPerSlot = oneSlot.getBucketsPerSlot();
        this.walGroupNumber = oneSlot.getWalGroupNumber();
        this.oneChargeBucketNumber = Math.max(1, bucketsPerSlot / Math.max(1, walGroupNumber));
    }

    /**
     * Reads the next paginated batch of snapshot items bounded by {@code maxBytes}.
     *
     * <p>Never returns an empty non-done batch. If the next single item exceeds {@code maxBytes}
     * and the batch is currently empty, that single item is still emitted so progress never stalls.
     * Calling this method after {@code done == true} returns an empty done batch.
     *
     * @param maxBytes soft byte budget for the encoded batch (must be {@code > 0})
     * @return the next {@link SnapshotBatch}
     * @throws IllegalArgumentException if {@code maxBytes <= 0}
     */
    public SnapshotBatch nextBatch(int maxBytes) {
        if (maxBytes <= 0) {
            throw new IllegalArgumentException("maxBytes must be > 0, got " + maxBytes);
        }

        if (stage == Stage.DONE && pendingItems.isEmpty()) {
            return new SnapshotBatch(true, List.of());
        }

        var batchItems = new ArrayList<SnapshotItem>();
        long currentBytes = SnapshotBatch.BATCH_HEADER_SIZE;

        while (true) {
            while (pendingItems.isEmpty() && stage != Stage.DONE) {
                produceNextUnit();
            }

            if (pendingItems.isEmpty()) {
                return new SnapshotBatch(true, List.copyOf(batchItems));
            }

            var next = pendingItems.peekFirst();
            int itemSize = SnapshotBatch.estimateEncodedSize(next);
            if (!batchItems.isEmpty() && currentBytes + itemSize > maxBytes) {
                return new SnapshotBatch(false, List.copyOf(batchItems));
            }

            batchItems.add(pendingItems.pollFirst());
            currentBytes += itemSize;
        }
    }

    private void produceNextUnit() {
        switch (stage) {
            case DICTS -> {
                enqueueDicts();
                stage = Stage.WAL_GROUPS;
            }
            case WAL_GROUPS -> produceNextWalGroup();
            case DONE -> {
                // terminal stage
            }
        }
    }

    private void enqueueDicts() {
        var cacheDict = dictMap.getCacheDictCopy();
        var cacheDictBySeq = dictMap.getCacheDictBySeqCopy();
        if (cacheDictBySeq.isEmpty()) {
            return;
        }

        var cacheKeyByDict = HashMap.<Dict, String>newHashMap(cacheDict.size());
        for (var entry : cacheDict.entrySet()) {
            cacheKeyByDict.put(entry.getValue(), entry.getKey());
        }

        var dictEntries = new ArrayList<DictEntry>(cacheDictBySeq.size());
        for (var entry : cacheDictBySeq.entrySet()) {
            var dict = entry.getValue();
            if (dict == null || dict.getSeq() == Dict.SELF_ZSTD_DICT_SEQ || dict.getDictBytes() == null) {
                continue;
            }
            var keyPrefixOrSuffix = dict.getKeyPrefixOrSuffix();
            if (keyPrefixOrSuffix == null) {
                keyPrefixOrSuffix = cacheKeyByDict.get(dict);
            }
            if (keyPrefixOrSuffix == null) {
                continue;
            }
            boolean isActive = dict.equals(cacheDict.get(keyPrefixOrSuffix));
            dictEntries.add(new DictEntry(keyPrefixOrSuffix, dict, isActive));
        }

        // Superseded dicts first, active dict last (ascending by seq within each group)
        dictEntries.sort(Comparator.comparing(DictEntry::isActive)
                .thenComparingInt(e -> e.dict().getSeq()));

        for (var dictEntry : dictEntries) {
            var dict = dictEntry.dict();
            pendingItems.addLast(new DictItem(dictEntry.keyPrefixOrSuffix(), dict.getSeq(), dict.getDictBytes()));
        }
    }

    private void produceNextWalGroup() {
        if (nextWalGroupIndex >= walGroupNumber) {
            stage = Stage.DONE;
            return;
        }

        int walGroupIndex = nextWalGroupIndex++;
        // Capture WAL before scanning buckets on this single-threaded slot worker, then emit bucket
        // items first and WAL items second so WAL updates/tombstones always override bucket entries
        // and no mid-snapshot doPersist can move WAL entries into already-scanned buckets.
        var wal = oneSlot.getWalByGroupIndex(walGroupIndex);
        var walEntries = wal != null ? wal.snapshotEntries() : List.<Wal.V>of();

        int startBucket = walGroupIndex * oneChargeBucketNumber;
        int endBucket = (walGroupIndex == walGroupNumber - 1)
                ? bucketsPerSlot
                : Math.min(bucketsPerSlot, startBucket + oneChargeBucketNumber);
        long nowMs = System.currentTimeMillis();

        var keyLoader = oneSlot.getKeyLoader();
        if (keyLoader != null) {
            for (int bucketIndex = startBucket; bucketIndex < endBucket; bucketIndex++) {
                scanBucket(keyLoader, bucketIndex, nowMs);
            }
        }

        enqueueWalEntries(walEntries, nowMs);

        if (nextWalGroupIndex >= walGroupNumber) {
            stage = Stage.DONE;
        }
    }

    private void scanBucket(KeyLoader keyLoader, int bucketIndex, long nowMs) {
        var keyBuckets = keyLoader.readKeyBuckets(bucketIndex);
        for (var keyBucket : keyBuckets) {
            if (keyBucket == null) {
                continue;
            }
            keyBucket.iterate((keyHash, expireAt, seq, key, valueBytes) -> {
                if (expireAt != CompressedValue.NO_EXPIRE && expireAt <= nowMs) {
                    return;
                }

                var cv = oneSlot.readCompressedValueFromBucketValue(key, keyHash, valueBytes);
                if (cv == null) {
                    return;
                }
                if (cv.getExpireAt() != CompressedValue.NO_EXPIRE && cv.getExpireAt() <= nowMs) {
                    return;
                }

                enqueueLiveCv(bucketIndex, keyHash, key, cv);
            });
        }
    }

    private void enqueueWalEntries(List<Wal.V> entries, long nowMs) {
        for (var v : entries) {
            // Check delete tombstones BEFORE expiry because tombstones carry EXPIRE_NOW (-1)
            if (v.isRemove()) {
                pendingItems.addLast(new KvEntryItem(
                        v.seq(), v.bucketIndex(), v.keyHash(), v.expireAt(),
                        v.spType(), v.key(), v.cvEncoded()));
                continue;
            }

            if (v.expireAt() != CompressedValue.NO_EXPIRE && v.expireAt() <= nowMs) {
                emitTombstoneIfShadowingBucket(v.seq(), v.bucketIndex(), v.keyHash(), v.key());
                continue;
            }

            var cv = CompressedValue.decode(v.cvEncoded(), v.keyBytes(), v.keyHash());
            if (cv.getExpireAt() != CompressedValue.NO_EXPIRE && cv.getExpireAt() <= nowMs) {
                emitTombstoneIfShadowingBucket(v.seq(), v.bucketIndex(), v.keyHash(), v.key());
                continue;
            }

            enqueueLiveCv(v.bucketIndex(), v.keyHash(), v.key(), cv);
        }
    }

    private void emitTombstoneIfShadowingBucket(long seq, int bucketIndex, long keyHash, String key) {
        if (oneSlot.hasKeyInKeyBuckets(bucketIndex, key, keyHash)) {
            pendingItems.addLast(new KvEntryItem(
                    seq, bucketIndex, keyHash, CompressedValue.EXPIRE_NOW,
                    CompressedValue.NULL_DICT_SEQ, key,
                    new byte[]{CompressedValue.SP_FLAG_DELETE_TMP}));
        }
    }

    private void enqueueLiveCv(int bucketIndex, long keyHash, String key, CompressedValue cv) {
        if (cv.isBigString()) {
            var bigStringFiles = oneSlot.getBigStringFiles();
            if (bigStringFiles == null) {
                log.warn("Skip big string during snapshot: BigStringFiles unavailable, slot={}, key={}",
                        oneSlot.slot(), key);
                return;
            }
            long uuid = cv.getBigStringMetaUuid();
            var payload = bigStringFiles.getBigStringBytes(uuid, bucketIndex, keyHash, false);
            if (payload == null) {
                log.warn("Skip stale big string during snapshot: file missing, slot={}, key={}, uuid={}, bucketIndex={}",
                        oneSlot.slot(), key, uuid, bucketIndex);
                return;
            }

            if (payload.length == 0) {
                pendingItems.addLast(new BigChunkItem(uuid, bucketIndex, keyHash, 0, 0, new byte[0]));
            } else {
                for (int offset = 0; offset < payload.length; offset += bigStringChunkSize) {
                    int len = Math.min(bigStringChunkSize, payload.length - offset);
                    var chunkBytes = Arrays.copyOfRange(payload, offset, offset + len);
                    pendingItems.addLast(new BigChunkItem(uuid, bucketIndex, keyHash, payload.length, offset, chunkBytes));
                }
            }
        }

        byte[] cvEncoded;
        if (cv.isShortString() && !cv.isCompressed()) {
            if (cv.isTypeNumber()) {
                cvEncoded = cv.encodeAsNumber();
            } else if (cv.isBigString()) {
                cvEncoded = cv.encode();
            } else {
                cvEncoded = cv.encodeAsShortString();
            }
        } else {
            cvEncoded = cv.encode();
        }

        pendingItems.addLast(new KvEntryItem(
                cv.getSeq(), bucketIndex, keyHash, cv.getExpireAt(),
                cv.getDictSeqOrSpType(), key, cvEncoded));
    }
}
