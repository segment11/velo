package io.velo.repl.v2

import java.io.File
import java.io.IOException
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets
import java.nio.file.Path

import io.activej.config.Config
import spock.lang.Specification
import spock.lang.TempDir

import io.velo.CompressedValue
import io.velo.ConfForSlot
import io.velo.Dict
import io.velo.DictMap
import io.velo.KeyHash
import io.velo.ShardOwner
import io.velo.SnowFlake
import io.velo.persist.OneSlot
import io.velo.persist.ReadonlyException
import io.velo.persist.Wal

class SnapshotRoundTripTest extends Specification {
    static final short SLOT = 0
    static final short SLOT_NUMBER = 1

    @TempDir
    Path tempDir

    private OneSlot createIsolatedSlot(String name) {
        def persistDir = tempDir.resolve(name).toFile()
        persistDir.mkdirs()
        def oneSlot = new OneSlot(SLOT, SLOT_NUMBER, new SnowFlake(1, 1), persistDir, Config.create())
        oneSlot.initFds()
        oneSlot.setOwner(ShardOwner.forTestThreadId(0, Thread.currentThread().threadId()))
        return oneSlot
    }

    private static CompressedValue makeStringCv(String key, long seq, byte[] data,
                                                long expireAt = CompressedValue.NO_EXPIRE,
                                                int dictSeqOrSpType = CompressedValue.NULL_DICT_SEQ) {
        def cv = new CompressedValue()
        cv.setSeq(seq)
        cv.setKeyHash(KeyHash.hash(Wal.keyBytes(key)))
        cv.setExpireAt(expireAt)
        cv.setDictSeqOrSpType(dictSeqOrSpType)
        cv.setCompressedData(data)
        return cv
    }

    private static CompressedValue makeIntCv(String key, long seq, int value) {
        def cv = new CompressedValue()
        cv.setSeq(seq)
        cv.setKeyHash(KeyHash.hash(Wal.keyBytes(key)))
        cv.setExpireAt(CompressedValue.NO_EXPIRE)
        cv.setDictSeqOrSpType(CompressedValue.SP_TYPE_NUM_INT)
        cv.setCompressedData(ByteBuffer.allocate(4).putInt(value).array())
        return cv
    }

    private static CompressedValue readCvFromSlot(OneSlot slot, String key) {
        def keyBytes = Wal.keyBytes(key)
        def keyHash = KeyHash.hash(keyBytes)
        def bucketIndex = KeyHash.bucketIndex(keyHash)
        def res = slot.get(key, bucketIndex, keyHash)
        if (res == null) {
            return null
        }
        if (res.cv() != null) {
            return res.cv()
        }
        return CompressedValue.decode(res.buf(), keyBytes, keyHash)
    }

    private static void persistWalGroup(OneSlot slot, int walGroupIndex, boolean isShortValue) {
        def dummyV = new Wal.V(1L, 0, 1L, CompressedValue.NO_EXPIRE,
                CompressedValue.NULL_DICT_SEQ, 'dummy', new byte[1], false)
        slot.doPersist(walGroupIndex, 'dummy', new Wal.PutResult(true, isShortValue, dummyV, null, 0))
    }

    private static byte[] patternBytes(int length, int seed = 37) {
        def bytes = new byte[length]
        for (int i = 0; i < length; i++) {
            bytes[i] = (byte) ((i * seed + 13) & 0xff)
        }
        return bytes
    }

    private static void resetDictMapToDir(DictMap dictMap, File dir) {
        if (dictMap.getFos() != null) {
            dictMap.clearAll()
            dictMap.cleanUp()
        }
        dir.mkdirs()
        dictMap.initDictMap(dir)
    }

    def 'test SnapshotItem and SnapshotBatch codec round-trip and validation'() {
        given:
        def dictItem = new SnapshotItem.DictItem('用户:café:😀:', 12345, 'dict-bytes-payload'.getBytes(StandardCharsets.UTF_8))
        def bigChunkItem = new SnapshotItem.BigChunkItem(9001L, 7, 123456789L, 600 * 1024, 256 * 1024, patternBytes(1024))
        def zeroBigChunkItem = new SnapshotItem.BigChunkItem(9002L, 8, 987654321L, 0, 0, new byte[0])
        def kvItem = new SnapshotItem.KvEntryItem(55L, 3, 44444L, CompressedValue.NO_EXPIRE,
                CompressedValue.SP_TYPE_SHORT_STRING, 'k:alpha', 'cv-bytes'.getBytes(StandardCharsets.UTF_8))
        def tombstoneItem = new SnapshotItem.KvEntryItem(56L, 3, 44444L, CompressedValue.EXPIRE_NOW,
                CompressedValue.NULL_DICT_SEQ, 'k:alpha', [CompressedValue.SP_FLAG_DELETE_TMP] as byte[])

        def items = [dictItem, bigChunkItem, zeroBigChunkItem, kvItem, tombstoneItem] as List<SnapshotItem>
        def batch = new SnapshotItem.SnapshotBatch(false, items)

        when: 'encoding and decoding batch with all 3 item types'
        def encoded = batch.encode()
        def decoded = SnapshotItem.SnapshotBatch.decode(encoded)
        int expectedSize = SnapshotItem.SnapshotBatch.BATCH_HEADER_SIZE +
                items.collect { SnapshotItem.SnapshotBatch.estimateEncodedSize(it) }.sum() as int

        then:
        encoded.length == expectedSize
        !decoded.done()
        decoded.items().size() == 5

        and: 'DictItem matches exactly'
        def d0 = decoded.items()[0] as SnapshotItem.DictItem
        d0.keyPrefixOrSuffix() == '用户:café:😀:'
        d0.seq() == 12345
        d0.dictBytes() == 'dict-bytes-payload'.getBytes(StandardCharsets.UTF_8)

        and: 'BigChunkItem matches exactly'
        def d1 = decoded.items()[1] as SnapshotItem.BigChunkItem
        d1.uuid() == 9001L
        d1.bucketIndex() == 7
        d1.keyHash() == 123456789L
        d1.totalLen() == 600 * 1024
        d1.offset() == 256 * 1024
        d1.bytes() == patternBytes(1024)

        and: 'zero-length BigChunkItem matches'
        def d2 = decoded.items()[2] as SnapshotItem.BigChunkItem
        d2.totalLen() == 0
        d2.offset() == 0
        d2.bytes().length == 0

        and: 'KvEntryItems match'
        def d3 = decoded.items()[3] as SnapshotItem.KvEntryItem
        d3.seq() == 55L
        d3.bucketIndex() == 3
        d3.keyHash() == 44444L
        d3.expireAt() == CompressedValue.NO_EXPIRE
        d3.spType() == CompressedValue.SP_TYPE_SHORT_STRING
        d3.key() == 'k:alpha'
        d3.cvEncoded() == 'cv-bytes'.getBytes(StandardCharsets.UTF_8)

        def d4 = decoded.items()[4] as SnapshotItem.KvEntryItem
        d4.seq() == 56L
        d4.expireAt() == CompressedValue.EXPIRE_NOW
        CompressedValue.isDeleted(d4.cvEncoded())

        when: 'encoding empty done batch'
        def emptyDone = new SnapshotItem.SnapshotBatch(true, List.of())
        def decodedEmpty = SnapshotItem.SnapshotBatch.decode(emptyDone.encode())

        then:
        decodedEmpty.done()
        decodedEmpty.items().isEmpty()

        when: 'decoding null or too-short buffer'
        SnapshotItem.SnapshotBatch.decode(null)
        then:
        thrown(IllegalArgumentException)

        when:
        SnapshotItem.SnapshotBatch.decode(new byte[4])
        then:
        thrown(IllegalArgumentException)

        when: 'invalid done flag byte'
        def badDone = emptyDone.encode()
        badDone[0] = (byte) 2
        SnapshotItem.SnapshotBatch.decode(badDone)
        then:
        thrown(IllegalArgumentException)

        when: 'negative item count'
        def negCount = ByteBuffer.allocate(5).put((byte) 1).putInt(-1).array()
        SnapshotItem.SnapshotBatch.decode(negCount)
        then:
        thrown(IllegalArgumentException)

        when: 'unknown wire tag'
        def badTag = ByteBuffer.allocate(6).put((byte) 0).putInt(1).put((byte) 99).array()
        SnapshotItem.SnapshotBatch.decode(badTag)
        then:
        thrown(IllegalArgumentException)

        when: 'truncated at every prefix of valid encoded batch'
        def truncErrors = 0
        for (int len = 5; len < encoded.length; len++) {
            try {
                SnapshotItem.SnapshotBatch.decode(Arrays.copyOf(encoded, len))
            } catch (IllegalArgumentException ignored) {
                truncErrors++
            }
        }
        then:
        truncErrors == encoded.length - 5

        when: 'trailing garbage bytes appended after valid batch'
        def withTrailing = new byte[encoded.length + 1]
        System.arraycopy(encoded, 0, withTrailing, 0, encoded.length)
        SnapshotItem.SnapshotBatch.decode(withTrailing)
        then:
        thrown(IllegalArgumentException)

        when: 'negative length fields inside items'
        def negDictPrefix = ByteBuffer.allocate(10).put((byte) 0).putInt(1).put((byte) 1).putInt(-1).array()
        SnapshotItem.SnapshotBatch.decode(negDictPrefix)
        then:
        thrown(IllegalArgumentException)

        when:
        def negBigTotal = ByteBuffer.allocate(38).put((byte) 0).putInt(1).put((byte) 2)
                .putLong(1L).putInt(0).putLong(1L).putInt(-5).putInt(0).putInt(0).array()
        SnapshotItem.SnapshotBatch.decode(negBigTotal)
        then:
        thrown(IllegalArgumentException)

        when:
        def negBigOffset = ByteBuffer.allocate(38).put((byte) 0).putInt(1).put((byte) 2)
                .putLong(1L).putInt(0).putLong(1L).putInt(10).putInt(-1).putInt(0).array()
        SnapshotItem.SnapshotBatch.decode(negBigOffset)
        then:
        thrown(IllegalArgumentException)

        when:
        def negBigBytesLen = ByteBuffer.allocate(38).put((byte) 0).putInt(1).put((byte) 2)
                .putLong(1L).putInt(0).putLong(1L).putInt(10).putInt(0).putInt(-1).array()
        SnapshotItem.SnapshotBatch.decode(negBigBytesLen)
        then:
        thrown(IllegalArgumentException)

        when:
        def negKvKeyLen = ByteBuffer.allocate(46).put((byte) 0).putInt(1).put((byte) 3)
                .putLong(1L).putInt(0).putLong(1L).putLong(0L).putInt(0).putInt(-1).putInt(0).array()
        SnapshotItem.SnapshotBatch.decode(negKvKeyLen)
        then:
        thrown(IllegalArgumentException)
    }

    def 'test full snapshot round-trip across dicts buckets wal big strings tombstones and idempotency'() {
        given:
        def dictMap = DictMap.getInstance()
        resetDictMapToDir(dictMap, tempDir.resolve('source-dict').toFile())

        def sourceSlot = createIsolatedSlot('source-persist')
        def targetSlot = createIsolatedSlot('target-persist')
        // Replica slots are readonly during snapshot apply
        targetSlot.setReadonly(true)
        def targetStaging = new BigStringStaging(targetSlot.getBigStringFiles())

        and: '1. Two dicts for the same keyPrefixOrSuffix (superseded seq 100 + active seq 200) plus another prefix'
        def dictSuperseded = new Dict('superseded-dict-content'.getBytes(StandardCharsets.UTF_8))
        dictSuperseded.setSeq(100)
        def dictActive = new Dict('active-dict-content'.getBytes(StandardCharsets.UTF_8))
        dictActive.setSeq(200)
        def dictOther = new Dict('other-dict-content'.getBytes(StandardCharsets.UTF_8))
        dictOther.setSeq(150)
        dictMap.putDict('user:', dictSuperseded)
        dictMap.putDict('user:', dictActive)
        dictMap.putDict('order:', dictOther)

        and: '2. Persisted bucket entries: short string, number, chunked/compressed value, expired key, deleted key, overwritten key, stale big string'
        def shortPersistedKey = 'short:persisted'
        def emptyPersistedKey = 'empty:persisted'
        def numPersistedKey = 'num:persisted'
        def chunkPersistedKey = 'chunk:persisted'
        def ttlPersistedKey = 'ttl:persisted'
        def expiredPersistedKey = 'expired:persisted'
        def zombieKey = 'zombie:key'
        def deletedKey = 'deleted:key'
        def overwrittenKey = 'overwritten:key'
        def staleBigKey = 'big:stale'
        def persistedBigKey = 'big:persisted'
        def zeroBigKey = 'big:zero'

        def chunkRawBytes = ('chunk-compressed-payload-' * 32).getBytes(StandardCharsets.UTF_8)
        def compressedRes = CompressedValue.compress(chunkRawBytes, Dict.SELF_ZSTD_DICT)
        assert compressedRes.isCompressed()

        def persistedBigPayload = patternBytes(12 * 1024, 19)
        def staleBigPayload = patternBytes(10 * 1024, 23)
        def futureExpireAt = System.currentTimeMillis() + 60_000L

        def touchedWalGroups = new HashSet<Integer>()
        def putOnSource = { String key, CompressedValue cv ->
            def bucketIndex = KeyHash.bucketIndex(cv.getKeyHash())
            sourceSlot.put(key, bucketIndex, cv)
            touchedWalGroups.add(Wal.calcWalGroupIndex(bucketIndex))
        }

        putOnSource(shortPersistedKey, makeStringCv(shortPersistedKey, 10L, 'hello'.getBytes(StandardCharsets.UTF_8)))
        putOnSource(emptyPersistedKey, makeStringCv(emptyPersistedKey, 19L, new byte[0]))
        putOnSource(numPersistedKey, makeIntCv(numPersistedKey, 11L, 424242))
        putOnSource(chunkPersistedKey, makeStringCv(chunkPersistedKey, 12L, compressedRes.data(),
                CompressedValue.NO_EXPIRE, Dict.SELF_ZSTD_DICT_SEQ))
        putOnSource(ttlPersistedKey, makeStringCv(ttlPersistedKey, 18L, 'alive-ttl'.getBytes(StandardCharsets.UTF_8),
                futureExpireAt))
        // Persist while still alive so it actually lands in KeyBucket, then let it expire before snapshot
        putOnSource(expiredPersistedKey, makeStringCv(expiredPersistedKey, 13L, 'gone'.getBytes(StandardCharsets.UTF_8),
                System.currentTimeMillis() + 150L))
        // Live persisted key that will later be shadowed by an expired WAL entry
        putOnSource(zombieKey, makeStringCv(zombieKey, 14L, 'live-in-bucket'.getBytes(StandardCharsets.UTF_8)))
        putOnSource(deletedKey, makeStringCv(deletedKey, 14L, 'to-be-deleted'.getBytes(StandardCharsets.UTF_8)))
        putOnSource(overwrittenKey, makeStringCv(overwrittenKey, 15L, 'old-value'.getBytes(StandardCharsets.UTF_8)))
        putOnSource(staleBigKey, makeStringCv(staleBigKey, 16L, staleBigPayload))
        putOnSource(persistedBigKey, makeStringCv(persistedBigKey, 17L, persistedBigPayload))

        // 0-byte big string entry in source
        def zeroBigKeyHash = KeyHash.hash(Wal.keyBytes(zeroBigKey))
        def zeroBigBucket = KeyHash.bucketIndex(zeroBigKeyHash)
        long zeroBigUuid = 88888L
        assert sourceSlot.getBigStringFiles().writeBigStringBytes(zeroBigUuid, zeroBigBucket, zeroBigKeyHash, new byte[0])
        def zeroBigCv = new CompressedValue()
        zeroBigCv.setSeq(19L)
        zeroBigCv.setKeyHash(zeroBigKeyHash)
        zeroBigCv.setExpireAt(CompressedValue.NO_EXPIRE)
        zeroBigCv.setDictSeqOrSpType(CompressedValue.SP_TYPE_BIG_STRING)
        zeroBigCv.setCompressedDataAsBigString(zeroBigUuid, CompressedValue.NULL_DICT_SEQ)
        putOnSource(zeroBigKey, zeroBigCv)

        // Flush all touched WAL groups into KeyLoader buckets + Chunk segments
        for (int wg : touchedWalGroups) {
            persistWalGroup(sourceSlot, wg, true)
            persistWalGroup(sourceSlot, wg, false)
        }

        // Overwrite zombieKey in WAL with a short TTL before sleeping so it expires in WAL while still live in bucket
        putOnSource(zombieKey, makeStringCv(zombieKey, 27L, 'shadowed-expired'.getBytes(StandardCharsets.UTF_8),
                System.currentTimeMillis() + 100L))
        Thread.sleep(220L)

        // Manually delete stale big string backing file from source disk to simulate deleted/overwritten file
        def staleCv = readCvFromSlot(sourceSlot, staleBigKey)
        assert staleCv != null && staleCv.isBigString()
        def staleBucketIndex = KeyHash.bucketIndex(staleCv.getKeyHash())
        assert sourceSlot.getBigStringFiles().deleteBigStringFileIfExist(
                staleCv.getBigStringMetaUuid(), staleBucketIndex, staleCv.getKeyHash())

        and: '3. Unpersisted WAL entries: live short, live long, expired WAL key, tombstone overriding deletedKey, overwrite, and 600KB big string'
        def shortWalKey = 'short:wal'
        def emptyWalKey = 'empty:wal'
        def longWalKey = 'long:wal'
        def expiredWalKey = 'expired:wal'
        def bigWalKey = 'big:wal:600k'
        def longWalBytes = ('wal-long-value-' * 20).getBytes(StandardCharsets.UTF_8)
        def big600kPayload = patternBytes(600 * 1024, 41)

        putOnSource(shortWalKey, makeStringCv(shortWalKey, 20L, 'wal-short'.getBytes(StandardCharsets.UTF_8), futureExpireAt))
        putOnSource(emptyWalKey, makeStringCv(emptyWalKey, 28L, new byte[0]))
        putOnSource(longWalKey, makeStringCv(longWalKey, 21L, longWalBytes))
        putOnSource(expiredWalKey, makeStringCv(expiredWalKey, 22L, 'wal-expired'.getBytes(StandardCharsets.UTF_8),
                System.currentTimeMillis() - 10_000L))
        putOnSource(overwrittenKey, makeStringCv(overwrittenKey, 25L, 'new-value-in-wal'.getBytes(StandardCharsets.UTF_8)))
        putOnSource(bigWalKey, makeStringCv(bigWalKey, 26L, big600kPayload))

        // Delete tombstone in WAL overriding earlier persisted bucket entry
        def deletedKeyHash = KeyHash.hash(Wal.keyBytes(deletedKey))
        def deletedBucketIndex = KeyHash.bucketIndex(deletedKeyHash)
        sourceSlot.removeDelay(deletedKey, deletedBucketIndex, deletedKeyHash)

        when: 'reading snapshot from source with maxBytes = 128 KiB'
        def reader = new SnapshotReader(sourceSlot)
        def batches = new ArrayList<SnapshotItem.SnapshotBatch>()
        def encodedBatches = new ArrayList<byte[]>()
        while (true) {
            def batch = reader.nextBatch(128 * 1024)
            batches.add(batch)
            encodedBatches.add(batch.encode())
            if (batch.done()) {
                break
            }
            assert !batch.items().isEmpty()
        }
        // Calling nextBatch after done returns empty done batch
        def afterDone = reader.nextBatch(128 * 1024)

        then: 'multiple paginated batches produced and big-string chunks arrive in strict order'
        batches.size() >= 4
        afterDone.done()
        afterDone.items().isEmpty()

        and: '600KB big string chunks arrive in exact order 0 -> 256K -> 512K followed immediately by KvEntryItem'
        def allItems = batches.collectMany { it.items() }
        def bigWalKeyHash = KeyHash.hash(Wal.keyBytes(bigWalKey))
        def bigWalItemIndices = []
        allItems.eachWithIndex { item, idx ->
            if (item instanceof SnapshotItem.BigChunkItem && item.keyHash() == bigWalKeyHash) {
                bigWalItemIndices << idx
            }
        }
        bigWalItemIndices.size() == 3
        (allItems[bigWalItemIndices[0]] as SnapshotItem.BigChunkItem).offset() == 0
        (allItems[bigWalItemIndices[1]] as SnapshotItem.BigChunkItem).offset() == 256 * 1024
        (allItems[bigWalItemIndices[2]] as SnapshotItem.BigChunkItem).offset() == 512 * 1024
        def followingItem = allItems[bigWalItemIndices[2] + 1]
        followingItem instanceof SnapshotItem.KvEntryItem
        (followingItem as SnapshotItem.KvEntryItem).key() == bigWalKey

        and: 'DictItems for user: appear superseded-first (100) then active-last (200)'
        def userDictSeqs = allItems.findAll {
            it instanceof SnapshotItem.DictItem && it.keyPrefixOrSuffix() == 'user:'
        }.collect { (it as SnapshotItem.DictItem).seq() }
        userDictSeqs == [100, 200]

        when: 'resetting DictMap to fresh target dir and applying all encoded batches to targetSlot'
        resetDictMapToDir(dictMap, tempDir.resolve('target-dict').toFile())
        assert dictMap.dictSize() == 0

        def applier = new SnapshotApplier(targetSlot, targetStaging)
        boolean lastDone = false
        for (int i = 0; i < encodedBatches.size(); i++) {
            lastDone = applier.applyBatch(encodedBatches[i])
            if (i < encodedBatches.size() - 1) {
                assert !lastDone
            }
        }

        then: 'target received dicts in order with original prefixes and active dict on top'
        lastDone
        !targetStaging.hasInFlight()
        dictMap.dictSize() == 3
        dictMap.getDictBySeq(100)?.getKeyPrefixOrSuffix() == 'user:'
        dictMap.getDictBySeq(100)?.getDictBytes() == 'superseded-dict-content'.getBytes(StandardCharsets.UTF_8)
        dictMap.getDictBySeq(200)?.getKeyPrefixOrSuffix() == 'user:'
        dictMap.getDictBySeq(200)?.getDictBytes() == 'active-dict-content'.getBytes(StandardCharsets.UTF_8)
        dictMap.getDict('user:')?.getSeq() == 200
        dictMap.getDictBySeq(150)?.getKeyPrefixOrSuffix() == 'order:'
        dictMap.getDict('order:')?.getSeq() == 150

        and: 'persisted bucket entries replicated accurately and expired key excluded'
        def targetShortPersisted = readCvFromSlot(targetSlot, shortPersistedKey)
        targetShortPersisted != null
        targetShortPersisted.getSeq() == 10L
        targetShortPersisted.getCompressedData() == 'hello'.getBytes(StandardCharsets.UTF_8)

        def targetEmptyPersisted = readCvFromSlot(targetSlot, emptyPersistedKey)
        targetEmptyPersisted != null
        targetEmptyPersisted.getSeq() == 19L
        targetEmptyPersisted.getCompressedData() != null
        targetEmptyPersisted.getCompressedData().length == 0
        targetEmptyPersisted.isShortString()

        def targetNum = readCvFromSlot(targetSlot, numPersistedKey)
        targetNum != null
        targetNum.getSeq() == 11L
        targetNum.numberValue().intValue() == 424242

        def targetChunk = readCvFromSlot(targetSlot, chunkPersistedKey)
        targetChunk != null
        targetChunk.getSeq() == 12L
        targetChunk.decompress(Dict.SELF_ZSTD_DICT) == chunkRawBytes

        def targetTtlPersisted = readCvFromSlot(targetSlot, ttlPersistedKey)
        targetTtlPersisted != null
        targetTtlPersisted.getExpireAt() == futureExpireAt
        targetTtlPersisted.getCompressedData() == 'alive-ttl'.getBytes(StandardCharsets.UTF_8)

        readCvFromSlot(targetSlot, expiredPersistedKey) == null

        and: 'WAL entries replicated accurately, expired WAL excluded, overwrite & tombstone won'
        def targetShortWal = readCvFromSlot(targetSlot, shortWalKey)
        targetShortWal != null
        targetShortWal.getSeq() == 20L
        targetShortWal.getCompressedData() == 'wal-short'.getBytes(StandardCharsets.UTF_8)

        def targetEmptyWal = readCvFromSlot(targetSlot, emptyWalKey)
        targetEmptyWal != null
        targetEmptyWal.getSeq() == 28L
        targetEmptyWal.getCompressedData() != null
        targetEmptyWal.getCompressedData().length == 0
        targetEmptyWal.isShortString()

        def targetLongWal = readCvFromSlot(targetSlot, longWalKey)
        targetLongWal != null
        targetLongWal.getSeq() == 21L
        targetLongWal.getCompressedData() == longWalBytes

        readCvFromSlot(targetSlot, expiredWalKey) == null
        readCvFromSlot(targetSlot, zombieKey) == null
        !targetSlot.exists(zombieKey, KeyHash.bucketIndex(KeyHash.hash(Wal.keyBytes(zombieKey))), KeyHash.hash(Wal.keyBytes(zombieKey)))

        def targetOverwritten = readCvFromSlot(targetSlot, overwrittenKey)
        targetOverwritten != null
        targetOverwritten.getSeq() == 25L
        targetOverwritten.getCompressedData() == 'new-value-in-wal'.getBytes(StandardCharsets.UTF_8)

        readCvFromSlot(targetSlot, deletedKey) == null
        !targetSlot.exists(deletedKey, deletedBucketIndex, deletedKeyHash)

        and: '600KB big string and persisted big string replicated byte-for-byte; stale big string skipped cleanly'
        def targetBigWalCv = readCvFromSlot(targetSlot, bigWalKey)
        targetBigWalCv != null
        targetBigWalCv.isBigString()
        targetBigWalCv.getSeq() == 26L
        def targetBigWalBucket = KeyHash.bucketIndex(targetBigWalCv.getKeyHash())
        targetSlot.getBigStringFiles().getBigStringBytes(
                targetBigWalCv.getBigStringMetaUuid(), targetBigWalBucket, targetBigWalCv.getKeyHash()) == big600kPayload
        targetSlot.getBigStringFiles().getBigStringUuid(bigWalKey) == targetBigWalCv.getBigStringMetaUuid()

        def targetPersistedBigCv = readCvFromSlot(targetSlot, persistedBigKey)
        targetPersistedBigCv != null
        targetPersistedBigCv.isBigString()
        targetSlot.getBigStringFiles().getBigStringBytes(
                targetPersistedBigCv.getBigStringMetaUuid(),
                KeyHash.bucketIndex(targetPersistedBigCv.getKeyHash()),
                targetPersistedBigCv.getKeyHash()) == persistedBigPayload

        def targetZeroBigCv = readCvFromSlot(targetSlot, zeroBigKey)
        targetZeroBigCv != null
        targetZeroBigCv.isBigString()
        targetSlot.getBigStringFiles().getBigStringBytes(
                targetZeroBigCv.getBigStringMetaUuid(),
                zeroBigBucket,
                zeroBigKeyHash) == new byte[0]

        readCvFromSlot(targetSlot, staleBigKey) == null

        when: 'idempotency: newer writes on target are NOT regressed when snapshot batches are re-applied'
        def newerShortCv = makeStringCv(shortPersistedKey, 999_999L, 'newer-short'.getBytes(StandardCharsets.UTF_8))
        targetSlot.put(shortPersistedKey, KeyHash.bucketIndex(newerShortCv.getKeyHash()), newerShortCv, true)
        def recreatedDeletedCv = makeStringCv(deletedKey, Long.MAX_VALUE - 10L, 'recreated'.getBytes(StandardCharsets.UTF_8))
        targetSlot.put(deletedKey, deletedBucketIndex, recreatedDeletedCv, true)

        // (a) Overwrite persistedBigKey with a higher seq & different value so its old big-string UUID is superseded
        def oldPersistedBigUuid = targetPersistedBigCv.getBigStringMetaUuid()
        def oldPersistedBigBucket = KeyHash.bucketIndex(targetPersistedBigCv.getKeyHash())
        def oldPersistedBigFile = new File(targetSlot.getBigStringDir(),
                "${oldPersistedBigBucket}/${oldPersistedBigUuid}_${targetPersistedBigCv.getKeyHash()}")
        assert oldPersistedBigFile.exists()
        targetSlot.put(persistedBigKey, oldPersistedBigBucket,
                makeStringCv(persistedBigKey, 999_999L, 'replaced-with-short'.getBytes(StandardCharsets.UTF_8)), true)
        assert targetSlot.getBigStringFiles().deleteBigStringFileIfExist(
                oldPersistedBigUuid, oldPersistedBigBucket, targetPersistedBigCv.getKeyHash())
        assert !oldPersistedBigFile.exists()

        // (b) Keep bigWalKey untouched at the same live UUID so re-applying must preserve its file
        def liveBigWalUuid = targetBigWalCv.getBigStringMetaUuid()
        def liveBigWalFile = new File(targetSlot.getBigStringDir(),
                "${targetBigWalBucket}/${liveBigWalUuid}_${targetBigWalCv.getKeyHash()}")
        assert liveBigWalFile.exists()

        for (byte[] encodedBatch : encodedBatches) {
            applier.applyBatch(encodedBatch)
        }

        then: 'newer seq values remain intact, orphaned old big-string file is deleted, and live big-string file is preserved'
        def afterReapplyShort = readCvFromSlot(targetSlot, shortPersistedKey)
        afterReapplyShort.getSeq() == 999_999L
        afterReapplyShort.getCompressedData() == 'newer-short'.getBytes(StandardCharsets.UTF_8)

        def afterReapplyDeleted = readCvFromSlot(targetSlot, deletedKey)
        afterReapplyDeleted != null
        afterReapplyDeleted.getSeq() == Long.MAX_VALUE - 10L
        afterReapplyDeleted.getCompressedData() == 'recreated'.getBytes(StandardCharsets.UTF_8)

        def afterReapplyReplacedBig = readCvFromSlot(targetSlot, persistedBigKey)
        afterReapplyReplacedBig.getSeq() == 999_999L
        !afterReapplyReplacedBig.isBigString()
        !oldPersistedBigFile.exists()

        liveBigWalFile.exists()
        targetSlot.getBigStringFiles().getBigStringBytes(
                liveBigWalUuid, targetBigWalBucket, targetBigWalCv.getKeyHash()) == big600kPayload

        cleanup:
        targetStaging?.cleanUp()
        sourceSlot?.cleanUp()
        targetSlot?.cleanUp()
        if (dictMap.getFos() != null) {
            dictMap.clearAll()
            dictMap.cleanUp()
        }
    }

    def 'test superseded dict with higher random seq is still applied before active dict'() {
        given:
        def dictMap = DictMap.getInstance()
        resetDictMapToDir(dictMap, tempDir.resolve('source-dict-rand').toFile())

        def sourceSlot = createIsolatedSlot('source-rand-dict')
        def targetSlot = createIsolatedSlot('target-rand-dict')
        def staging = new BigStringStaging(targetSlot.getBigStringFiles())

        def oldSuperseded = new Dict('old-high-seq'.getBytes(StandardCharsets.UTF_8))
        oldSuperseded.setSeq(900)
        def newActive = new Dict('new-low-seq'.getBytes(StandardCharsets.UTF_8))
        newActive.setSeq(200)
        dictMap.putDict('pfx:', oldSuperseded)
        dictMap.putDict('pfx:', newActive)

        when:
        def reader = new SnapshotReader(sourceSlot)
        def encodedBatches = []
        while (true) {
            def b = reader.nextBatch(64 * 1024)
            encodedBatches << b.encode()
            if (b.done()) {
                break
            }
        }

        resetDictMapToDir(dictMap, tempDir.resolve('target-dict-rand').toFile())
        def applier = new SnapshotApplier(targetSlot, staging, dictMap)
        for (byte[] bytes : encodedBatches) {
            applier.applyBatch(bytes)
        }

        then:
        dictMap.getDictBySeq(900) != null
        dictMap.getDictBySeq(200) != null
        dictMap.getDict('pfx:')?.getSeq() == 200

        cleanup:
        staging?.cleanUp()
        sourceSlot?.cleanUp()
        targetSlot?.cleanUp()
        if (dictMap.getFos() != null) {
            dictMap.clearAll()
            dictMap.cleanUp()
        }
    }

    def 'test empty slot and invalid maxBytes and IOException propagation'() {
        given:
        def dictMap = DictMap.getInstance()
        resetDictMapToDir(dictMap, tempDir.resolve('empty-dict').toFile())
        def slot = createIsolatedSlot('empty-slot')
        def staging = new BigStringStaging(slot.getBigStringFiles())

        when: 'reading from empty slot'
        def reader = new SnapshotReader(slot, 64 * 1024)
        def first = reader.nextBatch(1024)
        def second = reader.nextBatch(1024)

        then:
        first.done()
        first.items().isEmpty()
        second.done()
        second.items().isEmpty()

        when: 'invalid maxBytes'
        reader.nextBatch(0)
        then:
        thrown(IllegalArgumentException)

        when: 'invalid bigStringChunkSize'
        new SnapshotReader(slot, 0)
        then:
        thrown(IllegalArgumentException)

        when: 'SnapshotApplier ignores reserved SELF_ZSTD_DICT_SEQ DictItem'
        def applier = new SnapshotApplier(slot, staging)
        def selfDictBatch = new SnapshotItem.SnapshotBatch(true, [
                new SnapshotItem.DictItem('self:', Dict.SELF_ZSTD_DICT_SEQ, 'ignored'.getBytes(StandardCharsets.UTF_8))
        ])
        boolean selfDone = applier.applyBatch(selfDictBatch)

        then:
        selfDone
        dictMap.dictSize() == 0

        when: 'SnapshotApplier normalizes full-header empty CompressedValue with null compressedData'
        def emptyFullKey = 'empty:full:header'
        def emptyFullCv = makeStringCv(emptyFullKey, 77L, new byte[0])
        def emptyFullBucket = KeyHash.bucketIndex(emptyFullCv.getKeyHash())
        def emptyFullBatch = new SnapshotItem.SnapshotBatch(true, [
                new SnapshotItem.KvEntryItem(77L, emptyFullBucket, emptyFullCv.getKeyHash(),
                        CompressedValue.NO_EXPIRE, CompressedValue.NULL_DICT_SEQ, emptyFullKey, emptyFullCv.encode())
        ])
        applier.applyBatch(emptyFullBatch.encode())
        def decodedEmptyFull = readCvFromSlot(slot, emptyFullKey)

        then:
        decodedEmptyFull != null
        decodedEmptyFull.getCompressedData() != null
        decodedEmptyFull.getCompressedData().length == 0
        decodedEmptyFull.isShortString()

        when: 'SnapshotApplier encounters done=true while a big-string transfer is still in flight'
        def partialDoneBatch = new SnapshotItem.SnapshotBatch(true, [
                new SnapshotItem.BigChunkItem(888L, 0, 5678L, 4096, 0, new byte[512])
        ])
        applier.applyBatch(partialDoneBatch.encode())

        then:
        thrown(IOException)
        !staging.hasInFlight()
        !new File(slot.getBigStringDir(), "0/888_5678${BigStringStaging.TMP_SUFFIX}").exists()

        when: 'SnapshotApplier encounters invalid chunk offset from BigStringStaging'
        def badChunkBatch = new SnapshotItem.SnapshotBatch(false, [
                new SnapshotItem.BigChunkItem(777L, 0, 1234L, 4096, 1024, new byte[512])
        ])
        applier.applyBatch(badChunkBatch.encode())

        then:
        thrown(IOException)

        cleanup:
        staging?.cleanUp()
        slot?.cleanUp()
        if (dictMap.getFos() != null) {
            dictMap.clearAll()
            dictMap.cleanUp()
        }
    }

    def 'test removeIfSeqBigger readonly check persisted seq guard and big string cleanup'() {
        given:
        def slot = createIsolatedSlot('remove-seq-slot')
        def key = 'persisted:guard'
        def keyHash = KeyHash.hash(Wal.keyBytes(key))
        def bucketIndex = KeyHash.bucketIndex(keyHash)
        def walGroup = Wal.calcWalGroupIndex(bucketIndex)

        slot.put(key, bucketIndex, makeStringCv(key, 50L, 'v50'.getBytes(StandardCharsets.UTF_8)))
        persistWalGroup(slot, walGroup, true)
        slot.setReadonly(true)

        when: 'calling removeIfSeqBigger with ignoreReadonly=false on readonly slot'
        slot.removeIfSeqBigger(key, bucketIndex, keyHash, 100L, false)

        then:
        thrown(ReadonlyException)

        when: 'removing with seq <= persisted KeyLoader seq (WAL is empty)'
        boolean rejected = slot.removeIfSeqBigger(key, bucketIndex, keyHash, 50L, true)

        then:
        !rejected
        readCvFromSlot(slot, key)?.getSeq() == 50L

        when: 'removing a big-string key with higher seq triggers big-string deletion bookkeeping'
        def bigKey = 'big:to:remove'
        def bigKeyHash = KeyHash.hash(Wal.keyBytes(bigKey))
        def bigBucket = KeyHash.bucketIndex(bigKeyHash)
        slot.put(bigKey, bigBucket, makeStringCv(bigKey, 60L, patternBytes(12 * 1024, 7)), true)
        assert slot.getBigStringFiles().getBigStringUuid(bigKey) != null
        boolean deleted = slot.removeIfSeqBigger(bigKey, bigBucket, bigKeyHash, 70L, true)

        then:
        deleted
        readCvFromSlot(slot, bigKey) == null
        slot.getBigStringFiles().getBigStringUuid(bigKey) == null

        cleanup:
        slot?.cleanUp()
    }

    private static List<String> findKeysInWalGroup(int targetWalGroup, int count, String prefix) {
        def found = new ArrayList<String>(count)
        for (int i = 0; i < 8_000_000 && found.size() < count; i++) {
            String k = prefix + i
            int b = KeyHash.bucketIndex(KeyHash.hash(Wal.keyBytes(k)))
            if (Wal.calcWalGroupIndex(b) == targetWalGroup) {
                found.add(k)
            }
        }
        assert found.size() == count
        return found
    }

    private static CompressedValue makeShortStringCv(String key, long seq, String val) {
        def bytes = val.getBytes(StandardCharsets.UTF_8)
        assert bytes.length <= CompressedValue.SP_TYPE_SHORT_STRING_MIN_LEN
        return makeStringCv(key, seq, bytes, CompressedValue.NO_EXPIRE, CompressedValue.SP_TYPE_SHORT_STRING)
    }

    private static String readShortStringFromSlot(OneSlot slot, String key) {
        def cv = readCvFromSlot(slot, key)
        return cv == null ? null : new String(cv.getCompressedData(), StandardCharsets.UTF_8)
    }

    def 'test snapshot stays consistent when a real write triggers doPersist mid-snapshot across bucket-heavy and wal-heavy regimes'() {
        given: 'default 1M-key slot layout (65536 buckets, 2048 WAL groups, shortValueSizeTrigger=200)'
        def savedGlobal = ConfForSlot.global
        ConfForSlot.global = ConfForSlot.from(1_000_000L)
        def g0 = findKeysInWalGroup(0, 700, 's101_g0_')
        def g1 = findKeysInWalGroup(1, 500, 's101_g1_')

        def masterA = createIsolatedSlot('m101_bucket_heavy')
        def slaveA = createIsolatedSlot('s101_bucket_heavy')
        masterA.getDynConfig().setBinlogOn(true)

        def it0 = g0.iterator()
        long seqA = 1L
        def phaseAKeys = new ArrayList<String>()
        def putPhaseA = { String k, String v ->
            int b = KeyHash.bucketIndex(KeyHash.hash(Wal.keyBytes(k)))
            masterA.put(k, b, makeShortStringCv(k, seqA++, v), true)
            phaseAKeys.add(k)
        }

        // Phase A: fill WAL group 0 via ordinary puts until doPersist flushes into key buckets 0..31.
        for (int i = 0; i < 180; i++) {
            putPhaseA(it0.next(), 'a')
        }
        String kOverwrite = it0.next()
        putPhaseA(kOverwrite, 'v1')
        String kDeleted = it0.next()
        putPhaseA(kDeleted, 'd1')
        int guard = 0
        while (masterA.getWalByGroupIndex(0).getKeyCount() != 0) {
            putPhaseA(it0.next(), 'a')
            assert ++guard <= 600
        }

        // Persisted data in WAL group 1 (buckets 32..63) is required so SnapshotReader.nextBatch's
        // empty-unit lookahead cannot scan past all remaining empty buckets and buffer WAL group 0
        // inside the same nextBatch call before the mid-snapshot trigger write lands.
        def it1 = g1.iterator()
        int group1Count = 0
        while (group1Count < 1 || masterA.getWalByGroupIndex(1).getKeyCount() != 0) {
            String k = it1.next()
            int b = KeyHash.bucketIndex(KeyHash.hash(Wal.keyBytes(k)))
            masterA.put(k, b, makeShortStringCv(k, seqA++, 'g1'), true)
            group1Count++
            assert group1Count <= 1000
        }

        // Phase B: buffer 159 pre-HELLO entries in WAL group 0 (one below the 0.8 * 200 persist trigger).
        String kLost = it0.next()
        masterA.put(kLost, KeyHash.bucketIndex(KeyHash.hash(Wal.keyBytes(kLost))),
                makeShortStringCv(kLost, seqA++, 'should_exist'), true)
        masterA.put(kOverwrite, KeyHash.bucketIndex(KeyHash.hash(Wal.keyBytes(kOverwrite))),
                makeShortStringCv(kOverwrite, seqA++, 'v2'), true)
        masterA.removeIfSeqBigger(kDeleted, KeyHash.bucketIndex(KeyHash.hash(Wal.keyBytes(kDeleted))),
                KeyHash.hash(Wal.keyBytes(kDeleted)), seqA++, true)
        for (int i = 0; i < 156; i++) {
            String k = it0.next()
            masterA.put(k, KeyHash.bucketIndex(KeyHash.hash(Wal.keyBytes(k))),
                    makeShortStringCv(k, seqA++, 'b'), true)
        }
        assert masterA.getWalByGroupIndex(0).getKeyCount() == 159

        when: 'bucket-heavy snapshot drains group 0 bucket items and a real put triggers doPersist on group 0'
        def readerA = new SnapshotReader(masterA)
        def applierA = new SnapshotApplier(slaveA, new BigStringStaging(slaveA.getBigStringFiles()))
        int appliedA = 0
        while (appliedA < phaseAKeys.size()) {
            def batch = readerA.nextBatch(64)
            assert !batch.done()
            applierA.applyBatch(batch)
            appliedA += batch.items().size()
        }

        // One ordinary put crosses the persist trigger and flushes WAL group 0 -> buckets 0..31.
        String kTriggerA = it0.next()
        masterA.put(kTriggerA, KeyHash.bucketIndex(KeyHash.hash(Wal.keyBytes(kTriggerA))),
                makeShortStringCv(kTriggerA, seqA++, 'trigger'), true)
        assert masterA.getWalByGroupIndex(0).getKeyCount() == 0

        while (true) {
            def batch = readerA.nextBatch(1024 * 1024)
            applierA.applyBatch(batch)
            if (batch.done()) {
                break
            }
        }

        then: 'replica converges on kLost, kOverwrite, and kDeleted despite mid-snapshot persist'
        readShortStringFromSlot(masterA, kLost) == 'should_exist'
        readShortStringFromSlot(masterA, kOverwrite) == 'v2'
        readShortStringFromSlot(masterA, kDeleted) == null
        readShortStringFromSlot(slaveA, kLost) == 'should_exist'
        readShortStringFromSlot(slaveA, kOverwrite) == 'v2'
        readShortStringFromSlot(slaveA, kDeleted) == null

        when: 'WAL-heavy regime: buckets are empty, cursor is draining WAL group 0, and a real put flushes WAL group 1'
        def masterB = createIsolatedSlot('m101_wal_heavy')
        def slaveB = createIsolatedSlot('s101_wal_heavy')
        masterB.getDynConfig().setBinlogOn(true)
        long seqB = 1L
        for (int i = 0; i < 40; i++) {
            String k = g0[i]
            masterB.put(k, KeyHash.bucketIndex(KeyHash.hash(Wal.keyBytes(k))),
                    makeShortStringCv(k, seqB++, 'w0'), true)
        }
        String kLostG1 = g1[0]
        masterB.put(kLostG1, KeyHash.bucketIndex(KeyHash.hash(Wal.keyBytes(kLostG1))),
                makeShortStringCv(kLostG1, seqB++, 'should_exist_g1'), true)
        for (int i = 1; i < 159; i++) {
            String k = g1[i]
            masterB.put(k, KeyHash.bucketIndex(KeyHash.hash(Wal.keyBytes(k))),
                    makeShortStringCv(k, seqB++, 'w1'), true)
        }
        assert masterB.getWalByGroupIndex(1).getKeyCount() == 159

        def readerB = new SnapshotReader(masterB)
        def applierB = new SnapshotApplier(slaveB, new BigStringStaging(slaveB.getBigStringFiles()))
        def firstBatchB = readerB.nextBatch(64)
        assert !firstBatchB.done()
        applierB.applyBatch(firstBatchB)

        // One ordinary put into WAL group 1 flushes group 1 -> buckets 32..63 while cursor is still on group 0.
        String kTriggerB = g1[159]
        masterB.put(kTriggerB, KeyHash.bucketIndex(KeyHash.hash(Wal.keyBytes(kTriggerB))),
                makeShortStringCv(kTriggerB, seqB++, 'trigger_g1'), true)
        assert masterB.getWalByGroupIndex(1).getKeyCount() == 0

        while (true) {
            def batch = readerB.nextBatch(1024 * 1024)
            applierB.applyBatch(batch)
            if (batch.done()) {
                break
            }
        }

        then: 'replica receives WAL group 1 keys that were flushed into buckets before group 1 was scanned'
        readShortStringFromSlot(masterB, kLostG1) == 'should_exist_g1'
        readShortStringFromSlot(slaveB, kLostG1) == 'should_exist_g1'

        cleanup:
        masterA?.cleanUp()
        slaveA?.cleanUp()
        masterB?.cleanUp()
        slaveB?.cleanUp()
        ConfForSlot.global = savedGlobal
    }
}
