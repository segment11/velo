package io.velo.repl.v2

import io.activej.config.Config
import spock.lang.Specification
import spock.lang.TempDir

import java.nio.charset.StandardCharsets
import java.nio.file.Path
import java.util.concurrent.ThreadLocalRandom

import io.velo.CompressedValue
import io.velo.ConfForSlot
import io.velo.KeyHash
import io.velo.ShardOwner
import io.velo.SnowFlake
import io.velo.persist.OneSlot
import io.velo.persist.Wal
import io.velo.repl.v2.SnapshotItem.BigChunkItem
import io.velo.repl.v2.SnapshotItem.DictItem
import io.velo.repl.v2.SnapshotItem.KvEntryItem
import io.velo.repl.v2.SnapshotItem.SnapshotBatch

/**
 * Bug 101 stage 5 re-review probes (AI agent 2). TEMPORARY — archived next to the evidence log, removed from src/test.
 */
class Bug101RereviewSnapshotProbeTempSpec extends Specification {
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

    private static CompressedValue shortCv(String key, long seq, String val, long expireAt = CompressedValue.NO_EXPIRE) {
        byte[] bytes = val.getBytes(StandardCharsets.UTF_8)
        assert bytes.length <= CompressedValue.SP_TYPE_SHORT_STRING_MIN_LEN
        def cv = new CompressedValue()
        cv.setSeq(seq)
        cv.setKeyHash(KeyHash.hash(Wal.keyBytes(key)))
        cv.setExpireAt(expireAt)
        cv.setDictSeqOrSpType(CompressedValue.SP_TYPE_SHORT_STRING)
        cv.setCompressedData(bytes)
        return cv
    }

    private static int bucketOf(String key) {
        KeyHash.bucketIndex(KeyHash.hash(Wal.keyBytes(key)))
    }

    private static int groupOfBucket(int bucketIndex) {
        Wal.calcWalGroupIndex(bucketIndex)
    }

    private static String readShort(OneSlot slot, String key) {
        byte[] keyBytes = Wal.keyBytes(key)
        long keyHash = KeyHash.hash(keyBytes)
        def res = slot.get(key, KeyHash.bucketIndex(keyHash), keyHash)
        if (res == null) {
            return null
        }
        CompressedValue cv = res.cv() != null ? res.cv() : CompressedValue.decode(res.buf(), keyBytes, keyHash)
        return new String(cv.getCompressedData(), StandardCharsets.UTF_8)
    }

    /** Persists the buffered SHORT values (short strings, numbers, big-string refs) of one WAL group via the production doPersist. */
    private static void persistShort(OneSlot slot, int g) {
        Wal.V dummyV = new Wal.V(1L, 0, 1L, CompressedValue.NO_EXPIRE,
                CompressedValue.NULL_DICT_SEQ, 'dummy', new byte[1], false)
        slot.doPersist(g, 'dummy', new Wal.PutResult(true, true, dummyV, null, 0))
    }

    private static List<String> findKeysInGroup(int targetGroup, int count, String prefix) {
        List<String> found = new ArrayList<String>(count)
        int i = 0
        while (found.size() < count && i < 8_000_000) {
            String k = prefix + i
            int b = bucketOf(k)
            if (groupOfBucket(b) == targetGroup) {
                found.add(k)
            }
            i++
        }
        assert found.size() == count
        return found
    }

    /** Drains the whole snapshot with the given page size, applying every batch to the slave; returns the flat item stream. */
    private static List<SnapshotItem> drain(SnapshotReader reader, SnapshotApplier applier, int maxBytes) {
        List<SnapshotItem> all = new ArrayList<SnapshotItem>()
        int guard = 0
        while (true) {
            SnapshotBatch batch = reader.nextBatch(maxBytes)
            applier.applyBatch(batch)
            all.addAll(batch.items())
            if (batch.done()) {
                return all
            }
            assert ++guard < 2_000_000
        }
    }

    private static int indexOfKv(List<SnapshotItem> stream, String key, long seq) {
        for (int i = 0; i < stream.size(); i++) {
            SnapshotItem it = stream.get(i)
            if (it instanceof KvEntryItem) {
                KvEntryItem kv = (KvEntryItem) it
                if (kv.key() == key && kv.seq() == seq) {
                    return i
                }
            }
        }
        return -1
    }

    private static int countKv(List<SnapshotItem> stream) {
        int n = 0
        for (SnapshotItem it : stream) {
            if (it instanceof KvEntryItem) {
                n++
            }
        }
        return n
    }

    def 'probe A (#seed): interleaved writes and persists while paging with tiny maxBytes converge for every pre-HELLO key'() {
        given: 'c1m layout (65536 buckets, 2048 groups); 2400 pre-HELLO short values, 60 percent of their groups persisted into buckets'
        def savedGlobal = ConfForSlot.global
        ConfForSlot.global = ConfForSlot.from(1_000_000L)
        OneSlot master = createIsolatedSlot('probeA-master-' + seed)
        OneSlot slave = createIsolatedSlot('probeA-slave-' + seed)
        Random rnd = new Random(seed)
        long seq = 1L
        Map<String, String> preHello = new LinkedHashMap<String, String>()
        Set<String> touched = new HashSet<String>()
        for (int i = 0; i < 2400; i++) {
            String k = 'pa_' + i
            String v = 'v' + i
            master.put(k, bucketOf(k), shortCv(k, seq++, v), true)
            preHello.put(k, v)
        }
        SortedSet<Integer> groups = new TreeSet<Integer>()
        for (String k : preHello.keySet()) {
            groups.add(groupOfBucket(bucketOf(k)))
        }
        int persistedGroups = 0
        for (int g : groups) {
            if (g % 5 < 3) {
                persistShort(master, g)
                persistedGroups++
            }
        }
        int walKeysAtHello = 0
        for (int g = 0; g < master.getWalGroupNumber(); g++) {
            walKeysAtHello += master.getWalByGroupIndex(g).getKeyCount()
        }

        when: 'the snapshot pages with maxBytes=8 (about one item per batch) while the slot keeps writing, deleting and persisting between batches'
        SnapshotReader reader = new SnapshotReader(master)
        SnapshotApplier applier = new SnapshotApplier(slave, new BigStringStaging(slave.getBigStringFiles()))
        int batches = 0
        int items = 0
        int midPuts = 0
        int midOverwrites = 0
        int midDeletes = 0
        int midPersists = 0
        int persistedDrainedGroup = 0
        while (true) {
            SnapshotBatch batch = reader.nextBatch(8)
            applier.applyBatch(batch)
            batches++
            items += batch.items().size()
            if (batch.done()) {
                break
            }
            // worst case for the old reader: persist the very group whose item was just drained
            KvEntryItem lastKv = null
            for (SnapshotItem it : batch.items()) {
                if (it instanceof KvEntryItem) {
                    lastKv = (KvEntryItem) it
                }
            }
            if (lastKv != null && rnd.nextInt(2) == 0) {
                persistShort(master, groupOfBucket(lastKv.bucketIndex()))
                persistedDrainedGroup++
            }
            2.times {
                int op = rnd.nextInt(10)
                if (op < 4) {
                    String k = 'mid_' + (midPuts++)
                    master.put(k, bucketOf(k), shortCv(k, seq++, 'm'), true)
                } else if (op < 7) {
                    String k = 'pa_' + rnd.nextInt(2400)
                    touched.add(k)
                    midOverwrites++
                    master.put(k, bucketOf(k), shortCv(k, seq++, 'm2'), true)
                } else if (op < 9) {
                    String k = 'pa_' + rnd.nextInt(2400)
                    touched.add(k)
                    midDeletes++
                    master.removeIfSeqBigger(k, bucketOf(k), KeyHash.hash(Wal.keyBytes(k)), seq++, true)
                } else {
                    persistShort(master, rnd.nextInt(master.getWalGroupNumber()))
                    midPersists++
                }
            }
        }

        then: 'every pre-HELLO key that was not touched after HELLO is byte-identical on the replica'
        int checked = 0
        List<String> bad = new ArrayList<String>()
        for (String k : preHello.keySet()) {
            if (touched.contains(k)) {
                continue
            }
            checked++
            String mv = readShort(master, k)
            String sv = readShort(slave, k)
            if (mv != sv) {
                bad.add(k + ' master=' + mv + ' slave=' + sv)
            }
        }
        println "[probeA seed=$seed] groupsWithKeys=${groups.size()} persistedGroupsAtHello=$persistedGroups walKeysAtHello=$walKeysAtHello " +
                "batches=$batches items=$items midPuts=$midPuts midOverwrites=$midOverwrites midDeletes=$midDeletes midPersists=$midPersists " +
                "persistedJustDrainedGroup=$persistedDrainedGroup checkedUntouched=$checked touched=${touched.size()} mismatched=${bad.size()} ${bad.take(4)}"
        bad.isEmpty()

        cleanup:
        master?.cleanUp()
        slave?.cleanUp()
        ConfForSlot.global = savedGlobal

        where:
        seed << [1L, 2L, 3L]
    }

    def 'probe B: inside one group the bucket version precedes the WAL overwrite, the tombstone and the expired shadow'() {
        given: 'c1m layout; group 0 holds kO (v1 persisted, v2 in WAL), kD (d1 persisted, tombstone in WAL), kE (e1 persisted, expired e2 in WAL)'
        def savedGlobal = ConfForSlot.global
        ConfForSlot.global = ConfForSlot.from(1_000_000L)
        OneSlot master = createIsolatedSlot('probeB-master')
        OneSlot slave = createIsolatedSlot('probeB-slave')
        List<String> keys = findKeysInGroup(0, 3, 'pb_')
        String kO = keys.get(0)
        String kD = keys.get(1)
        String kE = keys.get(2)
        master.put(kO, bucketOf(kO), shortCv(kO, 10L, 'v1'), true)
        master.put(kD, bucketOf(kD), shortCv(kD, 11L, 'd1'), true)
        master.put(kE, bucketOf(kE), shortCv(kE, 12L, 'e1'), true)
        persistShort(master, 0)
        assert master.getWalByGroupIndex(0).getKeyCount() == 0
        master.put(kO, bucketOf(kO), shortCv(kO, 20L, 'v2'), true)
        master.removeIfSeqBigger(kD, bucketOf(kD), KeyHash.hash(Wal.keyBytes(kD)), 21L, true)
        master.put(kE, bucketOf(kE), shortCv(kE, 22L, 'e2', System.currentTimeMillis() - 60_000L), true)
        assert master.getWalByGroupIndex(0).getKeyCount() == 3

        when: 'the snapshot is paged one item per batch'
        List<SnapshotItem> stream = drain(new SnapshotReader(master), new SnapshotApplier(slave, new BigStringStaging(slave.getBigStringFiles())), 1)
        StringBuilder sb = new StringBuilder()
        for (SnapshotItem it : stream) {
            if (it instanceof KvEntryItem) {
                KvEntryItem kv = (KvEntryItem) it
                sb.append(kv.key()).append(':').append(kv.seq()).append(CompressedValue.isDeleted(kv.cvEncoded()) ? 'x' : "").append(' ')
            }
        }

        then: 'bucket item first, WAL item second, for all three keys; and the replica equals the master'
        indexOfKv(stream, kO, 10L) >= 0 && indexOfKv(stream, kO, 20L) > indexOfKv(stream, kO, 10L)
        indexOfKv(stream, kD, 11L) >= 0 && indexOfKv(stream, kD, 21L) > indexOfKv(stream, kD, 11L)
        CompressedValue.isDeleted(((KvEntryItem) stream.get(indexOfKv(stream, kD, 21L))).cvEncoded())
        indexOfKv(stream, kE, 12L) >= 0 && indexOfKv(stream, kE, 22L) > indexOfKv(stream, kE, 12L)
        CompressedValue.isDeleted(((KvEntryItem) stream.get(indexOfKv(stream, kE, 22L))).cvEncoded())
        readShort(master, kO) == 'v2' && readShort(slave, kO) == 'v2'
        readShort(master, kD) == null && readShort(slave, kD) == null
        readShort(master, kE) == null && readShort(slave, kE) == null
        println "[probeB] stream={$sb} | master(kO=${readShort(master, kO)}, kD=${readShort(master, kD)}, kE=${readShort(master, kE)}) slave(kO=${readShort(slave, kO)}, kD=${readShort(slave, kD)}, kE=${readShort(slave, kE)})"

        cleanup:
        master?.cleanUp()
        slave?.cleanUp()
        ConfForSlot.global = savedGlobal
    }

    def 'probe C: empty groups, the last WAL group and the DONE transition'() {
        given: 'c1m layout; keys only in group 0 (bucket), group 1000 (WAL) and the last group 2047 (one bucket, one WAL)'
        def savedGlobal = ConfForSlot.global
        ConfForSlot.global = ConfForSlot.from(1_000_000L)
        OneSlot master = createIsolatedSlot('probeC-master')
        OneSlot slave = createIsolatedSlot('probeC-slave')
        int lastGroup = master.getWalGroupNumber() - 1
        int bucketsPerSlot = master.getBucketsPerSlot()
        String g0 = findKeysInGroup(0, 1, 'pc0_').get(0)
        String gMid = findKeysInGroup(1000, 1, 'pcm_').get(0)
        String gLastBucket = findKeysInGroup(lastGroup, 1, 'pcl_').get(0)
        String gLastWal = findKeysInGroup(lastGroup, 1, 'pclw_').get(0)
        master.put(g0, bucketOf(g0), shortCv(g0, 1L, 'g0'), true)
        persistShort(master, 0)
        master.put(gMid, bucketOf(gMid), shortCv(gMid, 2L, 'mid'), true)
        master.put(gLastBucket, bucketOf(gLastBucket), shortCv(gLastBucket, 3L, 'lb'), true)
        persistShort(master, lastGroup)
        master.put(gLastWal, bucketOf(gLastWal), shortCv(gLastWal, 4L, 'lw'), true)

        when: 'the snapshot completes'
        SnapshotReader reader = new SnapshotReader(master)
        SnapshotApplier applier = new SnapshotApplier(slave, new BigStringStaging(slave.getBigStringFiles()))
        List<SnapshotBatch> batches = new ArrayList<SnapshotBatch>()
        while (true) {
            SnapshotBatch b = reader.nextBatch(1024 * 1024)
            applier.applyBatch(b)
            batches.add(b)
            if (b.done()) {
                break
            }
        }
        SnapshotBatch after1 = reader.nextBatch(1024)
        SnapshotBatch after2 = reader.nextBatch(1024)
        SnapshotBatch empty = new SnapshotReader(createIsolatedSlot('probeC-empty')).nextBatch(16)

        then: 'exactly 4 kv items, the last batch carries the last WAL item and is done, later calls are empty+done, an empty slot is done at once'
        List<SnapshotItem> flat = new ArrayList<SnapshotItem>()
        for (SnapshotBatch b : batches) {
            flat.addAll(b.items())
        }
        countKv(flat) == 4
        ((KvEntryItem) batches.get(batches.size() - 1).items().get(batches.get(batches.size() - 1).items().size() - 1)).key() == gLastWal
        batches.get(batches.size() - 1).done()
        after1.done() && after1.items().isEmpty() && after2.done() && after2.items().isEmpty()
        empty.done() && empty.items().isEmpty()
        [g0, gMid, gLastBucket, gLastWal].every { String k -> readShort(master, k) == readShort(slave, k) && readShort(slave, k) != null }
        println "[probeC] bucketsPerSlot=$bucketsPerSlot groups=${lastGroup + 1} batches=${batches.size()} kvItems=${countKv(flat)} " +
                "lastItemKeyBucket=${bucketOf(gLastWal)} lastGroupBucketRange=[${lastGroup * (int) (bucketsPerSlot / (lastGroup + 1))}, ${bucketsPerSlot - 1}] " +
                "afterDone=[$after1.done(), ${after1.items().size()}] emptySlotFirstBatch=[$empty.done(), ${empty.items().size()}]"

        cleanup:
        master?.cleanUp()
        slave?.cleanUp()
        ConfForSlot.global = savedGlobal
    }

    def 'probe D: the reader stride equals the configured oneChargeBucketNumber=#oneCharge and every key transfers'() {
        given: 'c1m layout with a non-default oneChargeBucketNumber'
        def savedGlobal = ConfForSlot.global
        ConfForSlot.global = ConfForSlot.from(1_000_000L)
        ConfForSlot.global.confWal.oneChargeBucketNumber = oneCharge
        OneSlot master = createIsolatedSlot('probeD-master-' + oneCharge)
        OneSlot slave = createIsolatedSlot('probeD-slave-' + oneCharge)
        int bucketsPerSlot = master.getBucketsPerSlot()
        int groups = master.getWalGroupNumber()
        long seq = 1L
        List<String> keys = new ArrayList<String>()
        for (int i = 0; i < 900; i++) {
            String k = "pd${oneCharge}_" + i
            master.put(k, bucketOf(k), shortCv(k, seq++, 'v' + (i % 7)), true)
            keys.add(k)
        }
        SortedSet<Integer> present = new TreeSet<Integer>()
        for (String k : keys) {
            present.add(groupOfBucket(bucketOf(k)))
        }
        for (int g : present) {
            if (g % 2 == 0) {
                persistShort(master, g)
            }
        }
        int stride = (int) (bucketsPerSlot / groups)

        when: 'the snapshot completes'
        List<SnapshotItem> stream = drain(new SnapshotReader(master), new SnapshotApplier(slave, new BigStringStaging(slave.getBigStringFiles())), 1024 * 1024)

        then: 'stride == oneCharge, every bucket maps to bucket/oneCharge, and all keys are identical on the replica'
        stride == oneCharge
        Wal.calcWalGroupNumber() == groups
        keys.every { String k -> groupOfBucket(bucketOf(k)) == (int) (bucketOf(k) / oneCharge) }
        countKv(stream) == 900
        keys.every { String k -> readShort(master, k) == readShort(slave, k) }
        int persisted = present.count { int g -> g % 2 == 0 }
        println "[probeD oneCharge=$oneCharge] bucketsPerSlot=$bucketsPerSlot groups=$groups stride=$stride groupsWithKeys=${present.size()} persisted=$persisted kvItems=${countKv(stream)}"

        cleanup: 'slots first: KeyBucketFdReadWrite.cleanUp() re-reads confWal.oneChargeBucketNumber at free time (reviewer crashed the JVM once by restoring it first)'
        master?.cleanUp()
        slave?.cleanUp()
        ConfForSlot.global.confWal.oneChargeBucketNumber = 32
        ConfForSlot.global = savedGlobal

        where:
        oneCharge << [16, 64]
    }

    private static CompressedValue bigStringCv(String key, long seq, byte[] p) {
        CompressedValue cv = new CompressedValue()
        cv.setSeq(seq)
        cv.setKeyHash(KeyHash.hash(Wal.keyBytes(key)))
        cv.setExpireAt(CompressedValue.NO_EXPIRE)
        cv.setDictSeqOrSpType(CompressedValue.NULL_DICT_SEQ)
        cv.setCompressedData(p)
        return cv
    }

    private static byte[] payloadOf(OneSlot slot, String key) {
        Long uuid = slot.getBigStringFiles().getBigStringUuid(key)
        if (uuid == null) {
            return null
        }
        return slot.getBigStringFiles().getBigStringBytes(uuid, bucketOf(key), KeyHash.hash(Wal.keyBytes(key)))
    }

    def 'probe E: big strings of one group transfer whole and in order across one-item batches'() {
        given: 'c1m layout; group 0: 4 big strings persisted into buckets 0..31 and 2 big-string refs left in the WAL'
        def savedGlobal = ConfForSlot.global
        ConfForSlot.global = ConfForSlot.from(1_000_000L)
        OneSlot master = createIsolatedSlot('probeE-master')
        OneSlot slave = createIsolatedSlot('probeE-slave')
        int chunk = 64 * 1024
        List<String> keys = findKeysInGroup(0, 6, 'kerry-test-big-string-pe_')
        Random rnd = new Random(7L)
        long seq = 1L
        for (int i = 0; i < 6; i++) {
            String k = keys.get(i)
            byte[] p = new byte[150_000]
            rnd.nextBytes(p)
            master.put(k, bucketOf(k), bigStringCv(k, seq++, p), true)
            if (i == 3) {
                persistShort(master, 0)
            }
        }
        assert master.getWalByGroupIndex(0).getKeyCount() == 2

        when: 'the snapshot is paged one item per batch with 64 KiB chunks'
        List<SnapshotItem> stream = drain(new SnapshotReader(master, chunk), new SnapshotApplier(slave, new BigStringStaging(slave.getBigStringFiles())), 1)
        List<String> shape = new ArrayList<String>()
        for (String k : keys) {
            int first = -1
            for (int i = 0; i < stream.size(); i++) {
                SnapshotItem it = stream.get(i)
                if (it instanceof BigChunkItem && ((BigChunkItem) it).bucketIndex() == bucketOf(k) && ((BigChunkItem) it).offset() == 0) {
                    first = i
                    break
                }
            }
            assert first >= 0
            List<Integer> offsets = new ArrayList<Integer>()
            List<Integer> lengths = new ArrayList<Integer>()
            for (int j = 0; j < 3; j++) {
                BigChunkItem c = (BigChunkItem) stream.get(first + j)
                offsets.add(c.offset())
                lengths.add(c.bytes().length)
            }
            KvEntryItem kv = (KvEntryItem) stream.get(first + 3)
            shape.add("chunks@${offsets}/${lengths}->kv(${kv.seq()})@${first + 3}")
        }
        int equal = 0
        for (String k : keys) {
            byte[] a = payloadOf(master, k)
            byte[] b = payloadOf(slave, k)
            if (a != null && b != null && Arrays.equals(a, b) && a.length == 150_000) {
                equal++
            }
        }

        then: 'each big string is a contiguous run of chunks immediately followed by its kv entry, and the payloads are identical'
        equal == 6
        int chunks = 0
        for (SnapshotItem it : stream) {
            if (it instanceof BigChunkItem) {
                chunks++
            }
        }
        chunks == 18
        println "[probeE] items=${stream.size()} chunks=$chunks kv=${countKv(stream)} equalPayloads=$equal/6 shape=$shape"

        cleanup:
        master?.cleanUp()
        slave?.cleanUp()
        ConfForSlot.global = savedGlobal
    }

    def 'probe F: residency of one unit — 32 buckets x 16 big strings of 64 KiB in group 0, default chunk size'() {
        given: 'c1m layout; 512 big strings spread over buckets 0..31 (group 0), all persisted into key buckets'
        def savedGlobal = ConfForSlot.global
        ConfForSlot.global = ConfForSlot.from(1_000_000L)
        OneSlot master = createIsolatedSlot('probeF-master')
        List<String> keys = findKeysInGroup(0, 512, 'kerry-test-big-string-pf_')
        byte[] p = new byte[64 * 1024]
        new Random(3L).nextBytes(p)
        long seq = 1L
        for (String k : keys) {
            master.put(k, bucketOf(k), bigStringCv(k, seq++, p), true)
        }
        persistShort(master, 0)
        Set<Integer> distinctBuckets = new HashSet<Integer>()
        for (String k : keys) {
            distinctBuckets.add(bucketOf(k))
        }

        when: 'the reader emits the first item of group 0 (maxBytes=1) and the rest of the unit stays queued'
        SnapshotReader reader = new SnapshotReader(master)
        SnapshotBatch first = reader.nextBatch(1)
        java.lang.reflect.Field f = SnapshotReader.getDeclaredField('pendingItems')
        f.setAccessible(true)
        Queue<Object> pending = (Queue<Object>) f.get(reader)
        long pendingBytes = 0L
        int pendingChunks = 0
        for (Object it : pending) {
            if (it instanceof BigChunkItem) {
                pendingBytes += ((BigChunkItem) it).bytes().length
                pendingChunks++
            } else if (it instanceof KvEntryItem) {
                pendingBytes += ((KvEntryItem) it).cvEncoded().length + ((KvEntryItem) it).key().length()
            }
        }
        int firstChunks = 0
        for (SnapshotItem it : first.items()) {
            if (it instanceof BigChunkItem) {
                firstChunks++
            }
        }

        then: 'one unit holds all 512 big strings of the 32 buckets at once'
        println "[probeF] distinctBuckets=${distinctBuckets.size()} bigStrings=${keys.size()} firstBatchItems=${first.items().size()} pendingItems=${pending.size()} " +
                "pendingBigChunks=$pendingChunks pendingBytes=$pendingBytes (${(long) (pendingBytes / 1024)} KiB) defaultChunk=${BigStringStaging.DEFAULT_CHUNK_SIZE}"
        first.items().size() == 1
        pendingChunks + firstChunks == 512

        cleanup:
        master?.cleanUp()
        ConfForSlot.global = savedGlobal
    }
}
