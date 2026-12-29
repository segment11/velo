package io.velo.repl.v2

import io.activej.config.Config
import io.activej.eventloop.Eventloop
import io.velo.BaseCommand
import io.velo.CompressedValue
import io.velo.ConfForSlot
import io.velo.KeyHash
import io.velo.ShardOwner
import io.velo.SnowFlake
import io.velo.SocketInspector
import io.velo.SocketInspectorTest
import io.velo.command.RGroup
import io.velo.command.WGroup
import io.velo.mock.InMemoryGetSet
import io.velo.persist.Consts
import io.velo.persist.LocalPersist
import io.velo.persist.LocalPersistTest
import io.velo.persist.OneSlot
import io.velo.persist.Wal
import io.velo.repl.RoleTransitionState
import io.velo.reply.AsyncReply
import io.velo.reply.IntegerReply
import io.velo.reply.MultiBulkReply
import io.velo.reply.Reply
import spock.lang.Specification
import spock.lang.TempDir

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.Path
import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicReference

/**
 * AI agent 2 (reviewer) independent verification temp spec for bug 101, round 2.
 * Temporary: archived to doc/bug_reviews/logs and removed from src/test after the run.
 */
class Bug101VerifyTempSpec extends Specification {
    @TempDir
    Path tempDir

    private static final Map<String, List<String>> KEY_CACHE = [:]

    private OneSlot createIsolatedSlot(String name) {
        def persistDir = tempDir.resolve(name).toFile()
        persistDir.mkdirs()
        def oneSlot = new OneSlot((short) 0, (short) 1, new SnowFlake(1, 1), persistDir, Config.create())
        oneSlot.initFds()
        oneSlot.setOwner(ShardOwner.forTestThreadId(0, Thread.currentThread().threadId()))
        return oneSlot
    }

    private static CompressedValue shortStringCv(String key, long seq, String val) {
        assert val.getBytes(StandardCharsets.UTF_8).length <= CompressedValue.SP_TYPE_SHORT_STRING_MIN_LEN
        def cv = new CompressedValue()
        cv.setSeq(seq)
        cv.setKeyHash(KeyHash.hash(Wal.keyBytes(key)))
        cv.setExpireAt(CompressedValue.NO_EXPIRE)
        cv.setDictSeqOrSpType(CompressedValue.SP_TYPE_SHORT_STRING)
        cv.setCompressedData(val.getBytes(StandardCharsets.UTF_8))
        return cv
    }

    private static int bucketOf(String key) {
        return KeyHash.bucketIndex(KeyHash.hash(Wal.keyBytes(key)))
    }

    private static String readShortString(OneSlot slot, String key) {
        def keyBytes = Wal.keyBytes(key)
        def keyHash = KeyHash.hash(keyBytes)
        def res = slot.get(key, bucketOf(key), keyHash)
        if (res == null) {
            return null
        }
        def cv = res.cv() != null ? res.cv() : CompressedValue.decode(res.buf(), keyBytes, keyHash)
        return new String(cv.compressedData, StandardCharsets.UTF_8)
    }

    private static List<String> findKeysInWalGroup(int targetWalGroup, int count, String prefix) {
        def cacheKey = "${targetWalGroup}:${count}:${prefix}"
        if (KEY_CACHE.containsKey(cacheKey)) {
            return KEY_CACHE[cacheKey]
        }
        def found = [] as List<String>
        for (int i = 0; i < 8_000_000 && found.size() < count; i++) {
            String k = prefix + i
            int b = KeyHash.bucketIndex(KeyHash.hash(Wal.keyBytes(k)))
            if (Wal.calcWalGroupIndex(b) == targetWalGroup) {
                found << k
            }
        }
        if (found.size() < count) {
            throw new IllegalStateException("Could not find ${count} keys for wal group ${targetWalGroup}")
        }
        KEY_CACHE[cacheKey] = found
        return found
    }

    private static List<String> binlogKeysAfter(OneSlot slot, long fromLsn) {
        def rr = slot.getSeqBinlog().readBatch(fromLsn, 8 * 1024 * 1024)
        def buf = ByteBuffer.wrap(rr.bytes())
        def keys = [] as List<String>
        while (true) {
            def rec = SeqBinlogRecord.tryDecode(buf)
            if (rec == null) {
                break
            }
            if (rec.type() == SeqBinlogRecord.Type.WAL_PUT) {
                keys << BinlogPayloadCodec.WalPutPayload.decode(rec.payload()).key()
            } else {
                keys << ("type:" + rec.type())
            }
        }
        return keys
    }

    /**
     * One full snapshot round trip over a real master OneSlot into a real slave OneSlot.
     * Every doPersist in this scenario is triggered by an ordinary {@code OneSlot.put} crossing a
     * configured WAL persist trigger - no synthetic doPersist call anywhere.
     */
    private Map<String, Object> runSnapshotScenario(String tag, List<String> g0, List<String> g1,
                                                   boolean triggerMidSnapshot) {
        def master = createIsolatedSlot('m_' + tag)
        def slave = createIsolatedSlot('s_' + tag)
        master.getDynConfig().setBinlogOn(true)

        def it = g0.iterator()
        def nextKey = { ->
            if (!it.hasNext()) {
                throw new IllegalStateException('ran out of wal group 0 keys')
            }
            it.next()
        }
        long seq = 1L
        def phaseAKeys = [] as List<String>
        def putA = { String k, String v ->
            master.put(k, bucketOf(k), shortStringCv(k, seq++, v), true)
            phaseAKeys << k
        }

        // phase A: fill wal group 0 until a persist flushes it into key buckets 0..31
        for (int i = 0; i < 180; i++) {
            putA(nextKey(), 'a')
        }
        String kOverwrite = nextKey()
        putA(kOverwrite, 'v1')
        String kDeleted = nextKey()
        putA(kDeleted, 'd1')
        // keep writing until wal group 0 is empty again, so kOverwrite v1 / kDeleted d1 are in key buckets
        int guard = 0
        while (master.getWalByGroupIndex(0).getKeyCount() != 0) {
            putA(nextKey(), 'a')
            if (++guard > 600) {
                throw new IllegalStateException('wal group 0 never drained')
            }
        }
        int walAfterA = master.getWalByGroupIndex(0).getKeyCount()

        // persisted data in wal group 1 (buckets 32..63): the bucket stage must continue past bucket 31
        // across further nextBatch calls, exactly like a real slot with more than one batch of data
        def it1 = g1.iterator()
        int group1Keys = 0
        while (!g1.isEmpty() && (group1Keys < 1 || master.getWalByGroupIndex(1).getKeyCount() != 0)) {
            String k = it1.next()
            master.put(k, bucketOf(k), shortStringCv(k, seq++, 's'), true)
            group1Keys++
            if (group1Keys > 1000) {
                throw new IllegalStateException('wal group 1 never flushed')
            }
        }
        int walGroup1AfterFill = master.getWalByGroupIndex(1).getKeyCount()

        // phase B: exactly 159 pre-HELLO entries stay buffered in wal group 0, one below the
        // 0.8 * shortValueSizeTrigger time based persist trigger
        String kLost = nextKey()
        master.put(kLost, bucketOf(kLost), shortStringCv(kLost, seq++, 'should_exist'), true)
        master.put(kOverwrite, bucketOf(kOverwrite), shortStringCv(kOverwrite, seq++, 'v2'), true)
        master.removeIfSeqBigger(kDeleted, bucketOf(kDeleted), KeyHash.hash(Wal.keyBytes(kDeleted)), seq++, true)
        for (int i = 0; i < 156; i++) {
            String k = nextKey()
            master.put(k, bucketOf(k), shortStringCv(k, seq++, 'b'), true)
        }
        int walAtHello = master.getWalByGroupIndex(0).getKeyCount()

        // HELLO: baseLsn is the current head, nothing after it exists yet
        long baseLsn = master.getSeqBinlog().headLsn()
        def reader = new SnapshotReader(master)
        def applier = new SnapshotApplier(slave, new BigStringStaging(slave.getBigStringFiles()))

        // drain exactly the content of key buckets 0..31 (every phase A key)
        int applied = 0
        int batches = 0
        def appliedKeys = [] as List<String>
        def appliedBuckets = [] as List<Integer>
        def applyAndRecord = { def b ->
            for (def item : b.items()) {
                if (item instanceof SnapshotItem.KvEntryItem) {
                    appliedKeys << item.key()
                    appliedBuckets << item.bucketIndex()
                } else {
                    appliedKeys << ("item:" + item.getClass().simpleName)
                    appliedBuckets << -1
                }
            }
            applier.applyBatch(b)
        }
        while (applied < phaseAKeys.size()) {
            def b = reader.nextBatch(64)
            assert !b.done()
            applyAndRecord(b)
            applied += b.items().size()
            batches++
        }
        int kLostIndexBeforeTrigger = appliedKeys.indexOf(kLost)
        int kOverwriteIndexBeforeTrigger = appliedKeys.lastIndexOf(kOverwrite)
        int kDeletedIndexBeforeTrigger = appliedKeys.lastIndexOf(kDeleted)

        // a normal client write lands in wal group 0 during the snapshot and crosses the trigger
        String kTrigger = null
        if (triggerMidSnapshot) {
            kTrigger = nextKey()
            master.put(kTrigger, bucketOf(kTrigger), shortStringCv(kTrigger, seq++, 'trigger'), true)
        }
        int walAfterTrigger = master.getWalByGroupIndex(0).getKeyCount()
        boolean kLostInMasterBuckets = master.hasKeyInKeyBuckets(bucketOf(kLost), kLost,
                KeyHash.hash(Wal.keyBytes(kLost)))
        int walBeforeFinalDrain = master.getWalByGroupIndex(0).snapshotEntries().size()
        int allWalBeforeFinalDrain = 0
        for (int g = 0; g < master.getWalGroupNumber(); g++) {
            allWalBeforeFinalDrain += master.getWalByGroupIndex(g).snapshotEntries().size()
        }

        int finalBatchItems = 0
        def finalBatchFirstKeys = [] as List<String>
        while (true) {
            def b = reader.nextBatch(1024 * 1024)
            batches++
            finalBatchItems += b.items().size()
            for (def item : b.items()) {
                if (finalBatchFirstKeys.size() < 5 && item instanceof SnapshotItem.KvEntryItem) {
                    finalBatchFirstKeys << ("${item.key()}@b${item.bucketIndex()}/seq${item.seq()}")
                }
            }
            applyAndRecord(b)
            if (b.done()) {
                break
            }
        }
        int walAfterFinalDrain = master.getWalByGroupIndex(0).snapshotEntries().size()
        def preBuckets = appliedBuckets.subList(0, applied)
        def postBuckets = appliedBuckets.subList(applied, appliedBuckets.size())

        def result = [
                phaseAKeyCount : phaseAKeys.size(),
                group1KeyCount : group1Keys,
                walGroup1After: walGroup1AfterFill,
                walAfterA      : walAfterA,
                walAtHello     : walAtHello,
                walAfterTrigger: walAfterTrigger,
                baseLsn        : baseLsn,
                headLsn        : master.getSeqBinlog().headLsn(),
                batches        : batches,
                applied        : applied,
                finalBatchItems: finalBatchItems,
                appliedKeyCount: appliedKeys.size(),
                kLostIdx       : appliedKeys.indexOf(kLost),
                kLostIdxBefore : kLostIndexBeforeTrigger,
                kOverwriteIdx  : appliedKeys.lastIndexOf(kOverwrite),
                kOverwriteBefore: kOverwriteIndexBeforeTrigger,
                kDeletedIdx    : appliedKeys.lastIndexOf(kDeleted),
                kDeletedBefore : kDeletedIndexBeforeTrigger,
                kLostInBuckets : kLostInMasterBuckets,
                walBeforeFinal : walBeforeFinalDrain,
                allWalBeforeFinal: allWalBeforeFinalDrain,
                walAfterFinal  : walAfterFinalDrain,
                finalFirstKeys : finalBatchFirstKeys,
                preBucketMin   : preBuckets.min(),
                preBucketMax   : preBuckets.max(),
                preBucketCount : preBuckets.toSet().size(),
                postBucketMin  : postBuckets.min(),
                postBucketMax  : postBuckets.max(),
                postBucketCount: postBuckets.toSet().size(),
                kLostBucket    : bucketOf(kLost),
                afterBaseLsn   : binlogKeysAfter(master, baseLsn),
                masterLost     : readShortString(master, kLost),
                masterOverwrite: readShortString(master, kOverwrite),
                masterDeleted  : readShortString(master, kDeleted),
                slaveLost      : readShortString(slave, kLost),
                slaveOverwrite : readShortString(slave, kOverwrite),
                slaveDeleted   : readShortString(slave, kDeleted),
                kTrigger       : kTrigger,
        ]
        master.cleanUp()
        slave.cleanUp()
        return result
    }

    def '101.1 verify: a write-triggered doPersist mid-snapshot loses pre-HELLO wal keys, keeps a stale value and resurrects a delete'() {
        given: 'the default slot configuration of a 1M-key deployment'
        def savedGlobal = ConfForSlot.global
        ConfForSlot.global = ConfForSlot.from(1_000_000L)
        int trigger = ConfForSlot.global.confWal.shortValueSizeTrigger
        int oneCharge = ConfForSlot.global.confWal.oneChargeBucketNumber
        int bucketsPerSlot = ConfForSlot.global.confBucket.bucketsPerSlot
        println "[101.1] conf bucketsPerSlot=${bucketsPerSlot} oneChargeBucketNumber=${oneCharge} " +
                "walGroupNumber=${Wal.calcWalGroupNumber()} shortValueSizeTrigger=${trigger} " +
                "valueSizeTrigger=${ConfForSlot.global.confWal.valueSizeTrigger} " +
                "atLeastDoPersistOnceIntervalMs=${ConfForSlot.global.confWal.atLeastDoPersistOnceIntervalMs} " +
                "checkAtLeastDoPersistOnceSizeRate=${ConfForSlot.global.confWal.checkAtLeastDoPersistOnceSizeRate}"
        assert trigger == 200
        assert oneCharge == 32

        def g0 = findKeysInWalGroup(0, 700, 'w0_')
        def g1 = findKeysInWalGroup(1, 400, 'w1_')

        when: 'the snapshot overlaps a persist on the master'
        def diverged = runSnapshotScenario('diverged', g0, g1, true)

        and: 'the identical scenario runs without the mid-snapshot write (control)'
        def control = runSnapshotScenario('control', g0, g1, false)

        and: 'boundary: the same trigger write, but with nothing persisted beyond bucket 31 so the whole snapshot is produced inside one nextBatch call'
        def oneBatch = runSnapshotScenario('onebatch', g0, [], true)

        then: 'the persist really happened inside put, from 159 buffered entries to 0, while the cursor was still in the bucket stage'
        println "[101.1] diverged phaseAKeys=${diverged.phaseAKeyCount}(buckets 0..31) group1Keys=${diverged.group1KeyCount} " +
                "walGroup1AfterFill=${diverged.walGroup1After} walAfterA=${diverged.walAfterA} walAtHello=${diverged.walAtHello} " +
                "walAfterTrigger=${diverged.walAfterTrigger} baseLsn=${diverged.baseLsn} headLsn=${diverged.headLsn} " +
                "batches=${diverged.batches} appliedBeforeTrigger=${diverged.applied} finalBatchItems=${diverged.finalBatchItems} " +
                "appliedKeyCount=${diverged.appliedKeyCount} kLostInMasterBuckets=${diverged.kLostInBuckets} " +
                "afterBaseLsn=${diverged.afterBaseLsn}"
        println "[101.1] diverged itemIndex kLost=${diverged.kLostIdx}(before=${diverged.kLostIdxBefore}) " +
                "kOverwrite=${diverged.kOverwriteIdx}(before=${diverged.kOverwriteBefore}) " +
                "kDeleted=${diverged.kDeletedIdx}(before=${diverged.kDeletedBefore})"
        println "[101.1] diverged buckets preTrigger=[min:${diverged.preBucketMin}, max:${diverged.preBucketMax}, distinct:${diverged.preBucketCount}] " +
                "postTrigger=[min:${diverged.postBucketMin}, max:${diverged.postBucketMax}, distinct:${diverged.postBucketCount}] " +
                "kLostBucket=${diverged.kLostBucket}"
        println "[101.1] diverged wal group0 beforeFinalDrain=${diverged.walBeforeFinal} allGroups=${diverged.allWalBeforeFinal} " +
                "afterFinalDrain=${diverged.walAfterFinal} finalBatchFirstKeys=${diverged.finalFirstKeys}"
        println "[101.1] diverged master(kLost=${diverged.masterLost}, kOverwrite=${diverged.masterOverwrite}, kDeleted=${diverged.masterDeleted}) " +
                "slave(kLost=${diverged.slaveLost}, kOverwrite=${diverged.slaveOverwrite}, kDeleted=${diverged.slaveDeleted})"
        println "[101.1] control  group1Keys=${control.group1KeyCount} walAtHello=${control.walAtHello} " +
                "walAfterTrigger=${control.walAfterTrigger} finalBatchItems=${control.finalBatchItems} afterBaseLsn=${control.afterBaseLsn}"
        println "[101.1] control  master(kLost=${control.masterLost}, kOverwrite=${control.masterOverwrite}, kDeleted=${control.masterDeleted}) " +
                "slave(kLost=${control.slaveLost}, kOverwrite=${control.slaveOverwrite}, kDeleted=${control.slaveDeleted})"

        diverged.walAfterA == 0
        diverged.walGroup1After == 0
        diverged.group1KeyCount > 32
        diverged.walAtHello == 159
        diverged.walAfterTrigger == 0

        and: 'the cursor was in the bucket stage when the persist hit: only buckets 0..31 had been emitted, group 1 is next'
        diverged.applied == diverged.phaseAKeyCount
        diverged.preBucketMax == 31
        diverged.preBucketCount == 32
        diverged.postBucketMin >= 32

        and: 'streaming cannot repair it: the only binlog record after baseLsn is the trigger write'
        diverged.afterBaseLsn == [diverged.kTrigger]

        and: 'the master is correct'
        diverged.masterLost == 'should_exist'
        diverged.masterOverwrite == 'v2'
        diverged.masterDeleted == null

        and: 'the replica silently diverged: the snapshot never emitted the lost key at all'
        diverged.kLostIdx == -1
        diverged.slaveLost == null
        diverged.slaveOverwrite == 'v1'
        diverged.slaveDeleted == 'd1'

        and: 'the control run (no mid-snapshot persist) converges exactly'
        control.walAfterTrigger == 159
        control.kLostIdx >= 0
        control.slaveLost == 'should_exist'
        control.slaveOverwrite == 'v2'
        control.slaveDeleted == null

        and: 'boundary: a snapshot that fits in one nextBatch call is immune - the reader buffered the wal in the same call, before the persist could land'
        println "[101.1] oneBatch walAtHello=${oneBatch.walAtHello} walAfterTrigger=${oneBatch.walAfterTrigger} " +
                "finalBatchItems=${oneBatch.finalBatchItems} postTrigger=[min:${oneBatch.postBucketMin}, max:${oneBatch.postBucketMax}] " +
                "kLostIdx=${oneBatch.kLostIdx}(before=${oneBatch.kLostIdxBefore}) slave(kLost=${oneBatch.slaveLost}, " +
                "kOverwrite=${oneBatch.slaveOverwrite}, kDeleted=${oneBatch.slaveDeleted})"
        oneBatch.walAfterTrigger == 0
        oneBatch.kLostIdx >= oneBatch.applied
        oneBatch.postBucketMin < 32
        oneBatch.slaveLost == 'should_exist'
        oneBatch.slaveOverwrite == 'v2'
        oneBatch.slaveDeleted == null

        cleanup:
        ConfForSlot.global = savedGlobal
    }

    def '101.2 verify: after the net worker clears lastLsnBySlot a retried WAIT returns a false positive, without the clear it does not'() {
        given: 'a master with one online but lagging replica and one recorded client write'
        def socket = SocketInspectorTest.mockTcpSocket()
        def wGroup = new WGroup(null, null, socket)
        wGroup.byPassGetSet = new InMemoryGetSet()
        wGroup.from(BaseCommand.mockAGroup())

        def localPersist = LocalPersist.instance
        LocalPersistTest.prepareLocalPersist()
        localPersist.fixSlotThreadId((short) 0, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot((short) 0)
        oneSlot.getDynConfig().setBinlogOn(true)

        def eventloop = Eventloop.builder().withIdleInterval(Duration.ofMillis(10)).build()
        eventloop.keepAlive(true)
        def started = new CountDownLatch(1)
        Thread.start {
            started.countDown()
            eventloop.run()
        }
        assert started.await(2, TimeUnit.SECONDS)
        Thread.sleep(30)
        localPersist.fixSlotThreadId((short) 0, eventloop.eventloopThread.threadId())
        oneSlot.setSlotWorkerEventloop(eventloop)

        long targetLsn = 0L
        def setupLatch = new CountDownLatch(1)
        eventloop.execute {
            try {
                10.times { i ->
                    targetLsn = oneSlot.getSeqBinlog().append(new BinlogPayloadCodec.UpdateSeqPayload(i + 1L, 0L).toRecord())
                }
                long replId = oneSlot.getSeqBinlog().replId()
                oneSlot.getDownstreamRegistry().handleHello(1L, new ReplPayloads.HelloPayload(
                        (short) 1, ConfForSlot.global.confBucket.bucketsPerSlot, '10.0.0.1:7379', replId, 0L))
            } finally {
                setupLatch.countDown()
            }
        }
        assert setupLatch.await(2, TimeUnit.SECONDS)

        def ud = SocketInspector.createUserDataIfNotSet(socket)
        ud.recordLastLsn((short) 0, targetLsn)

        when: 'the first WAIT times out'
        def r1 = wGroup.execute('wait 1 30')
        Reply reply1 = (r1 instanceof AsyncReply) ? ((AsyncReply) r1).future.get(2, TimeUnit.SECONDS) : (r1 as Reply)

        and: 'the client retries WAIT WITHOUT the table being cleared (control)'
        def r2 = wGroup.execute('wait 1 1000')
        Reply reply2 = (r2 instanceof AsyncReply) ? ((AsyncReply) r2).future.get(3, TimeUnit.SECONDS) : (r2 as Reply)

        and: 'the net worker clears the table when it writes the WAIT reply, then the client retries again'
        ud.clearLastLsnBySlot()
        def r3 = wGroup.execute('wait 1 1000')
        Reply reply3 = (r3 instanceof AsyncReply) ? ((AsyncReply) r3).future.get(3, TimeUnit.SECONDS) : (r3 as Reply)

        then:
        long acked = oneSlot.getDownstreamRegistry().sessionsSnapshot()[0].ackedLsn()
        println "[101.2] targetLsn=${targetLsn} replicaAckedLsn=${acked} " +
                "reply1=${((IntegerReply) reply1).integer} reply2(noClear)=${((IntegerReply) reply2).integer} " +
                "reply3(afterClear)=${((IntegerReply) reply3).integer} tableAfterClear=${ud.getLastLsnBySlot()}"
        ((IntegerReply) reply1).integer == 0L
        ((IntegerReply) reply2).integer == 0L
        ((IntegerReply) reply3).integer == 1L
        acked == 0L
        ud.getLastLsnBySlot().isEmpty()

        cleanup:
        eventloop.keepAlive(false)
        eventloop.execute { oneSlot.cleanUp() }
        Thread.sleep(50)
        Consts.persistDir.deleteDir()
    }

    def '101.3 verify: ROLE routes to a random worker, so it throws on a worker that owns no slot and returns per-worker offsets otherwise'() {
        given: 'a real 2 slot node'
        LocalPersistTest.prepareLocalPersist((byte) 1, (short) 2)
        def localPersist = LocalPersist.instance
        def rGroup = new RGroup('role', ['role'.bytes] as byte[][], null)

        when: 'both slots are owned by the current thread'
        localPersist.fixSlotThreadId((short) 0, Thread.currentThread().threadId())
        localPersist.fixSlotThreadId((short) 1, Thread.currentThread().threadId())
        def parsed = rGroup.parseSlots('role', ['role'.bytes] as byte[][], 2)
        Reply onOwningWorker = rGroup.handle()

        and: 'no slot is owned by the current thread (a cluster worker that owns nothing)'
        long otherTid = Thread.currentThread().threadId() + 9999L
        localPersist.fixSlotThreadId((short) 0, otherTid)
        localPersist.fixSlotThreadId((short) 1, otherTid)
        Throwable caught = null
        try {
            rGroup.handle()
        } catch (Throwable t) {
            caught = t
        }

        then:
        println "[101.3] parseSlots(role)=${parsed} firstSlotConstant=${io.velo.decode.Request.SLOT_CAN_HANDLE_BY_ANY_WORKER} " +
                "onOwningWorker=${onOwningWorker} caught=${caught}"
        parsed.isEmpty()
        onOwningWorker instanceof MultiBulkReply
        caught instanceof IllegalStateException
        caught.message.contains('No one slot for current thread')

        cleanup:
        localPersist.fixSlotThreadId((short) 0, Thread.currentThread().threadId())
        localPersist.fixSlotThreadId((short) 1, Thread.currentThread().threadId())
        localPersist.oneSlot((short) 0).cleanUp()
        localPersist.oneSlot((short) 1).cleanUp()
        Consts.persistDir.deleteDir()
    }

    def '101.4 verify: a real IOException in prepareSlotForSlave leaves the slot orphaned and abortBeforeCommit does not roll it back'() {
        given: 'a real 2 slot node that is a slave of master A'
        LocalPersistTest.prepareLocalPersist((byte) 1, (short) 2)
        def localPersist = LocalPersist.instance
        for (short s : [(short) 0, (short) 1]) {
            localPersist.fixSlotThreadId(s, Thread.currentThread().threadId())
            localPersist.oneSlot(s).setSlotWorkerEventloop(Eventloop.builder().withCurrentThread().build())
        }

        def ops = new LocalPersistSlotRoleOperations(localPersist)
        def controller = new RoleController(ops)
        def ssA = new ServerSocket(0)
        int portA = ssA.localPort
        ssA.close()
        def ssB = new ServerSocket(0)
        int portB = ssB.localPort
        ssB.close()
        def err = new AtomicReference<Exception>()

        controller.demoteToSlave('127.0.0.1', portA, { e -> err.set(e) })
        assert err.get() == null
        assert localPersist.oneSlot((short) 0).isAsSlave()
        assert localPersist.oneSlot((short) 1).isAsSlave()

        and: 'slot 1 is in the dual-role migration state (readonly, unreadable, binlog still on)'
        localPersist.oneSlot((short) 1).getDynConfig().setBinlogOn(true)

        and: 'slot 1 dyn config can no longer be persisted - a real IOException, no mock anywhere'
        def slotDir = new File(Consts.persistDir, 'slot-1')
        def tmpPath = new File(slotDir, 'dyn-config.json.tmp')
        Files.createDirectories(tmpPath.toPath())
        new File(tmpPath, 'keep').text = 'x'

        when: 'the retarget SLAVE A -> SLAVE B runs and slot 1 prepare fails for real'
        err.set(null)
        controller.demoteToSlave('127.0.0.1', portB, { e -> err.set(e) })

        then: 'the transition aborted and unfenced as SLAVE of A, but slot 1 was never rolled back'
        def s0 = localPersist.oneSlot((short) 0)
        def s1 = localPersist.oneSlot((short) 1)
        println "[101.4] phase=${controller.currentTransitionState().phase()} fenced=${controller.isWriteFenced()} " +
                "role=${controller.role()} preparedSlots=${controller.currentTransitionState().preparedSlots()} " +
                "err=${err.get()}"
        println "[101.4] slot0 isAsSlave=${s0.isAsSlave()} upstreamPort=${s0.getUpstreamSession()?.masterPort()} " +
                "slot1 isAsSlave=${s1.isAsSlave()} upstream=${s1.getUpstreamSession()} readonly=${s1.isReadonly()} " +
                "canRead=${s1.isCanRead()} binlogOn=${s1.getDynConfig().isBinlogOn()}"
        err.get() != null
        err.get().message.contains('prepareSlotForSlave failed for slot=1')
        controller.currentTransitionState().phase() == RoleTransitionState.Phase.ABORTED
        !controller.isWriteFenced()
        controller.role() == RoleController.Role.SLAVE
        s0.isAsSlave()
        s0.getUpstreamSession().masterPort() == portA
        !s1.isAsSlave()
        s1.getUpstreamSession() == null
        !s1.isCanRead()
        !controller.currentTransitionState().preparedSlots().contains((short) 1)

        when: 'the operator repairs the disk and re-issues the same demotion'
        new File(tmpPath, 'keep').delete()
        Files.deleteIfExists(tmpPath.toPath())
        err.set(null)
        controller.demoteToSlave('127.0.0.1', portB, { e -> err.set(e) })

        then: 'every slot converges, so the damage is recoverable without a restart'
        println "[101.4] after retry phase=${controller.currentTransitionState().phase()} err=${err.get()} " +
                "slot0Port=${localPersist.oneSlot((short) 0).getUpstreamSession()?.masterPort()} " +
                "slot1Port=${localPersist.oneSlot((short) 1).getUpstreamSession()?.masterPort()}"
        err.get() == null
        controller.currentTransitionState().phase() == RoleTransitionState.Phase.STABLE
        localPersist.oneSlot((short) 0).getUpstreamSession().masterPort() == portB
        localPersist.oneSlot((short) 1).getUpstreamSession().masterPort() == portB

        cleanup:
        localPersist.oneSlot((short) 0).cleanUp()
        localPersist.oneSlot((short) 1).cleanUp()
        Consts.persistDir.deleteDir()
    }

    def '101.4 boundary: a real first-write failure during a MASTER to SLAVE demotion leaves no partial state'() {
        given: 'a real 2 slot master node whose slot 1 dyn config cannot be persisted'
        LocalPersistTest.prepareLocalPersist((byte) 1, (short) 2)
        def localPersist = LocalPersist.instance
        for (short s : [(short) 0, (short) 1]) {
            localPersist.fixSlotThreadId(s, Thread.currentThread().threadId())
            localPersist.oneSlot(s).setSlotWorkerEventloop(Eventloop.builder().withCurrentThread().build())
        }
        def ops = new LocalPersistSlotRoleOperations(localPersist)
        def controller = new RoleController(ops)
        def ssB = new ServerSocket(0)
        int portB = ssB.localPort
        ssB.close()
        def err = new AtomicReference<Exception>()

        def s1 = localPersist.oneSlot((short) 1)
        def before = [readonly: s1.isReadonly(), canRead: s1.isCanRead(),
                     binlogOn: s1.getDynConfig().isBinlogOn(), upstream: s1.getUpstreamSession()]

        def slotDir = new File(Consts.persistDir, 'slot-1')
        def tmpPath = new File(slotDir, 'dyn-config.json.tmp')
        Files.createDirectories(tmpPath.toPath())
        new File(tmpPath, 'keep').text = 'x'

        when: 'the demotion runs and slot 1 fails on its very first dyn config write'
        controller.demoteToSlave('127.0.0.1', portB, { e -> err.set(e) })

        then: 'nothing was mutated on slot 1, so the skipped rollback costs nothing here'
        println "[101.4b] phase=${controller.currentTransitionState().phase()} err=${err.get()} " +
                "before=${before} after=[readonly:${s1.isReadonly()}, canRead:${s1.isCanRead()}, " +
                "binlogOn:${s1.getDynConfig().isBinlogOn()}, upstream:${s1.getUpstreamSession()}]"
        err.get() != null
        controller.currentTransitionState().phase() == RoleTransitionState.Phase.ABORTED
        s1.isReadonly() == before.readonly
        s1.isCanRead() == before.canRead
        s1.getDynConfig().isBinlogOn() == before.binlogOn
        s1.getUpstreamSession() == before.upstream

        cleanup:
        localPersist.oneSlot((short) 0).cleanUp()
        localPersist.oneSlot((short) 1).cleanUp()
        Consts.persistDir.deleteDir()
    }

    def '101.5 new: the startup rollback of an interrupted MASTER to SLAVE demotion trusts preparedSlots, so a slot whose prepare had already persisted readonly stays readonly on a node that boots as MASTER'() {
        given: 'a real 2 slot master node and the durable state a crash leaves behind: the demotion to SLAVE B was interrupted in PREPARING after slot 0 was recorded as prepared, and after slot 1 had already persisted readonly=true / canRead=false (OneSlot.prepareForSlaveRole does that before RoleController records the slot) but before slot 1 was recorded'
        LocalPersistTest.prepareLocalPersist((byte) 1, (short) 2)
        def localPersist = LocalPersist.instance
        for (short s : [(short) 0, (short) 1]) {
            localPersist.fixSlotThreadId(s, Thread.currentThread().threadId())
            localPersist.oneSlot(s).setSlotWorkerEventloop(Eventloop.builder().withCurrentThread().build())
        }
        def ops = new LocalPersistSlotRoleOperations(localPersist)
        def ssB = new ServerSocket(0)
        int portB = ssB.localPort
        ssB.close()

        def s0 = localPersist.oneSlot((short) 0)
        def s1 = localPersist.oneSlot((short) 1)
        s0.setReadonly(true)
        s0.setCanRead(false)
        s1.setReadonly(true)
        s1.setCanRead(false)
        def store = new RoleController(ops).getTransitionStoreForTest()
        store.save(RoleTransitionState.begin(7L, RoleTransitionState.TargetRole.SLAVE, '127.0.0.1', portB, Map.of(),
                new RoleTransitionState.PriorRole(RoleTransitionState.TargetRole.MASTER, '', 0)).withPreparedSlot((short) 0))

        and: 'a fresh controller, i.e. the process restarted'
        def restarted = new RoleController(ops)
        def err = new AtomicReference<Exception>()

        when: 'startup resume runs the PREPARING rollback'
        restarted.resumePendingRoleTransition({ e -> err.set(e) })

        then: 'the node boots as MASTER and is unfenced; slot 0 (recorded) is writable again, slot 1 (mutated but not recorded) is still readonly and unreadable'
        println "[101.5] phase=${restarted.currentTransitionState().phase()} role=${restarted.role()} fenced=${restarted.isWriteFenced()} " +
                "failoverState=${restarted.masterFailoverState()} err=${err.get()} " +
                "slot0 readonly=${s0.isReadonly()} canRead=${s0.isCanRead()} needsPromotion=${ops.needsPromotion((short) 0)} | " +
                "slot1 readonly=${s1.isReadonly()} canRead=${s1.isCanRead()} needsPromotion=${ops.needsPromotion((short) 1)}"
        err.get() == null
        restarted.role() == RoleController.Role.MASTER
        !restarted.isWriteFenced()
        restarted.currentTransitionState().phase() == RoleTransitionState.Phase.ABORTED
        !s0.isReadonly()
        s0.isCanRead()
        s1.isReadonly()
        !s1.isCanRead()
        ops.needsPromotion((short) 1)

        when: 'the operator runs the recovery the node offers today: promote to master'
        err.set(null)
        restarted.promoteToMaster(false, { e -> err.set(e) })

        then: 'slot 1 is writable again - and its binlog was rebased, so every replica of that slot needs a full resync'
        println "[101.5] after promoteToMaster err=${err.get()} slot1 readonly=${s1.isReadonly()} canRead=${s1.isCanRead()} " +
                "replId=${s1.getSeqBinlog().replId()} headLsn=${s1.getSeqBinlog().headLsn()}"
        err.get() == null
        !s1.isReadonly()
        s1.isCanRead()
        s1.getSeqBinlog().headLsn() == 0L

        cleanup:
        localPersist.oneSlot((short) 0).cleanUp()
        localPersist.oneSlot((short) 1).cleanUp()
        Consts.persistDir.deleteDir()
    }
}
