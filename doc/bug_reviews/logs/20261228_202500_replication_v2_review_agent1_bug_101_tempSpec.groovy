package io.velo.repl.v2

import io.activej.config.Config
import io.activej.eventloop.Eventloop
import io.velo.BaseCommand
import io.velo.CompressedValue
import io.velo.ConfForSlot
import io.velo.HostAndPort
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
import io.velo.reply.Reply
import spock.lang.Specification
import spock.lang.TempDir

import java.nio.charset.StandardCharsets
import java.nio.file.Path
import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference

class Bug101DiscoveryTempSpec extends Specification {
    @TempDir
    Path tempDir

    private OneSlot createIsolatedSlot(String name) {
        def persistDir = tempDir.resolve(name).toFile()
        persistDir.mkdirs()
        def oneSlot = new OneSlot((short) 0, (short) 1, new SnowFlake(1, 1), persistDir, Config.create())
        oneSlot.initFds()
        oneSlot.setOwner(ShardOwner.forTestThreadId(0, Thread.currentThread().threadId()))
        return oneSlot
    }

    private static CompressedValue makeShortStringCv(String key, long seq, String val) {
        def cv = new CompressedValue()
        cv.setSeq(seq)
        cv.setKeyHash(KeyHash.hash(Wal.keyBytes(key)))
        cv.setExpireAt(CompressedValue.NO_EXPIRE)
        cv.setDictSeqOrSpType(CompressedValue.SP_TYPE_SHORT_STRING)
        cv.setCompressedData(val.getBytes(StandardCharsets.UTF_8))
        return cv
    }

    private static String readShortString(OneSlot slot, String key) {
        def keyBytes = Wal.keyBytes(key)
        def keyHash = KeyHash.hash(keyBytes)
        def bucketIndex = KeyHash.bucketIndex(keyHash)
        def res = slot.get(key, bucketIndex, keyHash)
        if (res == null) {
            return null
        }
        def cv = res.cv() != null ? res.cv() : CompressedValue.decode(res.buf(), keyBytes, keyHash)
        return new String(cv.compressedData, StandardCharsets.UTF_8)
    }

    private static List<String> findKeysInWalGroup(int targetWalGroup, int count, String prefix) {
        def found = [] as List<String>
        for (int i = 0; i < 2_000_000 && found.size() < count; i++) {
            String k = prefix + i
            long h = KeyHash.hash(Wal.keyBytes(k))
            int b = KeyHash.bucketIndex(h)
            if (Wal.calcWalGroupIndex(b) == targetWalGroup) {
                found << k
            }
        }
        if (found.size() < count) {
            throw new IllegalStateException("Could not find " + count + " keys for walGroup " + targetWalGroup)
        }
        return found
    }

    private static void persistWalGroup(OneSlot slot, int walGroupIndex, boolean isShortValue) {
        def dummyV = new Wal.V(1L, 0, 1L, CompressedValue.NO_EXPIRE,
                CompressedValue.NULL_DICT_SEQ, 'dummy', new byte[1], false)
        slot.doPersist(walGroupIndex, 'dummy', new Wal.PutResult(true, isShortValue, dummyV, null, 0))
    }

    def '101.1 repro: SnapshotReader BUCKETS->WAL loses keys and resurrects stale/deleted keys on mid-snapshot doPersist'() {
        given: 'a master slot and a slave slot'
        def master = createIsolatedSlot('master_101_1')
        def slave = createIsolatedSlot('slave_101_1')
        master.dynConfig.setBinlogOn(true)

        // Find 4 keys in WAL group 0 (earliest buckets) and 1 key in WAL group 10 (later bucket so snapshot takes >1 batch)
        def g0Keys = findKeysInWalGroup(0, 4, 'g0_')
        String kAnchor = g0Keys[0]
        String kOverwrite = g0Keys[1]
        String kDeleted = g0Keys[2]
        String kLost = g0Keys[3]
        String kLaterBucket = findKeysInWalGroup(10, 1, 'g10_')[0]

        def bucketOf = { String k -> KeyHash.bucketIndex(KeyHash.hash(Wal.keyBytes(k))) }

        // Persist initial versions of kAnchor, kOverwrite (v1), kDeleted (v1), and kLaterBucket into KeyBuckets
        for (def entry : [[kAnchor, 10L, 'a1'], [kOverwrite, 11L, 'v1'], [kDeleted, 12L, 'd1']]) {
            String k = entry[0] as String
            long seq = entry[1] as Long
            String v = entry[2] as String
            master.put(k, bucketOf(k), makeShortStringCv(k, seq, v), true)
        }
        master.put(kLaterBucket, bucketOf(kLaterBucket), makeShortStringCv(kLaterBucket, 13L, 'later_val'), true)
        persistWalGroup(master, 0, true)
        persistWalGroup(master, 10, true)

        // Now write kLost (new key), kOverwrite (v2), and delete kDeleted into WAL group 0 (NOT yet persisted to KeyBuckets)
        master.put(kLost, bucketOf(kLost), makeShortStringCv(kLost, 20L, 'should_exist'), true)
        master.put(kOverwrite, bucketOf(kOverwrite), makeShortStringCv(kOverwrite, 21L, 'v2'), true)
        master.removeIfSeqBigger(kDeleted, bucketOf(kDeleted), KeyHash.hash(Wal.keyBytes(kDeleted)), 22L, true)

        // Snapshot starts at baseLsn (HELLO)
        long baseLsn = master.seqBinlog.headLsn()
        def reader = new SnapshotReader(master)
        def applier = new SnapshotApplier(slave, new BigStringStaging(slave.bigStringFiles))

        when: 'initial small batches scan past WAL group 0 buckets (before snapshot reaches WAL stage)'
        int batches = 0
        // Drain enough small batches to cover WAL group 0's persisted keys (kAnchor, kOverwrite v1, kDeleted v1)
        // while stopping before kLaterBucket (WAL group 10) finishes Stage.BUCKETS
        while (batches < 3) {
            def b = reader.nextBatch(64)
            assert !b.done()
            applier.applyBatch(b)
            batches++
        }

        and: 'WAL group 0 flushes to KeyBuckets mid-snapshot (normal doPersist during concurrent writes)'
        persistWalGroup(master, 0, true)

        and: 'remaining snapshot batches are drained and applied to slave'
        while (true) {
            def b = reader.nextBatch(1024 * 1024)
            batches++
            applier.applyBatch(b)
            if (b.done()) {
                break
            }
        }

        then: 'master has the true state, no new binlog records exist after baseLsn, yet slave lost kLost, kept stale v1, and resurrected kDeleted'
        master.seqBinlog.headLsn() == baseLsn
        readShortString(master, kLost) == 'should_exist'
        readShortString(master, kOverwrite) == 'v2'
        readShortString(master, kDeleted) == null

        println "[101.1] batches=${batches} baseLsn=${baseLsn} masterHead=${master.seqBinlog.headLsn()} " +
                "slave(kLost)=${readShortString(slave, kLost)} " +
                "slave(kOverwrite)=${readShortString(slave, kOverwrite)} " +
                "slave(kDeleted)=${readShortString(slave, kDeleted)}"

        readShortString(slave, kLost) == null
        readShortString(slave, kOverwrite) == 'v1'
        readShortString(slave, kDeleted) == 'd1'

        cleanup:
        master.cleanUp()
        slave.cleanUp()
    }

    def '101.2 repro: clearing lastLsnBySlot after timed-out WAIT causes retried WAIT to return false positive 1'() {
        given: 'a master with 1 lagging replica at ackedLsn=100 and a client write at lsn=500'
        def socket = SocketInspectorTest.mockTcpSocket()
        def wGroup = new WGroup(null, null, socket)
        wGroup.byPassGetSet = new InMemoryGetSet()
        wGroup.from(BaseCommand.mockAGroup())

        def localPersist = LocalPersist.instance
        LocalPersistTest.prepareLocalPersist()
        localPersist.fixSlotThreadId((short) 0, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot((short) 0)
        oneSlot.dynConfig.setBinlogOn(true)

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
        oneSlot.slotWorkerEventloop = eventloop

        long targetLsn = 0L
        def setupLatch = new CountDownLatch(1)
        eventloop.execute {
            try {
                // Append records so headLsn > 100
                10.times { i ->
                    targetLsn = oneSlot.seqBinlog.append(new BinlogPayloadCodec.UpdateSeqPayload(i + 1L, 0L).toRecord())
                }
                long replId = oneSlot.seqBinlog.replId()
                // Register 1 online replica that only acked offset 0 (lagging behind targetLsn)
                oneSlot.downstreamRegistry.handleHello(1L, new ReplPayloads.HelloPayload(
                        (short) 1, ConfForSlot.global.confBucket.bucketsPerSlot, '10.0.0.1:7379', replId, 0L))
            } finally {
                setupLatch.countDown()
            }
        }
        assert setupLatch.await(2, TimeUnit.SECONDS)

        // Client recorded a write at targetLsn on slot 0
        def ud = SocketInspector.createUserDataIfNotSet(socket)
        ud.recordLastLsn((short) 0, targetLsn)

        when: 'first WAIT 1 30 times out with 0 because replica ackedLsn=0 < targetLsn'
        def r1 = wGroup.execute('wait 1 30')
        Reply reply1 = (r1 instanceof AsyncReply) ? ((AsyncReply) r1).future.get(2, TimeUnit.SECONDS) : (r1 as Reply)

        and: 'MultiWorkerServer.clearWaitTableIfWait clears lastLsnBySlot when writing the WAIT reply'
        ud.clearLastLsnBySlot()

        and: 'client retries WAIT 1 1000 to wait for the same unreplicated write'
        def r2 = wGroup.execute('wait 1 1000')
        Reply reply2 = (r2 instanceof AsyncReply) ? ((AsyncReply) r2).future.get(2, TimeUnit.SECONDS) : (r2 as Reply)

        then: 'first WAIT returned 0, but retried WAIT immediately returned 1 while replica ackedLsn is still 0!'
        println "[101.2] targetLsn=${targetLsn} replicaAcked=${oneSlot.downstreamRegistry.sessionsSnapshot()[0].ackedLsn()} reply1=${((IntegerReply) reply1).integer} reply2=${((IntegerReply) reply2).integer}"
        reply1 instanceof IntegerReply
        ((IntegerReply) reply1).integer == 0L
        reply2 instanceof IntegerReply
        ((IntegerReply) reply2).integer == 1L
        oneSlot.downstreamRegistry.sessionsSnapshot()[0].ackedLsn() == 0L

        cleanup:
        eventloop.keepAlive(false)
        eventloop.execute { oneSlot.cleanUp() }
        Thread.sleep(50)
        Consts.persistDir.deleteDir()
    }

    def '101.3 repro: RGroup.parseSlots omits role and RGroup.role throws IllegalStateException when worker owns no slot'() {
        given: 'a 2-slot LocalPersist where current thread owns NO slot (simulating a cluster worker with 0 owned slots)'
        LocalPersistTest.prepareLocalPersist((byte) 1, (short) 2)
        def localPersist = LocalPersist.instance
        // Assign both slots to a different thread id
        long otherTid = Thread.currentThread().threadId() + 9999L
        localPersist.fixSlotThreadId((short) 0, otherTid)
        localPersist.fixSlotThreadId((short) 1, otherTid)

        def rGroup = new RGroup('role', ['role'.bytes] as byte[][], null)

        when: 'parseSlots is called for role'
        def parsed = rGroup.parseSlots('role', ['role'.bytes] as byte[][], 2)

        and: 'role() runs on a worker thread owning no slots'
        Throwable caught = null
        try {
            rGroup.handle()
        } catch (Throwable t) {
            caught = t
        }

        then: 'parseSlots returned empty (random worker routing) and role() threw IllegalStateException'
        println "[101.3] parseSlots=${parsed} caught=${caught}"
        parsed.isEmpty()
        caught instanceof IllegalStateException
        caught.message.contains('No one slot for current thread')

        cleanup:
        localPersist.fixSlotThreadId((short) 0, Thread.currentThread().threadId())
        localPersist.fixSlotThreadId((short) 1, Thread.currentThread().threadId())
        localPersist.oneSlot((short) 0).cleanUp()
        localPersist.oneSlot((short) 1).cleanUp()
        Consts.persistDir.deleteDir()
    }

    def '101.4 repro: RoleController.abortBeforeCommit skips the slot whose prepareSlotForSlave failed after closing upstream'() {
        given: 'a real 2-slot node configured as SLAVE of master A'
        LocalPersistTest.prepareLocalPersist((byte) 1, (short) 2)
        def localPersist = LocalPersist.instance
        for (short s : [(short) 0, (short) 1]) {
            localPersist.fixSlotThreadId(s, Thread.currentThread().threadId())
            localPersist.oneSlot(s).setSlotWorkerEventloop(Eventloop.builder().withCurrentThread().build())
        }

        def failHalfwayOnSlot1 = new AtomicBoolean(false)
        def ops = new LocalPersistSlotRoleOperations(localPersist) {
            @Override
            void prepareSlotForSlave(short slot) {
                if (slot == (short) 1 && failHalfwayOnSlot1.get()) {
                    // Simulate OneSlot.prepareForSlaveRole closing upstreamSession (lines 2776-2780)
                    // and then hitting an IOException on setCanRead(false) / setBinlogOn(false)
                    def oneSlot = localPersist.oneSlot(slot)
                    def prev = oneSlot.getUpstreamSession()
                    oneSlot.setUpstreamSession(null)
                    if (prev != null) {
                        prev.close()
                    }
                    throw new UncheckedIOException("prepareSlotForSlave failed for slot=1", new IOException("ENOSPC"))
                }
                super.prepareSlotForSlave(slot)
            }
        }
        def controller = new RoleController(ops)
        def ssA = new ServerSocket(0); int portA = ssA.localPort; ssA.close()
        def ssB = new ServerSocket(0); int portB = ssB.localPort; ssB.close()
        def err = new AtomicReference<Exception>()

        controller.demoteToSlave('127.0.0.1', portA, { e -> err.set(e) })
        assert err.get() == null
        assert localPersist.oneSlot((short) 0).isAsSlave()
        assert localPersist.oneSlot((short) 1).isAsSlave()

        when: 'retargeting SLAVE A -> SLAVE B fails halfway through prepareSlotForSlave on slot 1'
        failHalfwayOnSlot1.set(true)
        err.set(null)
        controller.demoteToSlave('127.0.0.1', portB, { e -> err.set(e) })

        then: 'transition aborted and unfenced as SLAVE of A, slot 0 was rolled back, but slot 1 is permanently orphaned (upstreamSession == null)'
        def s0 = localPersist.oneSlot((short) 0)
        def s1 = localPersist.oneSlot((short) 1)
        println "[101.4] phase=${controller.currentTransitionState().phase()} fenced=${controller.isWriteFenced()} " +
                "role=${controller.role()} slot0.isAsSlave=${s0.isAsSlave()} slot1.isAsSlave=${s1.isAsSlave()} slot1.canRead=${s1.isCanRead()}"
        err.get() != null
        controller.currentTransitionState().phase() == RoleTransitionState.Phase.ABORTED
        !controller.isWriteFenced()
        controller.role() == RoleController.Role.SLAVE
        s0.isAsSlave()
        !s1.isAsSlave()
        s1.getUpstreamSession() == null
        !s1.isCanRead()

        cleanup:
        localPersist.oneSlot((short) 0).cleanUp()
        localPersist.oneSlot((short) 1).cleanUp()
        Consts.persistDir.deleteDir()
    }
}
