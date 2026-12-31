package io.velo.repl.v2

import java.lang.reflect.Modifier
import java.nio.charset.StandardCharsets
import java.nio.file.Path
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicReference
import java.util.function.BooleanSupplier
import java.util.function.LongSupplier

import io.activej.config.Config
import spock.lang.Specification
import spock.lang.TempDir

import io.velo.CompressedValue
import io.velo.KeyHash
import io.velo.ShardOwner
import io.velo.SnowFlake
import io.velo.VeloUserDataInSocket
import io.velo.persist.OneSlot
import io.velo.persist.Wal
import io.velo.repl.Repl
import io.velo.repl.v2.BinlogPayloadCodec.AclUpdatePayload
import io.velo.repl.v2.BinlogPayloadCodec.BigStringRefPayload
import io.velo.repl.v2.BinlogPayloadCodec.DictPayload
import io.velo.repl.v2.BinlogPayloadCodec.DynConfigPayload
import io.velo.repl.v2.BinlogPayloadCodec.FlushPayload
import io.velo.repl.v2.BinlogPayloadCodec.UpdateSeqPayload
import io.velo.repl.v2.BinlogPayloadCodec.WalPutPayload
import io.velo.repl.v2.BinlogPayloadCodec.WireBigChunkItem
import io.velo.repl.v2.BinlogPayloadCodec.WireRecordItem
import io.velo.repl.v2.DownstreamRegistry.Cancellable
import io.velo.repl.v2.DownstreamRegistry.DeferredResult
import io.velo.repl.v2.DownstreamRegistry.SyncResult
import io.velo.repl.v2.DownstreamRegistry.TimerScheduler
import io.velo.repl.v2.ReplPayloads.ByeAckPayload
import io.velo.repl.v2.ReplPayloads.ErrorPayload
import io.velo.repl.v2.ReplPayloads.FetchBatchPayload
import io.velo.repl.v2.ReplPayloads.FetchPayload
import io.velo.repl.v2.ReplPayloads.HelloPayload
import io.velo.repl.v2.ReplPayloads.HiMode
import io.velo.repl.v2.ReplPayloads.HiPayload
import io.velo.repl.v2.ReplPayloads.SnapshotDataPayload
import io.velo.repl.v2.ReplPayloads.SnapshotNextPayload

class DownstreamRegistryTest extends Specification {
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

    private SeqBinlog createBinlog(String name, long maxFileLength = 1024 * 1024L,
                                   int maxKeepFiles = 4, long initialReplId = 9001L) {
        def dir = tempDir.resolve(name).toFile()
        dir.mkdirs()
        return new SeqBinlog(SLOT, dir, maxFileLength, maxKeepFiles, initialReplId)
    }

    private static WalPutPayload makeWalPut(String key, long seq, String value) {
        def keyBytes = Wal.keyBytes(key)
        def keyHash = KeyHash.hash(keyBytes)
        def bucketIndex = KeyHash.bucketIndex(keyHash)
        def cv = new CompressedValue()
        cv.setSeq(seq)
        cv.setKeyHash(keyHash)
        cv.setExpireAt(CompressedValue.NO_EXPIRE)
        cv.setDictSeqOrSpType(CompressedValue.SP_TYPE_SHORT_STRING)
        cv.setCompressedData(value.getBytes(StandardCharsets.UTF_8))
        return new WalPutPayload(seq, bucketIndex, keyHash, CompressedValue.NO_EXPIRE,
                CompressedValue.SP_TYPE_SHORT_STRING, key, cv.encodeAsShortString(), false)
    }

    private static byte[] patternBytes(int length, int seed = 31) {
        def bytes = new byte[length]
        for (int i = 0; i < length; i++) {
            bytes[i] = (byte) ((i * seed + 7) & 0xff)
        }
        return bytes
    }

    static class FakeTimerTask implements Cancellable {
        final long delayMs
        final Runnable task
        boolean cancelled = false
        boolean fired = false

        FakeTimerTask(long delayMs, Runnable task) {
            this.delayMs = delayMs
            this.task = task
        }

        @Override
        void cancel() {
            cancelled = true
        }

        void fire() {
            if (!cancelled && !fired) {
                fired = true
                task.run()
            }
        }
    }

    static class FakeTimerScheduler implements TimerScheduler {
        final List<FakeTimerTask> scheduled = []

        @Override
        Cancellable schedule(long delayMs, Runnable task) {
            def t = new FakeTimerTask(delayMs, task)
            scheduled.add(t)
            return t
        }

        FakeTimerTask last() {
            return scheduled.isEmpty() ? null : scheduled.last()
        }
    }

    def 'test HELLO incompatible topology and not serving'() {
        given:
        def oneSlot = createIsolatedSlot('hello_incompat')
        def binlog = createBinlog('hello_incompat_binlog')
        def serving = new AtomicBoolean(true)
        def clock = new AtomicLong(1000L)
        def registry = new DownstreamRegistry(
                oneSlot, binlog, (short) 4,
                { serving.get() } as BooleanSupplier, { clock.get() } as LongSupplier, BigStringStaging.DEFAULT_CHUNK_SIZE)
        int buckets = oneSlot.getBucketsPerSlot()

        when: 'HELLO has mismatched slotNumber'
        def r1 = registry.handleHello(1L, new HelloPayload((short) 2, buckets, '127.0.0.1:7380', 0L, 0L))

        then:
        r1.type() == ReplMessageType.ERROR
        (r1.payload() as ErrorPayload).code() == ReplErrorCode.INCOMPATIBLE
        registry.sessionCount() == 0
        registry.getSession(1L) == null

        when: 'HELLO has mismatched bucketsPerSlot'
        def r2 = registry.handleHello(2L, new HelloPayload((short) 4, buckets + 1, '127.0.0.1:7380', 0L, 0L))

        then:
        r2.type() == ReplMessageType.ERROR
        (r2.payload() as ErrorPayload).code() == ReplErrorCode.INCOMPATIBLE
        registry.sessionCount() == 0

        when: 'HELLO arrives while serveSlot is false'
        serving.set(false)
        def r3 = registry.handleHello(3L, new HelloPayload((short) 4, buckets, '127.0.0.1:7380', 0L, 0L))

        then:
        r3.type() == ReplMessageType.ERROR
        (r3.payload() as ErrorPayload).code() == ReplErrorCode.NOT_SERVING
        registry.sessionCount() == 0

        cleanup:
        registry.cleanUp()
        binlog.cleanUp()
        oneSlot.cleanUp()
    }

    def 'test HELLO for a migration target that has not caught up yet is retryable'() {
        given:
        def persistDir = tempDir.resolve('hello_import_pending').toFile()
        persistDir.mkdirs()
        // the slot is a migration target: it has an upstream that has not caught up yet, so it does not
        // serve the slot to a downstream replica yet, but it will as soon as it catches up
        def caughtUp = new AtomicBoolean(false)
        def oneSlot = new OneSlot(SLOT, SLOT_NUMBER, new SnowFlake(1, 1), persistDir, Config.create()) {
            @Override
            boolean hasUpstream() { return true }

            @Override
            boolean hasCaughtUpUpstream() { return caughtUp.get() }
        }
        oneSlot.initFds()
        oneSlot.setOwner(ShardOwner.forTestThreadId(0, Thread.currentThread().threadId()))
        def binlog = createBinlog('hello_import_pending_binlog')
        def serving = new AtomicBoolean(false)
        def clock = new AtomicLong(1000L)
        def registry = new DownstreamRegistry(
                oneSlot, binlog, (short) 4,
                { serving.get() } as BooleanSupplier, { clock.get() } as LongSupplier, BigStringStaging.DEFAULT_CHUNK_SIZE)
        int buckets = oneSlot.getBucketsPerSlot()

        when: 'HELLO arrives while the slot is not served and the slot is importing but not caught up'
        def r = registry.handleHello(1L, new HelloPayload((short) 4, buckets, '127.0.0.1:7380', 0L, 0L))

        then: 'the master answers retryable, so the slave re-handshakes instead of losing the slot'
        r.type() == ReplMessageType.ERROR
        (r.payload() as ErrorPayload).code() == ReplErrorCode.RETRYABLE
        registry.sessionCount() == 0

        when: 'the slot has a caught-up upstream but is still not served (an inconsistent master)'
        caughtUp.set(true)
        def r2 = registry.handleHello(2L, new HelloPayload((short) 4, buckets, '127.0.0.1:7380', 0L, 0L))

        then: 'the master answers the fatal code, because the slot will not be served on a retry'
        r2.type() == ReplMessageType.ERROR
        (r2.payload() as ErrorPayload).code() == ReplErrorCode.NOT_SERVING

        cleanup:
        registry.cleanUp()
        binlog.cleanUp()
        oneSlot.cleanUp()
    }

    def 'test wait listener cancellation is owner thread confined'() {
        given:
        def oneSlot = createIsolatedSlot('wait_listener_owner_confined')
        def binlog = createBinlog('wait_listener_owner_confined_binlog')
        def serving = new AtomicBoolean(true)
        def clock = new AtomicLong(1000L)
        def registry = new DownstreamRegistry(
                oneSlot, binlog, (short) 4,
                { serving.get() } as BooleanSupplier, { clock.get() } as LongSupplier, BigStringStaging.DEFAULT_CHUNK_SIZE)

        when: 'two wait listeners are registered on the owner (test) thread'
        def ownerCancelled = registry.registerAckListener({})
        def foreignCancelled = registry.registerCloseListener({})

        then:
        registry.ackAndCloseListenerCount() == 2
        registry.foreignThreadCancelCount() == 0

        when: 'the first handle is cancelled on the owner thread'
        ownerCancelled.cancel()

        then: 'the owner-thread cancel is not counted as foreign'
        registry.ackAndCloseListenerCount() == 1
        registry.foreignThreadCancelCount() == 0

        when: 'the second handle is cancelled from a foreign thread, as a broken waiter would'
        def foreign = Thread.start { foreignCancelled.cancel() }
        foreign.join(5000L)

        then: 'the foreign-thread cancel is counted, so a race would be visible in tests'
        registry.ackAndCloseListenerCount() == 0
        registry.foreignThreadCancelCount() == 1

        cleanup:
        registry.cleanUp()
        binlog.cleanUp()
        oneSlot.cleanUp()
    }

    def 'test HELLO full snapshot triggers and SNAPSHOT_NEXT streaming lifecycle'() {
        given:
        def oneSlot = createIsolatedSlot('hello_snapshot')
        def binlog = createBinlog('hello_snapshot_binlog', 120L, 1, 7777L)
        def serving = new AtomicBoolean(true)
        def clock = new AtomicLong(2000L)
        def registry = new DownstreamRegistry(
                oneSlot, binlog, SLOT_NUMBER,
                { serving.get() } as BooleanSupplier, { clock.get() } as LongSupplier, BigStringStaging.DEFAULT_CHUNK_SIZE)
        int buckets = oneSlot.getBucketsPerSlot()

        // Put a key into oneSlot so snapshot has real data
        def key = 'snap:k1'
        def keyBytes = Wal.keyBytes(key)
        def keyHash = KeyHash.hash(keyBytes)
        def bucketIndex = KeyHash.bucketIndex(keyHash)
        def cv = new CompressedValue()
        cv.setSeq(10L)
        cv.setKeyHash(keyHash)
        cv.setExpireAt(CompressedValue.NO_EXPIRE)
        cv.setDictSeqOrSpType(CompressedValue.SP_TYPE_SHORT_STRING)
        cv.setCompressedData('hello-snapshot'.getBytes(StandardCharsets.UTF_8))
        oneSlot.put(key, bucketIndex, cv)

        // Append records so binlog rotates and earliestLsn > 0
        binlog.append(makeWalPut('k1', 1L, 'value-aaaaaaaaaaaaaaaaaaaaaaaaaaaa').toRecord())
        binlog.append(makeWalPut('k2', 2L, 'value-bbbbbbbbbbbbbbbbbbbbbbbbbbbb').toRecord())
        binlog.append(makeWalPut('k3', 3L, 'value-cccccccccccccccccccccccccccc').toRecord())
        assert binlog.earliestLsn() > 0L

        when: 'fresh slave (savedReplId == 0) sends HELLO'
        def hiFresh = registry.handleHello(10L, new HelloPayload(SLOT_NUMBER, buckets, '10.0.0.1:7380', 0L, 0L))

        then:
        hiFresh.type() == ReplMessageType.HI
        def pFresh = hiFresh.payload() as HiPayload
        pFresh.mode() == HiMode.FULL_SNAPSHOT
        pFresh.replId() == 7777L
        pFresh.baseLsn() == binlog.headLsn()
        pFresh.headLsn() == binlog.headLsn()
        pFresh.serveSlot()
        !pFresh.masterReadonly()
        registry.getSession(10L).isInSnapshot()
        registry.getSession(10L).ackedLsn() == 0L
        registry.getSession(10L).toString().contains('sessionId=10')
        registry.getSession(10L).toString().contains('10.0.0.1:7380')

        when: 'slave with mismatched replId sends HELLO'
        def hiWrongRepl = registry.handleHello(11L, new HelloPayload(SLOT_NUMBER, buckets, '10.0.0.2:7380', 1234L, binlog.headLsn()))

        then:
        (hiWrongRepl.payload() as HiPayload).mode() == HiMode.FULL_SNAPSHOT

        when: 'slave with expired savedLsn (< earliestLsn) sends HELLO'
        def hiExpired = registry.handleHello(12L, new HelloPayload(SLOT_NUMBER, buckets, '10.0.0.3:7380', 7777L, 0L))

        then:
        (hiExpired.payload() as HiPayload).mode() == HiMode.FULL_SNAPSHOT

        when: 'slave with savedLsn > headLsn sends HELLO'
        def hiAhead = registry.handleHello(13L, new HelloPayload(SLOT_NUMBER, buckets, '10.0.0.4:7380', 7777L, binlog.headLsn() + 100L))

        then:
        (hiAhead.payload() as HiPayload).mode() == HiMode.FULL_SNAPSHOT

        when: 'streaming SNAPSHOT_NEXT for session 10 until done == true'
        clock.set(2500L)
        def allItems = []
        boolean done = false
        int rounds = 0
        while (!done && rounds < 20) {
            def reply = registry.handleSnapshotNext(10L, new SnapshotNextPayload(4096))
            assert reply.type() == ReplMessageType.SNAPSHOT_DATA
            def snapPayload = reply.payload() as SnapshotDataPayload
            def batch = SnapshotItem.SnapshotBatch.decode(snapPayload.batchBytes())
            allItems.addAll(batch.items())
            done = snapPayload.done()
            assert batch.done() == done
            rounds++
        }

        then:
        done
        !registry.getSession(10L).isInSnapshot()
        registry.getSession(10L).lastActiveMs() == 2500L
        allItems.any { it instanceof SnapshotItem.KvEntryItem && (it as SnapshotItem.KvEntryItem).key() == key }

        when: 'calling SNAPSHOT_NEXT after snapshot already finished'
        def afterDone = registry.handleSnapshotNext(10L, new SnapshotNextPayload(4096))

        then:
        afterDone.type() == ReplMessageType.ERROR
        (afterDone.payload() as ErrorPayload).code() == ReplErrorCode.INTERNAL

        when: 'calling SNAPSHOT_NEXT for unknown session'
        def unknownSnap = registry.handleSnapshotNext(999L, new SnapshotNextPayload(4096))

        then:
        unknownSnap.type() == ReplMessageType.ERROR
        (unknownSnap.payload() as ErrorPayload).code() == ReplErrorCode.RETRYABLE

        when: 'calling SNAPSHOT_NEXT when serveSlot becomes false'
        serving.set(false)
        def notServingSnap = registry.handleSnapshotNext(11L, new SnapshotNextPayload(4096))

        then:
        notServingSnap.type() == ReplMessageType.ERROR
        (notServingSnap.payload() as ErrorPayload).code() == ReplErrorCode.NOT_SERVING
        registry.getSession(11L) == null

        cleanup:
        registry.cleanUp()
        binlog.cleanUp()
        oneSlot.cleanUp()
    }

    def 'test HELLO incremental mode WAIT wakeup and duplicate announce addr coexistence'() {
        given:
        def oneSlot = createIsolatedSlot('hello_inc')
        def binlog = createBinlog('hello_inc_binlog', 1024 * 1024L, 4, 8888L)
        def clock = new AtomicLong(3000L)
        def registry = new DownstreamRegistry(
                oneSlot, binlog, SLOT_NUMBER,
                { true } as BooleanSupplier, { clock.get() } as LongSupplier, BigStringStaging.DEFAULT_CHUNK_SIZE)
        int buckets = oneSlot.getBucketsPerSlot()

        long lsn1 = binlog.append(makeWalPut('k1', 1L, 'v1').toRecord())
        long lsn2 = binlog.append(makeWalPut('k2', 2L, 'v2').toRecord())

        def ackFired = new AtomicInteger(0)
        registry.registerAckListener({ ackFired.incrementAndGet() })

        when: 'slave reconnects incrementally with savedReplId == replId and earliestLsn <= savedLsn <= headLsn'
        def hi1 = registry.handleHello(101L, new HelloPayload(SLOT_NUMBER, buckets, '127.0.0.1:7380', 8888L, lsn1))

        then:
        hi1.type() == ReplMessageType.HI
        def p1 = hi1.payload() as HiPayload
        p1.mode() == HiMode.INCREMENTAL
        p1.replId() == 8888L
        p1.baseLsn() == lsn1
        p1.headLsn() == lsn2
        !registry.getSession(101L).isInSnapshot()
        registry.getSession(101L).ackedLsn() == lsn1
        ackFired.get() == 1

        when: 'a second session from the EXACT SAME announceAddr connects with a different sessionId'
        def hi2 = registry.handleHello(102L, new HelloPayload(SLOT_NUMBER, buckets, '127.0.0.1:7380', 8888L, lsn2))

        then:
        hi2.type() == ReplMessageType.HI
        registry.sessionCount() == 2
        registry.getSession(101L) != null
        registry.getSession(102L) != null
        registry.getSession(101L).announceAddr() == '127.0.0.1:7380'
        registry.getSession(102L).announceAddr() == '127.0.0.1:7380'
        registry.getSession(101L).ackedLsn() == lsn1
        registry.getSession(102L).ackedLsn() == lsn2
        registry.sessionsSnapshot().size() == 2

        when: 'same sessionId sends HELLO again while having a parked FETCH waiter'
        def scheduler = new FakeTimerScheduler()
        def parked = registry.handleFetch(102L, new FetchPayload(lsn2, 4096, 1000), scheduler) as DeferredResult
        def timerBefore = scheduler.last()
        def hiReplaced = registry.handleHello(102L, new HelloPayload(SLOT_NUMBER, buckets, '127.0.0.1:7380', 0L, 0L))

        then:
        hiReplaced.type() == ReplMessageType.HI
        (hiReplaced.payload() as HiPayload).mode() == HiMode.FULL_SNAPSHOT
        timerBefore.cancelled
        parked.future().isDone()
        parked.future().get().type() == ReplMessageType.ERROR
        binlog.parkedWaiterCount() == 0
        registry.sessionCount() == 2

        cleanup:
        registry.cleanUp()
        binlog.cleanUp()
        oneSlot.cleanUp()
    }

    def 'test FETCH synchronous paths and record types'() {
        given:
        def oneSlot = createIsolatedSlot('fetch_sync')
        def binlog = createBinlog('fetch_sync_binlog', 160L, 2, 5555L)
        def serving = new AtomicBoolean(true)
        def clock = new AtomicLong(4000L)
        def registry = new DownstreamRegistry(
                oneSlot, binlog, SLOT_NUMBER,
                { serving.get() } as BooleanSupplier, { clock.get() } as LongSupplier, BigStringStaging.DEFAULT_CHUNK_SIZE)
        int buckets = oneSlot.getBucketsPerSlot()
        def scheduler = new FakeTimerScheduler()

        // Unknown session -> retryable: the slave re-handshakes instead of losing the slot
        when:
        def unknownRes = registry.handleFetch(999L, new FetchPayload(0L, 4096, 0), scheduler) as SyncResult

        then:
        unknownRes.reply().type() == ReplMessageType.ERROR
        (unknownRes.reply().payload() as ErrorPayload).code() == ReplErrorCode.RETRYABLE

        when: 'register session and append diverse record types'
        registry.handleHello(1L, new HelloPayload(SLOT_NUMBER, buckets, '127.0.0.1:7381', 5555L, 0L))
        binlog.append(makeWalPut('k1', 1L, 'v1-data').toRecord())
        binlog.append(new DictPayload('user:', 42, 'dict-data'.getBytes(StandardCharsets.UTF_8)).toRecord())
        binlog.append(new DynConfigPayload('readonly', 'false').toRecord())
        binlog.append(new AclUpdatePayload('acl setuser alice on').toRecord())
        binlog.append(FlushPayload.INSTANCE.toRecord())
        long head = binlog.append(new UpdateSeqPayload(100L, 1700000000L).toRecord())

        and: 'FETCH from earliestLsn synchronously'
        long startLsn = binlog.earliestLsn()
        def res = registry.handleFetch(1L, new FetchPayload(startLsn, 64 * 1024, 1000), scheduler) as SyncResult

        then:
        res.reply().type() == ReplMessageType.FETCH_BATCH
        def batch = res.reply().payload() as FetchBatchPayload
        batch.replId() == 5555L
        batch.headLsn() == head
        batch.nextLsn() == head
        batch.serveSlot()
        !batch.masterReadonly()
        scheduler.scheduled.isEmpty()
        binlog.parkedWaiterCount() == 0

        and: 'decoded wire items match appended records'
        def items = BinlogPayloadCodec.decodeWireItems(batch.recordBytes())
        items.size() >= 1
        items.every { it instanceof WireRecordItem }
        (items.last() as WireRecordItem).type() == SeqBinlogRecord.Type.UPDATE_SEQ

        when: 'FETCH at headLsn with waitMs == 0 returns immediate empty FETCH_BATCH'
        def emptyRes = registry.handleFetch(1L, new FetchPayload(head, 4096, 0), scheduler) as SyncResult

        then:
        emptyRes.reply().type() == ReplMessageType.FETCH_BATCH
        def emptyBatch = emptyRes.reply().payload() as FetchBatchPayload
        emptyBatch.nextLsn() == head
        emptyBatch.headLsn() == head
        emptyBatch.recordBytes().length == 0
        registry.getSession(1L).ackedLsn() == head
        scheduler.scheduled.isEmpty()

        when: 'FETCH with fromLsn > headLsn returns REPLID_MISMATCH and does not advance ackedLsn'
        def aheadRes = registry.handleFetch(1L, new FetchPayload(head + 50L, 4096, 0), scheduler) as SyncResult

        then:
        aheadRes.reply().type() == ReplMessageType.ERROR
        (aheadRes.reply().payload() as ErrorPayload).code() == ReplErrorCode.REPLID_MISMATCH
        registry.getSession(1L).ackedLsn() == head

        when: 'FETCH with fromLsn < earliestLsn returns LSN_EXPIRED'
        // Append enough to force rotation beyond maxKeepFiles=2 so earliestLsn > 0
        for (int i = 0; i < 6; i++) {
            binlog.append(makeWalPut("pad:$i", 10L + i, 'x' * 60).toRecord())
        }
        assert binlog.earliestLsn() > 0L
        def expiredRes = registry.handleFetch(1L, new FetchPayload(0L, 4096, 0), scheduler) as SyncResult

        then:
        expiredRes.reply().type() == ReplMessageType.ERROR
        (expiredRes.reply().payload() as ErrorPayload).code() == ReplErrorCode.LSN_EXPIRED

        when: 'FETCH when serveSlot == false returns FETCH_BATCH with serveSlot == false'
        serving.set(false)
        def notServingRes = registry.handleFetch(1L, new FetchPayload(binlog.headLsn(), 4096, 1000), scheduler) as SyncResult

        then:
        notServingRes.reply().type() == ReplMessageType.FETCH_BATCH
        def nsBatch = notServingRes.reply().payload() as FetchBatchPayload
        !nsBatch.serveSlot()
        nsBatch.recordBytes().length == 0
        scheduler.scheduled.isEmpty()

        cleanup:
        registry.cleanUp()
        binlog.cleanUp()
        oneSlot.cleanUp()
    }

    def 'test FETCH inline big string expansion and stale ref skipping'() {
        given:
        def oneSlot = createIsolatedSlot('fetch_bigstring')
        def binlog = createBinlog('fetch_bigstring_binlog', 1024 * 1024L, 4, 6666L)
        def registry = new DownstreamRegistry(
                oneSlot, binlog, SLOT_NUMBER,
                { true } as BooleanSupplier, { 5000L } as LongSupplier, BigStringStaging.DEFAULT_CHUNK_SIZE)
        int buckets = oneSlot.getBucketsPerSlot()
        registry.handleHello(1L, new HelloPayload(SLOT_NUMBER, buckets, '127.0.0.1:7382', 6666L, 0L))

        // 600 KB big string -> 256K + 256K + 88K = 3 chunks
        def bigKey = 'big:600k'
        def bigKeyHash = KeyHash.hash(Wal.keyBytes(bigKey))
        def bigBucket = KeyHash.bucketIndex(bigKeyHash)
        long bigUuid = 10001L
        def bigBytes = patternBytes(600 * 1024, 29)
        assert oneSlot.getBigStringFiles().writeBigStringBytes(bigUuid, bigBucket, bigKeyHash, bigBytes)

        def bigRef = new BigStringRefPayload(bigUuid, 1L, bigBucket, bigKeyHash,
                CompressedValue.NO_EXPIRE, CompressedValue.SP_TYPE_BIG_STRING, bigKey, 'cv-meta-600k'.getBytes(StandardCharsets.UTF_8))
        long lsnAfterBig = binlog.append(bigRef.toRecord())

        // 0-byte big string -> 1 empty chunk
        def emptyKey = 'big:empty'
        def emptyKeyHash = KeyHash.hash(Wal.keyBytes(emptyKey))
        def emptyBucket = KeyHash.bucketIndex(emptyKeyHash)
        long emptyUuid = 10002L
        assert oneSlot.getBigStringFiles().writeBigStringBytes(emptyUuid, emptyBucket, emptyKeyHash, new byte[0])
        def emptyRef = new BigStringRefPayload(emptyUuid, 2L, emptyBucket, emptyKeyHash,
                CompressedValue.NO_EXPIRE, CompressedValue.SP_TYPE_BIG_STRING, emptyKey, 'cv-meta-0'.getBytes(StandardCharsets.UTF_8))
        long lsnAfterEmpty = binlog.append(emptyRef.toRecord())

        when: 'FETCH reads 600 KB big string ref and 0-byte big string ref'
        def res = registry.handleFetch(1L, new FetchPayload(0L, 1024 * 1024, 0), new FakeTimerScheduler()) as SyncResult

        then:
        res.reply().type() == ReplMessageType.FETCH_BATCH
        def batch = res.reply().payload() as FetchBatchPayload
        batch.nextLsn() == lsnAfterEmpty
        def items = BinlogPayloadCodec.decodeWireItems(batch.recordBytes())
        // 3 chunks + 1 BIG_STRING_REF + 1 empty chunk + 1 BIG_STRING_REF = 6 wire items
        items.size() == 6

        and: '600 KB big string is expanded into 256K + 256K + 88K chunks followed by BIG_STRING_REF'
        def c0 = items[0] as WireBigChunkItem
        def c1 = items[1] as WireBigChunkItem
        def c2 = items[2] as WireBigChunkItem
        def rBig = items[3] as WireRecordItem
        c0.uuid() == bigUuid
        c0.totalLen() == 600 * 1024
        c0.offset() == 0
        c0.bytes().length == 256 * 1024
        c1.offset() == 256 * 1024
        c1.bytes().length == 256 * 1024
        c2.offset() == 512 * 1024
        c2.bytes().length == 88 * 1024
        rBig.type() == SeqBinlogRecord.Type.BIG_STRING_REF
        BigStringRefPayload.decode(rBig.payload()).uuid() == bigUuid

        and: 'reassembled bytes match original 600 KB payload byte-for-byte'
        def reassembled = new ByteArrayOutputStream(600 * 1024)
        reassembled.write(c0.bytes())
        reassembled.write(c1.bytes())
        reassembled.write(c2.bytes())
        reassembled.toByteArray() == bigBytes

        and: '0-byte big string emits 1 empty chunk followed by BIG_STRING_REF'
        def cEmpty = items[4] as WireBigChunkItem
        def rEmpty = items[5] as WireRecordItem
        cEmpty.uuid() == emptyUuid
        cEmpty.totalLen() == 0
        cEmpty.offset() == 0
        cEmpty.bytes().length == 0
        rEmpty.type() == SeqBinlogRecord.Type.BIG_STRING_REF

        when: 'a stale BIG_STRING_REF whose backing file was deleted is appended'
        def staleKey = 'big:stale'
        def staleKeyHash = KeyHash.hash(Wal.keyBytes(staleKey))
        def staleBucket = KeyHash.bucketIndex(staleKeyHash)
        long staleUuid = 10003L
        assert oneSlot.getBigStringFiles().writeBigStringBytes(staleUuid, staleBucket, staleKeyHash, 'will-be-deleted'.getBytes(StandardCharsets.UTF_8))
        assert oneSlot.getBigStringFiles().deleteBigStringFileIfExist(staleUuid, staleBucket, staleKeyHash)
        def staleRef = new BigStringRefPayload(staleUuid, 3L, staleBucket, staleKeyHash,
                CompressedValue.NO_EXPIRE, CompressedValue.SP_TYPE_BIG_STRING, staleKey, 'cv-stale'.getBytes(StandardCharsets.UTF_8))
        long lsnAfterStale = binlog.append(staleRef.toRecord())

        def staleRes = registry.handleFetch(1L, new FetchPayload(lsnAfterEmpty, 1024 * 1024, 0), new FakeTimerScheduler()) as SyncResult

        then: 'stale record is skipped cleanly while nextLsn STILL advances past it'
        staleRes.reply().type() == ReplMessageType.FETCH_BATCH
        def staleBatch = staleRes.reply().payload() as FetchBatchPayload
        staleBatch.nextLsn() == lsnAfterStale
        staleBatch.nextLsn() > lsnAfterEmpty
        staleBatch.recordBytes().length == 0

        cleanup:
        registry.cleanUp()
        binlog.cleanUp()
        oneSlot.cleanUp()
    }

    /** Writes a big-string file and appends its {@code BIG_STRING_REF} record; returns the appended record. */
    private static SeqBinlogRecord appendBigStringRef(OneSlot oneSlot, SeqBinlog binlog, String key, long uuid, byte[] bytes) {
        def keyBytes = Wal.keyBytes(key)
        def keyHash = KeyHash.hash(keyBytes)
        def bucketIndex = KeyHash.bucketIndex(keyHash)
        assert oneSlot.getBigStringFiles().writeBigStringBytes(uuid, bucketIndex, keyHash, bytes)
        def ref = new BigStringRefPayload(uuid, 1L, bucketIndex, keyHash,
                CompressedValue.NO_EXPIRE, CompressedValue.SP_TYPE_BIG_STRING, key,
                'cv-meta'.getBytes(StandardCharsets.UTF_8))
        binlog.append(ref.toRecord())
        return ref.toRecord()
    }

    /** The {@code BIG_STRING_REF} record items of a batch, in wire order. */
    private static List<WireRecordItem> bigStringRefItems(FetchBatchPayload batch) {
        def refs = []
        for (def item : BinlogPayloadCodec.decodeWireItems(batch.recordBytes())) {
            if (item instanceof WireRecordItem) {
                def rec = (WireRecordItem) item
                if (rec.type() == SeqBinlogRecord.Type.BIG_STRING_REF) {
                    refs.add(rec)
                }
            }
        }
        return refs
    }

    /** The big-string chunk items of a batch, in wire order. */
    private static List<WireBigChunkItem> bigChunkItems(FetchBatchPayload batch) {
        def chunks = []
        for (def item : BinlogPayloadCodec.decodeWireItems(batch.recordBytes())) {
            if (item instanceof WireBigChunkItem) {
                chunks.add((WireBigChunkItem) item)
            }
        }
        return chunks
    }

    def 'test a downstream session is bound to the repl id of its HELLO after a rebase it is not a caught up replica and its stale FETCH answers REPLID_MISMATCH'() {
        given: 'a serving slot with its own binlog and registry (the production wiring), ~120 KiB of stream history, and one replica caught up on it'
        def oneSlot = createIsolatedSlot('session_replid')
        def binlog = oneSlot.seqBinlog
        def registry = oneSlot.downstreamRegistry
        long replId0 = binlog.replId()
        registry.handleHello(7L, new HelloPayload(SLOT_NUMBER, oneSlot.bucketsPerSlot, '10.0.0.7:1', replId0, 0L))
        for (int i in 0..<20) {
            binlog.append(makeWalPut("k:pre:$i", 1L + i, 'p' * 6000).toRecord())
        }
        long head = binlog.headLsn()
        def res = registry.handleFetch(7L, new FetchPayload(0L, 1024 * 1024, 0), new FakeTimerScheduler()) as SyncResult
        // the replica acks the batch with its next FETCH, from nextLsn == head
        def caughtUp = registry.handleFetch(7L, new FetchPayload(head, 4096, 0), new FakeTimerScheduler()) as SyncResult

        expect: 'the session carries the replId it was created under, and counts as caught up'
        (res.reply().payload() as FetchBatchPayload).nextLsn() == head
        (caughtUp.reply().payload() as FetchBatchPayload).recordBytes().length == 0
        registry.getSession(7L).replId() == replId0
        registry.getSession(7L).ackedLsn() == head
        registry.replicasAtOrAbove(head) == ['10.0.0.7:1'] as Set
        oneSlot.downstreamAllCaughtUp()

        when: 'the binlog is rebased (promotion / post-snapshot rebase) and a record lands on the new stream, before the replica sends anything'
        binlog.rebase(8888L)
        binlog.append(makeWalPut('k:2', 2L, 'v2').toRecord())
        long newHead = binlog.headLsn()

        then: 'the session is still registered with its stale ackedLsn but is bound to the old replId: not a caught-up replica, not caught up for the gate'
        registry.getSession(7L) != null
        registry.getSession(7L).replId() == replId0
        registry.getSession(7L).replId() != binlog.replId()
        registry.getSession(7L).ackedLsn() == head
        newHead < head
        registry.replicasAtOrAbove(newHead).isEmpty()
        oneSlot.hasDownstream()
        !oneSlot.downstreamAllCaughtUp()

        when: 'the new stream grows past the stale ackedLsn and the stale FETCH finally arrives'
        for (int i in 0..<20) {
            binlog.append(makeWalPut("k:big:$i", 10L + i, 'z' * 6000).toRecord())
        }
        assert binlog.headLsn() > head
        def ackFired = new AtomicInteger(0)
        def listener = registry.registerAckListener({ ackFired.incrementAndGet() } as Runnable)
        def stale = registry.handleFetch(7L, new FetchPayload(head, 4096, 0), new FakeTimerScheduler()) as SyncResult
        listener.cancel()

        then: 'REPLID_MISMATCH - the replica re-handshakes - with no ack of the stale LSN and the stale session dropped'
        stale.reply().type() == ReplMessageType.ERROR
        def staleErr = stale.reply().payload() as ErrorPayload
        staleErr.code() == ReplErrorCode.REPLID_MISMATCH
        ackFired.get() == 0
        registry.getSession(7L) == null
        registry.sessionCount() == 0
        registry.replicasAtOrAbove(newHead).isEmpty()

        when: 'the replica re-handshakes under the current replId, caught up to the new head'
        def hi = registry.handleHello(7L, new HelloPayload(SLOT_NUMBER, oneSlot.bucketsPerSlot, '10.0.0.7:1', 8888L, binlog.headLsn()))

        then: 'it is bound to the new replId and counted again'
        (hi.payload() as HiPayload).mode() == HiMode.INCREMENTAL
        registry.getSession(7L).replId() == 8888L
        registry.replicasAtOrAbove(binlog.headLsn()) == ['10.0.0.7:1'] as Set
        oneSlot.downstreamAllCaughtUp()

        cleanup:
        registry.cleanUp()
        binlog.cleanUp()
        oneSlot.cleanUp()
    }

    def 'test FETCH bounds the expanded big string wire size to max bytes and advances next lsn over the included records only'() {
        given: 'a serving slot with its own binlog and registry (the production wiring of OneSlot.initFds) and one incremental replica session'
        def oneSlot = createIsolatedSlot('fetch_budget_burst')
        def binlog = oneSlot.seqBinlog
        def registry = oneSlot.downstreamRegistry
        int maxBytes = UpstreamSession.DEFAULT_FETCH_MAX_BYTES
        int bigLen = CompressedValue.VALUE_MAX_LENGTH
        // one whole big-string unit on the wire = the value in chunks + the ref record + a few hundred bytes of framing
        int unitOverhead = 1024
        registry.handleHello(1L, new HelloPayload(SLOT_NUMBER, oneSlot.bucketsPerSlot, '127.0.0.1:7382', binlog.replId(), 0L))

        when: '70 keys of 1 MiB (the largest value SET accepts) are written while the replica is not fetching - a few KiB of BIG_STRING_REF on disk'
        def records = (0..<70).collect { int i -> appendBigStringRef(oneSlot, binlog, "big:$i", 20_000L + i, new byte[bigLen]) }
        long onDisk = binlog.headLsn()
        def res = registry.handleFetch(1L, new FetchPayload(0L, maxBytes, 0), null) as SyncResult
        def batch = res.reply().payload() as FetchBatchPayload

        then: 'one batch carries one whole big string, not 70 MiB, and the frame is legal'
        res.reply().type() == ReplMessageType.FETCH_BATCH
        onDisk < 16 * 1024L
        batch.recordBytes().length > bigLen
        batch.recordBytes().length <= maxBytes + unitOverhead
        Repl.reply(1L, SLOT, res.reply().type(), res.reply().payload()).buffer() != null
        bigStringRefItems(batch)*.payload() == [records[0].payload()]
        and: 'nextLsn advanced over the on-disk bytes of that one record only'
        batch.nextLsn() == records[0].encodedLength()
        batch.headLsn() == onDisk

        when: 'the replica keeps fetching from nextLsn until it reaches the head'
        def wireSizes = [batch.recordBytes().length]
        def refCounts = [bigStringRefItems(batch).size()]
        def uuids = [BigStringRefPayload.decode(records[0].payload()).uuid()]
        long from = batch.nextLsn()
        int batches = 1
        while (from < onDisk) {
            def next = registry.handleFetch(1L, new FetchPayload(from, maxBytes, 0), null) as SyncResult
            def b = next.reply().payload() as FetchBatchPayload
            Repl.reply(1L, SLOT, next.reply().type(), next.reply().payload()).buffer()
            def refs = bigStringRefItems(b)
            wireSizes << b.recordBytes().length
            refCounts << refs.size()
            uuids << BigStringRefPayload.decode(refs[0].payload()).uuid()
            from = b.nextLsn()
            batches++
        }

        then: 'every big string arrives whole in its own batch, in order, each frame legal - no stall'
        batches == 70
        from == onDisk
        refCounts.every { it == 1 }
        uuids == (0..<70).collect { int i -> 20_000L + i }
        wireSizes.every { it > bigLen && it <= maxBytes + unitOverhead }

        when: 'the replica reconnects with its unchanged checkpoint: HELLO INCREMENTAL, then FETCH from the same LSN'
        def hi = registry.handleHello(1L, new HelloPayload(SLOT_NUMBER, oneSlot.bucketsPerSlot, '127.0.0.1:7382', binlog.replId(), 0L))
        def again = registry.handleFetch(1L, new FetchPayload(0L, maxBytes, 0), null) as SyncResult

        then: 'the same bounded, serialisable batch again'
        (hi.payload() as HiPayload).mode() == HiMode.INCREMENTAL
        int wireAgain = ((again.reply().payload() as FetchBatchPayload).recordBytes().length)
        wireAgain == wireSizes[0]
        Repl.reply(1L, SLOT, again.reply().type(), again.reply().payload()).buffer() != null

        cleanup:
        registry.cleanUp()
        binlog.cleanUp()
        oneSlot.cleanUp()
    }

    def 'test FETCH budget keeps a big string unit whole never splits its chunks and consumes stale refs'() {
        given: 'a serving slot with 300 KiB big strings (256K + 44K = 2 chunks each) and a 500 KiB budget'
        def oneSlot = createIsolatedSlot('fetch_budget_mixed')
        def binlog = oneSlot.seqBinlog
        def registry = oneSlot.downstreamRegistry
        int maxBytes = 500 * 1024
        int bigLen = 300 * 1024
        registry.handleHello(1L, new HelloPayload(SLOT_NUMBER, oneSlot.bucketsPerSlot, '127.0.0.1:7382', binlog.replId(), 0L))

        when: 'the binlog holds [small put, big 1, big 2, small put]'
        binlog.append(makeWalPut('k:a', 1L, 'a').toRecord())
        def big1 = appendBigStringRef(oneSlot, binlog, 'big:1', 30_001L, new byte[bigLen])
        long lsnAfterBig1 = binlog.headLsn()
        def big2 = appendBigStringRef(oneSlot, binlog, 'big:2', 30_002L, new byte[bigLen])
        binlog.append(makeWalPut('k:b', 2L, 'b').toRecord())
        long head = binlog.headLsn()

        then: 'on disk all four records fit the budget many times over'
        head < maxBytes

        when: 'FETCH from 0'
        def first = (registry.handleFetch(1L, new FetchPayload(0L, maxBytes, 0), null) as SyncResult).reply().payload() as FetchBatchPayload

        then: 'the batch stops before big 2 - [small put, big 1] - and nextLsn is the on-disk LSN after big 1'
        first.headLsn() == head
        first.nextLsn() == lsnAfterBig1
        def items1 = BinlogPayloadCodec.decodeWireItems(first.recordBytes())
        items1.size() == 4
        (items1[0] as WireRecordItem).type() == SeqBinlogRecord.Type.WAL_PUT
        def chunks1 = bigChunkItems(first)
        chunks1*.offset() == [0, 256 * 1024]
        chunks1*.bytes().length == [256 * 1024, 44 * 1024]
        chunks1*.uuid() == [30_001L, 30_001L]
        BigStringRefPayload.decode((items1[3] as WireRecordItem).payload()).uuid() == 30_001L

        when: 'FETCH from nextLsn'
        def second = (registry.handleFetch(1L, new FetchPayload(first.nextLsn(), maxBytes, 0), null) as SyncResult).reply().payload() as FetchBatchPayload

        then: 'the batch is [big 2, small put] and reaches the head'
        second.nextLsn() == head
        def items2 = BinlogPayloadCodec.decodeWireItems(second.recordBytes())
        items2.size() == 4
        (items2[2] as WireRecordItem).payload() == big2.payload()
        BigStringRefPayload.decode(big2.payload()).uuid() == 30_002L
        (items2[3] as WireRecordItem).type() == SeqBinlogRecord.Type.WAL_PUT

        when: 'a new binlog holds [big 1, stale ref (file gone), big 2] with 1 MiB values, the budget leaves room for one more record but not for one more big string, and the stale file is deleted'
        def oneSlot2 = createIsolatedSlot('fetch_budget_stale')
        def binlog2 = oneSlot2.seqBinlog
        def registry2 = oneSlot2.downstreamRegistry
        int budget = UpstreamSession.DEFAULT_FETCH_MAX_BYTES + 1024
        int big = CompressedValue.VALUE_MAX_LENGTH
        registry2.handleHello(1L, new HelloPayload(SLOT_NUMBER, oneSlot2.bucketsPerSlot, '127.0.0.1:7382', binlog2.replId(), 0L))
        def sBig1 = appendBigStringRef(oneSlot2, binlog2, 'sbig:1', 40_001L, new byte[big])
        long lsnAfterSBig1 = binlog2.headLsn()
        def stale = appendBigStringRef(oneSlot2, binlog2, 'sbig:stale', 40_002L, new byte[16])
        assert oneSlot2.getBigStringFiles().deleteBigStringFileIfExist(40_002L,
                KeyHash.bucketIndex(KeyHash.hash(Wal.keyBytes('sbig:stale'))), KeyHash.hash(Wal.keyBytes('sbig:stale')))
        long lsnAfterStale = binlog2.headLsn()
        appendBigStringRef(oneSlot2, binlog2, 'sbig:2', 40_003L, new byte[big])
        long head2 = binlog2.headLsn()
        def sFirst = (registry2.handleFetch(1L, new FetchPayload(0L, budget, 0), null) as SyncResult).reply().payload() as FetchBatchPayload

        then: 'the first batch is big 1 whole, the stale ref is consumed (nothing on the wire for it), and it stops before big 2'
        sFirst.nextLsn() == lsnAfterStale
        sFirst.recordBytes().length <= budget + 1024
        bigStringRefItems(sFirst)*.payload() == [sBig1.payload()]
        bigChunkItems(sFirst)*.bytes().length == [256 * 1024] * 4

        when: 'FETCH from nextLsn: big 2 follows whole'
        def sSecond = (registry2.handleFetch(1L, new FetchPayload(sFirst.nextLsn(), budget, 0), null) as SyncResult).reply().payload() as FetchBatchPayload

        then: 'the batch carries big 2 whole and reaches the head'
        lsnAfterStale - lsnAfterSBig1 == stale.encodedLength()
        sSecond.nextLsn() == head2
        bigStringRefItems(sSecond).size() == 1
        BigStringRefPayload.decode(bigStringRefItems(sSecond)[0].payload()).uuid() == 40_003L
        bigChunkItems(sSecond)*.bytes().length == [256 * 1024] * 4

        cleanup:
        registry.cleanUp()
        binlog.cleanUp()
        oneSlot.cleanUp()
        registry2.cleanUp()
        binlog2.cleanUp()
        oneSlot2.cleanUp()
    }

    def 'test FETCH long poll parking immediate wakeup replacement and timeout'() {
        given:
        def oneSlot = createIsolatedSlot('fetch_longpoll')
        def binlog = createBinlog('fetch_longpoll_binlog', 1024 * 1024L, 4, 4444L)
        def serving = new AtomicBoolean(true)
        def registry = new DownstreamRegistry(
                oneSlot, binlog, SLOT_NUMBER,
                { serving.get() } as BooleanSupplier, { 6000L } as LongSupplier, BigStringStaging.DEFAULT_CHUNK_SIZE)
        int buckets = oneSlot.getBucketsPerSlot()
        def scheduler = new FakeTimerScheduler()
        registry.handleHello(1L, new HelloPayload(SLOT_NUMBER, buckets, '127.0.0.1:7383', 4444L, 0L))

        when: 'FETCH arrives at headLsn with waitMs == 1000'
        def r1 = registry.handleFetch(1L, new FetchPayload(0L, 4096, 1000), scheduler)

        then:
        r1 instanceof DeferredResult
        def f1 = (r1 as DeferredResult).future()
        !f1.isDone()
        scheduler.scheduled.size() == 1
        scheduler.last().delayMs == 1000L
        !scheduler.last().cancelled
        binlog.parkedWaiterCount() == 1
        registry.pendingFetchCount() == 1
        registry.getSession(1L).hasPendingWaiter()

        when: 'binlog.append is called while parked'
        def timer1 = scheduler.last()
        long lsn1 = binlog.append(makeWalPut('wake:k1', 1L, 'wake-val').toRecord())

        then: 'future completes immediately with FETCH_BATCH and timer is cancelled'
        f1.isDone()
        timer1.cancelled
        binlog.parkedWaiterCount() == 0
        registry.pendingFetchCount() == 0
        !registry.getSession(1L).hasPendingWaiter()
        def reply1 = f1.get()
        reply1.type() == ReplMessageType.FETCH_BATCH
        def batch1 = reply1.payload() as FetchBatchPayload
        batch1.nextLsn() == lsn1
        batch1.headLsn() == lsn1
        def items1 = BinlogPayloadCodec.decodeWireItems(batch1.recordBytes())
        items1.size() == 1
        WalPutPayload.decode((items1[0] as WireRecordItem).payload()).key() == 'wake:k1'

        when: 'FETCH parks again and timer expires before any write'
        def r2 = registry.handleFetch(1L, new FetchPayload(lsn1, 4096, 500), scheduler) as DeferredResult
        def f2 = r2.future()
        def timer2 = scheduler.last()
        assert !f2.isDone()
        assert binlog.parkedWaiterCount() == 1
        timer2.fire()

        then: 'future completes with empty FETCH_BATCH and waiter is removed from SeqBinlog'
        f2.isDone()
        binlog.parkedWaiterCount() == 0
        registry.pendingFetchCount() == 0
        !registry.getSession(1L).hasPendingWaiter()
        def reply2 = f2.get()
        reply2.type() == ReplMessageType.FETCH_BATCH
        def batch2 = reply2.payload() as FetchBatchPayload
        batch2.nextLsn() == lsn1
        batch2.headLsn() == lsn1
        batch2.recordBytes().length == 0
        batch2.serveSlot()

        when: 'a duplicate FETCH arrives for the same session while one is already parked'
        def r3a = registry.handleFetch(1L, new FetchPayload(lsn1, 4096, 1000), scheduler) as DeferredResult
        def timer3a = scheduler.last()
        def r3b = registry.handleFetch(1L, new FetchPayload(lsn1, 4096, 1000), scheduler) as DeferredResult
        def timer3b = scheduler.last()

        then: 'prior waiter and timer are cancelled cleanly'
        timer3a.cancelled
        r3a.future().isDone()
        r3a.future().get().type() == ReplMessageType.ERROR
        !r3b.future().isDone()
        !timer3b.cancelled
        binlog.parkedWaiterCount() == 1

        when: 'serveSlot turns false before wakeup on r3b'
        serving.set(false)
        binlog.append(makeWalPut('wake:k2', 2L, 'after-stop-serving').toRecord())

        then:
        r3b.future().isDone()
        timer3b.cancelled
        r3b.future().get().type() == ReplMessageType.FETCH_BATCH
        !(r3b.future().get().payload() as FetchBatchPayload).serveSlot()

        cleanup:
        registry.cleanUp()
        binlog.cleanUp()
        oneSlot.cleanUp()
    }

    def 'test WAIT wakeup counts replicas at or above and notifies the ack listeners on every acknowledgement'() {
        given:
        def oneSlot = createIsolatedSlot('wait_wakeup')
        def binlog = createBinlog('wait_wakeup_binlog', 1024 * 1024L, 4, 3333L)
        def registry = new DownstreamRegistry(
                oneSlot, binlog, SLOT_NUMBER,
                { true } as BooleanSupplier, { 7000L } as LongSupplier, BigStringStaging.DEFAULT_CHUNK_SIZE)
        int buckets = oneSlot.getBucketsPerSlot()
        def scheduler = new FakeTimerScheduler()

        long targetLsn = binlog.append(makeWalPut('w:1', 1L, 'v1').toRecord())

        // Register 3 sessions: 1 & 2 incremental at LSN 0, 3 in full snapshot
        registry.handleHello(1L, new HelloPayload(SLOT_NUMBER, buckets, '10.0.0.1:7380', 3333L, 0L))
        registry.handleHello(2L, new HelloPayload(SLOT_NUMBER, buckets, '10.0.0.2:7380', 3333L, 0L))
        registry.handleHello(3L, new HelloPayload(SLOT_NUMBER, buckets, '10.0.0.3:7380', 0L, 0L))

        expect: 'a session in snapshot is NOT counted even at targetLsn == 0'
        registry.replicasAtOrAbove(0L) == ['10.0.0.1:7380', '10.0.0.2:7380'] as Set
        registry.replicasAtOrAbove(targetLsn).isEmpty()

        when: 'an ack listener, and another one that is cancelled right away'
        def firedMain = new AtomicInteger(0)
        def firedCancelled = new AtomicInteger(0)
        registry.registerAckListener({ firedMain.incrementAndGet() })
        def cancelHandle = registry.registerAckListener({ firedCancelled.incrementAndGet() })

        then: 'both are registered'
        registry.ackAndCloseListenerCount() == 2

        when: 'cancel the second listener and advance replica 1 to targetLsn'
        cancelHandle.cancel()
        registry.handleFetch(1L, new FetchPayload(targetLsn, 4096, 0), scheduler)

        then: 'one replica at targetLsn; the live listener heard that acknowledgement, the cancelled one never fires'
        registry.replicasAtOrAbove(targetLsn) == ['10.0.0.1:7380'] as Set
        firedMain.get() == 1
        firedCancelled.get() == 0
        registry.ackAndCloseListenerCount() == 1

        when: 'replica 2 sends FETCH with fromLsn == targetLsn'
        registry.handleFetch(2L, new FetchPayload(targetLsn, 4096, 0), scheduler)

        then: 'both replicas are at targetLsn and the listener was notified again'
        registry.replicasAtOrAbove(targetLsn) == ['10.0.0.1:7380', '10.0.0.2:7380'] as Set
        firedMain.get() == 2
        firedCancelled.get() == 0

        cleanup:
        registry.cleanUp()
        binlog.cleanUp()
        oneSlot.cleanUp()
    }

    def 'test BYE on disconnect evict stale sessions rebase and close all'() {
        given:
        def oneSlot = createIsolatedSlot('lifecycle')
        def binlog = createBinlog('lifecycle_binlog', 1024 * 1024L, 4, 2222L)
        def clock = new AtomicLong(10_000L)
        def registry = new DownstreamRegistry(
                oneSlot, binlog, SLOT_NUMBER,
                { true } as BooleanSupplier, { clock.get() } as LongSupplier, BigStringStaging.DEFAULT_CHUNK_SIZE)
        int buckets = oneSlot.getBucketsPerSlot()
        def scheduler = new FakeTimerScheduler()

        // 4 sessions
        registry.handleHello(1L, new HelloPayload(SLOT_NUMBER, buckets, '10.0.0.1:7380', 2222L, 0L))
        registry.handleHello(2L, new HelloPayload(SLOT_NUMBER, buckets, '10.0.0.2:7380', 2222L, 0L))
        registry.handleHello(3L, new HelloPayload(SLOT_NUMBER, buckets, '10.0.0.3:7380', 2222L, 0L))
        registry.handleHello(4L, new HelloPayload(SLOT_NUMBER, buckets, '10.0.0.4:7380', 2222L, 0L))

        def f1 = (registry.handleFetch(1L, new FetchPayload(0L, 4096, 5000), scheduler) as DeferredResult).future()
        def t1 = scheduler.last()
        def f2 = (registry.handleFetch(2L, new FetchPayload(0L, 4096, 5000), scheduler) as DeferredResult).future()
        def t2 = scheduler.last()
        def f3 = (registry.handleFetch(3L, new FetchPayload(0L, 4096, 5000), scheduler) as DeferredResult).future()
        def t3 = scheduler.last()
        def f4 = (registry.handleFetch(4L, new FetchPayload(0L, 4096, 5000), scheduler) as DeferredResult).future()
        def t4 = scheduler.last()

        when: 'session 1 sends BYE'
        def byeReply = registry.handleBye(1L)

        then:
        byeReply.type() == ReplMessageType.BYE_ACK
        byeReply.payload() == ByeAckPayload.INSTANCE
        t1.cancelled
        f1.isDone()
        f1.get().type() == ReplMessageType.ERROR
        registry.getSession(1L) == null
        registry.sessionCount() == 3

        when: 'session 2 disconnects'
        registry.onDisconnect(2L)

        then:
        t2.cancelled
        f2.isDone()
        f2.get().type() == ReplMessageType.ERROR
        registry.getSession(2L) == null
        registry.sessionCount() == 2

        when: 'clock advances and session 4 is refreshed, then evictStaleSessions runs'
        clock.set(20_000L)
        // Refresh session 4 via a fresh FETCH (cancels t4, parks new waiter)
        def f4New = (registry.handleFetch(4L, new FetchPayload(0L, 4096, 5000), scheduler) as DeferredResult).future()
        def t4New = scheduler.last()
        assert t4.cancelled
        assert f4.isDone()

        int evicted = registry.evictStaleSessions(5_000L)

        then: 'session 3 (idle 10s > 5s) is evicted; session 4 (active at 20s) survives'
        evicted == 1
        t3.cancelled
        f3.isDone()
        f3.get().type() == ReplMessageType.ERROR
        registry.getSession(3L) == null
        registry.getSession(4L) != null
        !f4New.isDone()
        binlog.parkedWaiterCount() == 1

        when: 'binlog.rebase is called while session 4 is parked'
        binlog.rebase(9999L)

        then: 'parked fetch on session 4 is cancelled with REPLID_MISMATCH'
        t4New.cancelled
        f4New.isDone()
        f4New.get().type() == ReplMessageType.ERROR
        (f4New.get().payload() as ErrorPayload).code() == ReplErrorCode.REPLID_MISMATCH
        binlog.parkedWaiterCount() == 0

        when: 'session 4 re-handshakes under the new replId and parks again, then closeAll is called with active, cancelled, and throwing WAIT listeners'
        (registry.handleHello(4L, new HelloPayload(SLOT_NUMBER, buckets, '10.0.0.4:7380', 9999L, 0L)).payload() as HiPayload).mode() == HiMode.INCREMENTAL
        def f4Final = (registry.handleFetch(4L, new FetchPayload(0L, 4096, 5000), scheduler) as DeferredResult).future()
        def t4Final = scheduler.last()
        def wokeCount = new AtomicInteger(0)
        def cancelledCount = new AtomicInteger(0)
        def observedReplicasOnWake = new AtomicInteger(-1)
        def cancelledHandle = registry.registerCloseListener({ cancelledCount.incrementAndGet() })
        cancelledHandle.cancel()
        registry.registerAckListener({
            throw new RuntimeException('boom in wait listener')
        })
        registry.registerCloseListener({
            throw new RuntimeException('boom in close listener')
        })
        registry.registerCloseListener({
            wokeCount.incrementAndGet()
            observedReplicasOnWake.set(registry.replicasAtOrAbove(100L).size())
        })
        registry.closeAll()

        then:
        t4Final.cancelled
        f4Final.isDone()
        f4Final.get().type() == ReplMessageType.ERROR
        registry.sessionCount() == 0
        registry.pendingFetchCount() == 0
        registry.ackAndCloseListenerCount() == 0
        binlog.parkedWaiterCount() == 0
        cancelledCount.get() == 0
        wokeCount.get() == 1
        observedReplicasOnWake.get() == 0

        cleanup:
        binlog.cleanUp()
        oneSlot.cleanUp()
    }

    def 'test convenience constructor and argument validation'() {
        given:
        def oneSlot = createIsolatedSlot('conv_ctor')
        def binlog = createBinlog('conv_ctor_binlog', 1024 * 1024L, 4, 1111L)
        def registry = new DownstreamRegistry(oneSlot, binlog)

        expect:
        registry.slot() == SLOT
        registry.sessionCount() == 0
        registry.sessionsSnapshot().isEmpty()

        when:
        new DownstreamRegistry(null, binlog)
        then:
        thrown(NullPointerException)

        when:
        new DownstreamRegistry(oneSlot, null)
        then:
        thrown(NullPointerException)

        when:
        new DownstreamRegistry(oneSlot, binlog, (short) 0, { true } as BooleanSupplier, { 0L } as LongSupplier, 1024)
        then:
        thrown(IllegalArgumentException)

        when:
        new DownstreamRegistry(oneSlot, binlog, SLOT_NUMBER, { true } as BooleanSupplier, { 0L } as LongSupplier, 0)
        then:
        thrown(IllegalArgumentException)

        when:
        registry.evictStaleSessions(-1L)
        then:
        thrown(IllegalArgumentException)

        when:
        new DownstreamRegistry.WireReply(null, ByeAckPayload.INSTANCE)
        then:
        thrown(IllegalArgumentException)

        when:
        new DownstreamRegistry.WireReply(ReplMessageType.BYE_ACK, null)
        then:
        thrown(IllegalArgumentException)

        when:
        new SyncResult(null)
        then:
        thrown(IllegalArgumentException)

        when:
        new DeferredResult(null)
        then:
        thrown(IllegalArgumentException)

        when: 'an unknown disconnect is a no-op'
        registry.onDisconnect(99999L)

        then:
        noExceptionThrown()

        cleanup:
        registry.cleanUp()
        binlog.cleanUp()
        oneSlot.cleanUp()
    }

    def 'test long poll wakeup LSN_EXPIRED closed binlog and scheduler failure'() {
        given:
        def oneSlot = createIsolatedSlot('edge_cases')
        def binlog = createBinlog('edge_cases_binlog', 40L, 1, 12345L)
        def registry = new DownstreamRegistry(
                oneSlot, binlog, SLOT_NUMBER,
                { true } as BooleanSupplier, { 8000L } as LongSupplier, BigStringStaging.DEFAULT_CHUNK_SIZE)
        int buckets = oneSlot.getBucketsPerSlot()
        def scheduler = new FakeTimerScheduler()

        // Register a session in FULL_SNAPSHOT mode, then jump straight to FETCH (clears snapshotCursor/inSnapshot)
        registry.handleHello(1L, new HelloPayload(SLOT_NUMBER, buckets, '127.0.0.1:7390', 0L, 0L))
        assert registry.getSession(1L).isInSnapshot()

        // Append 1 record so activeSize > 0
        long lsn1 = binlog.append(makeWalPut('k1', 1L, 'val1').toRecord())

        when: 'FETCH with waitMs > 0 and null scheduler throws IllegalArgumentException'
        registry.handleFetch(1L, new FetchPayload(lsn1, 4096, 500), null)

        then:
        thrown(IllegalArgumentException)
        !registry.getSession(1L).isInSnapshot()

        when: 'scheduler throws RuntimeException while parking fetch'
        registry.handleFetch(1L, new FetchPayload(lsn1, 4096, 500), { delay, task ->
            throw new IllegalStateException('scheduler broken')
        } as TimerScheduler)

        then:
        thrown(IllegalStateException)
        binlog.parkedWaiterCount() == 0
        registry.pendingFetchCount() == 0

        when: 'parked fetch wakes up and a late timer fire is a no-op'
        def lateTaskRef = new Object[1]
        def deferred = registry.handleFetch(1L, new FetchPayload(lsn1, 4096, 500), { delay, task ->
            lateTaskRef[0] = task
            return { -> } as Cancellable
        } as TimerScheduler) as DeferredResult
        long lsn2 = binlog.append(makeWalPut('k2', 2L, 'val2').toRecord())
        (lateTaskRef[0] as Runnable).run()

        then:
        deferred.future().isDone()
        deferred.future().get().type() == ReplMessageType.FETCH_BATCH
        (deferred.future().get().payload() as FetchBatchPayload).nextLsn() == lsn2

        when: 'an ack listener throws RuntimeException, the second ack listener still fires'
        def secondFired = new AtomicInteger(0)
        long targetLsn = binlog.append(makeWalPut('k3', 3L, 'val3').toRecord())
        registry.registerAckListener({ throw new RuntimeException('boom') })
        registry.registerAckListener({ secondFired.incrementAndGet() })
        registry.handleFetch(1L, new FetchPayload(targetLsn, 4096, 0), scheduler)

        then:
        secondFired.get() == 1
        registry.ackAndCloseListenerCount() == 2

        when: 'binlog is closed before synchronous FETCH and parked FETCH'
        binlog.cleanUp()
        def syncErr = registry.handleFetch(1L, new FetchPayload(lsn2, 4096, 0), scheduler) as SyncResult
        def parkErr = registry.handleFetch(1L, new FetchPayload(targetLsn, 4096, 500), scheduler) as SyncResult

        then:
        syncErr.reply().type() == ReplMessageType.ERROR
        (syncErr.reply().payload() as ErrorPayload).code() == ReplErrorCode.INTERNAL
        parkErr.reply().type() == ReplMessageType.ERROR
        (parkErr.reply().payload() as ErrorPayload).code() == ReplErrorCode.INTERNAL
        registry.pendingFetchCount() == 0

        cleanup:
        registry.cleanUp()
        oneSlot.cleanUp()
    }

    def 'test handle fetch validation preserves snapshot state and WAIT callback reentrancy'() {
        given:
        def oneSlot = createIsolatedSlot('reentrancy')
        def binlog = createBinlog('reentrancy_binlog', 120L, 1, 7070L)
        def serving = new AtomicBoolean(true)
        def registry = new DownstreamRegistry(
                oneSlot, binlog, SLOT_NUMBER,
                { serving.get() } as BooleanSupplier, { 9000L } as LongSupplier, BigStringStaging.DEFAULT_CHUNK_SIZE)
        int buckets = oneSlot.getBucketsPerSlot()
        def scheduler = new FakeTimerScheduler()

        // Append records so earliestLsn > 0
        binlog.append(makeWalPut('r1', 1L, 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaa').toRecord())
        binlog.append(makeWalPut('r2', 2L, 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbb').toRecord())
        long head = binlog.append(makeWalPut('r3', 3L, 'cccccccccccccccccccccccccccccc').toRecord())
        assert binlog.earliestLsn() > 0L

        // Session 1 starts in FULL_SNAPSHOT mode
        registry.handleHello(1L, new HelloPayload(SLOT_NUMBER, buckets, '127.0.0.1:7391', 0L, 0L))
        assert registry.getSession(1L).isInSnapshot()

        when: 'rejected FETCH with fromLsn > headLsn arrives while session is in snapshot'
        def aheadRes = registry.handleFetch(1L, new FetchPayload(head + 10L, 4096, 0), scheduler) as SyncResult

        then: 'session remains in snapshot and snapshotCursor is preserved'
        aheadRes.reply().type() == ReplMessageType.ERROR
        (aheadRes.reply().payload() as ErrorPayload).code() == ReplErrorCode.REPLID_MISMATCH
        registry.getSession(1L).isInSnapshot()
        registry.getSession(1L).ackedLsn() == 0L

        when: 'rejected FETCH with fromLsn < earliestLsn arrives while session is in snapshot'
        def expiredRes = registry.handleFetch(1L, new FetchPayload(0L, 4096, 0), scheduler) as SyncResult

        then: 'session still remains in snapshot and SNAPSHOT_NEXT still works'
        expiredRes.reply().type() == ReplMessageType.ERROR
        (expiredRes.reply().payload() as ErrorPayload).code() == ReplErrorCode.LSN_EXPIRED
        registry.getSession(1L).isInSnapshot()
        registry.handleSnapshotNext(1L, new SnapshotNextPayload(4096)).type() == ReplMessageType.SNAPSHOT_DATA

        when: 'WAIT callback synchronously appends to binlog during handleFetch at headLsn'
        registry.handleHello(2L, new HelloPayload(SLOT_NUMBER, buckets, '127.0.0.1:7392', 7070L, binlog.earliestLsn()))
        long currentHead = binlog.headLsn()
        def appendedLsn = new AtomicLong(0L)
        def appending = registry.registerAckListener({
            appendedLsn.set(binlog.append(makeWalPut('reentrant:append', 10L, 'v10').toRecord()))
        })
        def reentrantAppendRes = registry.handleFetch(2L, new FetchPayload(currentHead, 4096, 1000), scheduler)

        then: 'handleFetch serves the newly appended record synchronously instead of parking'
        reentrantAppendRes instanceof SyncResult
        def reentrantReply = (reentrantAppendRes as SyncResult).reply()
        reentrantReply.type() == ReplMessageType.FETCH_BATCH
        def reentrantBatch = reentrantReply.payload() as FetchBatchPayload
        reentrantBatch.nextLsn() == appendedLsn.get()
        reentrantBatch.headLsn() == appendedLsn.get()
        def reentrantItems = BinlogPayloadCodec.decodeWireItems(reentrantBatch.recordBytes())
        reentrantItems.size() == 1
        WalPutPayload.decode((reentrantItems[0] as WireRecordItem).payload()).key() == 'reentrant:append'
        binlog.parkedWaiterCount() == 0
        registry.pendingFetchCount() == 0

        when: 'WAIT callback synchronously calls onDisconnect(sessionId) during handleFetch'
        appending.cancel()
        long headBeforeDisconnect = binlog.headLsn()
        def disconnecting = registry.registerAckListener({
            registry.onDisconnect(2L)
        })
        def disconnectRes = registry.handleFetch(2L, new FetchPayload(headBeforeDisconnect, 4096, 1000), scheduler)

        then: 'handleFetch answers ERROR(RETRYABLE) immediately and parks 0 waiters: the session was closed under the request, so the slave re-handshakes (bug 100.3)'
        disconnectRes instanceof SyncResult
        def discReply = (disconnectRes as SyncResult).reply()
        discReply.type() == ReplMessageType.ERROR
        def discErr = discReply.payload() as ErrorPayload
        discErr.code() == ReplErrorCode.RETRYABLE
        discErr.message() == 'Session closed: 2'
        registry.getSession(2L) == null
        binlog.parkedWaiterCount() == 0
        registry.pendingFetchCount() == 0

        when: 'WAIT callback flips serveSlot to false during handleFetch'
        disconnecting.cancel()
        registry.handleHello(3L, new HelloPayload(SLOT_NUMBER, buckets, '127.0.0.1:7393', 7070L, binlog.earliestLsn()))
        long headBeforeStop = binlog.headLsn()
        registry.registerAckListener({
            serving.set(false)
        })
        def stopServingRes = registry.handleFetch(3L, new FetchPayload(headBeforeStop, 4096, 1000), scheduler)

        then: 'handleFetch returns FETCH_BATCH with serveSlot == false instead of parking'
        stopServingRes instanceof SyncResult
        def stopReply = (stopServingRes as SyncResult).reply()
        stopReply.type() == ReplMessageType.FETCH_BATCH
        !(stopReply.payload() as FetchBatchPayload).serveSlot()
        binlog.parkedWaiterCount() == 0
        registry.pendingFetchCount() == 0

        cleanup:
        registry.cleanUp()
        binlog.cleanUp()
        oneSlot.cleanUp()
    }

    def 'test sessions snapshot is thread safe immutable cache and velo user data in socket last set fields are volatile'() {
        given:
        def oneSlot = createIsolatedSlot('snapshot_concurrent')
        def binlog = createBinlog('snapshot_concurrent_binlog', 1024 * 1024L, 4, 8080L)
        def clock = new AtomicLong(1000L)
        def registry = new DownstreamRegistry(
                oneSlot, binlog, SLOT_NUMBER,
                { true } as BooleanSupplier, { clock.get() } as LongSupplier, BigStringStaging.DEFAULT_CHUNK_SIZE)
        int buckets = oneSlot.getBucketsPerSlot()

        expect: 'the WAIT write table of VeloUserDataInSocket is a concurrent map for cross-thread visibility'
        Modifier.isFinal(VeloUserDataInSocket.getDeclaredField('lastLsnBySlot').modifiers)
        VeloUserDataInSocket.getDeclaredField('lastLsnBySlot').getType() == java.util.concurrent.ConcurrentHashMap
        registry.sessionsSnapshot().isEmpty()

        when: 'attempting to mutate returned snapshot throws UnsupportedOperationException'
        registry.handleHello(1L, new HelloPayload(SLOT_NUMBER, buckets, '127.0.0.1:7380', 8080L, 0L))
        def snap = registry.sessionsSnapshot()
        snap.add(snap[0])
        then:
        thrown(UnsupportedOperationException)

        when: 'concurrent reader threads call sessionsSnapshot while writer mutates sessions'
        def stop = new AtomicBoolean(false)
        def readerError = new AtomicReference<Throwable>()
        def readerReady = new CountDownLatch(2)
        def readers = (0..<2).collect {
            Thread.start {
                readerReady.countDown()
                while (!stop.get() && readerError.get() == null) {
                    try {
                        def list = registry.sessionsSnapshot()
                        for (def s : list) {
                            s.announceAddr()
                            s.ackedLsn()
                        }
                    } catch (Throwable t) {
                        readerError.compareAndSet(null, t)
                    }
                }
            }
        }
        assert readerReady.await(5, TimeUnit.SECONDS)

        for (long i = 10L; i < 600L; i++) {
            registry.handleHello(i, new HelloPayload(SLOT_NUMBER, buckets, "127.0.0.1:${7000 + (i % 100)}", 8080L, 0L))
            if (i % 3L == 0L) {
                registry.onDisconnect(i)
            } else if (i % 5L == 0L) {
                registry.handleBye(i)
            }
            if (i % 50L == 0L) {
                clock.addAndGet(10_000L)
                registry.evictStaleSessions(5_000L)
            }
            if (i % 100L == 0L) {
                registry.closeAll()
            }
        }
        stop.set(true)
        readers.each { it.join(5000) }
        registry.closeAll()

        then: 'zero ConcurrentModificationException or visibility failures and final snapshot is empty'
        readerError.get() == null
        registry.sessionsSnapshot().isEmpty()
        registry.sessionCount() == 0

        cleanup:
        registry.cleanUp()
        binlog.cleanUp()
        oneSlot.cleanUp()
    }

    def 'test PSYNC2 handle hello accepts secondary repl id2 within second repl offset and rejects out of range offsets'() {
        given:
        def oneSlot = createIsolatedSlot('psync2_hello')
        def binlog = createBinlog('psync2_hello_binlog', 64L, 10, 1111L)
        def clock = new AtomicLong(1000L)
        def registry = new DownstreamRegistry(
                oneSlot, binlog, SLOT_NUMBER,
                { true } as BooleanSupplier, { clock.get() } as LongSupplier, BigStringStaging.DEFAULT_CHUNK_SIZE)
        int buckets = oneSlot.getBucketsPerSlot()

        long lsn1 = binlog.append(new SeqBinlogRecord(SeqBinlogRecord.Type.FLUSH, new byte[0]))
        long lsn2 = binlog.append(new SeqBinlogRecord(SeqBinlogRecord.Type.FLUSH, new byte[0]))
        binlog.shiftReplId(2222L)
        long lsn3 = binlog.append(new SeqBinlogRecord(SeqBinlogRecord.Type.FLUSH, new byte[0]))

        when: 'a caught-up replica from old replId=1111 at exact secondReplOffset=lsn2 sends HELLO'
        def exactReply = registry.handleHello(10L, new HelloPayload(SLOT_NUMBER, buckets, '127.0.0.1:7381', 1111L, lsn2))
        def exactHi = exactReply.payload() as HiPayload
        def exactFetch = registry.handleFetch(10L, new FetchPayload(lsn2, 1024, 0), null) as DownstreamRegistry.SyncResult
        def exactBatch = exactFetch.reply().payload() as FetchBatchPayload

        then: 'HI is INCREMENTAL under new replId=2222 and FETCH streams new writes'
        exactReply.type() == ReplMessageType.HI
        exactHi.mode() == HiMode.INCREMENTAL
        exactHi.replId() == 2222L
        exactHi.baseLsn() == lsn2
        exactHi.headLsn() == lsn3
        exactBatch.replId() == 2222L
        exactBatch.nextLsn() == lsn3
        exactBatch.recordBytes().length > 0

        when: 'a lagging sibling replica from old replId=1111 at lsn1 (< secondReplOffset) sends HELLO'
        def lagReply = registry.handleHello(11L, new HelloPayload(SLOT_NUMBER, buckets, '127.0.0.1:7382', 1111L, lsn1))
        def lagHi = lagReply.payload() as HiPayload
        def lagFetch = registry.handleFetch(11L, new FetchPayload(lsn1, 1024, 0), null) as DownstreamRegistry.SyncResult
        def lagBatch = lagFetch.reply().payload() as FetchBatchPayload

        then: 'HI is INCREMENTAL and FETCH streams across secondReplOffset to lsn3'
        lagHi.mode() == HiMode.INCREMENTAL
        lagHi.replId() == 2222L
        lagHi.baseLsn() == lsn1
        lagBatch.nextLsn() == lsn3

        when: 'a replica from old replId=1111 claims savedLsn > secondReplOffset (diverged)'
        def divergedReply = registry.handleHello(12L, new HelloPayload(SLOT_NUMBER, buckets, '127.0.0.1:7383', 1111L, lsn2 + 1))
        def divergedHi = divergedReply.payload() as HiPayload

        then: 'falls back to FULL_SNAPSHOT'
        divergedHi.mode() == HiMode.FULL_SNAPSHOT
        divergedHi.replId() == 2222L

        when: 'a replica from unrelated replId=9999 sends HELLO'
        def unrelatedReply = registry.handleHello(13L, new HelloPayload(SLOT_NUMBER, buckets, '127.0.0.1:7384', 9999L, lsn1))
        def unrelatedHi = unrelatedReply.payload() as HiPayload

        then:
        unrelatedHi.mode() == HiMode.FULL_SNAPSHOT

        cleanup:
        registry.cleanUp()
        binlog.cleanUp()
        oneSlot.cleanUp()
    }

    def 'test repl flow monitor throttles SNAPSHOT_NEXT and catch up FETCH with deferred result while keeping caught up FETCH unthrottled'() {
        given: 'two slots sharing one node-wide ReplFlowMonitor capped at 128 B/s'
        def slot0 = createIsolatedSlot('flow_slot0')
        def slot1 = createIsolatedSlot('flow_slot1')
        def binlog0 = createBinlog('flow_binlog0', 1024 * 1024L, 4, 3001L)
        def binlog1 = createBinlog('flow_binlog1', 1024 * 1024L, 4, 3002L)
        def clock = new AtomicLong(10_000L)
        def monitor = new ReplFlowMonitor({ 128L } as LongSupplier, { clock.get() } as LongSupplier)
        def timers = new FakeTimerScheduler()

        // catchUpLagBytes = 32 so lag > 32 triggers catch-up throttling, lag <= 32 is caught-up live streaming
        def reg0 = new DownstreamRegistry(
                slot0, binlog0, SLOT_NUMBER,
                { true } as BooleanSupplier, { clock.get() } as LongSupplier,
                BigStringStaging.DEFAULT_CHUNK_SIZE, monitor, 32L)
        def reg1 = new DownstreamRegistry(
                slot1, binlog1, SLOT_NUMBER,
                { true } as BooleanSupplier, { clock.get() } as LongSupplier,
                BigStringStaging.DEFAULT_CHUNK_SIZE, monitor, 32L)

        // Append > 32 bytes to binlog0 so a replica at LSN 0 is catching up
        for (int i = 0; i < 6; i++) {
            binlog0.append(new BinlogPayloadCodec.UpdateSeqPayload(i + 1L, 1000L + i).toRecord())
        }
        long head0 = binlog0.headLsn()
        assert head0 > 128L

        int buckets = slot0.getBucketsPerSlot()
        // Session 10 on reg0: incremental from 0 (catching up)
        reg0.handleHello(10L, new HelloPayload(SLOT_NUMBER, buckets, '127.0.0.1:7381', 3001L, 0L))
        // Session 20 on reg1: FULL_SNAPSHOT
        reg1.handleHello(20L, new HelloPayload(SLOT_NUMBER, buckets, '127.0.0.1:7382', 0L, 0L))

        when: 'slot0 exhausts the shared 128 B/s window during catch-up FETCH'
        def firstFetch = reg0.handleFetch(10L, new FetchPayload(0L, 64 * 1024, 0), timers)
        // Consume any remaining bytes in the window
        while (monitor.acquireBudget(128) > 0) {
            // exhaust window
        }
        clock.addAndGet(300L)

        and: 'slot1 requests SNAPSHOT_NEXT while shared window is exhausted'
        def deferredSnap = reg1.handleSnapshotNext(20L, new SnapshotNextPayload(64 * 1024), timers)

        then: 'first catch-up fetch succeeded synchronously and slot1 snapshot is deferred for remaining 700ms'
        firstFetch instanceof DownstreamRegistry.SyncResult
        deferredSnap instanceof DownstreamRegistry.DeferredResult
        !(deferredSnap as DownstreamRegistry.DeferredResult).future().isDone()
        timers.last().delayMs == 700L

        when: 'window rolls and deferred snapshot timer fires'
        clock.addAndGet(700L)
        timers.last().fire()
        def snapReply = (deferredSnap as DownstreamRegistry.DeferredResult).future().get(1, TimeUnit.SECONDS)

        then: 'deferred snapshot completes with SNAPSHOT_DATA'
        snapReply.type() == ReplMessageType.SNAPSHOT_DATA

        when: 'window is exhausted again, a caught-up FETCH (lag <= 32) arrives on reg0'
        while (monitor.acquireBudget(128) > 0) {
            // exhaust window
        }
        // Append one tiny 9-byte FLUSH record right at head0 so lag = 9 <= 32
        long prevHead = binlog0.headLsn()
        long newHead = binlog0.append(new SeqBinlogRecord(SeqBinlogRecord.Type.FLUSH, new byte[0]))
        assert (newHead - prevHead) <= 32L
        def liveFetch = reg0.handleFetch(10L, new FetchPayload(prevHead, 64 * 1024, 0), timers)

        then: 'caught-up live FETCH bypasses throttling completely and returns SyncResult immediately'
        liveFetch instanceof DownstreamRegistry.SyncResult
        ((liveFetch as DownstreamRegistry.SyncResult).reply().payload() as FetchBatchPayload).nextLsn() == newHead

        when: 'a catch-up FETCH is deferred due to exhausted window, and session disconnects before timer fires'
        def deferredCatchUp = reg0.handleFetch(10L, new FetchPayload(0L, 64 * 1024, 0), timers)
        assert deferredCatchUp instanceof DownstreamRegistry.DeferredResult
        def catchUpFuture = (deferredCatchUp as DownstreamRegistry.DeferredResult).future()
        assert !catchUpFuture.isDone()
        reg0.onDisconnect(10L)

        then: 'deferred throttle future completes immediately with RETRYABLE error'
        catchUpFuture.isDone()
        def errReply = catchUpFuture.get(1, TimeUnit.SECONDS)
        errReply.type() == ReplMessageType.ERROR
        (errReply.payload() as ErrorPayload).code() == ReplErrorCode.RETRYABLE

        cleanup:
        reg0.cleanUp()
        reg1.cleanUp()
        binlog0.cleanUp()
        binlog1.cleanUp()
        slot0.cleanUp()
        slot1.cleanUp()
    }

    def 'test handle hello cancels active pending throttle so stale timer cannot steal snapshot batch or kill new session'() {
        given: 'a slot with 5 keys and a ReplFlowMonitor capped at 100 B/s'
        def oneSlot = createIsolatedSlot('bug102_1_slot')
        oneSlot.dynConfig.binlogOn = true
        for (int i = 0; i < 5; i++) {
            def key = "k${i}"
            def kh = KeyHash.hash(key.bytes)
            def bi = (int) (Math.abs(kh) % oneSlot.getBucketsPerSlot())
            def cv = new CompressedValue()
            cv.seq = i + 1L
            cv.keyHash = kh
            cv.compressedData = ("value-${i}-" + ('x' * 200)).bytes
            oneSlot.putIfSeqBigger(key, bi, cv, true)
        }

        def clock = new AtomicLong(10_000L)
        def monitor = new ReplFlowMonitor({ 100L } as LongSupplier, { clock.get() } as LongSupplier)
        def timers = new FakeTimerScheduler()
        def registry = new DownstreamRegistry(
                oneSlot, oneSlot.seqBinlog, SLOT_NUMBER,
                { true } as BooleanSupplier, { clock.get() } as LongSupplier,
                BigStringStaging.DEFAULT_CHUNK_SIZE, monitor, 0L)

        long sessionId = 42L
        def hello = new HelloPayload(SLOT_NUMBER, oneSlot.getBucketsPerSlot(), '127.0.0.1:7380', 0L, 0L)

        when: 'connection 1 handshakes and gets throttled on SNAPSHOT_NEXT'
        def hi1 = registry.handleHello(sessionId, hello)
        assert hi1.type() == ReplMessageType.HI
        assert monitor.acquireBudget(100) == 100
        def deferredSnap = registry.handleSnapshotNext(sessionId, new SnapshotNextPayload(300), timers)
        assert deferredSnap instanceof DeferredResult
        def staleTimer = timers.last()

        and: 'connection 2 reconnects with the same sessionId and sends a fresh HELLO before the stale timer fires'
        def hi2 = registry.handleHello(sessionId, hello)
        assert hi2.type() == ReplMessageType.HI

        and: 'clock advances and stale timer callback is invoked (simulating already-queued timer)'
        clock.addAndGet(1000L)
        staleTimer.fire()

        and: 'connection 2 drains all snapshot batches'
        int keysReceived = 0
        while (true) {
            clock.addAndGet(1000L)
            def r = registry.handleSnapshotNext(sessionId, new SnapshotNextPayload(300), timers)
            assert r instanceof SyncResult
            def dataPayload = (r as SyncResult).reply().payload() as SnapshotDataPayload
            def batch = SnapshotItem.SnapshotBatch.decode(dataPayload.batchBytes())
            keysReceived += batch.items().count { it instanceof SnapshotItem.KvEntryItem }
            if (dataPayload.done()) {
                break
            }
        }

        then: 'stale throttle was cancelled on handleHello and connection 2 receives all 5 keys'
        staleTimer.cancelled
        (deferredSnap as DeferredResult).future().isDone()
        def cancelledReply = (deferredSnap as DeferredResult).future().get(1, TimeUnit.SECONDS)
        cancelledReply.type() == ReplMessageType.ERROR
        (cancelledReply.payload() as ErrorPayload).code() == ReplErrorCode.RETRYABLE
        keysReceived == 5

        when: 'a catch-up FETCH is throttled, binlog shifts replId, and client re-handshakes with same sessionId'
        long oldReplId = oneSlot.seqBinlog.replId()
        def hi3 = registry.handleHello(sessionId, new HelloPayload(SLOT_NUMBER, oneSlot.getBucketsPerSlot(), '127.0.0.1:7380', oldReplId, 0L))
        assert hi3.type() == ReplMessageType.HI
        clock.addAndGet(1000L)
        assert monitor.acquireBudget(100) == 100
        def deferredFetch = registry.handleFetch(sessionId, new FetchPayload(0L, 1024, 0), timers)
        assert deferredFetch instanceof DeferredResult
        def staleFetchTimer = timers.last()

        oneSlot.seqBinlog.shiftReplId(oldReplId + 1L)
        def hi4 = registry.handleHello(sessionId, new HelloPayload(SLOT_NUMBER, oneSlot.getBucketsPerSlot(), '127.0.0.1:7380', oldReplId, 0L))
        assert hi4.type() == ReplMessageType.HI
        clock.addAndGet(1000L)
        staleFetchTimer.fire()

        then: 'stale deferred FETCH timer was cancelled and does NOT disconnect the new session'
        staleFetchTimer.cancelled
        registry.getSession(sessionId) != null
        registry.getSession(sessionId).replId() == oldReplId + 1L

        cleanup:
        registry.cleanUp()
        oneSlot.cleanUp()
    }

    def 'test deferred throttle re schedules on zero budget and accounts overshoot dynamic disable and sync fallback'() {
        given: 'a slot with 10 keys and a ReplFlowMonitor with dynamic limit initially 200 B/s'
        def oneSlot = createIsolatedSlot('bug102_2_slot')
        oneSlot.dynConfig.binlogOn = true
        for (int i = 0; i < 10; i++) {
            def key = "k${i}"
            def kh = KeyHash.hash(key.bytes)
            def bi = (int) (Math.abs(kh) % oneSlot.getBucketsPerSlot())
            def cv = new CompressedValue()
            cv.seq = i + 1L
            cv.keyHash = kh
            cv.compressedData = ("v-${i}-" + ('a' * 200)).bytes
            oneSlot.putIfSeqBigger(key, bi, cv, true)
        }

        def clock = new AtomicLong(10_000L)
        def limitBps = new AtomicLong(200L)
        def monitor = new ReplFlowMonitor({ limitBps.get() } as LongSupplier, { clock.get() } as LongSupplier)
        def timers = new FakeTimerScheduler()
        def registry = new DownstreamRegistry(
                oneSlot, oneSlot.seqBinlog, SLOT_NUMBER,
                { true } as BooleanSupplier, { clock.get() } as LongSupplier,
                BigStringStaging.DEFAULT_CHUNK_SIZE, monitor, 0L)

        long replId = oneSlot.seqBinlog.replId()
        int buckets = oneSlot.getBucketsPerSlot()
        registry.handleHello(101L, new HelloPayload(SLOT_NUMBER, buckets, '127.0.0.1:7381', replId, 0L))
        registry.handleHello(102L, new HelloPayload(SLOT_NUMBER, buckets, '127.0.0.1:7382', replId, 0L))
        registry.handleHello(103L, new HelloPayload(SLOT_NUMBER, buckets, '127.0.0.1:7383', 0L, 0L))

        when: 'window 1 is exhausted and both FETCH sessions defer'
        assert monitor.acquireBudget(200) == 200
        def resA = registry.handleFetch(101L, new FetchPayload(0L, 2048, 0), timers)
        def resB = registry.handleFetch(102L, new FetchPayload(0L, 2048, 0), timers)
        assert resA instanceof DeferredResult
        assert resB instanceof DeferredResult
        def timerA = timers.scheduled[timers.scheduled.size() - 2]
        def timerB = timers.scheduled[timers.scheduled.size() - 1]

        and: 'window 2 opens; timerA fires and consumes the budget (with single-unit overshoot), then timerB fires in the same window'
        clock.addAndGet(1000L)
        timerA.fire()
        timerB.fire()

        then: 'session A completes with 1 record, while session B re-defers to window 3 instead of bypassing'
        (resA as DeferredResult).future().isDone()
        !(resB as DeferredResult).future().isDone()
        int bytesA = ((resA as DeferredResult).future().get(1, TimeUnit.SECONDS).payload() as FetchBatchPayload).recordBytes().length
        bytesA > 200 // single mandatory record overshoots 200B budget

        when: 'window 3 opens; window 2 reported throughput includes the full single-unit overshoot, and session B now completes'
        clock.addAndGet(1000L)
        long window2Bps = monitor.transferredBytesPerSecond()
        timers.last().fire()

        then: 'window 2 bps accounts for full bytesA (including overshoot) and session B completes in window 3'
        window2Bps == bytesA
        (resB as DeferredResult).future().isDone()

        when: 'SNAPSHOT_NEXT defers in an exhausted window, fires 1ms early, then fires after window rolls'
        clock.addAndGet(1000L)
        assert monitor.acquireBudget(200) == 200
        def resSnap = registry.handleSnapshotNext(103L, new SnapshotNextPayload(2048), timers)
        assert resSnap instanceof DeferredResult
        clock.addAndGet(999L) // still in same window
        timers.last().fire()

        then: 'early timer wakeup re-defers instead of bypassing'
        !(resSnap as DeferredResult).future().isDone()

        when: 'limit is dynamically disabled (0) while snapshot is deferred, and timer fires'
        limitBps.set(0L)
        timers.last().fire()
        def snapReply = (resSnap as DeferredResult).future().get(1, TimeUnit.SECONDS)
        int snapBytes = (snapReply.payload() as SnapshotDataPayload).batchBytes().length
        clock.addAndGet(1000L)
        long dynDisableWindowBps = monitor.transferredBytesPerSecond()

        then: 'dynamic disable does NOT refund/wipe windowUsedBytes and records transmitted snapshot bytes'
        snapReply.type() == ReplMessageType.SNAPSHOT_DATA
        dynDisableWindowBps == 200L + snapBytes

        when: 'limit is re-enabled and sync path (timerScheduler == null) runs with exhausted window'
        limitBps.set(200L)
        clock.addAndGet(1000L)
        assert monitor.acquireBudget(200) == 200
        def syncSnap = registry.handleSnapshotNext(103L, new SnapshotNextPayload(2048), null)
        assert syncSnap instanceof SyncResult
        int syncBytes = ((syncSnap as SyncResult).reply().payload() as SnapshotDataPayload).batchBytes().length
        clock.addAndGet(1000L)
        long syncWindowBps = monitor.transferredBytesPerSecond()

        then: 'sync fallback records transmitted bytes in flowMonitor'
        syncWindowBps == 200L + syncBytes

        cleanup:
        registry.cleanUp()
        oneSlot.cleanUp()
    }
}
