package io.velo.repl.v2

import java.nio.charset.StandardCharsets
import java.nio.file.Path
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong
import java.util.function.BooleanSupplier
import java.util.function.LongSupplier

import io.activej.config.Config
import spock.lang.Specification
import spock.lang.TempDir

import io.velo.CompressedValue
import io.velo.ConfForGlobal
import io.velo.Dict
import io.velo.DictMap
import io.velo.KeyHash
import io.velo.MultiWorkerServer
import io.velo.ShardOwner
import io.velo.SnowFlake
import io.velo.SocketInspector
import io.velo.command.IGroup
import io.velo.command.InfoCommand
import io.velo.persist.LocalPersist
import io.velo.persist.LocalPersistTest
import io.velo.persist.OneSlot
import io.velo.persist.Wal
import io.velo.repl.ReplContent
import io.velo.repl.v2.DownstreamRegistry.Cancellable
import io.velo.repl.v2.DownstreamRegistry.DeferredResult
import io.velo.repl.v2.DownstreamRegistry.SyncResult
import io.velo.repl.v2.DownstreamRegistry.TimerScheduler
import io.velo.repl.v2.ReplPayloads.ErrorPayload
import io.velo.repl.v2.ReplPayloads.FetchBatchPayload
import io.velo.repl.v2.ReplPayloads.FetchPayload
import io.velo.repl.v2.ReplPayloads.HelloPayload
import io.velo.repl.v2.ReplPayloads.HiMode
import io.velo.repl.v2.ReplPayloads.HiPayload
import io.velo.repl.v2.ReplPayloads.SnapshotDataPayload
import io.velo.repl.v2.ReplPayloads.SnapshotNextPayload
import io.velo.reply.BulkReply

class Bug102VerifyTempSpec extends Specification {
    static final short SLOT = 0
    static final short SLOT_NUMBER = 1

    @TempDir
    Path tempDir

    def setup() {
        def dictDir = tempDir.resolve('dict_map').toFile()
        dictDir.mkdirs()
        DictMap.getInstance().initDictMap(dictDir)
    }

    def cleanup() {
        DictMap.getInstance().cleanUp()
    }

    private OneSlot createIsolatedSlot(String name, boolean binlogOn) {
        def persistDir = tempDir.resolve(name).toFile()
        persistDir.mkdirs()
        def oneSlot = new OneSlot(SLOT, SLOT_NUMBER, new SnowFlake(1, 1), persistDir, Config.create())
        oneSlot.initFds()
        oneSlot.setOwner(ShardOwner.forTestThreadId(0, Thread.currentThread().threadId()))
        oneSlot.dynConfig.setBinlogOn(binlogOn)
        oneSlot
    }

    private static final AtomicLong SEQ_GEN = new AtomicLong(1000L)

    private static void putKey(OneSlot oneSlot, String key, String val) {
        byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8)
        long keyHash = KeyHash.hash(keyBytes)
        int bucketIndex = KeyHash.bucketIndex(keyHash)
        var cv = new CompressedValue()
        cv.setSeq(SEQ_GEN.incrementAndGet())
        cv.setDictSeqOrSpType(CompressedValue.SP_TYPE_SHORT_STRING)
        cv.setKeyHash(keyHash)
        cv.setExpireAt(CompressedValue.NO_EXPIRE)
        cv.setCompressedData(val.getBytes(StandardCharsets.UTF_8))
        oneSlot.put(key, bucketIndex, cv)
    }

    private static class ManualScheduler implements TimerScheduler {
        static class Entry {
            final long delayMs
            final Runnable task
            final AtomicBoolean cancelled = new AtomicBoolean(false)

            Entry(long delayMs, Runnable task) {
                this.delayMs = delayMs
                this.task = task
            }
        }

        final List<Entry> entries = []

        @Override
        Cancellable schedule(long delayMs, Runnable task) {
            def e = new Entry(delayMs, task)
            entries.add(e)
            return { e.cancelled.set(true) } as Cancellable
        }

        void fire(int idx) {
            def e = entries[idx]
            if (!e.cancelled.get()) {
                e.task.run()
            }
        }
    }

    def '102.1a: handleHello does not cancel PendingThrottle - stale SNAPSHOT_NEXT consumes DictItem and batch 1 of new session'() {
        given:
        def oneSlot = createIsolatedSlot('slot_102_1a', true)
        def dictMap = DictMap.getInstance()
        def customPrefix = 'bug102_verify_dict_'
        def customDict = new Dict(new byte[64])
        customDict.setSeq(12345)
        customDict.setKeyPrefixOrSuffix(customPrefix)
        dictMap.putDictIfNotExist(customPrefix, customDict)

        for (int i = 0; i < 6; i++) {
            putKey(oneSlot, "k_${i}_" + ('x' * 20), "v_${i}_" + ('y' * 60))
        }
        def nowMs = new AtomicLong(10_000L)
        def flowMonitor = new ReplFlowMonitor({ 300L } as LongSupplier, { nowMs.get() } as LongSupplier)
        def registry = new DownstreamRegistry(
                oneSlot, oneSlot.seqBinlog, SLOT_NUMBER,
                { true } as BooleanSupplier, { nowMs.get() } as LongSupplier,
                BigStringStaging.DEFAULT_CHUNK_SIZE, flowMonitor, 0L)
        def scheduler = new ManualScheduler()
        long sessionId = 42L

        when: 'old connection handshakes and gets throttled on SNAPSHOT_NEXT'
        def hi1 = registry.handleHello(sessionId, new HelloPayload(SLOT_NUMBER, oneSlot.bucketsPerSlot, '127.0.0.1:7380', 0L, 0L))
        assert hi1.type() == ReplMessageType.HI
        assert ((HiPayload) hi1.payload()).mode() == HiMode.FULL_SNAPSHOT

        assert flowMonitor.acquireBudget(300) == 300
        def deferredRes = registry.handleSnapshotNext(sessionId, new SnapshotNextPayload(300), scheduler)
        assert deferredRes instanceof DeferredResult
        def staleFuture = ((DeferredResult) deferredRes).future()
        assert scheduler.entries.size() == 1
        assert !scheduler.entries[0].cancelled.get()

        and: 'replica reconnects with same sessionId and sends fresh HELLO'
        def hi2 = registry.handleHello(sessionId, new HelloPayload(SLOT_NUMBER, oneSlot.bucketsPerSlot, '127.0.0.1:7380', 0L, 0L))
        assert hi2.type() == ReplMessageType.HI
        assert ((HiPayload) hi2.payload()).mode() == HiMode.FULL_SNAPSHOT
        boolean staleCancelledByHello = scheduler.entries[0].cancelled.get()

        and: 'window rolls and stale PendingThrottle timer fires'
        nowMs.addAndGet(1000L)
        scheduler.fire(0)
        assert staleFuture.isDone()
        def staleReply = staleFuture.get()
        assert staleReply.type() == ReplMessageType.SNAPSHOT_DATA
        def staleBatch = SnapshotItem.SnapshotBatch.decode(((SnapshotDataPayload) staleReply.payload()).batchBytes())
        int stolenDicts = staleBatch.items().count { it instanceof SnapshotItem.DictItem } as int
        int stolenKvs = staleBatch.items().count { it instanceof SnapshotItem.KvEntryItem } as int

        and: 'new connection drains all SNAPSHOT_NEXT batches normally'
        int receivedDicts = 0
        int receivedKvs = 0
        boolean done = false
        int guard = 0
        while (!done && guard++ < 50) {
            nowMs.addAndGet(1000L)
            def res = registry.handleSnapshotNext(sessionId, new SnapshotNextPayload(1024 * 1024), scheduler)
            assert res instanceof SyncResult
            def wire = ((SyncResult) res).reply()
            assert wire.type() == ReplMessageType.SNAPSHOT_DATA
            def payload = (SnapshotDataPayload) wire.payload()
            def batch = SnapshotItem.SnapshotBatch.decode(payload.batchBytes())
            receivedDicts += batch.items().count { it instanceof SnapshotItem.DictItem } as int
            receivedKvs += batch.items().count { it instanceof SnapshotItem.KvEntryItem } as int
            done = payload.done()
        }

        then: 'stale throttle was NOT cancelled and silently stole dicts/keys from the new session'
        println "PROBE 102.1a: staleCancelledByHello=${staleCancelledByHello}, stolenDicts=${stolenDicts}, stolenKvs=${stolenKvs}, receivedDicts=${receivedDicts}, receivedKvs=${receivedKvs}, done=${done}"
        !staleCancelledByHello
        (stolenDicts + stolenKvs) > 0
        receivedDicts == 0 || receivedKvs < 6
        done

        cleanup:
        registry.cleanUp()
        oneSlot.cleanUp()
    }

    def '102.1b: stale SNAPSHOT_NEXT on small slot consumes entire snapshot and causes INTERNAL error for new session'() {
        given:
        def oneSlot = createIsolatedSlot('slot_102_1b', true)
        putKey(oneSlot, 'only_key', 'only_val')
        def nowMs = new AtomicLong(10_000L)
        def flowMonitor = new ReplFlowMonitor({ 4096L } as LongSupplier, { nowMs.get() } as LongSupplier)
        def registry = new DownstreamRegistry(
                oneSlot, oneSlot.seqBinlog, SLOT_NUMBER,
                { true } as BooleanSupplier, { nowMs.get() } as LongSupplier,
                BigStringStaging.DEFAULT_CHUNK_SIZE, flowMonitor, 0L)
        def scheduler = new ManualScheduler()
        long sessionId = 43L

        when:
        registry.handleHello(sessionId, new HelloPayload(SLOT_NUMBER, oneSlot.bucketsPerSlot, '127.0.0.1:7380', 0L, 0L))
        flowMonitor.acquireBudget(4096)
        def deferredRes = registry.handleSnapshotNext(sessionId, new SnapshotNextPayload(4096), scheduler)
        assert deferredRes instanceof DeferredResult
        registry.handleHello(sessionId, new HelloPayload(SLOT_NUMBER, oneSlot.bucketsPerSlot, '127.0.0.1:7380', 0L, 0L))
        nowMs.addAndGet(1000L)
        scheduler.fire(0)

        nowMs.addAndGet(1000L)
        def newConnRes = registry.handleSnapshotNext(sessionId, new SnapshotNextPayload(4096), scheduler)
        assert newConnRes instanceof SyncResult
        def wire = ((SyncResult) newConnRes).reply()

        then:
        println "PROBE 102.1b: newConnReplyType=${wire.type()}, payload=${wire.payload()}"
        wire.type() == ReplMessageType.ERROR
        ((ErrorPayload) wire.payload()).code() == ReplErrorCode.INTERNAL
        ((ErrorPayload) wire.payload()).message().contains('No active snapshot cursor')

        cleanup:
        registry.cleanUp()
        oneSlot.cleanUp()
    }

    def '102.1c: stale FETCH PendingThrottle after shiftReplId + handleHello destroys the new session via onDisconnect'() {
        given:
        def oneSlot = createIsolatedSlot('slot_102_1c', true)
        putKey(oneSlot, 'k1', 'v1_' + ('a' * 100))
        putKey(oneSlot, 'k2', 'v2_' + ('b' * 100))
        def nowMs = new AtomicLong(10_000L)
        def flowMonitor = new ReplFlowMonitor({ 100L } as LongSupplier, { nowMs.get() } as LongSupplier)
        def registry = new DownstreamRegistry(
                oneSlot, oneSlot.seqBinlog, SLOT_NUMBER,
                { true } as BooleanSupplier, { nowMs.get() } as LongSupplier,
                BigStringStaging.DEFAULT_CHUNK_SIZE, flowMonitor, 0L)
        def scheduler = new ManualScheduler()
        long sessionId = 44L
        long oldReplId = oneSlot.seqBinlog.replId()

        when: 'old session gets throttled on catch-up FETCH'
        def hi1 = registry.handleHello(sessionId, new HelloPayload(SLOT_NUMBER, oneSlot.bucketsPerSlot, '127.0.0.1:7380', oldReplId, 0L))
        assert ((HiPayload) hi1.payload()).mode() == HiMode.INCREMENTAL
        flowMonitor.acquireBudget(100)
        def deferredRes = registry.handleFetch(sessionId, new FetchPayload(0L, 2048, 0), scheduler)
        assert deferredRes instanceof DeferredResult
        def staleFuture = ((DeferredResult) deferredRes).future()

        and: 'master shifts replId and replica re-handshakes with same sessionId'
        long newReplId = oldReplId + 777L
        oneSlot.seqBinlog.shiftReplId(newReplId)
        def hi2 = registry.handleHello(sessionId, new HelloPayload(SLOT_NUMBER, oneSlot.bucketsPerSlot, '127.0.0.1:7380', oldReplId, 0L))
        assert ((HiPayload) hi2.payload()).mode() == HiMode.INCREMENTAL
        assert ((HiPayload) hi2.payload()).replId() == newReplId
        assert registry.getSession(sessionId) != null
        assert registry.getSession(sessionId).replId() == newReplId

        and: 'stale FETCH PendingThrottle fires'
        nowMs.addAndGet(1000L)
        scheduler.fire(0)
        def staleReply = staleFuture.get()
        def sessionAfterStaleFire = registry.getSession(sessionId)

        then: 'stale FETCH throttle called onDisconnect(sessionId) and killed the new session!'
        println "PROBE 102.1c: staleReply=${staleReply.type()}/${staleReply.payload()}, sessionAfterStaleFire=${sessionAfterStaleFire}"
        staleReply.type() == ReplMessageType.ERROR
        ((ErrorPayload) staleReply.payload()).code() == ReplErrorCode.REPLID_MISMATCH
        sessionAfterStaleFire == null

        cleanup:
        registry.cleanUp()
        oneSlot.cleanUp()
    }

    def '102.2a: executeDeferredFetch bypasses ReplFlowMonitor on multi-session contention'() {
        given:
        def oneSlot = createIsolatedSlot('slot_102_2a', true)
        for (int i = 0; i < 10; i++) {
            putKey(oneSlot, "fk_${i}", "fv_${i}_" + ('z' * 150))
        }
        def nowMs = new AtomicLong(20_000L)
        def flowMonitor = new ReplFlowMonitor({ 200L } as LongSupplier, { nowMs.get() } as LongSupplier)
        def registry = new DownstreamRegistry(
                oneSlot, oneSlot.seqBinlog, SLOT_NUMBER,
                { true } as BooleanSupplier, { nowMs.get() } as LongSupplier,
                BigStringStaging.DEFAULT_CHUNK_SIZE, flowMonitor, 0L)
        def scheduler = new ManualScheduler()
        long replId = oneSlot.seqBinlog.replId()

        when:
        registry.handleHello(101L, new HelloPayload(SLOT_NUMBER, oneSlot.bucketsPerSlot, '127.0.0.1:7381', replId, 0L))
        registry.handleHello(102L, new HelloPayload(SLOT_NUMBER, oneSlot.bucketsPerSlot, '127.0.0.1:7382', replId, 0L))
        assert flowMonitor.acquireBudget(200) == 200

        def r1 = registry.handleFetch(101L, new FetchPayload(0L, 2048, 0), scheduler)
        def r2 = registry.handleFetch(102L, new FetchPayload(0L, 2048, 0), scheduler)
        assert r1 instanceof DeferredResult
        assert r2 instanceof DeferredResult

        nowMs.addAndGet(1000L)
        scheduler.fire(0)
        scheduler.fire(1)

        def p1 = (FetchBatchPayload) ((DeferredResult) r1).future().get().payload()
        def p2 = (FetchBatchPayload) ((DeferredResult) r2).future().get().payload()
        int bytes1 = p1.recordBytes().length
        int bytes2 = p2.recordBytes().length

        nowMs.addAndGet(1000L)
        long reportedBps = flowMonitor.transferredBytesPerSecond()

        then:
        println "PROBE 102.2a: bytes1=${bytes1}, bytes2=${bytes2}, total=${bytes1 + bytes2}, limit=200, reportedBps=${reportedBps}"
        bytes1 > 0
        bytes2 > 1000
        bytes1 + bytes2 > 1400
        reportedBps == 200L

        cleanup:
        registry.cleanUp()
        oneSlot.cleanUp()
    }

    def '102.2b: executeDeferredSnapshotNext bypasses ReplFlowMonitor on early wakeup, multi-session contention, sync path, and dynamic disable'() {
        given:
        def oneSlot = createIsolatedSlot('slot_102_2b', true)
        for (int i = 0; i < 12; i++) {
            putKey(oneSlot, "sk_${i}", "sv_${i}_" + ('w' * 150))
        }
        def nowMs = new AtomicLong(30_000L)
        def limit = new AtomicLong(90L)
        def flowMonitor = new ReplFlowMonitor({ limit.get() } as LongSupplier, { nowMs.get() } as LongSupplier)
        def registry = new DownstreamRegistry(
                oneSlot, oneSlot.seqBinlog, SLOT_NUMBER,
                { true } as BooleanSupplier, { nowMs.get() } as LongSupplier,
                BigStringStaging.DEFAULT_CHUNK_SIZE, flowMonitor, 0L)
        def scheduler = new ManualScheduler()

        when: 'case 1: single session early timer wakeup (999 ms < 1000 ms window)'
        registry.handleHello(201L, new HelloPayload(SLOT_NUMBER, oneSlot.bucketsPerSlot, '127.0.0.1:7381', 0L, 0L))
        assert flowMonitor.acquireBudget(90) == 90
        def earlyRes = registry.handleSnapshotNext(201L, new SnapshotNextPayload(2048), scheduler)
        assert earlyRes instanceof DeferredResult
        nowMs.addAndGet(999L) // 1ms before window rolls!
        scheduler.fire(0)
        int earlyBytes = ((SnapshotDataPayload) ((DeferredResult) earlyRes).future().get().payload()).batchBytes().length
        nowMs.addAndGet(1L) // roll to window 2
        long earlyReportedBps = flowMonitor.transferredBytesPerSecond()

        and: 'case 2: two snapshot sessions waking up in window 2'
        registry.handleHello(202L, new HelloPayload(SLOT_NUMBER, oneSlot.bucketsPerSlot, '127.0.0.1:7382', 0L, 0L))
        registry.handleHello(203L, new HelloPayload(SLOT_NUMBER, oneSlot.bucketsPerSlot, '127.0.0.1:7383', 0L, 0L))
        assert flowMonitor.acquireBudget(90) == 90
        def s1 = registry.handleSnapshotNext(202L, new SnapshotNextPayload(2048), scheduler)
        def s2 = registry.handleSnapshotNext(203L, new SnapshotNextPayload(2048), scheduler)
        nowMs.addAndGet(1000L) // roll to window 3
        scheduler.fire(1)
        scheduler.fire(2)
        int snapBytes1 = ((SnapshotDataPayload) ((DeferredResult) s1).future().get().payload()).batchBytes().length
        int snapBytes2 = ((SnapshotDataPayload) ((DeferredResult) s2).future().get().payload()).batchBytes().length
        nowMs.addAndGet(1000L) // roll to window 4
        long contentionReportedBps = flowMonitor.transferredBytesPerSecond()

        and: 'case 3: sync path (timerScheduler == null) when allowed == 0'
        assert flowMonitor.acquireBudget(90) == 90
        def syncRes = registry.handleSnapshotNext(202L, new SnapshotNextPayload(2048), null)
        int syncBypassBytes = ((SnapshotDataPayload) ((SyncResult) syncRes).reply().payload()).batchBytes().length
        nowMs.addAndGet(1000L) // roll to window 5
        long syncReportedBps = flowMonitor.transferredBytesPerSecond()

        and: 'case 4: dynamic disable (limit -> 0) while deferred causes spurious refund wiping windowUsedBytes'
        registry.handleHello(204L, new HelloPayload(SLOT_NUMBER, oneSlot.bucketsPerSlot, '127.0.0.1:7384', 0L, 0L))
        assert flowMonitor.acquireBudget(90) == 90
        def dynRes = registry.handleSnapshotNext(204L, new SnapshotNextPayload(4096), scheduler)
        assert dynRes instanceof DeferredResult
        // Operator disables throttling in the same window!
        limit.set(0L)
        // Fire deferred callback: allowed = 4096 (not acquired!), batch < 4096 -> refund(unused) wipes the 90 bytes!
        scheduler.fire(3)
        int dynBytes = ((SnapshotDataPayload) ((DeferredResult) dynRes).future().get().payload()).batchBytes().length
        nowMs.addAndGet(1000L)
        long dynReportedBps = flowMonitor.transferredBytesPerSecond()

        then:
        println "PROBE 102.2b: earlyBytes=${earlyBytes} (reportedBps=${earlyReportedBps}); contention snapBytes1=${snapBytes1}, snapBytes2=${snapBytes2} (reportedBps=${contentionReportedBps}); syncBypassBytes=${syncBypassBytes} (reportedBps=${syncReportedBps}); dynDisable bytes=${dynBytes} (reportedBps=${dynReportedBps}, expected>=90+dynBytes)"
        earlyBytes > 1000
        earlyReportedBps == 90L
        snapBytes1 > 90
        snapBytes2 > 1000
        contentionReportedBps == 90L
        syncBypassBytes > 1000
        syncReportedBps == 90L
        dynBytes > 0 && dynBytes < 4096
        dynReportedBps == 0L

        cleanup:
        registry.cleanUp()
        oneSlot.cleanUp()
    }

    private static class InMemoryUpstreamTransport implements UpstreamTransport {
        final DownstreamRegistry masterRegistry
        final ManualScheduler masterScheduler
        final List<HelloPayload> sentHellos = []
        final List<HiPayload> receivedHis = []
        final List<ErrorPayload> receivedErrors = []
        final List<Runnable> pendingDeliveries = []
        boolean connected = false
        UpstreamSession session

        InMemoryUpstreamTransport(DownstreamRegistry masterRegistry, ManualScheduler masterScheduler) {
            this.masterRegistry = masterRegistry
            this.masterScheduler = masterScheduler
        }

        @Override
        boolean isConnected() {
            return connected
        }

        @Override
        void connect(String host, int port, Runnable onConnected, java.util.function.Consumer<Throwable> onDisconnected) {
            connected = true
            onConnected.run()
        }

        @Override
        void send(long sessionId, short slot, ReplMessageType type, ReplContent payload) {
            if (type == ReplMessageType.HELLO) {
                sentHellos.add((HelloPayload) payload)
                def wire = masterRegistry.handleHello(sessionId, (HelloPayload) payload)
                pendingDeliveries.add({ deliver(sessionId, slot, wire) } as Runnable)
            } else if (type == ReplMessageType.SNAPSHOT_NEXT) {
                // No need to stream snapshot once we observed HI(FULL_SNAPSHOT)
            } else if (type == ReplMessageType.FETCH) {
                def res = masterRegistry.handleFetch(sessionId, (FetchPayload) payload, masterScheduler)
                deliverResult(sessionId, slot, res)
            } else if (type == ReplMessageType.BYE) {
                masterRegistry.handleBye(sessionId)
            }
        }

        void drainDeliveries(int maxSteps = 20) {
            int steps = 0
            while (!pendingDeliveries.isEmpty() && steps++ < maxSteps) {
                def task = pendingDeliveries.remove(0)
                task.run()
            }
        }

        private void deliverResult(long sessionId, short slot, DownstreamRegistry.HandleResult res) {
            if (res instanceof SyncResult sr) {
                pendingDeliveries.add({ deliver(sessionId, slot, sr.reply()) } as Runnable)
            } else if (res instanceof DeferredResult dr) {
                dr.future().whenComplete { wire, err ->
                    if (wire != null) {
                        pendingDeliveries.add({ deliver(sessionId, slot, wire) } as Runnable)
                    }
                }
            }
        }

        private void deliver(long sessionId, short slot, DownstreamRegistry.WireReply wire) {
            def buf = io.activej.bytebuf.ByteBuf.wrapForWriting(new byte[wire.payload().encodeLength()])
            wire.payload().encodeTo(buf)
            byte[] raw = buf.asArray()
            if (wire.type() == ReplMessageType.HI) {
                receivedHis.add(HiPayload.decode(raw))
            } else if (wire.type() == ReplMessageType.ERROR) {
                receivedErrors.add(ErrorPayload.decode(raw))
            }
            if (session != null && session.state() != UpstreamSession.State.CLOSED) {
                session.onMessage(sessionId, wire.type(), raw)
            }
        }

        @Override
        void close() {
            connected = false
        }
    }

    private static class MemCheckpoint implements UpstreamSession.CheckpointStore {
        long replId
        long lsn

        MemCheckpoint(long replId, long lsn) {
            this.replId = replId
            this.lsn = lsn
        }

        @Override
        long loadReplId() { replId }

        @Override
        long loadAppliedLsn() { lsn }

        @Override
        void save(long replId, long appliedLsn) {
            this.replId = replId
            this.lsn = appliedLsn
        }

        @Override
        void clear() {
            this.replId = 0L
            this.lsn = 0L
        }
    }

    def '102.3a: shiftReplId with parked FETCH causes REPLID_MISMATCH -> clearCheckpoint -> FULL_SNAPSHOT'() {
        given:
        def masterSlot = createIsolatedSlot('master_102_3a', true)
        def slaveSlot = createIsolatedSlot('slave_102_3a', false)
        putKey(masterSlot, 'key1', 'val1')
        long oldReplId = masterSlot.seqBinlog.replId()
        long syncedLsn = masterSlot.seqBinlog.headLsn()
        assert syncedLsn > 0L

        def masterRegistry = new DownstreamRegistry(masterSlot, masterSlot.seqBinlog)
        def masterSched = new ManualScheduler()
        def slaveSched = new ManualScheduler()
        def transport = new InMemoryUpstreamTransport(masterRegistry, masterSched)
        def cp = new MemCheckpoint(oldReplId, syncedLsn)
        def session = new UpstreamSession(
                slaveSlot, SLOT_NUMBER, '127.0.0.1', 7379, '127.0.0.1:7380',
                transport, cp, slaveSched, 0L, DictMap.getInstance(), null, null,
                1024 * 1024, 1024 * 1024, 1000, 4000L, 64 * 1024L, null)
        transport.session = session

        when: 'slave starts and parks a long-poll FETCH'
        session.start()
        transport.drainDeliveries()
        assert transport.sentHellos.size() == 1
        assert transport.receivedHis[0].mode() == HiMode.INCREMENTAL
        assert masterRegistry.pendingFetchCount() == 1

        and: 'master shifts replId (commitAsMasterRole -> seqBinlog.shiftReplId)'
        masterSlot.seqBinlog.shiftReplId(oldReplId + 1L)
        transport.drainDeliveries()

        then: 'PendingFetch.onCancelled -> ERROR(REPLID_MISMATCH) -> clearCheckpoint -> HELLO(0,0) -> HI(FULL_SNAPSHOT)'
        println "PROBE 102.3a: errors=${transport.receivedErrors}, hello2=(replId=${transport.sentHellos[1].savedReplId()}, lsn=${transport.sentHellos[1].savedLsn()}), hi2=${transport.receivedHis[1].mode()}"
        transport.receivedErrors.size() == 1
        transport.receivedErrors[0].code() == ReplErrorCode.REPLID_MISMATCH
        transport.sentHellos.size() == 2
        transport.sentHellos[1].savedReplId() == 0L
        transport.sentHellos[1].savedLsn() == 0L
        transport.receivedHis[1].mode() == HiMode.FULL_SNAPSHOT

        cleanup:
        session.close()
        masterRegistry.cleanUp()
        masterSlot.cleanUp()
        slaveSlot.cleanUp()
    }

    def '102.3b: shiftReplId with un-parked FETCH and handleFetchBatch replId mismatch both clearCheckpoint -> FULL_SNAPSHOT'() {
        given:
        def masterSlot = createIsolatedSlot('master_102_3b', true)
        def slaveSlot = createIsolatedSlot('slave_102_3b', false)
        putKey(masterSlot, 'key1', 'val1')
        long oldReplId = masterSlot.seqBinlog.replId()
        long syncedLsn = masterSlot.seqBinlog.headLsn()

        def masterRegistry = new DownstreamRegistry(masterSlot, masterSlot.seqBinlog)
        def masterSched = new ManualScheduler()
        def slaveSched = new ManualScheduler()

        // Custom transport that pauses FETCH delivery so we can shiftReplId BEFORE FETCH reaches master
        def queuedFetch = []
        def sentHellos = []
        def receivedHis = []
        def receivedErrors = []
        UpstreamSession sessionRef = null
        def transport = new UpstreamTransport() {
            boolean conn = false

            @Override
            boolean isConnected() { conn }

            @Override
            void connect(String h, int p, Runnable onC, java.util.function.Consumer<Throwable> onD) {
                conn = true
                onC.run()
            }

            @Override
            void send(long sid, short s, ReplMessageType type, ReplContent payload) {
                if (type == ReplMessageType.HELLO) {
                    sentHellos.add((HelloPayload) payload)
                    def wire = masterRegistry.handleHello(sid, (HelloPayload) payload)
                    def buf = io.activej.bytebuf.ByteBuf.wrapForWriting(new byte[wire.payload().encodeLength()])
                    wire.payload().encodeTo(buf)
                    byte[] raw = buf.asArray()
                    receivedHis.add(HiPayload.decode(raw))
                    sessionRef.onMessage(sid, wire.type(), raw)
                } else if (type == ReplMessageType.FETCH) {
                    queuedFetch.add([sid, (FetchPayload) payload])
                } else if (type == ReplMessageType.SNAPSHOT_NEXT) {
                    // stop after observing FULL_SNAPSHOT
                }
            }

            @Override
            void close() { conn = false }
        }

        def cp = new MemCheckpoint(oldReplId, syncedLsn)
        def session = new UpstreamSession(
                slaveSlot, SLOT_NUMBER, '127.0.0.1', 7379, '127.0.0.1:7380',
                transport, cp, slaveSched, 0L, DictMap.getInstance(), null, null,
                1024 * 1024, 1024 * 1024, 0, 4000L, 64 * 1024L, null)
        sessionRef = session

        when: 'slave handshakes incrementally, then master shifts replId BEFORE un-parked FETCH arrives'
        session.start()
        assert receivedHis[0].mode() == HiMode.INCREMENTAL
        assert queuedFetch.size() == 1
        assert masterRegistry.pendingFetchCount() == 0

        masterSlot.seqBinlog.shiftReplId(oldReplId + 2L)

        // Deliver the un-parked FETCH now -> hits DownstreamRegistry.handleFetch line 589
        def entry = queuedFetch.remove(0)
        long reqSid = (long) entry[0]
        FetchPayload fp = (FetchPayload) entry[1]
        def res = masterRegistry.handleFetch(reqSid, fp, masterSched)
        assert res instanceof SyncResult
        def errWire = ((SyncResult) res).reply()
        def errBuf = io.activej.bytebuf.ByteBuf.wrapForWriting(new byte[errWire.payload().encodeLength()])
        errWire.payload().encodeTo(errBuf)
        byte[] errRaw = errBuf.asArray()
        receivedErrors.add(ErrorPayload.decode(errRaw))
        session.onMessage(reqSid, errWire.type(), errRaw)

        and: 'also test handleFetchBatch replId mismatch directly (line 712)'
        def cp2 = new MemCheckpoint(oldReplId, syncedLsn)
        def sentHellos2 = []
        def receivedHis2 = []
        UpstreamSession sessionRef2 = null
        def transport2 = new UpstreamTransport() {
            boolean conn = false
            @Override boolean isConnected() { conn }
            @Override void connect(String h, int p, Runnable onC, java.util.function.Consumer<Throwable> onD) { conn = true; onC.run() }
            @Override void send(long sId, short s, ReplMessageType type, ReplContent payload) {
                if (type == ReplMessageType.HELLO) {
                    sentHellos2.add((HelloPayload) payload)
                    if (sentHellos2.size() == 1) {
                        // Reply HI(INCREMENTAL) with oldReplId so session enters STREAMING
                        def hi = new HiPayload(HiMode.INCREMENTAL, oldReplId, syncedLsn, syncedLsn, false, true)
                        def b = io.activej.bytebuf.ByteBuf.wrapForWriting(new byte[hi.encodeLength()])
                        hi.encodeTo(b)
                        receivedHis2.add(hi)
                        sessionRef2.onMessage(sId, ReplMessageType.HI, b.asArray())
                    } else {
                        def w = masterRegistry.handleHello(sId, (HelloPayload) payload)
                        def b = io.activej.bytebuf.ByteBuf.wrapForWriting(new byte[w.payload().encodeLength()])
                        w.payload().encodeTo(b)
                        receivedHis2.add(HiPayload.decode(b.asArray()))
                        sessionRef2.onMessage(sId, w.type(), b.asArray())
                    }
                }
            }
            @Override void close() { conn = false }
        }
        def session2 = new UpstreamSession(
                slaveSlot, SLOT_NUMBER, '127.0.0.1', 7379, '127.0.0.1:7380',
                transport2, cp2, slaveSched, 0L, DictMap.getInstance(), null, null,
                1024 * 1024, 1024 * 1024, 0, 4000L, 64 * 1024L, null)
        sessionRef2 = session2
        session2.start()
        // Deliver FETCH_BATCH carrying newReplId (oldReplId + 2L != savedReplId)
        def mismatchedBatch = new FetchBatchPayload(oldReplId + 2L, syncedLsn, syncedLsn, false, true, new byte[0])
        def bb = io.activej.bytebuf.ByteBuf.wrapForWriting(new byte[mismatchedBatch.encodeLength()])
        mismatchedBatch.encodeTo(bb)
        session2.onMessage(session2.sessionId(), ReplMessageType.FETCH_BATCH, bb.asArray())

        then:
        println "PROBE 102.3b (unparked FETCH): err=${receivedErrors[0].code()}, hello2=(replId=${sentHellos[1].savedReplId()}, lsn=${sentHellos[1].savedLsn()}), hi2=${receivedHis[1].mode()}"
        println "PROBE 102.3b (handleFetchBatch): hello2=(replId=${sentHellos2[1].savedReplId()}, lsn=${sentHellos2[1].savedLsn()}), hi2=${receivedHis2[1].mode()}"
        receivedErrors[0].code() == ReplErrorCode.REPLID_MISMATCH
        sentHellos[1].savedReplId() == 0L
        receivedHis[1].mode() == HiMode.FULL_SNAPSHOT
        sentHellos2[1].savedReplId() == 0L
        receivedHis2[1].mode() == HiMode.FULL_SNAPSHOT

        cleanup:
        session.close()
        session2.close()
        masterRegistry.cleanUp()
        masterSlot.cleanUp()
        slaveSlot.cleanUp()
    }

    def '102.4: InfoCommand INFO replication and bare INFO throw IllegalStateException when worker owns no slot'() {
        given:
        LocalPersistTest.prepareLocalPersist((byte) 1, (short) 2)
        MultiWorkerServer.STATIC_GLOBAL_V.socketInspector = new SocketInspector()
        def localPersist = LocalPersist.getInstance()
        long otherTid = Thread.currentThread().threadId() + 12345L
        localPersist.fixSlotThreadId((short) 0, otherTid)
        localPersist.fixSlotThreadId((short) 1, otherTid)

        boolean prevClusterEnabled = ConfForGlobal.clusterEnabled

        when: 'INFO replication is executed on a worker thread that owns no slot'
        def replCmd = new InfoCommand(new IGroup('info', ['info'.bytes, 'replication'.bytes] as byte[][], null))
        IllegalStateException replEx = null
        try {
            replCmd.handle()
        } catch (IllegalStateException e) {
            replEx = e
        }

        and: 'bare INFO (allSectionsWithKeyspace) is executed on the same thread'
        def bareCmd = new InfoCommand(new IGroup('info', ['info'.bytes] as byte[][], null))
        IllegalStateException bareEx = null
        try {
            bareCmd.handle()
        } catch (IllegalStateException e) {
            bareEx = e
        }

        and: 'INFO server succeeds on the same thread (uses firstOneSlot + initializedOneSlots fallback)'
        def serverCmd = new InfoCommand(new IGroup('info', ['info'.bytes, 'server'.bytes] as byte[][], null))
        def serverReply = serverCmd.handle()

        and: 'verify LocalPersist.firstOneSlot() returns null in cluster mode when multiShard is null'
        ConfForGlobal.clusterEnabled = true
        def clusterFirstSlot = localPersist.firstOneSlot()
        def initializedCount = localPersist.initializedOneSlots().size()

        then:
        println "PROBE 102.4: replEx=${replEx?.message}, bareEx=${bareEx?.message}, serverReplyClass=${serverReply.class.simpleName}, clusterFirstSlot=${clusterFirstSlot}, initializedCount=${initializedCount}"
        replEx != null
        replEx.message.contains('No one slot for current thread')
        bareEx != null
        bareEx.message.contains('No one slot for current thread')
        serverReply instanceof BulkReply
        clusterFirstSlot == null
        initializedCount == 2

        cleanup:
        ConfForGlobal.clusterEnabled = prevClusterEnabled
        localPersist.cleanUp()
    }
}
