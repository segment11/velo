package io.velo.repl.v2

import io.activej.config.Config
import io.velo.CompressedValue
import io.velo.KeyHash
import io.velo.SnowFlake
import io.velo.command.IGroup
import io.velo.command.InfoCommand
import io.velo.persist.LocalPersist
import io.velo.persist.LocalPersistTest
import io.velo.persist.OneSlot
import io.velo.repl.ReplContent
import io.velo.repl.v2.ReplPayloads.FetchBatchPayload
import io.velo.repl.v2.ReplPayloads.FetchPayload
import io.velo.repl.v2.ReplPayloads.HelloPayload
import io.velo.repl.v2.ReplPayloads.HiMode
import io.velo.repl.v2.ReplPayloads.HiPayload
import io.velo.repl.v2.ReplPayloads.SnapshotDataPayload
import io.velo.repl.v2.ReplPayloads.SnapshotNextPayload
import spock.lang.Specification
import spock.lang.TempDir

import java.nio.file.Path
import java.util.concurrent.atomic.AtomicLong
import java.util.function.Consumer

class Bug102DiscoveryProbeTempSpec extends Specification {

    @TempDir
    Path tempDir

    private OneSlot createIsolatedSlot(String name) {
        def persistDir = tempDir.resolve(name).toFile()
        persistDir.mkdirs()
        def oneSlot = new OneSlot((short) 0, (short) 1, new SnowFlake(1, 1), persistDir, Config.create())
        oneSlot.initFds()
        oneSlot.setOwner(io.velo.ShardOwner.forTestThreadId(0, Thread.currentThread().threadId()))
        return oneSlot
    }

    def '102.1 stale PendingThrottle from prior connection consumes new SnapshotReader batch after handleHello'() {
        given:
        def oneSlot = createIsolatedSlot('bug102-1')
        oneSlot.dynConfig.binlogOn = true
        for (int i = 0; i < 5; i++) {
            def key = "k${i}"
            def kh = KeyHash.hash(key.bytes)
            def bi = (int) (Math.abs(kh) % oneSlot.bucketsPerSlot)
            def cv = new CompressedValue()
            cv.seq = i + 1L
            cv.keyHash = kh
            cv.compressedData = ("value-" + i + "-" + ("x" * 200)).bytes
            oneSlot.putIfSeqBigger(key, bi, cv, true)
        }

        def nowMs = new AtomicLong(1000L)
        def flowMonitor = new ReplFlowMonitor({ -> 100L }, { -> nowMs.get() })
        def registry = new DownstreamRegistry(
                oneSlot, oneSlot.seqBinlog, (short) 1,
                { -> true }, { -> nowMs.get() },
                BigStringStaging.DEFAULT_CHUNK_SIZE, flowMonitor, 64 * 1024L)

        long sessionId = 42L
        def hello = new HelloPayload((short) 1, oneSlot.bucketsPerSlot, '127.0.0.1:7380', 0L, 0L)

        def hi1 = registry.handleHello(sessionId, hello)
        assert hi1.type() == ReplMessageType.HI

        // Exhaust flowMonitor budget in window 1
        assert flowMonitor.acquireBudget(100) == 100

        Runnable staleTimerTask = null
        DownstreamRegistry.TimerScheduler scheduler = { long delayMs, Runnable task ->
            staleTimerTask = task
            return { -> } as DownstreamRegistry.Cancellable
        }
        def deferred1 = registry.handleSnapshotNext(sessionId, new SnapshotNextPayload(300), scheduler)
        assert deferred1 instanceof DownstreamRegistry.DeferredResult
        assert staleTimerTask != null

        when:
        // Client reconnects with same sessionId and sends a fresh HELLO before stale timer fires
        def hi2 = registry.handleHello(sessionId, hello)
        assert hi2.type() == ReplMessageType.HI

        // Advance clock to next window and fire the stale timer from connection 1
        nowMs.addAndGet(1000L)
        staleTimerTask.run()

        // Connection 2 now drains all remaining snapshot batches
        int keysReceived = 0
        while (true) {
            nowMs.addAndGet(1000L)
            def r = registry.handleSnapshotNext(sessionId, new SnapshotNextPayload(300), scheduler)
            assert r instanceof DownstreamRegistry.SyncResult
            def payload = (SnapshotDataPayload) ((DownstreamRegistry.SyncResult) r).reply().payload()
            def batch = SnapshotItem.SnapshotBatch.decode(payload.batchBytes())
            keysReceived += batch.items().count { it instanceof SnapshotItem.KvEntryItem }
            if (payload.done()) {
                break
            }
        }
        println ">>> 102.1 keysReceived=${keysReceived} (expected 5 without bug)"

        then:
        keysReceived < 5

        cleanup:
        oneSlot?.cleanUp()
    }

    def '102.2 executeDeferredSnapshotNext and executeDeferredFetch bypass ReplFlowMonitor when budget is 0 on wakeup'() {
        given:
        def oneSlot = createIsolatedSlot('bug102-2')
        oneSlot.dynConfig.binlogOn = true
        for (int i = 0; i < 10; i++) {
            def key = "key-${i}"
            def kh = KeyHash.hash(key.bytes)
            def bi = (int) (Math.abs(kh) % oneSlot.bucketsPerSlot)
            def cv = new CompressedValue()
            cv.seq = i + 1L
            cv.keyHash = kh
            cv.compressedData = ("v-" + ("a" * 300)).bytes
            oneSlot.putIfSeqBigger(key, bi, cv, true)
        }

        def nowMs = new AtomicLong(1000L)
        def flowMonitor = new ReplFlowMonitor({ -> 350L }, { -> nowMs.get() })
        def registry = new DownstreamRegistry(
                oneSlot, oneSlot.seqBinlog, (short) 1,
                { -> true }, { -> nowMs.get() },
                BigStringStaging.DEFAULT_CHUNK_SIZE, flowMonitor, 0L)

        def hiA = registry.handleHello(101L, new HelloPayload((short) 1, oneSlot.bucketsPerSlot, '127.0.0.1:7381', oneSlot.seqBinlog.replId(), 0L))
        def hiB = registry.handleHello(102L, new HelloPayload((short) 1, oneSlot.bucketsPerSlot, '127.0.0.1:7382', oneSlot.seqBinlog.replId(), 0L))
        assert ((HiPayload) hiA.payload()).mode() == HiMode.INCREMENTAL
        assert ((HiPayload) hiB.payload()).mode() == HiMode.INCREMENTAL

        assert flowMonitor.acquireBudget(350) == 350

        List<Runnable> scheduledTasks = []
        DownstreamRegistry.TimerScheduler scheduler = { long delayMs, Runnable task ->
            scheduledTasks.add(task)
            return { -> } as DownstreamRegistry.Cancellable
        }

        def resA = registry.handleFetch(101L, new FetchPayload(0L, 2048, 0), scheduler)
        def resB = registry.handleFetch(102L, new FetchPayload(0L, 2048, 0), scheduler)
        assert resA instanceof DownstreamRegistry.DeferredResult
        assert resB instanceof DownstreamRegistry.DeferredResult
        assert scheduledTasks.size() == 2

        when:
        nowMs.addAndGet(1000L)
        scheduledTasks[0].run()
        scheduledTasks[1].run()

        def replyA = ((DownstreamRegistry.DeferredResult) resA).future().getNow(null)
        def replyB = ((DownstreamRegistry.DeferredResult) resB).future().getNow(null)
        int bytesA = ((FetchBatchPayload) replyA.payload()).recordBytes().length
        int bytesB = ((FetchBatchPayload) replyB.payload()).recordBytes().length

        nowMs.addAndGet(1000L)
        long reportedBps = flowMonitor.transferredBytesPerSecond()
        println ">>> 102.2 limit=350 bytesA=${bytesA} bytesB=${bytesB} total=${bytesA + bytesB} reportedBps=${reportedBps}"

        then:
        bytesA > 0
        bytesB > 1000
        bytesA + bytesB > 350 * 4
        reportedBps == 350L

        cleanup:
        oneSlot?.cleanUp()
    }

    def '102.3 UpstreamSession clears checkpoint on REPLID_MISMATCH, defeating PSYNC2 partial resync after shiftReplId'() {
        given:
        def masterSlot = createIsolatedSlot('bug102-3-m')
        def slaveSlot = createIsolatedSlot('bug102-3-s')
        masterSlot.dynConfig.binlogOn = true
        slaveSlot.dynConfig.binlogOn = false

        long oldReplId = masterSlot.seqBinlog.replId()
        def key = 'k1'
        def kh = KeyHash.hash(key.bytes)
        def bi = (int) (Math.abs(kh) % masterSlot.bucketsPerSlot)
        def cv = new CompressedValue()
        cv.seq = 1L
        cv.keyHash = kh
        cv.compressedData = 'hello'.bytes
        masterSlot.putIfSeqBigger(key, bi, cv, true)
        long syncedLsn = masterSlot.seqBinlog.headLsn()
        assert syncedLsn > 0

        def masterRegistry = new DownstreamRegistry(
                masterSlot, masterSlot.seqBinlog, (short) 1,
                { -> true }, System::currentTimeMillis, BigStringStaging.DEFAULT_CHUNK_SIZE)

        long savedReplId = oldReplId
        long savedLsn = syncedLsn
        def checkpointStore = new UpstreamSession.CheckpointStore() {
            @Override long loadReplId() { return savedReplId }
            @Override long loadAppliedLsn() { return savedLsn }
            @Override void save(long r, long l) { savedReplId = r; savedLsn = l }
            @Override void clear() { savedReplId = 0L; savedLsn = 0L }
        }

        List<HelloPayload> sentHellos = []
        List<HiMode> receivedHiModes = []
        UpstreamSession session = null

        def transport = new UpstreamTransport() {
            boolean connected = false
            @Override
            void connect(String host, int port, Runnable onConnected, Consumer<Throwable> onDisconnected) {
                connected = true
                onConnected.run()
            }
            @Override
            void send(long sid, short slot, ReplMessageType type, ReplContent payload) {
                if (type == ReplMessageType.HELLO) {
                    def hp = (HelloPayload) payload
                    sentHellos.add(hp)
                    def reply = masterRegistry.handleHello(sid, hp)
                    if (reply.type() == ReplMessageType.HI) {
                        receivedHiModes.add(((HiPayload) reply.payload()).mode())
                    }
                    session.onMessage(sid, reply.type(), encodeContent(reply.payload()))
                } else if (type == ReplMessageType.FETCH) {
                    def fp = (FetchPayload) payload
                    def res = masterRegistry.handleFetch(sid, fp, { d, t -> ({ -> } as DownstreamRegistry.Cancellable) })
                    if (res instanceof DownstreamRegistry.SyncResult sr) {
                        session.onMessage(sid, sr.reply().type(), encodeContent(sr.reply().payload()))
                    } else if (res instanceof DownstreamRegistry.DeferredResult dr) {
                        dr.future().whenComplete { wr, err ->
                            if (wr != null) {
                                session.onMessage(sid, wr.type(), encodeContent(wr.payload()))
                            }
                        }
                    }
                }
            }
            @Override void close() { connected = false }
            @Override boolean isConnected() { return connected }
        }

        session = new UpstreamSession(
                slaveSlot, (short) 1, '127.0.0.1', 7379, '127.0.0.1:7380',
                transport, checkpointStore,
                { d, t -> ({ -> } as DownstreamRegistry.Cancellable) })

        when:
        session.start()
        assert session.state() == UpstreamSession.State.STREAMING
        assert sentHellos.size() == 1
        assert receivedHiModes == [HiMode.INCREMENTAL]
        assert masterRegistry.pendingFetchCount() == 1

        masterSlot.seqBinlog.shiftReplId(oldReplId + 1L)
        println ">>> 102.3 sentHellos[1]=${sentHellos[1]} receivedHiModes=${receivedHiModes}"

        then:
        sentHellos.size() == 2
        sentHellos[1].savedReplId() == 0L
        receivedHiModes[1] == HiMode.FULL_SNAPSHOT

        cleanup:
        session?.close()
        masterSlot?.cleanUp()
        slaveSlot?.cleanUp()
    }

    def '102.4 InfoCommand.replication throws IllegalStateException when worker 0 owns no initialized slot'() {
        given:
        LocalPersistTest.prepareLocalPersist((byte) 1, (short) 2)
        def localPersist = LocalPersist.getInstance()
        long otherTid = Thread.currentThread().threadId() + 99999L
        localPersist.fixSlotThreadId((short) 0, otherTid)
        localPersist.fixSlotThreadId((short) 1, otherTid)

        def iGroup = new IGroup('info', ['info'.bytes, 'replication'.bytes] as byte[][], null)
        def infoCmd = new InfoCommand(iGroup)

        when:
        infoCmd.handle()

        then:
        def ex = thrown(IllegalStateException)
        println ">>> 102.4 threw: ${ex}"
        ex.message.contains('No one slot for current thread')

        cleanup:
        localPersist.cleanUp()
    }

    private static byte[] encodeContent(ReplContent content) {
        def buf = io.activej.bytebuf.ByteBuf.wrapForWriting(new byte[content.encodeLength()])
        content.encodeTo(buf)
        return buf.getArray()
    }
}
