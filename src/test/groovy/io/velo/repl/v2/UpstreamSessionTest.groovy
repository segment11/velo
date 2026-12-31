package io.velo.repl.v2

import java.lang.reflect.Modifier
import java.nio.charset.StandardCharsets
import java.nio.file.Path
import java.util.concurrent.atomic.AtomicInteger
import java.util.function.BooleanSupplier
import java.util.function.Consumer
import java.util.function.LongSupplier

import io.activej.bytebuf.ByteBuf
import io.activej.config.Config
import io.activej.eventloop.Eventloop
import org.jetbrains.annotations.NotNull
import spock.lang.Specification
import spock.lang.TempDir

import io.velo.CompressedValue
import io.velo.Dict
import io.velo.DictMap
import io.velo.KeyHash
import io.velo.ShardOwner
import io.velo.SnowFlake
import io.velo.acl.AclUsers
import io.velo.persist.BigStringFiles
import io.velo.persist.Consts
import io.velo.persist.LocalPersist
import io.velo.persist.LocalPersistTest
import io.velo.persist.OneSlot
import io.velo.persist.Wal
import io.velo.repl.ReplContent
import io.velo.repl.v2.BinlogPayloadCodec.AclUpdatePayload
import io.velo.repl.v2.BinlogPayloadCodec.BigStringRefPayload
import io.velo.repl.v2.BinlogPayloadCodec.DictPayload
import io.velo.repl.v2.BinlogPayloadCodec.DynConfigPayload
import io.velo.repl.v2.BinlogPayloadCodec.UpdateSeqPayload
import io.velo.repl.v2.BinlogPayloadCodec.WalPutPayload
import io.velo.repl.v2.BinlogPayloadCodec.WireBigChunkItem
import io.velo.repl.v2.BinlogPayloadCodec.WireItem
import io.velo.repl.v2.BinlogPayloadCodec.WireRecordItem
import io.velo.repl.v2.DownstreamRegistry.Cancellable
import io.velo.repl.v2.DownstreamRegistry.DeferredResult
import io.velo.repl.v2.DownstreamRegistry.SyncResult
import io.velo.repl.v2.DownstreamRegistry.TimerScheduler
import io.velo.repl.v2.ReplPayloads.ByeAckPayload
import io.velo.repl.v2.ReplPayloads.ByePayload
import io.velo.repl.v2.ReplPayloads.ErrorPayload
import io.velo.repl.v2.ReplPayloads.FetchBatchPayload
import io.velo.repl.v2.ReplPayloads.FetchPayload
import io.velo.repl.v2.ReplPayloads.HelloPayload
import io.velo.repl.v2.ReplPayloads.HiMode
import io.velo.repl.v2.ReplPayloads.HiPayload
import io.velo.repl.v2.ReplPayloads.SnapshotDataPayload
import io.velo.repl.v2.ReplPayloads.SnapshotNextPayload

class UpstreamSessionTest extends Specification {
    static final short SLOT = 0
    static final short SLOT_NUMBER = 1

    def 'test observational fields are volatile'() {
        expect:
        Modifier.isVolatile(UpstreamSession.getDeclaredField(fieldName).modifiers)

        where:
        fieldName << [
                'state',
                'savedReplId',
                'appliedLsn',
                'activeReplId',
                'lastMasterHeadLsn',
                'lastMasterSeq',
                'lastMasterTimeMillis',
                'masterReadonly',
                'caughtUp',
        ]
    }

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
                CompressedValue.NULL_DICT_SEQ, 'dummy', new byte[1])
        slot.doPersist(walGroupIndex, 'dummy', new Wal.PutResult(true, isShortValue, dummyV, null, 0))
    }

    private static WalPutPayload makeWalPut(String key, long seq, String value, boolean isRemove = false) {
        def keyBytes = Wal.keyBytes(key)
        def keyHash = KeyHash.hash(keyBytes)
        def bucketIndex = KeyHash.bucketIndex(keyHash)
        if (isRemove) {
            return new WalPutPayload(seq, bucketIndex, keyHash, CompressedValue.EXPIRE_NOW,
                    CompressedValue.NULL_DICT_SEQ, key, [CompressedValue.SP_FLAG_DELETE_TMP] as byte[], true)
        }
        def cv = new CompressedValue()
        cv.setSeq(seq)
        cv.setKeyHash(keyHash)
        cv.setExpireAt(CompressedValue.NO_EXPIRE)
        cv.setDictSeqOrSpType(CompressedValue.SP_TYPE_SHORT_STRING)
        cv.setCompressedData(value.getBytes(StandardCharsets.UTF_8))
        return new WalPutPayload(seq, bucketIndex, keyHash, CompressedValue.NO_EXPIRE,
                CompressedValue.SP_TYPE_SHORT_STRING, key, cv.encodeAsShortString(), false)
    }

    private static BigStringRefPayload writeBigStringOnSlot(OneSlot slot, String key, long uuid, long seq, byte[] payload) {
        def keyBytes = Wal.keyBytes(key)
        def keyHash = KeyHash.hash(keyBytes)
        def bucketIndex = KeyHash.bucketIndex(keyHash)
        assert slot.getBigStringFiles().writeBigStringBytes(uuid, bucketIndex, keyHash, payload)
        def cv = new CompressedValue()
        cv.setSeq(seq)
        cv.setKeyHash(keyHash)
        cv.setExpireAt(CompressedValue.NO_EXPIRE)
        cv.setDictSeqOrSpType(CompressedValue.SP_TYPE_BIG_STRING)
        cv.setCompressedDataAsBigString(uuid, CompressedValue.NULL_DICT_SEQ)
        slot.put(key, bucketIndex, cv)
        return new BigStringRefPayload(uuid, seq, bucketIndex, keyHash,
                CompressedValue.NO_EXPIRE, CompressedValue.SP_TYPE_BIG_STRING, key, cv.encode())
    }

    private static byte[] patternBytes(int length, int seed = 31) {
        def bytes = new byte[length]
        for (int i = 0; i < length; i++) {
            bytes[i] = (byte) ((i * seed + 7) & 0xff)
        }
        return bytes
    }

    private static byte[] encodeContent(ReplContent content) {
        def bytes = new byte[content.encodeLength()]
        def buf = ByteBuf.wrapForWriting(bytes)
        content.encodeTo(buf)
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

    /** A TCP port nothing listens on: reserved, then released. */
    private static int freeClosedPort() {
        def ss = new ServerSocket(0)
        int port = ss.getLocalPort()
        ss.close()
        return port
    }

    static class InMemoryCheckpointStore implements UpstreamSession.CheckpointStore {
        long replId = 0L
        long appliedLsn = 0L
        int saveCount = 0
        int clearCount = 0
        RuntimeException failNextSave = null

        @Override
        long loadReplId() {
            return replId
        }

        @Override
        long loadAppliedLsn() {
            return appliedLsn
        }

        @Override
        void save(long replId, long appliedLsn) {
            if (failNextSave != null) {
                def ex = failNextSave
                failNextSave = null
                throw ex
            }
            this.replId = replId
            this.appliedLsn = appliedLsn
            saveCount++
        }

        @Override
        void clear() {
            this.replId = 0L
            this.appliedLsn = 0L
            clearCount++
        }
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

        boolean isActive() {
            return !cancelled && !fired
        }

        void fire() {
            if (!cancelled && !fired) {
                fired = true
                task.run()
            }
        }

        void forceFireEvenIfCancelled() {
            task.run()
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

        List<FakeTimerTask> activeTimers() {
            return scheduled.findAll { it.isActive() }
        }

        FakeTimerTask lastActive() {
            def active = activeTimers()
            return active.isEmpty() ? null : active.last()
        }
    }

    static class WireFrame {
        final long sessionId
        final short slot
        final ReplMessageType type
        final byte[] payloadBytes

        WireFrame(long sessionId, short slot, ReplMessageType type, byte[] payloadBytes) {
            this.sessionId = sessionId
            this.slot = slot
            this.type = type
            this.payloadBytes = payloadBytes
        }
    }

    static class InMemoryTransport implements UpstreamTransport {
        boolean connected = false
        boolean autoConnect = true
        int failConnectRemaining = 0
        int connectCalls = 0
        int closeCalls = 0
        Runnable onConnectedCb
        Consumer<Throwable> onDisconnectedCb
        final Queue<WireFrame> outbound = new ArrayDeque<>()
        final List<WireFrame> sentHistory = []
        RuntimeException sendFailure = null

        @Override
        void connect(@NotNull String host, int port, @NotNull Runnable onConnected, @NotNull Consumer<Throwable> onDisconnected) {
            connectCalls++
            this.onConnectedCb = onConnected
            this.onDisconnectedCb = onDisconnected
            if (failConnectRemaining > 0) {
                failConnectRemaining--
                connected = false
                onDisconnected.accept(new IOException("Simulated connect failure"))
                return
            }
            if (autoConnect) {
                connected = true
                onConnected.run()
            }
        }

        @Override
        void send(long sessionId, short slot, @NotNull ReplMessageType type, @NotNull ReplContent payload) {
            if (sendFailure != null) {
                def ex = sendFailure
                sendFailure = null
                throw ex
            }
            def frame = new WireFrame(sessionId, slot, type, encodeContent(payload))
            outbound.add(frame)
            sentHistory.add(frame)
        }

        @Override
        void close() {
            closeCalls++
            connected = false
        }

        @Override
        boolean isConnected() {
            return connected
        }

        void simulateDisconnect(Throwable cause = new IOException("Simulated disconnect")) {
            connected = false
            def cb = onDisconnectedCb
            if (cb != null) {
                cb.accept(cause)
            }
        }
    }

    static class InMemoryLink {
        final UpstreamSession upstream
        final InMemoryTransport transport
        final DownstreamRegistry downstream
        final FakeTimerScheduler masterTimers
        final Queue<WireFrame> serverToClient = new ArrayDeque<>()

        InMemoryLink(UpstreamSession upstream, InMemoryTransport transport,
                     DownstreamRegistry downstream, FakeTimerScheduler masterTimers) {
            this.upstream = upstream
            this.transport = transport
            this.downstream = downstream
            this.masterTimers = masterTimers
        }

        boolean pumpOne() {
            if (!transport.outbound.isEmpty()) {
                def frame = transport.outbound.poll()
                dispatchToMaster(frame)
                return true
            }
            if (!serverToClient.isEmpty()) {
                def frame = serverToClient.poll()
                upstream.onMessage(frame.sessionId, frame.type, frame.payloadBytes)
                return true
            }
            return false
        }

        int pumpAll(int maxSteps = 200) {
            int steps = 0
            while (steps < maxSteps && pumpOne()) {
                steps++
            }
            return steps
        }

        private void dispatchToMaster(WireFrame frame) {
            switch (frame.type) {
                case ReplMessageType.HELLO:
                    def r = downstream.handleHello(frame.sessionId, HelloPayload.decode(frame.payloadBytes))
                    enqueueReply(frame.sessionId, frame.slot, r)
                    break
                case ReplMessageType.SNAPSHOT_NEXT:
                    def r = downstream.handleSnapshotNext(frame.sessionId, SnapshotNextPayload.decode(frame.payloadBytes))
                    enqueueReply(frame.sessionId, frame.slot, r)
                    break
                case ReplMessageType.FETCH:
                    def res = downstream.handleFetch(frame.sessionId, FetchPayload.decode(frame.payloadBytes), masterTimers)
                    if (res instanceof SyncResult) {
                        enqueueReply(frame.sessionId, frame.slot, (res as SyncResult).reply())
                    } else if (res instanceof DeferredResult) {
                        (res as DeferredResult).future().thenAccept { reply ->
                            enqueueReply(frame.sessionId, frame.slot, reply)
                        }
                    }
                    break
                case ReplMessageType.BYE:
                    def r = downstream.handleBye(frame.sessionId)
                    enqueueReply(frame.sessionId, frame.slot, r)
                    break
                default:
                    throw new IllegalStateException("Unexpected client->master frame: " + frame.type)
            }
        }

        private void enqueueReply(long sessionId, short slot, DownstreamRegistry.WireReply reply) {
            serverToClient.add(new WireFrame(sessionId, slot, reply.type(), encodeContent(reply.payload())))
        }
    }

    static int pumpChain(List<InMemoryLink> links, int maxSteps = 500) {
        int total = 0
        while (total < maxSteps) {
            boolean progressed = false
            for (def link : links) {
                if (link.pumpOne()) {
                    progressed = true
                    total++
                }
            }
            if (!progressed) {
                break
            }
        }
        return total
    }

    static class FailingBigStringStaging extends BigStringStaging {
        private final BigStringFiles files
        private boolean failOnAccept = false

        FailingBigStringStaging(BigStringFiles bigStringFiles) {
            super(bigStringFiles)
            this.files = bigStringFiles
        }

        void setFailOnAccept(boolean fail) {
            this.failOnAccept = fail
        }

        @Override
        boolean acceptChunk(long uuid, int bucketIndex, long keyHash,
                            int totalLength, int offset, @NotNull byte[] chunkBytes) throws IOException {
            if (failOnAccept) {
                def bucketDir = new File(files.getBigStringDir(), String.valueOf(bucketIndex))
                bucketDir.mkdirs()
                def leftover = new File(bucketDir, "${uuid}_${keyHash}${BigStringStaging.TMP_SUFFIX}")
                leftover.bytes = [1, 2, 3] as byte[]
                throw new IOException("Injected disk error during big string staging")
            }
            return super.acceptChunk(uuid, bucketIndex, keyHash, totalLength, offset, chunkBytes)
        }
    }

    def 'test full snapshot to streaming lifecycle with dicts buckets WAL and 600 KB big string'() {
        given:
        def dictMap = DictMap.getInstance()
        resetDictMapToDir(dictMap, tempDir.resolve('master-dict-full').toFile())

        def masterSlot = createIsolatedSlot('full_master')
        def slaveSlot = createIsolatedSlot('full_slave')
        def masterBinlog = createBinlog('full_master_binlog', 1024 * 1024L, 4, 7001L)
        def masterRegistry = new DownstreamRegistry(
                masterSlot, masterBinlog, SLOT_NUMBER,
                { true } as BooleanSupplier, { 1000L } as LongSupplier, BigStringStaging.DEFAULT_CHUNK_SIZE)

        // Seed dict on master
        def userDict = new Dict('master-dict-bytes'.getBytes(StandardCharsets.UTF_8))
        userDict.setSeq(101)
        userDict.setKeyPrefixOrSuffix('user:')
        dictMap.putDictIfNotExist('user:', userDict)

        // Seed persisted bucket key
        def bucketKey = 'bucket:k1'
        def bucketCv = makeStringCv(bucketKey, 10L, 'bucket-val'.getBytes(StandardCharsets.UTF_8))
        int bIdx = KeyHash.bucketIndex(bucketCv.getKeyHash())
        masterSlot.put(bucketKey, bIdx, bucketCv)
        persistWalGroup(masterSlot, Wal.calcWalGroupIndex(bIdx), true)
        persistWalGroup(masterSlot, Wal.calcWalGroupIndex(bIdx), false)

        // Seed WAL key
        def walKey = 'wal:k2'
        def walCv = makeStringCv(walKey, 20L, 'wal-val'.getBytes(StandardCharsets.UTF_8))
        masterSlot.put(walKey, KeyHash.bucketIndex(walCv.getKeyHash()), walCv)

        // Seed 600 KB big string on master
        def bigKey = 'big:600k'
        def bigPayload = patternBytes(600 * 1024, 17)
        writeBigStringOnSlot(masterSlot, bigKey, 50001L, 30L, bigPayload)

        // Advance binlog head so baseLsn > 0
        long initialHead = masterBinlog.append(makeWalPut('seed:log', 1L, 'v0').toRecord())

        def checkpoint = new InMemoryCheckpointStore()
        def transport = new InMemoryTransport()
        def slaveTimers = new FakeTimerScheduler()
        def masterTimers = new FakeTimerScheduler()

        def session = new UpstreamSession(
                slaveSlot, SLOT_NUMBER, '127.0.0.1', 7379, '127.0.0.1:7380',
                transport, checkpoint, slaveTimers,
                42L, dictMap, null, null,
                128 * 1024, 1024 * 1024, 1000, 4000L, 64 * 1024L, null)
        def link = new InMemoryLink(session, transport, masterRegistry, masterTimers)

        def observedStates = [session.state()]

        expect: 'initial state is INIT'
        session.state() == UpstreamSession.State.INIT
        session.sessionId() == 42L
        session.masterHost() == '127.0.0.1'
        session.masterPort() == 7379
        session.slot() == SLOT
        !session.isCaughtUp()

        when: 'starting session -> HANDSHAKING'
        session.start()
        observedStates.add(session.state())

        then:
        session.state() == UpstreamSession.State.HANDSHAKING
        !session.isCaughtUp()
        !slaveSlot.isCanRead()
        transport.outbound.size() == 1
        transport.outbound.peek().type == ReplMessageType.HELLO

        when: 'master replies HI(FULL_SNAPSHOT) and slave enters SNAPSHOT'
        // Pump HELLO -> master, then HI -> slave
        assert link.pumpOne()
        assert link.pumpOne()
        observedStates.add(session.state())

        then:
        session.state() == UpstreamSession.State.SNAPSHOT
        !session.isCaughtUp()
        !slaveSlot.isCanRead()
        checkpoint.clearCount >= 1
        checkpoint.replId == 0L
        checkpoint.appliedLsn == 0L

        when: 'pumping all snapshot batches to completion while observing canRead stays false'
        boolean sawCanReadFalseDuringSnapshot = true
        while (session.state() == UpstreamSession.State.SNAPSHOT) {
            if (slaveSlot.isCanRead() || session.isCaughtUp()) {
                sawCanReadFalseDuringSnapshot = false
            }
            assert link.pumpOne()
        }
        observedStates.add(session.state())

        then: 'entered STREAMING with persisted checkpoint, waiting for first FETCH_BATCH'
        sawCanReadFalseDuringSnapshot
        observedStates == [
                UpstreamSession.State.INIT,
                UpstreamSession.State.HANDSHAKING,
                UpstreamSession.State.SNAPSHOT,
                UpstreamSession.State.STREAMING
        ]
        checkpoint.replId == 7001L
        checkpoint.appliedLsn == initialHead
        session.replId() == 7001L
        session.appliedLsn() == initialHead
        !session.isCaughtUp()
        !slaveSlot.isCanRead()

        when: 'slave sends FETCH which parks on master, then master idle wait timer fires returning empty FETCH_BATCH'
        assert link.pumpAll() > 0
        assert masterRegistry.pendingFetchCount() == 1
        masterTimers.lastActive().fire()
        assert link.pumpOne()

        then: 'single readiness invariant enables caughtUp and canRead on empty idle FETCH_BATCH'
        session.state() == UpstreamSession.State.STREAMING
        session.isCaughtUp()
        slaveSlot.isCanRead()
        session.lastMasterHeadLsn() == initialHead

        and: 'all data including bucket key, WAL key, and 600 KB big string matches on slave'
        readCvFromSlot(slaveSlot, bucketKey)?.getCompressedData() == 'bucket-val'.getBytes(StandardCharsets.UTF_8)
        readCvFromSlot(slaveSlot, walKey)?.getCompressedData() == 'wal-val'.getBytes(StandardCharsets.UTF_8)
        def slaveBigCv = readCvFromSlot(slaveSlot, bigKey)
        slaveBigCv != null
        slaveBigCv.isBigString()
        slaveSlot.getBigStringFiles().getBigStringBytes(
                slaveBigCv.getBigStringMetaUuid(),
                KeyHash.bucketIndex(slaveBigCv.getKeyHash()),
                slaveBigCv.getKeyHash()) == bigPayload

        cleanup:
        session.cleanUp()
        masterRegistry.cleanUp()
        masterBinlog.cleanUp()
        masterSlot.cleanUp()
        slaveSlot.cleanUp()
        if (dictMap.getFos() != null) {
            dictMap.clearAll()
            dictMap.cleanUp()
        }
    }

    def 'test incremental resume after disconnect and exponential backoff capped at 5s'() {
        given:
        def masterSlot = createIsolatedSlot('inc_master')
        def slaveSlot = createIsolatedSlot('inc_slave')
        def masterBinlog = createBinlog('inc_master_binlog', 1024 * 1024L, 4, 8001L)
        def masterRegistry = new DownstreamRegistry(
                masterSlot, masterBinlog, SLOT_NUMBER,
                { true } as BooleanSupplier, { 1000L } as LongSupplier, BigStringStaging.DEFAULT_CHUNK_SIZE)

        // Seed initial key so we verify slave is NOT flushed on incremental resume
        def k1Put = makeWalPut('k:before_disconnect', 10L, 'v1')
        def k1Cv = makeStringCv('k:before_disconnect', 10L, 'v1'.getBytes(StandardCharsets.UTF_8))
        masterSlot.put('k:before_disconnect', KeyHash.bucketIndex(k1Cv.getKeyHash()), k1Cv)
        long lsn1 = masterBinlog.append(k1Put.toRecord())

        def checkpoint = new InMemoryCheckpointStore()
        def transport = new InMemoryTransport()
        def slaveTimers = new FakeTimerScheduler()
        def masterTimers = new FakeTimerScheduler()

        def session = new UpstreamSession(
                slaveSlot, SLOT_NUMBER, '127.0.0.1', 7379, '127.0.0.1:7380',
                transport, checkpoint, slaveTimers,
                100L, DictMap.getInstance(), null, null,
                1024 * 1024, 1024 * 1024, 1000, 4000L, 64 * 1024L, null)
        def link = new InMemoryLink(session, transport, masterRegistry, masterTimers)

        // Reach STREAMING + caughtUp
        session.start()
        link.pumpAll()
        masterTimers.lastActive().fire()
        link.pumpAll()
        assert session.state() == UpstreamSession.State.STREAMING
        assert session.isCaughtUp()
        assert slaveSlot.isCanRead()
        assert session.appliedLsn() == lsn1
        assert readCvFromSlot(slaveSlot, 'k:before_disconnect')?.getCompressedData() == 'v1'.getBytes(StandardCharsets.UTF_8)

        // Create a leftover .tmp file to verify disconnect purges .tmp files
        def tmpBucketDir = new File(slaveSlot.getBigStringDir(), '0')
        tmpBucketDir.mkdirs()
        def tmpFile = new File(tmpBucketDir, "999_123${BigStringStaging.TMP_SUFFIX}")
        tmpFile.bytes = [9, 8, 7] as byte[]
        assert tmpFile.exists()

        when: 'transport disconnects and next 6 reconnect attempts fail'
        transport.failConnectRemaining = 6
        def backoffs = []
        transport.simulateDisconnect(new IOException("Connection reset"))
        backoffs.add(session.currentBackoffMs())

        then: 'canRead drops immediately, caughtUp is false, and .tmp is purged'
        !session.isCaughtUp()
        !slaveSlot.isCanRead()
        !tmpFile.exists()

        when: 'firing each scheduled reconnect timer through 6 failures'
        for (int i = 0; i < 6; i++) {
            def reconnectTimer = slaveTimers.lastActive()
            assert reconnectTimer.delayMs == session.currentBackoffMs()
            reconnectTimer.fire()
            backoffs.add(session.currentBackoffMs())
        }

        then: 'exact exponential backoff sequence capped at 5000ms'
        backoffs == [200L, 400L, 800L, 1600L, 3200L, 5000L, 5000L]
        !slaveSlot.isCanRead()

        when: 'writing new records on master while disconnected, then letting reconnect succeed'
        def k2Put = makeWalPut('k:after_disconnect', 20L, 'v2')
        long lsn2 = masterBinlog.append(k2Put.toRecord())
        int clearCountBeforeResume = checkpoint.clearCount

        def finalTimer = slaveTimers.lastActive()
        assert finalTimer.delayMs == 5000L
        finalTimer.fire()

        // Inspect HELLO carries savedReplId and savedAppliedLsn
        def helloFrame = transport.outbound.peek()
        assert helloFrame.type == ReplMessageType.HELLO
        def hello = HelloPayload.decode(helloFrame.payloadBytes)

        // Pump HELLO -> HI(INCREMENTAL) -> FETCH -> FETCH_BATCH
        link.pumpAll()

        then: 'resumes directly to STREAMING without flushing slave slot, applies new record, resets backoff, restores canRead'
        hello.savedReplId() == 8001L
        hello.savedLsn() == lsn1
        checkpoint.clearCount == clearCountBeforeResume
        session.state() == UpstreamSession.State.STREAMING
        session.currentBackoffMs() == 0L
        session.appliedLsn() == lsn2
        session.isCaughtUp()
        slaveSlot.isCanRead()
        readCvFromSlot(slaveSlot, 'k:before_disconnect')?.getCompressedData() == 'v1'.getBytes(StandardCharsets.UTF_8)
        readCvFromSlot(slaveSlot, 'k:after_disconnect')?.getCompressedData() == 'v2'.getBytes(StandardCharsets.UTF_8)

        cleanup:
        session.cleanUp()
        masterRegistry.cleanUp()
        masterBinlog.cleanUp()
        masterSlot.cleanUp()
        slaveSlot.cleanUp()
    }

    def 'test ERROR LSN_EXPIRED and ERROR REPLID_MISMATCH clear checkpoint and rebuild via snapshot'() {
        given:
        def masterSlot = createIsolatedSlot('err_resync_master')
        def slaveSlot = createIsolatedSlot('err_resync_slave')
        def masterBinlog = createBinlog('err_resync_binlog', 120L, 1, 9100L)
        def masterRegistry = new DownstreamRegistry(
                masterSlot, masterBinlog, SLOT_NUMBER,
                { true } as BooleanSupplier, { 1000L } as LongSupplier, BigStringStaging.DEFAULT_CHUNK_SIZE)

        def k1Cv = makeStringCv('k:fresh', 11L, 'fresh-val'.getBytes(StandardCharsets.UTF_8))
        masterSlot.put('k:fresh', KeyHash.bucketIndex(k1Cv.getKeyHash()), k1Cv)

        def checkpoint = new InMemoryCheckpointStore()
        def transport = new InMemoryTransport()
        def slaveTimers = new FakeTimerScheduler()
        def masterTimers = new FakeTimerScheduler()

        def session = new UpstreamSession(
                slaveSlot, SLOT_NUMBER, '127.0.0.1', 7379, '127.0.0.1:7380',
                transport, checkpoint, slaveTimers,
                201L, DictMap.getInstance(), null, null,
                1024 * 1024, 1024 * 1024, 1000, 4000L, 64 * 1024L, null)
        def link = new InMemoryLink(session, transport, masterRegistry, masterTimers)

        // Sync initially
        session.start()
        link.pumpAll()
        masterTimers.lastActive().fire()
        // Deliver empty FETCH_BATCH -> slave becomes caught up and enqueues next FETCH (not yet sent to master!)
        assert link.pumpOne()
        assert session.state() == UpstreamSession.State.STREAMING
        assert slaveSlot.isCanRead()
        assert transport.outbound.peek().type == ReplMessageType.FETCH

        // Plant a stale key on slave to confirm snapshot flush wipes it
        def staleCv = makeStringCv('k:stale', 999L, 'stale'.getBytes(StandardCharsets.UTF_8))
        slaveSlot.put('k:stale', KeyHash.bucketIndex(staleCv.getKeyHash()), staleCv, true)

        when: 'master binlog rotates past slave appliedLsn so queued FETCH receives real ERROR(LSN_EXPIRED)'
        for (int i = 0; i < 6; i++) {
            masterBinlog.append(makeWalPut("pad:$i", 50L + i, 'x' * 60).toRecord())
        }
        assert masterBinlog.earliestLsn() > session.appliedLsn()

        // Pump FETCH -> master replies ERROR(LSN_EXPIRED) -> slave handles ERROR(LSN_EXPIRED)
        assert link.pumpOne()
        assert link.serverToClient.peek().type == ReplMessageType.ERROR
        assert link.pumpOne()

        then: 'checkpoint cleared and re-handshakes on existing connection'
        session.state() == UpstreamSession.State.HANDSHAKING
        !slaveSlot.isCanRead()
        !session.isCaughtUp()
        checkpoint.replId == 0L
        checkpoint.appliedLsn == 0L

        when: 'pumping full resync to completion'
        link.pumpAll()
        masterTimers.lastActive().fire()
        link.pumpAll()

        then: 'slot rebuilt cleanly and canRead restored'
        session.state() == UpstreamSession.State.STREAMING
        session.isCaughtUp()
        slaveSlot.isCanRead()
        readCvFromSlot(slaveSlot, 'k:stale') == null
        readCvFromSlot(slaveSlot, 'k:fresh')?.getCompressedData() == 'fresh-val'.getBytes(StandardCharsets.UTF_8)

        when: 'master rebases binlog and parked waiter receives real ERROR(REPLID_MISMATCH)'
        masterBinlog.rebase(9200L)
        def k2Cv = makeStringCv('k:post_rebase', 22L, 'rebased'.getBytes(StandardCharsets.UTF_8))
        masterSlot.put('k:post_rebase', KeyHash.bucketIndex(k2Cv.getKeyHash()), k2Cv)
        // Rebase cancels parked waiter on masterRegistry -> enqueues ERROR(REPLID_MISMATCH) into serverToClient
        assert link.serverToClient.peek().type == ReplMessageType.ERROR
        link.pumpAll()
        masterTimers.lastActive().fire()
        link.pumpAll()

        then: 'session rebuilt cleanly with new replId 9200 and restored canRead'
        session.state() == UpstreamSession.State.STREAMING
        session.replId() == 9200L
        session.isCaughtUp()
        slaveSlot.isCanRead()
        readCvFromSlot(slaveSlot, 'k:post_rebase')?.getCompressedData() == 'rebased'.getBytes(StandardCharsets.UTF_8)

        cleanup:
        session.cleanUp()
        masterRegistry.cleanUp()
        masterBinlog.cleanUp()
        masterSlot.cleanUp()
        slaveSlot.cleanUp()
    }

    def 'test fatal ERROR INCOMPATIBLE NOT_SERVING and serve slot false close immediately without reconnect'() {
        given:
        def slaveSlot = createIsolatedSlot('fatal_slave')
        def checkpoint = new InMemoryCheckpointStore()
        def transport = new InMemoryTransport()
        def timers = new FakeTimerScheduler()
        def closedCount = new AtomicInteger(0)

        when: 'receiving ERROR(INCOMPATIBLE)'
        def s1 = new UpstreamSession(
                slaveSlot, SLOT_NUMBER, '127.0.0.1', 7379, '127.0.0.1:7380',
                transport, checkpoint, timers,
                301L, DictMap.getInstance(), null, { closedCount.incrementAndGet() },
                1024 * 1024, 1024 * 1024, 1000, 4000L, 64 * 1024L, null)
        s1.start()
        s1.onMessage(301L, ReplMessageType.ERROR,
                new ErrorPayload(ReplErrorCode.INCOMPATIBLE, 'slotNumber mismatch').encode())

        then:
        s1.state() == UpstreamSession.State.CLOSED
        !s1.isCaughtUp()
        !slaveSlot.isCanRead()
        timers.activeTimers().isEmpty()
        closedCount.get() == 1
        !transport.isConnected()

        when: 'receiving ERROR(NOT_SERVING) while streaming - the master session is gone'
        def transport2 = new InMemoryTransport()
        def timers2 = new FakeTimerScheduler()
        def s2 = new UpstreamSession(
                slaveSlot, SLOT_NUMBER, '127.0.0.1', 7379, '127.0.0.1:7380',
                transport2, checkpoint, timers2,
                302L, DictMap.getInstance(), null, null,
                1024 * 1024, 1024 * 1024, 1000, 4000L, 64 * 1024L, null)
        s2.start()
        s2.onMessage(302L, ReplMessageType.HI,
                new HiPayload(HiMode.INCREMENTAL, 555L, 10L, 10L, false, true).encode())
        assert s2.state() == UpstreamSession.State.STREAMING
        s2.onMessage(302L, ReplMessageType.ERROR,
                new ErrorPayload(ReplErrorCode.NOT_SERVING, 'not serving').encode())

        then:
        s2.state() == UpstreamSession.State.CLOSED
        !slaveSlot.isCanRead()
        timers2.activeTimers().isEmpty()

        when: 'receiving HI with serveSlot == false'
        def transport3 = new InMemoryTransport()
        def timers3 = new FakeTimerScheduler()
        def s3 = new UpstreamSession(
                slaveSlot, SLOT_NUMBER, '127.0.0.1', 7379, '127.0.0.1:7380',
                transport3, checkpoint, timers3,
                303L, DictMap.getInstance(), null, null,
                1024 * 1024, 1024 * 1024, 1000, 4000L, 64 * 1024L, null)
        s3.start()
        s3.onMessage(303L, ReplMessageType.HI,
                new HiPayload(HiMode.INCREMENTAL, 555L, 0L, 0L, false, false).encode())

        then:
        s3.state() == UpstreamSession.State.CLOSED
        !slaveSlot.isCanRead()
        timers3.activeTimers().isEmpty()

        when: 'receiving FETCH_BATCH with serveSlot == false while STREAMING'
        def transport4 = new InMemoryTransport()
        def timers4 = new FakeTimerScheduler()
        def cp4 = new InMemoryCheckpointStore()
        def s4 = new UpstreamSession(
                slaveSlot, SLOT_NUMBER, '127.0.0.1', 7379, '127.0.0.1:7380',
                transport4, cp4, timers4,
                304L, DictMap.getInstance(), null, null,
                1024 * 1024, 1024 * 1024, 1000, 4000L, 64 * 1024L, null)
        s4.start()
        s4.onMessage(304L, ReplMessageType.HI,
                new HiPayload(HiMode.INCREMENTAL, 555L, 10L, 10L, false, true).encode())
        assert s4.state() == UpstreamSession.State.STREAMING
        s4.onMessage(304L, ReplMessageType.FETCH_BATCH,
                new FetchBatchPayload(555L, 10L, 10L, false, false, new byte[0]).encode())

        then:
        s4.state() == UpstreamSession.State.CLOSED
        !s4.isCaughtUp()
        !slaveSlot.isCanRead()
        timers4.activeTimers().isEmpty()

        cleanup:
        slaveSlot.cleanUp()
    }

    def 'test ERROR RETRYABLE re handshakes instead of closing the session'() {
        given:
        def slaveSlot = createIsolatedSlot('retryable_slave')
        def checkpoint = new InMemoryCheckpointStore()
        def transport = new InMemoryTransport()
        def timers = new FakeTimerScheduler()

        when: 'the master says the slot is not served yet while the slave is handshaking'
        def s = new UpstreamSession(
                slaveSlot, SLOT_NUMBER, '127.0.0.1', 7379, '127.0.0.1:7380',
                transport, checkpoint, timers,
                401L, DictMap.getInstance(), null, null,
                1024 * 1024, 1024 * 1024, 1000, 4000L, 64 * 1024L, null)
        s.start()
        s.onMessage(401L, ReplMessageType.ERROR,
                new ErrorPayload(ReplErrorCode.RETRYABLE, 'Slot 0 is not serving yet').encode())

        then: 'the session survives and schedules a reconnect, so the handshake is retried'
        s.state() == UpstreamSession.State.HANDSHAKING
        timers.activeTimers().size() == 1
        !transport.isConnected()
        !slaveSlot.isCanRead()

        when: 'the master does not know the session while the slave is streaming (a registration race)'
        def transport2 = new InMemoryTransport()
        def timers2 = new FakeTimerScheduler()
        def cp2 = new InMemoryCheckpointStore()
        def s2 = new UpstreamSession(
                slaveSlot, SLOT_NUMBER, '127.0.0.1', 7379, '127.0.0.1:7380',
                transport2, cp2, timers2,
                402L, DictMap.getInstance(), null, null,
                1024 * 1024, 1024 * 1024, 1000, 4000L, 64 * 1024L, null)
        s2.start()
        s2.onMessage(402L, ReplMessageType.HI,
                new HiPayload(HiMode.INCREMENTAL, 555L, 10L, 10L, false, true).encode())
        assert s2.state() == UpstreamSession.State.STREAMING
        s2.onMessage(402L, ReplMessageType.ERROR,
                new ErrorPayload(ReplErrorCode.RETRYABLE, 'Unknown session: 402').encode())

        then: 'the slave re-handshakes instead of losing the slot for good'
        s2.state() == UpstreamSession.State.STREAMING
        timers2.activeTimers().size() == 1
        !transport2.isConnected()

        cleanup:
        slaveSlot.cleanUp()
    }

    def 'test ERROR NOT_SERVING during the handshake closes the session'() {
        given:
        def slaveSlot = createIsolatedSlot('not_serving_handshake')
        def checkpoint = new InMemoryCheckpointStore()
        def transport = new InMemoryTransport()
        def timers = new FakeTimerScheduler()

        when: 'the master refuses the hello because it will never serve the slot'
        def s = new UpstreamSession(
                slaveSlot, SLOT_NUMBER, '127.0.0.1', 7379, '127.0.0.1:7380',
                transport, checkpoint, timers,
                403L, DictMap.getInstance(), null, null,
                1024 * 1024, 1024 * 1024, 1000, 4000L, 64 * 1024L, null)
        s.start()
        s.onMessage(403L, ReplMessageType.ERROR,
                new ErrorPayload(ReplErrorCode.NOT_SERVING, 'Slot 0 is not serving').encode())

        then: 'the session closes for good, so the slave does not churn against a master that will not serve it'
        s.state() == UpstreamSession.State.CLOSED
        timers.activeTimers().isEmpty()
        !slaveSlot.isCanRead()

        cleanup:
        slaveSlot.cleanUp()
    }

    def 'test a cancelled parked FETCH is RETRYABLE idle eviction an aborted failover and a slot release re handshake a completed demotion ends in NOT_SERVING'() {
        given: 'a real master slot (the production registry wiring) and one caught-up replica long-polling on it'
        LocalPersistTest.prepareLocalPersist((byte) 1, (short) 2)
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId((short) 0, Thread.currentThread().threadId())
        def masterSlot = localPersist.oneSlot((short) 0)
        masterSlot.setSlotWorkerEventloop(Eventloop.builder().withCurrentThread().build())
        def registry = masterSlot.downstreamRegistry
        def masterTimers = new FakeTimerScheduler()
        def closedCount = new AtomicInteger(0)
        def slaveSlot = createIsolatedSlot('cancelled_fetch_slave')
        def transport = new InMemoryTransport()
        def timers = new FakeTimerScheduler()
        def replica = new UpstreamSession(
                slaveSlot, (short) 2, '127.0.0.1', 7379, '127.0.0.1:7380',
                transport, new InMemoryCheckpointStore(), timers,
                501L, DictMap.getInstance(), null, { closedCount.incrementAndGet() },
                1024 * 1024, 1024 * 1024, 1000, 4000L, 64 * 1024L, null)
        def link = new InMemoryLink(replica, transport, registry, masterTimers)
        replica.start()
        link.pumpAll()
        assert replica.state() == UpstreamSession.State.STREAMING
        assert registry.pendingFetchCount() == 1

        when: '1. the replica stalls past the 30 s idle timeout (OneSlot doTask -> evictStaleSessions) with its FETCH parked and its TCP connection open'
        Thread.sleep(5)
        int evicted = registry.evictStaleSessions(0)

        then: 'the parked FETCH is answered with the retryable code, not the fatal one: the slot is still served'
        evicted == 1
        registry.sessionCount() == 0
        link.serverToClient.peek().type == ReplMessageType.ERROR
        def evictErr = ErrorPayload.decode(link.serverToClient.peek().payloadBytes)
        evictErr.code() == ReplErrorCode.RETRYABLE
        evictErr.message() == 'Fetch cancelled'
        masterSlot.isServingSlotForDownstream()

        when: 'the stalled replica resumes and reads the reply'
        link.pumpAll()

        then: 'it is not closed for good: one reconnect is scheduled and the close callback did not fire'
        replica.state() == UpstreamSession.State.STREAMING
        timers.activeTimers().size() == 1
        closedCount.get() == 0
        !slaveSlot.isCanRead()

        when: 'the reconnect fires and the link is pumped'
        timers.activeTimers().last().fire()
        link.pumpAll()

        then: 'the replica re-handshakes incrementally and long-polls again'
        replica.state() == UpstreamSession.State.STREAMING
        registry.pendingFetchCount() == 1
        replica.replId() == masterSlot.seqBinlog.replId()

        when: 'a write lands on the master'
        masterSlot.seqBinlog.append(makeWalPut('k:after_eviction', 1L, 'v1').toRecord())
        link.pumpAll()

        then: 'it wakes the parked FETCH and is applied - the link resumed, no resync'
        readCvFromSlot(slaveSlot, 'k:after_eviction')?.getCompressedData() == 'v1'.getBytes(StandardCharsets.UTF_8)
        replica.isCaughtUp()
        slaveSlot.isCanRead()

        when: '2. FAILOVER demotes this caught-up slot (fence, binlog off, closeAll - FGroup.failover) and then aborts on another slot (fence lifted, binlog back on)'
        masterSlot.setReadonly(true)
        masterSlot.dynConfig.setBinlogOn(false)
        registry.closeAll()
        def failoverErr = ErrorPayload.decode(link.serverToClient.peek().payloadBytes)
        masterSlot.setReadonly(false)
        masterSlot.dynConfig.setBinlogOn(true)

        then: 'the parked FETCH got the retryable code while the slot keeps being served'
        link.serverToClient.peek().type == ReplMessageType.ERROR
        failoverErr.code() == ReplErrorCode.RETRYABLE
        failoverErr.message() == 'Fetch cancelled'
        masterSlot.isServingSlotForDownstream()

        when: 'the reply reaches the replica, then the reconnect fires'
        link.pumpAll()
        timers.activeTimers().last().fire()
        link.pumpAll()

        then: 'it re-handshakes and is served again - not CLOSED with the slot orphaned'
        replica.state() == UpstreamSession.State.STREAMING
        closedCount.get() == 0
        registry.pendingFetchCount() == 1

        when: '4. the slot is released (LocalPersist.releaseOneSlot -> closeReplicationForRelease) while the replica is parked'
        masterSlot.closeReplicationForRelease()
        def releaseErr = ErrorPayload.decode(link.serverToClient.peek().payloadBytes)

        then: 'retryable as well: the terminal answer is the next HELLO\'s to give, not a cancelled fetch\'s'
        link.serverToClient.peek().type == ReplMessageType.ERROR
        releaseErr.code() == ReplErrorCode.RETRYABLE
        releaseErr.message() == 'Fetch cancelled'
        registry.sessionCount() == 0

        when: 'the replica reads it and the reconnect fires'
        link.pumpAll()
        timers.activeTimers().last().fire()

        then: 'it re-handshakes (the released slot\'s router answers the HELLO; here the cluster is disabled, so the registry object still serves)'
        replica.state() == UpstreamSession.State.HANDSHAKING
        closedCount.get() == 0
        link.pumpAll()
        replica.state() == UpstreamSession.State.STREAMING
        registry.pendingFetchCount() == 1

        when: '3. REPLICAOF demotes the node: prepareForSlaveRole fences the slot and closes its replicas, commitAsSlaveRole attaches the new upstream'
        masterSlot.prepareForSlaveRole()
        def demoteErr = ErrorPayload.decode(link.serverToClient.peek().payloadBytes)
        masterSlot.commitAsSlaveRole('127.0.0.1', freeClosedPort())
        link.pumpAll()
        timers.activeTimers().last().fire()
        link.pumpOne()

        then: 'the parked FETCH was retryable; the replica re-handshakes and the demoted node - still catching up with its own new master - asks it to wait, not to go away'
        demoteErr.code() == ReplErrorCode.RETRYABLE
        demoteErr.message() == 'Fetch cancelled'
        !masterSlot.isServingSlotForDownstream()
        link.serverToClient.peek().type == ReplMessageType.ERROR
        def waitErr = ErrorPayload.decode(link.serverToClient.peek().payloadBytes)
        waitErr.code() == ReplErrorCode.RETRYABLE
        waitErr.message() == 'Slot 0 is not serving yet'

        when: 'the reply reaches the replica'
        link.pumpAll()

        then: 'it waits for the demoted node - still handshaking, not closed'
        replica.state() == UpstreamSession.State.HANDSHAKING
        closedCount.get() == 0
        timers.activeTimers().size() == 1

        when: 'the demoted node catches up with its new master (a caught-up upstream is attached) and the replica retries its HELLO'
        masterSlot.getUpstreamSession().close()
        def upstreamSlot = createIsolatedSlot('demoted_upstream_fixture')
        def upstreamTimers = new FakeTimerScheduler()
        def caughtUpUpstream = new UpstreamSession(
                upstreamSlot, (short) 2, '127.0.0.1', 7379, '127.0.0.1:7381',
                new InMemoryTransport(), new InMemoryCheckpointStore(), upstreamTimers,
                502L, DictMap.getInstance(), null, null,
                1024 * 1024, 1024 * 1024, 1000, 4000L, 64 * 1024L, null)
        caughtUpUpstream.start()
        caughtUpUpstream.onMessage(502L, ReplMessageType.HI,
                new HiPayload(HiMode.INCREMENTAL, 77L, 10L, 10L, false, true).encode())
        caughtUpUpstream.onMessage(502L, ReplMessageType.FETCH_BATCH,
                new FetchBatchPayload(77L, 10L, 10L, false, true, new byte[0]).encode())
        assert caughtUpUpstream.isCaughtUp()
        masterSlot.setUpstreamSession(caughtUpUpstream)
        timers.activeTimers().last().fire()
        link.pumpOne()

        then: 'the demoted node no longer serves the slot, so the HELLO gets the designed terminal answer'
        !masterSlot.isServingSlotForDownstream()
        link.serverToClient.peek().type == ReplMessageType.ERROR
        def terminalErr = ErrorPayload.decode(link.serverToClient.peek().payloadBytes)
        terminalErr.code() == ReplErrorCode.NOT_SERVING
        terminalErr.message() == 'Slot 0 is not serving'

        when: 'the terminal answer reaches the replica'
        link.pumpAll()

        then: 'it closes for good - no reconnect, the close callback fired once, reads are closed'
        replica.state() == UpstreamSession.State.CLOSED
        timers.activeTimers().isEmpty()
        closedCount.get() == 1
        !slaveSlot.isCanRead()

        cleanup:
        replica.cleanUp()
        caughtUpUpstream?.cleanUp()
        upstreamSlot?.cleanUp()
        slaveSlot.cleanUp()
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test prepare for slave role closes the upstream so late frames from the old master can neither reopen reads nor re enter a snapshot'() {
        given: 'a slot that is a caught-up, readable slave of A through a fixture-driven upstream session installed like attachUpstream installs one'
        def slaveSlot = createIsolatedSlot('prepare_closes_upstream')
        def transport = new InMemoryTransport()
        def timers = new FakeTimerScheduler()
        def closedCount = new AtomicInteger(0)
        def session = new UpstreamSession(
                slaveSlot, SLOT_NUMBER, '127.0.0.1', 7379, '127.0.0.1:7380',
                transport, new InMemoryCheckpointStore(), timers,
                555L, DictMap.getInstance(), null, { closedCount.incrementAndGet() },
                1024 * 1024, 1024 * 1024, 1000, 4000L, 64 * 1024L, null)
        slaveSlot.setUpstreamSession(session)
        session.start()
        session.onMessage(555L, ReplMessageType.HI,
                new HiPayload(HiMode.INCREMENTAL, 777L, 10L, 10L, false, true).encode())
        session.onMessage(555L, ReplMessageType.FETCH_BATCH,
                new FetchBatchPayload(777L, 10L, 10L, false, true, new byte[0]).encode())
        def kept = makeStringCv('k:kept', 1L, 'kept'.getBytes(StandardCharsets.UTF_8))
        slaveSlot.put('k:kept', KeyHash.bucketIndex(kept.getKeyHash()), kept)

        expect: 'STREAMING, caught up, readable'
        session.state() == UpstreamSession.State.STREAMING
        session.isCaughtUp()
        slaveSlot.isAsSlave()
        slaveSlot.isCanRead()
        readCvFromSlot(slaveSlot, 'k:kept') != null

        when: 'REPLICAOF B prepares the slot for the slave role'
        slaveSlot.prepareForSlaveRole()
        int outboundAfterPrepare = transport.outbound.size()

        then: 'the upstream to A is closed and cleared, mirroring prepareForMasterRole, and reads are closed'
        !slaveSlot.isAsSlave()
        slaveSlot.upstreamSession == null
        session.state() == UpstreamSession.State.CLOSED
        closedCount.get() == 1
        slaveSlot.isReadonly()
        !slaveSlot.isCanRead()

        when: 'a late idle-heartbeat FETCH_BATCH from A arrives on the old session'
        session.onMessage(555L, ReplMessageType.FETCH_BATCH,
                new FetchBatchPayload(777L, 10L, 10L, false, true, new byte[0]).encode())

        then: 'it is ignored: reads stay closed on the slot being handed over, and the dead session sends nothing'
        !slaveSlot.isCanRead()
        session.state() == UpstreamSession.State.CLOSED
        transport.outbound.size() == outboundAfterPrepare

        when: 'the old master is also mid-handshake with a replacing session of this slot (HELLO in flight) when the prepare runs'
        def transport2 = new InMemoryTransport()
        def session2 = new UpstreamSession(
                slaveSlot, SLOT_NUMBER, '127.0.0.1', 7379, '127.0.0.1:7380',
                transport2, new InMemoryCheckpointStore(), new FakeTimerScheduler(),
                556L, DictMap.getInstance(), null, null,
                1024 * 1024, 1024 * 1024, 1000, 4000L, 64 * 1024L, null)
        slaveSlot.setUpstreamSession(session2)
        session2.start()
        assert session2.state() == UpstreamSession.State.HANDSHAKING && session2.isInFlightRequest()
        slaveSlot.prepareForSlaveRole()
        session2.onMessage(556L, ReplMessageType.HI,
                new HiPayload(HiMode.FULL_SNAPSHOT, 777L, 10L, 10L, false, true).encode())

        then: 'that session was closed by the prepare too, so the late HI cannot re-enter SNAPSHOT and flush the slot mid-transition'
        session2.state() == UpstreamSession.State.CLOSED
        !slaveSlot.isAsSlave()
        readCvFromSlot(slaveSlot, 'k:kept') != null
        transport2.outbound.count { it.type == ReplMessageType.SNAPSHOT_NEXT } == 0

        cleanup:
        session.cleanUp()
        session2.cleanUp()
        slaveSlot.cleanUp()
    }

    def 'test big string ioexception and incomplete chunk during FETCH_BATCH abort cleanly without advancing LSN'() {
        given:
        def slaveSlot = createIsolatedSlot('big_err_slave')
        def failingStaging = new FailingBigStringStaging(slaveSlot.getBigStringFiles())
        def checkpoint = new InMemoryCheckpointStore()
        def transport = new InMemoryTransport()
        def timers = new FakeTimerScheduler()

        def session = new UpstreamSession(
                slaveSlot, SLOT_NUMBER, '127.0.0.1', 7379, '127.0.0.1:7380',
                transport, checkpoint, timers,
                401L, DictMap.getInstance(), null, null,
                1024 * 1024, 1024 * 1024, 1000, 4000L, 64 * 1024L, failingStaging)

        // Move to STREAMING and caught up at LSN 50
        session.start()
        session.onMessage(401L, ReplMessageType.HI,
                new HiPayload(HiMode.INCREMENTAL, 777L, 50L, 50L, false, true).encode())
        session.onMessage(401L, ReplMessageType.FETCH_BATCH,
                new FetchBatchPayload(777L, 50L, 50L, false, true, new byte[0]).encode())
        assert session.isCaughtUp()
        assert slaveSlot.isCanRead()
        assert session.appliedLsn() == 50L

        when: 'FETCH_BATCH hits IOException during big string chunk staging'
        failingStaging.setFailOnAccept(true)
        def chunkBytes = BinlogPayloadCodec.encodeWireItems([
                new WireBigChunkItem(8801L, 0, 12345L, 1024, 0, patternBytes(512))
        ] as List<WireItem>)
        session.onMessage(401L, ReplMessageType.FETCH_BATCH,
                new FetchBatchPayload(777L, 120L, 120L, false, true, chunkBytes).encode())

        then: 'appliedLsn and checkpoint unchanged, .tmp purged, canRead false, reconnect scheduled with 200ms backoff'
        session.appliedLsn() == 50L
        checkpoint.appliedLsn == 50L
        checkpoint.replId == 777L
        !session.isCaughtUp()
        !slaveSlot.isCanRead()
        !transport.isConnected()
        !new File(slaveSlot.getBigStringDir(), "0/8801_12345${BigStringStaging.TMP_SUFFIX}").exists()
        session.currentBackoffMs() == UpstreamSession.INITIAL_BACKOFF_MS
        timers.lastActive().delayMs == UpstreamSession.INITIAL_BACKOFF_MS

        when: 'reconnecting and receiving FETCH_BATCH with incomplete big-string chunk at batch end'
        failingStaging.setFailOnAccept(false)
        timers.lastActive().fire()
        session.onMessage(401L, ReplMessageType.HI,
                new HiPayload(HiMode.INCREMENTAL, 777L, 50L, 120L, false, true).encode())
        assert session.state() == UpstreamSession.State.STREAMING

        // Only first 512 bytes of a 1024-byte big string -> incomplete transfer at end of batch!
        def incompleteBatch = BinlogPayloadCodec.encodeWireItems([
                new WireBigChunkItem(8802L, 0, 54321L, 1024, 0, patternBytes(512))
        ] as List<WireItem>)
        session.onMessage(401L, ReplMessageType.FETCH_BATCH,
                new FetchBatchPayload(777L, 120L, 120L, false, true, incompleteBatch).encode())

        then: 'aborted cleanly, .tmp purged, appliedLsn stays 50, backoff scheduled'
        session.appliedLsn() == 50L
        checkpoint.appliedLsn == 50L
        !session.isCaughtUp()
        !slaveSlot.isCanRead()
        !failingStaging.hasInFlight()
        !new File(slaveSlot.getBigStringDir(), "0/8802_54321${BigStringStaging.TMP_SUFFIX}").exists()
        session.currentBackoffMs() == UpstreamSession.INITIAL_BACKOFF_MS
        timers.lastActive().delayMs == UpstreamSession.INITIAL_BACKOFF_MS

        cleanup:
        session.cleanUp()
        slaveSlot.cleanUp()
    }

    def 'test request timeout closes transport and triggers reconnect with backoff'() {
        given:
        def slaveSlot = createIsolatedSlot('timeout_slave')
        def checkpoint = new InMemoryCheckpointStore()
        def transport = new InMemoryTransport()
        def timers = new FakeTimerScheduler()

        def session = new UpstreamSession(
                slaveSlot, SLOT_NUMBER, '127.0.0.1', 7379, '127.0.0.1:7380',
                transport, checkpoint, timers,
                501L, DictMap.getInstance(), null, null,
                1024 * 1024, 1024 * 1024, 1000, 4000L, 64 * 1024L, null)

        session.start()
        session.onMessage(501L, ReplMessageType.HI,
                new HiPayload(HiMode.INCREMENTAL, 888L, 0L, 0L, false, true).encode())
        session.onMessage(501L, ReplMessageType.FETCH_BATCH,
                new FetchBatchPayload(888L, 0L, 0L, false, true, new byte[0]).encode())
        assert session.state() == UpstreamSession.State.STREAMING
        assert slaveSlot.isCanRead()

        when: 'the FETCH request timeout timer (1000 + 4000 = 5000ms) fires'
        def reqTimer = timers.lastActive()
        assert reqTimer.delayMs == 5000L
        reqTimer.fire()

        then: 'transport closed, canRead false, reconnect scheduled with 200ms backoff'
        !transport.isConnected()
        !session.isCaughtUp()
        !slaveSlot.isCanRead()
        session.currentBackoffMs() == 200L
        timers.lastActive().delayMs == 200L

        cleanup:
        session.cleanUp()
        slaveSlot.cleanUp()
    }

    def 'test dual role migration relay source to target to downstream 3 slot chain'() {
        given:
        def sourceSlot = createIsolatedSlot('relay_source')
        def targetSlot = createIsolatedSlot('relay_target')
        def downstreamSlot = createIsolatedSlot('relay_downstream')

        def sourceBinlog = createBinlog('relay_source_binlog', 1024 * 1024L, 4, 1111L)
        def targetBinlog = createBinlog('relay_target_binlog', 1024 * 1024L, 4, 2222L)

        def sourceRegistry = new DownstreamRegistry(
                sourceSlot, sourceBinlog, SLOT_NUMBER,
                { true } as BooleanSupplier, { 1000L } as LongSupplier, BigStringStaging.DEFAULT_CHUNK_SIZE)
        def targetRegistry = new DownstreamRegistry(
                targetSlot, targetBinlog, SLOT_NUMBER,
                { true } as BooleanSupplier, { 1000L } as LongSupplier, BigStringStaging.DEFAULT_CHUNK_SIZE)

        def targetCheckpoint = new InMemoryCheckpointStore()
        def targetTransport = new InMemoryTransport()
        def targetSlaveTimers = new FakeTimerScheduler()
        def sourceMasterTimers = new FakeTimerScheduler()

        def targetUpstream = new UpstreamSession(
                targetSlot, SLOT_NUMBER, '127.0.0.1', 7379, '127.0.0.1:7380',
                targetTransport, targetCheckpoint, targetSlaveTimers,
                601L, DictMap.getInstance(), targetBinlog, null,
                1024 * 1024, 1024 * 1024, 1000, 4000L, 64 * 1024L, null)

        def downstreamCheckpoint = new InMemoryCheckpointStore()
        def downstreamTransport = new InMemoryTransport()
        def downstreamTimers = new FakeTimerScheduler()
        def targetMasterTimers = new FakeTimerScheduler()

        def downstreamUpstream = new UpstreamSession(
                downstreamSlot, SLOT_NUMBER, '127.0.0.1', 7380, '127.0.0.1:7381',
                downstreamTransport, downstreamCheckpoint, downstreamTimers,
                602L, DictMap.getInstance(), null, null,
                1024 * 1024, 1024 * 1024, 1000, 4000L, 64 * 1024L, null)

        def link1 = new InMemoryLink(targetUpstream, targetTransport, sourceRegistry, sourceMasterTimers)
        def link2 = new InMemoryLink(downstreamUpstream, downstreamTransport, targetRegistry, targetMasterTimers)

        // Start both links and settle into caught-up STREAMING with parked FetchWaiters
        targetUpstream.start()
        downstreamUpstream.start()
        for (int round = 0; round < 3; round++) {
            pumpChain([link1, link2])
            if (targetUpstream.isCaughtUp() && downstreamUpstream.isCaughtUp()) {
                break
            }
            if (!targetUpstream.isCaughtUp() && sourceMasterTimers.lastActive() != null) {
                sourceMasterTimers.lastActive().fire()
            }
            if (!downstreamUpstream.isCaughtUp() && targetMasterTimers.lastActive() != null) {
                targetMasterTimers.lastActive().fire()
            }
        }
        pumpChain([link1, link2])

        assert targetUpstream.state() == UpstreamSession.State.STREAMING
        assert downstreamUpstream.state() == UpstreamSession.State.STREAMING
        assert targetUpstream.isCaughtUp()
        assert downstreamUpstream.isCaughtUp()
        assert downstreamUpstream.replId() == targetBinlog.replId()
        assert sourceRegistry.pendingFetchCount() == 1
        assert targetRegistry.pendingFetchCount() == 1

        when: 'writing a pre-flush key, FLUSHDB, a post-flush key, and a 600KB big string on Source'
        // 1. Pre-flush key
        def preFlushPut = makeWalPut('k:pre_flush', 10L, 'before-flush')
        def preCv = makeStringCv('k:pre_flush', 10L, 'before-flush'.getBytes(StandardCharsets.UTF_8))
        sourceSlot.put('k:pre_flush', KeyHash.bucketIndex(preCv.getKeyHash()), preCv)
        sourceBinlog.append(preFlushPut.toRecord())
        pumpChain([link1, link2])
        assert readCvFromSlot(downstreamSlot, 'k:pre_flush')?.getCompressedData() == 'before-flush'.getBytes(StandardCharsets.UTF_8)
        assert targetRegistry.pendingFetchCount() == 1

        // 2. FLUSHDB
        sourceSlot.flush()
        sourceBinlog.onFlushDb()
        pumpChain([link1, link2])
        assert readCvFromSlot(targetSlot, 'k:pre_flush') == null
        assert readCvFromSlot(downstreamSlot, 'k:pre_flush') == null
        assert targetRegistry.pendingFetchCount() == 1

        // 3. Post-flush key + 600 KB big string (wakes parked FetchWaiter on Source, then relays through Target to Downstream!)
        def postKey = 'k:post_flush'
        def postPut = makeWalPut(postKey, 20L, 'after-flush')
        def postCv = makeStringCv(postKey, 20L, 'after-flush'.getBytes(StandardCharsets.UTF_8))
        sourceSlot.put(postKey, KeyHash.bucketIndex(postCv.getKeyHash()), postCv)
        sourceBinlog.append(postPut.toRecord())

        def bigKey = 'k:relay_big_600k'
        def bigPayload = patternBytes(600 * 1024, 53)
        def bigRef = writeBigStringOnSlot(sourceSlot, bigKey, 77001L, 30L, bigPayload)
        sourceBinlog.append(bigRef.toRecord())

        // Pump chain — zero timers fired! Wakes parked FetchWaiters directly!
        pumpChain([link1, link2])

        then: 'Target and Downstream both hold the post-flush key and exact 600KB big string, and pre-flush key is gone'
        readCvFromSlot(targetSlot, 'k:pre_flush') == null
        readCvFromSlot(downstreamSlot, 'k:pre_flush') == null

        readCvFromSlot(targetSlot, postKey)?.getCompressedData() == 'after-flush'.getBytes(StandardCharsets.UTF_8)
        readCvFromSlot(downstreamSlot, postKey)?.getCompressedData() == 'after-flush'.getBytes(StandardCharsets.UTF_8)

        def targetBigCv = readCvFromSlot(targetSlot, bigKey)
        targetBigCv != null && targetBigCv.isBigString()
        targetSlot.getBigStringFiles().getBigStringBytes(
                targetBigCv.getBigStringMetaUuid(),
                KeyHash.bucketIndex(targetBigCv.getKeyHash()),
                targetBigCv.getKeyHash()) == bigPayload

        def dsBigCv = readCvFromSlot(downstreamSlot, bigKey)
        dsBigCv != null && dsBigCv.isBigString()
        downstreamSlot.getBigStringFiles().getBigStringBytes(
                dsBigCv.getBigStringMetaUuid(),
                KeyHash.bucketIndex(dsBigCv.getKeyHash()),
                dsBigCv.getKeyHash()) == bigPayload

        targetUpstream.isCaughtUp()
        downstreamUpstream.isCaughtUp()
        targetSlot.isCanRead()
        downstreamSlot.isCanRead()

        cleanup:
        downstreamUpstream.cleanUp()
        targetUpstream.cleanUp()
        targetRegistry.cleanUp()
        sourceRegistry.cleanUp()
        targetBinlog.cleanUp()
        sourceBinlog.cleanUp()
        downstreamSlot.cleanUp()
        targetSlot.cleanUp()
        sourceSlot.cleanUp()
    }

    def 'test incremental record types WAL remove DICT DYN_CONFIG ACL_UPDATE UPDATE_SEQ and edge cases'() {
        given:
        def dictMap = DictMap.getInstance()
        resetDictMapToDir(dictMap, tempDir.resolve('misc-dict').toFile())
        AclUsers.getInstance().initForTest()

        def slaveSlot = createIsolatedSlot('misc_slave')
        def relayBinlog = createBinlog('misc_relay_binlog', 1024 * 1024L, 4, 3333L)
        def checkpoint = new InMemoryCheckpointStore()
        def transport = new InMemoryTransport()
        def timers = new FakeTimerScheduler()

        def session = new UpstreamSession(
                slaveSlot, SLOT_NUMBER, '127.0.0.1', 7379, '127.0.0.1:7380',
                transport, checkpoint, timers,
                701L, dictMap, relayBinlog, null,
                1024 * 1024, 1024 * 1024, 1000, 4000L, 100L, null)

        session.start()
        // Ignore mismatched sessionId frame
        session.onMessage(999L, ReplMessageType.ERROR,
                new ErrorPayload(ReplErrorCode.INCOMPATIBLE, 'wrong session').encode())
        assert session.state() == UpstreamSession.State.HANDSHAKING

        session.onMessage(701L, ReplMessageType.HI,
                new HiPayload(HiMode.INCREMENTAL, 4444L, 0L, 0L, true, true).encode())
        assert session.state() == UpstreamSession.State.STREAMING
        assert session.isMasterReadonly()

        when: 'applying WAL_PUT put, WAL_PUT remove, DICT, DYN_CONFIG, ACL_UPDATE, UPDATE_SEQ, and stale BIG_STRING_REF'
        def putRec = makeWalPut('k:del', 10L, 'temp-val').toRecord()
        def delRec = makeWalPut('k:del', 20L, '', true).toRecord()
        def dictRec = new DictPayload('inc:', 501, 'inc-dict-bytes'.getBytes(StandardCharsets.UTF_8)).toRecord()
        def selfDictRec = new DictPayload('self:', Dict.SELF_ZSTD_DICT_SEQ, 'ignored'.getBytes(StandardCharsets.UTF_8)).toRecord()
        def dynCfgRec = new DynConfigPayload('repl_connect_timeout_millis', '12345').toRecord()
        def aclRec = new AclUpdatePayload('acl setuser replv2user on >secretpass +@read ~*').toRecord()
        def updateSeqRec = new UpdateSeqPayload(998877L, 1700000000000L).toRecord()

        // Pre-seed newer key on slave so stale BIG_STRING_REF is rejected and its staged file cleaned up
        def liveKey = 'k:newer_than_big'
        def liveCv = makeStringCv(liveKey, 500L, 'newer-val'.getBytes(StandardCharsets.UTF_8))
        slaveSlot.put(liveKey, KeyHash.bucketIndex(liveCv.getKeyHash()), liveCv, true)

        def staleBigHash = KeyHash.hash(Wal.keyBytes(liveKey))
        def staleBigBucket = KeyHash.bucketIndex(staleBigHash)
        long staleBigUuid = 99001L
        def staleBigCv = new CompressedValue()
        staleBigCv.setSeq(100L)
        staleBigCv.setKeyHash(staleBigHash)
        staleBigCv.setExpireAt(CompressedValue.NO_EXPIRE)
        staleBigCv.setDictSeqOrSpType(CompressedValue.SP_TYPE_BIG_STRING)
        staleBigCv.setCompressedDataAsBigString(staleBigUuid, CompressedValue.NULL_DICT_SEQ)
        def staleBigRef = new BigStringRefPayload(staleBigUuid, 100L, staleBigBucket, staleBigHash,
                CompressedValue.NO_EXPIRE, CompressedValue.SP_TYPE_BIG_STRING, liveKey, staleBigCv.encode())

        def items = [
                WireRecordItem.fromRecord(putRec),
                WireRecordItem.fromRecord(delRec),
                WireRecordItem.fromRecord(dictRec),
                WireRecordItem.fromRecord(selfDictRec),
                WireRecordItem.fromRecord(dynCfgRec),
                WireRecordItem.fromRecord(aclRec),
                WireRecordItem.fromRecord(updateSeqRec),
                new WireBigChunkItem(staleBigUuid, staleBigBucket, staleBigHash, 16, 0, patternBytes(16)),
                WireRecordItem.fromRecord(staleBigRef.toRecord())
        ] as List<WireItem>

        // First send with lag > catchUpLagBytes (headLsn=500, nextLsn=100, lag=400 > 100) -> canRead stays false
        session.onMessage(701L, ReplMessageType.FETCH_BATCH,
                new FetchBatchPayload(4444L, 500L, 100L, false, true, BinlogPayloadCodec.encodeWireItems(items)).encode())

        then: 'all record types applied, stale big-string file deleted, lag > threshold keeps canRead false'
        readCvFromSlot(slaveSlot, 'k:del') == null
        dictMap.getDict('inc:')?.getSeq() == 501
        slaveSlot.getDynConfig().getLongValue('repl_connect_timeout_millis', 0L) == 12345L
        AclUsers.getInstance().get('replv2user') != null
        session.lastMasterSeq() == 998877L
        session.lastMasterTimeMillis() == 1700000000000L
        !session.isMasterReadonly()
        readCvFromSlot(slaveSlot, liveKey)?.getSeq() == 500L
        !new File(slaveSlot.getBigStringDir(), "${staleBigBucket}/${staleBigUuid}_${staleBigHash}").exists()
        !session.isCaughtUp()
        !slaveSlot.isCanRead()
        relayBinlog.headLsn() > 0L

        when: 'catching up on next FETCH_BATCH (lag <= 100), then receiving FETCH_BATCH with replId mismatch'
        session.onMessage(701L, ReplMessageType.FETCH_BATCH,
                new FetchBatchPayload(4444L, 500L, 450L, false, true, new byte[0]).encode())

        then:
        session.isCaughtUp()
        slaveSlot.isCanRead()

        when: 'FETCH_BATCH arrives with mismatched replId'
        session.onMessage(701L, ReplMessageType.FETCH_BATCH,
                new FetchBatchPayload(9999L, 500L, 450L, false, true, new byte[0]).encode())

        then: 'preserves checkpoint for PSYNC2 HELLO negotiation and re-handshakes'
        session.state() == UpstreamSession.State.HANDSHAKING
        checkpoint.replId == 4444L
        checkpoint.appliedLsn == 450L
        !slaveSlot.isCanRead()

        when: 'receiving ERROR(INTERNAL) triggers reconnect with backoff'
        session.onMessage(701L, ReplMessageType.ERROR,
                new ErrorPayload(ReplErrorCode.INTERNAL, 'transient failure').encode())

        then:
        session.currentBackoffMs() == 200L
        timers.lastActive().delayMs == 200L

        when: 'receiving BYE from master sends BYE_ACK and closes cleanly'
        timers.lastActive().fire()
        transport.sentHistory.clear()
        session.onMessage(701L, ReplMessageType.BYE, ByePayload.INSTANCE.encode())

        then:
        session.state() == UpstreamSession.State.CLOSED
        transport.sentHistory.any { it.type == ReplMessageType.BYE_ACK }
        !transport.sentHistory.any { it.type == ReplMessageType.BYE }
        !transport.isConnected()

        cleanup:
        session.cleanUp()
        relayBinlog.cleanUp()
        slaveSlot.cleanUp()
        AclUsers.getInstance().initForTest()
        if (dictMap.getFos() != null) {
            dictMap.clearAll()
            dictMap.cleanUp()
        }
    }

    def 'test BYE_ACK closes session and default constructor generates non zero session id'() {
        given:
        def slaveSlot = createIsolatedSlot('bye_ack_slave')
        def checkpoint = new InMemoryCheckpointStore()
        def transport = new InMemoryTransport()
        def timers = new FakeTimerScheduler()

        def session = new UpstreamSession(
                slaveSlot, SLOT_NUMBER, '127.0.0.1', 7379, '127.0.0.1:7380',
                transport, checkpoint, timers)

        expect:
        session.sessionId() != 0L
        session.state() == UpstreamSession.State.INIT

        when:
        session.start()
        transport.sentHistory.clear()
        session.onMessage(session.sessionId(), ReplMessageType.BYE_ACK, ByeAckPayload.INSTANCE.encode())

        then:
        session.state() == UpstreamSession.State.CLOSED
        !transport.isConnected()
        !transport.sentHistory.any { it.type == ReplMessageType.BYE }

        when: 'close is called again idempotently'
        session.close()

        then:
        session.state() == UpstreamSession.State.CLOSED

        cleanup:
        slaveSlot.cleanUp()
    }

    def 'test malformed payloads wrong state frames async connect timeout send failure and constructor validation'() {
        given:
        def slaveSlot = createIsolatedSlot('edge_slave')
        def checkpoint = new InMemoryCheckpointStore()
        def transport = new InMemoryTransport()
        def timers = new FakeTimerScheduler()

        when: 'testing constructor validation'
        new UpstreamSession(slaveSlot, (short) 0, '127.0.0.1', 7379, 'addr', transport, checkpoint, timers)
        then:
        thrown(IllegalArgumentException)

        when:
        new UpstreamSession(slaveSlot, SLOT_NUMBER, '   ', 7379, 'addr', transport, checkpoint, timers)
        then:
        thrown(IllegalArgumentException)

        when:
        new UpstreamSession(slaveSlot, SLOT_NUMBER, '127.0.0.1', 0, 'addr', transport, checkpoint, timers)
        then:
        thrown(IllegalArgumentException)

        when:
        new UpstreamSession(slaveSlot, SLOT_NUMBER, '127.0.0.1', 65536, 'addr', transport, checkpoint, timers)
        then:
        thrown(IllegalArgumentException)

        when:
        new UpstreamSession(slaveSlot, SLOT_NUMBER, '127.0.0.1', 7379, 'addr', transport, checkpoint, timers,
                1L, DictMap.getInstance(), null, null, 0, 1024, 1000, 4000L, 0L, null)
        then:
        thrown(IllegalArgumentException)

        when:
        new UpstreamSession(slaveSlot, SLOT_NUMBER, '127.0.0.1', 7379, 'addr', transport, checkpoint, timers,
                1L, DictMap.getInstance(), null, null, 1024, 0, 1000, 4000L, 0L, null)
        then:
        thrown(IllegalArgumentException)

        when:
        new UpstreamSession(slaveSlot, SLOT_NUMBER, '127.0.0.1', 7379, 'addr', transport, checkpoint, timers,
                1L, DictMap.getInstance(), null, null, 1024, 1024, -1, 4000L, 0L, null)
        then:
        thrown(IllegalArgumentException)

        when:
        new UpstreamSession(slaveSlot, SLOT_NUMBER, '127.0.0.1', 7379, 'addr', transport, checkpoint, timers,
                1L, DictMap.getInstance(), null, null, 1024, 1024, 1000, -1L, 0L, null)
        then:
        thrown(IllegalArgumentException)

        when:
        new UpstreamSession(slaveSlot, SLOT_NUMBER, '127.0.0.1', 7379, 'addr', transport, checkpoint, timers,
                1L, DictMap.getInstance(), null, null, 1024, 1024, 1000, 4000L, -1L, null)
        then:
        thrown(IllegalArgumentException)

        when: 'async connect never completes -> connect timeout triggers reconnect'
        transport.autoConnect = false
        def session = new UpstreamSession(
                slaveSlot, SLOT_NUMBER, '127.0.0.1', 7379, '127.0.0.1:7380',
                transport, checkpoint, timers,
                801L, DictMap.getInstance(), null, null,
                1024 * 1024, 1024 * 1024, 1000, 4000L, 64 * 1024L, null)
        session.start()
        // Calling start again is a no-op; unsolicited HI before connect is ignored
        session.start()
        assert !session.isInFlightRequest()
        session.onMessage(801L, ReplMessageType.HI,
                new HiPayload(HiMode.INCREMENTAL, 5555L, 0L, 0L, false, true).encode())
        assert session.state() == UpstreamSession.State.HANDSHAKING
        assert timers.lastActive().delayMs == 5000L
        timers.lastActive().fire()

        then:
        session.currentBackoffMs() == 200L
        timers.lastActive().delayMs == 200L

        when: 'reconnect succeeds, unexpected/null/malformed frames are handled safely'
        transport.autoConnect = true
        timers.lastActive().fire()
        assert session.state() == UpstreamSession.State.HANDSHAKING

        // Null type / payload and unexpected opcodes in HANDSHAKING are ignored
        session.onMessage(801L, null, new byte[0])
        session.onMessage(801L, ReplMessageType.HI, null)
        session.onMessage(801L, ReplMessageType.HELLO, new byte[0])
        session.onMessage(801L, ReplMessageType.SNAPSHOT_DATA, new byte[0])
        session.onMessage(801L, ReplMessageType.FETCH_BATCH, new byte[0])
        assert session.state() == UpstreamSession.State.HANDSHAKING

        // Corrupt HI payload triggers reconnect
        session.onMessage(801L, ReplMessageType.HI, [1, 2] as byte[])

        then:
        session.currentBackoffMs() == 400L

        when: 'entering SNAPSHOT and receiving mismatched done flag triggers reconnect'
        timers.lastActive().fire()
        session.onMessage(801L, ReplMessageType.HI,
                new HiPayload(HiMode.FULL_SNAPSHOT, 5555L, 10L, 10L, false, true).encode())
        assert session.state() == UpstreamSession.State.SNAPSHOT
        // Wrong state HI in SNAPSHOT is ignored
        session.onMessage(801L, ReplMessageType.HI,
                new HiPayload(HiMode.INCREMENTAL, 5555L, 10L, 10L, false, true).encode())
        assert session.state() == UpstreamSession.State.SNAPSHOT
        // Mismatched done flag (payload done=true, batch done=false)
        def falseBatch = new SnapshotItem.SnapshotBatch(false, List.of()).encode()
        session.onMessage(801L, ReplMessageType.SNAPSHOT_DATA,
                new SnapshotDataPayload(true, falseBatch).encode())

        then:
        session.currentBackoffMs() == 800L

        when: 'entering STREAMING and receiving corrupt FETCH_BATCH, regressed nextLsn, corrupt ERROR, and send failure'
        timers.lastActive().fire()
        session.onMessage(801L, ReplMessageType.HI,
                new HiPayload(HiMode.INCREMENTAL, 5555L, 100L, 100L, false, true).encode())
        assert session.state() == UpstreamSession.State.STREAMING
        assert session.currentBackoffMs() == 0L

        // Corrupt FETCH_BATCH
        session.onMessage(801L, ReplMessageType.FETCH_BATCH, [1] as byte[])
        assert session.currentBackoffMs() == 200L

        // Reconnect and test regressed nextLsn (50 < 100)
        timers.lastActive().fire()
        session.onMessage(801L, ReplMessageType.HI,
                new HiPayload(HiMode.INCREMENTAL, 5555L, 100L, 100L, false, true).encode())
        session.onMessage(801L, ReplMessageType.FETCH_BATCH,
                new FetchBatchPayload(5555L, 100L, 50L, false, true, new byte[0]).encode())
        assert session.currentBackoffMs() == 200L

        // Reconnect and test corrupt ERROR payload
        timers.lastActive().fire()
        session.onMessage(801L, ReplMessageType.ERROR, [99] as byte[])
        assert session.currentBackoffMs() == 400L

        // Reconnect and test transport.send throwing RuntimeException
        transport.sendFailure = new RuntimeException("Simulated write failure")
        timers.lastActive().fire()

        then:
        session.currentBackoffMs() == 800L

        when: 'closing session and delivering late frame is ignored'
        session.close()
        session.onMessage(801L, ReplMessageType.ERROR,
                new ErrorPayload(ReplErrorCode.INTERNAL, 'late').encode())

        then:
        session.state() == UpstreamSession.State.CLOSED

        cleanup:
        slaveSlot.cleanUp()
    }

    def 'test dual role snapshot completion rebases relay binlog and forces connected downstream to resync'() {
        given:
        def sourceSlot = createIsolatedSlot('rebase_source')
        def targetSlot = createIsolatedSlot('rebase_target')
        def downstreamSlot = createIsolatedSlot('rebase_downstream')

        def sourceBinlog = createBinlog('rebase_source_binlog', 1024 * 1024L, 4, 1500L)
        def targetBinlog = createBinlog('rebase_target_binlog', 1024 * 1024L, 4, 2500L)

        // Pre-populate Target with a stale pre-migration key and sync Downstream to Target first
        def staleKey = 'k:pre_migration'
        def staleCv = makeStringCv(staleKey, 5L, 'old-target-data'.getBytes(StandardCharsets.UTF_8))
        targetSlot.put(staleKey, KeyHash.bucketIndex(staleCv.getKeyHash()), staleCv)
        targetBinlog.append(makeWalPut(staleKey, 5L, 'old-target-data').toRecord())

        def sourceRegistry = new DownstreamRegistry(
                sourceSlot, sourceBinlog, SLOT_NUMBER,
                { true } as BooleanSupplier, { 1000L } as LongSupplier, BigStringStaging.DEFAULT_CHUNK_SIZE)
        def targetRegistry = new DownstreamRegistry(
                targetSlot, targetBinlog, SLOT_NUMBER,
                { true } as BooleanSupplier, { 1000L } as LongSupplier, BigStringStaging.DEFAULT_CHUNK_SIZE)

        def downstreamCheckpoint = new InMemoryCheckpointStore()
        def downstreamTransport = new InMemoryTransport()
        def downstreamTimers = new FakeTimerScheduler()
        def targetMasterTimers = new FakeTimerScheduler()

        def downstreamUpstream = new UpstreamSession(
                downstreamSlot, SLOT_NUMBER, '127.0.0.1', 7380, '127.0.0.1:7381',
                downstreamTransport, downstreamCheckpoint, downstreamTimers,
                902L, DictMap.getInstance(), null, null,
                1024 * 1024, 1024 * 1024, 1000, 4000L, 64 * 1024L, null)
        def link2 = new InMemoryLink(downstreamUpstream, downstreamTransport, targetRegistry, targetMasterTimers)

        // Connect Downstream to Target and reach caught-up STREAMING with parked FetchWaiter
        downstreamUpstream.start()
        link2.pumpAll()
        targetMasterTimers.lastActive().fire()
        link2.pumpAll()

        assert downstreamUpstream.state() == UpstreamSession.State.STREAMING
        assert downstreamUpstream.isCaughtUp()
        assert downstreamUpstream.replId() == 2500L
        assert targetRegistry.pendingFetchCount() == 1
        assert readCvFromSlot(downstreamSlot, staleKey)?.getCompressedData() == 'old-target-data'.getBytes(StandardCharsets.UTF_8)

        // Pre-populate Source with normal keys and a 600 KB big string
        def srcKey1 = 'k:from_source_1'
        def srcCv1 = makeStringCv(srcKey1, 10L, 'source-val-1'.getBytes(StandardCharsets.UTF_8))
        sourceSlot.put(srcKey1, KeyHash.bucketIndex(srcCv1.getKeyHash()), srcCv1)

        def srcKey2 = 'k:from_source_2'
        def srcCv2 = makeStringCv(srcKey2, 11L, 'source-val-2'.getBytes(StandardCharsets.UTF_8))
        sourceSlot.put(srcKey2, KeyHash.bucketIndex(srcCv2.getKeyHash()), srcCv2)

        def srcBigKey = 'k:source_big_600k'
        def srcBigPayload = patternBytes(600 * 1024, 67)
        writeBigStringOnSlot(sourceSlot, srcBigKey, 88001L, 12L, srcBigPayload)

        def targetCheckpoint = new InMemoryCheckpointStore()
        def targetTransport = new InMemoryTransport()
        def targetSlaveTimers = new FakeTimerScheduler()
        def sourceMasterTimers = new FakeTimerScheduler()

        def targetUpstream = new UpstreamSession(
                targetSlot, SLOT_NUMBER, '127.0.0.1', 7379, '127.0.0.1:7380',
                targetTransport, targetCheckpoint, targetSlaveTimers,
                901L, DictMap.getInstance(), targetBinlog, null,
                128 * 1024, 1024 * 1024, 1000, 4000L, 64 * 1024L, null)
        def link1 = new InMemoryLink(targetUpstream, targetTransport, sourceRegistry, sourceMasterTimers)

        when: 'Target attaches to Source and completes FULL_SNAPSHOT'
        targetUpstream.start()
        link1.pumpAll()

        then: 'targetBinlog was rebased to a new replId and Downstream parked waiter received ERROR(REPLID_MISMATCH)'
        targetUpstream.state() == UpstreamSession.State.STREAMING
        targetBinlog.replId() != 2500L
        !link2.serverToClient.isEmpty()
        link2.serverToClient.peek().type == ReplMessageType.ERROR
        ErrorPayload.decode(link2.serverToClient.peek().payloadBytes).code() == ReplErrorCode.REPLID_MISMATCH

        when: 'pumping link2 so Downstream automatically re-handshakes and re-snapshots from Target'
        pumpChain([link1, link2])
        if (sourceMasterTimers.lastActive() != null) {
            sourceMasterTimers.lastActive().fire()
        }
        if (targetMasterTimers.lastActive() != null) {
            targetMasterTimers.lastActive().fire()
        }
        pumpChain([link1, link2])

        then: 'Downstream converged to Target new replId, lost stale pre-migration key, and has all Source keys + 600KB big string'
        downstreamUpstream.state() == UpstreamSession.State.STREAMING
        downstreamUpstream.isCaughtUp()
        downstreamSlot.isCanRead()
        downstreamUpstream.replId() == targetBinlog.replId()

        readCvFromSlot(targetSlot, staleKey) == null
        readCvFromSlot(downstreamSlot, staleKey) == null

        readCvFromSlot(downstreamSlot, srcKey1)?.getCompressedData() == 'source-val-1'.getBytes(StandardCharsets.UTF_8)
        readCvFromSlot(downstreamSlot, srcKey2)?.getCompressedData() == 'source-val-2'.getBytes(StandardCharsets.UTF_8)

        def dsBigCv = readCvFromSlot(downstreamSlot, srcBigKey)
        dsBigCv != null && dsBigCv.isBigString()
        downstreamSlot.getBigStringFiles().getBigStringBytes(
                dsBigCv.getBigStringMetaUuid(),
                KeyHash.bucketIndex(dsBigCv.getKeyHash()),
                dsBigCv.getKeyHash()) == srcBigPayload

        cleanup:
        downstreamUpstream.cleanUp()
        targetUpstream.cleanUp()
        targetRegistry.cleanUp()
        sourceRegistry.cleanUp()
        targetBinlog.cleanUp()
        sourceBinlog.cleanUp()
        downstreamSlot.cleanUp()
        targetSlot.cleanUp()
        sourceSlot.cleanUp()
    }

    def 'test an un parked downstream session from before a rebase is not counted as caught up and its stale FETCH answers REPLID_MISMATCH'() {
        given: 'Source <- Target (dual role, relayBinlog = its own slot binlog) <- Downstream; Target uses its REAL slot-owned registry'
        def sourceSlot = createIsolatedSlot('stale_session_source')
        def targetSlot = createIsolatedSlot('stale_session_target')
        def downstreamSlot = createIsolatedSlot('stale_session_downstream')
        def sourceBinlog = createBinlog('stale_session_source_binlog', 1024 * 1024L, 4, 3500L)
        def targetBinlog = targetSlot.seqBinlog
        def sourceRegistry = new DownstreamRegistry(
                sourceSlot, sourceBinlog, SLOT_NUMBER,
                { true } as BooleanSupplier, { 1000L } as LongSupplier, BigStringStaging.DEFAULT_CHUNK_SIZE)
        def targetRegistry = targetSlot.downstreamRegistry

        and: 'Target has ~100 KiB of its own pre-migration binlog history'
        for (int i = 0; i < 50; i++) {
            targetBinlog.append(makeWalPut("pre:$i", 100L + i, 'p' * 2000).toRecord())
        }
        long targetReplId0 = targetBinlog.replId()
        def srcKey = 'k:from_source'
        def srcCv = makeStringCv(srcKey, 10L, 'source-val'.getBytes(StandardCharsets.UTF_8))
        sourceSlot.put(srcKey, KeyHash.bucketIndex(srcCv.getKeyHash()), srcCv)

        and: 'Downstream connects to Target'
        def downstreamTransport = new InMemoryTransport()
        def downstreamTimers = new FakeTimerScheduler()
        def targetMasterTimers = new FakeTimerScheduler()
        def downstream = new UpstreamSession(
                downstreamSlot, SLOT_NUMBER, '127.0.0.1', 7380, '10.0.0.2:1',
                downstreamTransport, new InMemoryCheckpointStore(), downstreamTimers,
                902L, DictMap.getInstance(), null, null,
                1024 * 1024, 1024 * 1024, 1000, 4000L, 64 * 1024L, null)
        def link2 = new InMemoryLink(downstream, downstreamTransport, targetRegistry, targetMasterTimers)

        when: 'Downstream full-snapshots, catches up, its long-poll expires and it has queued - but not yet sent - its next FETCH'
        downstream.start()
        link2.pumpAll()
        targetMasterTimers.lastActive().fire()
        link2.pumpOne()
        long ackedBefore = targetRegistry.getSession(902L).ackedLsn()

        then: 'the session is incrementally caught up on the OLD stream with NO parked waiter'
        downstream.state() == UpstreamSession.State.STREAMING
        downstream.isCaughtUp()
        downstreamTransport.outbound.size() == 1
        downstreamTransport.outbound.peek().type == ReplMessageType.FETCH
        targetRegistry.pendingFetchCount() == 0
        ackedBefore > 100 * 1024L

        when: 'Target imports the full snapshot from Source; UpstreamSession.handleSnapshotData(done) rebases relayBinlog (= the slot binlog)'
        def targetTransport = new InMemoryTransport()
        def targetSlaveTimers = new FakeTimerScheduler()
        def sourceMasterTimers = new FakeTimerScheduler()
        def targetUpstream = new UpstreamSession(
                targetSlot, SLOT_NUMBER, '127.0.0.1', 7379, '10.0.0.1:1',
                targetTransport, new InMemoryCheckpointStore(), targetSlaveTimers,
                901L, DictMap.getInstance(), targetBinlog, null,
                128 * 1024, 1024 * 1024, 1000, 4000L, 64 * 1024L, null)
        def link1 = new InMemoryLink(targetUpstream, targetTransport, sourceRegistry, sourceMasterTimers)
        targetUpstream.start()
        link1.pumpAll()
        targetBinlog.append(makeWalPut('k:after_rebase', 1000L, 'n' * 64).toRecord())
        long newHead = targetBinlog.headLsn()

        then: 'the binlog is rebased under a new replId while the Downstream session object is still registered with its stale ackedLsn'
        targetUpstream.state() == UpstreamSession.State.STREAMING
        targetBinlog.replId() != targetReplId0
        newHead < ackedBefore
        targetRegistry.getSession(902L) != null
        targetRegistry.getSession(902L).isInSnapshot() == false
        targetRegistry.getSession(902L).ackedLsn() == ackedBefore
        link2.serverToClient.isEmpty()

        when: 'a client issues WAIT / the cluster cutover gate runs (the only production consumers of the catch-up state)'
        def replicas = targetRegistry.replicasAtOrAbove(newHead)
        boolean allCaughtUp = targetSlot.downstreamAllCaughtUp()

        then: 'the stale session - acked on the OLD replId - is neither a caught-up replica nor caught up for the gate'
        replicas.isEmpty()
        targetSlot.hasDownstream()
        !allCaughtUp

        when: 'the NEW stream grows past the stale fromLsn and the withheld FETCH(fromLsn = stale ackedLsn) finally arrives'
        targetBinlog.append(makeWalPut('k:after_rebase_big', 1001L, 'y' * 200_000).toRecord())
        long head2 = targetBinlog.headLsn()
        def ackFired = new AtomicInteger(0)
        def ackListener = targetRegistry.registerAckListener({ ackFired.incrementAndGet() } as Runnable)
        link2.pumpOne()

        then: 'it answers REPLID_MISMATCH - the replica re-handshakes - and neither acks the stale LSN nor reads the new binlog at a mid-record offset'
        head2 > ackedBefore
        link2.serverToClient.peek().type == ReplMessageType.ERROR
        def err = ErrorPayload.decode(link2.serverToClient.peek().payloadBytes)
        err.code() == ReplErrorCode.REPLID_MISMATCH
        ackFired.get() == 0
        targetRegistry.getSession(902L) == null
        ackListener.cancel()

        when: 'the reply reaches Downstream and both links are pumped to completion (REPLID_MISMATCH re-handshakes at once: no replica timer to fire)'
        link2.pumpAll()
        4.times {
            link1.pumpAll()
            link2.pumpAll()
            [sourceMasterTimers, targetMasterTimers].each { t -> t.activeTimers()*.fire() }
        }

        then: 'Downstream converged to the new replId through a full snapshot - at the new head, with the Source key - and counts as caught up again'
        downstream.state() == UpstreamSession.State.STREAMING
        downstream.isCaughtUp()
        downstream.replId() == targetBinlog.replId()
        downstream.appliedLsn() == targetBinlog.headLsn()
        readCvFromSlot(downstreamSlot, srcKey)?.getCompressedData() == 'source-val'.getBytes(StandardCharsets.UTF_8)
        targetSlot.downstreamAllCaughtUp()

        cleanup:
        ackListener?.cancel()
        downstream.cleanUp()
        targetUpstream.cleanUp()
        sourceRegistry.cleanUp()
        sourceBinlog.cleanUp()
        [sourceSlot, targetSlot, downstreamSlot]*.cleanUp()
    }

    def 'test mid batch incomplete big string chunk before BIG_STRING_REF aborts without writing slot or relay binlog'() {
        given:
        def slaveSlot = createIsolatedSlot('mid_batch_big_slave')
        def relayBinlog = createBinlog('mid_batch_relay_binlog', 1024 * 1024L, 4, 3500L)
        def checkpoint = new InMemoryCheckpointStore()
        def transport = new InMemoryTransport()
        def timers = new FakeTimerScheduler()
        def staging = new BigStringStaging(slaveSlot.getBigStringFiles())

        def session = new UpstreamSession(
                slaveSlot, SLOT_NUMBER, '127.0.0.1', 7379, '127.0.0.1:7380',
                transport, checkpoint, timers,
                911L, DictMap.getInstance(), relayBinlog, null,
                1024 * 1024, 1024 * 1024, 1000, 4000L, 64 * 1024L, staging)

        session.start()
        session.onMessage(911L, ReplMessageType.HI,
                new HiPayload(HiMode.INCREMENTAL, 7777L, 50L, 50L, false, true).encode())
        session.onMessage(911L, ReplMessageType.FETCH_BATCH,
                new FetchBatchPayload(7777L, 50L, 50L, false, true, new byte[0]).encode())
        assert session.isCaughtUp()
        assert slaveSlot.isCanRead()
        assert relayBinlog.headLsn() == 0L

        when: 'FETCH_BATCH contains a partial WireBigChunkItem followed mid-batch by BIG_STRING_REF'
        def bigKey = 'k:dangling_big'
        def keyHash = KeyHash.hash(Wal.keyBytes(bigKey))
        def bucketIndex = KeyHash.bucketIndex(keyHash)
        long bigUuid = 91001L
        def cv = new CompressedValue()
        cv.setSeq(100L)
        cv.setKeyHash(keyHash)
        cv.setExpireAt(CompressedValue.NO_EXPIRE)
        cv.setDictSeqOrSpType(CompressedValue.SP_TYPE_BIG_STRING)
        cv.setCompressedDataAsBigString(bigUuid, CompressedValue.NULL_DICT_SEQ)
        def ref = new BigStringRefPayload(bigUuid, 100L, bucketIndex, keyHash,
                CompressedValue.NO_EXPIRE, CompressedValue.SP_TYPE_BIG_STRING, bigKey, cv.encode())

        // Only 512 bytes of 1024 totalLen arrived before BIG_STRING_REF!
        def malformedBatch = BinlogPayloadCodec.encodeWireItems([
                new WireBigChunkItem(bigUuid, bucketIndex, keyHash, 1024, 0, patternBytes(512)),
                WireRecordItem.fromRecord(ref.toRecord())
        ] as List<WireItem>)

        session.onMessage(911L, ReplMessageType.FETCH_BATCH,
                new FetchBatchPayload(7777L, 200L, 200L, false, true, malformedBatch).encode())

        then: 'slot has no dangling pointer, relayBinlog unchanged, appliedLsn unchanged, .tmp purged, backoff scheduled'
        readCvFromSlot(slaveSlot, bigKey) == null
        relayBinlog.headLsn() == 0L
        session.appliedLsn() == 50L
        checkpoint.appliedLsn == 50L
        !staging.hasInFlight()
        !new File(slaveSlot.getBigStringDir(), "${bucketIndex}/${bigUuid}_${keyHash}${BigStringStaging.TMP_SUFFIX}").exists()
        !session.isCaughtUp()
        !slaveSlot.isCanRead()
        session.currentBackoffMs() == UpstreamSession.INITIAL_BACKOFF_MS
        timers.lastActive().delayMs == UpstreamSession.INITIAL_BACKOFF_MS

        cleanup:
        session.cleanUp()
        relayBinlog.cleanUp()
        slaveSlot.cleanUp()
    }

    def 'test multi record partial apply failure mid batch and clean idempotent replay'() {
        given:
        def slaveSlot = createIsolatedSlot('partial_replay_slave')
        def checkpoint = new InMemoryCheckpointStore()
        def transport = new InMemoryTransport()
        def timers = new FakeTimerScheduler()

        def session = new UpstreamSession(
                slaveSlot, SLOT_NUMBER, '127.0.0.1', 7379, '127.0.0.1:7380',
                transport, checkpoint, timers,
                921L, DictMap.getInstance(), null, null,
                1024 * 1024, 1024 * 1024, 1000, 4000L, 64 * 1024L, null)

        session.start()
        session.onMessage(921L, ReplMessageType.HI,
                new HiPayload(HiMode.INCREMENTAL, 8888L, 10L, 10L, false, true).encode())
        session.onMessage(921L, ReplMessageType.FETCH_BATCH,
                new FetchBatchPayload(8888L, 10L, 10L, false, true, new byte[0]).encode())
        assert session.isCaughtUp()
        assert slaveSlot.isCanRead()

        def rec1 = makeWalPut('k:rec1', 10L, 'val-1').toRecord()
        def bigKey = 'k:rec2_big'
        def bigHash = KeyHash.hash(Wal.keyBytes(bigKey))
        def bigBucket = KeyHash.bucketIndex(bigHash)
        long bigUuid = 92001L
        def fullBigBytes = patternBytes(1024, 19)
        def bigCv = new CompressedValue()
        bigCv.setSeq(20L)
        bigCv.setKeyHash(bigHash)
        bigCv.setExpireAt(CompressedValue.NO_EXPIRE)
        bigCv.setDictSeqOrSpType(CompressedValue.SP_TYPE_BIG_STRING)
        bigCv.setCompressedDataAsBigString(bigUuid, CompressedValue.NULL_DICT_SEQ)
        def rec2Ref = new BigStringRefPayload(bigUuid, 20L, bigBucket, bigHash,
                CompressedValue.NO_EXPIRE, CompressedValue.SP_TYPE_BIG_STRING, bigKey, bigCv.encode()).toRecord()

        when: 'first attempt applies rec1 then fails mid-batch on incomplete rec2'
        def brokenBatch = BinlogPayloadCodec.encodeWireItems([
                WireRecordItem.fromRecord(rec1),
                new WireBigChunkItem(bigUuid, bigBucket, bigHash, 1024, 0, fullBigBytes[0..<512] as byte[]),
                WireRecordItem.fromRecord(rec2Ref)
        ] as List<WireItem>)

        session.onMessage(921L, ReplMessageType.FETCH_BATCH,
                new FetchBatchPayload(8888L, 150L, 150L, false, true, brokenBatch).encode())

        then: 'rec1 is already on slot, rec2 is NOT on slot, appliedLsn did not advance, reconnect scheduled'
        readCvFromSlot(slaveSlot, 'k:rec1')?.getCompressedData() == 'val-1'.getBytes(StandardCharsets.UTF_8)
        readCvFromSlot(slaveSlot, bigKey) == null
        session.appliedLsn() == 10L
        checkpoint.appliedLsn == 10L
        !slaveSlot.isCanRead()
        timers.lastActive().delayMs == UpstreamSession.INITIAL_BACKOFF_MS

        when: 'reconnecting and replaying the full valid batch containing rec1 and complete rec2'
        timers.lastActive().fire()
        session.onMessage(921L, ReplMessageType.HI,
                new HiPayload(HiMode.INCREMENTAL, 8888L, 10L, 150L, false, true).encode())

        def validBatch = BinlogPayloadCodec.encodeWireItems([
                WireRecordItem.fromRecord(rec1),
                new WireBigChunkItem(bigUuid, bigBucket, bigHash, 1024, 0, fullBigBytes[0..<512] as byte[]),
                new WireBigChunkItem(bigUuid, bigBucket, bigHash, 1024, 512, fullBigBytes[512..<1024] as byte[]),
                WireRecordItem.fromRecord(rec2Ref)
        ] as List<WireItem>)

        session.onMessage(921L, ReplMessageType.FETCH_BATCH,
                new FetchBatchPayload(8888L, 150L, 150L, false, true, validBatch).encode())

        then: 'rec1 remains intact idempotently, rec2 applied with exact bytes, appliedLsn advances, canRead restored'
        session.appliedLsn() == 150L
        checkpoint.appliedLsn == 150L
        session.isCaughtUp()
        slaveSlot.isCanRead()
        readCvFromSlot(slaveSlot, 'k:rec1')?.getCompressedData() == 'val-1'.getBytes(StandardCharsets.UTF_8)
        def replayedBigCv = readCvFromSlot(slaveSlot, bigKey)
        replayedBigCv != null && replayedBigCv.isBigString()
        slaveSlot.getBigStringFiles().getBigStringBytes(
                replayedBigCv.getBigStringMetaUuid(), bigBucket, bigHash) == fullBigBytes

        cleanup:
        session.cleanUp()
        slaveSlot.cleanUp()
    }

    def 'test late frames ignored in INIT during backoff and without in flight request plus stale reconnect timer and checkpoint save failure'() {
        given:
        def slaveSlot = createIsolatedSlot('resilience_slave')
        def checkpoint = new InMemoryCheckpointStore()
        checkpoint.replId = 6000L
        checkpoint.appliedLsn = 80L
        def transport = new InMemoryTransport()
        transport.autoConnect = false
        def timers = new FakeTimerScheduler()

        def session = new UpstreamSession(
                slaveSlot, SLOT_NUMBER, '127.0.0.1', 7379, '127.0.0.1:7380',
                transport, checkpoint, timers,
                951L, DictMap.getInstance(), null, null,
                1024 * 1024, 1024 * 1024, 1000, 4000L, 64 * 1024L, null)

        when: 'delivering late ERROR and BYE while still in INIT'
        session.onMessage(951L, ReplMessageType.ERROR,
                new ErrorPayload(ReplErrorCode.INCOMPATIBLE, 'late init error').encode())
        session.onMessage(951L, ReplMessageType.BYE, ByePayload.INSTANCE.encode())

        then: 'ignored completely'
        session.state() == UpstreamSession.State.INIT
        checkpoint.replId == 6000L
        checkpoint.appliedLsn == 80L
        session.currentBackoffMs() == 0L

        when: 'starting with async connect pending (inFlightRequest == false) and delivering unsolicited ERROR'
        session.start()
        assert session.state() == UpstreamSession.State.HANDSHAKING
        assert !session.isInFlightRequest()
        session.onMessage(951L, ReplMessageType.ERROR,
                new ErrorPayload(ReplErrorCode.LSN_EXPIRED, 'unsolicited error before HELLO').encode())

        then: 'unsolicited ERROR ignored without clearing checkpoint or triggering backoff'
        session.state() == UpstreamSession.State.HANDSHAKING
        checkpoint.replId == 6000L
        checkpoint.appliedLsn == 80L
        session.currentBackoffMs() == 0L

        when: 'entering reconnect backoff and receiving late ERROR and BYE while waiting on reconnectTimer'
        timers.lastActive().fire()
        assert session.currentBackoffMs() == 200L
        def backoffTimer1 = timers.lastActive()
        assert backoffTimer1.delayMs == 200L

        session.onMessage(951L, ReplMessageType.ERROR,
                new ErrorPayload(ReplErrorCode.INCOMPATIBLE, 'late error during backoff').encode())
        session.onMessage(951L, ReplMessageType.ERROR,
                new ErrorPayload(ReplErrorCode.LSN_EXPIRED, 'late expired during backoff').encode())
        session.onMessage(951L, ReplMessageType.BYE, ByePayload.INSTANCE.encode())

        then: 'all late frames ignored: backoff unchanged, checkpoint intact, session not closed'
        session.state() != UpstreamSession.State.CLOSED
        session.currentBackoffMs() == 200L
        checkpoint.replId == 6000L
        checkpoint.appliedLsn == 80L
        backoffTimer1.isActive()

        when: 'reconnect succeeds into STREAMING, then stale cancelled backoffTimer1 fires late'
        transport.autoConnect = true
        backoffTimer1.fire()
        session.onMessage(951L, ReplMessageType.HI,
                new HiPayload(HiMode.INCREMENTAL, 6000L, 80L, 80L, false, true).encode())
        session.onMessage(951L, ReplMessageType.FETCH_BATCH,
                new FetchBatchPayload(6000L, 80L, 80L, false, true, new byte[0]).encode())
        assert session.state() == UpstreamSession.State.STREAMING
        assert session.isCaughtUp()
        assert slaveSlot.isCanRead()

        // Simulate disconnect -> schedules timer T2, then cancel/reconnect to T3, then force-fire stale T2
        transport.simulateDisconnect()
        def staleTimerT2 = timers.lastActive()
        assert staleTimerT2.delayMs == 200L
        staleTimerT2.fire()
        session.onMessage(951L, ReplMessageType.HI,
                new HiPayload(HiMode.INCREMENTAL, 6000L, 80L, 80L, false, true).encode())
        session.onMessage(951L, ReplMessageType.FETCH_BATCH,
                new FetchBatchPayload(6000L, 80L, 80L, false, true, new byte[0]).encode())
        assert session.state() == UpstreamSession.State.STREAMING
        assert slaveSlot.isCanRead()

        // Force-fire already-cancelled staleTimerT2 while session is healthy and STREAMING
        staleTimerT2.forceFireEvenIfCancelled()

        then: 'stale reconnect timer callback is a no-op and does not disturb active STREAMING session'
        session.state() == UpstreamSession.State.STREAMING
        session.isCaughtUp()
        slaveSlot.isCanRead()
        session.currentBackoffMs() == 0L

        when: 'FETCH_BATCH has nextLsn > headLsn'
        session.onMessage(951L, ReplMessageType.FETCH_BATCH,
                new FetchBatchPayload(6000L, 100L, 120L, false, true, new byte[0]).encode())

        then: 'rejected cleanly with reconnect backoff and unchanged appliedLsn'
        session.appliedLsn() == 80L
        !slaveSlot.isCanRead()
        session.currentBackoffMs() == 200L

        when: 'checkpointStore.save throws during FETCH_BATCH'
        timers.lastActive().fire()
        session.onMessage(951L, ReplMessageType.HI,
                new HiPayload(HiMode.INCREMENTAL, 6000L, 80L, 150L, false, true).encode())
        assert session.state() == UpstreamSession.State.STREAMING
        checkpoint.failNextSave = new RuntimeException('Simulated checkpoint disk error')
        session.onMessage(951L, ReplMessageType.FETCH_BATCH,
                new FetchBatchPayload(6000L, 150L, 150L, false, true, new byte[0]).encode())

        then: 'triggers scheduleReconnect without advancing in-memory appliedLsn or wedging the session'
        session.appliedLsn() == 80L
        checkpoint.appliedLsn == 80L
        !session.isCaughtUp()
        !slaveSlot.isCanRead()
        session.currentBackoffMs() == 200L
        timers.lastActive().delayMs == 200L

        when: 'checkpointStore.save throws during HI(INCREMENTAL)'
        checkpoint.failNextSave = new RuntimeException('Simulated HI checkpoint error')
        timers.lastActive().fire()
        session.onMessage(951L, ReplMessageType.HI,
                new HiPayload(HiMode.INCREMENTAL, 6000L, 90L, 150L, false, true).encode())

        then: 'in-memory appliedLsn stays 80 and reconnect backoff advances to 400ms'
        session.appliedLsn() == 80L
        checkpoint.appliedLsn == 80L
        session.currentBackoffMs() == 400L

        when: 'checkpointStore.save throws on SNAPSHOT_DATA(done=true), then succeeds on retry'
        timers.lastActive().fire()
        session.onMessage(951L, ReplMessageType.HI,
                new HiPayload(HiMode.FULL_SNAPSHOT, 6001L, 200L, 200L, false, true).encode())
        assert session.state() == UpstreamSession.State.SNAPSHOT
        checkpoint.failNextSave = new RuntimeException('Simulated snapshot checkpoint error')
        def emptyDoneBatch = new SnapshotItem.SnapshotBatch(true, List.of()).encode()
        session.onMessage(951L, ReplMessageType.SNAPSHOT_DATA,
                new SnapshotDataPayload(true, emptyDoneBatch).encode())

        then: 'in-memory replId/appliedLsn remain 0 and reconnect backoff advances to 800ms'
        session.replId() == 0L
        session.appliedLsn() == 0L
        session.currentBackoffMs() == 800L

        when: 'reconnecting after checkpointStore recovers'
        timers.lastActive().fire()
        session.onMessage(951L, ReplMessageType.HI,
                new HiPayload(HiMode.FULL_SNAPSHOT, 6001L, 200L, 200L, false, true).encode())
        session.onMessage(951L, ReplMessageType.SNAPSHOT_DATA,
                new SnapshotDataPayload(true, emptyDoneBatch).encode())
        session.onMessage(951L, ReplMessageType.FETCH_BATCH,
                new FetchBatchPayload(6001L, 200L, 200L, false, true, new byte[0]).encode())

        then: 'recovers cleanly to STREAMING with saved checkpoint and canRead restored'
        session.state() == UpstreamSession.State.STREAMING
        session.replId() == 6001L
        session.appliedLsn() == 200L
        checkpoint.replId == 6001L
        checkpoint.appliedLsn == 200L
        session.currentBackoffMs() == 0L
        session.isCaughtUp()
        slaveSlot.isCanRead()

        cleanup:
        session.cleanUp()
        slaveSlot.cleanUp()
    }

    def 'test normal slave mirrors incoming stream to seq binlog backlog for PSYNC2 promotion and failover'() {
        given:
        def slaveSlot = createIsolatedSlot('psync2_backlog_slave')
        assert !slaveSlot.getDynConfig().isBinlogOn()
        def backlog = slaveSlot.getSeqBinlog()
        assert backlog != null

        def checkpoint = new InMemoryCheckpointStore()
        def transport = new InMemoryTransport()
        def timers = new FakeTimerScheduler()
        def session = new UpstreamSession(
                slaveSlot, SLOT_NUMBER, '127.0.0.1', 7379, '127.0.0.1:7380',
                transport, checkpoint, timers,
                960L, DictMap.getInstance(), null, null,
                1024 * 1024, 1024 * 1024, 1000, 4000L, 64 * 1024L, null)

        when: 'slave completes a FULL_SNAPSHOT at (replId=7000, baseLsn=500)'
        session.start()
        session.onMessage(960L, ReplMessageType.HI,
                new HiPayload(HiMode.FULL_SNAPSHOT, 7000L, 500L, 500L, false, true).encode())
        def emptyDoneBatch = new SnapshotItem.SnapshotBatch(true, List.of()).encode()
        session.onMessage(960L, ReplMessageType.SNAPSHOT_DATA,
                new SnapshotDataPayload(true, emptyDoneBatch).encode())

        then: 'replica SeqBinlog is aligned to (7000, 500)'
        session.state() == UpstreamSession.State.STREAMING
        backlog.replId() == 7000L
        backlog.earliestLsn() == 500L
        backlog.headLsn() == 500L

        when: 'slave receives a FETCH_BATCH with two records'
        def r1 = new BinlogPayloadCodec.UpdateSeqPayload(10L, 1000L).toRecord()
        def r2 = new BinlogPayloadCodec.UpdateSeqPayload(11L, 2000L).toRecord()
        long nextLsn = 500L + r1.encodedLength() + r2.encodedLength()
        byte[] wireBytes = BinlogPayloadCodec.encodeWireItems([
                BinlogPayloadCodec.WireRecordItem.fromRecord(r1),
                BinlogPayloadCodec.WireRecordItem.fromRecord(r2)
        ])
        session.onMessage(960L, ReplMessageType.FETCH_BATCH,
                new FetchBatchPayload(7000L, nextLsn, nextLsn, false, true, wireBytes).encode())

        then: 'replica SeqBinlog mirrors both records at exact LSNs'
        backlog.replId() == 7000L
        backlog.headLsn() == nextLsn
        backlog.readBatch(500L, 4096).nextLsn() == nextLsn

        when: 'slave reconnects to a newly promoted master (replId=8000) via PSYNC2 HI(INCREMENTAL, 8000, nextLsn)'
        transport.simulateDisconnect()
        timers.lastActive().fire()
        session.onMessage(960L, ReplMessageType.HI,
                new HiPayload(HiMode.INCREMENTAL, 8000L, nextLsn, nextLsn, false, true).encode())

        then: 'replica SeqBinlog shifts to replId=8000 with replId2=7000 and keeps prior files intact'
        backlog.replId() == 8000L
        backlog.replId2() == 7000L
        backlog.secondReplOffset() == nextLsn
        backlog.headLsn() == nextLsn
        backlog.earliestLsn() == 500L

        when: 'a FETCH_BATCH advances nextLsn past local backlog head (e.g. master skipped a stale BIG_STRING_REF)'
        long jumpedLsn = nextLsn + 128L
        session.onMessage(960L, ReplMessageType.FETCH_BATCH,
                new FetchBatchPayload(8000L, jumpedLsn, jumpedLsn, false, true, new byte[0]).encode())

        then: 'replica SeqBinlog realigns to jumpedLsn without error'
        backlog.replId() == 8000L
        backlog.headLsn() == jumpedLsn
        backlog.earliestLsn() == jumpedLsn

        cleanup:
        session.cleanUp()
        slaveSlot.cleanUp()
    }

    def 'test 3 node in process PSYNC2 failover avoids full snapshot for both caught up old master and lagging sibling replica'() {
        given: 'Master A, Replica B (caught up to L2), and Lagging Replica C (caught up only to L1)'
        def slotA = createIsolatedSlot('psync2_3node_A')
        def slotB = createIsolatedSlot('psync2_3node_B')
        def slotC = createIsolatedSlot('psync2_3node_C')
        slotA.getDynConfig().setBinlogOn(true)
        assert !slotB.getDynConfig().isBinlogOn()
        assert !slotC.getDynConfig().isBinlogOn()

        def binlogA = slotA.getSeqBinlog()
        long replIdA = binlogA.replId()
        def r1 = new BinlogPayloadCodec.UpdateSeqPayload(1L, 1001L).toRecord()
        def r2 = new BinlogPayloadCodec.UpdateSeqPayload(2L, 1002L).toRecord()
        long lsn1 = binlogA.append(r1)
        long lsn2 = binlogA.append(r2)

        // Replica B mirrored both r1 and r2 from Master A (caught up to lsn2)
        slotB.getSeqBinlog().resetTo(replIdA, 0L)
        slotB.getSeqBinlog().append(r1)
        slotB.getSeqBinlog().append(r2)
        assert slotB.getSeqBinlog().headLsn() == lsn2

        when: 'Replica B is promoted to Master (replIdB) and writes r3 (lsn3)'
        long replIdB = replIdA + 100L
        slotB.commitAsMasterRole(replIdB)
        def r3 = new BinlogPayloadCodec.UpdateSeqPayload(3L, 1003L).toRecord()
        long lsn3 = slotB.getSeqBinlog().append(r3)
        def registryB = new DownstreamRegistry(
                slotB, slotB.getSeqBinlog(), SLOT_NUMBER,
                { true } as BooleanSupplier, { 1000L } as LongSupplier, BigStringStaging.DEFAULT_CHUNK_SIZE)

        and: 'Lagging Replica C (savedReplId=replIdA, savedLsn=lsn1) and demoted Old Master A (savedReplId=replIdA, savedLsn=lsn2) handshake with Master B'
        def hiC = registryB.handleHello(201L, new HelloPayload(SLOT_NUMBER, slotC.getBucketsPerSlot(), '127.0.0.1:7382', replIdA, lsn1))
        def hiA = registryB.handleHello(202L, new HelloPayload(SLOT_NUMBER, slotA.getBucketsPerSlot(), '127.0.0.1:7379', replIdA, lsn2))
        def hiPayloadC = hiC.payload() as HiPayload
        def hiPayloadA = hiA.payload() as HiPayload

        and: 'both fetch incrementally from Master B'
        def fetchC = registryB.handleFetch(201L, new FetchPayload(lsn1, 64 * 1024, 0), null) as DownstreamRegistry.SyncResult
        def fetchA = registryB.handleFetch(202L, new FetchPayload(lsn2, 64 * 1024, 0), null) as DownstreamRegistry.SyncResult
        def batchC = fetchC.reply().payload() as FetchBatchPayload
        def batchA = fetchA.reply().payload() as FetchBatchPayload

        then: 'both C and A avoid FULL_SNAPSHOT and receive INCREMENTAL batches converging to (replIdB, lsn3)'
        hiPayloadC.mode() == HiMode.INCREMENTAL
        hiPayloadC.replId() == replIdB
        hiPayloadC.baseLsn() == lsn1
        hiPayloadA.mode() == HiMode.INCREMENTAL
        hiPayloadA.replId() == replIdB
        hiPayloadA.baseLsn() == lsn2
        batchC.replId() == replIdB
        batchC.nextLsn() == lsn3
        BinlogPayloadCodec.decodeWireItems(batchC.recordBytes()).size() == 2
        batchA.replId() == replIdB
        batchA.nextLsn() == lsn3
        BinlogPayloadCodec.decodeWireItems(batchA.recordBytes()).size() == 1

        cleanup:
        registryB.cleanUp()
        slotA.cleanUp()
        slotB.cleanUp()
        slotC.cleanUp()
    }

    def 'test REPLID_MISMATCH preserves checkpoint on re handshake so PSYNC2 shift repl id resumes incrementally'() {
        given: 'a master and slave synced at (oldReplId, syncedLsn) with a parked FETCH'
        def masterSlot = createIsolatedSlot('bug102_3_master')
        def slaveSlot = createIsolatedSlot('bug102_3_slave')
        masterSlot.getDynConfig().setBinlogOn(true)
        assert !slaveSlot.getDynConfig().isBinlogOn()

        def masterBinlog = masterSlot.getSeqBinlog()
        long oldReplId = masterBinlog.replId()
        def r1 = new BinlogPayloadCodec.UpdateSeqPayload(1L, 1001L).toRecord()
        long syncedLsn = masterBinlog.append(r1)
        slaveSlot.getSeqBinlog().resetTo(oldReplId, 0L)
        slaveSlot.getSeqBinlog().append(r1)

        def masterRegistry = new DownstreamRegistry(
                masterSlot, masterBinlog, SLOT_NUMBER,
                { true } as BooleanSupplier, { 1000L } as LongSupplier, BigStringStaging.DEFAULT_CHUNK_SIZE)
        def masterTimers = new FakeTimerScheduler()
        def slaveTimers = new FakeTimerScheduler()
        def checkpoint = new InMemoryCheckpointStore()
        checkpoint.save(oldReplId, syncedLsn)
        def transport = new InMemoryTransport()

        def session = new UpstreamSession(
                slaveSlot, SLOT_NUMBER, '127.0.0.1', 7379, '127.0.0.1:7380',
                transport, checkpoint, slaveTimers,
                901L, DictMap.getInstance(), null, null,
                1024 * 1024, 1024 * 1024, 1000, 4000L, 64 * 1024L, null)
        def link = new InMemoryLink(session, transport, masterRegistry, masterTimers)

        session.start()
        link.pumpAll()
        assert session.state() == UpstreamSession.State.STREAMING
        assert masterRegistry.pendingFetchCount() == 1

        when: 'master shifts replId (PSYNC2 promotion), cancelling the parked FETCH with REPLID_MISMATCH, and appends r2'
        long newReplId = oldReplId + 77L
        masterBinlog.shiftReplId(newReplId)
        def r2 = new BinlogPayloadCodec.UpdateSeqPayload(2L, 1002L).toRecord()
        long headAfterShift = masterBinlog.append(r2)
        link.pumpAll()

        then: 'slave preserved its checkpoint on HELLO, resumed via HI(INCREMENTAL) without FULL_SNAPSHOT, and applied r2'
        session.state() == UpstreamSession.State.STREAMING
        session.replId() == newReplId
        session.appliedLsn() == headAfterShift
        session.lastMasterSeq() == 2L
        slaveSlot.getSeqBinlog().earliestLsn() == 0L
        slaveSlot.getSeqBinlog().replId2() == oldReplId

        when: 'a second shiftReplId happens while FETCH is in-flight (not parked), so handleFetch returns unparked REPLID_MISMATCH'
        long newReplId2 = newReplId + 88L
        masterTimers.lastActive().fire()
        // Deliver the empty idle heartbeat to slave -> slave enqueues next FETCH into transport.outbound (not yet at master)
        assert link.pumpOne()
        assert transport.outbound.peek().type == ReplMessageType.FETCH
        masterBinlog.shiftReplId(newReplId2)
        // Now pump the queued FETCH -> master sees session.replId() != binlog.replId() -> unparked REPLID_MISMATCH
        link.pumpAll()

        then: 'slave again preserves checkpoint and resumes incrementally without FULL_SNAPSHOT'
        session.state() == UpstreamSession.State.STREAMING
        session.replId() == newReplId2
        session.appliedLsn() == headAfterShift
        slaveSlot.getSeqBinlog().earliestLsn() == 0L
        slaveSlot.getSeqBinlog().replId2() == newReplId

        cleanup:
        session.cleanUp()
        masterRegistry.cleanUp()
        masterSlot.cleanUp()
        slaveSlot.cleanUp()
    }

}
