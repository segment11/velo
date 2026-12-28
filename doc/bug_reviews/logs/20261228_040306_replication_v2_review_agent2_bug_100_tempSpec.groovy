/*
 * TEMP SPEC — bug_100 stage 2 verification by AI agent 2 (reviewer).
 * Not a permanent test. A copy is archived under doc/bug_reviews/logs/ next to the evidence log.
 * Every feature asserts the CURRENT (buggy) behaviour so the output can be pasted as evidence;
 * the fix agent inverts the expectations into permanent regression tests.
 */
package io.velo.repl.v2

import io.activej.bytebuf.ByteBuf
import io.activej.config.Config
import io.activej.eventloop.Eventloop
import io.velo.CompressedValue
import io.velo.DictMap
import io.velo.KeyHash
import io.velo.ShardOwner
import io.velo.SnowFlake
import io.velo.persist.Consts
import io.velo.persist.LocalPersist
import io.velo.persist.LocalPersistTest
import io.velo.persist.OneSlot
import io.velo.persist.Wal
import io.velo.repl.Repl
import io.velo.repl.ReplContent
import io.velo.repl.RoleTransitionState
import io.velo.repl.v2.BinlogPayloadCodec.BigStringRefPayload
import io.velo.repl.v2.BinlogPayloadCodec.WalPutPayload
import io.velo.repl.v2.DownstreamRegistry.SyncResult
import io.velo.repl.v2.ReplPayloads.ErrorPayload
import io.velo.repl.v2.ReplPayloads.FetchBatchPayload
import io.velo.repl.v2.ReplPayloads.FetchPayload
import io.velo.repl.v2.ReplPayloads.HelloPayload
import io.velo.repl.v2.ReplPayloads.HiMode
import io.velo.repl.v2.ReplPayloads.HiPayload
import spock.lang.Specification
import spock.lang.Subject
import spock.lang.TempDir

import java.nio.charset.StandardCharsets
import java.nio.file.Path
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
import java.util.function.BooleanSupplier
import java.util.function.Consumer
import java.util.function.LongSupplier

@Subject([DownstreamRegistry, UpstreamSession, LocalPersistSlotRoleOperations, OneSlot])
class Bug100Agent2TempSpec extends Specification {
    static final short SLOT = 0
    static final short SLOT_NUMBER = 1

    @TempDir
    Path tempDir

    // ---------------------------------------------------------------- fixtures (copied from UpstreamSessionTest / OneSlotTest)

    private OneSlot createIsolatedSlot(String name) {
        def persistDir = tempDir.resolve(name).toFile()
        persistDir.mkdirs()
        def oneSlot = new OneSlot(SLOT, SLOT_NUMBER, new SnowFlake(1, 1), persistDir, Config.create())
        oneSlot.initFds()
        oneSlot.setOwner(ShardOwner.forTestThreadId(0, Thread.currentThread().threadId()))
        return oneSlot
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

    private static CompressedValue makeStringCv(String key, long seq, byte[] data) {
        def cv = new CompressedValue()
        cv.setSeq(seq)
        cv.setKeyHash(KeyHash.hash(Wal.keyBytes(key)))
        cv.setExpireAt(CompressedValue.NO_EXPIRE)
        cv.setDictSeqOrSpType(CompressedValue.NULL_DICT_SEQ)
        cv.setCompressedData(data)
        return cv
    }

    /** Writes {@code bigLen}-byte big-string files and appends one BIG_STRING_REF per key to the binlog. */
    private static int appendBigStrings(OneSlot oneSlot, SeqBinlog binlog, int from, int to, int bigLen) {
        int refs = 0
        for (int i = from; i < to; i++) {
            def key = "big:$i"
            def keyBytes = Wal.keyBytes(key)
            def keyHash = KeyHash.hash(keyBytes)
            def bucket = KeyHash.bucketIndex(keyHash)
            long uuid = 20_000L + i
            assert oneSlot.getBigStringFiles().writeBigStringBytes(uuid, bucket, keyHash, new byte[bigLen])
            binlog.append(new BigStringRefPayload(uuid, (long) (i + 1), bucket, keyHash,
                    CompressedValue.NO_EXPIRE, CompressedValue.SP_TYPE_BIG_STRING, key,
                    'cv-meta'.getBytes(StandardCharsets.UTF_8)).toRecord())
            refs++
        }
        return refs
    }

    private static int freeClosedPort() {
        def ss = new ServerSocket(0)
        int port = ss.getLocalPort()
        ss.close()
        return port
    }

    // ---------------------------------------------------------------- 100.1

    def '100.1 FETCH expands BIG_STRING_REFs with no byte budget: past maxBytes at 5 refs, past Repl.MAX_CONTENT_LENGTH at 70, and again after reconnect'() {
        given: 'a serving slot with its own binlog + registry (the production wiring of OneSlot.initFds) and one incremental replica session'
        def oneSlot = createIsolatedSlot('f1001')
        def binlog = oneSlot.seqBinlog
        def registry = oneSlot.downstreamRegistry
        int maxBytes = UpstreamSession.DEFAULT_FETCH_MAX_BYTES
        int bigLen = CompressedValue.VALUE_MAX_LENGTH
        registry.handleHello(1L, new HelloPayload(SLOT_NUMBER, oneSlot.bucketsPerSlot, '10.0.0.9:1', binlog.replId(), 0L))

        when: '5 keys of 1 MiB (the largest value SET accepts) are written while the replica is not fetching'
        appendBigStrings(oneSlot, binlog, 0, 5, bigLen)
        long onDisk5 = binlog.headLsn()
        def res5 = registry.handleFetch(1L, new FetchPayload(0L, maxBytes, 0), null) as SyncResult
        def batch5 = res5.reply().payload() as FetchBatchPayload
        int wire5 = batch5.recordBytes().length

        then: 'on disk this is a few hundred bytes, yet the wire batch is 5x the requested budget; the frame is still legal'
        res5.reply().type() == ReplMessageType.FETCH_BATCH
        onDisk5 < 1024L
        wire5 > 5 * bigLen
        wire5 > maxBytes
        Repl.reply(1L, SLOT, res5.reply().type(), res5.reply().payload()).buffer() != null
        println "[100.1] 5 refs: onDisk=${onDisk5}B maxBytes=${maxBytes} wire=${wire5}B"

        when: '65 more 1 MiB big strings are written — 70 refs, still only a few KiB of binlog, well inside one 1 MiB readBatch'
        appendBigStrings(oneSlot, binlog, 5, 70, bigLen)
        long onDisk70 = binlog.headLsn()
        def res70 = registry.handleFetch(1L, new FetchPayload(0L, maxBytes, 0), null) as SyncResult
        def batch70 = res70.reply().payload() as FetchBatchPayload
        int wire70 = batch70.recordBytes().length

        then: 'the registry hands out a 70 MiB batch for a 1 MiB request'
        res70.reply().type() == ReplMessageType.FETCH_BATCH
        onDisk70 < 16 * 1024L
        wire70 > 70L * bigLen
        wire70 > Repl.MAX_CONTENT_LENGTH
        println "[100.1] 70 refs: onDisk=${onDisk70}B maxBytes=${maxBytes} wire=${wire70}B MAX_CONTENT_LENGTH=${Repl.MAX_CONTENT_LENGTH}"

        when: 'the server serialises it (MultiWorkerServer.serializeReply -> Reply.buffer())'
        Repl.reply(1L, SLOT, res70.reply().type(), res70.reply().payload()).buffer()

        then: 'the frame is rejected — outside the try/catch of XGroup.handleReplRequest, i.e. the connection is torn down, no error reply'
        def e = thrown(IllegalArgumentException)
        e.message.contains("exceeds max length=${Repl.MAX_CONTENT_LENGTH}")
        println "[100.1] buffer() threw: ${e.class.simpleName}: ${e.message}"

        when: 'the replica reconnects: HELLO with its unchanged checkpoint (what UpstreamSession.sendHello sends) then FETCH from the same LSN'
        def hi = registry.handleHello(1L, new HelloPayload(SLOT_NUMBER, oneSlot.bucketsPerSlot, '10.0.0.9:1', binlog.replId(), 0L))
        def again = registry.handleFetch(1L, new FetchPayload(0L, maxBytes, 0), null) as SyncResult

        then: 'INCREMENTAL again, byte-identical oversize batch again — no progress is possible from this LSN'
        (hi.payload() as HiPayload).mode() == HiMode.INCREMENTAL
        int wireAgain = ((again.reply().payload() as FetchBatchPayload).recordBytes().length)
        wireAgain == wire70
        println "[100.1] after reconnect (HELLO INCREMENTAL + same fromLsn): wire=${wireAgain}B again"

        when:
        Repl.reply(1L, SLOT, again.reply().type(), again.reply().payload()).buffer()

        then:
        thrown(IllegalArgumentException)

        cleanup:
        registry.cleanUp()
        binlog.cleanUp()
        oneSlot.cleanUp()
    }

    // ---------------------------------------------------------------- 100.2

    def '100.2 an un-parked downstream session survives SeqBinlog.rebase with its stale ackedLsn: false WAIT / downstreamAllCaughtUp, then a mid-record INTERNAL'() {
        given: 'Source <- Target (dual role, relayBinlog = its own slot binlog) <- Downstream; Target uses its REAL slot-owned registry'
        def sourceSlot = createIsolatedSlot('f1002_source')
        def targetSlot = createIsolatedSlot('f1002_target')
        def downstreamSlot = createIsolatedSlot('f1002_downstream')
        def sourceBinlog = sourceSlot.seqBinlog
        def targetBinlog = targetSlot.seqBinlog
        def sourceRegistry = sourceSlot.downstreamRegistry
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
        def downstreamTransport = new UpstreamSessionTest.InMemoryTransport()
        def downstreamTimers = new UpstreamSessionTest.FakeTimerScheduler()
        def targetMasterTimers = new UpstreamSessionTest.FakeTimerScheduler()
        def downstream = new UpstreamSession(
                downstreamSlot, SLOT_NUMBER, '127.0.0.1', 7380, '10.0.0.2:1',
                downstreamTransport, new UpstreamSessionTest.InMemoryCheckpointStore(), downstreamTimers,
                902L, DictMap.getInstance(), null, null,
                1024 * 1024, 1024 * 1024, 1000, 4000L, 64 * 1024L, null)
        def link2 = new UpstreamSessionTest.InMemoryLink(downstream, downstreamTransport, targetRegistry, targetMasterTimers)

        when: 'Downstream full-snapshots, catches up, its long-poll expires and it has queued — but not yet sent — its next FETCH'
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
        def targetTransport = new UpstreamSessionTest.InMemoryTransport()
        def targetSlaveTimers = new UpstreamSessionTest.FakeTimerScheduler()
        def sourceMasterTimers = new UpstreamSessionTest.FakeTimerScheduler()
        def targetUpstream = new UpstreamSession(
                targetSlot, SLOT_NUMBER, '127.0.0.1', 7379, '10.0.0.1:1',
                targetTransport, new UpstreamSessionTest.InMemoryCheckpointStore(), targetSlaveTimers,
                901L, DictMap.getInstance(), targetBinlog, null,
                128 * 1024, 1024 * 1024, 1000, 4000L, 64 * 1024L, null)
        def link1 = new UpstreamSessionTest.InMemoryLink(targetUpstream, targetTransport, sourceRegistry, sourceMasterTimers)
        targetUpstream.start()
        link1.pumpAll()

        then: 'the binlog is rebased, the session object is untouched: still registered, stale ackedLsn, nothing delivered to it'
        targetUpstream.state() == UpstreamSession.State.STREAMING
        targetBinlog.replId() != targetReplId0
        targetBinlog.headLsn() == 0L
        targetRegistry.getSession(902L) != null
        !targetRegistry.getSession(902L).isInSnapshot()
        targetRegistry.getSession(902L).ackedLsn() == ackedBefore
        targetRegistry.pendingFetchCount() == 0
        link2.serverToClient.isEmpty()

        when: 'Target relays a small record on the NEW stream and a client issues WAIT / the cluster cutover gate runs'
        targetBinlog.append(makeWalPut('k:after_rebase', 1000L, 'n' * 64).toRecord())
        long newHead = targetBinlog.headLsn()
        def replicas = targetRegistry.replicasAtOrAbove(newHead)
        boolean allCaughtUp = targetSlot.downstreamAllCaughtUp()

        then: 'FALSE: the stale session (ackedLsn of the OLD replId) counts as caught up for the NEW stream'
        newHead < ackedBefore
        replicas == ['10.0.0.2:1'] as Set
        targetSlot.hasDownstream() && allCaughtUp
        println "[100.2] replId ${targetReplId0} -> ${targetBinlog.replId()}, stale ackedLsn=${ackedBefore} newHead=${newHead} replicasAtOrAbove=${replicas} downstreamAllCaughtUp=${allCaughtUp}"

        when: 'the NEW stream grows past the stale fromLsn and the withheld FETCH(fromLsn = stale ackedLsn) finally arrives'
        targetBinlog.append(makeWalPut('k:after_rebase_big', 1001L, 'y' * 200_000).toRecord())
        long head2 = targetBinlog.headLsn()
        def ackFired = new AtomicInteger(0)
        targetRegistry.registerAckListener({ ackFired.incrementAndGet() } as Runnable)
        link2.pumpOne()

        then: 'Target reads the NEW binlog at a byte offset of the OLD stream: CorruptRecordException -> ERROR(INTERNAL), after acking the replica'
        head2 > ackedBefore
        link2.serverToClient.peek().type == ReplMessageType.ERROR
        def err = ErrorPayload.decode(link2.serverToClient.peek().payloadBytes)
        err.code() == ReplErrorCode.INTERNAL
        err.message().contains('Failed to read binlog batch')
        ackFired.get() == 1
        targetRegistry.getSession(902L).ackedLsn() == ackedBefore
        println "[100.2] stale FETCH -> ERROR(${err.code()}) \"${err.message()}\""

        when: 'that ERROR reaches Downstream and the link is pumped to completion'
        link2.pumpAll()
        downstreamTimers.activeTimers()*.fire()
        4.times {
            link1.pumpAll()
            link2.pumpAll()
            [sourceMasterTimers, targetMasterTimers].each { t -> t.activeTimers()*.fire() }
        }

        then: 'it self-heals through the generic INTERNAL reconnect (one wasted round trip + an ERROR log with a stack trace), not a stall'
        downstream.state() == UpstreamSession.State.STREAMING
        downstream.isCaughtUp()
        downstream.replId() == targetBinlog.replId()

        cleanup:
        downstream.cleanUp()
        targetUpstream.cleanUp()
        [sourceSlot, targetSlot, downstreamSlot]*.cleanUp()
    }

    // ---------------------------------------------------------------- 100.3

    def '100.3 registry.closeAll answers a parked FETCH with ERROR(NOT_SERVING "Fetch cancelled") and that kills the UpstreamSession for good'() {
        given: 'a still-serving master slot and one caught-up replica long-polling on it'
        def masterSlot = createIsolatedSlot('f1003_master')
        def slaveSlot = createIsolatedSlot('f1003_slave')
        def registry = masterSlot.downstreamRegistry
        def masterTimers = new UpstreamSessionTest.FakeTimerScheduler()
        def transport = new UpstreamSessionTest.InMemoryTransport()
        def slaveTimers = new UpstreamSessionTest.FakeTimerScheduler()
        def closedCount = new AtomicInteger(0)
        def replica = new UpstreamSession(
                slaveSlot, SLOT_NUMBER, '127.0.0.1', 7379, '10.0.0.3:1',
                transport, new UpstreamSessionTest.InMemoryCheckpointStore(), slaveTimers,
                777L, DictMap.getInstance(), null, { closedCount.incrementAndGet() },
                1024 * 1024, 1024 * 1024, 1000, 4000L, 64 * 1024L, null)
        def link = new UpstreamSessionTest.InMemoryLink(replica, transport, registry, masterTimers)
        replica.start()
        link.pumpAll()
        assert replica.state() == UpstreamSession.State.STREAMING
        assert registry.pendingFetchCount() == 1

        when: 'the master runs registry.closeAll() — FGroup.failover line 145 on every caught-up slot, OneSlot.prepareForSlaveRole line 2770'
        registry.closeAll()

        then: 'the parked FETCH is answered with the FATAL code although the slot keeps being served'
        link.serverToClient.peek().type == ReplMessageType.ERROR
        def err = ErrorPayload.decode(link.serverToClient.peek().payloadBytes)
        err.code() == ReplErrorCode.NOT_SERVING
        err.message() == 'Fetch cancelled'
        masterSlot.isServingSlotForDownstream()
        println "[100.3] closeAll -> parked FETCH answered ERROR(${err.code()}) \"${err.message()}\" while isServingSlotForDownstream=${masterSlot.isServingSlotForDownstream()}"

        when: 'the reply reaches the replica (FGroup.failover then aborts on another slot and rolls the master back: lines 169-193)'
        link.pumpAll()

        then: 'the replica is CLOSED for good: no reconnect is ever scheduled and onClosed fired (OneSlot.attachUpstream nulls upstreamSession in that callback)'
        replica.state() == UpstreamSession.State.CLOSED
        slaveTimers.activeTimers().isEmpty()
        closedCount.get() == 1
        !slaveSlot.isCanRead()
        replica.currentBackoffMs() == 0L
        println "[100.3] replica state=${replica.state()} activeTimers=${slaveTimers.activeTimers().size()} onClosed=${closedCount.get()}"

        when: 'for contrast, the same registry later answers an unknown session (the bug 99.6 half, fixed at HEAD by bdf9445b)'
        def unknown = registry.handleFetch(777L, new FetchPayload(0L, 4096, 0), null) as SyncResult
        def unknownErr = unknown.reply().payload() as ErrorPayload

        then: 'that half is RETRYABLE now, so only the "Fetch cancelled" half of 100.3 is still open at HEAD'
        unknownErr.code() == ReplErrorCode.RETRYABLE

        cleanup:
        replica.cleanUp()
        registry.cleanUp()
        masterSlot.cleanUp()
        slaveSlot.cleanUp()
    }

    // ---------------------------------------------------------------- 100.4

    def '100.4 rollbackSlotOnAbort turns an aborted demotion into a WRITABLE slot, and cannot roll back an interrupted promotion at startup'() {
        given: 'a real 2-slot LocalPersist owned by this thread (the OneSlotTest role-lifecycle fixture)'
        LocalPersistTest.prepareLocalPersist((byte) 1, (short) 2)
        def localPersist = LocalPersist.instance
        for (short s : [(short) 0, (short) 1] as short[]) {
            localPersist.fixSlotThreadId(s, Thread.currentThread().threadId())
            localPersist.oneSlot(s).setSlotWorkerEventloop(Eventloop.builder().withCurrentThread().build())
        }
        def ops = new LocalPersistSlotRoleOperations(localPersist)
        def slot0 = localPersist.oneSlot((short) 0)
        def slot1 = localPersist.oneSlot((short) 1)
        def closedPort = freeClosedPort()

        when: 'the node is a SLAVE of A: slot 0 committed as slave'
        slot0.commitAsSlaveRole('127.0.0.1', closedPort)

        then:
        slot0.isReadonly()
        !slot0.isCanRead()
        !slot0.dynConfig.isBinlogOn()
        slot0.isAsSlave()

        when: 'REPLICAOF B aborts in PREPARING -> RoleController.abortBeforeCommit -> rollbackSlotOnAbort(slot 0, SLAVE)'
        ops.rollbackSlotOnAbort((short) 0, RoleTransitionState.TargetRole.SLAVE)

        then: 'slot 0 is "rolled back" to a WRITABLE, READABLE, binlog-on MASTER — a state it never had — while its upstream to A is still attached'
        !slot0.isReadonly()
        slot0.isCanRead()
        slot0.dynConfig.isBinlogOn()
        slot0.isAsSlave()
        slot0.isServingSlotForDownstream()
        println "[100.4a] after rollback(SLAVE): readonly=${slot0.isReadonly()} canRead=${slot0.isCanRead()} binlogOn=${slot0.dynConfig.isBinlogOn()} upstreamAttached=${slot0.isAsSlave()}"

        when: 'the node crashes during a promotion and restarts: slot 1 (untouched, a slave of A) was prepared for MASTER; role-transition.json = PREPARING / MASTER / prepared=[1]'
        slot1.commitAsSlaveRole('127.0.0.1', closedPort)
        assert slot1.isAsSlave() && slot1.isReadonly()
        slot1.prepareForMasterRole()
        assert slot1.isReadonly() && !slot1.isAsSlave()
        def store = new RoleTransitionState.Store(localPersist.persistDir)
        def targets = new LinkedHashMap<Short, RoleTransitionState.BinlogTarget>()
        targets.put((short) 1, new RoleTransitionState.BinlogTarget(0, 5001L))
        store.save(RoleTransitionState.begin(5L, RoleTransitionState.TargetRole.MASTER, '', 0, targets).withPreparedSlot((short) 1))
        RoleController.setInstanceForTest(null)
        def controller = RoleController.getInstance()
        controller.configure(ops)
        def err = new AtomicReference<Exception>(new RuntimeException('not-called'))
        controller.resumePendingRoleTransition({ ex -> err.set(ex) } as Consumer<Exception>)

        then: 'the "rollback" is a no-op: role=MASTER, unfenced, ABORTED — but slot 1 stays readonly AND unreadable with no upstream'
        err.get() == null
        controller.isMaster()
        controller.masterHostAndPort() == null
        !controller.isWriteFenced()
        controller.masterFailoverState() == RoleController.NO_FAILOVER
        controller.currentTransitionState().phase() == RoleTransitionState.Phase.ABORTED
        store.load().phase() == RoleTransitionState.Phase.ABORTED
        slot1.isReadonly()
        !slot1.isCanRead()
        !slot1.isAsSlave()
        println "[100.4b] after startup rollback(PREPARING/MASTER): role=${controller.role()} fenced=${controller.isWriteFenced()} phase=${controller.currentTransitionState().phase()} slot1.readonly=${slot1.isReadonly()} slot1.canRead=${slot1.isCanRead()} slot1.upstream=${slot1.upstreamSession}"

        cleanup:
        RoleController.resetForTest()
        for (short s : [(short) 0, (short) 1] as short[]) {
            localPersist.oneSlot(s).cleanUp()
        }
        Consts.persistDir.deleteDir()
    }

    // ---------------------------------------------------------------- 100.5

    def '100.5 prepareForSlaveRole keeps the existing upstream session, and a FETCH_BATCH from the OLD master re-opens reads'() {
        given: 'a real LocalPersist (production attachUpstream wiring)'
        LocalPersistTest.prepareLocalPersist((byte) 1, (short) 2)
        def localPersist = LocalPersist.instance
        def realSlot = localPersist.oneSlot((short) 0)
        localPersist.fixSlotThreadId((short) 0, Thread.currentThread().threadId())
        realSlot.setSlotWorkerEventloop(Eventloop.builder().withCurrentThread().build())
        def closedPort = freeClosedPort()

        when: 'the slot is a slave of A through OneSlot.attachUpstream, then it is prepared for slave of B'
        realSlot.commitAsSlaveRole('127.0.0.1', closedPort)
        def upstreamToA = realSlot.upstreamSession
        realSlot.prepareForSlaveRole()

        then: 'the demotion prepare fences the slot and closes downstream, but NOT the upstream to A'
        upstreamToA != null
        realSlot.upstreamSession.is(upstreamToA)
        realSlot.upstreamSession.state() != UpstreamSession.State.CLOSED
        realSlot.isReadonly()
        !realSlot.isCanRead()
        println "[100.5] after prepareForSlaveRole: upstream=${realSlot.upstreamSession} state=${realSlot.upstreamSession.state()}"

        when: 'the old session (fixture-driven, STREAMING and caught up from A) lives on a slot that is then prepared for slave of B'
        def slaveSlot = createIsolatedSlot('f1005_slave')
        def transport = new UpstreamSessionTest.InMemoryTransport()
        def timers = new UpstreamSessionTest.FakeTimerScheduler()
        def session = new UpstreamSession(
                slaveSlot, SLOT_NUMBER, '127.0.0.1', 7379, '10.0.0.5:1',
                transport, new UpstreamSessionTest.InMemoryCheckpointStore(), timers,
                555L, DictMap.getInstance(), null, null,
                1024 * 1024, 1024 * 1024, 1000, 4000L, 64 * 1024L, null)
        slaveSlot.setUpstreamSession(session)
        session.start()
        session.onMessage(555L, ReplMessageType.HI, new HiPayload(HiMode.INCREMENTAL, 777L, 10L, 10L, false, true).encode())
        session.onMessage(555L, ReplMessageType.FETCH_BATCH,
                new FetchBatchPayload(777L, 10L, 10L, false, true, new byte[0]).encode())

        then: 'a caught-up slave of A is readable'
        session.state() == UpstreamSession.State.STREAMING
        session.isCaughtUp()
        slaveSlot.isCanRead()

        when: 'prepareForSlaveRole runs (canRead -> false), then another idle heartbeat FETCH_BATCH arrives from A'
        slaveSlot.prepareForSlaveRole()
        assert !slaveSlot.isCanRead()
        assert slaveSlot.upstreamSession.is(session)
        session.onMessage(555L, ReplMessageType.FETCH_BATCH,
                new FetchBatchPayload(777L, 10L, 10L, false, true, new byte[0]).encode())

        then: 'the stale session from A flips canRead back to true on a slot that is being handed to B, and keeps long-polling A'
        slaveSlot.isCanRead()
        slaveSlot.isReadonly()
        slaveSlot.upstreamSession.is(session)
        session.state() == UpstreamSession.State.STREAMING
        transport.outbound.peekLast().type == ReplMessageType.FETCH
        println "[100.5] after late FETCH_BATCH from A: canRead=${slaveSlot.isCanRead()} readonly=${slaveSlot.isReadonly()} session=${session.state()} next outbound frame=${transport.outbound.peekLast().type} (to A)"

        cleanup:
        session.cleanUp()
        slaveSlot.cleanUp()
        realSlot.cleanUp()
        Consts.persistDir.deleteDir()
    }
}
