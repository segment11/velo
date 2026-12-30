package io.velo.command

import java.time.Duration
import java.util.concurrent.CompletableFuture

import io.activej.config.Config
import io.activej.eventloop.Eventloop
import spock.lang.Specification

import io.velo.BaseCommand
import io.velo.ConfForGlobal
import io.velo.ConfForSlot
import io.velo.MultiWorkerTestHarness
import io.velo.persist.Consts
import io.velo.persist.LocalPersist
import io.velo.persist.LocalPersistTest
import io.velo.persist.index.IndexHandlerPool
import io.velo.persist.index.KeyAnalysisHandler
import io.velo.repl.v2.BinlogPayloadCodec
import io.velo.repl.v2.DownstreamRegistry
import io.velo.repl.v2.ReplErrorCode
import io.velo.repl.v2.ReplPayloads
import io.velo.repl.v2.RoleController
import io.velo.reply.AsyncReply
import io.velo.reply.CommandResult
import io.velo.reply.ErrorReply
import io.velo.reply.IntegerReply
import io.velo.reply.OKReply
import io.velo.reply.Reply

class FGroupTest extends Specification {
    def _FGroup = new FGroup(null, null, null)

    def 'test parse slot'() {
        given:
        int slotNumber = 128
        def data2 = new byte[2][]
        data2[1] = 'a'.bytes

        expect:
        _FGroup.parseSlots('failover', data2, slotNumber).size() == 0
    }

    def 'test handle'() {
        given:
        def data2 = new byte[2][]
        data2[1] = 'a'.bytes

        when: 'unknown flushdb token is a syntax error'
        def fGroup = new FGroup('flushdb', data2, null)
        fGroup.from(BaseCommand.mockAGroup())
        def reply = fGroup.handle()
        then:
        reply == ErrorReply.SYNTAX

        when: 'failover abort is answered'
        def abortData = new byte[2][]
        abortData[1] = 'abort'.bytes
        def fGroup2 = new FGroup('failover', abortData, null)
        fGroup2.from(BaseCommand.mockAGroup())
        reply = fGroup2.handle()
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message == 'No failover in progress.'

        when: 'an unknown command answers an unknown command error'
        def fGroup3 = new FGroup('zzz', data2, null)
        fGroup3.from(BaseCommand.mockAGroup())
        reply = fGroup3.handle()
        then:
        reply == ErrorReply.UNKNOWN_COMMAND('zzz')
    }

    final short slot = 0
    final short slot1 = 1

    private static Reply resolveReply(CommandResult reply) {
        if (reply instanceof AsyncReply) {
            return ((AsyncReply) reply).future.join()
        }
        return reply as Reply
    }

    def 'test failover'() {
        given:
        def data1 = new byte[1][]

        def fGroup = new FGroup('failover', data1, null)
        fGroup.from(BaseCommand.mockAGroup())

        def localPersist = LocalPersist.instance
        LocalPersistTest.prepareLocalPersist((byte) 1, (short) 2)
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        localPersist.fixSlotThreadId(slot1, Thread.currentThread().threadId())
        def oneSlot0 = localPersist.oneSlot(slot)
        def oneSlot1 = localPersist.oneSlot(slot1)
        // dyn config persists between runs, start from a known writable state
        oneSlot0.setReadonly(false)
        oneSlot1.setReadonly(false)

        when: 'no slave on the first slot'
        def reply = fGroup.failover()
        then:
        resolveReply(reply) instanceof ErrorReply
        (resolveReply(reply) as ErrorReply).message == 'no slave'

        when: '76.1: FAILOVER ABORT is answered, no failover state exists to abort'
        def abortData = new byte[2][]
        abortData[1] = 'abort'.bytes
        def fGroupAbort = new FGroup('failover', abortData, null)
        fGroupAbort.from(BaseCommand.mockAGroup())
        reply = fGroupAbort.handle()
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message == 'No failover in progress.'

        when: '76.1: an unknown failover token is a syntax error'
        def unknownData = new byte[2][]
        unknownData[1] = 'nonsense'.bytes
        def fGroupUnknown = new FGroup('failover', unknownData, null)
        fGroupUnknown.from(BaseCommand.mockAGroup())
        reply = fGroupUnknown.handle()
        then:
        reply == ErrorReply.SYNTAX

        when: '76.2: FAILOVER TO targeting is not supported'
        def fGroupArgs = new FGroup(null, null, null)
        fGroupArgs.from(BaseCommand.mockAGroup())
        reply = fGroupArgs.execute('failover to localhost 6380')
        then:
        reply == ErrorReply.NOT_SUPPORT

        when: '76.2: FAILOVER TIMEOUT is not supported'
        reply = fGroupArgs.execute('failover timeout 1000')
        then:
        reply == ErrorReply.NOT_SUPPORT

        when: '76.2: FAILOVER ABORT combined with other options is rejected'
        reply = fGroupArgs.execute('failover abort timeout 1000')
        then:
        reply == ErrorReply.NOT_SUPPORT

        when: '76.2: FAILOVER FORCE is not supported'
        reply = fGroupArgs.execute('failover force')
        then:
        reply == ErrorReply.NOT_SUPPORT

        when: '76.2: unknown failover options are a syntax error'
        reply = fGroupArgs.execute('failover nonsense x')
        then:
        reply == ErrorReply.SYNTAX

        when: '76.4: first slot caught up but second slot lagging must abort the failover'
        def bucketsPerSlot = ConfForSlot.global.confBucket.bucketsPerSlot
        oneSlot0.seqBinlog.append(new BinlogPayloadCodec.UpdateSeqPayload(1L, 0L).toRecord())
        oneSlot1.seqBinlog.append(new BinlogPayloadCodec.UpdateSeqPayload(1L, 0L).toRecord())
        def replId0 = oneSlot0.seqBinlog.replId()
        def head0 = oneSlot0.seqBinlog.headLsn()
        def replId1 = oneSlot1.seqBinlog.replId()
        def head1 = oneSlot1.seqBinlog.headLsn()
        oneSlot0.downstreamRegistry.handleHello(11L,
                new ReplPayloads.HelloPayload((short) 2, bucketsPerSlot, 'localhost:6380', replId0, head0))
        // slot 1 replica connects with savedReplId=0 (FULL_SNAPSHOT -> inSnapshot=true, lagging)
        oneSlot1.downstreamRegistry.handleHello(12L,
                new ReplPayloads.HelloPayload((short) 2, bucketsPerSlot, 'localhost:6381', 0L, 0L))
        // the caught-up replica of slot 0 long-polls: its FETCH is parked (the steady state of a caught-up replica)
        def parkedFetch = oneSlot0.downstreamRegistry.handleFetch(11L, new ReplPayloads.FetchPayload(head0, 64 * 1024, 1000),
                { long d, Runnable r -> ({ -> } as DownstreamRegistry.Cancellable) } as DownstreamRegistry.TimerScheduler) as DownstreamRegistry.DeferredResult
        assert oneSlot0.downstreamRegistry.pendingFetchCount() == 1
        reply = fGroup.failover()
        then:
        resolveReply(reply) instanceof ErrorReply
        (resolveReply(reply) as ErrorReply).message.contains('slave not catch up')
        // fenced slots are rolled back when the failover aborts
        !oneSlot0.isReadonly()
        !oneSlot1.isReadonly()
        and: 'bug 100.3: the parked FETCH of the already-demoted slot 0 is answered RETRYABLE, so that replica re-handshakes and is served again after the rollback'
        parkedFetch.future().isDone()
        def cancelled = (parkedFetch.future().get() as DownstreamRegistry.WireReply).payload() as ReplPayloads.ErrorPayload
        cancelled.code() == ReplErrorCode.RETRYABLE
        cancelled.message() == 'Fetch cancelled'
        oneSlot0.downstreamRegistry.pendingFetchCount() == 0
        oneSlot0.isServingSlotForDownstream()
        (oneSlot0.downstreamRegistry.handleHello(11L,
                new ReplPayloads.HelloPayload((short) 2, bucketsPerSlot, 'localhost:6380', replId0, head0)).payload() as ReplPayloads.HiPayload).mode() == ReplPayloads.HiMode.INCREMENTAL

        when: 'replica ackedLsn behind headLsn aborts failover'
        oneSlot0.downstreamRegistry.handleHello(11L,
                new ReplPayloads.HelloPayload((short) 2, bucketsPerSlot, 'localhost:6380', replId0, head0))
        oneSlot1.downstreamRegistry.closeAll()
        oneSlot1.downstreamRegistry.handleHello(13L,
                new ReplPayloads.HelloPayload((short) 2, bucketsPerSlot, 'localhost:6381', replId1, 0L))
        reply = fGroup.failover()
        then:
        resolveReply(reply) instanceof ErrorReply
        (resolveReply(reply) as ErrorReply).message.contains('slave not catch up=localhost:6381')
        !oneSlot0.isReadonly()
        !oneSlot1.isReadonly()

        when: 'a slot already readonly before failover stays readonly when the failover aborts'
        oneSlot0.downstreamRegistry.handleHello(11L,
                new ReplPayloads.HelloPayload((short) 2, bucketsPerSlot, 'localhost:6380', replId0, head0))
        oneSlot1.setReadonly(true)
        reply = fGroup.failover()
        then:
        resolveReply(reply) instanceof ErrorReply
        // rollback must not un-fence a slot this command did not fence
        oneSlot1.isReadonly()
        !oneSlot0.isReadonly()

        when: 'all slots caught up: failover succeeds, demotes every slot, and updates RoleController failover state'
        oneSlot1.setReadonly(false)
        oneSlot0.downstreamRegistry.handleHello(11L,
                new ReplPayloads.HelloPayload((short) 2, bucketsPerSlot, 'localhost:6380', replId0, head0))
        oneSlot1.downstreamRegistry.closeAll()
        oneSlot1.downstreamRegistry.handleHello(14L,
                new ReplPayloads.HelloPayload((short) 2, bucketsPerSlot, 'localhost:6381', replId1, head1))
        reply = fGroup.failover()
        then:
        resolveReply(reply) == OKReply.INSTANCE
        oneSlot0.isReadonly()
        oneSlot1.isReadonly()
        !oneSlot0.isHasDownstreamReplicas()
        !oneSlot1.isHasDownstreamReplicas()
        RoleController.instance.masterFailoverState() == RoleController.FAILOVER_WAITING_FOR_PROMOTION

        cleanup:
        RoleController.resetForTest()
        oneSlot0.setReadonly(false)
        oneSlot1.setReadonly(false)
        localPersist.cleanUp()
    }

    def 'test failover refuses a replica still registered under an old replication id'() {
        given: 'two writable slots, each with a replica caught up on its current stream'
        def fGroup = new FGroup('failover', new byte[1][], null)
        fGroup.from(BaseCommand.mockAGroup())
        def localPersist = LocalPersist.instance
        LocalPersistTest.prepareLocalPersist((byte) 1, (short) 2)
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        localPersist.fixSlotThreadId(slot1, Thread.currentThread().threadId())
        def oneSlot0 = localPersist.oneSlot(slot)
        def oneSlot1 = localPersist.oneSlot(slot1)
        oneSlot0.setReadonly(false)
        oneSlot1.setReadonly(false)
        def bucketsPerSlot = ConfForSlot.global.confBucket.bucketsPerSlot
        oneSlot0.seqBinlog.append(new BinlogPayloadCodec.UpdateSeqPayload(1L, 0L).toRecord())
        oneSlot0.downstreamRegistry.handleHello(11L,
                new ReplPayloads.HelloPayload((short) 2, bucketsPerSlot, 'localhost:6380', oneSlot0.seqBinlog.replId(), oneSlot0.seqBinlog.headLsn()))
        oneSlot1.seqBinlog.append(new BinlogPayloadCodec.UpdateSeqPayload(1L, 0L).toRecord())
        oneSlot1.downstreamRegistry.handleHello(12L,
                new ReplPayloads.HelloPayload((short) 2, bucketsPerSlot, 'localhost:6381', oneSlot1.seqBinlog.replId(), oneSlot1.seqBinlog.headLsn()))

        when: 'slot 0 is rebased under a new replId (promotion / post-snapshot rebase) and a record lands on the new stream, before its replica re-handshakes'
        oneSlot0.seqBinlog.rebase(4242L)
        oneSlot0.seqBinlog.append(new BinlogPayloadCodec.UpdateSeqPayload(2L, 0L).toRecord())
        def reply = fGroup.failover()

        then: 'the failover is refused: the stale session has acknowledged nothing of the new stream, whatever its old ackedLsn says'
        resolveReply(reply) instanceof ErrorReply
        (resolveReply(reply) as ErrorReply).message.contains('slave not catch up=localhost:6380')
        !oneSlot0.isReadonly()
        !oneSlot1.isReadonly()
        oneSlot0.isHasDownstreamReplicas()
        RoleController.instance.masterFailoverState() != RoleController.FAILOVER_WAITING_FOR_PROMOTION

        cleanup:
        RoleController.resetForTest()
        oneSlot0.setReadonly(false)
        oneSlot1.setReadonly(false)
        localPersist.cleanUp()
    }

    def 'test flushdb'() {
        given:
        def data1 = new byte[1][]

        def fGroup = new FGroup('flushdb', data1, null)
        fGroup.from(BaseCommand.mockAGroup())

        def localPersist = LocalPersist.instance
        LocalPersistTest.prepareLocalPersist()
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        when: '76.1: FLUSHDB ASYNC must actually flush'
        def sGroup = new SGroup(null, null, null)
        sGroup.from(BaseCommand.mockAGroup())
        sGroup.execute('set fgroupk value')
        (sGroup.execute('strlen fgroupk') as IntegerReply).integer == 6
        reply = fGroup.execute('flushdb async')
        then:
        reply instanceof AsyncReply
        (reply as AsyncReply).future.join() == OKReply.INSTANCE
        sGroup.execute('strlen fgroupk') == IntegerReply.REPLY_0

        when: '76.1: FLUSHDB SYNC also flushes'
        sGroup.execute('set fgroupk2 value2')
        (sGroup.execute('strlen fgroupk2') as IntegerReply).integer == 7
        reply = fGroup.execute('flushdb sync')
        then:
        reply instanceof AsyncReply
        (reply as AsyncReply).future.join() == OKReply.INSTANCE
        sGroup.execute('strlen fgroupk2') == IntegerReply.REPLY_0

        when: '76.1: unknown token is a syntax error and keeps the data'
        sGroup.execute('set fgroupk3 value3')
        reply = fGroup.execute('flushdb nonsense')
        then:
        reply == ErrorReply.SYNTAX
        (sGroup.execute('strlen fgroupk3') as IntegerReply).integer == 6

        when: '76.2: extra tokens are a syntax error and keep the data'
        sGroup.execute('set fgroupk4 value4')
        reply = fGroup.execute('flushdb async extra')
        then:
        reply == ErrorReply.SYNTAX
        (sGroup.execute('strlen fgroupk4') as IntegerReply).integer == 6

        when: '76.3: readonly slot (e.g. replica) must refuse the flush'
        oneSlot.setReadonly(true)
        def reply = fGroup.execute('flushdb')
        then:
        reply == ErrorReply.READONLY
        (reply as ErrorReply).message == "READONLY You can't write against a read only replica."

        when: '76.3: node-level role transition write fence must refuse the flush'
        oneSlot.setReadonly(false)
        localPersist.setRoleTransitionWriteFenced(true)
        reply = fGroup.execute('flushdb')
        then:
        reply == ErrorReply.READONLY

        when: 'fence off, slot writable: flush proceeds'
        localPersist.setRoleTransitionWriteFenced(false)
        reply = fGroup.execute('flushdb')
        then:
        reply instanceof AsyncReply
        (reply as AsyncReply).future.join() == OKReply.INSTANCE

        when: '76.7: key analysis store is cleared once even when firstOneSlot() resolves to nothing'
        ConfForGlobal.clusterEnabled = true
        def multiShard = localPersist.multiShard
        multiShard.mySelfShard().multiSlotRange.list.clear()
        localPersist.firstOneSlot() == null

        def keyDir = new File(Consts.persistDir, 'keys-for-analysis-fgroup')
        if (!keyDir.exists()) {
            keyDir.mkdirs()
        }
        def analysisEventloop = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        analysisEventloop.keepAlive(true)
        Thread.start {
            analysisEventloop.run()
        }
        def countingHandler = new CountingKeyAnalysisHandler(keyDir, analysisEventloop, Config.create())
        def pool = new FlushCountingPool(countingHandler, (byte) 1, Consts.persistDir, Config.create())
        localPersist.indexHandlerPool = pool
        reply = fGroup.execute('flushdb')
        then:
        localPersist.firstOneSlot() == null
        reply instanceof AsyncReply
        (reply as AsyncReply).future.join() == OKReply.INSTANCE
        countingHandler.flushdbCalls == 1

        when: '97.7: the key analysis clear is still running, the flush reply must wait for it'
        def pendingKeyDir = new File(Consts.persistDir, 'keys-for-analysis-fgroup-pending')
        if (!pendingKeyDir.exists()) {
            pendingKeyDir.mkdirs()
        }
        def pendingHandler = new PendingKeyAnalysisHandler(pendingKeyDir, analysisEventloop, Config.create())
        pool.countingHandler = pendingHandler
        reply = fGroup.execute('flushdb')
        then: 'the reply is not completed while the index clear is pending'
        reply instanceof AsyncReply
        !((reply as AsyncReply).future).isDone()
        pendingHandler.flushdbCalls == 1

        when: 'the index clear completes'
        pendingHandler.completeClear()
        then: 'the reply completes with OK'
        (reply as AsyncReply).future.join() == OKReply.INSTANCE

        when: 'the index clear fails, the failure must be reported'
        def failingKeyDir = new File(Consts.persistDir, 'keys-for-analysis-fgroup-failing')
        if (!failingKeyDir.exists()) {
            failingKeyDir.mkdirs()
        }
        def failingHandler = new FailingKeyAnalysisHandler(failingKeyDir, analysisEventloop, Config.create())
        pool.countingHandler = failingHandler
        reply = fGroup.execute('flushdb')
        then:
        reply instanceof AsyncReply
        ((reply as AsyncReply).future).isCompletedExceptionally()
        failingHandler.flushdbCalls == 1

        cleanup:
        ConfForGlobal.clusterEnabled = false
        localPersist.setRoleTransitionWriteFenced(false)
        oneSlot.setReadonly(false)
        if (countingHandler != null) {
            countingHandler.cleanUp()
        }
        if (pendingHandler != null) {
            pendingHandler.cleanUp()
        }
        if (failingHandler != null) {
            failingHandler.cleanUp()
        }
        if (analysisEventloop) {
            analysisEventloop.breakEventloop()
        }
        localPersist.cleanUp()
    }

    static class FailingKeyAnalysisHandler extends CountingKeyAnalysisHandler {
        FailingKeyAnalysisHandler(File keyDir, Eventloop eventloop, Config config) throws Exception {
            super(keyDir, eventloop, config)
        }

        @Override
        CompletableFuture<Void> flushdb() {
            flushdbCalls++
            return CompletableFuture.failedFuture(new RuntimeException('index clear failed'))
        }
    }

    static class PendingKeyAnalysisHandler extends CountingKeyAnalysisHandler {
        private final CompletableFuture<Void> pendingClear = new CompletableFuture<>()

        PendingKeyAnalysisHandler(File keyDir, Eventloop eventloop, Config config) throws Exception {
            super(keyDir, eventloop, config)
        }

        @Override
        CompletableFuture<Void> flushdb() {
            flushdbCalls++
            return pendingClear
        }

        void completeClear() {
            pendingClear.complete(null)
        }
    }

    static class CountingKeyAnalysisHandler extends KeyAnalysisHandler {
        int flushdbCalls = 0

        CountingKeyAnalysisHandler(File keyDir, Eventloop eventloop, Config config) throws Exception {
            super(keyDir, eventloop, config)
        }

        @Override
        CompletableFuture<Void> flushdb() {
            flushdbCalls++
            return CompletableFuture.completedFuture(null)
        }
    }

    static class FlushCountingPool extends IndexHandlerPool {
        CountingKeyAnalysisHandler countingHandler

        FlushCountingPool(CountingKeyAnalysisHandler handler, byte indexWorkers, File persistDir, Config config) throws IOException {
            super(indexWorkers, persistDir, config)
            this.countingHandler = handler
        }

        @Override
        KeyAnalysisHandler getKeyAnalysisHandler() {
            return countingHandler
        }
    }

    def 'test f group runs on two bound workers'() {
        given: 'a fresh 2-worker harness'
        def harness = new MultiWorkerTestHarness(2, (short) 4)
        def localPersist = LocalPersist.instance
        harness.assertEverySlotBound()
        def k0 = harness.keyForWorker(0, 'fdb')
        def k1 = harness.keyForWorker(1, 'fdb')
        harness.seedString(k0, 'v0')
        harness.seedString(k1, 'v1')
        def fGroup = new FGroup(null, null, null)
        fGroup.from(BaseCommand.mockAGroup((byte) 0, (byte) 2, (short) 4))

        when: 'flushdb fans out to every slot owner'
        def before = MultiWorkerTestHarness.handoffCount()
        def reply = MultiWorkerTestHarness.awaitReply(
                harness.runOnWorker(0) { fGroup.execute('flushdb') })

        then: 'the reply type and value are exact'
        reply == OKReply.INSTANCE

        and: 'a cross-slot SlotHub hand-off really was dispatched'
        MultiWorkerTestHarness.handoffCount() > before

        and: 'the seeded keys are gone on their own owners'
        harness.readStringOnOwner(k0) == null
        harness.readStringOnOwner(k1) == null

        and: 'the two slot owners are on pairwise distinct threads'
        harness.owners.collect { it.ownerThreadId() }.toSet().size() == 2

        cleanup:
        harness.stop()
    }
}
