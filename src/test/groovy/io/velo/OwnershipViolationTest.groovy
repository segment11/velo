package io.velo

import java.util.concurrent.TimeUnit

import io.activej.net.socket.tcp.ITcpSocket
import spock.lang.Specification

import io.velo.command.BlockingList
import io.velo.decode.Request
import io.velo.persist.LocalPersist
import io.velo.reply.AsyncReply
import io.velo.reply.BulkReply
import io.velo.reply.ErrorReply
import io.velo.reply.IntegerReply
import io.velo.reply.MultiBulkReply
import io.velo.reply.Reply

/**
 * Phase 1 exit criterion: every historical cross-thread bug class throws {@link OwnershipViolationException}
 * when reached from a foreign thread through {@link MultiWorkerTestHarness}, owner-thread calls do not throw,
 * every worker-owned service keeps its owner after startup, and a cross-slot smoke command set runs on four
 * bound workers.
 */
class OwnershipViolationTest extends Specification {
    def 'test foreign thread snow flake next id throws'() {
        given:
        def harness = new MultiWorkerTestHarness(2, (short) 4)
        def snowFlake = harness.handlers[0].snowFlake

        when:
        harness.runOnForeignThread { snowFlake.nextId() }

        then:
        thrown(OwnershipViolationException)

        cleanup:
        harness.stop()
    }

    def 'test foreign thread train sample job train throws'() {
        given:
        def harness = new MultiWorkerTestHarness(2, (short) 4)
        def job = harness.handlers[0].trainSampleJob

        when:
        harness.runOnForeignThread { job.train() }

        then:
        thrown(OwnershipViolationException)

        cleanup:
        harness.stop()
    }

    def 'test foreign thread compress stats mutation throws'() {
        given:
        def harness = new MultiWorkerTestHarness(2, (short) 4)
        def stats = harness.handlers[0].compressStats

        when:
        harness.runOnForeignThread { stats.incRaw() }

        then:
        thrown(OwnershipViolationException)

        cleanup:
        harness.stop()
    }

    def 'test foreign thread one slot put throws'() {
        given:
        def harness = new MultiWorkerTestHarness(2, (short) 4)

        when:
        harness.runOnForeignThread { LocalPersist.instance.oneSlot((short) 0).put('k', 0, new CompressedValue()) }

        then:
        thrown(OwnershipViolationException)

        cleanup:
        harness.stop()
    }

    def 'test foreign thread blocking list inner access throws'() {
        given:
        def harness = new MultiWorkerTestHarness(2, (short) 4)

        when:
        harness.runOnForeignThread {
            def one = new BlockingList.PromiseWithLeftOrRightAndCreatedTime(new AsyncReply(), null, true, System.currentTimeMillis(), null)
            BlockingList.addOne('k', one)
        }

        then:
        thrown(OwnershipViolationException)

        cleanup:
        harness.stop()
    }

    def 'test owner thread calls do not throw'() {
        given:
        def harness = new MultiWorkerTestHarness(2, (short) 4)

        when: 'the owner worker thread calls every guarded service'
        harness.runOnWorker(0) {
            def handler = harness.handlers[0]
            handler.snowFlake.nextId()
            handler.trainSampleJob.resetSampleToTrainList([])
            handler.compressStats.incRaw()
            def one = new BlockingList.PromiseWithLeftOrRightAndCreatedTime(new AsyncReply(), null, true, System.currentTimeMillis(), null)
            BlockingList.addOne('k', one)
            BlockingList.removeOne('k', one)
            def oneSlot = LocalPersist.instance.oneSlot((short) 0)
            assert oneSlot.isOwnedByCurrentThread()
            oneSlot.put('k', 0, new CompressedValue())
        }

        then:
        noExceptionThrown()

        cleanup:
        harness.stop()
    }

    def 'test every worker owned service is bound after startup'() {
        given:
        def harness = new MultiWorkerTestHarness(4, (short) 8)

        expect: 'the harness really has distinct, bound owner threads'
        harness.owners.every { it.isBound() }
        harness.owners.collect { it.ownerThreadId() }.toSet().size() == harness.slotWorkers

        when: 'every worker owned service is called from a foreign thread'
        def notThrowing = []
        for (int i = 0; i < harness.slotWorkers; i++) {
            def handler = harness.handlers[i]
            try {
                harness.runOnForeignThread { handler.snowFlake.nextId() }
                notThrowing << "snowFlake-$i"
            } catch (OwnershipViolationException ignored) {
            }
            try {
                harness.runOnForeignThread { handler.trainSampleJob.train() }
                notThrowing << "trainSampleJob-$i"
            } catch (OwnershipViolationException ignored) {
            }
            try {
                harness.runOnForeignThread { handler.compressStats.incRaw() }
                notThrowing << "compressStats-$i"
            } catch (OwnershipViolationException ignored) {
            }
        }

        then: 'each of them rejects the foreign thread, which is the evidence that it kept its owner'
        notThrowing.isEmpty()

        cleanup:
        harness.stop()
    }

    def 'test cross slot commands run on four workers'() {
        given:
        def harness = new MultiWorkerTestHarness(4, (short) 8)
        def socket = SocketInspectorTest.mockTcpSocket()

        and: 'two keys that live on two different slots owned by two different workers'
        assert LocalPersist.instance.initializedOneSlots().size() == harness.slotNumber
        assert LocalPersist.instance.initializedOneSlots().every { it.getSlotWorkerEventloop() != null }
        def keyA = null
        def keyB = null
        def slotA = -1
        def workerA = -1
        for (int i = 0; i < 200 && keyB == null; i++) {
            def candidate = "harness:key:$i"
            def slot = slotOf(harness, candidate)
            def worker = slot % harness.slotWorkers
            if (keyA == null) {
                keyA = candidate
                slotA = slot
                workerA = worker
            } else if (slot != slotA && worker != workerA) {
                keyB = candidate
            }
        }
        assert keyA != null && keyB != null

        when: 'SET / GET / MSET / MGET / DBSIZE run on the owning workers'
        def setA = runOnOwner(harness, ['set', keyA, 'v1'], socket)
        def setB = runOnOwner(harness, ['set', keyB, 'v2'], socket)
        def getA = runOnOwner(harness, ['get', keyA], socket)
        def getB = runOnOwner(harness, ['get', keyB], socket)
        def msetA = runOnOwner(harness, ['mset', keyA, 'v3'], socket)
        def mgetA = runOnOwner(harness, ['mget', keyA], socket)
        def dbSize = runOnOwner(harness, ['dbsize'], socket)

        then:
        !(setA instanceof ErrorReply)
        !(setB instanceof ErrorReply)
        !(msetA instanceof ErrorReply)
        getA instanceof BulkReply
        ((BulkReply) getA).asString() == 'v1'
        getB instanceof BulkReply
        ((BulkReply) getB).asString() == 'v2'
        mgetA instanceof MultiBulkReply
        ((MultiBulkReply) mgetA).getReplies().length == 1
        ((BulkReply) ((MultiBulkReply) mgetA).getReplies()[0]).asString() == 'v3'
        dbSize instanceof IntegerReply
        ((IntegerReply) dbSize).getInteger() == 2

        cleanup:
        harness.stop()
    }

    private static int slotOf(MultiWorkerTestHarness harness, String key) {
        def data = new byte[2][]
        data[0] = 'get'.bytes
        data[1] = key.bytes
        def request = new Request(data, false, false)
        request.setSlotNumber(harness.slotNumber)
        harness.handlers[0].parseSlots(request)
        return request.getSlotWithKeyHashList()[0].slot()
    }

    private static Reply runOnOwner(MultiWorkerTestHarness harness, List<String> args, ITcpSocket socket) {
        def data = new byte[args.size()][]
        for (int i = 0; i < args.size(); i++) {
            data[i] = args[i].bytes
        }
        def request = new Request(data, false, false)
        request.setSlotNumber(harness.slotNumber)
        // parseSlots is a pure function of its arguments, so any handler can parse for the whole harness
        harness.handlers[0].parseSlots(request)
        def slotWithKeyHashList = request.getSlotWithKeyHashList()
        int workerIndex = (slotWithKeyHashList == null || slotWithKeyHashList.isEmpty())
                ? 0
                : slotWithKeyHashList[0].slot() % harness.slotWorkers
        def result = harness.runOnWorker(workerIndex) { harness.handlers[workerIndex].handle(request, socket) }
        if (result instanceof AsyncReply) {
            return ((AsyncReply) result).getFuture().get(10, TimeUnit.SECONDS)
        }
        return result as Reply
    }
}
