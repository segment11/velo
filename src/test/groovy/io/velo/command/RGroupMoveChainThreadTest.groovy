package io.velo.command

import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLong

import spock.lang.Specification

import io.velo.BaseCommand
import io.velo.CompressedValue
import io.velo.Dict
import io.velo.MultiWorkerTestHarness
import io.velo.persist.LocalPersist
import io.velo.reply.AsyncReply
import io.velo.type.RedisList

/**
 * The RGroup move chain must keep each hop's continuation on the loop that executed the previous
 * hop's body — otherwise `doBlockWhenMove`'s `reactor.delay` and `BlockingList.addBlockingListPromiseByKey`
 * land on the <b>destination</b> worker's Inner instead of the source's.
 * <p>
 * Both observables are indirect: nothing records which reactor armed `reactor.delay`, so the spec
 * asserts (1) the waiter registered on the src worker and not the dst worker, and (2) the timeout
 * continuation runs on the src owner's thread.
 */
class RGroupMoveChainThreadTest extends Specification {

    MultiWorkerTestHarness harness
    LocalPersist localPersist = LocalPersist.instance

    def setup() {
        harness = new MultiWorkerTestHarness(2, (short) 4)
    }

    def cleanup() {
        harness?.stop()
    }

    def 'test block move delay and registration stay on the source worker'() {
        given: 'a src key on worker 0 and a dst key on worker 1, with crossRequestWorker set'
        def srcKey = (1..400).collect { 'move-src-' + it }.find { BaseCommand.slot(it, 4).slot() % 2 == 0 }
        def dstKey = (1..400).collect { 'move-dst-' + it }.find { BaseCommand.slot(it, 4).slot() % 2 == 1 }
        def srcS = BaseCommand.slot(srcKey, 4 as short)
        def dstS = BaseCommand.slot(dstKey, 4 as short)
        int srcWorker = srcS.slot() % 2
        int dstWorker = dstS.slot() % 2

        def rGroup = new RGroup(null, null, null)
        rGroup.from(BaseCommand.mockAGroup((byte) 0, (byte) 2, (short) 4))
        rGroup.crossRequestWorker = true

        and: 'a NON-empty LIST at the source, so moveBlock reaches moveBlockCrossWorker rather than blocking inline'
        def rl = new RedisList()
        rl.addLast('v1'.bytes)
        harness.runOnWorker(srcWorker) {
            rGroup.set(rl.encode(Dict.SELF_ZSTD_DICT), srcS, CompressedValue.SP_TYPE_LIST, 0L)
        }

        when: 'moveBlock runs on the src worker and the source is emptied inside the same closure, so hop 2 sees it empty'
        def reply = harness.runOnWorker(srcWorker) {
            def r = rGroup.moveBlock(srcS, dstS, true, true, 0.2d)
            // hop 2 cannot run until this closure returns, so the ordering is deterministic
            rGroup.remove(srcS)
            r
        }

        then: 'the inline blocking path cannot satisfy this spec'
        reply instanceof AsyncReply

        and: 'the waiter registered on the SRC worker, not the dst worker'
        // probe dst first so hop 1 (dst type check) has completed before src is inspected
        harness.runOnWorker(dstWorker) { BlockingList.registeredWaiterCountOnCurrentWorker(srcKey) } == 0
        harness.runOnWorker(srcWorker) { BlockingList.registeredWaiterCountOnCurrentWorker(srcKey) } >= 1

        and: 'the timeout fires on the src owner thread'
        def onSrc = new AtomicLong()
        def done = new CountDownLatch(1)
        (reply as AsyncReply).future.whenComplete { r, e ->
            onSrc.set(Thread.currentThread().threadId())
            done.countDown()
        }
        done.await(5, TimeUnit.SECONDS)
        onSrc.get() == harness.owners[srcWorker].ownerThreadId()
    }
}
