package io.velo.command

import java.time.Duration
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

import io.activej.eventloop.Eventloop
import spock.lang.Specification

import io.velo.BaseCommand
import io.velo.MultiWorkerTestHarness
import io.velo.OwnershipViolationException
import io.velo.ShardOwner
import io.velo.SocketInspector
import io.velo.SocketInspectorTest
import io.velo.mock.InMemoryGetSet
import io.velo.persist.LocalPersist
import io.velo.persist.LocalPersistTest
import io.velo.reply.AsyncReply
import io.velo.reply.BulkReply
import io.velo.reply.MultiBulkReply
import io.velo.reply.NilReply
import io.velo.reply.Reply

class BlockingListTest extends Specification {
    def 'test blocking client count and key count safe from non slot worker thread'() {
        given:
        def slotWorker1 = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        def slotWorker2 = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        slotWorker1.keepAlive(true)
        slotWorker2.keepAlive(true)
        Thread.start { slotWorker1.run() }
        Thread.start { slotWorker2.run() }
        Thread.sleep(500)

        Eventloop[] eventloopArray = [slotWorker1, slotWorker2]
        BlockingList.initBySlotWorkerEventloopArray(eventloopArray)

        when:
        def errors = Collections.synchronizedList(new ArrayList<Throwable>())
        def done = new CountDownLatch(4)

        // Slot worker 1: continuously add/remove
        slotWorker1.execute {
            try {
                List<BlockingList.PromiseWithLeftOrRightAndCreatedTime> added = []
                200.times {
                    def p = new AsyncReply()
                    def one = BlockingList.addBlockingListPromiseByKey('key_a', p, null, true)
                    added << one
                    if (added.size() > 10) {
                        BlockingList.removeBlockingListPromiseByKey('key_a', added.remove(0))
                    }
                }
                added.each { BlockingList.removeBlockingListPromiseByKey('key_a', it) }
            } catch (Throwable t) {
                errors << t
            } finally {
                done.countDown()
            }
        }

        // Slot worker 2: continuously add/remove
        slotWorker2.execute {
            try {
                List<BlockingList.PromiseWithLeftOrRightAndCreatedTime> added = []
                200.times {
                    def p = new AsyncReply()
                    def one = BlockingList.addBlockingListPromiseByKey('key_b', p, null, true)
                    added << one
                    if (added.size() > 10) {
                        BlockingList.removeBlockingListPromiseByKey('key_b', added.remove(0))
                    }
                }
                added.each { BlockingList.removeBlockingListPromiseByKey('key_b', it) }
            } catch (Throwable t) {
                errors << t
            } finally {
                done.countDown()
            }
        }

        // Reader thread 1: read blockingClientCount while workers mutate
        Thread.start {
            try {
                500.times {
                    def c = BlockingList.blockingClientCount()
                    assert c >= 0
                }
            } catch (Throwable t) {
                errors << t
            } finally {
                done.countDown()
            }
        }

        // Reader thread 2: read blockingKeyCount while workers mutate
        Thread.start {
            try {
                500.times {
                    def c = BlockingList.blockingKeyCount()
                    assert c >= 0
                }
            } catch (Throwable t) {
                errors << t
            } finally {
                done.countDown()
            }
        }

        done.await(10, TimeUnit.SECONDS)

        then:
        errors.isEmpty()

        cleanup:
        BlockingList.clearBlockingListPromisesForAllKeys()
        slotWorker1.breakEventloop()
        slotWorker2.breakEventloop()
    }

    def 'test blocking list promise'() {
        given:
        def eventloopCurrent = Eventloop.builder()
                .withCurrentThread()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        Thread.sleep(100)
        Eventloop[] eventloopArray = [eventloopCurrent]
        BlockingList.initBySlotWorkerEventloopArray(eventloopArray)

        expect:
        !BlockingList.setReplyRPushIfBlockingListExist('a', new byte[1][0])
        BlockingList.blockingClientCount() == 0

        when:
        def asyncReply = new AsyncReply()
        BlockingList.addBlockingListPromiseByKey('a', asyncReply, null, true)
        then:
        BlockingList.blockingClientCount() == 1
        BlockingList.blockingKeyCount() == 1

        when:
        def elementValueBytesArray = new byte[1][]
        elementValueBytesArray[0] = 'a'.bytes
        def bb = BlockingList.setReplyRPushIfBlockingListExist('a', elementValueBytesArray)
        then:
        asyncReply.isDone()
        asyncReply.future.getNow(null) instanceof MultiBulkReply
        ((asyncReply.future.getNow(null) as MultiBulkReply).replies[1] as BulkReply).asString() == 'a'
        bb.length == 0

        when:
        def asyncReply2 = new AsyncReply()
        def asyncReply3 = new AsyncReply()
        def asyncReply4 = new AsyncReply()
        asyncReply2.complete(NilReply.INSTANCE)
        BlockingList.addBlockingListPromiseByKey('a', asyncReply2, null, true)
        BlockingList.addBlockingListPromiseByKey('a', asyncReply3, null, false)
        BlockingList.addBlockingListPromiseByKey('a', asyncReply4, null, true)
        def elementValueBytesArray2 = new byte[1][]
        elementValueBytesArray2[0] = 'a'.bytes
        def bb2 = BlockingList.setReplyRPushIfBlockingListExist('a', elementValueBytesArray2)
        then:
        asyncReply2.isDone()
        asyncReply3.isDone()
        !asyncReply4.isDone()
        bb2.length == 0

        when:
        BlockingList.clearBlockingListPromisesForAllKeys()
        def asyncReply33 = new AsyncReply()
        def asyncReply44 = new AsyncReply()
        BlockingList.addBlockingListPromiseByKey('a', asyncReply44, null, true)
        BlockingList.addBlockingListPromiseByKey('a', asyncReply33, null, false)
        def elementValueBytesArray33 = new byte[1][]
        elementValueBytesArray33[0] = 'a'.bytes
        def bb33 = BlockingList.setReplyRPushIfBlockingListExist('a', elementValueBytesArray33)
        then:
        asyncReply44.isDone()
        !asyncReply33.isDone()
        bb33.length == 0

        when:
        BlockingList.clearBlockingListPromisesForAllKeys()
        def asyncReply333 = new AsyncReply()
        def asyncReply444 = new AsyncReply()
        BlockingList.addBlockingListPromiseByKey('a', asyncReply333, null, true)
        BlockingList.addBlockingListPromiseByKey('a', asyncReply444, null, true)
        def elementValueBytesArray333 = new byte[1][]
        elementValueBytesArray333[0] = 'a'.bytes
        def bb333 = BlockingList.setReplyRPushIfBlockingListExist('a', elementValueBytesArray333)
        then:
        asyncReply333.isDone()
        !asyncReply444.isDone()
        bb333.length == 0

        when:
        BlockingList.clearBlockingListPromisesForAllKeys()
        def asyncReply3333 = new AsyncReply()
        def asyncReply4444 = new AsyncReply()
        BlockingList.addBlockingListPromiseByKey('a', asyncReply3333, null, false)
        BlockingList.addBlockingListPromiseByKey('a', asyncReply4444, null, false)
        def elementValueBytesArray3333 = new byte[1][]
        elementValueBytesArray3333[0] = 'a'.bytes
        def bb3333 = BlockingList.setReplyLPushIfBlockingListExist('a', elementValueBytesArray3333)
        then:
        asyncReply3333.isDone()
        !asyncReply4444.isDone()
        bb3333.length == 0

        when:
        BlockingList.clearBlockingListPromisesForAllKeys()
        def asyncReply5 = new AsyncReply()
        def asyncReply6 = new AsyncReply()
        BlockingList.addBlockingListPromiseByKey('a', asyncReply5, null, true)
        BlockingList.addBlockingListPromiseByKey('a', asyncReply6, null, false)
        def elementValueBytesArray5 = new byte[3][]
        elementValueBytesArray5[0] = 'a'.bytes
        elementValueBytesArray5[1] = 'b'.bytes
        elementValueBytesArray5[2] = 'c'.bytes
        def bb5 = BlockingList.setReplyRPushIfBlockingListExist('a', elementValueBytesArray5)
        then:
        asyncReply5.isDone()
        ((asyncReply5.future.getNow(null) as MultiBulkReply).replies[1] as BulkReply).asString() == 'a'
        asyncReply6.isDone()
        ((asyncReply6.future.getNow(null) as MultiBulkReply).replies[1] as BulkReply).asString() == 'c'
        bb5.length == 1
        new String(bb5[0]) == 'b'

        when: 'P0 regression: LPUSH with a BLPOP waiter must return remaining elements (not re-emit popped left element)'
        BlockingList.clearBlockingListPromisesForAllKeys()
        def asyncLpushBlpop = new AsyncReply()
        BlockingList.addBlockingListPromiseByKey('a', asyncLpushBlpop, null, true)
        def lpushRemaining = BlockingList.setReplyLPushIfBlockingListExist('a', ['a'.bytes, 'b'.bytes, 'c'.bytes] as byte[][])
        then:
        asyncLpushBlpop.isDone()
        ((asyncLpushBlpop.future.getNow(null) as MultiBulkReply).replies[1] as BulkReply).asString() == 'c'
        lpushRemaining.length == 2
        new String(lpushRemaining[0]) == 'a'
        new String(lpushRemaining[1]) == 'b'

        when:
        final short slot = 0
        def localPersist = LocalPersist.instance
        LocalPersistTest.prepareLocalPersist()
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())

        def inMemoryGetSet = new InMemoryGetSet()

        def bGroup = new BGroup(null, null, null)
        bGroup.byPassGetSet = inMemoryGetSet
        bGroup.from(BaseCommand.mockAGroup())

        def slotForKeyB = BaseCommand.slot('b', (short) 1)
        def xx = new BlockingList.DstKeyAndDstLeftWhenMove(slotForKeyB, true)

        BlockingList.clearBlockingListPromisesForAllKeys()
        def asyncReply7 = new AsyncReply()
        BlockingList.addBlockingListPromiseByKey('a', asyncReply7, null, true, xx)
        def elementValueBytesArray7 = new byte[1][]
        elementValueBytesArray7[0] = 'a'.bytes
        def bb7 = BlockingList.setReplyIfBlockingListExist('a', true, elementValueBytesArray7, bGroup)
        then:
        asyncReply7.isDone()
        (asyncReply7.future.getNow(null) as BulkReply).asString() == 'a'
        bb7.length == 0
        inMemoryGetSet.getBuf(slot, 'b', slotForKeyB.bucketIndex(), slotForKeyB.keyHash()) != null

        when:
        BlockingList.clearBlockingListPromisesForAllKeys()
        def asyncReply8 = new AsyncReply()
        BlockingList.addBlockingListPromiseByKey('a', asyncReply8, null, false, xx)
        def elementValueBytesArray8 = new byte[3][]
        elementValueBytesArray8[0] = 'a'.bytes
        elementValueBytesArray8[1] = 'b'.bytes
        elementValueBytesArray8[2] = 'c'.bytes
        def bb8 = BlockingList.setReplyIfBlockingListExist('a', true, elementValueBytesArray8, bGroup)
        then:
        asyncReply8.isDone()
        (asyncReply8.future.getNow(null) as BulkReply).asString() == 'a'
        bb8.length == 2

        when:
        BlockingList.clearBlockingListPromisesForAllKeys()
        def asyncReply88 = new AsyncReply()
        BlockingList.addBlockingListPromiseByKey('a', asyncReply88, null, true, xx)
        def elementValueBytesArray88 = new byte[3][]
        elementValueBytesArray88[0] = 'a'.bytes
        elementValueBytesArray88[1] = 'b'.bytes
        elementValueBytesArray88[2] = 'c'.bytes
        def bb88 = BlockingList.setReplyIfBlockingListExist('a', false, elementValueBytesArray88, bGroup)
        then:
        asyncReply88.isDone()
        (asyncReply88.future.getNow(null) as BulkReply).asString() == 'a'
        bb88.length == 2

        when: 'move delivery attributes destination write to the blocked waiter socket, not the pusher socket (bug 96.4)'
        def moveLoop = Eventloop.builder().withIdleInterval(Duration.ofMillis(100)).build()
        def waiterSockLeft = SocketInspectorTest.mockTcpSocket(moveLoop, 46431)
        def pusherSockLeft = SocketInspectorTest.mockTcpSocket(moveLoop, 46432)
        def waiterSockRight = SocketInspectorTest.mockTcpSocket(moveLoop, 46433)
        def pusherSockRight = SocketInspectorTest.mockTcpSocket(moveLoop, 46434)
        // the write attribution of WAIT is the per slot lsn table, so the binlog has to be on and the
        // delivery has to reach the real slot instead of the in memory bypass
        localPersist.oneSlot((short) 0).dynConfig.setBinlogOn(true)
        def realBGroup = new BGroup(null, null, null)
        realBGroup.from(BaseCommand.mockAGroup())
        BlockingList.clearBlockingListPromisesForAllKeys()
        def asyncMoveLeft = new AsyncReply()
        BlockingList.addBlockingListPromiseByKey('a', asyncMoveLeft, waiterSockLeft, true, xx)
        realBGroup.socket = pusherSockLeft
        BlockingList.setReplyIfBlockingListExist('a', true, ['lv'.bytes] as byte[][], realBGroup)

        BlockingList.clearBlockingListPromisesForAllKeys()
        def asyncMoveRight = new AsyncReply()
        BlockingList.addBlockingListPromiseByKey('a', asyncMoveRight, waiterSockRight, false, xx)
        realBGroup.socket = pusherSockRight
        BlockingList.setReplyIfBlockingListExist('a', true, ['rv'.bytes] as byte[][], realBGroup)
        realBGroup.socket = null
        then:
        asyncMoveLeft.isDone()
        asyncMoveRight.isDone()
        SocketInspector.createUserDataIfNotSet(waiterSockLeft).getLastLsnBySlot().get((short) 0) > 0L
        SocketInspector.createUserDataIfNotSet(pusherSockLeft).getLastLsnBySlot().isEmpty()
        SocketInspector.createUserDataIfNotSet(waiterSockRight).getLastLsnBySlot().get((short) 0) > 0L
        SocketInspector.createUserDataIfNotSet(pusherSockRight).getLastLsnBySlot().isEmpty()

        when:
        def one = BlockingList.addBlockingListPromiseByKey('a', asyncReply8, null, true)
        BlockingList.removeBlockingListPromiseByKey('a', one)
        BlockingList.removeBlockingListPromiseByKey('xx', one)
        then:
        one.asyncReply() == asyncReply8

        when:
        BlockingList.clearBlockingListPromisesForAllKeys()
        BlockingList.addOne('a', one)
        then:
        BlockingList.blockingClientCount() == 1

        when:
        BlockingList.removeOne('a', one)
        then:
        BlockingList.blockingClientCount() == 0

        // test socket disconnect
        when:
        def socket = SocketInspectorTest.mockTcpSocket()
        def socket2 = SocketInspectorTest.mockTcpSocket(null, 46380)
        def asyncReply9 = new AsyncReply()
        def asyncReply10 = new AsyncReply()
        BlockingList.clearBlockingListPromisesForAllKeys()
        BlockingList.addBlockingListPromiseByKey('yy', asyncReply9, socket, true)
        BlockingList.addBlockingListPromiseByKey('yy', asyncReply10, socket2, true)
        then:
        BlockingList.blockingKeyCount() == 1
        BlockingList.blockingClientCount() == 2

        when:
        BlockingList.removeBySocket(socket)
        eventloopCurrent.run()
        then:
        BlockingList.blockingClientCount() == 1

        when:
        BlockingList.removeBySocket(socket2)
        eventloopCurrent.run()
        then:
        BlockingList.blockingClientCount() == 0

        cleanup:
        localPersist.cleanUp()
    }

    def 'test a waiter registered on two keys is released from both'() {
        given:
        def eventloopCurrent = Eventloop.builder()
                .withCurrentThread()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        Thread.sleep(100)
        Eventloop[] eventloopArray = [eventloopCurrent]
        BlockingList.initBySlotWorkerEventloopArray(eventloopArray)

        when: 'one waiter is registered on two keys'
        BlockingList.clearBlockingListPromisesForAllKeys()
        def asyncReply = new AsyncReply()
        def slotA = BaseCommand.slot('two-keys-a', (short) 1)
        def slotB = BaseCommand.slot('two-keys-b', (short) 1)
        def oneOnTwoKeys = new BlockingList.PromiseWithLeftOrRightAndCreatedTime(asyncReply, null, true,
                System.currentTimeMillis(), null, 0, [slotA, slotB])
        BlockingList.addOne('two-keys-a', oneOnTwoKeys)
        BlockingList.addOne('two-keys-b', oneOnTwoKeys)
        then:
        // one client blocked on two keys, it counts once
        BlockingList.blockingClientCount() == 1
        BlockingList.blockingKeyCount() == 2

        when: 'the first key is served, the waiter must be released from both keys'
        def elementValueBytesArray = new byte[1][]
        elementValueBytesArray[0] = 'a'.bytes
        BlockingList.setReplyRPushIfBlockingListExist('two-keys-a', elementValueBytesArray)
        then:
        asyncReply.isDone()
        BlockingList.blockingClientCount() == 0
        BlockingList.blockingKeyCount() == 0

        cleanup:
        BlockingList.clearBlockingListPromisesForAllKeys()
    }

    def 'test the same waiter registered twice on one key'() {
        given:
        def eventloopCurrent = Eventloop.builder()
                .withCurrentThread()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        Thread.sleep(100)
        Eventloop[] eventloopArray = [eventloopCurrent]
        BlockingList.initBySlotWorkerEventloopArray(eventloopArray)

        when: 'the same waiter is registered twice on one key, like BLPOP k k'
        BlockingList.clearBlockingListPromisesForAllKeys()
        def asyncReply = new AsyncReply()
        def dupSlot = BaseCommand.slot('dup-key', (short) 1)
        def one = new BlockingList.PromiseWithLeftOrRightAndCreatedTime(asyncReply, null, true,
                System.currentTimeMillis(), null, 0, [dupSlot])
        BlockingList.addOne('dup-key', one)
        BlockingList.addOne('dup-key', one)
        then:
        // one client blocked on one key
        BlockingList.blockingClientCount() == 1
        BlockingList.blockingKeyCount() == 1

        when: 'a value is pushed, the delivery must not corrupt the counts'
        def elementValueBytesArray = new byte[1][]
        elementValueBytesArray[0] = 'a'.bytes
        BlockingList.setReplyLPushIfBlockingListExist('dup-key', elementValueBytesArray)
        then:
        asyncReply.isDone()
        BlockingList.blockingClientCount() == 0
        BlockingList.blockingKeyCount() == 0

        cleanup:
        BlockingList.clearBlockingListPromisesForAllKeys()
    }

    def 'test blmpop wake up returns nested array'() {
        given:
        def eventloopCurrent = Eventloop.builder()
                .withCurrentThread()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        Thread.sleep(100)
        Eventloop[] eventloopArray = [eventloopCurrent]
        BlockingList.initBySlotWorkerEventloopArray(eventloopArray)

        when: 'BLMPOP COUNT 1 wake-up returns [key, [value]]'
        BlockingList.clearBlockingListPromisesForAllKeys()
        def asyncReply1 = new AsyncReply()
        def one1 = new BlockingList.PromiseWithLeftOrRightAndCreatedTime(asyncReply1, null, true, System.currentTimeMillis(), null, 1)
        BlockingList.addOne('mylist', one1)
        def elements1 = new byte[1][]
        elements1[0] = 'hello'.bytes
        BlockingList.setReplyRPushIfBlockingListExist('mylist', elements1)
        then:
        asyncReply1.isDone()
        def result1 = asyncReply1.future.getNow(null) as MultiBulkReply
        result1.replies.length == 2
        (result1.replies[0] as BulkReply).asString() == 'mylist'
        result1.replies[1] instanceof MultiBulkReply
        def inner1 = result1.replies[1] as MultiBulkReply
        inner1.replies.length == 1
        (inner1.replies[0] as BulkReply).asString() == 'hello'

        when: 'BLMPOP COUNT 2 wake-up collects 2 elements'
        BlockingList.clearBlockingListPromisesForAllKeys()
        def asyncReply2 = new AsyncReply()
        def one2 = new BlockingList.PromiseWithLeftOrRightAndCreatedTime(asyncReply2, null, true, System.currentTimeMillis(), null, 2)
        BlockingList.addOne('mylist2', one2)
        def elements2 = new byte[3][]
        elements2[0] = 'a'.bytes
        elements2[1] = 'b'.bytes
        elements2[2] = 'c'.bytes
        def remaining = BlockingList.setReplyRPushIfBlockingListExist('mylist2', elements2)
        then:
        asyncReply2.isDone()
        def result2 = asyncReply2.future.getNow(null) as MultiBulkReply
        result2.replies.length == 2
        (result2.replies[0] as BulkReply).asString() == 'mylist2'
        def inner2 = result2.replies[1] as MultiBulkReply
        inner2.replies.length == 2
        (inner2.replies[0] as BulkReply).asString() == 'a'
        (inner2.replies[1] as BulkReply).asString() == 'b'
        // 'c' was not consumed
        remaining.length == 1

        when: 'BLMPOP COUNT 3 but only 2 elements available'
        BlockingList.clearBlockingListPromisesForAllKeys()
        def asyncReply3 = new AsyncReply()
        def one3 = new BlockingList.PromiseWithLeftOrRightAndCreatedTime(asyncReply3, null, true, System.currentTimeMillis(), null, 3)
        BlockingList.addOne('mylist3', one3)
        def elements3 = new byte[2][]
        elements3[0] = 'x'.bytes
        elements3[1] = 'y'.bytes
        BlockingList.setReplyRPushIfBlockingListExist('mylist3', elements3)
        then:
        asyncReply3.isDone()
        def result3 = asyncReply3.future.getNow(null) as MultiBulkReply
        def inner3 = result3.replies[1] as MultiBulkReply
        inner3.replies.length == 2
        (inner3.replies[0] as BulkReply).asString() == 'x'
        (inner3.replies[1] as BulkReply).asString() == 'y'

        when: 'right pop with COUNT 2'
        BlockingList.clearBlockingListPromisesForAllKeys()
        def asyncReply4 = new AsyncReply()
        def one4 = new BlockingList.PromiseWithLeftOrRightAndCreatedTime(asyncReply4, null, false, System.currentTimeMillis(), null, 2)
        BlockingList.addOne('mylist4', one4)
        def elements4 = new byte[3][]
        elements4[0] = 'p'.bytes
        elements4[1] = 'q'.bytes
        elements4[2] = 'r'.bytes
        BlockingList.setReplyRPushIfBlockingListExist('mylist4', elements4)
        then:
        asyncReply4.isDone()
        def result4 = asyncReply4.future.getNow(null) as MultiBulkReply
        def inner4 = result4.replies[1] as MultiBulkReply
        inner4.replies.length == 2
        (inner4.replies[0] as BulkReply).asString() == 'r'
        (inner4.replies[1] as BulkReply).asString() == 'q'

        when: 'a waiter that already lost the delivery race consumes nothing and is removed as stale'
        BlockingList.clearBlockingListPromisesForAllKeys()
        def staleAsyncReply = new AsyncReply()
        def staleOne = new BlockingList.PromiseWithLeftOrRightAndCreatedTime(staleAsyncReply, null, true, System.currentTimeMillis(), null)
        staleOne.tryMarkDelivered()
        BlockingList.addOne('stale', staleOne)
        def staleValues = new byte[1][]
        staleValues[0] = 'keep'.bytes
        def kept = BlockingList.setReplyRPushIfBlockingListExist('stale', staleValues)
        then:
        kept != null && kept.length == 1
        kept[0] == 'keep'.bytes
        !staleAsyncReply.isDone()
        BlockingList.blockingClientCount() == 0

        cleanup:
        BlockingList.clearBlockingListPromisesForAllKeys()
    }

    def 'test concurrent multi thread wakeup race completes async reply exactly once'() {
        given:
        int threadCount = 8
        def asyncReply = new AsyncReply()
        def one = new BlockingList.PromiseWithLeftOrRightAndCreatedTime(asyncReply, null, true, System.currentTimeMillis(), null)
        def readyLatch = new CountDownLatch(threadCount)
        def startLatch = new CountDownLatch(1)
        def doneLatch = new CountDownLatch(threadCount)
        def wins = new AtomicInteger(0)
        def errors = Collections.synchronizedList(new ArrayList<Throwable>())
        List<Thread> threads = []

        when:
        threadCount.times { int idx ->
            threads << Thread.start {
                try {
                    readyLatch.countDown()
                    startLatch.await(5, TimeUnit.SECONDS)
                    if (one.asyncReply().complete(new BulkReply("winner-${idx}"))) {
                        wins.incrementAndGet()
                    }
                } catch (Throwable t) {
                    errors << t
                } finally {
                    doneLatch.countDown()
                }
            }
        }
        assert readyLatch.await(5, TimeUnit.SECONDS)
        startLatch.countDown()
        assert doneLatch.await(5, TimeUnit.SECONDS)

        then:
        errors.isEmpty()
        wins.get() == 1
        one.asyncReply().isDone()
        one.asyncReply().future.join() instanceof BulkReply

        cleanup:
        threads.each { Thread t ->
            t.interrupt()
            t.join(1000)
        }
    }

    def 'test second waiter survives when first push has only one element'() {
        given:
        def eventloopCurrent = Eventloop.builder()
                .withCurrentThread()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        Thread.sleep(100)
        Eventloop[] eventloopArray = [eventloopCurrent]
        BlockingList.initBySlotWorkerEventloopArray(eventloopArray)

        when: 'two left waiters block on one key and only one element is pushed'
        BlockingList.clearBlockingListPromisesForAllKeys()
        def waiter1 = new AsyncReply()
        def waiter2 = new AsyncReply()
        BlockingList.addBlockingListPromiseByKey('two-waiters', waiter1, null, true)
        BlockingList.addBlockingListPromiseByKey('two-waiters', waiter2, null, true)
        def push1 = new byte[1][]
        push1[0] = 'first'.bytes
        def rem1 = BlockingList.setReplyRPushIfBlockingListExist('two-waiters', push1)
        then:
        rem1.length == 0
        waiter1.isDone()
        ((waiter1.future.getNow(null) as MultiBulkReply).replies[1] as BulkReply).asString() == 'first'
        !waiter2.isDone()
        BlockingList.blockingClientCount() == 1

        when: 'a second push arrives, waiter 2 must still wake up and not be bricked'
        def push2 = new byte[1][]
        push2[0] = 'second'.bytes
        def rem2 = BlockingList.setReplyRPushIfBlockingListExist('two-waiters', push2)
        then:
        rem2.length == 0
        waiter2.isDone()
        ((waiter2.future.getNow(null) as MultiBulkReply).replies[1] as BulkReply).asString() == 'second'
        BlockingList.blockingClientCount() == 0

        when: 'same scenario for two right waiters'
        BlockingList.clearBlockingListPromisesForAllKeys()
        def rWaiter1 = new AsyncReply()
        def rWaiter2 = new AsyncReply()
        BlockingList.addBlockingListPromiseByKey('two-right', rWaiter1, null, false)
        BlockingList.addBlockingListPromiseByKey('two-right', rWaiter2, null, false)
        def rPush1 = new byte[1][]
        rPush1[0] = 'r1'.bytes
        def rRem1 = BlockingList.setReplyLPushIfBlockingListExist('two-right', rPush1)
        def rPush2 = new byte[1][]
        rPush2[0] = 'r2'.bytes
        def rRem2 = BlockingList.setReplyLPushIfBlockingListExist('two-right', rPush2)
        then:
        rRem1.length == 0
        rRem2.length == 0
        rWaiter1.isDone()
        rWaiter2.isDone()
        ((rWaiter1.future.getNow(null) as MultiBulkReply).replies[1] as BulkReply).asString() == 'r1'
        ((rWaiter2.future.getNow(null) as MultiBulkReply).replies[1] as BulkReply).asString() == 'r2'
        BlockingList.blockingClientCount() == 0

        cleanup:
        BlockingList.clearBlockingListPromisesForAllKeys()
    }

    def 'test lost complete does not drop pushed list elements'() {
        given:
        def eventloopCurrent = Eventloop.builder()
                .withCurrentThread()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        Thread.sleep(100)
        Eventloop[] eventloopArray = [eventloopCurrent]
        BlockingList.initBySlotWorkerEventloopArray(eventloopArray)

        and: 'helper producing an AsyncReply that loses the race between isDone and complete'
        def makeRacingReply = {
            def racingFuture = new CompletableFuture<Reply>() {
                @Override
                boolean isDone() {
                    if (!super.isDone()) {
                        super.complete(NilReply.INSTANCE)
                        return false
                    }
                    return true
                }
            }
            return new AsyncReply(racingFuture)
        }

        when: 'pre-completed waiter without tryMarkDelivered preserves all pushed elements'
        BlockingList.clearBlockingListPromisesForAllKeys()
        def preDone = new AsyncReply()
        preDone.complete(NilReply.INSTANCE)
        BlockingList.addBlockingListPromiseByKey('pre-done', preDone, null, true)
        def prePush = new byte[2][]
        prePush[0] = 'p1'.bytes
        prePush[1] = 'p2'.bytes
        def preRemaining = BlockingList.setReplyRPushIfBlockingListExist('pre-done', prePush)
        then:
        preRemaining.length == 2
        preRemaining[0] == 'p1'.bytes
        preRemaining[1] == 'p2'.bytes
        BlockingList.blockingClientCount() == 0

        when: 'left single-pop waiter loses complete race, element is handed to next waiter or preserved'
        BlockingList.clearBlockingListPromisesForAllKeys()
        def lostLeft = makeRacingReply()
        def healthyLeft = new AsyncReply()
        BlockingList.addBlockingListPromiseByKey('lost-left', lostLeft, null, true)
        BlockingList.addBlockingListPromiseByKey('lost-left', healthyLeft, null, true)
        def leftPush = new byte[1][]
        leftPush[0] = 'lv'.bytes
        def leftRemaining = BlockingList.setReplyRPushIfBlockingListExist('lost-left', leftPush)
        then:
        lostLeft.future.getNow(null) == NilReply.INSTANCE
        healthyLeft.isDone()
        ((healthyLeft.future.getNow(null) as MultiBulkReply).replies[1] as BulkReply).asString() == 'lv'
        leftRemaining.length == 0

        when: 'left blmpop waiter loses complete race, all elements remain in push return'
        BlockingList.clearBlockingListPromisesForAllKeys()
        def lostLeftMpop = makeRacingReply()
        def lostLeftMpopOne = new BlockingList.PromiseWithLeftOrRightAndCreatedTime(lostLeftMpop, null, true, System.currentTimeMillis(), null, 2)
        BlockingList.addOne('lost-left-mpop', lostLeftMpopOne)
        def leftMpopPush = new byte[2][]
        leftMpopPush[0] = 'lm1'.bytes
        leftMpopPush[1] = 'lm2'.bytes
        def leftMpopRemaining = BlockingList.setReplyRPushIfBlockingListExist('lost-left-mpop', leftMpopPush)
        then:
        lostLeftMpop.future.getNow(null) == NilReply.INSTANCE
        leftMpopRemaining.length == 2
        leftMpopRemaining[0] == 'lm1'.bytes
        leftMpopRemaining[1] == 'lm2'.bytes
        BlockingList.blockingClientCount() == 0

        when: 'right single-pop waiter loses complete race, element is handed to next waiter'
        BlockingList.clearBlockingListPromisesForAllKeys()
        def lostRight = makeRacingReply()
        def healthyRight = new AsyncReply()
        BlockingList.addBlockingListPromiseByKey('lost-right', lostRight, null, false)
        BlockingList.addBlockingListPromiseByKey('lost-right', healthyRight, null, false)
        def rightPush = new byte[1][]
        rightPush[0] = 'rv'.bytes
        def rightRemaining = BlockingList.setReplyRPushIfBlockingListExist('lost-right', rightPush)
        then:
        lostRight.future.getNow(null) == NilReply.INSTANCE
        healthyRight.isDone()
        ((healthyRight.future.getNow(null) as MultiBulkReply).replies[1] as BulkReply).asString() == 'rv'
        rightRemaining.length == 0

        when: 'right blmpop waiter loses complete race, all elements remain in push return'
        BlockingList.clearBlockingListPromisesForAllKeys()
        def lostRightMpop = makeRacingReply()
        def lostRightMpopOne = new BlockingList.PromiseWithLeftOrRightAndCreatedTime(lostRightMpop, null, false, System.currentTimeMillis(), null, 2)
        BlockingList.addOne('lost-right-mpop', lostRightMpopOne)
        def rightMpopPush = new byte[2][]
        rightMpopPush[0] = 'rm1'.bytes
        rightMpopPush[1] = 'rm2'.bytes
        def rightMpopRemaining = BlockingList.setReplyRPushIfBlockingListExist('lost-right-mpop', rightMpopPush)
        then:
        lostRightMpop.future.getNow(null) == NilReply.INSTANCE
        rightMpopRemaining.length == 2
        rightMpopRemaining[0] == 'rm1'.bytes
        rightMpopRemaining[1] == 'rm2'.bytes
        BlockingList.blockingClientCount() == 0

        cleanup:
        BlockingList.clearBlockingListPromisesForAllKeys()
    }

    def 'test remove by socket marks waiter delivered so racing push cannot pop for disconnected client'() {
        given:
        def eventloopCurrent = Eventloop.builder()
                .withCurrentThread()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        Eventloop[] eventloopArray = [eventloopCurrent]
        BlockingList.initBySlotWorkerEventloopArray(eventloopArray)

        def socket = SocketInspectorTest.mockTcpSocket()
        def reply = new AsyncReply()
        def waiter = new BlockingList.PromiseWithLeftOrRightAndCreatedTime(reply, socket, true, System.currentTimeMillis(), null, 0)
        BlockingList.addOne('disconnect-key', waiter)

        when:
        BlockingList.removeBySocket(socket)
        eventloopCurrent.run()

        then:
        BlockingList.blockingClientCount() == 0
        BlockingList.blockingKeyCount() == 0
        !waiter.tryMarkDelivered()

        cleanup:
        BlockingList.clearBlockingListPromisesForAllKeys()
    }

    def 'test inner add one throws on a foreign thread'() {
        given: 'one inner per slot worker, bound on the slot worker loop thread'
        def slotWorker = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        slotWorker.keepAlive(true)
        Thread.start { slotWorker.run() }
        Thread.sleep(200)
        BlockingList.initBySlotWorkerEventloopArray([slotWorker] as Eventloop[])

        and: 'a waiter registered through the public static entry point on the owner loop'
        def registered = new CountDownLatch(1)
        slotWorker.execute {
            BlockingList.addBlockingListPromiseByKey('key_a', new AsyncReply(), null, true)
            registered.countDown()
        }
        assert registered.await(2, TimeUnit.SECONDS)

        when: 'the same static entry point runs on the test thread, which is not a slot worker'
        BlockingList.addBlockingListPromiseByKey('key_b', new AsyncReply(), null, true)

        then:
        thrown(OwnershipViolationException)

        cleanup:
        BlockingList.clearBlockingListPromisesForAllKeys()
        slotWorker.breakEventloop()
    }

    def 'test remove by socket from a net worker stays null tolerant'() {
        given: 'one inner per slot worker, none of them owned by this thread'
        def slotWorker = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        slotWorker.keepAlive(true)
        Thread.start { slotWorker.run() }
        Thread.sleep(200)
        BlockingList.initBySlotWorkerEventloopArray([slotWorker] as Eventloop[])

        when: 'a foreign thread removes by socket'
        BlockingList.removeBySocket(null)

        then:
        noExceptionThrown()

        cleanup:
        BlockingList.clearBlockingListPromisesForAllKeys()
        slotWorker.breakEventloop()
    }

    def 'test inner self check throws on a foreign thread'() {
        given: 'an inner whose owner is bound on a real worker thread'
        def owner = new ShardOwner(0, null)
        def bound = new CountDownLatch(1)
        new Thread({
            ShardOwner.bindOnWorkerThread(owner)
            bound.countDown()
        }).start()
        assert bound.await(2, TimeUnit.SECONDS)
        def inner = new BlockingList.Inner(owner)
        def one = new BlockingList.PromiseWithLeftOrRightAndCreatedTime(new AsyncReply(), null, true, System.currentTimeMillis(), null)

        when:
        inner.addOne('key_a', one)

        then:
        thrown(OwnershipViolationException)

        when:
        inner.releaseRegistration(one)

        then:
        thrown(OwnershipViolationException)

        when:
        inner.removeOne('key_a', one)

        then:
        thrown(OwnershipViolationException)
    }

    def 'test inner self check passes on the owner thread'() {
        given: 'an inner whose owner is bound on this thread'
        def owner = new ShardOwner(0, null)
        ShardOwner.bindOnWorkerThread(owner)
        def inner = new BlockingList.Inner(owner)
        def one = new BlockingList.PromiseWithLeftOrRightAndCreatedTime(new AsyncReply(), null, true, System.currentTimeMillis(), null)

        when:
        inner.addOne('key_a', one)
        inner.removeOne('key_a', one)

        then:
        noExceptionThrown()

        cleanup:
        ShardOwner.unbindForTest()
        BlockingList.clearBlockingListPromisesForAllKeys()
    }

    def 'test blocking list runs on two bound workers'() {
        given: 'a fresh 2-worker harness'
        def harness = new MultiWorkerTestHarness(2, (short) 4)
        def localPersist = LocalPersist.instance
        harness.assertEverySlotBound()
        def key = harness.keyForWorker(1, 'bl')
        def s = BaseCommand.slot(key, (short) 4)
        def one = new BlockingList.PromiseWithLeftOrRightAndCreatedTime(
                new AsyncReply(), null, true, System.currentTimeMillis(), null, 0, [s])
        harness.runOnKeyOwner(key) { BlockingList.addOne(key, one) }

        expect: 'the waiter really is registered on the owning worker, so the post-condition cannot pass vacuously'
        harness.runOnKeyOwner(key) { BlockingList.registeredWaiterCountOnCurrentWorker(key) } == 1

        when: 'removeEverywhere is called on a worker that does not own the registered key'
        def before = MultiWorkerTestHarness.handoffCount()
        harness.runOnWorker(0) { BlockingList.removeEverywhere(one) }

        then: 'a cross-slot SlotHub hand-off really was dispatched'
        MultiWorkerTestHarness.handoffCount() > before

        and: 'the waiter is gone on the worker that owns the key'
        MultiWorkerTestHarness.awaitTrue {
            harness.runOnKeyOwner(key) { BlockingList.registeredWaiterCountOnCurrentWorker(key) } == 0
        }

        and: 'the two slot owners are on pairwise distinct threads'
        harness.owners.collect { it.ownerThreadId() }.toSet().size() == 2

        cleanup:
        harness.stop()
    }
}
