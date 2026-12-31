package io.velo.command

import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

import io.activej.eventloop.Eventloop
import spock.lang.Specification

import io.velo.BaseCommand
import io.velo.CompressedValue
import io.velo.MultiWorkerTestHarness
import io.velo.OwnershipViolationException
import io.velo.ShardOwner
import io.velo.SocketInspectorTest
import io.velo.mock.InMemoryGetSet
import io.velo.persist.LocalPersist
import io.velo.persist.LocalPersistTest
import io.velo.persist.OneSlot
import io.velo.reply.AsyncReply
import io.velo.reply.BulkReply
import io.velo.reply.MultiBulkReply
import io.velo.reply.NilReply
import io.velo.type.RedisZSet

class BlockingZSetTest extends Specification {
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
        BlockingZSet.initBySlotWorkerEventloopArray(eventloopArray)

        when:
        def errors = Collections.synchronizedList(new ArrayList<Throwable>())
        def done = new CountDownLatch(4)

        // Slot worker 1: continuously add/remove
        slotWorker1.execute {
            try {
                List<BlockingZSet.PromiseWithMinOrMaxAndCreatedTime> added = []
                200.times {
                    def p = new AsyncReply()
                    def one = new BlockingZSet.PromiseWithMinOrMaxAndCreatedTime(p, null, true, System.currentTimeMillis(), 0)
                    BlockingZSet.addOne('key_a', one)
                    added << one
                    if (added.size() > 10) {
                        BlockingZSet.removeOne('key_a', added.remove(0))
                    }
                }
                added.each { BlockingZSet.removeOne('key_a', it) }
            } catch (Throwable t) {
                errors << t
            } finally {
                done.countDown()
            }
        }

        // Slot worker 2: continuously add/remove
        slotWorker2.execute {
            try {
                List<BlockingZSet.PromiseWithMinOrMaxAndCreatedTime> added = []
                200.times {
                    def p = new AsyncReply()
                    def one = new BlockingZSet.PromiseWithMinOrMaxAndCreatedTime(p, null, false, System.currentTimeMillis(), 2)
                    BlockingZSet.addOne('key_b', one)
                    added << one
                    if (added.size() > 10) {
                        BlockingZSet.removeOne('key_b', added.remove(0))
                    }
                }
                added.each { BlockingZSet.removeOne('key_b', it) }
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
                    def c = BlockingZSet.blockingClientCount()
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
                    def c = BlockingZSet.blockingKeyCount()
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
        BlockingZSet.clearBlockingZSetPromisesForAllKeys()
        slotWorker1.breakEventloop()
        slotWorker2.breakEventloop()
    }

    def 'test blocking zset promise add remove and remove by socket'() {
        given:
        def eventloopCurrent = Eventloop.builder()
                .withCurrentThread()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        Thread.sleep(100)
        Eventloop[] eventloopArray = [eventloopCurrent]
        BlockingZSet.initBySlotWorkerEventloopArray(eventloopArray)

        final short slot = 0
        def localPersist = LocalPersist.instance
        LocalPersistTest.prepareLocalPersist()
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())

        def inMemoryGetSet = new InMemoryGetSet()
        def zGroup = new ZGroup(null, null, null)
        zGroup.byPassGetSet = inMemoryGetSet
        zGroup.from(BaseCommand.mockAGroup())

        when: 'accessors carry the waiter configuration'
        def asyncReply = new AsyncReply()
        def one = new BlockingZSet.PromiseWithMinOrMaxAndCreatedTime(asyncReply, null, false, 123L, 2)
        then:
        one.asyncReply() == asyncReply
        one.socket() == null
        !one.isMin()
        one.createdTime() == 123L
        one.mpopCount() == 2

        when:
        BlockingZSet.clearBlockingZSetPromisesForAllKeys()
        BlockingZSet.addOne('a', one)
        then:
        BlockingZSet.blockingClientCount() == 1
        BlockingZSet.blockingKeyCount() == 1

        when:
        BlockingZSet.removeOne('a', one)
        then:
        BlockingZSet.blockingClientCount() == 0
        BlockingZSet.blockingKeyCount() == 0

        when: 'removing an unknown key or an already removed waiter is a no-op'
        BlockingZSet.removeOne('xx', one)
        BlockingZSet.removeOne('a', one)
        then:
        BlockingZSet.blockingClientCount() == 0

        // test socket disconnect
        when:
        def socket = SocketInspectorTest.mockTcpSocket()
        def socket2 = SocketInspectorTest.mockTcpSocket(null, 46380)
        def asyncReply9 = new AsyncReply()
        def asyncReply10 = new AsyncReply()
        BlockingZSet.clearBlockingZSetPromisesForAllKeys()
        def oneWithSocket = new BlockingZSet.PromiseWithMinOrMaxAndCreatedTime(asyncReply9, socket, true, System.currentTimeMillis(), 0)
        def oneWithSocket2 = new BlockingZSet.PromiseWithMinOrMaxAndCreatedTime(asyncReply10, socket2, true, System.currentTimeMillis(), 0)
        BlockingZSet.addOne('yy', oneWithSocket)
        BlockingZSet.addOne('yy', oneWithSocket2)
        then:
        BlockingZSet.blockingKeyCount() == 1
        BlockingZSet.blockingClientCount() == 2

        when:
        BlockingZSet.removeBySocket(socket)
        eventloopCurrent.run()
        then:
        BlockingZSet.blockingClientCount() == 1

        when:
        BlockingZSet.removeBySocket(socket2)
        eventloopCurrent.run()
        then:
        BlockingZSet.blockingClientCount() == 0

        when: 'one waiter registered on two keys counts as one blocked client'
        BlockingZSet.clearBlockingZSetPromisesForAllKeys()
        def oneOnTwoKeys = new BlockingZSet.PromiseWithMinOrMaxAndCreatedTime(new AsyncReply(), null, true,
                System.currentTimeMillis(), 0)
        BlockingZSet.addOne('two-keys-a', oneOnTwoKeys)
        BlockingZSet.addOne('two-keys-b', oneOnTwoKeys)
        then:
        BlockingZSet.blockingClientCount() == 1
        BlockingZSet.blockingKeyCount() == 2

        when: 'the waiter is released from one key, the client is still blocked on the other one'
        BlockingZSet.removeOne('two-keys-a', oneOnTwoKeys)
        then:
        BlockingZSet.blockingClientCount() == 1
        BlockingZSet.blockingKeyCount() == 1

        when: 'the waiter is released from the last key'
        BlockingZSet.removeOne('two-keys-b', oneOnTwoKeys)
        then:
        BlockingZSet.blockingClientCount() == 0
        BlockingZSet.blockingKeyCount() == 0

        cleanup:
        BlockingZSet.clearBlockingZSetPromisesForAllKeys()
        localPersist.cleanUp()
    }

    def 'test on zset saved wakes the waiters'() {
        given:
        def eventloopCurrent = Eventloop.builder()
                .withCurrentThread()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        Thread.sleep(100)
        Eventloop[] eventloopArray = [eventloopCurrent]
        BlockingZSet.initBySlotWorkerEventloopArray(eventloopArray)

        final short slot = 0
        def localPersist = LocalPersist.instance
        LocalPersistTest.prepareLocalPersist()
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())

        def inMemoryGetSet = new InMemoryGetSet()
        def zGroup = new ZGroup(null, null, null)
        zGroup.byPassGetSet = inMemoryGetSet
        zGroup.from(BaseCommand.mockAGroup())

        when: 'a save without waiters stores the whole zset and notifies nobody'
        BlockingZSet.clearBlockingZSetPromisesForAllKeys()
        def slotA = BaseCommand.slot('a', (short) 1)
        def rzA = new RedisZSet()
        rzA.add(1.0, 'one')
        rzA.add(2.0, 'two')
        ZGroup.saveRedisZSet(rzA, slotA, zGroup, zGroup.dictMap)
        then:
        BlockingZSet.blockingClientCount() == 0
        def storedA = ZGroup.getRedisZSet(slotA, zGroup)
        storedA.size() == 2

        when: 'a save wakes a single member waiter with the lowest score'
        def asyncReply1 = new AsyncReply()
        def one1 = new BlockingZSet.PromiseWithMinOrMaxAndCreatedTime(asyncReply1, null, true, System.currentTimeMillis(), 0)
        BlockingZSet.addOne('b', one1)
        def slotB = BaseCommand.slot('b', (short) 1)
        def rzB = new RedisZSet()
        rzB.add(1.5, 'low')
        rzB.add(9.9, 'high')
        ZGroup.saveRedisZSet(rzB, slotB, zGroup, zGroup.dictMap)
        then:
        asyncReply1.isDone()
        def result1 = asyncReply1.future.getNow(null) as MultiBulkReply
        result1.replies.length == 3
        (result1.replies[0] as BulkReply).asString() == 'b'
        (result1.replies[1] as BulkReply).asString() == 'low'
        (result1.replies[2] as BulkReply).asString() == '1.5'
        BlockingZSet.blockingClientCount() == 0
        // the member the waiter popped is gone, the other one stays
        def storedB = ZGroup.getRedisZSet(slotB, zGroup)
        storedB.size() == 1
        storedB.contains('high')

        when: 'a max waiter gets the highest score'
        BlockingZSet.clearBlockingZSetPromisesForAllKeys()
        def asyncReply2 = new AsyncReply()
        def one2 = new BlockingZSet.PromiseWithMinOrMaxAndCreatedTime(asyncReply2, null, false, System.currentTimeMillis(), 0)
        BlockingZSet.addOne('c', one2)
        def slotC = BaseCommand.slot('c', (short) 1)
        def rzC = new RedisZSet()
        rzC.add(1.0, 'a')
        rzC.add(26.0, 'z')
        ZGroup.saveRedisZSet(rzC, slotC, zGroup, zGroup.dictMap)
        then:
        asyncReply2.isDone()
        ((asyncReply2.future.getNow(null) as MultiBulkReply).replies[1] as BulkReply).asString() == 'z'
        ((asyncReply2.future.getNow(null) as MultiBulkReply).replies[2] as BulkReply).asString() == '26'
        ZGroup.getRedisZSet(slotC, zGroup).size() == 1

        when: 'an mpop waiter pops up to mpopCount members and the rest stays stored'
        BlockingZSet.clearBlockingZSetPromisesForAllKeys()
        def asyncReply3 = new AsyncReply()
        def one3 = new BlockingZSet.PromiseWithMinOrMaxAndCreatedTime(asyncReply3, null, true, System.currentTimeMillis(), 2)
        BlockingZSet.addOne('d', one3)
        def slotD = BaseCommand.slot('d', (short) 1)
        def rzD = new RedisZSet()
        rzD.add(1.0, 'first')
        rzD.add(2.0, 'second')
        rzD.add(3.0, 'third')
        ZGroup.saveRedisZSet(rzD, slotD, zGroup, zGroup.dictMap)
        then:
        asyncReply3.isDone()
        def result3 = asyncReply3.future.getNow(null) as MultiBulkReply
        result3.replies.length == 2
        (result3.replies[0] as BulkReply).asString() == 'd'
        def inner3 = result3.replies[1] as MultiBulkReply
        inner3.replies.length == 2
        def firstPair = inner3.replies[0] as MultiBulkReply
        firstPair.replies.length == 2
        (firstPair.replies[0] as BulkReply).asString() == 'first'
        (firstPair.replies[1] as BulkReply).asString() == '1'
        def secondPair = inner3.replies[1] as MultiBulkReply
        secondPair.replies.length == 2
        (secondPair.replies[0] as BulkReply).asString() == 'second'
        (secondPair.replies[1] as BulkReply).asString() == '2'
        def storedD = ZGroup.getRedisZSet(slotD, zGroup)
        storedD.size() == 1
        storedD.contains('third')

        when: 'one save with a single member completes only the first waiter'
        BlockingZSet.clearBlockingZSetPromisesForAllKeys()
        def asyncReply4 = new AsyncReply()
        def asyncReply5 = new AsyncReply()
        def one4 = new BlockingZSet.PromiseWithMinOrMaxAndCreatedTime(asyncReply4, null, true, System.currentTimeMillis(), 0)
        def one5 = new BlockingZSet.PromiseWithMinOrMaxAndCreatedTime(asyncReply5, null, true, System.currentTimeMillis(), 0)
        BlockingZSet.addOne('e', one4)
        BlockingZSet.addOne('e', one5)
        def slotE = BaseCommand.slot('e', (short) 1)
        def rzE = new RedisZSet()
        rzE.add(7.7, 'only')
        ZGroup.saveRedisZSet(rzE, slotE, zGroup, zGroup.dictMap)
        then:
        asyncReply4.isDone()
        !asyncReply5.isDone()
        ((asyncReply4.future.getNow(null) as MultiBulkReply).replies[1] as BulkReply).asString() == 'only'
        // the zset was drained by the first waiter
        ZGroup.getRedisZSet(slotE, zGroup) == null

        when: 'a stale waiter that already lost the delivery race is skipped and removed'
        BlockingZSet.clearBlockingZSetPromisesForAllKeys()
        def staleAsyncReply = new AsyncReply()
        def staleOne = new BlockingZSet.PromiseWithMinOrMaxAndCreatedTime(staleAsyncReply, null, true, System.currentTimeMillis(), 0)
        staleOne.tryMarkDelivered()
        BlockingZSet.addOne('f', staleOne)
        def slotF = BaseCommand.slot('f', (short) 1)
        def rzF = new RedisZSet()
        rzF.add(1.0, 'keep')
        ZGroup.saveRedisZSet(rzF, slotF, zGroup, zGroup.dictMap)
        then:
        !staleAsyncReply.isDone()
        BlockingZSet.blockingClientCount() == 0
        // nobody popped, the member stays stored
        ZGroup.getRedisZSet(slotF, zGroup).size() == 1

        when: 'saving an empty zset removes the key and never wakes anybody'
        BlockingZSet.clearBlockingZSetPromisesForAllKeys()
        def asyncReply6 = new AsyncReply()
        def one6 = new BlockingZSet.PromiseWithMinOrMaxAndCreatedTime(asyncReply6, null, true, System.currentTimeMillis(), 0)
        BlockingZSet.addOne('g', one6)
        def slotG = BaseCommand.slot('g', (short) 1)
        ZGroup.saveRedisZSet(new RedisZSet(), slotG, zGroup, zGroup.dictMap)
        then:
        !asyncReply6.isDone()
        ZGroup.getRedisZSet(slotG, zGroup) == null

        when: 'a waiter whose reply is already done is dropped as stale'
        BlockingZSet.clearBlockingZSetPromisesForAllKeys()
        def doneAsyncReply = new AsyncReply()
        doneAsyncReply.complete(NilReply.INSTANCE)
        def doneOne = new BlockingZSet.PromiseWithMinOrMaxAndCreatedTime(doneAsyncReply, null, true, System.currentTimeMillis(), 0)
        BlockingZSet.addOne('h', doneOne)
        def slotH = BaseCommand.slot('h', (short) 1)
        def rzH = new RedisZSet()
        rzH.add(1.0, 'stays')
        ZGroup.saveRedisZSet(rzH, slotH, zGroup, zGroup.dictMap)
        then:
        BlockingZSet.blockingClientCount() == 0
        ZGroup.getRedisZSet(slotH, zGroup).size() == 1

        cleanup:
        BlockingZSet.clearBlockingZSetPromisesForAllKeys()
        localPersist.cleanUp()
    }

    def 'test concurrent multi thread wakeup race completes async reply exactly once'() {
        given:
        int threadCount = 8
        def asyncReply = new AsyncReply()
        def one = new BlockingZSet.PromiseWithMinOrMaxAndCreatedTime(asyncReply, null, true, System.currentTimeMillis(), 0)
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

    def 'test lost complete does not persist popped zset members'() {
        given:
        def eventloopCurrent = Eventloop.builder()
                .withCurrentThread()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        Thread.sleep(100)
        Eventloop[] eventloopArray = [eventloopCurrent]
        BlockingZSet.initBySlotWorkerEventloopArray(eventloopArray)

        final short slot = 0
        def localPersist = LocalPersist.instance
        LocalPersistTest.prepareLocalPersist()
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())

        def putCount = new AtomicInteger()
        AsyncReply activeForeignReply = null
        def hookedStore = new InMemoryGetSet() {
            @Override
            OneSlot.BufOrCompressedValue getBuf(short s, String key, int bucketIndex, long keyHash) {
                if (activeForeignReply != null && !activeForeignReply.isDone()) {
                    activeForeignReply.complete(NilReply.INSTANCE)
                }
                return super.getBuf(s, key, bucketIndex, keyHash)
            }

            @Override
            void put(short s, String key, int bucketIndex, CompressedValue cv) {
                putCount.incrementAndGet()
                super.put(s, key, bucketIndex, cv)
            }
        }
        def zGroup = new ZGroup(null, null, null)
        zGroup.byPassGetSet = hookedStore
        zGroup.from(BaseCommand.mockAGroup())

        when: 'single-pop waiter loses complete race during completeIfZSetNotEmpty, storage is untouched'
        BlockingZSet.clearBlockingZSetPromisesForAllKeys()
        def slotSingle = BaseCommand.slot('zlost-single', (short) 1)
        def rzSingle = new RedisZSet()
        rzSingle.add(1.0, 'm1')
        rzSingle.add(2.0, 'm2')
        ZGroup.saveRedisZSet(rzSingle, slotSingle, zGroup, zGroup.dictMap)
        putCount.set(0)

        def lostSingleReply = new AsyncReply()
        activeForeignReply = lostSingleReply
        def lostSingleOne = new BlockingZSet.PromiseWithMinOrMaxAndCreatedTime(lostSingleReply, null, true, System.currentTimeMillis(), 0)
        BlockingZSet.addOne('zlost-single', lostSingleOne)
        def singleWon = BlockingZSet.completeIfZSetNotEmpty(slotSingle, 'zlost-single'.bytes, zGroup, zGroup.dictMap, lostSingleOne)
        activeForeignReply = null
        then:
        !singleWon
        putCount.get() == 0
        lostSingleReply.future.getNow(null) == NilReply.INSTANCE
        ZGroup.getRedisZSet(slotSingle, zGroup).size() == 2

        when: 'mpop waiter loses complete race during completeIfZSetNotEmpty, storage is untouched'
        BlockingZSet.clearBlockingZSetPromisesForAllKeys()
        def slotMpop = BaseCommand.slot('zlost-mpop', (short) 1)
        def rzMpop = new RedisZSet()
        rzMpop.add(1.0, 'a')
        rzMpop.add(2.0, 'b')
        ZGroup.saveRedisZSet(rzMpop, slotMpop, zGroup, zGroup.dictMap)
        putCount.set(0)

        def lostMpopReply = new AsyncReply()
        activeForeignReply = lostMpopReply
        def lostMpopOne = new BlockingZSet.PromiseWithMinOrMaxAndCreatedTime(lostMpopReply, null, true, System.currentTimeMillis(), 2)
        BlockingZSet.addOne('zlost-mpop', lostMpopOne)
        def mpopWon = BlockingZSet.completeIfZSetNotEmpty(slotMpop, 'zlost-mpop'.bytes, zGroup, zGroup.dictMap, lostMpopOne)
        activeForeignReply = null
        then:
        !mpopWon
        putCount.get() == 0
        lostMpopReply.future.getNow(null) == NilReply.INSTANCE
        ZGroup.getRedisZSet(slotMpop, zGroup).size() == 2

        cleanup:
        BlockingZSet.clearBlockingZSetPromisesForAllKeys()
        localPersist.cleanUp()
    }

    def 'test remove by socket marks waiter delivered so queued wake up does not pop zset members'() {
        given:
        def eventloopCurrent = Eventloop.builder()
                .withCurrentThread()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        Eventloop[] eventloopArray = [eventloopCurrent]
        BlockingZSet.initBySlotWorkerEventloopArray(eventloopArray)

        final short slot = 0
        def localPersist = LocalPersist.instance
        LocalPersistTest.prepareLocalPersist()
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())

        def inMemoryGetSet = new InMemoryGetSet()
        def zGroup = new ZGroup(null, null, null)
        zGroup.byPassGetSet = inMemoryGetSet
        zGroup.from(BaseCommand.mockAGroup())

        def slotKey = BaseCommand.slot('zdisconnect-key', (short) 1)
        def rz = new RedisZSet()
        rz.add(1.0, 'm1')
        ZGroup.saveRedisZSet(rz, slotKey, zGroup, zGroup.dictMap)

        def socket = SocketInspectorTest.mockTcpSocket()
        def reply = new AsyncReply()
        def waiter = new BlockingZSet.PromiseWithMinOrMaxAndCreatedTime(reply, socket, true, System.currentTimeMillis(), 0)
        BlockingZSet.addOne('zdisconnect-key', waiter)

        when: 'socket disconnects before a queued wake-up runs'
        BlockingZSet.removeBySocket(socket)
        eventloopCurrent.run()
        def won = BlockingZSet.completeIfZSetNotEmpty(slotKey, 'zdisconnect-key'.bytes, zGroup, zGroup.dictMap, waiter)

        then:
        BlockingZSet.blockingClientCount() == 0
        BlockingZSet.blockingKeyCount() == 0
        !won
        !waiter.tryMarkDelivered()
        ZGroup.getRedisZSet(slotKey, zGroup).size() == 1

        cleanup:
        BlockingZSet.clearBlockingZSetPromisesForAllKeys()
        localPersist.cleanUp()
    }

    def 'test inner add one throws on a foreign thread'() {
        given: 'one inner per slot worker, bound on the slot worker loop thread'
        def slotWorker = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        slotWorker.keepAlive(true)
        Thread.start { slotWorker.run() }
        Thread.sleep(200)
        BlockingZSet.initBySlotWorkerEventloopArray([slotWorker] as Eventloop[])

        and: 'a waiter registered through the public static entry point on the owner loop'
        def registered = new CountDownLatch(1)
        slotWorker.execute {
            def one = new BlockingZSet.PromiseWithMinOrMaxAndCreatedTime(new AsyncReply(), null, true, System.currentTimeMillis(), 0)
            BlockingZSet.addOne('key_a', one)
            registered.countDown()
        }
        assert registered.await(2, TimeUnit.SECONDS)

        when: 'the same static entry point runs on the test thread, which is not a slot worker'
        def foreign = new BlockingZSet.PromiseWithMinOrMaxAndCreatedTime(new AsyncReply(), null, true, System.currentTimeMillis(), 0)
        BlockingZSet.addOne('key_b', foreign)

        then:
        thrown(OwnershipViolationException)

        cleanup:
        BlockingZSet.clearBlockingZSetPromisesForAllKeys()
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
        BlockingZSet.initBySlotWorkerEventloopArray([slotWorker] as Eventloop[])

        when: 'a foreign thread removes by socket'
        BlockingZSet.removeBySocket(null)

        then:
        noExceptionThrown()

        cleanup:
        BlockingZSet.clearBlockingZSetPromisesForAllKeys()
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
        def inner = new BlockingZSet.Inner(owner)
        def one = new BlockingZSet.PromiseWithMinOrMaxAndCreatedTime(new AsyncReply(), null, true, System.currentTimeMillis(), 0)

        when:
        inner.addOne('key_a', one)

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
        def inner = new BlockingZSet.Inner(owner)
        def one = new BlockingZSet.PromiseWithMinOrMaxAndCreatedTime(new AsyncReply(), null, true, System.currentTimeMillis(), 0)

        when:
        inner.addOne('key_a', one)
        def notRegistered = new BlockingZSet.PromiseWithMinOrMaxAndCreatedTime(new AsyncReply(), null, true, System.currentTimeMillis(), 0)
        inner.removeOne('key_a', notRegistered)
        inner.removeOne('key_a', one)

        then:
        noExceptionThrown()

        cleanup:
        ShardOwner.unbindForTest()
        BlockingZSet.clearBlockingZSetPromisesForAllKeys()
    }

    def 'test blocking zset runs on two bound workers'() {
        given: 'a fresh 2-worker harness'
        def harness = new MultiWorkerTestHarness(2, (short) 4)
        def localPersist = LocalPersist.instance
        harness.assertEverySlotBound()
        def key = harness.keyForWorker(1, 'bz')
        def s = BaseCommand.slot(key, (short) 4)
        def one = new BlockingZSet.PromiseWithMinOrMaxAndCreatedTime(
                new AsyncReply(), null, true, System.currentTimeMillis(), 0, [s])
        harness.runOnKeyOwner(key) { BlockingZSet.addOne(key, one) }

        expect: 'the waiter really is registered, so the post-condition cannot pass vacuously'
        BlockingZSet.blockingClientCount() == 1

        when: 'removeEverywhere is called on a worker that does not own the registered key'
        def before = MultiWorkerTestHarness.handoffCount()
        harness.runOnWorker(0) { BlockingZSet.removeEverywhere(one) }

        then: 'a cross-slot SlotHub hand-off really was dispatched'
        MultiWorkerTestHarness.handoffCount() > before

        and: 'the waiter is gone: Inner.removeOne only runs on the owner, and it owns the allWaiters set'
        MultiWorkerTestHarness.awaitTrue { BlockingZSet.blockingClientCount() == 0 }

        and: 'the two slot owners are on pairwise distinct threads'
        harness.owners.collect { it.ownerThreadId() }.toSet().size() == 2

        cleanup:
        harness.stop()
    }
}
