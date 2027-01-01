package io.velo

import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.AtomicReference

import spock.lang.Specification

class ShardOwnerTest extends Specification {

    def 'test check passes on the owner thread'() {
        given:
        def owner = new ShardOwner(0, null)
        ShardOwner.bindOnWorkerThread(owner)

        when:
        owner.check('ShardOwnerTest')

        then:
        noExceptionThrown()
        owner.isOwnerThread()

        cleanup:
        ShardOwner.unbindForTest()
    }

    def 'test check throws on a foreign thread'() {
        given:
        def owner = new ShardOwner(1, null)
        def thread = Thread.start { ShardOwner.bindOnWorkerThread(owner) }
        thread.join()

        when:
        owner.check('ShardOwnerTest')

        then:
        def e = thrown(OwnershipViolationException)
        e.getWhat() == 'ShardOwnerTest'
        e.getWorkerId() == 1
        e.getOwnerThreadId() != Thread.currentThread().threadId()
        e.getCurrentThreadId() == Thread.currentThread().threadId()

        cleanup:
        ShardOwner.unbindForTest()
    }

    def 'test check throws when the owner is not bound'() {
        given:
        def owner = new ShardOwner(2, null)

        when:
        owner.check('ShardOwnerTest')

        then:
        def e = thrown(OwnershipViolationException)
        !owner.isBound()
        e.getWorkerId() == 2
        e.getOwnerThreadId() == -1
    }

    def 'test current is per thread'() {
        given:
        def owner = new ShardOwner(3, null)
        def seenInThread = new AtomicReference<ShardOwner>()
        def thread = Thread.start {
            ShardOwner.bindOnWorkerThread(owner)
            seenInThread.set(ShardOwner.current())
        }
        thread.join()

        expect:
        seenInThread.get().is(owner)
        ShardOwner.current() == null
    }

    def 'test bind for test rebinds to the calling thread'() {
        given:
        def owner = new ShardOwner(4, null)
        def thread = Thread.start { ShardOwner.bindOnWorkerThread(owner) }
        thread.join()
        !owner.isOwnerThread()

        when:
        owner.bindForTest()

        then:
        owner.isOwnerThread()
        ShardOwner.current().is(owner)

        cleanup:
        ShardOwner.unbindForTest()
    }

    def 'test unbind for test clears current'() {
        given:
        def owner = new ShardOwner(5, null)
        def beforeUnbind = new AtomicReference<ShardOwner>()
        def afterUnbind = new AtomicReference<ShardOwner>()
        def thread = Thread.start {
            ShardOwner.bindOnWorkerThread(owner)
            beforeUnbind.set(ShardOwner.current())
            ShardOwner.unbindForTest()
            afterUnbind.set(ShardOwner.current())
        }
        thread.join()

        expect:
        beforeUnbind.get().is(owner)
        afterUnbind.get() == null
    }

    def 'test for test thread id does not bind current'() {
        given:
        ShardOwner.unbindForTest()

        expect: 'no owner bound on the spec thread'
        ShardOwner.current() == null

        when: 'test-only owners are created for this thread'
        def owner = ShardOwner.forTestThreadId(3, Thread.currentThread().threadId())
        def bound = new ShardOwner(4, null)
        bound.bindForTestThreadId(Thread.currentThread().threadId())

        then: 'both treat this thread as their owner, and neither bound CURRENT'
        owner.isOwnerThread()
        owner.workerId() == 3
        bound.isOwnerThread()
        ShardOwner.current() == null

        cleanup:
        ShardOwner.unbindForTest()
    }

    def 'test for current thread does not bind current'() {
        given:
        ShardOwner.unbindForTest()

        expect:
        ShardOwner.current() == null

        when:
        def owner = ShardOwner.forCurrentThread(5)

        then:
        owner.isOwnerThread()
        owner.workerId() == 5
        ShardOwner.current() == null

        cleanup:
        ShardOwner.unbindForTest()
    }

    def 'test accessors'() {
        given:
        def unbound = new ShardOwner(6, null)

        expect:
        unbound.workerId() == 6
        unbound.eventloop() == null
        unbound.ownerThreadId() == -1
        !unbound.isBound()

        when:
        unbound.bindForTestThreadId(42L)

        then:
        unbound.isBound()
        unbound.ownerThreadId() == 42L
    }

    def 'test current across concurrent multi shard workers and unbound thread'() {
        given:
        int workerCount = 8
        def startLatch = new CountDownLatch(1)
        def boundLatch = new CountDownLatch(workerCount)
        def errors = new AtomicReference<Throwable>()
        def owners = (0..<workerCount).collect { new ShardOwner(it, null) }
        def threads = (0..<workerCount).collect { int idx ->
            Thread.start {
                try {
                    ShardOwner.bindOnWorkerThread(owners[idx])
                    boundLatch.countDown()
                    startLatch.await()
                    for (int i = 0; i < 1000; i++) {
                        def cur = ShardOwner.current()
                        if (cur == null || !cur.is(owners[idx]) || cur.workerId() != idx) {
                            throw new AssertionError("expected worker ${idx}, got ${cur?.workerId()}")
                        }
                    }
                } catch (Throwable t) {
                    errors.compareAndSet(null, t)
                } finally {
                    ShardOwner.unbindForTest()
                }
            }
        }
        boundLatch.await()
        def unboundSeen = ShardOwner.current()
        startLatch.countDown()
        threads.each { it.join() }

        expect:
        unboundSeen == null
        errors.get() == null
        ShardOwner.current() == null
    }
}
