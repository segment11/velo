package io.velo.task

import io.activej.eventloop.Eventloop
import io.activej.reactor.schedule.ScheduledPriorityQueue
import io.velo.RequestHandler
import io.velo.persist.Consts
import io.velo.persist.OneSlot
import spock.lang.Specification

import java.lang.reflect.Modifier
import java.time.Duration
import java.util.concurrent.CyclicBarrier
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference

class TaskRunnableTest extends Specification {
    def 'test scheduler fields published to foreign threads are volatile'() {
        expect: 'the write-once scheduler references must be published safely to the other threads'
        Modifier.isVolatile(TaskRunnable.getDeclaredField('slotWorkerEventloop').modifiers)
        Modifier.isVolatile(TaskRunnable.getDeclaredField('requestHandler').modifiers)
    }

    def 'test delay run task'() {
        given:
        final short slot = 0
        def oneSlot = new OneSlot(slot, Consts.slotDir, null, null)
        oneSlot.taskChain.add(new TaskChainTest.Task1())

        OneSlot[] oneSlots = new OneSlot[1]
        oneSlots[0] = oneSlot

        and:
        def taskRunnable = new TaskRunnable((byte) 0, (byte) 1)
        taskRunnable.chargeOneSlots(oneSlots)
        taskRunnable.startDone(true)

        def eventloop = Eventloop.builder()
                .withThreadName('test-task-runnable')
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        eventloop.keepAlive(true)

        taskRunnable.slotWorkerEventloop = eventloop
        taskRunnable.requestHandler = null

        when:
        Thread.start {
            Thread.currentThread().sleep(1000 * 2)
            taskRunnable.stop()
            Thread.currentThread().sleep(1000 * 2)
            eventloop.breakEventloop()
        }

        taskRunnable.run()
        eventloop.run()

        then:
        1 == 1
    }

    def 'test some branches'() {
        given:
        final short slot = 0
        def oneSlot = new OneSlot(slot, Consts.slotDir, null, null)
        oneSlot.taskChain.add(new TaskChainTest.Task1())
        def oneSlot2 = new OneSlot((byte) 1, Consts.slotDir, null, null)
        oneSlot2.taskChain.add(new TaskChainTest.Task1())


        OneSlot[] oneSlots = new OneSlot[2]
        oneSlots[0] = oneSlot
        oneSlots[1] = oneSlot2

        and:
        def taskRunnable = new TaskRunnable((byte) 0, (byte) 2)
        taskRunnable.chargeOneSlots(oneSlots)

        expect:
        taskRunnable.oneSlots.size() == 1

        when:
        taskRunnable.stop()
        taskRunnable.run()

        then:
        1 == 1
    }

    def 'test removeOneSlot'() {
        given:
        def oneSlot = new OneSlot((short) 0, Consts.slotDir, null, null)
        OneSlot[] oneSlots = [oneSlot] as OneSlot[]
        def taskRunnable = new TaskRunnable((byte) 0, (byte) 1)
        taskRunnable.chargeOneSlots(oneSlots)

        expect:
        taskRunnable.oneSlots.size() == 1

        when: 'a shed slot is unregistered so doTask stops driving it'
        taskRunnable.removeOneSlot(oneSlot)

        then:
        taskRunnable.oneSlots.isEmpty()

        when: 'removing again is an idempotent no-op'
        taskRunnable.removeOneSlot(oneSlot)

        then:
        taskRunnable.oneSlots.isEmpty()
    }

    def 'test scheduler keeps running after a slot doTask throws'() {
        given:
        // a slot whose doTask throws on the first tick, then just counts subsequent ticks
        def callCount = new AtomicInteger()
        def oneSlot = new OneSlot((short) 0) {
            @Override
            void doTask(long loopCount) {
                if (callCount.getAndIncrement() == 0) {
                    throw new RuntimeException('boom first tick')
                }
            }
        }
        OneSlot[] oneSlots = [oneSlot] as OneSlot[]

        and:
        def taskRunnable = new TaskRunnable((byte) 0, (byte) 1)
        taskRunnable.chargeOneSlots(oneSlots)
        taskRunnable.startDone(true)

        def eventloop = Eventloop.builder()
                .withThreadName('test-task-reschedule-after-throw')
                .withIdleInterval(Duration.ofMillis(10))
                .build()
        eventloop.keepAlive(true)
        taskRunnable.slotWorkerEventloop = eventloop
        taskRunnable.requestHandler = null

        when:
        Thread.start {
            Thread.currentThread().sleep(1000)
            taskRunnable.stop()
            Thread.currentThread().sleep(500)
            eventloop.breakEventloop()
        }
        // first run() tick throws inside doTask; the loop must catch it and keep rescheduling
        taskRunnable.run()
        eventloop.run()

        then:
        // first tick threw; if the loop kept rescheduling, doTask ran many more times
        callCount.get() > 1
    }

    def 'test scheduler keeps running after a slot doTask throws an Error'() {
        given:
        // a slot whose doTask throws an Error (not an Exception) on the first tick
        def callCount = new AtomicInteger()
        def oneSlot = new OneSlot((short) 0) {
            @Override
            void doTask(long loopCount) {
                if (callCount.getAndIncrement() == 0) {
                    throw new Error('boom first tick')
                }
            }
        }
        OneSlot[] oneSlots = [oneSlot] as OneSlot[]

        and:
        def taskRunnable = new TaskRunnable((byte) 0, (byte) 1)
        taskRunnable.chargeOneSlots(oneSlots)
        taskRunnable.startDone(true)

        def eventloop = Eventloop.builder()
                .withThreadName('test-task-reschedule-after-error')
                .withIdleInterval(Duration.ofMillis(10))
                .build()
        eventloop.keepAlive(true)
        taskRunnable.slotWorkerEventloop = eventloop
        taskRunnable.requestHandler = null

        when: 'the first run() tick throws an Error inside doTask'
        def escaped = null
        try {
            taskRunnable.run()
        } catch (Throwable t) {
            escaped = t
        }

        then: 'the Error must not escape the scheduler guard'
        escaped == null

        when: 'the eventloop keeps running for 1s'
        def stopper = Thread.start {
            Thread.currentThread().sleep(1000)
            taskRunnable.stop()
            Thread.currentThread().sleep(500)
            eventloop.breakEventloop()
        }
        eventloop.run()
        stopper.join()

        then: 'the scheduler kept rescheduling: doTask ran many more times'
        callCount.get() > 1
    }

    def 'test arm from a foreign thread does not mutate the reactor scheduled queue'() {
        given:
        def eventloop = Eventloop.builder()
                .withThreadName('test-task-arm-foreign-thread')
                .withIdleInterval(Duration.ofMillis(10))
                .build()
        eventloop.keepAlive(true)

        def taskRunnable = new TaskRunnable((byte) 0, (byte) 1)
        taskRunnable.slotWorkerEventloop = eventloop

        when: 'the scheduler is armed from this thread, which is not the reactor thread'
        taskRunnable.arm(1000L)

        then: 'the reactor scheduled queue is untouched: the arming was handed over to the reactor thread'
        reactorScheduledTaskCount(eventloop) == 0
    }

    def 'test arm from a foreign thread runs the slot task on the reactor thread'() {
        given:
        def tickThread = new AtomicReference<Thread>()
        def oneSlot = new OneSlot((short) 0) {
            @Override
            void doTask(long loopCount) {
                tickThread.compareAndSet(null, Thread.currentThread())
            }
        }
        OneSlot[] oneSlots = [oneSlot] as OneSlot[]

        def taskRunnable = new TaskRunnable((byte) 0, (byte) 1)
        taskRunnable.chargeOneSlots(oneSlots)
        taskRunnable.startDone(true)

        def eventloop = Eventloop.builder()
                .withThreadName('test-task-arm-tick-thread')
                .withIdleInterval(Duration.ofMillis(10))
                .build()
        eventloop.keepAlive(true)
        taskRunnable.slotWorkerEventloop = eventloop

        and: 'the reactor runs on its own thread'
        var loopThread = new Thread({ eventloop.run() }, 'test-task-arm-reactor')
        loopThread.start()

        when: 'the scheduler is armed from this thread, which is not the reactor thread'
        taskRunnable.arm(0L)

        and: 'the reactor runs for a while'
        Thread.sleep(1000)
        taskRunnable.stop()
        Thread.sleep(200)
        eventloop.breakEventloop()
        loopThread.join(3000)

        then: 'the slot task ran on the reactor thread that owns the scheduler'
        tickThread.get() != null
        tickThread.get() == loopThread
    }

    def 'test many cross thread armings do not corrupt the reactor'() {
        given:
        def eventloop = Eventloop.builder()
                .withThreadName('test-task-arm-stress')
                .withIdleInterval(Duration.ofMillis(1))
                .build()
        eventloop.keepAlive(true)

        def loopFailure = new AtomicReference<Throwable>()
        var loopThread = new Thread({
            try {
                eventloop.run()
            } catch (Throwable t) {
                loopFailure.set(t)
            }
        }, 'test-task-arm-stress-loop')
        loopThread.start()

        def taskRunnable = new TaskRunnable((byte) 0, (byte) 1)
        taskRunnable.slotWorkerEventloop = eventloop
        taskRunnable.startDone(true)
        // the armed ticks must not re-arm, otherwise the scheduler would keep the reactor busy
        // forever instead of stressing the arming itself
        taskRunnable.stop()

        when: 'the scheduler is armed many times from this foreign thread'
        def armFailure = null
        try {
            for (int i = 0; i < 200000; i++) {
                taskRunnable.arm(0L)
            }
        } catch (Throwable t) {
            armFailure = t
        }
        Thread.sleep(500)

        then: 'no exception escaped in the arming thread'
        armFailure == null

        and: 'the reactor thread is still alive: the scheduled queue was not corrupted'
        loopThread.isAlive()
        loopFailure.get() == null

        cleanup:
        eventloop.breakEventloop()
        loopThread.join(3000)
    }

    /**
     * The count of tasks in the ActiveJ reactor's scheduled queue. The queue is private in
     * ActiveJ and has no public accessor, so explicit Java reflection is used to observe whether
     * a foreign thread mutated it.
     */
    private static int reactorScheduledTaskCount(Eventloop eventloop) {
        var field = Eventloop.getDeclaredField('scheduledTasks')
        field.setAccessible(true)
        return ((ScheduledPriorityQueue) field.get(eventloop)).size()
    }

    def 'test chargeOneSlots skips null entries'() {
        given:
        // a sparse OneSlot[] where slot 1 is null (uninitialized, as in cluster lazy init)
        def oneSlot = new OneSlot((short) 0, Consts.slotDir, null, null)
        OneSlot[] oneSlots = [oneSlot, null] as OneSlot[]

        and:
        def taskRunnable = new TaskRunnable((byte) 0, (byte) 1)

        when:
        taskRunnable.chargeOneSlots(oneSlots)

        then:
        taskRunnable.oneSlots.size() == 1
        taskRunnable.oneSlots.contains(oneSlot)
    }

    def 'test addOneSlotIfCharged routes to owning worker and is idempotent'() {        given:
        // slotWorkers=2: slot 0 -> worker 0, slot 1 -> worker 1, slot 3 -> worker 1
        def worker0 = new TaskRunnable((byte) 0, (byte) 2)
        def worker1 = new TaskRunnable((byte) 1, (byte) 2)
        def oneSlot0 = new OneSlot((short) 0, Consts.slotDir, null, null)
        def oneSlot1 = new OneSlot((short) 1, Consts.slotDir, null, null)

        when:
        // lazy registration of slot 1 (simulating setslot init from a different worker context)
        worker1.addOneSlotIfCharged(oneSlot1)
        // idempotent: same slot is not added twice
        worker1.addOneSlotIfCharged(oneSlot1)
        // slot 0 is not owned by worker 1, must be rejected
        worker1.addOneSlotIfCharged(oneSlot0)

        then:
        worker1.oneSlots.size() == 1
        worker1.oneSlots.contains(oneSlot1)
        !worker1.oneSlots.contains(oneSlot0)
        worker0.oneSlots.isEmpty()

        when:
        // concurrent mutation from another thread while iterating must not throw (CopyOnWriteArrayList)
        def t = Thread.start {
            worker1.addOneSlotIfCharged(new OneSlot((short) 3, Consts.slotDir, null, null))
        }
        def snapshot = []
        for (var s : worker1.oneSlots) {
            snapshot.add(s)
        }
        t.join()

        then:
        noExceptionThrown()
        worker1.oneSlots.size() == 2
    }

    def 'test chargeOneSlots and addOneSlotIfCharged bind slot before publishing to oneSlots'() {
        given:
        def eventloop = Eventloop.builder()
                .withThreadName('test-task-bind-before-publish')
                .withIdleInterval(Duration.ofMillis(10))
                .build()
        def taskRunnable = new TaskRunnable((byte) 0, (byte) 1)
        taskRunnable.slotWorkerEventloop = eventloop

        def chargePublishedBeforeEventloop = new AtomicReference<Boolean>()
        def chargePublishedBeforeHandler = new AtomicReference<Boolean>()
        def slot0 = new OneSlot((short) 0) {
            @Override
            void setSlotWorkerEventloop(Eventloop loop) {
                chargePublishedBeforeEventloop.set(taskRunnable.oneSlots.contains(this))
                super.setSlotWorkerEventloop(loop)
            }

            @Override
            void setRequestHandler(RequestHandler handler) {
                chargePublishedBeforeHandler.set(taskRunnable.oneSlots.contains(this))
                super.setRequestHandler(handler)
            }
        }

        def lazyPublishedBeforeEventloop = new AtomicReference<Boolean>()
        def lazyPublishedBeforeHandler = new AtomicReference<Boolean>()
        def slot1 = new OneSlot((short) 1) {
            @Override
            void setSlotWorkerEventloop(Eventloop loop) {
                lazyPublishedBeforeEventloop.set(taskRunnable.oneSlots.contains(this))
                super.setSlotWorkerEventloop(loop)
            }

            @Override
            void setRequestHandler(RequestHandler handler) {
                lazyPublishedBeforeHandler.set(taskRunnable.oneSlots.contains(this))
                super.setRequestHandler(handler)
            }
        }

        when:
        taskRunnable.chargeOneSlots([slot0] as OneSlot[])
        taskRunnable.addOneSlotIfCharged(slot1)

        then: 'both setters run before the slot becomes visible in the CopyOnWriteArrayList'
        chargePublishedBeforeEventloop.get() == false
        chargePublishedBeforeHandler.get() == false
        lazyPublishedBeforeEventloop.get() == false
        lazyPublishedBeforeHandler.get() == false
        taskRunnable.oneSlots.contains(slot0)
        taskRunnable.oneSlots.contains(slot1)
    }

    def 'test addOneSlotIfCharged prevents duplicate registration under concurrency'() {
        given:
        def taskRunnable = new TaskRunnable((byte) 0, (byte) 1)
        def barrier = new CyclicBarrier(2)
        def slot0 = new OneSlot((short) 0) {
            @Override
            void setSlotWorkerEventloop(Eventloop loop) {
                // Hold both callers after the contains() check and before list insertion
                barrier.await(2, TimeUnit.SECONDS)
                super.setSlotWorkerEventloop(loop)
            }
        }

        when:
        def t1 = Thread.start { taskRunnable.addOneSlotIfCharged(slot0) }
        def t2 = Thread.start { taskRunnable.addOneSlotIfCharged(slot0) }
        t1.join(5000)
        t2.join(5000)

        then:
        taskRunnable.oneSlots.size() == 1
        taskRunnable.oneSlots.contains(slot0)
    }
}
