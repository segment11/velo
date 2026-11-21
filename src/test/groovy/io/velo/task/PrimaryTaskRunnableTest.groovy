package io.velo.task

import io.activej.eventloop.Eventloop
import io.activej.reactor.schedule.ScheduledPriorityQueue
import spock.lang.Specification

import java.time.Duration
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference

class PrimaryTaskRunnableTest extends Specification {
    def 'test stopped runnable does not execute task callback'() {
        given:
        def callCount = new AtomicInteger()
        def primaryTaskRunnable = new PrimaryTaskRunnable((i) -> {
            callCount.incrementAndGet()
        })

        when:
        primaryTaskRunnable.stop()
        primaryTaskRunnable.run()

        then:
        callCount.get() == 0
    }

    def 'test run'() {
        given:
        def primaryTaskRunnable = new PrimaryTaskRunnable((i) -> {
            println i
        })

        and:
        def eventloop = Eventloop.builder()
                .withThreadName('test-primary-task-runnable')
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        eventloop.keepAlive(true)

        primaryTaskRunnable.primaryEventloop = eventloop

        when:
        Thread.start {
            Thread.currentThread().sleep(1000 * 2)
            primaryTaskRunnable.stop()
            Thread.currentThread().sleep(1000 * 2)
            eventloop.breakEventloop()
        }

        primaryTaskRunnable.run()
        eventloop.run()

        then:
        1 == 1
    }

    def 'test scheduler keeps running after the task callback throws'() {
        given:
        def callCount = new AtomicInteger()
        def primaryTaskRunnable = new PrimaryTaskRunnable((i) -> {
            if (callCount.getAndIncrement() == 0) {
                throw new RuntimeException('boom first tick')
            }
        })

        and:
        def eventloop = Eventloop.builder()
                .withThreadName('test-primary-reschedule-after-throw')
                .withIdleInterval(Duration.ofMillis(10))
                .build()
        eventloop.keepAlive(true)
        primaryTaskRunnable.primaryEventloop = eventloop

        when:
        Thread.start {
            Thread.currentThread().sleep(1000 * 2)
            primaryTaskRunnable.stop()
            Thread.currentThread().sleep(500)
            eventloop.breakEventloop()
        }
        // first run() tick throws inside the callback; the loop must catch it and keep rescheduling
        primaryTaskRunnable.run()
        eventloop.run()

        then:
        // first tick threw; if the loop kept rescheduling (1s interval), the callback ran again
        callCount.get() > 1
    }

    def 'test scheduler keeps running after the task callback throws an Error'() {
        given:
        def callCount = new AtomicInteger()
        def primaryTaskRunnable = new PrimaryTaskRunnable((i) -> {
            if (callCount.getAndIncrement() == 0) {
                throw new Error('boom first tick')
            }
        })

        and:
        def eventloop = Eventloop.builder()
                .withThreadName('test-primary-reschedule-after-error')
                .withIdleInterval(Duration.ofMillis(10))
                .build()
        eventloop.keepAlive(true)
        primaryTaskRunnable.primaryEventloop = eventloop

        when: 'the first run() tick throws an Error inside the callback'
        def escaped = null
        try {
            primaryTaskRunnable.run()
        } catch (Throwable t) {
            escaped = t
        }

        then: 'the Error must not escape the scheduler guard'
        escaped == null

        when: 'the eventloop keeps running for 1.5s'
        def stopper = Thread.start {
            Thread.currentThread().sleep(1500)
            primaryTaskRunnable.stop()
            Thread.currentThread().sleep(500)
            eventloop.breakEventloop()
        }
        eventloop.run()
        stopper.join()

        then: 'the scheduler kept rescheduling: the callback ran again'
        callCount.get() > 1
    }

    def 'test arm from a foreign thread does not mutate the reactor scheduled queue'() {
        given:
        def eventloop = Eventloop.builder()
                .withThreadName('test-primary-arm-foreign-thread')
                .withIdleInterval(Duration.ofMillis(10))
                .build()
        eventloop.keepAlive(true)

        def primaryTaskRunnable = new PrimaryTaskRunnable((i) -> {
        })
        primaryTaskRunnable.primaryEventloop = eventloop

        when: 'the scheduler is armed from this thread, which is not the reactor thread'
        primaryTaskRunnable.arm(1000L)

        then: 'the reactor scheduled queue is untouched: the arming was handed over to the reactor thread'
        reactorScheduledTaskCount(eventloop) == 0
    }

    def 'test arm from a foreign thread runs the callback on the reactor thread'() {
        given:
        def callThread = new AtomicReference<Thread>()
        def callCount = new AtomicInteger()
        def primaryTaskRunnable = new PrimaryTaskRunnable((i) -> {
            callThread.compareAndSet(null, Thread.currentThread())
            callCount.incrementAndGet()
        })

        def eventloop = Eventloop.builder()
                .withThreadName('test-primary-arm-tick-thread')
                .withIdleInterval(Duration.ofMillis(10))
                .build()
        eventloop.keepAlive(true)
        primaryTaskRunnable.primaryEventloop = eventloop

        and: 'the reactor runs on its own thread'
        var loopThread = new Thread({ eventloop.run() }, 'test-primary-arm-reactor')
        loopThread.start()

        when: 'the scheduler is armed from this thread, which is not the reactor thread'
        primaryTaskRunnable.arm(0L)

        and: 'the reactor runs for a while'
        Thread.sleep(1000)
        primaryTaskRunnable.stop()
        Thread.sleep(200)
        eventloop.breakEventloop()
        loopThread.join(3000)

        then: 'the callback ran on the reactor thread that owns the scheduler'
        callCount.get() > 0
        callThread.get() != null
        callThread.get() == loopThread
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
}
