package io.velo.repl.v2

import spock.lang.Specification

import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import java.util.function.LongSupplier

class ReplFlowMonitorTest extends Specification {

    def 'test unlimited mode returns requested budget and tracks throughput'() {
        given:
        def clock = new AtomicLong(10_000L)
        def limit = new AtomicLong(0L)
        def monitor = new ReplFlowMonitor({ limit.get() } as LongSupplier, { clock.get() } as LongSupplier)

        expect:
        !monitor.isEnabled()
        monitor.maxBytesPerSecond() == 0L
        monitor.acquireBudget(1024 * 1024) == 1024 * 1024
        monitor.millisUntilNextWindow() == 0L

        when: 'recording unthrottled bytes and rolling window'
        monitor.recordUnthrottled(4096)
        clock.addAndGet(1000L)

        then: 'last second throughput reflects the completed window'
        monitor.transferredBytesPerSecond() == 1024 * 1024 + 4096

        when: 'advancing two full windows with no traffic'
        clock.addAndGet(2000L)

        then: 'throughput decays to 0'
        monitor.transferredBytesPerSecond() == 0L
    }

    def 'test limited mode enforces per-second cap, refunds unused bytes, and rolls windows'() {
        given:
        def clock = new AtomicLong(50_000L)
        def limit = new AtomicLong(1024 * 1024L) // 1 MiB/s
        def monitor = new ReplFlowMonitor({ limit.get() } as LongSupplier, { clock.get() } as LongSupplier)

        expect:
        monitor.isEnabled()
        monitor.maxBytesPerSecond() == 1024 * 1024L

        when: 'acquiring 600 KiB then 600 KiB then 600 KiB in the same window'
        int first = monitor.acquireBudget(600 * 1024)
        int second = monitor.acquireBudget(600 * 1024)
        int third = monitor.acquireBudget(600 * 1024)
        clock.addAndGet(250L)
        long waitMs = monitor.millisUntilNextWindow()

        then:
        first == 600 * 1024
        second == 424 * 1024
        third == 0
        waitMs == 750L

        when: 'refunding 200 KiB of unused quota in the same window'
        monitor.refund(200 * 1024)
        int afterRefund = monitor.acquireBudget(300 * 1024)

        then:
        afterRefund == 200 * 1024
        monitor.acquireBudget(1) == 0

        when: 'advancing past the 1000ms window boundary'
        clock.addAndGet(750L)
        int nextWindow = monitor.acquireBudget(512 * 1024)

        then: 'previous window bytes are published and full budget is restored'
        monitor.transferredBytesPerSecond() == 1024 * 1024L
        nextWindow == 512 * 1024

        when: 'invalid requestedBytes or refund values are passed'
        monitor.acquireBudget(0)
        then:
        thrown(IllegalArgumentException)

        when:
        monitor.refund(-1)
        then:
        thrown(IllegalArgumentException)
    }

    def 'test concurrent acquireBudget calls across threads never exceed per-second cap'() {
        given:
        def clock = new AtomicLong(100_000L)
        long cap = 512 * 1024L
        def monitor = new ReplFlowMonitor({ cap } as LongSupplier, { clock.get() } as LongSupplier)
        int threads = 8
        def startLatch = new CountDownLatch(1)
        def doneLatch = new CountDownLatch(threads)
        def totalAcquired = new AtomicLong(0L)
        def zeroCount = new AtomicInteger(0)

        when:
        (0..<threads).each {
            Thread.start {
                startLatch.await(5, TimeUnit.SECONDS)
                try {
                    for (int i = 0; i < 200; i++) {
                        int got = monitor.acquireBudget(4096)
                        if (got == 0) {
                            zeroCount.incrementAndGet()
                        } else {
                            totalAcquired.addAndGet(got)
                        }
                    }
                } finally {
                    doneLatch.countDown()
                }
            }
        }
        startLatch.countDown()
        assert doneLatch.await(10, TimeUnit.SECONDS)

        then:
        totalAcquired.get() == cap
        zeroCount.get() > 0
    }
}
