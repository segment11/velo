package io.velo.repl.cluster.watch

import java.lang.reflect.Modifier
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference

import spock.lang.Specification

class OneEndpointStatusTest extends Specification {
    def 'test all'() {
        given:
        def status = new OneEndpointStatus()
        println status

        expect:
        status.isPingOk()

        when:
        status.addStatus(OneEndpointStatus.Status.PING_FAIL)
        println status
        then:
        status.isPingOk()

        when:
        10.times {
            status.addStatus(OneEndpointStatus.Status.PING_FAIL)
        }
        println status
        then:
        !status.isPingOk()
    }

    def 'concurrent add status and is ping ok to string are synchronized and thread safe'() {
        expect:
        Modifier.isSynchronized(OneEndpointStatus.getDeclaredMethod('addStatus', OneEndpointStatus.Status).modifiers)
        Modifier.isSynchronized(OneEndpointStatus.getDeclaredMethod('isPingOk').modifiers)
        Modifier.isSynchronized(OneEndpointStatus.getDeclaredMethod('toString').modifiers)

        when:
        def status = new OneEndpointStatus()
        def stop = new AtomicBoolean(false)
        def failure = new AtomicReference<Throwable>()
        def ready = new CountDownLatch(2)

        def reader = Thread.start {
            ready.countDown()
            try {
                while (!stop.get() && failure.get() == null) {
                    status.isPingOk()
                    assert status.toString().length() > 0
                }
            } catch (Throwable t) {
                failure.compareAndSet(null, t)
            }
        }

        ready.countDown()
        ready.await(5, TimeUnit.SECONDS)
        for (int i = 0; i < 5000 && failure.get() == null; i++) {
            status.addStatus((i & 1) == 0 ? OneEndpointStatus.Status.PING_OK : OneEndpointStatus.Status.PING_FAIL)
        }
        stop.set(true)
        reader.join(5000)

        then:
        failure.get() == null
    }
}
