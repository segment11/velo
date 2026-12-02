package io.velo.reply

import io.activej.eventloop.Eventloop
import io.activej.promise.SettablePromise
import io.velo.MultiWorkerServer
import io.velo.decode.Request
import spock.lang.Specification

import java.nio.charset.StandardCharsets
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicReference

class AsyncReplyTest extends Specification {
    def 'test cross-reactor completion settles on consumer reactor thread'() {
        given:
        def netLoop = Eventloop.builder().withThreadName('test-net-worker').build()
        def slotLoop = Eventloop.builder().withThreadName('test-slot-worker').build()
        netLoop.keepAlive(true)
        slotLoop.keepAlive(true)
        def netThread = new Thread({ netLoop.run() }, 'test-net-worker')
        def slotThread = new Thread({ slotLoop.run() }, 'test-slot-worker')
        netThread.start()
        slotThread.start()

        def createdLatch = new CountDownLatch(1)
        def subscribedLatch = new CountDownLatch(1)
        def doneLatch = new CountDownLatch(1)
        def asyncReplyRef = new AtomicReference<AsyncReply>()
        def promiseRef = new AtomicReference<SettablePromise<Reply>>()
        def callbackThreadRef = new AtomicReference<Thread>()
        def resultRef = new AtomicReference<Reply>()

        when: 'slot worker creates SettablePromise and AsyncReply'
        slotLoop.execute {
            def p = new SettablePromise<Reply>()
            def ar = new AsyncReply(p)
            promiseRef.set(p)
            asyncReplyRef.set(ar)
            createdLatch.countDown()
        }
        assert createdLatch.await(5, TimeUnit.SECONDS)

        and: 'net worker subscribes via toPromiseOnCurrentReactor'
        netLoop.execute {
            asyncReplyRef.get().toPromiseOnCurrentReactor().whenResult { r ->
                callbackThreadRef.set(Thread.currentThread())
                resultRef.set(r)
                doneLatch.countDown()
            }
            subscribedLatch.countDown()
        }
        assert subscribedLatch.await(5, TimeUnit.SECONDS)

        and: 'slot worker completes the SettablePromise from its own thread'
        slotLoop.execute {
            promiseRef.get().set(new IntegerReply(42))
        }

        then: 'consumer callback executes strictly on net-worker thread'
        doneLatch.await(5, TimeUnit.SECONDS)
        callbackThreadRef.get() == netThread
        (resultRef.get() as IntegerReply).integer == 42L

        cleanup:
        netLoop.execute { netLoop.keepAlive(false) }
        slotLoop.execute { slotLoop.keepAlive(false) }
        netThread.join(5_000)
        slotThread.join(5_000)
    }

    def 'test cross-reactor exception settles on consumer reactor thread via transferAsyncReply'() {
        given:
        def netLoop = Eventloop.builder().withThreadName('test-net-worker-ex').build()
        def slotLoop = Eventloop.builder().withThreadName('test-slot-worker-ex').build()
        netLoop.keepAlive(true)
        slotLoop.keepAlive(true)
        def netThread = new Thread({ netLoop.run() }, 'test-net-worker-ex')
        def slotThread = new Thread({ slotLoop.run() }, 'test-slot-worker-ex')
        netThread.start()
        slotThread.start()

        def server = new MultiWorkerServer()
        byte[][] cmdData = ['dbsize'.bytes] as byte[][]
        def req = new Request(cmdData, false, false)

        def createdLatch = new CountDownLatch(1)
        def subscribedLatch = new CountDownLatch(1)
        def doneLatch = new CountDownLatch(1)
        def asyncReplyRef = new AtomicReference<AsyncReply>()
        def promiseRef = new AtomicReference<SettablePromise<Reply>>()
        def callbackThreadRef = new AtomicReference<Thread>()
        def wireRef = new AtomicReference<String>()

        when:
        slotLoop.execute {
            def p = new SettablePromise<Reply>()
            def ar = new AsyncReply(p)
            promiseRef.set(p)
            asyncReplyRef.set(ar)
            createdLatch.countDown()
        }
        assert createdLatch.await(5, TimeUnit.SECONDS)

        netLoop.execute {
            server.transferAsyncReply(req, asyncReplyRef.get(), false).whenResult { buf ->
                callbackThreadRef.set(Thread.currentThread())
                wireRef.set(new String(buf.asArray(), StandardCharsets.UTF_8))
                doneLatch.countDown()
            }
            subscribedLatch.countDown()
        }
        assert subscribedLatch.await(5, TimeUnit.SECONDS)

        slotLoop.execute {
            promiseRef.get().setException(new RuntimeException('boom on slot worker'))
        }

        then:
        doneLatch.await(5, TimeUnit.SECONDS)
        callbackThreadRef.get() == netThread
        wireRef.get() == '-ERR boom on slot worker\r\n'

        cleanup:
        netLoop.execute { netLoop.keepAlive(false) }
        slotLoop.execute { slotLoop.keepAlive(false) }
        netThread.join(5_000)
        slotThread.join(5_000)
    }

    def 'test already completed result exception same-reactor and non-reactor paths'() {
        given:
        def donePromise = new SettablePromise<Reply>()
        donePromise.set(OKReply.INSTANCE)
        def doneReply = new AsyncReply(donePromise)

        def failedPromise = new SettablePromise<Reply>()
        failedPromise.setException(new IllegalStateException('already failed'))
        def failedReply = new AsyncReply(failedPromise)

        def pendingPromise = new SettablePromise<Reply>()
        def pendingReply = new AsyncReply(pendingPromise)

        when: 'already completed result and exception use fast path'
        def p1 = doneReply.toPromiseOnCurrentReactor()
        def p2 = failedReply.toPromiseOnCurrentReactor()

        then:
        p1.isResult()
        p1.getResult() == OKReply.INSTANCE
        p2.isException()
        p2.getException().message == 'already failed'

        when: 'pending reply completed without an active reactor resolves inline'
        def p3 = pendingReply.toPromiseOnCurrentReactor()
        Reply received = null
        p3.whenResult { r -> received = r }
        pendingPromise.set(NilReply.INSTANCE)

        then:
        received == NilReply.INSTANCE
        pendingReply.future.isDone()
    }

    def 'test same-reactor completion runs inline on reactor thread'() {
        given:
        def loop = Eventloop.builder().withThreadName('test-same-reactor').build()
        loop.keepAlive(true)
        def loopThread = new Thread({ loop.run() }, 'test-same-reactor')
        loopThread.start()

        def doneLatch = new CountDownLatch(1)
        def callbackThreadRef = new AtomicReference<Thread>()
        def resultRef = new AtomicReference<Reply>()

        when:
        loop.execute {
            def p = new SettablePromise<Reply>()
            def ar = new AsyncReply(p)
            ar.toPromiseOnCurrentReactor().whenResult { r ->
                callbackThreadRef.set(Thread.currentThread())
                resultRef.set(r)
                doneLatch.countDown()
            }
            p.set(PongReply.INSTANCE)
        }

        then:
        doneLatch.await(5, TimeUnit.SECONDS)
        callbackThreadRef.get() == loopThread
        resultRef.get() == PongReply.INSTANCE

        cleanup:
        loop.execute { loop.keepAlive(false) }
        loopThread.join(5_000)
    }
}
