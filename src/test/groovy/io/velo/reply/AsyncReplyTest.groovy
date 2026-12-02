package io.velo.reply

import io.activej.async.callback.Callback
import io.activej.eventloop.Eventloop
import io.activej.promise.Promise
import io.activej.promise.SettablePromise
import io.velo.MultiWorkerServer
import io.velo.decode.Request
import spock.lang.Specification

import java.nio.charset.StandardCharsets
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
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

    def 'test default constructor and complete semantics'() {
        given:
        def asyncReply = new AsyncReply()

        expect:
        !asyncReply.isDone()

        when:
        def first = asyncReply.complete(OKReply.INSTANCE)
        def second = asyncReply.complete(NilReply.INSTANCE)

        then:
        first
        !second
        asyncReply.isDone()
        asyncReply.getFuture().join() == OKReply.INSTANCE
    }

    def 'test future constructor and null check'() {
        given:
        def cf = CompletableFuture.<Reply> completedFuture(PongReply.INSTANCE)
        def asyncReply = new AsyncReply(cf)

        expect:
        asyncReply.isDone()
        asyncReply.getFuture() === cf
        asyncReply.getFuture().join() == PongReply.INSTANCE

        when:
        new AsyncReply((CompletableFuture<Reply>) null)

        then:
        thrown(NullPointerException)
    }

    def 'test from promise completed failed pending and null'() {
        given:
        def completedReply = AsyncReply.from(Promise.of((Reply) OKReply.INSTANCE))
        def failedReply = AsyncReply.from(Promise.<Reply> ofException(new IllegalArgumentException('promise failed')))

        def pendingOkPromise = new SettablePromise<Reply>()
        def pendingOkReply = AsyncReply.from(pendingOkPromise)

        def pendingFailPromise = new SettablePromise<Reply>()
        def pendingFailReply = AsyncReply.from(pendingFailPromise)

        expect:
        completedReply.isDone()
        completedReply.getFuture().join() == OKReply.INSTANCE

        failedReply.isDone()
        failedReply.toPromiseOnCurrentReactor().isException()
        failedReply.toPromiseOnCurrentReactor().getException() instanceof IllegalArgumentException
        failedReply.toPromiseOnCurrentReactor().getException().message == 'promise failed'

        !pendingOkReply.isDone()
        !pendingFailReply.isDone()

        when:
        pendingOkPromise.set(new IntegerReply(7))
        pendingFailPromise.setException(new IllegalStateException('pending failed'))

        then:
        pendingOkReply.isDone()
        (pendingOkReply.getFuture().join() as IntegerReply).integer == 7L

        pendingFailReply.isDone()
        pendingFailReply.toPromiseOnCurrentReactor().isException()
        pendingFailReply.toPromiseOnCurrentReactor().getException() instanceof IllegalStateException
        pendingFailReply.toPromiseOnCurrentReactor().getException().message == 'pending failed'

        when:
        AsyncReply.from(null)

        then:
        thrown(NullPointerException)
    }

    def 'test completeExceptionally unwraps Exception and non-Exception Throwable'() {
        given:
        def exReply = new AsyncReply()
        def ex = new IllegalStateException('checked or runtime ex')
        def errReply = new AsyncReply()
        def err = new AssertionError('fatal error')

        when:
        def exAccepted = exReply.completeExceptionally(ex)
        def errAccepted = errReply.completeExceptionally(err)

        def pEx = exReply.toPromiseOnCurrentReactor()
        def pErr = errReply.toPromiseOnCurrentReactor()

        Exception pipedEx = null
        exReply.pipeTo({ Reply r, Exception e -> pipedEx = e } as Callback<Reply>)

        Exception pipedErr = null
        errReply.pipeTo({ Reply r, Exception e -> pipedErr = e } as Callback<Reply>)

        then:
        exAccepted
        errAccepted
        exReply.isDone()
        errReply.isDone()

        pEx.isException()
        pEx.getException() === ex

        pErr.isException()
        pErr.getException() instanceof RuntimeException
        pErr.getException().cause === err

        pipedEx === ex
        pipedErr instanceof RuntimeException
        pipedErr.cause === err

        when: 'pending reply fails with non-Exception Throwable'
        def pendingErrReply = new AsyncReply()
        def pendingErr = new AssertionError('pending error')
        def pPendingErr = pendingErrReply.toPromiseOnCurrentReactor()
        Exception pendingCallbackErr = null
        pendingErrReply.pipeTo({ Reply r, Exception e -> pendingCallbackErr = e } as Callback<Reply>)
        pendingErrReply.completeExceptionally(pendingErr)

        then:
        pPendingErr.isException()
        pPendingErr.getException() instanceof RuntimeException
        pPendingErr.getException().cause === pendingErr
        pendingCallbackErr instanceof RuntimeException
        pendingCallbackErr.cause === pendingErr
    }

    def 'test pipeTo for completed failed pending result and pending exception'() {
        given:
        def completedReply = new AsyncReply(CompletableFuture.<Reply> completedFuture(OKReply.INSTANCE))
        def failedEx = new IllegalArgumentException('already failed')
        def failedReply = new AsyncReply(CompletableFuture.<Reply> failedFuture(failedEx))
        def pendingResultReply = new AsyncReply()
        def pendingFailReply = new AsyncReply()

        Reply r1 = null
        Exception e1 = null
        Reply r2 = null
        Exception e2 = null
        Reply r3 = null
        Exception e3 = null
        Reply r4 = null
        Exception e4 = null

        when:
        completedReply.pipeTo({ Reply r, Exception e -> r1 = r; e1 = e } as Callback<Reply>)
        failedReply.pipeTo({ Reply r, Exception e -> r2 = r; e2 = e } as Callback<Reply>)
        pendingResultReply.pipeTo({ Reply r, Exception e -> r3 = r; e3 = e } as Callback<Reply>)
        pendingFailReply.pipeTo({ Reply r, Exception e -> r4 = r; e4 = e } as Callback<Reply>)

        then:
        r1 == OKReply.INSTANCE
        e1 == null
        r2 == null
        e2 === failedEx
        r3 == null
        e3 == null
        r4 == null
        e4 == null

        when:
        def pendingEx = new IllegalStateException('later failed')
        pendingResultReply.complete(NilReply.INSTANCE)
        pendingFailReply.completeExceptionally(pendingEx)

        then:
        r3 == NilReply.INSTANCE
        e3 == null
        r4 == null
        e4 === pendingEx
    }

    def 'test concurrent complete atomicity'() {
        given:
        def asyncReply = new AsyncReply()
        int threadCount = 8
        def startLatch = new CountDownLatch(1)
        def doneLatch = new CountDownLatch(threadCount)
        def winners = new AtomicInteger(0)
        def threads = (0..<threadCount).collect { idx ->
            new Thread({
                startLatch.await(5, TimeUnit.SECONDS)
                if (asyncReply.complete(new IntegerReply(idx))) {
                    winners.incrementAndGet()
                }
                doneLatch.countDown()
            }, "complete-race-${idx}")
        }

        when:
        threads.each { it.start() }
        startLatch.countDown()
        def finished = doneLatch.await(5, TimeUnit.SECONDS)
        threads.each { it.join(5_000) }

        then:
        finished
        winners.get() == 1
        asyncReply.isDone()
        asyncReply.getFuture().join() instanceof IntegerReply
    }

    def 'test CommandResult supertype hierarchy'() {
        expect:
        OKReply.INSTANCE instanceof CommandResult
        new AsyncReply() instanceof CommandResult
    }
}
