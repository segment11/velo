package io.velo.reply

import java.nio.charset.StandardCharsets
import java.util.concurrent.CancellationException
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletionException
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference

import io.activej.async.callback.Callback
import io.activej.eventloop.Eventloop
import io.activej.promise.Promise
import io.activej.promise.SettablePromise
import spock.lang.Specification

import io.velo.MultiWorkerServer
import io.velo.decode.Request

class AsyncReplyTest extends Specification {
    def 'test cross reactor completion settles on consumer reactor thread'() {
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
        def callbackThreadRef = new AtomicReference<Thread>()
        def resultRef = new AtomicReference<Reply>()

        when: 'slot worker creates AsyncReply'
        slotLoop.execute {
            def ar = new AsyncReply()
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

        and: 'slot worker completes the AsyncReply from its own thread'
        slotLoop.execute {
            asyncReplyRef.get().complete(new IntegerReply(42))
        }

        then: 'consumer callback executes strictly on net-worker thread'
        doneLatch.await(5, TimeUnit.SECONDS)
        callbackThreadRef.get() == netThread
        (resultRef.get() as IntegerReply).integer == 42L

        cleanup:
        netLoop.execute {
            netLoop.keepAlive(false)
            netLoop.breakEventloop()
        }
        slotLoop.execute {
            slotLoop.keepAlive(false)
            slotLoop.breakEventloop()
        }
        netThread.join(5_000)
        slotThread.join(5_000)
    }

    def 'test cross reactor exception settles on consumer reactor thread via transfer async reply'() {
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
            def ar = AsyncReply.from(p)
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
        netLoop.execute {
            netLoop.keepAlive(false)
            netLoop.breakEventloop()
        }
        slotLoop.execute {
            slotLoop.keepAlive(false)
            slotLoop.breakEventloop()
        }
        netThread.join(5_000)
        slotThread.join(5_000)
    }

    def 'test already completed result exception same reactor and non reactor paths'() {
        given:
        def doneReply = new AsyncReply()
        doneReply.complete(OKReply.INSTANCE)

        def failedReply = new AsyncReply()
        failedReply.completeExceptionally(new IllegalStateException('already failed'))

        def pendingReply = new AsyncReply()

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
        pendingReply.complete(NilReply.INSTANCE)

        then:
        received == NilReply.INSTANCE
        pendingReply.getFuture().isDone()
    }

    def 'test same reactor completion runs inline on reactor thread'() {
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
            def ar = AsyncReply.from(p)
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
        loop.execute {
            loop.keepAlive(false)
            loop.breakEventloop()
        }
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
        def third = asyncReply.completeExceptionally(new IllegalStateException('late error'))

        then:
        first
        !second
        !third
        asyncReply.isDone()
        asyncReply.getFuture().join() == OKReply.INSTANCE

        when: 'completing with null reply succeeds and subsequent completeExceptionally returns false'
        def nullReplyAsync = new AsyncReply()
        def nullCompleted = nullReplyAsync.complete(null)
        def afterNullEx = nullReplyAsync.completeExceptionally(new IllegalStateException('ignored'))

        then:
        nullCompleted
        !afterNullEx
        nullReplyAsync.isDone()
        nullReplyAsync.getFuture().join() == null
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

    def 'test complete exceptionally unwraps exception and non exception throwable'() {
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

    def 'test pipe to for completed failed pending result and pending exception'() {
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

        when: 'pipeTo called with null callback'
        completedReply.pipeTo(null)

        then:
        thrown(NullPointerException)
    }

    def 'test complete exceptionally null check'() {
        given:
        def asyncReply = new AsyncReply()

        when:
        asyncReply.completeExceptionally(null)

        then:
        def npe = thrown(NullPointerException)
        npe.message == 'ex'
    }

    def 'test pipe to does not swallow or double invoke when callback throws completion exception'() {
        given:
        def completedReply = new AsyncReply(CompletableFuture.<Reply> completedFuture(OKReply.INSTANCE))
        def invocations = new AtomicInteger(0)
        def boom = new CompletionException('callback boom', new IllegalStateException('inner'))

        when:
        completedReply.pipeTo({ Reply r, Exception e ->
            invocations.incrementAndGet()
            throw boom
        } as Callback<Reply>)

        then:
        def thrownEx = thrown(CompletionException)
        thrownEx === boom
        invocations.get() == 1
    }

    def 'test cancelled future handled consistently by pipe to and to promise on current reactor'() {
        given:
        def alreadyCancelledCf = new CompletableFuture<Reply>()
        alreadyCancelledCf.cancel(false)
        def alreadyCancelledReply = new AsyncReply(alreadyCancelledCf)

        def pendingCf = new CompletableFuture<Reply>()
        def pendingCancelledReply = new AsyncReply(pendingCf)

        when: 'already-cancelled future uses fast paths'
        def p1 = alreadyCancelledReply.toPromiseOnCurrentReactor()
        Reply r1 = null
        Exception e1 = null
        alreadyCancelledReply.pipeTo({ Reply r, Exception e -> r1 = r; e1 = e } as Callback<Reply>)

        and: 'pending future cancelled after subscription'
        def p2 = pendingCancelledReply.toPromiseOnCurrentReactor()
        Reply r2 = null
        Exception e2 = null
        pendingCancelledReply.pipeTo({ Reply r, Exception e -> r2 = r; e2 = e } as Callback<Reply>)
        pendingCf.cancel(false)

        then:
        p1.isException()
        p1.getException() instanceof CancellationException
        r1 == null
        e1 instanceof CancellationException

        p2.isException()
        p2.getException() instanceof CancellationException
        r2 == null
        e2 instanceof CancellationException
    }

    def 'test concurrent complete atomicity'() {
        given:
        def asyncReply = new AsyncReply()
        int threadCount = 8
        def readyLatch = new CountDownLatch(threadCount)
        def startLatch = new CountDownLatch(1)
        def doneLatch = new CountDownLatch(threadCount)
        def started = new AtomicInteger(0)
        def winners = new AtomicInteger(0)
        def threads = (0..<threadCount).collect { idx ->
            new Thread({
                try {
                    readyLatch.countDown()
                    if (startLatch.await(5, TimeUnit.SECONDS)) {
                        started.incrementAndGet()
                        if (asyncReply.complete(new IntegerReply(idx))) {
                            winners.incrementAndGet()
                        }
                    }
                } finally {
                    doneLatch.countDown()
                }
            }, "complete-race-${idx}")
        }

        when:
        threads.each { it.start() }
        def allReady = readyLatch.await(5, TimeUnit.SECONDS)
        startLatch.countDown()
        def finished = doneLatch.await(5, TimeUnit.SECONDS)

        then:
        allReady
        finished
        started.get() == threadCount
        winners.get() == 1
        asyncReply.isDone()
        asyncReply.getFuture().join() instanceof IntegerReply

        cleanup:
        threads.each {
            it.interrupt()
            it.join(5_000)
        }
    }

    def 'test command result supertype hierarchy'() {
        given:
        def asyncReply = new AsyncReply()
        asyncReply.complete(OKReply.INSTANCE)
        CommandResult received = null
        Callback<CommandResult> superCb = { CommandResult r, Exception e -> received = r }

        when:
        asyncReply.pipeTo(superCb)

        then:
        OKReply.INSTANCE instanceof CommandResult
        OKReply.INSTANCE instanceof Reply
        new AsyncReply() instanceof CommandResult
        !(new AsyncReply() instanceof Reply)
        received == OKReply.INSTANCE
    }
}
