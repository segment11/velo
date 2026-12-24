package io.velo

import java.util.concurrent.CompletableFuture
import java.util.concurrent.CountDownLatch
import java.util.concurrent.ExecutionException
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicReference

import io.activej.promise.Promise
import io.velo.persist.LocalPersist
import io.velo.persist.OneSlot
import io.velo.reply.BulkReply
import io.velo.reply.IntegerReply
import spock.lang.Specification

/**
 * Contract of the message-only hand-off primitive: every entry point carries an explicit
 * {@link ShardServices} fallback, {@code invoke} / {@code invokeAll} keep all three branches
 * (inline / reactor / off-reactor rejection) and {@code post} rethrows on the inline path.
 * <p>
 * No {@code SettablePromise} is created anywhere: an ActiveJ promise may only be completed by the
 * thread that created and subscribes it, so a caller with neither the slot nor a reactor gets a
 * failed promise instead of a promise published to a foreign loop thread.
 */
class SlotHubTest extends Specification {

    MultiWorkerTestHarness harness
    LocalPersist localPersist = LocalPersist.instance

    def setup() {
        harness = new MultiWorkerTestHarness(2, 4 as short)
    }

    def cleanup() {
        harness?.stop()
    }

    private static ShardServices fallbackOf(int seed) {
        new ShardServices(new SnowFlake(1, seed), new CompressStats('fallback', 'fb_'),
                new TrainSampleJob((byte) 0), new ArrayList<>(), 0)
    }

    private static int workerOf(short slot) {
        (int) (slot % harnessSlotWorkers)
    }

    private static final int harnessSlotWorkers = 2

    def 'test invoke runs the function on the owner thread'() {
        given:
        def seen = new AtomicLong()
        def done = new CountDownLatch(1)
        def slot = (short) 1
        def expected = harness.owners[workerOf(slot)].ownerThreadId()
        when: 'the caller is on a reactor but does not own the slot'
        harness.runOnWorker(0) {
            SlotHub.invoke(slot, ShardServices.unbound(), { ctx ->
                seen.set(Thread.currentThread().threadId())
                return null
            } as ShardFn).whenComplete { r, e -> done.countDown() }
        }
        then: 'the completion lands after the caller loop is free again'
        done.await(5, TimeUnit.SECONDS)
        seen.get() == expected
    }

    def 'test invoke hands over the target worker services'() {
        given:
        def slot = (short) 1
        def seen = new AtomicReference<Object>()
        def done = new CountDownLatch(1)
        when:
        harness.runOnWorker(0) {
            SlotHub.invoke(slot, ShardServices.unbound(), { ctx ->
                seen.set(ctx.snowFlake())
                return null
            } as ShardFn).whenComplete { r, e -> done.countDown() }
        }
        then:
        done.await(5, TimeUnit.SECONDS)
        seen.get().is(harness.snowFlakes[workerOf(slot)])
    }

    def 'test invoke runs inline on the owner thread'() {
        given:
        def slot = (short) 0
        def inline = new AtomicReference<Boolean>()
        when: 'the caller already owns the slot'
        harness.runOnWorker(workerOf(slot)) {
            def p = SlotHub.invoke(slot, ShardServices.unbound(), { ctx -> 42L } as ShardFn)
            inline.set(p.isComplete())
        }
        then:
        inline.get()
    }

    def 'test invoke completion lands on the caller reactor'() {
        given:
        def slot = (short) 1
        def callerTid = new AtomicLong()
        def completionTid = new AtomicLong()
        def done = new CountDownLatch(1)
        when:
        harness.runOnWorker(0) {
            callerTid.set(Thread.currentThread().threadId())
            SlotHub.invoke(slot, ShardServices.unbound(), { ctx -> 1L } as ShardFn)
                    .whenComplete { r, e ->
                completionTid.set(Thread.currentThread().threadId())
                done.countDown()
            }
        }
        then:
        done.await(5, TimeUnit.SECONDS)
        completionTid.get() == callerTid.get()
    }

    def 'test invoke propagates the exception into the promise'() {
        given:
        def slot = (short) 1
        def err = new AtomicReference<Throwable>()
        def done = new CountDownLatch(1)
        when:
        harness.runOnWorker(0) {
            SlotHub.invoke(slot, ShardServices.unbound(), { ctx ->
                throw new IllegalStateException('boom')
            } as ShardFn).whenException { e ->
                err.set(e)
                done.countDown()
            }
        }
        then:
        done.await(5, TimeUnit.SECONDS)
        err.get() != null
        err.get().message.contains('boom')
    }

    def 'test invoke from a non reactor thread fails loudly and names invoke future'() {
        given:
        def slot = (short) 1
        def ran = new AtomicReference<Boolean>()
        when: 'a foreign thread with no reactor calls invoke'
        def p = harness.runOnForeignThread {
            SlotHub.invoke(slot, ShardServices.unbound(), { ctx ->
                ran.set(true)
                return 7L
            } as ShardFn)
        }
        then: 'the promise is already failed, so no ActiveJ promise is ever completed across a thread boundary'
        p.isComplete()
        p.getException() instanceof IllegalStateException
        p.getException().message.contains('invokeFuture')
        and: 'the hand-off body never ran on the target loop'
        !ran.get()
    }

    def 'test slot hub never completes an activej settable promise from a foreign thread'() {
        given: 'the source of the single hand-off primitive'
        def src = new File('src/main/java/io/velo/SlotHub.java')
        when:
        def text = src.text
        then: 'no SettablePromise is created anywhere, so none can be set from a thread other than its subscriber'
        !text.contains('SettablePromise')
    }

    def 'test invoke all preserves input order and skips uninitialized slots'() {
        given:
        def slots = [(short) 3, (short) 0, (short) 99, (short) 1]
        def result = new AtomicReference<Object>()
        def done = new CountDownLatch(1)
        when:
        harness.runOnWorker(0) {
            SlotHub.invokeAll(slots, ShardServices.unbound(), { ctx -> ctx.slot().slot() } as ShardFn)
                    .whenComplete { r, e ->
                result.set(r)
                done.countDown()
            }
        }
        then: '99 is uninitialized and skipped; the rest keep input order'
        done.await(5, TimeUnit.SECONDS)
        result.get() == [(short) 3, (short) 0, (short) 1]
    }

    def 'test invoke all overload fans out over the initialized slots'() {
        given:
        def expected = localPersist.initializedSlotNumbers()
        def result = new AtomicReference<Object>()
        def done = new CountDownLatch(1)
        when:
        harness.runOnWorker(0) {
            SlotHub.invokeAll(ShardServices.unbound(), { ctx -> ctx.slot().slot() } as ShardFn)
                    .whenComplete { r, e ->
                result.set(r)
                done.countDown()
            }
        }
        then: 'the convenience overload fans out over exactly initializedSlotNumbers(), in that order'
        done.await(5, TimeUnit.SECONDS)
        result.get() == expected
    }

    def 'test invoke all runs inline when the slot has no event loop'() {
        given:
        def slot = (short) 0
        def done = new AtomicReference<Boolean>()
        def oneSlot = localPersist.oneSlot(slot)
        def bound = oneSlot.getSlotWorkerEventloop()
        oneSlot.setSlotWorkerEventloop(null)
        when:
        harness.runOnForeignThread {
            def p = SlotHub.invokeAll([slot], ShardServices.unbound(), { ctx -> 1L } as ShardFn)
            done.set(p.isComplete())
        }
        then:
        done.get()
        cleanup:
        oneSlot.setSlotWorkerEventloop(bound)
    }

    def 'test post rethrows on the inline path'() {
        given:
        def slot = (short) 0
        when:
        harness.runOnWorker(workerOf(slot)) {
            SlotHub.post(slot, ShardServices.unbound(), { ctx ->
                throw new IllegalStateException('inline boom')
            } as java.util.function.Consumer, 'SlotHubTest.inline')
        }
        then: 'post wraps in RuntimeException, exactly as OneSlot.asyncExecute does'
        def e = thrown(RuntimeException)
        e.cause instanceof IllegalStateException
        e.cause.message.contains('inline boom')
    }

    def 'test post logs and counts a failure on the submit path'() {
        given:
        def slot = (short) 1
        def before = SlotHub.postFailureCount()
        when: 'the caller does not own the slot, so the work is submitted to the target loop'
        harness.runOnWorker(0) {
            SlotHub.post(slot, ShardServices.unbound(), { ctx ->
                throw new IllegalStateException('submit boom')
            } as java.util.function.Consumer, 'SlotHubTest.submit')
        }
        then: 'no exception escapes the caller'
        noExceptionThrown()
        and: 'the failure counter advanced once the target loop ran the body'
        awaitCounter(() -> SlotHub.postFailureCount() > before)
    }

    /** Waits up to 5s for an asynchronous observable, without blocking any event loop. */
    private static void awaitCounter(Closure<Boolean> cond) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5)
        while (System.nanoTime() < deadline) {
            if (cond.call()) {
                return
            }
            Thread.sleep(10)
        }
        assert cond.call()
    }

    def 'test post from a non reactor thread does not throw'() {
        given:
        def slot = (short) 1
        when:
        harness.runOnForeignThread {
            SlotHub.post(slot, ShardServices.unbound(), { ctx -> } as java.util.function.Consumer,
                    'SlotHubTest.foreign')
        }
        then:
        noExceptionThrown()
    }

    def 'test invoke future completes off reactor'() {
        given:
        def slot = (short) 1
        when:
        def f = harness.runOnForeignThread {
            SlotHub.invokeFuture(slot, ShardServices.unbound(), { ctx -> 11L } as ShardFn)
        }
        then:
        f.get(5, TimeUnit.SECONDS) == 11L
    }

    def 'test invoke all future aggregates every slot'() {
        given:
        def slots = [(short) 0, (short) 1, (short) 2, (short) 3]
        when:
        def f = harness.runOnForeignThread {
            SlotHub.invokeAllFuture(slots, ShardServices.unbound(), { ctx -> ctx.slot().slot() } as ShardFn)
        }
        then:
        f.get(5, TimeUnit.SECONDS) == slots
    }

    def 'test invoke future on an uninitialized slot returns a failed future'() {
        when:
        def f = harness.runOnForeignThread {
            SlotHub.invokeFuture((short) 99, ShardServices.unbound(), { ctx -> 1L } as ShardFn)
        }
        f.get(5, TimeUnit.SECONDS)
        then:
        def e = thrown(ExecutionException)
        e.cause.message.contains('slot not initialized')
    }

    def 'test invoke future without an event loop runs inline and fails the future'() {
        given:
        def slot = (short) 0
        def oneSlot = localPersist.oneSlot(slot)
        def bound = oneSlot.getSlotWorkerEventloop()
        oneSlot.setSlotWorkerEventloop(null)
        when:
        def f = harness.runOnForeignThread {
            SlotHub.invokeFuture(slot, ShardServices.unbound(), { ctx ->
                throw new IllegalStateException('no loop future boom')
            } as ShardFn)
        }
        f.get(5, TimeUnit.SECONDS)
        then:
        def e = thrown(ExecutionException)
        e.cause.message.contains('no loop future boom')
        cleanup:
        oneSlot.setSlotWorkerEventloop(bound)
    }

    def 'test shard context of with fallback uses the fallback services'() {
        given: 'the byPass / uninitialized-slot path: a null slot, so every component falls back'
        def fb = fallbackOf(7)
        when:
        def ctx = ShardContext.of(null, fb)
        then:
        ctx.slot() == null
        ctx.owner() == null
        ctx.services().is(fb)
        ctx.snowFlake().is(fb.snowFlake())
        ctx.trainSampleListMaxSize() == 0
    }

    def 'test shard context of resolves each service component separately'() {
        given: 'a bound handler whose snowFlake is null but whose compressStats is not'
        def slot = localPersist.oneSlot((short) 0)
        def handler = slot.getRequestHandler()
        def fb = fallbackOf(9)
        def frozen = new RequestHandler(handler.workerId, handler.slotWorkers, handler.slotNumber,
                null, harness.config)
        slot.setRequestHandler(frozen)
        when:
        def ctx = ShardContext.of(slot, fb)
        then: 'the null component falls back, the non-null ones come from the handler'
        ctx.snowFlake().is(fb.snowFlake())
        ctx.compressStats().is(frozen.compressStats)
        ctx.trainSampleJob().is(frozen.trainSampleJob)
        ctx.sampleToTrainList().is(frozen.sampleToTrainList)
        ctx.trainSampleListMaxSize() == frozen.trainSampleListMaxSize
        and: 'trainSampleListMaxSize is an int, so it is never treated as absent'
        ctx.trainSampleListMaxSize() != 0
        cleanup:
        slot.setRequestHandler(handler)
    }

    def 'test invoke on an uninitialized slot returns a failed promise'() {
        when:
        def p = harness.runOnForeignThread {
            SlotHub.invoke((short) 99, ShardServices.unbound(), { ctx -> 1L } as ShardFn)
        }
        then:
        p.isComplete()
        p.getException() != null
        p.getException().message.contains('slot not initialized')
    }

    def 'test invoke inline failure becomes a failed promise and does not throw'() {
        given:
        def slot = (short) 0
        def err = new AtomicReference<Throwable>()
        when:
        harness.runOnWorker(workerOf(slot)) {
            SlotHub.invoke(slot, ShardServices.unbound(), { ctx ->
                throw new IllegalStateException('inline boom')
            } as ShardFn).whenException { e -> err.set(e) }
        }
        then:
        noExceptionThrown()
        err.get() != null
        err.get().message.contains('inline boom')
    }

    def 'test invoke without an event loop runs inline and fails into the promise'() {
        given:
        def slot = (short) 0
        def oneSlot = localPersist.oneSlot(slot)
        def bound = oneSlot.getSlotWorkerEventloop()
        oneSlot.setSlotWorkerEventloop(null)
        def err = new AtomicReference<Throwable>()
        when:
        harness.runOnForeignThread {
            SlotHub.invoke(slot, ShardServices.unbound(), { ctx ->
                throw new IllegalStateException('no loop boom')
            } as ShardFn).whenException { e -> err.set(e) }
        }
        then:
        err.get() != null
        err.get().message.contains('no loop boom')
        cleanup:
        oneSlot.setSlotWorkerEventloop(bound)
    }

    def 'test invoke from a non reactor thread does not run the body'() {
        given:
        def slot = (short) 1
        def ran = new AtomicReference<Boolean>()
        when:
        def p = harness.runOnForeignThread {
            SlotHub.invoke(slot, ShardServices.unbound(), { ctx ->
                ran.set(true)
                throw new IllegalStateException('settable boom')
            } as ShardFn)
        }
        then: 'the failure is the off-reactor contract, not the body exception'
        p.getException() instanceof IllegalStateException
        p.getException().message.contains('invokeFuture')
        !p.getException().message.contains('settable boom')
        !ran.get()
    }

    def 'test integer of accepts only the three integer reply shapes'() {
        when:
        def fromInstance = MultiWorkerTestHarness.integerOf(new IntegerReply(7L))
        def fromZero = MultiWorkerTestHarness.integerOf(IntegerReply.REPLY_0)
        def fromOne = MultiWorkerTestHarness.integerOf(IntegerReply.REPLY_1)
        then: 'an IntegerReply instance plus the two anonymous singletons'
        fromInstance == 7L
        fromZero == 0L
        fromOne == 1L
        when: 'a non-integer reply is passed'
        MultiWorkerTestHarness.integerOf(new BulkReply('1'.bytes))
        then: 'it is rejected outright rather than parsed out of a dumpForTest string'
        thrown(IllegalStateException)
    }

    def 'test the hand off counter is monotonic under concurrent cross thread dispatch'() {
        given: 'four dispatcher threads and a slot owned by a worker none of them runs on'
        def noLoopSlot = (short) 0
        def foreignSlot = (short) 1
        def bound = localPersist.oneSlot(noLoopSlot).getSlotWorkerEventloop()
        localPersist.oneSlot(noLoopSlot).setSlotWorkerEventloop(null)
        def before = SlotHub.handoffCount()
        def dispatcherCount = 4
        def perDispatcher = 1000
        def start = new CountDownLatch(1)
        def done = new CountDownLatch(dispatcherCount)
        def failures = new java.util.concurrent.CopyOnWriteArrayList<Throwable>()
        def samples = new java.util.concurrent.CopyOnWriteArrayList<Long>()

        when: 'every dispatcher fires 1000 cross-thread hand-offs while the counter is sampled'
        def dispatchers = (0..<dispatcherCount).collect {
            Thread.start {
                try {
                    start.await()
                    for (int i = 0; i < perDispatcher; i++) {
                        SlotHub.invokeFuture(foreignSlot, ShardServices.unbound(), { ctx -> 1L } as ShardFn)
                    }
                } catch (Throwable t) {
                    failures.add(t)
                } finally {
                    done.countDown()
                }
            }
        }
        start.countDown()
        def sampler = Thread.start {
            for (int i = 0; i < 20; i++) {
                samples.add(SlotHub.handoffCount())
                Thread.sleep(1)
            }
        }
        def finished = done.await(60, TimeUnit.SECONDS)
        sampler.join(5000)
        def after = SlotHub.handoffCount()

        then: 'no dispatcher failed, and a read never went backwards'
        finished
        failures.isEmpty()
        samples.size() == 20
        samples.every { it >= before }
        (0..<samples.size() - 1).every { i -> samples[i + 1] >= samples[i] }
        and: 'every cross-thread hand-off is counted, so an exact-equality assertion can trust the read'
        after >= before + dispatcherCount * perDispatcher

        when: 'the three no-crossing branches run against the same counter'
        def inlineOnOwner = harness.runOnWorker(workerOf(foreignSlot)) {
            SlotHub.invokeFuture(foreignSlot, ShardServices.unbound(), { ctx -> 1L } as ShardFn).join()
        }
        def inlineNoLoop = harness.runOnForeignThread {
            SlotHub.invokeFuture(noLoopSlot, ShardServices.unbound(), { ctx -> 1L } as ShardFn).join()
        }
        def rejectedOffReactor = harness.runOnForeignThread {
            SlotHub.invokeAll([foreignSlot] as Collection<Short>, ShardServices.unbound(),
                    { ctx -> 1L } as ShardFn)
        }
        then: 'none of them is a hand-off, so the counter does not move'
        inlineOnOwner == 1L
        inlineNoLoop == 1L
        rejectedOffReactor.isException()
        SlotHub.handoffCount() == after

        cleanup:
        localPersist.oneSlot(noLoopSlot).setSlotWorkerEventloop(bound)
    }

    def 'test handoff count counts only the branches that cross a thread boundary'() {
        given: 'a bound owner-inline slot (foreignSlot) and a no-loop slot (noLoopSlot)'
        def noLoopSlot = (short) 0
        def foreignSlot = (short) 1
        def bound = localPersist.oneSlot(noLoopSlot).getSlotWorkerEventloop()
        localPersist.oneSlot(noLoopSlot).setSlotWorkerEventloop(null)
        def before = SlotHub.handoffCount()

        when: 'the owner-inline branch runs on the owning worker with a non-null event loop'
        def inlinePostRan = new AtomicReference<Boolean>(false)
        def ownerInlineChecks = harness.runOnWorker(workerOf(foreignSlot)) {
            def owned = localPersist.oneSlot(foreignSlot).isOwnedByCurrentThread()
            def hasLoop = localPersist.oneSlot(foreignSlot).getSlotWorkerEventloop() != null
            SlotHub.invoke(foreignSlot, ShardServices.unbound(), { ctx -> 1L } as ShardFn)
            SlotHub.invokeFuture(foreignSlot, ShardServices.unbound(), { ctx -> 1L } as ShardFn)
            SlotHub.post(foreignSlot, ShardServices.unbound(), { ctx -> inlinePostRan.set(true) }, 'owner-inline')
            return [owned, hasLoop]
        }
        then: 'it truly hit isOwnedByCurrentThread() with a non-null loop and did not increment handoffCount'
        ownerInlineChecks == [true, true]
        inlinePostRan.get()
        SlotHub.handoffCount() == before

        when: 'the no-loop branch runs off-owner against a slot whose event loop is null'
        def noLoopPostRan = new AtomicReference<Boolean>(false)
        def noLoopChecks = harness.runOnWorker(workerOf(foreignSlot)) {
            def owned = localPersist.oneSlot(noLoopSlot).isOwnedByCurrentThread()
            def hasLoop = localPersist.oneSlot(noLoopSlot).getSlotWorkerEventloop() != null
            SlotHub.invoke(noLoopSlot, ShardServices.unbound(), { ctx -> 1L } as ShardFn)
            SlotHub.invokeFuture(noLoopSlot, ShardServices.unbound(), { ctx -> 1L } as ShardFn)
            SlotHub.post(noLoopSlot, ShardServices.unbound(), { ctx -> noLoopPostRan.set(true) }, 'no-loop')
            return [owned, hasLoop]
        }
        then: 'it hit the loop == null branch and did not increment handoffCount'
        noLoopChecks == [false, false]
        noLoopPostRan.get()
        SlotHub.handoffCount() == before

        when: 'the remote branches really dispatch invoke, invokeFuture, and post to the other slot worker'
        def done = new CountDownLatch(3)
        harness.runOnWorker(workerOf(noLoopSlot)) {
            SlotHub.invoke(foreignSlot, ShardServices.unbound(), { ctx -> 1L } as ShardFn)
                    .whenComplete { r, e -> done.countDown() }
            SlotHub.invokeFuture(foreignSlot, ShardServices.unbound(), { ctx -> 1L } as ShardFn)
                    .whenComplete { r, e -> done.countDown() }
            SlotHub.post(foreignSlot, ShardServices.unbound(), { ctx -> done.countDown() }, 'remote-post')
        }
        then: 'all three remote dispatches are counted, once per cross-thread hand-off'
        done.await(5, TimeUnit.SECONDS)
        SlotHub.handoffCount() == before + 3

        cleanup:
        localPersist.oneSlot(noLoopSlot).setSlotWorkerEventloop(bound)
    }

    def 'test invoke all from a non reactor thread fails loudly when a slot is foreign'() {
        given: 'both slots belong to slot workers, so at least one body would cross a thread boundary'
        def slots = [(short) 0, (short) 1]
        def ran = new AtomicReference<Boolean>()
        def before = SlotHub.handoffCount()
        when:
        def p = harness.runOnForeignThread {
            SlotHub.invokeAll(slots, ShardServices.unbound(), { ctx ->
                ran.set(true)
                return 1L
            } as ShardFn)
        }
        then: 'the off reactor question is settled before any dispatch, so no body reached a worker'
        p.isComplete()
        p.getException() instanceof IllegalStateException
        p.getException().message.contains('invokeAllFuture')
        SlotHub.handoffCount() == before
        !ran.get()
    }

    def 'test invoke all from a non reactor thread still succeeds when every slot resolves inline'() {
        given: 'no slot has a loop, so nothing can cross a thread boundary, and 99 is uninitialized'
        def slots = [(short) 0, (short) 99, (short) 1]
        def bound0 = localPersist.oneSlot((short) 0).getSlotWorkerEventloop()
        def bound1 = localPersist.oneSlot((short) 1).getSlotWorkerEventloop()
        localPersist.oneSlot((short) 0).setSlotWorkerEventloop(null)
        localPersist.oneSlot((short) 1).setSlotWorkerEventloop(null)
        def before = SlotHub.handoffCount()
        when:
        def p = harness.runOnForeignThread {
            SlotHub.invokeAll(slots, ShardServices.unbound(), { ctx -> ctx.slot().slot() } as ShardFn)
        }
        then: 'the inline result is returned in input order and no hand-off was counted'
        p.isComplete()
        p.getException() == null
        p.getResult() == [(short) 0, (short) 1]
        SlotHub.handoffCount() == before
        cleanup:
        localPersist.oneSlot((short) 0).setSlotWorkerEventloop(bound0)
        localPersist.oneSlot((short) 1).setSlotWorkerEventloop(bound1)
    }

    def 'test invoke all from a non reactor thread propagates an inline body failure'() {
        given: 'no slot has a loop, so the body runs inline and throws'
        def bound = localPersist.oneSlot((short) 0).getSlotWorkerEventloop()
        localPersist.oneSlot((short) 0).setSlotWorkerEventloop(null)
        def before = SlotHub.handoffCount()
        when:
        def p = harness.runOnForeignThread {
            SlotHub.invokeAll([(short) 0], ShardServices.unbound(), { ctx ->
                throw new IllegalStateException('inline all boom')
            } as ShardFn)
        }
        then: 'the body exception is unwrapped out of the aggregated future, and no hand-off was counted'
        p.isComplete()
        p.getException() instanceof IllegalStateException
        p.getException().message.contains('inline all boom')
        SlotHub.handoffCount() == before
        cleanup:
        localPersist.oneSlot((short) 0).setSlotWorkerEventloop(bound)
    }

    def 'test post on an uninitialized slot counts a failure and does not throw'() {
        given:
        def before = SlotHub.postFailureCount()
        when:
        harness.runOnForeignThread {
            SlotHub.post((short) 99, ShardServices.unbound(), { ctx -> } as java.util.function.Consumer,
                    'SlotHubTest.uninitialized')
        }
        then:
        noExceptionThrown()
        SlotHub.postFailureCount() == before + 1
    }

    def 'test post runs inline on the owner thread'() {
        given:
        def slot = (short) 0
        def ran = new AtomicReference<Boolean>()
        when:
        harness.runOnWorker(workerOf(slot)) {
            SlotHub.post(slot, ShardServices.unbound(), { ctx -> ran.set(true) } as java.util.function.Consumer,
                    'SlotHubTest.inlineOk')
        }
        then:
        ran.get()
    }

    def 'test post without an event loop runs inline and counts a failure'() {
        given:
        def slot = (short) 0
        def oneSlot = localPersist.oneSlot(slot)
        def bound = oneSlot.getSlotWorkerEventloop()
        oneSlot.setSlotWorkerEventloop(null)
        def ok = new AtomicReference<Boolean>()
        def before = SlotHub.postFailureCount()
        when:
        harness.runOnForeignThread {
            SlotHub.post(slot, ShardServices.unbound(), { ctx -> ok.set(true) } as java.util.function.Consumer,
                    'SlotHubTest.noLoopOk')
            SlotHub.post(slot, ShardServices.unbound(), { ctx ->
                throw new IllegalStateException('no loop post boom')
            } as java.util.function.Consumer, 'SlotHubTest.noLoopFail')
        }
        then:
        ok.get()
        SlotHub.postFailureCount() == before + 1
        cleanup:
        oneSlot.setSlotWorkerEventloop(bound)
    }

    def 'test unbound services carry null components'() {
        when:
        def u = ShardServices.unbound()
        then:
        u.snowFlake() == null
        u.compressStats() == null
        u.trainSampleJob() == null
        u.sampleToTrainList().isEmpty()
        u.trainSampleListMaxSize() == 0
    }

    def 'test invoke on a slot with no bound handler uses the fallback services'() {
        given: 'a slot that keeps its event loop and owner but has no bound RequestHandler'
        def slot = (short) 0
        def oneSlot = localPersist.oneSlot(slot)
        def bound = oneSlot.getRequestHandler()
        oneSlot.setRequestHandler(null)
        def fb = fallbackOf(3)
        def stats = new AtomicReference<Object>()
        def done = new CountDownLatch(1)
        when:
        harness.runOnWorker(workerOf(slot)) {
            SlotHub.invoke(slot, fb, { ctx -> ctx.compressStats() } as ShardFn)
                    .whenComplete { r, e ->
                stats.set(r)
                done.countDown()
            }
        }
        then: 'the fallback services are used instead of throwing'
        done.await(5, TimeUnit.SECONDS)
        stats.get().is(fb.compressStats())
        cleanup:
        oneSlot.setRequestHandler(bound)
    }

    def 'test shard storage guard tolerates a null owner'() {
        given:
        def slot = localPersist.oneSlot((short) 0)
        def bound = slot.owner()
        slot.setOwner(null)
        when:
        def ctx = ShardContext.of(slot, ShardServices.unbound())
        then: 'a null owner is not worker-owned, so the guard is a no-op rather than an NPE'
        ctx.owner() == null
        cleanup:
        slot.setOwner(bound)
    }
}
