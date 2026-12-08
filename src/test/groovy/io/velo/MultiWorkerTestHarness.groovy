package io.velo

import io.activej.config.Config
import io.activej.eventloop.Eventloop
import io.velo.acl.AclUsers
import io.velo.command.BlockingList
import io.velo.command.BlockingZSet
import io.velo.command.SGroup
import io.velo.persist.Consts
import io.velo.persist.LocalPersist
import io.velo.reply.AsyncReply
import io.velo.reply.CommandResult
import io.velo.reply.IntegerReply
import io.velo.reply.OKReply
import io.velo.reply.Reply
import io.velo.task.TaskRunnable

import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicReference

/**
 * Test harness: 2-4 real slot-worker event loops with bound {@link RequestHandler} / {@link io.velo.persist.OneSlot}
 * / {@link ShardOwner}.
 * <p>
 * The wiring mirrors {@code MultiWorkerServer.onStart()} for everything the slot workers need — owners bound on
 * their own worker threads, snow flake / train sample job / compress stats bound to their owner, {@code LocalPersist}
 * slots plus runtime bindings, {@code BlockingList} / {@code BlockingZSet} inners, ACL users, index handler pool and
 * the socket inspector — except for the net-worker event loops and the primary reactor, which a spec drives itself.
 * <p>
 * Only public / same-package / {@code @TestOnly} APIs are used; no visibility bypass, so
 * {@code scripts/test_field_access_check.sh --include-methods} stays at 0 issues.
 */
class MultiWorkerTestHarness {
    final int slotWorkers
    final short slotNumber
    final byte netWorkers = 1
    final Config config
    final Eventloop[] loops
    final ShardOwner[] owners
    final SnowFlake[] snowFlakes
    final RequestHandler[] handlers
    final TaskRunnable[] taskRunnables
    final SocketInspector socketInspector

    MultiWorkerTestHarness(int slotWorkers = 2, short slotNumber = 4) {
        assert slotWorkers >= 2 && slotWorkers <= 4
        assert slotNumber >= slotWorkers
        this.slotWorkers = slotWorkers
        this.slotNumber = slotNumber
        this.config = Config.create()

        loops = new Eventloop[slotWorkers]
        owners = new ShardOwner[slotWorkers]
        snowFlakes = new SnowFlake[slotWorkers]
        handlers = new RequestHandler[slotWorkers]
        taskRunnables = new TaskRunnable[slotWorkers]

        for (int i = 0; i < slotWorkers; i++) {
            def loopQ = new LinkedBlockingQueue<Eventloop>()
            def loop = Eventloop.builder()
                    .withThreadName('harness-slot-worker-' + i)
                    .withIdleInterval(Duration.ofMillis(20))
                    .build()
            loop.keepAlive(true)
            Thread.start {
                loopQ.put(loop)
                loop.run()
            }
            def started = loopQ.take()
            def ready = new CountDownLatch(1)
            started.execute { ready.countDown() }
            assert ready.await(5, TimeUnit.SECONDS)
            loops[i] = started

            def owner = new ShardOwner(i, started)
            def bound = new CountDownLatch(1)
            started.execute {
                ShardOwner.bindOnWorkerThread(owner)
                bound.countDown()
            }
            assert bound.await(5, TimeUnit.SECONDS)
            owners[i] = owner
        }

        for (int i = 0; i < slotWorkers; i++) {
            snowFlakes[i] = new SnowFlake(1, 1)
            handlers[i] = new RequestHandler((byte) i, (byte) slotWorkers, slotNumber, snowFlakes[i], config)
            handlers[i].snowFlake.bindOwner(owners[i])
            handlers[i].trainSampleJob.bindOwner(owners[i])
            handlers[i].compressStats.bindOwner(owners[i])
            taskRunnables[i] = new TaskRunnable((byte) i, (byte) slotWorkers)
            // same wiring as MultiWorkerServer.eventloopAsScheduler, minus arm(...) so no background doTask runs
            taskRunnables[i].setSlotWorkerEventloop(loops[i])
            taskRunnables[i].setRequestHandler(handlers[i])
        }

        if (!ConfForGlobal.netListenAddress) {
            ConfForGlobal.netListenAddress = 'localhost:7379'
        }
        // publish the worker / slot counts the way beforeCreateHandler does, so slot parsing can resolve them
        ConfForGlobal.slotNumber = slotNumber
        ConfForGlobal.netWorkers = netWorkers
        ConfForGlobal.slotWorkers = (byte) slotWorkers

        def localPersist = LocalPersist.instance
        localPersist.resetForTest()
        localPersist.initSlots(netWorkers, slotNumber, snowFlakes, Consts.persistDir, config, (byte) slotWorkers)
        localPersist.initSlotRuntimeBindings(loops, handlers, owners)
        localPersist.initSlotTaskRunnables(taskRunnables)

        BlockingList.initBySlotWorkerOwners(owners)
        BlockingZSet.initBySlotWorkerOwners(owners)

        AclUsers.getInstance().initBySlotWorkerEventloopArray(loops)
        AclUsers.getInstance().loadAclFile()

        localPersist.startIndexHandlerPool()

        socketInspector = new SocketInspector(netWorkers, slotWorkers)
        socketInspector.initByNetWorkerEventloopArray(loops, loops)
        localPersist.setSocketInspector(socketInspector)

        MultiWorkerServer.STATIC_GLOBAL_V.socketInspector = socketInspector
        MultiWorkerServer.STATIC_GLOBAL_V.slotWorkerOwners = owners
    }

    /**
     * Runs the closure on slot worker {@code i} and waits for it, rethrowing whatever it threw.
     *
     * @param i the slot worker index
     * @param c the closure to run
     * @return the closure's return value
     */
    def runOnWorker(int i, Closure c) {
        def result = new AtomicReference<Object>()
        def error = new AtomicReference<Throwable>()
        def done = new CountDownLatch(1)
        loops[i].execute {
            try {
                result.set(c.call())
            } catch (Throwable t) {
                error.set(t)
            } finally {
                done.countDown()
            }
        }
        assert done.await(10, TimeUnit.SECONDS)
        if (error.get() != null) {
            throw error.get()
        }
        return result.get()
    }

    /**
     * Runs the closure on a fresh thread that owns no slot worker, and waits for it, rethrowing whatever it threw.
     *
     * @param c the closure to run
     * @return the closure's return value
     */
    def runOnForeignThread(Closure c) {
        def result = new AtomicReference<Object>()
        def error = new AtomicReference<Throwable>()
        def done = new CountDownLatch(1)
        Thread.start {
            try {
                result.set(c.call())
            } catch (Throwable t) {
                error.set(t)
            } finally {
                done.countDown()
            }
        }
        assert done.await(10, TimeUnit.SECONDS)
        if (error.get() != null) {
            throw error.get()
        }
        return result.get()
    }

    /**
     * Asserts that every initialized slot has a non-null slot-worker event loop AND a non-null
     * {@link RequestHandler} — the D12 precondition the migrated {@code SlotHub} paths resolve against.
     * <p>
     * The {@code getRequestHandler()} half is new: {@code OwnershipViolationTest} asserts only the
     * event-loop half, so nothing in the tree previously checked the handler binding.
     */
    void assertEverySlotBound() {
        def localPersist = LocalPersist.instance
        for (var oneSlot : localPersist.initializedOneSlots()) {
            assert oneSlot.getSlotWorkerEventloop() != null :
                    "slot ${oneSlot.slot()} has no slot-worker event loop"
            assert oneSlot.getRequestHandler() != null :
                    "slot ${oneSlot.slot()} has no bound RequestHandler"
        }
    }

    /**
     * @param key the key
     * @return the index of the slot worker that owns {@code key}
     */
    int workerOfKey(String key) {
        (int) (BaseCommand.slot(key, slotNumber).slot() % slotWorkers)
    }

    /**
     * @param worker the wanted slot worker index
     * @param prefix a key prefix, so several distinct keys can be produced for one worker
     * @return a key that hashes to {@code worker}
     */
    String keyForWorker(int worker, String prefix = 'mw') {
        for (int i = 0; i < 500; i++) {
            def key = "${prefix}${worker}k${i}"
            if (workerOfKey(key) == worker) {
                return key
            }
        }
        throw new IllegalStateException("no key hashes to worker ${worker}")
    }

    /**
     * Runs {@code c} on the slot worker that owns {@code key}.
     *
     * @param key the key whose owner runs the closure
     * @param c   the closure to run
     * @return the closure's return value
     */
    def runOnKeyOwner(String key, Closure c) {
        runOnWorker(workerOfKey(key), c)
    }

    /**
     * Runs {@code c} on a slot worker that does <b>not</b> own {@code key}, so any {@code SlotHub} call
     * for that key has to cross a thread boundary.
     *
     * @param key the key whose owner must not be the running worker
     * @param c   the closure to run
     * @return the closure's return value
     */
    def runOffKeyOwner(String key, Closure c) {
        runOnWorker((workerOfKey(key) + 1) % slotWorkers, c)
    }

    /**
     * Awaits a reply: an {@link AsyncReply} still carrying a pending future is joined, so an exception
     * thrown inside a {@code ShardFn} body becomes a test failure instead of a reply nobody ever looks
     * at.
     *
     * @param reply          the result a command returned
     * @param timeoutSeconds how long to wait for a pending future
     * @return the completed reply
     */
    static Reply awaitReply(CommandResult reply, long timeoutSeconds = 10) {
        if (reply instanceof AsyncReply) {
            return (reply as AsyncReply).future.get(timeoutSeconds, TimeUnit.SECONDS) as Reply
        }
        return reply as Reply
    }

    /**
     * @return the number of {@code SlotHub} hand-offs dispatched to another slot worker so far
     */
    static long handoffCount() {
        SlotHub.handoffCount()
    }

    private SGroup newStringGroup() {
        def g = new SGroup(null, null, null)
        g.from(BaseCommand.mockAGroup((byte) 0, (byte) slotWorkers, slotNumber))
        return g
    }

    /**
     * Writes a string value through the real slot storage path, on the slot worker that owns
     * {@code key}. The reply is awaited, so a failure inside the write becomes a test failure.
     *
     * @param key   the key to write
     * @param value the string value
     */
    void seedString(String key, String value) {
        def reply = runOnKeyOwner(key) { newStringGroup().execute("set ${key} ${value}") }
        def awaited = awaitReply(reply)
        assert awaited == OKReply.INSTANCE : "seeding ${key} returned ${awaited}"
    }

    /**
     * Reads a string value on the slot worker that owns {@code key}, through the real slot storage path.
     *
     * @param key the key to read
     * @return the string value, or null when the key is absent
     */
    String readStringOnOwner(String key) {
        def s = BaseCommand.slot(key, slotNumber)
        def localPersist = LocalPersist.instance
        return runOnKeyOwner(key) {
            def g = newStringGroup()
            def ctx = ShardContext.of(localPersist.oneSlot(s.slot()), g.servicesSnapshot())
            def bytes = ShardStorage.get(ctx, ShardOpts.of(g), s, true, new Integer[0])
            return bytes == null ? null : new String(bytes)
        }
    }

    /**
     * Runs {@code c} and returns how many {@code SlotHub} hand-offs it dispatched, so a spec can assert
     * that a cross-slot hand-off really happened rather than only that a reply came back.
     *
     * @param c the closure to run
     * @return the hand-off count delta
     */
    static long handoffDelta(Closure c) {
        def before = SlotHub.handoffCount()
        c.call()
        // the target loop may still be running the body; give the counter a moment to settle
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5)
        while (System.nanoTime() < deadline && SlotHub.handoffCount() == before) {
            Thread.sleep(5)
        }
        return SlotHub.handoffCount() - before
    }

    /**
     * @param reply an integer reply, including the {@code IntegerReply.REPLY_0} / {@code REPLY_1}
     *              singletons, which are anonymous {@code Reply} implementations rather than
     *              {@code IntegerReply} instances
     * @return the integer value the reply carries
     */
    static long integerOf(Reply reply) {
        if (reply instanceof IntegerReply) {
            return (reply as IntegerReply).integer
        }
        def sb = new StringBuilder()
        reply.dumpForTest(sb, 0)
        return Long.parseLong(sb.toString().trim())
    }

    /**
     * Waits up to {@code timeoutSeconds} for an asynchronous observable, without blocking any event loop.
     *
     * @param cond           the condition to poll
     * @param timeoutSeconds how long to wait
     */
    static void awaitTrue(Closure<Boolean> cond, long timeoutSeconds = 5) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(timeoutSeconds)
        while (System.nanoTime() < deadline) {
            if (cond.call()) {
                return
            }
            Thread.sleep(10)
        }
        assert cond.call()
    }

    /**
     * Stops the handlers and task runnables, breaks the loops and resets {@code LocalPersist}.
     */
    void stop() {
        handlers.each { it.stop() }
        taskRunnables.each { it.stop() }
        loops.each { it.breakEventloop() }
        def localPersist = LocalPersist.instance
        localPersist.cleanUp()
        localPersist.resetForTest()
        Consts.persistDir.deleteDir()
    }
}
