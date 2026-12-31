package io.velo.command

import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicReference

import io.activej.eventloop.Eventloop
import spock.lang.Specification

import io.velo.BaseCommand
import io.velo.ConfForSlot
import io.velo.MultiWorkerTestHarness
import io.velo.SocketInspector
import io.velo.SocketInspectorTest
import io.velo.decode.Request
import io.velo.mock.InMemoryGetSet
import io.velo.persist.Consts
import io.velo.persist.LocalPersist
import io.velo.persist.LocalPersistTest
import io.velo.repl.v2.BinlogPayloadCodec
import io.velo.repl.v2.DownstreamRegistry
import io.velo.repl.v2.ReplPayloads
import io.velo.repl.v2.RoleController
import io.velo.repl.v2.UpstreamSession
import io.velo.repl.v2.UpstreamTransport
import io.velo.reply.AsyncReply
import io.velo.reply.CommandResult
import io.velo.reply.ErrorReply
import io.velo.reply.IntegerReply
import io.velo.reply.Reply

class WGroupTest extends Specification {
    final short slot = 0
    def _WGroup = new WGroup(null, null, null)

    def 'test parse slot'() {
        given:
        def data2 = new byte[2][]
        int slotNumber = 128
        data2[1] = 'a'.bytes

        when:
        def sList = _WGroup.parseSlots('wx', data2, slotNumber)
        then:
        sList.size() == 0
    }

    def 'test handle'() {
        given:
        def wGroup = new WGroup(null, null, null)
        wGroup.from(BaseCommand.mockAGroup())

        expect:
        wGroup.execute(input) == expected

        where:
        input  | expected
        'wait' | ErrorReply.FORMAT
        'wx'   | ErrorReply.UNKNOWN_COMMAND('wx')
    }

    private static Reply awaitReply(CommandResult reply, long timeoutMs = 2000L) {
        if (reply instanceof AsyncReply) {
            return ((AsyncReply) reply).future.get(timeoutMs, TimeUnit.MILLISECONDS)
        }
        return reply as Reply
    }

    def 'test wait'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()
        def socket = SocketInspectorTest.mockTcpSocket()

        def wGroup = new WGroup(null, null, socket)
        wGroup.byPassGetSet = inMemoryGetSet
        wGroup.from(BaseCommand.mockAGroup())

        and:
        def localPersist = LocalPersist.instance
        LocalPersistTest.prepareLocalPersist()
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)
        def bucketsPerSlot = ConfForSlot.global.confBucket.bucketsPerSlot

        and: 'append a record so seqBinlog has a positive headLsn'
        oneSlot.dynConfig.setBinlogOn(true)
        long targetLsn = oneSlot.seqBinlog.append(new BinlogPayloadCodec.UpdateSeqPayload(1L, 0L).toRecord())
        long replId = oneSlot.seqBinlog.replId()

        and:
        def eventloop = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(20))
                .build()
        eventloop.keepAlive(true)
        def started = new CountDownLatch(1)
        Thread.start {
            started.countDown()
            eventloop.run()
        }
        assert started.await(2, TimeUnit.SECONDS)
        Thread.sleep(50)
        localPersist.fixSlotThreadId(slot, eventloop.eventloopThread.threadId())
        oneSlot.slotWorkerEventloop = eventloop

        DownstreamRegistry.TimerScheduler noOpTimer = { long d, Runnable r -> ({ -> } as DownstreamRegistry.Cancellable) }

        def runOnLoop = { Runnable task ->
            def latch = new CountDownLatch(1)
            eventloop.execute {
                try {
                    task.run()
                } finally {
                    latch.countDown()
                }
            }
            assert latch.await(2, TimeUnit.SECONDS)
        }

        when: 'argument validation errors'
        then:
        wGroup.execute('wait 1 -1') == new ErrorReply('timeout is negative')
        wGroup.execute('wait a 0') == ErrorReply.INVALID_INTEGER
        wGroup.execute('wait 0 a') == new ErrorReply('timeout is not an integer or out of range')

        when: 'client has no prior writes (lastSetLsn == 0): counts distinct connected non-snapshot replicas immediately'
        runOnLoop {
            oneSlot.downstreamRegistry.handleHello(1L,
                    new ReplPayloads.HelloPayload((short) 1, bucketsPerSlot, '127.0.0.1:6380', replId, 0L))
            // Second replica in FULL_SNAPSHOT (savedReplId=0 -> inSnapshot=true) must NOT be counted
            oneSlot.downstreamRegistry.handleHello(10L,
                    new ReplPayloads.HelloPayload((short) 1, bucketsPerSlot, '127.0.0.1:6390', 0L, 0L))
        }
        def reply = wGroup.execute('wait 1 1000')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1L

        when: 'the client has no writes but only one replica is online, so numreplicas 2 is out of reach'
        def noWriteHolder = new AtomicReference<CommandResult>()
        long startedAt = System.currentTimeMillis()
        runOnLoop { noWriteHolder.set(wGroup.execute('wait 2 100')) }
        def timedReply = awaitReply(noWriteHolder.get())
        def waitedMs = System.currentTimeMillis() - startedAt

        then: 'as in Redis, WAIT blocks for the timeout and then answers the number of online replicas'
        noWriteHolder.get() instanceof AsyncReply
        (timedReply as IntegerReply).integer == 1L
        waitedMs >= 80L

        when: 'the client has no writes and the online replicas reach numreplicas'
        long immediateAt = System.currentTimeMillis()
        runOnLoop { noWriteHolder.set(wGroup.execute('wait 1 100000')) }
        def immediateReply = awaitReply(noWriteHolder.get())

        then: 'WAIT answers at once, without waiting'
        immediateReply instanceof IntegerReply
        (immediateReply as IntegerReply).integer == 1L
        System.currentTimeMillis() - immediateAt < 1000L

        when: 'the client has no writes, the timeout is 0 and numreplicas 2 is out of reach'
        runOnLoop { noWriteHolder.set(wGroup.execute('wait 2 0')) }

        then: 'WAIT has no deadline and does not answer'
        noWriteHolder.get() instanceof AsyncReply
        (noWriteHolder.get() as AsyncReply).isDone() == false

        when: 'a second replica comes online'
        runOnLoop {
            oneSlot.downstreamRegistry.handleHello(20L,
                    new ReplPayloads.HelloPayload((short) 1, bucketsPerSlot, '127.0.0.1:6385', replId, 0L))
        }

        then: 'the wait answers 2 as soon as the replicas reach numreplicas'
        ((noWriteHolder.get() as AsyncReply).future.get(5, TimeUnit.SECONDS) as IntegerReply).integer == 2L

        when: 'the second replica is removed again'
        runOnLoop { oneSlot.downstreamRegistry.onDisconnect(20L) }

        then: 'the first replica and the one still in full snapshot remain'
        oneSlot.downstreamRegistry.sessionCount() == 2

        when: 'WAIT on a replica node with lastSetLsn == 0 returns Redis replica error'
        def rcTempDir = File.createTempDir('velo-wgroup-rc-', '')
        def stubOps = Stub(RoleController.SlotRoleOperations) {
            initializedSlots() >> ([] as short[])
            persistDir() >> rcTempDir
            runOnSlot(_, _) >> { short s, Runnable r -> r.run() }
        }
        def slaveController = new RoleController(stubOps)
        slaveController.demoteToSlave('127.0.0.1', 6379, null)
        RoleController.setInstanceForTest(slaveController)
        reply = wGroup.execute('wait 1 1000')
        then:
        reply == new ErrorReply('WAIT cannot be used with replica instances. Please also note that since Redis 4.0 if a replica is configured to be writable (which is not the default) writes to replicas are just local and are not propagated.')

        when: 'restore master role and drop snapshot replica'
        RoleController.resetForTest()
        rcTempDir.deleteDir()
        runOnLoop {
            oneSlot.downstreamRegistry.onDisconnect(10L)
        }
        then:
        oneSlot.downstreamRegistry.sessionCount() == 1

        when: 'client has a write on a replica slot: WAIT is rejected with explicit error'
        SocketInspector.createUserDataIfNotSet(socket).recordLastLsn(slot, targetLsn)
        oneSlot.setUpstreamSession(new UpstreamSession(
                oneSlot, (short) 1, '127.0.0.1', 6379, '127.0.0.1:6380',
                Stub(UpstreamTransport), Stub(UpstreamSession.CheckpointStore), noOpTimer))
        reply = wGroup.execute('wait 1 100')
        then:
        reply == new ErrorReply('WAIT cannot be used with replica instances. Please also note that since Redis 4.0 if a replica is configured to be writable (which is not the default) writes to replicas are just local and are not propagated.')

        when: 'as master with 1 lagging replica: WAIT blocks and times out returning 0'
        oneSlot.setUpstreamSession(null)
        reply = wGroup.execute('wait 2 100')
        def resolved = awaitReply(reply)
        then:
        reply instanceof AsyncReply
        resolved instanceof IntegerReply
        (resolved as IntegerReply).integer == 0L

        when: 'replica 1 acknowledges targetLsn; WAIT 2 times out returning 1'
        runOnLoop {
            oneSlot.downstreamRegistry.handleFetch(1L, new ReplPayloads.FetchPayload(targetLsn, 1024, 0), noOpTimer)
        }
        SocketInspector.createUserDataIfNotSet(socket).recordLastLsn(slot, targetLsn)
        reply = wGroup.execute('wait 2 100')
        resolved = awaitReply(reply)
        then:
        reply instanceof AsyncReply
        resolved instanceof IntegerReply
        (resolved as IntegerReply).integer == 1L

        when: 'both replicas already caught up: WAIT 2 completes immediately without waiting for timeout'
        runOnLoop {
            oneSlot.downstreamRegistry.handleHello(2L,
                    new ReplPayloads.HelloPayload((short) 1, bucketsPerSlot, '127.0.0.1:6381', replId, targetLsn))
        }
        SocketInspector.createUserDataIfNotSet(socket).recordLastLsn(slot, targetLsn)
        long beginMillis = System.currentTimeMillis()
        reply = wGroup.execute('wait 2 500')
        resolved = awaitReply(reply)
        then:
        resolved instanceof IntegerReply
        (resolved as IntegerReply).integer == 2L
        System.currentTimeMillis() - beginMillis < 400

        when: 'event-driven wakeup: 3rd replica acks at ~40ms, waking WAIT 3 long before 500ms timeout'
        runOnLoop {
            oneSlot.downstreamRegistry.handleHello(3L,
                    new ReplPayloads.HelloPayload((short) 1, bucketsPerSlot, '127.0.0.1:6382', replId, 0L))
        }
        SocketInspector.createUserDataIfNotSet(socket).recordLastLsn(slot, targetLsn)
        long beginWake = System.currentTimeMillis()
        reply = wGroup.execute('wait 3 500')
        then:
        reply instanceof AsyncReply

        when:
        Thread.sleep(40)
        runOnLoop {
            oneSlot.downstreamRegistry.handleFetch(3L, new ReplPayloads.FetchPayload(targetLsn, 1024, 0), noOpTimer)
        }
        resolved = awaitReply(reply)
        then:
        resolved instanceof IntegerReply
        (resolved as IntegerReply).integer == 3L
        System.currentTimeMillis() - beginWake < 450

        when: 'timeout 0 has no deadline and wakes when 4th replica acks'
        runOnLoop {
            oneSlot.downstreamRegistry.handleHello(4L,
                    new ReplPayloads.HelloPayload((short) 1, bucketsPerSlot, '127.0.0.1:6383', replId, 0L))
        }
        SocketInspector.createUserDataIfNotSet(socket).recordLastLsn(slot, targetLsn)
        reply = wGroup.execute('wait 4 0')
        then:
        reply instanceof AsyncReply
        !(reply as AsyncReply).isDone()

        when:
        Thread.sleep(40)
        runOnLoop {
            oneSlot.downstreamRegistry.handleFetch(4L, new ReplPayloads.FetchPayload(targetLsn, 1024, 0), noOpTimer)
        }
        resolved = awaitReply(reply)
        then:
        resolved instanceof IntegerReply
        (resolved as IntegerReply).integer == 4L

        when: 'numreplicas <= 0 answers immediately with current ack count'
        SocketInspector.createUserDataIfNotSet(socket).recordLastLsn(slot, targetLsn)
        resolved = awaitReply(wGroup.execute('wait 0 0'))
        def resolvedNeg = awaitReply(wGroup.execute('wait -1 100'))
        then:
        (resolved as IntegerReply).integer == 4L
        (resolvedNeg as IntegerReply).integer == 4L

        when: 'inline slot-owned thread execution path (immediate + deferred)'
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        oneSlot.slotWorkerEventloop = null
        SocketInspector.createUserDataIfNotSet(socket).recordLastLsn(slot, targetLsn)
        def inlineImmediate = wGroup.execute('wait 4 100')
        SocketInspector.createUserDataIfNotSet(socket).recordLastLsn(slot, targetLsn)
        def inlineDeferred = wGroup.execute('wait 5 0')
        oneSlot.downstreamRegistry.handleHello(5L,
                new ReplPayloads.HelloPayload((short) 1, bucketsPerSlot, '127.0.0.1:6384', replId, 0L))
        oneSlot.downstreamRegistry.handleFetch(5L, new ReplPayloads.FetchPayload(targetLsn, 1024, 0), noOpTimer)
        then:
        inlineImmediate instanceof IntegerReply
        (inlineImmediate as IntegerReply).integer == 4L
        inlineDeferred instanceof AsyncReply
        (inlineDeferred as AsyncReply).isDone()
        ((inlineDeferred as AsyncReply).future.getNow(null) as IntegerReply).integer == 5L

        when: 'WAIT N 0 wakes immediately with 0 when DownstreamRegistry.closeAll() runs (demotion/failover)'
        def newTargetLsn = oneSlot.seqBinlog.append(new BinlogPayloadCodec.UpdateSeqPayload(2L, 0L).toRecord())
        SocketInspector.createUserDataIfNotSet(socket).recordLastLsn(slot, newTargetLsn)
        def blockedWait = wGroup.execute('wait 1 0')
        then:
        blockedWait instanceof AsyncReply
        !(blockedWait as AsyncReply).isDone()

        when:
        oneSlot.downstreamRegistry.closeAll()
        then:
        (blockedWait as AsyncReply).isDone()
        ((blockedWait as AsyncReply).future.getNow(null) as IntegerReply).integer == 0L

        when: 'a client retains a high LSN from before SeqBinlog.rebase() on the same socket'
        def ud = SocketInspector.createUserDataIfNotSet(socket)
        ud.clearLastLsnBySlot()
        long oldReplId = oneSlot.getSeqBinlog().replId()
        long oldHighLsn = 0L
        10.times { i ->
            oldHighLsn = oneSlot.getSeqBinlog().append(new BinlogPayloadCodec.UpdateSeqPayload(100L + i, 0L).toRecord())
        }
        ud.recordLastLsn(slot, oldReplId, oldHighLsn)

        and: 'the slot rebases to a new replId with headLsn reset to 0 and a replica connects on the new replId'
        long newReplId = oldReplId + 777L
        oneSlot.getSeqBinlog().rebase(newReplId)
        oneSlot.getDownstreamRegistry().handleHello(99L,
                new ReplPayloads.HelloPayload((short) 1, bucketsPerSlot, '127.0.0.1:6399', newReplId, 0L))
        def afterRebaseNoNewWrite = awaitReply(wGroup.execute('wait 1 200'))

        then: 'the stale old-replId entry is treated as superseded instead of stalling WAIT forever'
        (afterRebaseNoNewWrite as IntegerReply).integer == 1L

        when: 'the client writes a new smaller LSN under the new replId and the replica lags at 0'
        long newLowLsn = oneSlot.getSeqBinlog().append(new BinlogPayloadCodec.UpdateSeqPayload(200L, 0L).toRecord())
        assert newLowLsn < oldHighLsn
        ud.recordLastLsn(slot, newReplId, newLowLsn)
        def afterNewWriteLagging = wGroup.execute('wait 1 50')

        then: 'WAIT blocks for the new low LSN and does not answer immediately'
        afterNewWriteLagging instanceof AsyncReply
        !(afterNewWriteLagging as AsyncReply).isDone()

        when: 'the replica acknowledges the new low LSN'
        oneSlot.getDownstreamRegistry().handleFetch(99L,
                new ReplPayloads.FetchPayload(newLowLsn, 1024, 0), noOpTimer)

        then: 'the entry was replaced (not clamped to oldHighLsn) and WAIT settles with 1'
        (afterNewWriteLagging as AsyncReply).isDone()
        ((afterNewWriteLagging as AsyncReply).future.getNow(null) as IntegerReply).integer == 1L

        cleanup:
        RoleController.resetForTest()
        eventloop.breakEventloop()
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test wait counts the replicas caught up in every written slot'() {
        given: 'two slots, the client wrote on both of them'
        def socket = SocketInspectorTest.mockTcpSocket()
        def wGroup = new WGroup(null, null, socket)
        wGroup.from(BaseCommand.mockAGroup())

        LocalPersistTest.prepareLocalPersist((byte) 1, (short) 2)
        def localPersist = LocalPersist.instance
        def oneSlot0 = localPersist.oneSlot((short) 0)
        def oneSlot1 = localPersist.oneSlot((short) 1)
        def bucketsPerSlot = ConfForSlot.global.confBucket.bucketsPerSlot

        and: 'the slots run on their own event loop, the registry of a slot belongs to its worker thread'
        def eventloop = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(20))
                .build()
        eventloop.keepAlive(true)
        def started = new CountDownLatch(1)
        Thread.start {
            started.countDown()
            eventloop.run()
        }
        assert started.await(2, TimeUnit.SECONDS)
        Thread.sleep(50)
        localPersist.fixSlotThreadId((short) 0, eventloop.eventloopThread.threadId())
        localPersist.fixSlotThreadId((short) 1, eventloop.eventloopThread.threadId())
        oneSlot0.slotWorkerEventloop = eventloop
        oneSlot1.slotWorkerEventloop = eventloop

        def runOnLoop = { Runnable task ->
            def latch = new CountDownLatch(1)
            eventloop.execute {
                try {
                    task.run()
                } finally {
                    latch.countDown()
                }
            }
            assert latch.await(2, TimeUnit.SECONDS)
        }

        and: 'binlog on, so the writes of the session have an lsn'
        oneSlot0.dynConfig.setBinlogOn(true)
        oneSlot1.dynConfig.setBinlogOn(true)
        def userData = SocketInspector.createUserDataIfNotSet(socket)

        and: 'the writes of the session, one per slot'
        long lsn0 = oneSlot0.seqBinlog.append(new BinlogPayloadCodec.UpdateSeqPayload(1L, 0L).toRecord())
        long lsn1Behind = oneSlot1.seqBinlog.append(new BinlogPayloadCodec.UpdateSeqPayload(2L, 0L).toRecord())
        long lsn1 = oneSlot1.seqBinlog.append(new BinlogPayloadCodec.UpdateSeqPayload(3L, 0L).toRecord())

        and: 'one replica, caught up on slot 0 but one record behind on slot 1'
        runOnLoop {
            oneSlot0.downstreamRegistry.handleHello(1L,
                    new ReplPayloads.HelloPayload((short) 2, bucketsPerSlot, '127.0.0.1:6380', oneSlot0.seqBinlog.replId(), lsn0))
            oneSlot1.downstreamRegistry.handleHello(2L,
                    new ReplPayloads.HelloPayload((short) 2, bucketsPerSlot, '127.0.0.1:6380', oneSlot1.seqBinlog.replId(), lsn1Behind))
        }

        when: 'the client waits, the last write of the session was on slot 0'
        SocketInspector.createUserDataIfNotSet(socket).recordLastLsn((short) 1, lsn1)
        SocketInspector.createUserDataIfNotSet(socket).recordLastLsn((short) 0, lsn0)
        def reply = wGroup.execute('wait 1 100')
        def resolved = awaitReply(reply)
        then: 'the replica is not caught up on slot 1, so it does not count'
        (resolved as IntegerReply).integer == 0L

        when: 'the replica catches up on slot 1 as well'
        DownstreamRegistry.TimerScheduler noOpTimer = { long d, Runnable r -> ({ -> } as DownstreamRegistry.Cancellable) }
        runOnLoop {
            oneSlot1.downstreamRegistry.handleFetch(2L, new ReplPayloads.FetchPayload(lsn1, 1024, 0), noOpTimer)
        }
        SocketInspector.createUserDataIfNotSet(socket).recordLastLsn((short) 1, lsn1)
        SocketInspector.createUserDataIfNotSet(socket).recordLastLsn((short) 0, lsn0)
        def reply2 = wGroup.execute('wait 1 500')
        def resolved2 = awaitReply(reply2)
        then: 'now the replica is caught up in both slots, so it counts'
        (resolved2 as IntegerReply).integer == 1L
        // the net worker clears the table when it writes the WAIT reply; execute() has no net worker,
        // so the spec does it here, exactly as MultiWorkerServer.clearWaitTableIfWait would
        userData.clearLastLsnBySlot()

        when: 'the written slot was released, there is nothing to wait for'
        runOnLoop {
            localPersist.releaseOneSlot((short) 1)
        }
        SocketInspector.createUserDataIfNotSet(socket).recordLastLsn((short) 1, lsn1)
        def releasedReply = awaitReply(wGroup.execute('wait 1 100'))
        then: 'the reply is 0, the released slot has no replicas to wait for'
        releasedReply == IntegerReply.REPLY_0

        when: 'one written slot was released while the other still has its caught up replica'
        SocketInspector.createUserDataIfNotSet(socket).recordLastLsn((short) 1, lsn1)
        SocketInspector.createUserDataIfNotSet(socket).recordLastLsn((short) 0, lsn0)
        def mixedReply = awaitReply(wGroup.execute('wait 1 100'))

        then: 'no replica can be caught up on the released slot, so the intersection is empty and the reply is 0'
        mixedReply == IntegerReply.REPLY_0

        when: 'the same WAIT runs bound to a request, as on the server: the slot worker records the unsatisfiable slot for the net worker'
        short s0 = 0
        short s1 = 1
        def waitData = ['wait'.bytes, '1'.bytes, '100'.bytes] as byte[][]
        def request = new Request(waitData, false, false)
        wGroup.resetContext('wait', waitData, socket, request)
        def recordedReply = awaitReply(wGroup.handle())

        then: 'the reply is the rule, the released slot is on the request, and the table is untouched — only the net worker drops'
        recordedReply == IntegerReply.REPLY_0
        request.waitUnsatisfiableSlots() == [s1]
        userData.getLastLsnBySlot() == [(s0): lsn0, (s1): lsn1]

        when: 'every such slot is recorded, not only the first one met: slot 0 is as slave as well'
        oneSlot0.setUpstreamSession(new UpstreamSession(oneSlot0, (short) 2, '127.0.0.1', 6379, '127.0.0.1:6380',
                Stub(UpstreamTransport), Stub(UpstreamSession.CheckpointStore), noOpTimer))
        def requestBoth = new Request(waitData, false, false)
        wGroup.resetContext('wait', waitData, socket, requestBoth)
        def bothReply = awaitReply(wGroup.handle())

        then: 'both slots are on the request, the reply is the rule reply of the first one met, the table is still untouched'
        (requestBoth.waitUnsatisfiableSlots() as Set) == [s0, s1] as Set
        bothReply == IntegerReply.REPLY_0 ||
                bothReply == new ErrorReply('WAIT cannot be used with replica instances. Please also note that since Redis 4.0 if a replica is configured to be writable (which is not the default) writes to replicas are just local and are not propagated.')
        userData.getLastLsnBySlot() == [(s0): lsn0, (s1): lsn1]
        oneSlot0.setUpstreamSession(null)

        cleanup:
        RoleController.resetForTest()
        eventloop.breakEventloop()
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test wait records every unsatisfiable slot for the net worker whichever is met first'() {
        given: 'four slots on one loop, binlog on; the client wrote on all of them'
        def socket = SocketInspectorTest.mockTcpSocket()
        def wGroup = new WGroup(null, null, socket)
        wGroup.from(BaseCommand.mockAGroup())

        LocalPersistTest.prepareLocalPersist((byte) 1, (short) 4)
        def localPersist = LocalPersist.instance
        def eventloop = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(20))
                .build()
        eventloop.keepAlive(true)
        def started = new CountDownLatch(1)
        Thread.start {
            started.countDown()
            eventloop.run()
        }
        assert started.await(2, TimeUnit.SECONDS)
        Thread.sleep(50)
        for (short s = 0; s < 4; s++) {
            localPersist.fixSlotThreadId(s, eventloop.eventloopThread.threadId())
            localPersist.oneSlot(s).slotWorkerEventloop = eventloop
            localPersist.oneSlot(s).dynConfig.setBinlogOn(true)
        }
        def runOnLoop = { Runnable task ->
            def latch = new CountDownLatch(1)
            eventloop.execute {
                try {
                    task.run()
                } finally {
                    latch.countDown()
                }
            }
            assert latch.await(2, TimeUnit.SECONDS)
        }
        def userData = SocketInspector.createUserDataIfNotSet(socket)
        def noOpTimer = { long d, Runnable r -> ({ -> } as DownstreamRegistry.Cancellable) }
        Map<Short, Long> writes = [:]
        for (short s = 0; s < 4; s++) {
            writes[s] = localPersist.oneSlot(s).seqBinlog.append(new BinlogPayloadCodec.UpdateSeqPayload(s + 1L, 0L).toRecord())
        }

        and: 'slots 1 and 2 are released, slots 0 and 3 are as slave'
        runOnLoop {
            localPersist.releaseOneSlot((short) 1)
            localPersist.releaseOneSlot((short) 2)
            for (short s : [(short) 0, (short) 3] as short[]) {
                def oneSlot = localPersist.oneSlot(s)
                oneSlot.setUpstreamSession(new UpstreamSession(oneSlot, (short) 4, '127.0.0.1', 6379, '127.0.0.1:6380',
                        Stub(UpstreamTransport), Stub(UpstreamSession.CheckpointStore), noOpTimer))
            }
        }
        writes.each { short s, long lsn -> userData.recordLastLsn(s, lsn) }

        when: 'the WAIT runs bound to a request'
        def waitData = ['wait'.bytes, '1'.bytes, '100'.bytes] as byte[][]
        def request = new Request(waitData, false, false)
        wGroup.resetContext('wait', waitData, socket, request)
        def reply = awaitReply(wGroup.handle())

        then: 'the reply is the rule reply of the first unsatisfiable slot met, 0 or the replica error — two of each kind, so the other kind is met after it in any order — and all four slots are recorded'
        reply == IntegerReply.REPLY_0 ||
                reply == new ErrorReply('WAIT cannot be used with replica instances. Please also note that since Redis 4.0 if a replica is configured to be writable (which is not the default) writes to replicas are just local and are not propagated.')
        (request.waitUnsatisfiableSlots() as Set) == [(short) 0, (short) 1, (short) 2, (short) 3] as Set
        request.waitUnsatisfiableSlots().size() == 4

        and: 'the table is the slot worker read-only, all four writes are still in it'
        userData.getLastLsnBySlot() == writes

        cleanup:
        eventloop.breakEventloop()
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test wait still answers from the live table on the spec path and a slot worker never clears it'() {
        given: 'a slot on its own event loop, binlog on, one append so the session has a write'
        def socket = SocketInspectorTest.mockTcpSocket()
        def wGroup = new WGroup(null, null, socket)
        wGroup.from(BaseCommand.mockAGroup())

        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)
        oneSlot.dynConfig.setBinlogOn(true)
        long lsn = oneSlot.seqBinlog.append(new BinlogPayloadCodec.UpdateSeqPayload(1L, 0L).toRecord())

        def eventloop = Eventloop.builder().withIdleInterval(Duration.ofMillis(20)).build()
        eventloop.keepAlive(true)
        def started = new CountDownLatch(1)
        Thread.start {
            started.countDown()
            eventloop.run()
        }
        assert started.await(2, TimeUnit.SECONDS)
        Thread.sleep(50)
        localPersist.fixSlotThreadId(slot, eventloop.eventloopThread.threadId())
        oneSlot.slotWorkerEventloop = eventloop
        def runOnLoop = { Runnable task ->
            def latch = new CountDownLatch(1)
            eventloop.execute {
                try {
                    task.run()
                } finally {
                    latch.countDown()
                }
            }
            assert latch.await(2, TimeUnit.SECONDS)
        }
        def userData = SocketInspector.createUserDataIfNotSet(socket)

        when: 'a wait runs through execute, which has no Request and no net worker, with the table seeded the way the net worker seeds it'
        userData.recordLastLsn(slot, lsn)
        def reply = wGroup.execute('wait 1 0')

        then: 'it answers from the live table: the seeded write is really waited for'
        reply instanceof AsyncReply
        !(reply as AsyncReply).isDone()
        and: 'the slot worker did not clear the table — that is the net worker job once the reply is written'
        userData.getLastLsnBySlot() == [(slot): lsn]

        when: 'the wait settles because the registry closed (demotion)'
        runOnLoop { oneSlot.downstreamRegistry.closeAll() }
        def resolved = awaitReply(reply)

        then: 'the reply is 0 and the table is still populated — the slot worker that settled the wait did not clear it'
        (resolved as IntegerReply).integer == 0L
        userData.getLastLsnBySlot() == [(slot): lsn]

        when: 'a second wait runs before any net worker serialised the first reply'
        def reply2 = wGroup.execute('wait 1 0')

        then: 'it still sees the write — an empty-table fallback would answer at once'
        reply2 instanceof AsyncReply
        !(reply2 as AsyncReply).isDone()
        ((reply2 as AsyncReply).future.cancel(false))

        cleanup:
        eventloop.breakEventloop()
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    /**
     * Two slots on two bound slot workers, binlog on, one write and one replica per slot, and the client's
     * WAIT table seeded with both writes. The replica announces the same address on both slots, so the
     * intersection counts it once.
     */
    private static class TwoSlotWaitRig {
        MultiWorkerTestHarness harness = new MultiWorkerTestHarness(2, (short) 4)
        LocalPersist localPersist = LocalPersist.instance
        def socket = SocketInspectorTest.mockTcpSocket()
        WGroup wGroup = new WGroup(null, null, socket)
        short slot0 = 0
        short slot1 = 1
        long lsn0
        long lsn1
        def noOpTimer = { long d, Runnable r -> ({ -> } as DownstreamRegistry.Cancellable) }

        TwoSlotWaitRig() {
            wGroup.from(BaseCommand.mockAGroup((byte) 0, (byte) 2, (short) 4))
            def bucketsPerSlot = ConfForSlot.global.confBucket.bucketsPerSlot
            harness.runOnWorker(0) { localPersist.oneSlot(slot0).dynConfig.setBinlogOn(true) }
            harness.runOnWorker(1) { localPersist.oneSlot(slot1).dynConfig.setBinlogOn(true) }
            lsn0 = harness.runOnWorker(0) {
                localPersist.oneSlot(slot0).seqBinlog.append(new BinlogPayloadCodec.UpdateSeqPayload(1L, 0L).toRecord())
            }
            lsn1 = harness.runOnWorker(1) {
                localPersist.oneSlot(slot1).seqBinlog.append(new BinlogPayloadCodec.UpdateSeqPayload(2L, 0L).toRecord())
            }
            // one replica per slot, both behind the slot's write
            hello(0, 0L)
            hello(1, 0L)
            def userData = SocketInspector.createUserDataIfNotSet(socket)
            userData.recordLastLsn(slot0, lsn0)
            userData.recordLastLsn(slot1, lsn1)
        }


        void hello(int worker, long savedLsn) {
            def bucketsPerSlot = ConfForSlot.global.confBucket.bucketsPerSlot
            harness.runOnWorker(worker) {
                def oneSlot = localPersist.oneSlot(worker == 0 ? slot0 : slot1)
                oneSlot.downstreamRegistry.handleHello(1L,
                        new ReplPayloads.HelloPayload((short) 4, bucketsPerSlot, '127.0.0.1:6380', oneSlot.seqBinlog.replId(), savedLsn))
            }
        }

        /** The replica of the given slot acknowledges the slot's write, on that slot's own worker. */
        void ack(int worker) {
            harness.runOnWorker(worker) {
                localPersist.oneSlot(worker == 0 ? slot0 : slot1).downstreamRegistry
                        .handleFetch(1L, new ReplPayloads.FetchPayload(worker == 0 ? lsn0 : lsn1, 1024, 0), noOpTimer)
            }
        }

        /** Reads on the slot's own worker; never nests a runOnWorker inside another one. */
        int listeners(int worker) {
            harness.runOnWorker(worker) {
                localPersist.oneSlot(worker == 0 ? slot0 : slot1).downstreamRegistry.ackAndCloseListenerCount()
            }
        }

        int foreignCancels(int worker) {
            harness.runOnWorker(worker) {
                localPersist.oneSlot(worker == 0 ? slot0 : slot1).downstreamRegistry.foreignThreadCancelCount()
            }
        }

        void stop() {
            harness.stop()
        }
    }

    def 'test the multi slot intersection is evaluated on one coordinator thread'() {
        given:
        def rig = new TwoSlotWaitRig()

        when: 'wait 1 2000 runs ON worker 0, so the reactor is current and worker 0 coordinates the wait'
        def replyHolder = new AtomicReference<Reply>()
        def executed = new CountDownLatch(1)
        rig.harness.runOnWorker(0) {
            replyHolder.set(rig.wGroup.execute('wait 1 2000'))
            executed.countDown()
        }
        assert executed.await(5, TimeUnit.SECONDS)
        def reply = replyHolder.get()

        then: 'it is pending, with a listener pair registered on both slots'
        reply instanceof AsyncReply
        !(reply as AsyncReply).isDone()
        rig.harness.awaitTrue { rig.listeners(0) == 2 && rig.listeners(1) == 2 }

        when: 'the replica of slot 1 catches up, from worker 1'
        rig.ack(1)

        then: 'still pending — slot 0 is behind'
        !(reply as AsyncReply).isDone()

        when: 'the replica of slot 0 catches up, so the intersection is evaluated inline on worker 0'
        def completionThread = new AtomicReference<Thread>()
        (reply as AsyncReply).future.whenComplete { r, e -> completionThread.set(Thread.currentThread()) }
        rig.ack(0)
        rig.harness.awaitTrue { (reply as AsyncReply).isDone() }

        then: 'the reply counts the replica caught up in both slots, produced on the coordinator — worker 0'
        ((reply as AsyncReply).future.getNow(null) as IntegerReply).integer == 1L
        completionThread.get() === rig.harness.loops[0].eventloopThread
        and: 'every listener was cancelled — on its own worker, none from a foreign thread'
        rig.listeners(0) == 0
        rig.listeners(1) == 0
        rig.foreignCancels(0) == 0
        rig.foreignCancels(1) == 0

        cleanup:
        rig?.stop()
    }

    def 'test a per slot listener is cancelled on its own worker'() {
        given:
        def rig = new TwoSlotWaitRig()

        when: 'both replicas are already caught up, so the wait settles as soon as both slots registered'
        rig.ack(0)
        rig.ack(1)
        def reply = rig.wGroup.execute('wait 1 2000')
        rig.harness.awaitTrue { (reply as AsyncReply).isDone() }
        // the cancellations of the second slot are posted to its worker, give them a tick to land
        rig.harness.awaitTrue { rig.listeners(0) == 0 && rig.listeners(1) == 0 }

        then:
        ((reply as AsyncReply).future.getNow(null) as IntegerReply).integer == 1L
        rig.foreignCancels(0) == 0
        rig.foreignCancels(1) == 0

        cleanup:
        rig?.stop()
    }

    def 'test late remote registration after settle cancels immediately without leaking'() {
        given: 'worker 1 is held busy, so the registration posted to it stays queued'
        def rig = new TwoSlotWaitRig()
        def held = new CountDownLatch(1)
        def release = new CountDownLatch(1)
        rig.harness.loops[1].execute {
            held.countDown()
            release.await(5, TimeUnit.SECONDS)
        }
        assert held.await(5, TimeUnit.SECONDS)

        when: 'both replicas are already caught up, so the wait settles on the first registration'
        rig.ack(0)
        rig.ack(1)
        def reply = rig.wGroup.execute('wait 1 2000')
        rig.harness.awaitTrue { (reply as AsyncReply).isDone() }

        then: 'settled before slot 1 ever registered — nothing is registered on it yet'
        ((reply as AsyncReply).future.getNow(null) as IntegerReply).integer == 1L
        rig.listeners(1) == 0

        when: 'worker 1 is released and runs the late registration'
        def drained = new CountDownLatch(1)
        rig.harness.loops[1].execute { drained.countDown() }
        release.countDown()
        assert drained.await(5, TimeUnit.SECONDS)

        then: 'the late listener pair was cancelled on its own worker at once — nothing leaks'
        rig.listeners(1) == 0
        rig.listeners(0) == 0
        rig.foreignCancels(0) == 0
        rig.foreignCancels(1) == 0

        cleanup:
        release?.countDown()
        rig?.stop()
    }

    def 'test a second close after the wait settled is a no op'() {
        given:
        def rig = new TwoSlotWaitRig()

        when: 'wait 1 5000 runs ON worker 0, so worker 0 coordinates the wait'
        def replyHolder = new AtomicReference<Reply>()
        def executed = new CountDownLatch(1)
        rig.harness.runOnWorker(0) {
            replyHolder.set(rig.wGroup.execute('wait 1 5000'))
            executed.countDown()
        }
        assert executed.await(5, TimeUnit.SECONDS)
        def reply = replyHolder.get()

        then: 'it is pending'
        reply instanceof AsyncReply
        !(reply as AsyncReply).isDone()

        when: 'worker 0 is held, so both close hops queue before either settle runs'
        def held = new CountDownLatch(1)
        def release = new CountDownLatch(1)
        rig.harness.loops[0].execute {
            held.countDown()
            release.await(5, TimeUnit.SECONDS)
        }
        assert held.await(5, TimeUnit.SECONDS)

        and: 'every registry of the written slots is closed, each on its own worker, while worker 0 is held'
        rig.harness.loops[0].execute { rig.localPersist.oneSlot(rig.slot0).downstreamRegistry.closeAll() }
        rig.harness.loops[1].execute { rig.localPersist.oneSlot(rig.slot1).downstreamRegistry.closeAll() }

        and: 'worker 0 is released: the first close hop settles the wait, the second one is a no-op'
        release.countDown()
        rig.harness.awaitTrue { (reply as AsyncReply).isDone() }
        // the second close hop and the posted cancels need a tick to land on the coordinator
        rig.harness.awaitTrue { rig.listeners(0) == 0 && rig.listeners(1) == 0 }

        then: 'the first close settled the wait with the current count, the second close hop was a no-op'
        ((reply as AsyncReply).future.getNow(null) as IntegerReply).integer == 0L
        rig.foreignCancels(0) == 0
        rig.foreignCancels(1) == 0

        cleanup:
        rig?.stop()
    }

    def 'test the wait timeout still fires when the coordinator has no reactor'() {
        given: 'one written slot with a bound loop and a replica that stays behind'
        def harness = new MultiWorkerTestHarness(2, (short) 4)
        def localPersist = LocalPersist.instance
        def socket = SocketInspectorTest.mockTcpSocket()
        def wGroup = new WGroup(null, null, socket)
        wGroup.from(BaseCommand.mockAGroup((byte) 0, (byte) 2, (short) 4))
        short slot1 = 1
        def bucketsPerSlot = ConfForSlot.global.confBucket.bucketsPerSlot
        harness.runOnWorker(1) { localPersist.oneSlot(slot1).dynConfig.setBinlogOn(true) }
        def lsn1 = harness.runOnWorker(1) {
            localPersist.oneSlot(slot1).seqBinlog.append(new BinlogPayloadCodec.UpdateSeqPayload(3L, 0L).toRecord())
        }
        harness.runOnWorker(1) {
            def oneSlot = localPersist.oneSlot(slot1)
            oneSlot.downstreamRegistry.handleHello(1L,
                    new ReplPayloads.HelloPayload((short) 4, bucketsPerSlot, '127.0.0.1:6380', oneSlot.seqBinlog.replId(), 0L))
        }
        SocketInspector.createUserDataIfNotSet(socket).recordLastLsn(slot1, lsn1)

        when: 'wait 1 200 runs through execute, where the current reactor is null'
        long begin = System.currentTimeMillis()
        def reply = wGroup.execute('wait 1 200')
        def resolved = awaitReply(reply, 5000L)

        then: 'the timeout was armed on the first written slot loop and answers the current count'
        resolved instanceof IntegerReply
        (resolved as IntegerReply).integer == 0L
        System.currentTimeMillis() - begin >= 150L
        and: 'the listeners of the timed-out wait are gone'
        harness.awaitTrue {
            harness.runOnWorker(1) { localPersist.oneSlot(slot1).downstreamRegistry.ackAndCloseListenerCount() } == 0
        }

        when: 'the session has no writes left and asks for more replicas than are online, still without a current reactor'
        SocketInspector.createUserDataIfNotSet(socket).clearLastLsnBySlot()
        long noWriteBegin = System.currentTimeMillis()
        def noWriteReply = awaitReply(wGroup.execute('wait 2 200'), 5000L)

        then: 'the timeout is armed on the loop of the one slot that has a registry, then answers the online replicas'
        (noWriteReply as IntegerReply).integer == 1L
        System.currentTimeMillis() - noWriteBegin >= 150L
        harness.awaitTrue {
            harness.runOnWorker(1) { localPersist.oneSlot(slot1).downstreamRegistry.ackAndCloseListenerCount() } == 0
        }

        cleanup:
        harness?.stop()
    }

    def 'test wait without writes and without any replication registry answers 0'() {
        given: 'one slot without a replication registry, bound to an event loop, and a session without writes'
        def socket = SocketInspectorTest.mockTcpSocket()
        def wGroup = new WGroup(null, null, socket)
        wGroup.from(BaseCommand.mockAGroup())
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        def eventloop = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(20))
                .build()
        eventloop.keepAlive(true)
        Thread.start { eventloop.run() }
        localPersist.clearOneSlotsForTest()
        localPersist.addOneSlot(slot, eventloop)
        def replyHolder = new AtomicReference<CommandResult>()
        def executed = new CountDownLatch(1)

        when: 'WAIT runs on the slot worker, as in production'
        long begin = System.currentTimeMillis()
        eventloop.execute {
            replyHolder.set(wGroup.execute('wait 1 100'))
            executed.countDown()
        }
        assert executed.await(5, TimeUnit.SECONDS)
        def reply = awaitReply(replyHolder.get(), 5000L)

        then: 'no replica can be online, so as in Redis the reply is 0 once the timeout expired'
        localPersist.firstOneSlot().getDownstreamRegistry() == null
        (reply as IntegerReply).integer == 0L
        System.currentTimeMillis() - begin >= 80L

        when: 'the same WAIT runs where no event loop can arm the timeout, as on a spec thread'
        def immediate = wGroup.execute('wait 1 100')

        then: 'the count is still 0 and answers at once'
        immediate == IntegerReply.REPLY_0

        cleanup:
        eventloop.breakEventloop()
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }
}
