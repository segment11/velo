package io.velo.command

import io.activej.eventloop.Eventloop
import io.velo.BaseCommand
import io.velo.ConfForSlot
import io.velo.SocketInspector
import io.velo.SocketInspectorTest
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
import spock.lang.Specification

import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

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

        cleanup:
        RoleController.resetForTest()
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
}
