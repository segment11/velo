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

    private static Reply awaitReply(Reply reply, long timeoutMs = 2000L) {
        if (reply instanceof AsyncReply) {
            def promise = ((AsyncReply) reply).settablePromise
            long deadline = System.currentTimeMillis() + timeoutMs
            while (!promise.isComplete() && System.currentTimeMillis() < deadline) {
                Thread.sleep(10)
            }
            return promise.getResult()
        }
        return reply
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
        SocketInspector.updateLastSetLsn(socket, targetLsn, slot)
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
        reply = wGroup.execute('wait 4 0')
        then:
        reply instanceof AsyncReply
        !(reply as AsyncReply).settablePromise.isComplete()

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
        resolved = awaitReply(wGroup.execute('wait 0 0'))
        def resolvedNeg = awaitReply(wGroup.execute('wait -1 100'))
        then:
        (resolved as IntegerReply).integer == 4L
        (resolvedNeg as IntegerReply).integer == 4L

        when: 'inline slot-owned thread execution path (immediate + deferred)'
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        oneSlot.slotWorkerEventloop = null
        def inlineImmediate = wGroup.execute('wait 4 100')
        def inlineDeferred = wGroup.execute('wait 5 0')
        oneSlot.downstreamRegistry.handleHello(5L,
                new ReplPayloads.HelloPayload((short) 1, bucketsPerSlot, '127.0.0.1:6384', replId, 0L))
        oneSlot.downstreamRegistry.handleFetch(5L, new ReplPayloads.FetchPayload(targetLsn, 1024, 0), noOpTimer)
        then:
        inlineImmediate instanceof IntegerReply
        (inlineImmediate as IntegerReply).integer == 4L
        inlineDeferred instanceof AsyncReply
        (inlineDeferred as AsyncReply).settablePromise.isComplete()
        ((inlineDeferred as AsyncReply).settablePromise.getResult() as IntegerReply).integer == 5L

        when: 'WAIT N 0 wakes immediately with 0 when DownstreamRegistry.closeAll() runs (demotion/failover)'
        def newTargetLsn = oneSlot.seqBinlog.append(new BinlogPayloadCodec.UpdateSeqPayload(2L, 0L).toRecord())
        SocketInspector.updateLastSetLsn(socket, newTargetLsn, slot)
        def blockedWait = wGroup.execute('wait 1 0')
        then:
        blockedWait instanceof AsyncReply
        !(blockedWait as AsyncReply).settablePromise.isComplete()

        when:
        oneSlot.downstreamRegistry.closeAll()
        then:
        (blockedWait as AsyncReply).settablePromise.isComplete()
        ((blockedWait as AsyncReply).settablePromise.getResult() as IntegerReply).integer == 0L

        cleanup:
        RoleController.resetForTest()
        eventloop.breakEventloop()
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }
}
