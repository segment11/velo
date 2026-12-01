package io.velo.repl.v2

import io.activej.eventloop.Eventloop
import io.velo.ConfForGlobal
import io.velo.ConfForSlot
import io.velo.HostAndPort
import io.velo.persist.Consts
import io.velo.persist.LocalPersist
import io.velo.persist.LocalPersistTest
import io.velo.repl.RoleTransitionState
import spock.lang.Specification

import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference

class LocalPersistSlotRoleOperationsTest extends Specification {
    final short slot0 = 0
    final short slot1 = 1

    def 'test slot role operations lifecycle and queries'() {
        given:
        def savedListen = ConfForGlobal.netListenAddress
        def savedAnnounceIp = ConfForGlobal.replicaAnnounceIp
        def savedAnnouncePort = ConfForGlobal.replicaAnnouncePort
        ConfForGlobal.netListenAddress = '127.0.0.1:7379'
        ConfForGlobal.replicaAnnounceIp = '10.0.0.5'
        ConfForGlobal.replicaAnnouncePort = 17379

        LocalPersistTest.prepareLocalPersist((byte) 1, (short) 2)
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot0, Thread.currentThread().threadId())
        localPersist.fixSlotThreadId(slot1, Thread.currentThread().threadId())
        def oneSlot0 = localPersist.oneSlot(slot0)
        def oneSlot1 = localPersist.oneSlot(slot1)
        oneSlot0.setUpstreamTransportFactoryForTest { s, id -> Stub(UpstreamTransport) }
        oneSlot1.setUpstreamTransportFactoryForTest { s, id -> Stub(UpstreamTransport) }

        def ops = new LocalPersistSlotRoleOperations()
        def bucketsPerSlot = ConfForSlot.global.confBucket.bucketsPerSlot

        expect: 'initializedSlots, persistDir, isSelfAddress, generateNewReplId'
        ops.initializedSlots() == [slot0, slot1] as short[]
        ops.persistDir() == Consts.persistDir
        ops.isSelfAddress('127.0.0.1', 7379)
        ops.isSelfAddress('10.0.0.5', 17379)
        !ops.isSelfAddress('10.0.0.9', 7379)
        !ops.needsPromotion(slot0)
        !ops.isSlaveOf(slot0, '127.0.0.1', 6379)

        when: 'generateNewReplId generates non-zero random IDs without touching SnowFlake'
        long snowFlakeBefore = oneSlot0.snowFlake.lastNextId
        long replId1 = ops.generateNewReplId(slot0)
        long replId2 = ops.generateNewReplId(slot0)
        then:
        replId1 != 0L
        replId2 != 0L
        replId1 != replId2
        oneSlot0.snowFlake.lastNextId == snowFlakeBefore

        when: 'uninitialized slot throws IllegalStateException'
        ops.needsPromotion((short) 99)
        then:
        thrown(IllegalStateException)

        when: 'fenceSlotWrites toggles LocalPersist write fence'
        ops.fenceSlotWrites(slot0, true)
        then:
        localPersist.isRoleTransitionWriteFenced()

        when:
        ops.fenceSlotWrites(slot0, false)
        then:
        !localPersist.isRoleTransitionWriteFenced()

        when: 'prepareSlotForSlave closes downstream and fences slot, commitSlotAsSlave attaches upstream'
        oneSlot0.downstreamRegistry.handleHello(11L,
                new ReplPayloads.HelloPayload((short) 2, bucketsPerSlot, '127.0.0.1:6380', 0L, 0L))
        ops.prepareSlotForSlave(slot0)
        then:
        !oneSlot0.isHasDownstreamReplicas()
        oneSlot0.isReadonly()
        !oneSlot0.isCanRead()
        ops.needsPromotion(slot0)

        when:
        ops.commitSlotAsSlave(slot0, '127.0.0.1', 6379)
        then:
        ops.isSlaveOf(slot0, '127.0.0.1', 6379)
        !ops.isSlaveOf(slot0, '127.0.0.1', 6380)
        !ops.isSlaveOf(slot0, '10.0.0.1', 6379)
        ops.needsPromotion(slot0)

        when: 'isSlaveOf returns false if downstream replica is attached'
        oneSlot0.dynConfig.setBinlogOn(true)
        oneSlot0.downstreamRegistry.handleHello(12L,
                new ReplPayloads.HelloPayload((short) 2, bucketsPerSlot, '127.0.0.1:6381', 0L, 0L))
        then:
        !ops.isSlaveOf(slot0, '127.0.0.1', 6379)

        when: 'prepareSlotForMaster detaches upstream while keeping readonly, commitSlotAsMaster rebases and opens writes'
        oneSlot0.downstreamRegistry.closeAll()
        ops.prepareSlotForMaster(slot0)
        then:
        oneSlot0.upstreamSession == null
        oneSlot0.isReadonly()
        ops.needsPromotion(slot0)

        when:
        ops.commitSlotAsMaster(slot0, 5555L)
        then:
        !oneSlot0.isReadonly()
        oneSlot0.isCanRead()
        !ops.needsPromotion(slot0)
        oneSlot0.seqBinlog.replId() == 5555L

        when: 'attachSlotUpstream / detachSlotUpstream for dual-role migration keep downstream intact'
        oneSlot0.downstreamRegistry.handleHello(13L,
                new ReplPayloads.HelloPayload((short) 2, bucketsPerSlot, '127.0.0.1:6382', 0L, 0L))
        ops.attachSlotUpstream(slot0, '127.0.0.1', 6379)
        then:
        oneSlot0.hasUpstream()
        oneSlot0.hasDownstream()
        oneSlot0.isReadonly()
        !oneSlot0.isCanRead()

        when:
        ops.detachSlotUpstream(slot0)
        then:
        !oneSlot0.hasUpstream()
        oneSlot0.hasDownstream()
        !oneSlot0.isReadonly()
        oneSlot0.isCanRead()

        when: 'rollbackSlotOnAbort for SLAVE restores master writability/readability/binlog'
        oneSlot0.dynConfig.setBinlogOn(false)
        oneSlot0.setReadonly(true)
        oneSlot0.setCanRead(false)
        ops.rollbackSlotOnAbort(slot0, RoleTransitionState.TargetRole.SLAVE)
        then:
        oneSlot0.dynConfig.isBinlogOn()
        !oneSlot0.isReadonly()
        oneSlot0.isCanRead()

        when: 'rollbackSlotOnAbort for MASTER reconnects to previous master endpoint when RoleController is slave'
        def rcTempDir = File.createTempDir('velo-ops-rc-', '')
        def stubOps = Stub(RoleController.SlotRoleOperations) {
            initializedSlots() >> ([] as short[])
            persistDir() >> rcTempDir
            runOnSlot(_, _) >> { short s, Runnable r -> r.run() }
        }
        def slaveController = new RoleController(stubOps)
        slaveController.demoteToSlave('127.0.0.1', 6379, null)
        RoleController.setInstanceForTest(slaveController)
        ops.rollbackSlotOnAbort(slot0, RoleTransitionState.TargetRole.MASTER)
        then:
        oneSlot0.upstreamSession != null
        oneSlot0.upstreamSession.masterHost() == '127.0.0.1'
        oneSlot0.upstreamSession.masterPort() == 6379

        when: 'runOnSlot executes inline when owned by current thread, and dispatches to eventloop when foreign'
        def inlineRan = new AtomicBoolean(false)
        ops.runOnSlot(slot0, { inlineRan.set(true) })
        then:
        inlineRan.get()

        when:
        def loop = Eventloop.builder().withIdleInterval(Duration.ofMillis(20)).build()
        loop.keepAlive(true)
        def started = new CountDownLatch(1)
        Thread.start {
            started.countDown()
            loop.run()
        }
        assert started.await(2, TimeUnit.SECONDS)
        Thread.sleep(50)
        oneSlot1.slotWorkerEventloop = loop
        localPersist.fixSlotThreadId(slot1, loop.eventloopThread.threadId())
        def foreignThreadId = new AtomicReference<Long>()
        def done = new CountDownLatch(1)
        ops.runOnSlot(slot1, {
            foreignThreadId.set(Thread.currentThread().threadId())
            done.countDown()
        })
        assert done.await(2, TimeUnit.SECONDS)
        then:
        foreignThreadId.get() == loop.eventloopThread.threadId()

        cleanup:
        loop?.breakEventloop()
        rcTempDir?.deleteDir()
        RoleController.resetForTest()
        ConfForGlobal.netListenAddress = savedListen
        ConfForGlobal.replicaAnnounceIp = savedAnnounceIp
        ConfForGlobal.replicaAnnouncePort = savedAnnouncePort
        localPersist.fixSlotThreadId(slot1, Thread.currentThread().threadId())
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test end to end RoleController demote and promote with LocalPersistSlotRoleOperations'() {
        given:
        def savedListen = ConfForGlobal.netListenAddress
        ConfForGlobal.netListenAddress = '127.0.0.1:7379'

        LocalPersistTest.prepareLocalPersist((byte) 1, (short) 2)
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot0, Thread.currentThread().threadId())
        localPersist.fixSlotThreadId(slot1, Thread.currentThread().threadId())
        localPersist.oneSlot(slot0).setUpstreamTransportFactoryForTest { s, id -> Stub(UpstreamTransport) }
        localPersist.oneSlot(slot1).setUpstreamTransportFactoryForTest { s, id -> Stub(UpstreamTransport) }

        def ops = new LocalPersistSlotRoleOperations(localPersist)
        def controller = new RoleController(ops)

        when: 'demoteToSlave transitions all slots to readonly replicas of 127.0.0.1:6379'
        def demoteErr = new AtomicReference<Exception>()
        def demoteDone = new CountDownLatch(1)
        controller.demoteToSlave('127.0.0.1', 6379, { Exception e ->
            demoteErr.set(e)
            demoteDone.countDown()
        })
        assert demoteDone.await(5, TimeUnit.SECONDS)
        then:
        demoteErr.get() == null
        controller.isSlave()
        controller.masterHost() == '127.0.0.1'
        controller.masterPort() == 6379
        !localPersist.isRoleTransitionWriteFenced()
        ops.isSlaveOf(slot0, '127.0.0.1', 6379)
        ops.isSlaveOf(slot1, '127.0.0.1', 6379)

        when: 'promoteToMaster transitions all slots back to writable masters with fresh replIds'
        def promoteErr = new AtomicReference<Exception>()
        def promoteDone = new CountDownLatch(1)
        controller.promoteToMaster({ Exception e ->
            promoteErr.set(e)
            promoteDone.countDown()
        })
        assert promoteDone.await(5, TimeUnit.SECONDS)
        then:
        promoteErr.get() == null
        controller.isMaster()
        !localPersist.isRoleTransitionWriteFenced()
        !ops.needsPromotion(slot0)
        !ops.needsPromotion(slot1)

        cleanup:
        ConfForGlobal.netListenAddress = savedListen
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }
}
