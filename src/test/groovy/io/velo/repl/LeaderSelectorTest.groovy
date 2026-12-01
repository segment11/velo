package io.velo.repl

import com.fasterxml.jackson.databind.ObjectMapper
import com.segment.common.Utils
import io.activej.eventloop.Eventloop
import io.velo.ConfForGlobal
import io.velo.ConfForSlot
import io.velo.MultiWorkerServer
import io.velo.SocketInspector
import io.velo.command.BlockingList
import io.velo.command.XGroup
import io.velo.persist.Consts
import io.velo.persist.LocalPersist
import io.velo.persist.LocalPersistTest
import io.velo.repl.support.JedisPoolHolder
import io.velo.test.tools.RedisServer
import org.apache.curator.CuratorZookeeperClient
import org.apache.curator.framework.CuratorFramework
import org.apache.curator.framework.api.GetChildrenBuilder
import org.apache.curator.framework.api.GetDataBuilder
import org.apache.curator.framework.recipes.leader.LeaderLatch
import org.apache.curator.retry.RetryOneTime
import spock.lang.Specification

import java.time.Duration
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference

class LeaderSelectorTest extends Specification {
    def 'test leader latch'() {
        given:
        def leaderSelector = LeaderSelector.instance
        // only for coverage
        leaderSelector.cleanUp()
        leaderSelector.masterAddressLocalMocked = null

        boolean doThisCase = Consts.checkConnectAvailable()

        expect:
        doThisCase ? leaderSelector.tryConnectAndGetMasterListenAddress() == null : true

        when:
        def testListenAddress = 'localhost:7379'
        leaderSelector.masterAddressLocalMocked = testListenAddress
        then:
        !leaderSelector.isConnected()
        !leaderSelector.hasLeadership()
        leaderSelector.lastGetMasterListenAddressAsSlave == null
        leaderSelector.masterAddressLocalMocked == testListenAddress
        leaderSelector.tryConnectAndGetMasterListenAddress() == testListenAddress
        leaderSelector.getFirstSlaveListenAddressByMasterHostAndPort('localhost', 16379, slot) == testListenAddress
        leaderSelector.resetAsMaster(e -> { })
        leaderSelector.resetAsSlave('', 0, e -> { })

        when:
        leaderSelector.hasLeadershipLocalMocked = false
        then:
        !leaderSelector.hasLeadership()

        when:
        leaderSelector.hasLeadershipLocalMocked = null
        leaderSelector.masterAddressLocalMocked = null
        ConfForGlobal.zookeeperConnectString = 'localhost:2181'
        ConfForGlobal.zookeeperRootPath = '/velo/cluster-test'
        ConfForGlobal.netListenAddress = testListenAddress

        if (!doThisCase) {
            ConfForGlobal.zookeeperConnectString = null
            println 'zookeeper not running, skip'
        }

        def masterListenAddress = leaderSelector.tryConnectAndGetMasterListenAddress()
        // already connected, skip, for coverage
        leaderSelector.connect()
        then:
        masterListenAddress == (doThisCase ? ConfForGlobal.netListenAddress : null)
        doThisCase ? leaderSelector.client != null : true

        when:
        // already started, skip, for coverage
        leaderSelector.startLeaderLatch()
        // trigger log
        leaderSelector.isLeaderLoopCount = 99
        masterListenAddress = leaderSelector.tryConnectAndGetMasterListenAddress()
        then:
        masterListenAddress == (doThisCase ? ConfForGlobal.netListenAddress : null)

        when:
        leaderSelector.startLeaderLatchFailMocked = true
        masterListenAddress = leaderSelector.tryConnectAndGetMasterListenAddress()
        then:
        masterListenAddress == null

        when:
        leaderSelector.startLeaderLatchFailMocked = false
        if (masterListenAddress == null) {
            masterListenAddress = leaderSelector.tryConnectAndGetMasterListenAddress()
        }
        masterListenAddress = leaderSelector.tryConnectAndGetMasterListenAddress()
        then:
        masterListenAddress == (doThisCase ? ConfForGlobal.netListenAddress : null)

        when:
        ConfForGlobal.canBeLeader = false
        masterListenAddress = leaderSelector.tryConnectAndGetMasterListenAddress()
        then:
        masterListenAddress == (doThisCase ? ConfForGlobal.netListenAddress : null)

        when:
        ConfForGlobal.canBeLeader = true
        if (doThisCase) {
            leaderSelector.stopLeaderLatch()
            // only for coverage
            leaderSelector.stopLeaderLatch()
            masterListenAddress = leaderSelector.tryConnectAndGetMasterListenAddress(false)
        }
        then:
        masterListenAddress == null
        leaderSelector.lastStopLeaderLatchTimeMillis > (doThisCase ? 0 : -1)

        when:
        leaderSelector.disconnect()
        def isStartOk = leaderSelector.startLeaderLatch()
        then:
        !isStartOk
        !leaderSelector.isConnected()

        cleanup:
        leaderSelector.cleanUp()
    }

    final short slot = 0

    def 'test master slot number tracking and isAsSlaveScaleUp'() {
        given:
        def savedSlotNumber = ConfForGlobal.slotNumber
        def savedMasterSlotNumber = ConfForGlobal.masterSlotNumber
        def localPersist = LocalPersist.instance

        expect: 'masterSlotNumber defaults to 0'
        ConfForGlobal.masterSlotNumber == 0

        when: 'not a slave of any master'
        ConfForGlobal.masterSlotNumber = 0
        ConfForGlobal.slotNumber = 8
        then:
        !localPersist.isAsSlaveScaleUp()

        when: 'equal-slot slave mode (N == N)'
        ConfForGlobal.masterSlotNumber = 8
        ConfForGlobal.slotNumber = 8
        then:
        !localPersist.isAsSlaveScaleUp()

        when: 'scale-up slave mode (2N)'
        ConfForGlobal.masterSlotNumber = 4
        ConfForGlobal.slotNumber = 8
        then:
        localPersist.isAsSlaveScaleUp()

        cleanup:
        ConfForGlobal.slotNumber = savedSlotNumber
        ConfForGlobal.masterSlotNumber = savedMasterSlotNumber
    }

    def 'test promote 2N slave extra slots to master'() {
        given:
        def savedSlotNumber = ConfForGlobal.slotNumber
        def savedMasterSlotNumber = ConfForGlobal.masterSlotNumber
        ConfForGlobal.netListenAddress = 'localhost:7380'
        LocalPersist.instance.socketInspector = new SocketInspector()

        // 2N: master has 1 slot, slave has 2 slots
        LocalPersistTest.prepareLocalPersist((byte) 1, (short) 2)
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId((short) 0, Thread.currentThread().threadId())
        localPersist.fixSlotThreadId((short) 1, Thread.currentThread().threadId())

        def slot0 = localPersist.oneSlot((short) 0)
        def slot1 = localPersist.oneSlot((short) 1)

        and:
        def leaderSelector = LeaderSelector.instance
        leaderSelector.masterAddressLocalMocked = null

        // enter scale-up mode
        ConfForGlobal.masterSlotNumber = (short) 1
        ConfForGlobal.slotNumber = (short) 2

        // slot 0 is a stream slot with a slave repl pair (caught up, master readonly)
        slot0.createReplPairAsSlave('localhost', 7379)
        def replPair0 = slot0.onlyOneReplPairAsSlave
        replPair0.masterReadonly = true
        replPair0.allCaughtUp = true

        // slot 1 is an extra target slot: readonly, canRead=false, no repl pair
        slot0.readonly = true  // also mark slot 0 readonly (slave state)
        slot1.readonly = true
        slot1.canRead = false

        when:
        def future = new CompletableFuture()
        leaderSelector.resetAsMaster(true) { e ->
            if (e != null) {
                println e.message
                future.complete(false)
            } else {
                future.complete(true)
            }
        }
        def r = future.get()
        then:
        r
        // both slots promoted: readonly=false, canRead=true
        !slot0.readonly
        slot0.canRead
        !slot1.readonly
        slot1.canRead
        // masterSlotNumber cleared (left scale-up mode)
        ConfForGlobal.masterSlotNumber == 0

        cleanup:
        ConfForGlobal.slotNumber = savedSlotNumber
        ConfForGlobal.masterSlotNumber = savedMasterSlotNumber
        leaderSelector.masterAddressLocalMocked = null
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test failed promotion does not leave slots split across roles (bug 68)'() {
        given:
        def savedSlotNumber = ConfForGlobal.slotNumber
        def savedMasterSlotNumber = ConfForGlobal.masterSlotNumber
        ConfForGlobal.netListenAddress = 'localhost:7380'
        LocalPersist.instance.socketInspector = new SocketInspector()

        LocalPersistTest.prepareLocalPersist((byte) 1, (short) 2)
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId((short) 0, Thread.currentThread().threadId())
        localPersist.fixSlotThreadId((short) 1, Thread.currentThread().threadId())
        def slot0 = localPersist.oneSlot((short) 0)
        def slot1 = localPersist.oneSlot((short) 1)

        and:
        def leaderSelector = LeaderSelector.instance
        leaderSelector.masterAddressLocalMocked = null

        // both slots are slaves (readonly, not readable)
        slot0.createReplPairAsSlave('localhost', 7379)
        def replPair0 = slot0.onlyOneReplPairAsSlave
        replPair0.masterReadonly = true
        replPair0.allCaughtUp = true
        slot0.readonly = true
        slot0.canRead = false

        slot1.createReplPairAsSlave('localhost', 7379)
        def replPair1 = slot1.onlyOneReplPairAsSlave
        replPair1.masterReadonly = true
        // slot 1 is not caught up yet, so a non-forced promotion must fail for the whole node
        replPair1.allCaughtUp = false
        slot1.readonly = true
        slot1.canRead = false

        when: 'promote (not forced) while slot 1 is not caught up'
        def future = new CompletableFuture()
        leaderSelector.resetAsMaster(false) { e ->
            if (e != null) {
                println e.message
            }
            future.complete(e == null)
        }
        def r = future.get()

        then: 'promotion fails and no slot flipped to master: both remain slaves with their repl pairs intact'
        !r
        slot0.readonly
        !slot0.canRead
        slot0.onlyOneReplPairAsSlave != null
        slot1.readonly
        !slot1.canRead
        slot1.onlyOneReplPairAsSlave != null

        cleanup:
        ConfForGlobal.slotNumber = savedSlotNumber
        ConfForGlobal.masterSlotNumber = savedMasterSlotNumber
        leaderSelector.masterAddressLocalMocked = null
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test failed promotion publication remains failed-fenced (bug 68)'() {
        given:
        def savedSlotNumber = ConfForGlobal.slotNumber
        def savedMasterSlotNumber = ConfForGlobal.masterSlotNumber
        ConfForGlobal.netListenAddress = 'localhost:7380'
        LocalPersist.instance.socketInspector = new SocketInspector()

        LocalPersistTest.prepareLocalPersist((byte) 1, (short) 2)
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId((short) 0, Thread.currentThread().threadId())
        localPersist.fixSlotThreadId((short) 1, Thread.currentThread().threadId())
        def slot0 = localPersist.oneSlot((short) 0)
        def slot1 = localPersist.oneSlot((short) 1)

        and:
        def leaderSelector = LeaderSelector.instance
        leaderSelector.masterAddressLocalMocked = null

        // both slots are caught-up slaves
        slot0.createReplPairAsSlave('localhost', 7379)
        slot0.onlyOneReplPairAsSlave.masterReadonly = true
        slot0.onlyOneReplPairAsSlave.allCaughtUp = true
        slot0.readonly = true
        slot0.canRead = false

        slot1.createReplPairAsSlave('localhost', 7379)
        slot1.onlyOneReplPairAsSlave.masterReadonly = true
        slot1.onlyOneReplPairAsSlave.allCaughtUp = true
        slot1.readonly = true
        slot1.canRead = false

        and: 'inject a failure after preparation when phase-2 publishes the slot role'
        slot1.commitPreparedAsMasterForceThrowForTest = true

        when: 'force promote so both slots reach the phase-2 commit'
        def future = new CompletableFuture()
        leaderSelector.resetAsMaster(true) { e ->
            if (e != null) {
                println e.message
            }
            future.complete(e == null)
        }
        def r = future.get()

        then: 'promotion failure remains node-fenced and durable instead of claiming rollback completed'
        !r
        localPersist.roleTransitionWriteFenced
        localPersist.roleTransitionStore.load().phase() == RoleTransitionState.Phase.FAILED_FENCED

        cleanup:
        slot1.commitPreparedAsMasterForceThrowForTest = false
        ConfForGlobal.slotNumber = savedSlotNumber
        ConfForGlobal.masterSlotNumber = savedMasterSlotNumber
        leaderSelector.masterAddressLocalMocked = null
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test promotion rejects an unfinished demotion transition (bug 68)'() {
        given:
        ConfForGlobal.netListenAddress = 'localhost:7380'
        LocalPersist.instance.socketInspector = new SocketInspector()
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)
        oneSlot.createReplPairAsSlave('localhost', 7379)
        oneSlot.onlyOneReplPairAsSlave.masterReadonly = true
        oneSlot.onlyOneReplPairAsSlave.allCaughtUp = true
        oneSlot.setReadonly(true)
        oneSlot.setCanRead(false)
        def pending = RoleTransitionState.begin(71L, RoleTransitionState.TargetRole.SLAVE,
                'localhost', 7379, [:]).withError(RoleTransitionState.Phase.FAILED_FENCED, 'demotion failed')
        localPersist.roleTransitionStore.save(pending)
        localPersist.roleTransitionWriteFenced = true

        when:
        def future = new CompletableFuture()
        def thrownError = null
        try {
            LeaderSelector.instance.resetAsMaster(true) { e -> future.complete(e) }
        } catch (IllegalStateException ex) {
            thrownError = ex
        }
        def error = future.get()

        then:
        thrownError instanceof IllegalStateException
        error instanceof IllegalStateException
        localPersist.roleTransitionStore.load() == pending
        localPersist.roleTransitionWriteFenced

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test demotion rejects an unfinished promotion transition (bug 68)'() {
        given:
        def savedMasterSlotNumber = ConfForGlobal.masterSlotNumber
        ConfForGlobal.netListenAddress = 'localhost:7380'
        LocalPersist.instance.socketInspector = new SocketInspector()
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def pending = RoleTransitionState.begin(72L, RoleTransitionState.TargetRole.MASTER, '', 0,
                [(slot): new RoleTransitionState.BinlogTarget(0, 0L)])
        localPersist.roleTransitionStore.save(pending)
        localPersist.roleTransitionWriteFenced = true
        def leaderSelector = LeaderSelector.instance
        def checkValues = ConfForSlot.global.getSlaveCheckValues()
        checkValues.slotNumber = 1
        leaderSelector.masterConfigCheckValuesForTest = checkValues

        when:
        def future = new CompletableFuture()
        def thrownError = null
        try {
            leaderSelector.resetAsSlave('localhost', 7379) { e -> future.complete(e) }
        } catch (IllegalStateException ex) {
            thrownError = ex
        }
        def error = future.get()

        then:
        thrownError instanceof IllegalStateException
        error instanceof IllegalStateException
        localPersist.roleTransitionStore.load() == pending
        localPersist.roleTransitionWriteFenced

        cleanup:
        leaderSelector.masterConfigCheckValuesForTest = null
        ConfForGlobal.masterSlotNumber = savedMasterSlotNumber
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test promotion committing-state save failure aborts before publication (bug 68)'() {
        given:
        ConfForGlobal.netListenAddress = 'localhost:7380'
        LocalPersist.instance.socketInspector = new SocketInspector()
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)
        oneSlot.createReplPairAsSlave('localhost', 7379)
        oneSlot.onlyOneReplPairAsSlave.masterReadonly = true
        oneSlot.onlyOneReplPairAsSlave.allCaughtUp = true
        oneSlot.setReadonly(true)
        oneSlot.setCanRead(false)
        localPersist.roleTransitionStore.setFailSavePhaseForTest(RoleTransitionState.Phase.COMMITTING)

        when:
        def future = new CompletableFuture()
        LeaderSelector.instance.resetAsMaster(true) { e -> future.complete(e) }
        def error = future.get()

        then:
        error instanceof IOException
        oneSlot.readonly
        !localPersist.roleTransitionWriteFenced
        localPersist.roleTransitionStore.load().phase() == RoleTransitionState.Phase.ABORTED

        cleanup:
        localPersist.roleTransitionStore.setFailSavePhaseForTest(null)
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test promotion transition-state read failure stops before role work (bug 68)'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        def previousFailoverState = MultiWorkerServer.STATIC_GLOBAL_V.masterFailoverState
        localPersist.roleTransitionStore.setFailLoadForTest(true)

        when:
        def future = new CompletableFuture()
        LeaderSelector.instance.resetAsMaster(true) { e -> future.complete(e) }
        def error = future.get()

        then:
        error instanceof IOException
        MultiWorkerServer.STATIC_GLOBAL_V.masterFailoverState == previousFailoverState

        cleanup:
        localPersist.roleTransitionStore.setFailLoadForTest(false)
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test demotion transition-state read failure stops before role work (bug 68)'() {
        given:
        def savedMasterSlotNumber = ConfForGlobal.masterSlotNumber
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        def previousFailoverState = MultiWorkerServer.STATIC_GLOBAL_V.masterFailoverState
        localPersist.roleTransitionStore.setFailLoadForTest(true)

        when:
        def future = new CompletableFuture()
        LeaderSelector.instance.resetAsSlave('localhost', 7379) { e -> future.complete(e) }
        def error = future.get()

        then:
        error instanceof IOException
        ConfForGlobal.masterSlotNumber == savedMasterSlotNumber
        MultiWorkerServer.STATIC_GLOBAL_V.masterFailoverState == previousFailoverState

        cleanup:
        localPersist.roleTransitionStore.setFailLoadForTest(false)
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test promotion state-clear failure remains failed-fenced (bug 68)'() {
        given:
        ConfForGlobal.netListenAddress = 'localhost:7380'
        LocalPersist.instance.socketInspector = new SocketInspector()
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)
        oneSlot.createReplPairAsSlave('localhost', 7379)
        oneSlot.onlyOneReplPairAsSlave.masterReadonly = true
        oneSlot.onlyOneReplPairAsSlave.allCaughtUp = true
        oneSlot.setReadonly(true)
        oneSlot.setCanRead(false)
        localPersist.roleTransitionStore.setFailClearForTest(true)

        when:
        def future = new CompletableFuture()
        LeaderSelector.instance.resetAsMaster(true) { e -> future.complete(e) }
        def error = future.get()

        then:
        error instanceof IOException
        localPersist.roleTransitionWriteFenced
        localPersist.roleTransitionStore.load().phase() == RoleTransitionState.Phase.FAILED_FENCED

        cleanup:
        localPersist.roleTransitionStore.setFailClearForTest(false)
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test failed demotion remains fenced and durable for forward retry (bug 68)'() {
        given:
        def savedMasterSlotNumber = ConfForGlobal.masterSlotNumber
        ConfForGlobal.netListenAddress = 'localhost:7380'
        LocalPersist.instance.socketInspector = new SocketInspector()
        LocalPersistTest.prepareLocalPersist((byte) 1, (short) 2)
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId((short) 0, Thread.currentThread().threadId())
        localPersist.fixSlotThreadId((short) 1, Thread.currentThread().threadId())
        def slot0 = localPersist.oneSlot((short) 0)
        def slot1 = localPersist.oneSlot((short) 1)
        slot0.setReadonly(false)
        slot1.setReadonly(false)
        slot1.resetAsSlaveForceThrowAfterFenceForTest = true

        and:
        def leaderSelector = LeaderSelector.instance
        leaderSelector.masterAddressLocalMocked = null
        def checkValues = ConfForSlot.global.getSlaveCheckValues()
        checkValues.slotNumber = 2
        leaderSelector.masterConfigCheckValuesForTest = checkValues

        when:
        def future = new CompletableFuture()
        leaderSelector.resetAsSlave('localhost', 7379) { e -> future.complete(e) }
        def error = future.get()

        then:
        error != null
        localPersist.roleTransitionWriteFenced
        slot0.readonly
        slot1.readonly
        localPersist.roleTransitionStore.load().phase() == RoleTransitionState.Phase.FAILED_FENCED
        localPersist.roleTransitionStore.load().targetRole() == RoleTransitionState.TargetRole.SLAVE

        when: 'the controller retries the same demotion'
        def originalEpoch = localPersist.roleTransitionStore.load().epoch()
        future = new CompletableFuture()
        leaderSelector.resetAsSlave('localhost', 7379) { e -> future.complete(e) }
        error = future.get()

        then: 'the retry preserves the durable transition epoch'
        error != null
        localPersist.roleTransitionStore.load().epoch() == originalEpoch
        localPersist.roleTransitionWriteFenced

        cleanup:
        slot1.resetAsSlaveForceThrowAfterFenceForTest = false
        leaderSelector.masterConfigCheckValuesForTest = null
        ConfForGlobal.masterSlotNumber = savedMasterSlotNumber
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test resume committing promotion after restart converges and clears fence (bug 68)'() {
        given:
        ConfForGlobal.netListenAddress = 'localhost:7380'
        LocalPersist.instance.socketInspector = new SocketInspector()
        LocalPersistTest.prepareLocalPersist((byte) 1, (short) 2)
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId((short) 0, Thread.currentThread().threadId())
        localPersist.fixSlotThreadId((short) 1, Thread.currentThread().threadId())
        localPersist.initializedOneSlots().each {
            it.setReadonly(true)
            it.setCanRead(false)
        }
        def targets = localPersist.initializedOneSlots().collectEntries {
            [(it.slot()): new RoleTransitionState.BinlogTarget(0, 0L)]
        }
        def state = RoleTransitionState.begin(52L, RoleTransitionState.TargetRole.MASTER, '', 0, targets)
                .withPhase(RoleTransitionState.Phase.COMMITTING)
        localPersist.roleTransitionStore.save(state)
        localPersist.roleTransitionWriteFenced = true

        when:
        def future = new CompletableFuture()
        LeaderSelector.instance.resumePendingRoleTransition { e -> future.complete(e) }
        def error = future.get()

        then:
        error == null
        !localPersist.roleTransitionWriteFenced
        localPersist.initializedOneSlots().every { !it.readonly && it.canRead }
        localPersist.roleTransitionStore.load() == null

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test promotion preparation failure aborts before publication and releases node fence (bug 68)'() {
        given:
        ConfForGlobal.netListenAddress = 'localhost:7380'
        LocalPersist.instance.socketInspector = new SocketInspector()
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)
        oneSlot.createReplPairAsSlave('localhost', 7379)
        oneSlot.onlyOneReplPairAsSlave.masterReadonly = true
        oneSlot.onlyOneReplPairAsSlave.allCaughtUp = true
        oneSlot.setReadonly(true)
        oneSlot.setCanRead(false)
        def undeletable = new File(new File(Consts.persistDir, 'slot-0/binlog'), 'binlog-1')
        undeletable.mkdirs()
        new File(undeletable, 'keep.txt').text = 'x'

        when:
        def future = new CompletableFuture()
        LeaderSelector.instance.resetAsMaster(true) { e -> future.complete(e) }
        def error = future.get()

        then:
        error instanceof IOException
        oneSlot.readonly
        !localPersist.roleTransitionWriteFenced
        localPersist.roleTransitionStore.load().phase() == RoleTransitionState.Phase.ABORTED

        cleanup:
        undeletable.deleteDir()
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test successful demotion converges every slot then clears durable fence (bug 68)'() {
        given:
        def savedMasterSlotNumber = ConfForGlobal.masterSlotNumber
        ConfForGlobal.netListenAddress = 'localhost:7380'
        LocalPersist.instance.socketInspector = new SocketInspector()
        LocalPersistTest.prepareLocalPersist((byte) 1, (short) 2)
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId((short) 0, Thread.currentThread().threadId())
        localPersist.fixSlotThreadId((short) 1, Thread.currentThread().threadId())
        localPersist.initializedOneSlots().each { it.setReadonly(false) }
        def leaderSelector = LeaderSelector.instance
        leaderSelector.masterAddressLocalMocked = null
        def checkValues = ConfForSlot.global.getSlaveCheckValues()
        checkValues.slotNumber = 2
        leaderSelector.masterConfigCheckValuesForTest = checkValues

        when:
        def future = new CompletableFuture()
        leaderSelector.resetAsSlave('localhost', 7379) { e -> future.complete(e) }
        def error = future.get()

        then:
        error == null
        !localPersist.roleTransitionWriteFenced
        localPersist.initializedOneSlots().every { it.readonly && !it.canRead }
        localPersist.roleTransitionStore.load() == null

        cleanup:
        leaderSelector.masterConfigCheckValuesForTest = null
        ConfForGlobal.masterSlotNumber = savedMasterSlotNumber
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test demotion state-clear failure remains failed-fenced (bug 68)'() {
        given:
        def savedMasterSlotNumber = ConfForGlobal.masterSlotNumber
        ConfForGlobal.netListenAddress = 'localhost:7380'
        LocalPersist.instance.socketInspector = new SocketInspector()
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        localPersist.oneSlot(slot).setReadonly(false)
        localPersist.roleTransitionStore.setFailClearForTest(true)
        def leaderSelector = LeaderSelector.instance
        def checkValues = ConfForSlot.global.getSlaveCheckValues()
        checkValues.slotNumber = 1
        leaderSelector.masterConfigCheckValuesForTest = checkValues

        when:
        def future = new CompletableFuture()
        leaderSelector.resetAsSlave('localhost', 7379) { e -> future.complete(e) }
        def error = future.get()

        then:
        error instanceof IOException
        localPersist.roleTransitionWriteFenced
        localPersist.roleTransitionStore.load().phase() == RoleTransitionState.Phase.FAILED_FENCED
        localPersist.roleTransitionStore.load().targetRole() == RoleTransitionState.TargetRole.SLAVE

        cleanup:
        localPersist.roleTransitionStore.setFailClearForTest(false)
        leaderSelector.masterConfigCheckValuesForTest = null
        ConfForGlobal.masterSlotNumber = savedMasterSlotNumber
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test failed-fenced restart remains fenced for authoritative reconciliation (bug 68)'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        def state = RoleTransitionState.begin(53L, RoleTransitionState.TargetRole.SLAVE,
                'master', 7379, [:]).withError(RoleTransitionState.Phase.FAILED_FENCED, 'disk failure')
        localPersist.roleTransitionStore.save(state)
        localPersist.roleTransitionWriteFenced = true

        when:
        def future = new CompletableFuture()
        LeaderSelector.instance.resumePendingRoleTransition { e -> future.complete(e) }
        def error = future.get()

        then:
        error instanceof IllegalStateException
        localPersist.roleTransitionWriteFenced
        localPersist.roleTransitionStore.load() == state
        MultiWorkerServer.STATIC_GLOBAL_V.masterFailoverState == 'failed-fenced'

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test promote readonly stream slot without repl pair to master'() {
        given:
        ConfForGlobal.netListenAddress = 'localhost:7380'
        LocalPersist.instance.socketInspector = new SocketInspector()

        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        and:
        def leaderSelector = LeaderSelector.instance
        leaderSelector.masterAddressLocalMocked = null
        oneSlot.readonly = true
        oneSlot.canRead = false
        assert oneSlot.onlyOneReplPairAsSlave == null

        when:
        def future = new CompletableFuture()
        leaderSelector.resetAsMaster(true) { e ->
            if (e != null) {
                println e.message
                future.complete(false)
            } else {
                future.complete(true)
            }
        }
        def r = future.get()

        then:
        r
        !oneSlot.readonly
        oneSlot.canRead

        cleanup:
        leaderSelector.masterAddressLocalMocked = null
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test reset as master'() {
        given:
        ConfForGlobal.netListenAddress = 'localhost:7380'
        LocalPersist.instance.socketInspector = new SocketInspector()

        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        and:
        def leaderSelector = LeaderSelector.instance

        ConfForGlobal.indexWorkers = (byte) 1
        localPersist.startIndexHandlerPool()
        Thread.sleep(1000)

        def eventloopCurrent = Eventloop.builder()
                .withCurrentThread()
                .withIdleInterval(Duration.ofMillis(100))
                .build()

        when:
        leaderSelector.resetAsMasterCount = 99
        def future = new CompletableFuture()
        leaderSelector.resetAsMaster { e ->
            if (e != null) {
                println e.message
                future.complete(false)
            } else {
                future.complete(true)
            }
        }
        def r = future.get()
        then:
        // is already master, skip
        r

        when:
        oneSlot.createReplPairAsSlave('localhost', 7379)
        future = new CompletableFuture()
        leaderSelector.resetAsMaster { e ->
            if (e != null) {
                println e.message
                future.complete(false)
            } else {
                future.complete(true)
            }
        }
        r = future.get()
        then:
        !r

        when:
        def replPairAsSlave = oneSlot.onlyOneReplPairAsSlave
        replPairAsSlave.masterCanNotConnect = true
        future = new CompletableFuture()
        leaderSelector.resetAsMaster { e ->
            if (e != null) {
                println e.message
                future.complete(false)
            } else {
                future.complete(true)
            }
        }
        r = future.get()
        then:
        !r

        when:
        oneSlot.createReplPairAsSlave('localhost', 7379)
        replPairAsSlave = oneSlot.onlyOneReplPairAsSlave
        replPairAsSlave.masterCanNotConnect = false
        replPairAsSlave.masterReadonly = true
        replPairAsSlave.allCaughtUp = false
        future = new CompletableFuture()
        leaderSelector.resetAsMaster { e ->
            if (e != null) {
                println e.message
                future.complete(false)
            } else {
                future.complete(true)
            }
        }
        r = future.get()
        then:
        leaderSelector.lastResetAsMasterTimeMillis > 0
        !r

        when:
        replPairAsSlave.masterReadonly = false
        future = new CompletableFuture()
        leaderSelector.resetAsMaster { e ->
            if (e != null) {
                println e.message
                future.complete(false)
            } else {
                future.complete(true)
            }
        }
        r = future.get()
        then:
        !r

        when:
        future = new CompletableFuture()
        leaderSelector.resetAsMaster(true) { e ->
            if (e != null) {
                println e.message
                future.complete(false)
            } else {
                future.complete(true)
            }
        }
        r = future.get()
        then:
        // force, ignore master readonly or not
        r

        when:
        replPairAsSlave.masterReadonly = true
        replPairAsSlave.allCaughtUp = true
        future = new CompletableFuture()
        leaderSelector.resetAsMaster { e ->
            if (e != null) {
                println e.message
                future.complete(false)
            } else {
                future.complete(true)
            }
        }
        r = future.get()
        then:
        r

        when:
        oneSlot.createReplPairAsSlave('localhost', 7379)
        replPairAsSlave = oneSlot.onlyOneReplPairAsSlave
        replPairAsSlave.masterCanNotConnect = true
        replPairAsSlave.masterReadonly = true
        replPairAsSlave.allCaughtUp = true
        future = new CompletableFuture()
        leaderSelector.resetAsMaster { e ->
            if (e != null) {
                println e.message
                future.complete(false)
            } else {
                future.complete(true)
            }
        }
        r = future.get()
        then:
        r

        when:
        leaderSelector.masterAddressLocalMocked = 'localhost:7379'
        future = new CompletableFuture()
        leaderSelector.resetAsMaster { e ->
            if (e != null) {
                println e.message
                future.complete(false)
            } else {
                future.complete(true)
            }
        }
        r = future.get()
        then:
        // use mock, just return
        r

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'reset as slave'() {
        given:
        ConfForGlobal.netListenAddress = 'localhost:7380'
        LocalPersist.instance.socketInspector = new SocketInspector()

        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        and:
        def leaderSelector = LeaderSelector.instance
        leaderSelector.masterAddressLocalMocked = null

        ConfForGlobal.indexWorkers = (byte) 1
        localPersist.startIndexHandlerPool()
        Thread.sleep(1000)

        def eventloopCurrent = Eventloop.builder()
                .withCurrentThread()
                .withIdleInterval(Duration.ofMillis(100))
                .build()

        when:
        oneSlot.doMockWhenCreateReplPairAsSlave = true
        oneSlot.createReplPairAsSlave('localhost', 7379)
        leaderSelector.masterAddressLocalMocked = 'localhost:7379'
        def future = new CompletableFuture()
        leaderSelector.resetAsSlaveCount = 99
        leaderSelector.resetAsSlave('localhost', 7379) { e ->
            if (e != null) {
                println e.message
                future.complete(false)
            } else {
                future.complete(true)
            }
        }
        def r = future.get()
        then:
        // use mock, just return
        r

        // need redis-server running
        when:
        leaderSelector.masterAddressLocalMocked = null
        boolean doThisCase = false
        def slaveCheckValues = ConfForSlot.global.getSlaveCheckValues()
        slaveCheckValues.currentTimeMillis = System.currentTimeMillis() - 1000
        def objectMapper = new ObjectMapper()
        def jsonStr = objectMapper.writeValueAsString(slaveCheckValues)

        RedisServer redisServer
        if (RedisServer.isBinExists()) {
            def redisServerDir = '/tmp/redis_server_for_leader_selector_test'
            new File(redisServerDir).mkdir()
            redisServer = new RedisServer().port(16379).dir(redisServerDir).daemonize().noSave()

            boolean isRunOk = false
            if (Utils.isPortListenAvailable(16379)) {
                def exitCode = redisServer.run()
                isRunOk = exitCode == 0
                Thread.sleep(1000 * 5)
            } else {
                redisServer = null
                println 'port 16379 is already listening'
                isRunOk = true
            }

            if (isRunOk) {
                try {
                    def jedisPool = JedisPoolHolder.instance.createIfNotCached('localhost', 16379)
                    JedisPoolHolder.exe(jedisPool) { jedis ->
                        jedis.set(XGroup.X_REPL_AS_GET_CMD_KEY_PREFIX_FOR_DISPATCH + "," +
                                XGroup.X_CONF_FOR_SLOT_AS_SUB_CMD,
                                jsonStr)
                        jedis.set(XGroup.X_REPL_AS_GET_CMD_KEY_PREFIX_FOR_DISPATCH + ",slot,0," +
                                XGroup.X_GET_FIRST_SLAVE_LISTEN_ADDRESS_AS_SUB_CMD,
                                'localhost:6380')
                    }
                    doThisCase = true
                } catch (Exception e) {
                    println e.message
                }
            }
        }

        if (doThisCase) {
            // change master port, need close old as slave
            future = new CompletableFuture()
            leaderSelector.resetAsSlave('localhost', 16379) { e ->
                if (e != null) {
                    println e.message
                    future.complete(false)
                } else {
                    future.complete(true)
                }
            }
            r = future.get()
        } else {
            r = false
        }
        then:
        // json not match
        !r

        when:
        slaveCheckValues.currentTimeMillis = System.currentTimeMillis()
        jsonStr = objectMapper.writeValueAsString(slaveCheckValues)
        if (doThisCase) {
            def jedisPool = JedisPoolHolder.instance.createIfNotCached('localhost', 16379)
            JedisPoolHolder.exe(jedisPool) { jedis ->
                jedis.set(XGroup.X_REPL_AS_GET_CMD_KEY_PREFIX_FOR_DISPATCH + "," +
                        XGroup.X_CONF_FOR_SLOT_AS_SUB_CMD,
                        jsonStr)
            }
            future = new CompletableFuture()
            leaderSelector.resetAsSlave('localhost', 16379) { e ->
                if (e != null) {
                    println e.message
                    future.complete(false)
                } else {
                    future.complete(true)
                }
            }
            r = future.get()
        } else {
            r = true
        }
        then:
        // json match
        r
        leaderSelector.lastResetAsSlaveTimeMillis >= 0

        when:
        if (doThisCase) {
            future = new CompletableFuture()
            leaderSelector.resetAsSlave('localhost', 16379) { e ->
                if (e != null) {
                    println e.message
                    future.complete(false)
                } else {
                    future.complete(true)
                }
            }
            r = future.get()
        } else {
            r = true
        }
        then:
        // is already slave, target master is same, skip
        r

        when:
        if (doThisCase) {
            oneSlot.removeReplPairAsSlave()
            future = new CompletableFuture()
            leaderSelector.resetAsSlave('localhost', 16379) { e ->
                if (e != null) {
                    println e.message
                    future.complete(false)
                } else {
                    future.complete(true)
                }
            }
            r = future.get()
        }
        then:
        // master become slave
        r

        when:
        def firstSlaveListenAddress = doThisCase ?
                leaderSelector.getFirstSlaveListenAddressByMasterHostAndPort('localhost', 16379, slot) :
                'localhost:6380'
        then:
        firstSlaveListenAddress == 'localhost:6380'

        when:
        leaderSelector.masterAddressLocalMocked = 'localhost:6379'
        firstSlaveListenAddress = leaderSelector.getFirstSlaveListenAddressByMasterHostAndPort('localhost', 16379, slot)
        then:
        firstSlaveListenAddress == 'localhost:6379'

        cleanup:
        JedisPoolHolder.instance.cleanUp()
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
        if (redisServer) {
            redisServer.stop()
        }
    }

    def 'test same master reset clears canRead'() {
        given:
        ConfForGlobal.netListenAddress = 'localhost:7380'
        LocalPersist.instance.socketInspector = new SocketInspector()

        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        and:
        def leaderSelector = LeaderSelector.instance
        leaderSelector.masterAddressLocalMocked = null
        RedisServer redisServer
        boolean doThisCase = false
        if (RedisServer.isBinExists()) {
            def redisServerDir = '/tmp/redis_server_for_leader_selector_test'
            new File(redisServerDir).mkdir()
            redisServer = new RedisServer().port(16379).dir(redisServerDir).daemonize().noSave()

            boolean isRunOk = false
            if (Utils.isPortListenAvailable(16379)) {
                def exitCode = redisServer.run()
                isRunOk = exitCode == 0
                Thread.sleep(1000 * 5)
            } else {
                redisServer = null
                println 'port 16379 is already listening'
                isRunOk = true
            }

            if (isRunOk) {
                doThisCase = true
            }
        }

        and:
        oneSlot.doMockWhenCreateReplPairAsSlave = true
        oneSlot.createReplPairAsSlave('localhost', 16379)
        oneSlot.canRead = true

        when:
        def future = new CompletableFuture()
        def updateCheckValues = new AtomicBoolean(false)
        def firstCheckValuesWritten = new CountDownLatch(1)
        Thread updateCheckValuesThread = null
        if (doThisCase) {
            updateCheckValues.set(true)
            updateCheckValuesThread = Thread.start {
                def jedisPool = JedisPoolHolder.instance.createIfNotCached('localhost', 16379)
                while (updateCheckValues.get()) {
                    def slaveCheckValues = ConfForSlot.global.getSlaveCheckValues()
                    def jsonStr = new ObjectMapper().writeValueAsString(slaveCheckValues)
                    JedisPoolHolder.exe(jedisPool) { jedis ->
                        jedis.set(XGroup.X_REPL_AS_GET_CMD_KEY_PREFIX_FOR_DISPATCH + "," +
                                XGroup.X_CONF_FOR_SLOT_AS_SUB_CMD,
                                jsonStr)
                    }
                    firstCheckValuesWritten.countDown()
                    Thread.sleep(10)
                }
            }
            firstCheckValuesWritten.await(5, TimeUnit.SECONDS)
            leaderSelector.resetAsSlave('localhost', 16379) { e ->
                updateCheckValues.set(false)
                if (e != null) {
                    println e.message
                    future.complete(false)
                } else {
                    future.complete(true)
                }
            }
        } else {
            future.complete(true)
        }
        def r = future.get()
        if (updateCheckValuesThread != null) {
            updateCheckValues.set(false)
            updateCheckValuesThread.join(1000)
        }

        then:
        r
        doThisCase ? !oneSlot.canRead : true

        cleanup:
        JedisPoolHolder.instance.cleanUp()
        leaderSelector.masterAddressLocalMocked = null
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
        if (redisServer) {
            redisServer.stop()
        }
    }

    def 'test failover state observability'() {
        given:
        def savedListen = ConfForGlobal.netListenAddress
        ConfForGlobal.netListenAddress = 'localhost:7380'
        LocalPersist.instance.socketInspector = new SocketInspector()

        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        def oneSlot = localPersist.oneSlot(slot)

        and:
        // Build the slot-worker eventloop and start it on a separate thread, then park it
        // with a busy task so the role transition's slot work stays pending until we release it.
        // Earlier tests may have bound BlockingList.slotWorkerEventloopArray to stale eventloops;
        // rebind it to ours so asyncRun path-2 (if reached) uses the right eventloop.
        def slotEventloop = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(10))
                .build()
        slotEventloop.keepAlive(true)
        Thread.start { slotEventloop.run() }
        Thread.sleep(200)
        oneSlot.setSlotWorkerEventloop(slotEventloop)
        localPersist.fixSlotThreadId(slot, slotEventloop.getEventloopThread().threadId())
        BlockingList.initBySlotWorkerEventloopArray(new Eventloop[]{slotEventloop})

        // Park the slot eventloop with a busy task so resetAsMaster's slot work stays queued.
        def releaseLatch = new CountDownLatch(1)
        def parkingStarted = new CountDownLatch(1)
        slotEventloop.execute {
            parkingStarted.countDown()
            releaseLatch.await()
        }
        parkingStarted.await(2, TimeUnit.SECONDS)

        and:
        def leaderSelector = LeaderSelector.instance
        // Earlier tests in this class may leak masterAddressLocalMocked. Reset it so resetAsMaster
        // actually runs the failover-state transition instead of short-circuiting.
        leaderSelector.masterAddressLocalMocked = null

        MultiWorkerServer.STATIC_GLOBAL_V.masterFailoverState = 'no-failover'
        def prevFailoverState = MultiWorkerServer.STATIC_GLOBAL_V.masterFailoverState

        when: 'resetAsMaster is called while slot eventloop is busy'
        leaderSelector.resetAsMaster(true) { e -> }
        // The slot eventloop is busy with the parking task, so resetAsMaster's slot work is
        // queued but not executed. With the bug (synchronous finally), the state would already
        // be restored to prevFailoverState. With the fix (clear in whenComplete), the state
        // must still be 'promotion-in-progress' here.
        def stateDuringTransition = MultiWorkerServer.STATIC_GLOBAL_V.masterFailoverState
        // Release the parking task so the slot work can run.
        releaseLatch.countDown()
        then:
        stateDuringTransition == 'promotion-in-progress'

        cleanup:
        slotEventloop.breakEventloop()
        leaderSelector.masterAddressLocalMocked = null
        MultiWorkerServer.STATIC_GLOBAL_V.masterFailoverState = 'no-failover'
        ConfForGlobal.netListenAddress = savedListen
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test resetAsSlave restores state on sync error path'() {
        given:
        def savedListen = ConfForGlobal.netListenAddress
        ConfForGlobal.netListenAddress = 'localhost:7380'
        LocalPersist.instance.socketInspector = new SocketInspector()

        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        and:
        def leaderSelector = LeaderSelector.instance
        // Earlier tests in this class may leak masterAddressLocalMocked. Reset it so resetAsSlave
        // actually runs the failover-state transition instead of short-circuiting.
        leaderSelector.masterAddressLocalMocked = null

        MultiWorkerServer.STATIC_GLOBAL_V.masterFailoverState = 'no-failover'
        def prevFailoverState = MultiWorkerServer.STATIC_GLOBAL_V.masterFailoverState

        when: 'resetAsSlave is called with an unreachable master so checkMasterConfigMatch fails sync'
        // 127.0.0.1:1 is reserved and not listening — checkMasterConfigMatch will hit a connect
        // timeout / refused error synchronously and the early-return path runs.
        def callbackInvoked = new CountDownLatch(1)
        def callbackException = new AtomicReference()
        leaderSelector.resetAsSlave('127.0.0.1', 1) { e -> callbackException.set(e); callbackInvoked.countDown() }
        then: 'after the synchronous early-return path runs, state is restored to prevFailoverState'
        callbackInvoked.await(5, TimeUnit.SECONDS)
        // The early-return path (LeaderSelector.doResetAsSlave) explicitly restores the
        // state to prevFailoverState before returning. Allowing 'waiting-for-promotion'
        // here would mask a regression where the state was left stuck in the transition
        // value — which is exactly what e31ad43e and a0a39d8c were meant to prevent.
        MultiWorkerServer.STATIC_GLOBAL_V.masterFailoverState == prevFailoverState
        // And: the callback fired with a non-null exception (config check failed).
        callbackException.get() != null

        cleanup:
        leaderSelector.masterAddressLocalMocked = null
        MultiWorkerServer.STATIC_GLOBAL_V.masterFailoverState = 'no-failover'
        ConfForGlobal.netListenAddress = savedListen
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test resetAsMaster on sparse local persist does not throw synchronously'() {
        given:
        def savedSlotNumber = ConfForGlobal.slotNumber
        def savedMasterSlotNumber = ConfForGlobal.masterSlotNumber
        def savedListen = ConfForGlobal.netListenAddress
        ConfForGlobal.netListenAddress = 'localhost:7380'
        LocalPersist.instance.socketInspector = new SocketInspector()

        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())

        and:
        def leaderSelector = LeaderSelector.instance
        leaderSelector.masterAddressLocalMocked = null
        MultiWorkerServer.STATIC_GLOBAL_V.masterFailoverState = 'no-failover'
        def prevFailoverState = MultiWorkerServer.STATIC_GLOBAL_V.masterFailoverState
        // sparse: ConfForGlobal.slotNumber=2 but only slot 0 is initialized in oneSlots[].
        // Before the fix this triggered ArrayIndexOutOfBoundsException on oneSlot((short) 1).
        ConfForGlobal.slotNumber = (short) 2
        ConfForGlobal.masterSlotNumber = (short) 1
        def callbackException = new AtomicReference()

        when:
        def thrown = null
        try {
            leaderSelector.resetAsMaster(true) { e -> callbackException.set(e) }
        } catch (RuntimeException e) {
            thrown = e
        }

        then: 'no synchronous throw on uninitialized slots (the Task 4.5 fix)'
        thrown == null
        callbackException.get() == null
        MultiWorkerServer.STATIC_GLOBAL_V.masterFailoverState == prevFailoverState

        cleanup:
        leaderSelector.masterAddressLocalMocked = null
        MultiWorkerServer.STATIC_GLOBAL_V.masterFailoverState = 'no-failover'
        ConfForGlobal.slotNumber = savedSlotNumber
        ConfForGlobal.masterSlotNumber = savedMasterSlotNumber
        ConfForGlobal.netListenAddress = savedListen
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test resetAsSlave on sparse local persist does not throw synchronously'() {
        given:
        def savedSlotNumber = ConfForGlobal.slotNumber
        def savedListen = ConfForGlobal.netListenAddress
        ConfForGlobal.netListenAddress = 'localhost:7380'
        LocalPersist.instance.socketInspector = new SocketInspector()

        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())

        and:
        def leaderSelector = LeaderSelector.instance
        leaderSelector.masterAddressLocalMocked = null
        MultiWorkerServer.STATIC_GLOBAL_V.masterFailoverState = 'no-failover'
        def prevFailoverState = MultiWorkerServer.STATIC_GLOBAL_V.masterFailoverState
        // sparse: ConfForGlobal.slotNumber=2 but only slot 0 is initialized in oneSlots[].
        // The resetAsSlave per-slot loop now uses initializedOneSlots() (same pattern as
        // resetAsMaster); this test confirms the sparse setup no longer throws synchronously
        // during the config-check / role-transition path.
        ConfForGlobal.slotNumber = (short) 2
        def callbackException = new AtomicReference()
        def callbackInvoked = new CountDownLatch(1)

        when: 'resetAsSlave to an unreachable master hits the early-return sync error path'
        leaderSelector.resetAsSlave('127.0.0.1', 1) { e ->
            callbackException.set(e)
            callbackInvoked.countDown()
        }

        then: 'no synchronous throw; callback notified, failover state restored'
        callbackInvoked.await(5, TimeUnit.SECONDS)
        callbackException.get() != null
        MultiWorkerServer.STATIC_GLOBAL_V.masterFailoverState == prevFailoverState

        cleanup:
        leaderSelector.masterAddressLocalMocked = null
        MultiWorkerServer.STATIC_GLOBAL_V.masterFailoverState = 'no-failover'
        ConfForGlobal.slotNumber = savedSlotNumber
        ConfForGlobal.netListenAddress = savedListen
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test canBeLeader false discovers master from zookeeper without leaderLatch (bug 95-9)'() {
        given:
        def leaderSelector = LeaderSelector.instance
        def savedCanBeLeader = ConfForGlobal.canBeLeader
        def savedMockedAddr = leaderSelector.masterAddressLocalMocked

        def clientField = LeaderSelector.getDeclaredField('client')
        clientField.setAccessible(true)
        def savedClient = clientField.get(leaderSelector)

        def latchField = LeaderSelector.getDeclaredField('leaderLatch')
        latchField.setAccessible(true)
        def savedLatch = latchField.get(leaderSelector)

        def latchPath = ConfForGlobal.zookeeperRootPath + ConfForGlobal.LEADER_LATCH_PATH
        def zkClient = new CuratorZookeeperClient('127.0.0.1:2181', 1000, 1000, null, new RetryOneTime(10)) {
            @Override
            boolean isConnected() {
                return true
            }
        }
        def childrenBuilder = Mock(GetChildrenBuilder)
        def dataBuilder = Mock(GetDataBuilder)
        def mockClient = Mock(CuratorFramework)

        mockClient.getZookeeperClient() >> zkClient
        mockClient.getChildren() >> childrenBuilder
        mockClient.getData() >> dataBuilder
        childrenBuilder.forPath(latchPath) >> ['_c_0002-latch-0000000002', '_c_0001-latch-0000000001']
        dataBuilder.forPath(latchPath + '/_c_0001-latch-0000000001') >> '10.0.0.1:7379'.bytes

        leaderSelector.masterAddressLocalMocked = null
        ConfForGlobal.canBeLeader = false
        clientField.set(leaderSelector, mockClient)
        latchField.set(leaderSelector, null)

        when: 'non-leader-eligible follower queries master address while leaderLatch is null'
        def masterAddr = leaderSelector.tryConnectAndGetMasterListenAddress(true)

        then: 'master address is discovered from ZooKeeper children'
        masterAddr == '10.0.0.1:7379'
        leaderSelector.getLastGetMasterListenAddressAsSlave() == '10.0.0.1:7379'

        when: 'client is null, getMasterListenAddressAsSlave returns null safely'
        clientField.set(leaderSelector, null)
        def m = LeaderSelector.getDeclaredMethod('getMasterListenAddressAsSlave')
        m.setAccessible(true)
        def nullAddr = m.invoke(leaderSelector)

        then:
        nullAddr == null

        cleanup:
        clientField.set(leaderSelector, savedClient)
        latchField.set(leaderSelector, savedLatch)
        ConfForGlobal.canBeLeader = savedCanBeLeader
        leaderSelector.masterAddressLocalMocked = savedMockedAddr
    }

    def 'test startLeaderLatch publishes announcedHostPortString instead of netListenAddress (bug 95-10)'() {
        given:
        def leaderSelector = LeaderSelector.instance
        def savedListen = ConfForGlobal.netListenAddress
        def savedAnnounceIp = ConfForGlobal.replicaAnnounceIp
        def savedAnnouncePort = ConfForGlobal.replicaAnnouncePort
        def savedZkRootPath = ConfForGlobal.zookeeperRootPath

        def clientField = LeaderSelector.getDeclaredField('client')
        clientField.setAccessible(true)
        def savedClient = clientField.get(leaderSelector)

        def latchField = LeaderSelector.getDeclaredField('leaderLatch')
        latchField.setAccessible(true)
        def savedLatch = latchField.get(leaderSelector)

        ConfForGlobal.zookeeperRootPath = '/velo'
        ConfForGlobal.netListenAddress = '0.0.0.0:7379'
        ConfForGlobal.replicaAnnounceIp = '10.0.0.5'
        ConfForGlobal.replicaAnnouncePort = 7380
        clientField.set(leaderSelector, Mock(CuratorFramework))
        latchField.set(leaderSelector, null)

        when: 'startLeaderLatch creates the Curator LeaderLatch'
        leaderSelector.startLeaderLatch()
        def createdLatch = latchField.get(leaderSelector) as LeaderLatch

        then: 'LeaderLatch id is the announced host:port, not the raw bind address'
        createdLatch != null
        createdLatch.getId() == '10.0.0.5:7380'

        cleanup:
        clientField.set(leaderSelector, savedClient)
        latchField.set(leaderSelector, savedLatch)
        ConfForGlobal.zookeeperRootPath = savedZkRootPath
        ConfForGlobal.netListenAddress = savedListen
        ConfForGlobal.replicaAnnounceIp = savedAnnounceIp
        ConfForGlobal.replicaAnnouncePort = savedAnnouncePort
    }

    def 'test FAILED_FENCED recovery clears masterFailoverState and promotes canRead false slot (bug 95-12)'() {
        given:
        def savedSlotNumber = ConfForGlobal.slotNumber
        def savedMasterSlotNumber = ConfForGlobal.masterSlotNumber
        def savedListen = ConfForGlobal.netListenAddress
        ConfForGlobal.slotNumber = (short) 1
        ConfForGlobal.masterSlotNumber = 0
        ConfForGlobal.netListenAddress = 'localhost:7380'

        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.socketInspector = new SocketInspector()
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)
        oneSlot.doMockWhenCreateReplPairAsSlave = true

        def leaderSelector = LeaderSelector.instance
        def savedMockedAddr = leaderSelector.masterAddressLocalMocked
        leaderSelector.masterAddressLocalMocked = null

        when: 'resetAsMaster recovers from failed-fenced on a partially committed slot (readonly=false, canRead=false)'
        MultiWorkerServer.STATIC_GLOBAL_V.masterFailoverState = 'failed-fenced'
        localPersist.setRoleTransitionWriteFenced(true)
        oneSlot.setReadonly(false)
        oneSlot.setCanRead(false)

        def masterErr = new AtomicReference<Exception>()
        def masterDone = new CountDownLatch(1)
        leaderSelector.resetAsMaster(true) { e ->
            masterErr.set(e)
            masterDone.countDown()
        }

        then: 'promotion succeeds, masterFailoverState resets to no-failover, and slot becomes readable'
        masterDone.await(5, TimeUnit.SECONDS)
        masterErr.get() == null
        !localPersist.isRoleTransitionWriteFenced()
        MultiWorkerServer.STATIC_GLOBAL_V.masterFailoverState == 'no-failover'
        oneSlot.isCanRead()
        !oneSlot.isReadonly()

        when: 'resetAsSlave recovers from failed-fenced'
        leaderSelector.setMasterConfigCheckValuesForTest(ConfForSlot.global.getSlaveCheckValues())
        MultiWorkerServer.STATIC_GLOBAL_V.masterFailoverState = 'failed-fenced'
        localPersist.setRoleTransitionWriteFenced(true)

        def slaveErr = new AtomicReference<Exception>()
        def slaveDone = new CountDownLatch(1)
        leaderSelector.resetAsSlave('127.0.0.1', 7379) { e ->
            slaveErr.set(e)
            slaveDone.countDown()
        }

        then: 'demotion succeeds and masterFailoverState resets to no-failover'
        slaveDone.await(5, TimeUnit.SECONDS)
        slaveErr.get() == null
        !localPersist.isRoleTransitionWriteFenced()
        MultiWorkerServer.STATIC_GLOBAL_V.masterFailoverState == 'no-failover'

        cleanup:
        leaderSelector.setMasterConfigCheckValuesForTest(null)
        leaderSelector.masterAddressLocalMocked = savedMockedAddr
        MultiWorkerServer.STATIC_GLOBAL_V.masterFailoverState = 'no-failover'
        localPersist.setRoleTransitionWriteFenced(false)
        ConfForGlobal.slotNumber = savedSlotNumber
        ConfForGlobal.masterSlotNumber = savedMasterSlotNumber
        ConfForGlobal.netListenAddress = savedListen
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }
}
