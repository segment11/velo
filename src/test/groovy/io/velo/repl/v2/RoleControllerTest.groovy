package io.velo.repl.v2

import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicReference
import java.util.function.Consumer

import org.jetbrains.annotations.NotNull
import org.jetbrains.annotations.Nullable
import spock.lang.Specification
import spock.lang.TempDir

import io.velo.HostAndPort
import io.velo.repl.RoleTransitionState

class RoleControllerTest extends Specification {

    @TempDir
    Path tempDir

    static class FakeSlotState {
        boolean readonly
        boolean canRead = true
        boolean binlogOn = true
        boolean fenced
        long replId
        String upstreamHost
        int upstreamPort
        boolean hasDownstream
        int prepareMasterCount
        int commitMasterCount
        int prepareSlaveCount
        int commitSlaveCount
        int attachUpstreamCount
        int detachUpstreamCount
        int rollbackCount
        RoleTransitionState.TargetRole lastRollbackTargetRole
        RoleTransitionState.PriorRole lastRollbackPriorRole
    }

    static class FakeSlotRoleOperations implements RoleController.SlotRoleOperations {
        final File dir
        final short[] slots
        final Map<Short, FakeSlotState> states = new LinkedHashMap<>()
        final Set<String> selfAddresses = new HashSet<>(['127.0.0.1:7379', 'localhost:7379'])
        final AtomicLong replIdSeq = new AtomicLong(1000L)
        final List<String> events = new CopyOnWriteArrayList<>()

        boolean deferRunOnSlot = false
        final List<Runnable> deferredTasks = new ArrayList<>()
        ExecutorService[] slotExecutors
        Consumer<Short> afterPrepareHook

        Short failPrepareSlot
        Short failCommitSlot
        Short failRollbackSlot
        Short failAttachSlot
        Short failDetachSlot
        Short failDispatchSlot
        Short errorPrepareSlot
        Short errorDispatchSlot
        Short throwAfterTaskDispatchSlot
        boolean returnZeroReplId

        FakeSlotRoleOperations(File dir, int slotCount = 4) {
            this.dir = dir
            this.slots = new short[slotCount]
            for (int i = 0; i < slotCount; i++) {
                short s = (short) i
                this.slots[i] = s
                this.states[s] = new FakeSlotState()
            }
        }

        FakeSlotState slotState(int slot) {
            return states[(short) slot]
        }

        void markAllAsSlave(String host, int port) {
            for (short s : slots) {
                def st = states[s]
                st.upstreamHost = host
                st.upstreamPort = port
                st.readonly = true
                st.canRead = true
                st.hasDownstream = false
            }
        }

        void runAllDeferred() {
            while (!deferredTasks.isEmpty()) {
                def batch = new ArrayList<Runnable>(deferredTasks)
                deferredTasks.clear()
                for (Runnable r : batch) {
                    r.run()
                }
            }
        }

        @Override
        short[] initializedSlots() {
            return slots.clone()
        }

        @Override
        boolean needsPromotion(short slot) {
            def st = states[slot]
            return st.upstreamHost != null || st.readonly || !st.canRead
        }

        @Override
        boolean isSlaveOf(short slot, @NotNull String host, int port) {
            def st = states[slot]
            return host == st.upstreamHost && port == st.upstreamPort && st.readonly && !st.hasDownstream
        }

        @Override
        long generateNewReplId(short slot) {
            if (returnZeroReplId) {
                return 0L
            }
            return replIdSeq.incrementAndGet()
        }

        @Override
        void runOnSlot(short slot, @NotNull Runnable task) {
            if (errorDispatchSlot != null && errorDispatchSlot == slot) {
                throw new AssertionError("dispatch error on slot ${slot}")
            }
            if (failDispatchSlot != null && failDispatchSlot == slot) {
                throw new IllegalStateException("dispatch failed on slot ${slot}")
            }
            if (slotExecutors != null) {
                slotExecutors[slot].execute(task)
            } else if (deferRunOnSlot) {
                deferredTasks.add(task)
            } else {
                task.run()
                if (throwAfterTaskDispatchSlot != null && throwAfterTaskDispatchSlot == slot) {
                    throw new RuntimeException("post-task dispatch error on slot ${slot}")
                }
            }
        }

        @Override
        void fenceSlotWrites(short slot, boolean fenced) {
            states[slot].fenced = fenced
            events.add("fence:${slot}:${fenced}".toString())
        }

        @Override
        void prepareSlotForMaster(short slot) {
            events.add("prepareMaster:${slot}".toString())
            if (errorPrepareSlot != null && errorPrepareSlot == slot) {
                throw new AssertionError("prepare error on slot ${slot}")
            }
            if (failPrepareSlot != null && failPrepareSlot == slot) {
                throw new RuntimeException("prepare master failed on slot ${slot}")
            }
            def st = states[slot]
            st.prepareMasterCount++
            st.readonly = true
            st.upstreamHost = null
            st.upstreamPort = 0
            if (afterPrepareHook != null) {
                afterPrepareHook.accept(slot)
            }
        }

        @Override
        void commitSlotAsMaster(short slot, long newReplId) {
            events.add("commitMaster:${slot}:${newReplId}".toString())
            if (failCommitSlot != null && failCommitSlot == slot) {
                throw new RuntimeException("commit master failed on slot ${slot}")
            }
            def st = states[slot]
            st.commitMasterCount++
            st.replId = newReplId
            st.binlogOn = true
            st.readonly = false
            st.canRead = true
            st.upstreamHost = null
            st.upstreamPort = 0
        }

        @Override
        void prepareSlotForSlave(short slot) {
            events.add("prepareSlave:${slot}".toString())
            if (failPrepareSlot != null && failPrepareSlot == slot) {
                throw new RuntimeException("prepare slave failed on slot ${slot}")
            }
            def st = states[slot]
            st.prepareSlaveCount++
            st.hasDownstream = false
            st.readonly = true
            st.canRead = false
        }

        @Override
        void commitSlotAsSlave(short slot, @NotNull String host, int port) {
            events.add("commitSlave:${slot}:${host}:${port}".toString())
            if (failCommitSlot != null && failCommitSlot == slot) {
                throw new RuntimeException("commit slave failed on slot ${slot}")
            }
            def st = states[slot]
            st.commitSlaveCount++
            st.upstreamHost = host
            st.upstreamPort = port
            st.readonly = true
            st.canRead = false
        }

        @Override
        void attachSlotUpstream(short slot, @NotNull String host, int port) {
            events.add("attachUpstream:${slot}:${host}:${port}".toString())
            if (failAttachSlot != null && failAttachSlot == slot) {
                throw new RuntimeException("attach upstream failed on slot ${slot}")
            }
            def st = states[slot]
            st.attachUpstreamCount++
            st.upstreamHost = host
            st.upstreamPort = port
        }

        @Override
        void detachSlotUpstream(short slot) {
            events.add("detachUpstream:${slot}".toString())
            if (failDetachSlot != null && failDetachSlot == slot) {
                throw new RuntimeException("detach upstream failed on slot ${slot}")
            }
            def st = states[slot]
            st.detachUpstreamCount++
            st.upstreamHost = null
            st.upstreamPort = 0
            st.readonly = false
            st.canRead = true
        }

        @Override
        void rollbackSlotOnAbort(short slot, @NotNull RoleTransitionState.TargetRole failedTargetRole,
                                 @Nullable RoleTransitionState.PriorRole priorRole) {
            events.add("rollback:${slot}:${failedTargetRole}".toString())
            if (failRollbackSlot != null && failRollbackSlot == slot) {
                throw new RuntimeException("rollback failed on slot ${slot}")
            }
            def st = states[slot]
            st.rollbackCount++
            st.lastRollbackTargetRole = failedTargetRole
            st.lastRollbackPriorRole = priorRole
        }

        @Override
        boolean isSelfAddress(@NotNull String host, int port) {
            return selfAddresses.contains("${host}:${port}".toString())
        }

        @Override
        @NotNull
        File persistDir() {
            return dir
        }
    }

    private FakeSlotRoleOperations newOps(String subDir = 'node', int slotCount = 4) {
        def dir = tempDir.resolve(subDir).toFile()
        dir.mkdirs()
        return new FakeSlotRoleOperations(dir, slotCount)
    }

    def 'test promote to master across four slots with deferred execution and canRead false invariant'() {
        given:
        def ops = newOps('promote-4')
        // Slots 0..2 are active slaves, slot 3 already lost upstream but still has canRead=false (bug 95.12)
        ops.markAllAsSlave('10.0.0.10', 7379)
        ops.slotState(3).upstreamHost = null
        ops.slotState(3).upstreamPort = 0
        ops.slotState(3).readonly = false
        ops.slotState(3).canRead = false

        ops.deferRunOnSlot = true
        def controller = new RoleController(ops)
        controller.setMasterFailoverState('waiting-for-sync')

        def cbErr = new AtomicReference<Exception>(new RuntimeException('not-called'))

        when: 'promoteToMaster starts with deferred slot execution'
        controller.promoteToMaster(false, { ex -> cbErr.set(ex) })

        then: 'node is fenced and in PREPARING phase while slot tasks are queued'
        controller.isTransitionInProgress()
        controller.isWriteFenced()
        controller.currentTransitionState() != null
        controller.currentTransitionState().phase() == RoleTransitionState.Phase.PREPARING
        controller.currentTransitionState().targetRole() == RoleTransitionState.TargetRole.MASTER
        controller.currentTransitionState().binlogTargets().size() == 4
        (0..3).every { ops.slotState(it).fenced }

        when: 'all deferred prepare and commit tasks run to completion'
        ops.runAllDeferred()

        then: 'promotion converges to STABLE, clears fence, resets failover state, and promotes slot 3'
        cbErr.get() == null
        !controller.isTransitionInProgress()
        !controller.isWriteFenced()
        controller.role() == RoleController.Role.MASTER
        controller.isMaster()
        !controller.isSlave()
        controller.masterHost() == null
        controller.masterPort() == 0
        controller.masterHostAndPort() == null
        controller.masterFailoverState() == RoleController.NO_FAILOVER
        controller.currentTransitionState().phase() == RoleTransitionState.Phase.STABLE
        controller.currentTransitionState().preparedSlots() == [0, 1, 2, 3].collect { (short) it } as Set
        controller.currentTransitionState().committedSlots() == [0, 1, 2, 3].collect { (short) it } as Set

        def persisted = new RoleTransitionState.Store(ops.persistDir()).load()
        persisted != null
        persisted.phase() == RoleTransitionState.Phase.STABLE
        persisted.epoch() == controller.currentTransitionState().epoch()

        (0..3).every { int i ->
            def st = ops.slotState(i)
            long targetReplId = persisted.binlogTargets()[(short) i].offset()
            !st.fenced && !st.readonly && st.canRead && st.binlogOn && st.replId == targetReplId && targetReplId != 0L
        }
        ops.slotState(3).prepareMasterCount == 1
        ops.slotState(3).commitMasterCount == 1
    }

    def 'test promote to master is idempotent when already master and resets failover state without bumping epoch'() {
        given:
        def ops = newOps('promote-idempotent')
        ops.markAllAsSlave('10.0.0.10', 7379)
        def controller = new RoleController(ops)

        def firstErr = new AtomicReference<Exception>()
        controller.promoteToMaster(false, { ex -> firstErr.set(ex) })
        assert firstErr.get() == null
        long epochAfterFirst = controller.currentTransitionState().epoch()

        controller.setMasterFailoverState('waiting-for-sync')
        def secondErr = new AtomicReference<Exception>(new RuntimeException('not-called'))
        int eventsBefore = ops.events.size()

        when: 'promoteToMaster is invoked again when all slots are already master'
        controller.promoteToMaster({ ex -> secondErr.set(ex) })

        then: 'succeeds immediately, resets masterFailoverState, and does not bump epoch'
        secondErr.get() == null
        controller.masterFailoverState() == RoleController.NO_FAILOVER
        controller.currentTransitionState().epoch() == epochAfterFirst
        ops.events.size() == eventsBefore
    }

    def 'test demote to slave validates arguments and rejects self replication'() {
        given:
        def ops = newOps('demote-validate')
        def controller = new RoleController(ops)
        def errRef = new AtomicReference<Exception>()

        when:
        controller.demoteToSlave(host, port, { ex -> errRef.set(ex) })

        then:
        errRef.get() instanceof IllegalArgumentException
        controller.isMaster()
        !controller.isWriteFenced()
        !controller.isTransitionInProgress()

        where:
        host        | port
        null        | 7379
        ''          | 7379
        '   '       | 7379
        '10.0.0.1'  | 0
        '10.0.0.1'  | -1
        '10.0.0.1'  | 65536
        '127.0.0.1' | 7379
        'localhost' | 7379
    }

    def 'test demote to slave across four slots and idempotent repeat'() {
        given:
        def ops = newOps('demote-4')
        (0..3).each { ops.slotState(it).hasDownstream = true }
        def controller = new RoleController(ops)
        controller.setMasterFailoverState('waiting-for-promotion')
        def errRef = new AtomicReference<Exception>(new RuntimeException('not-called'))

        when: 'demoteToSlave executes full 2-phase transition'
        controller.demoteToSlave('10.0.0.20', 7380, { ex -> errRef.set(ex) })

        then: 'converges to SLAVE with fence cleared and failover state reset'
        errRef.get() == null
        !controller.isTransitionInProgress()
        !controller.isWriteFenced()
        controller.role() == RoleController.Role.SLAVE
        controller.isSlave()
        !controller.isMaster()
        controller.masterHost() == '10.0.0.20'
        controller.masterPort() == 7380
        controller.masterHostAndPort() == new HostAndPort('10.0.0.20', 7380)
        controller.masterFailoverState() == RoleController.NO_FAILOVER
        controller.currentTransitionState().phase() == RoleTransitionState.Phase.STABLE
        controller.currentTransitionState().targetRole() == RoleTransitionState.TargetRole.SLAVE
        controller.currentTransitionState().upstreamHost() == '10.0.0.20'
        controller.currentTransitionState().upstreamPort() == 7380

        (0..3).every { int i ->
            def st = ops.slotState(i)
            !st.fenced && !st.hasDownstream && st.readonly && !st.canRead &&
                    st.upstreamHost == '10.0.0.20' && st.upstreamPort == 7380 &&
                    st.prepareSlaveCount == 1 && st.commitSlaveCount == 1
        }

        when: 'demoteToSlave is repeated with same host and port'
        long epochBeforeRepeat = controller.currentTransitionState().epoch()
        int eventsBeforeRepeat = ops.events.size()
        controller.setMasterFailoverState('waiting-for-sync')
        def repeatErr = new AtomicReference<Exception>(new RuntimeException('not-called'))
        controller.demoteToSlave('10.0.0.20', 7380, { ex -> repeatErr.set(ex) })

        then: 'idempotent fast path resets failover state without bumping epoch'
        repeatErr.get() == null
        controller.masterFailoverState() == RoleController.NO_FAILOVER
        controller.currentTransitionState().epoch() == epochBeforeRepeat
        ops.events.size() == eventsBeforeRepeat
    }

    def 'test prepare failure rolls back prepared slots persists ABORTED and clears write fence'() {
        given:
        def ops = newOps('prepare-fail')
        ops.markAllAsSlave('10.0.0.10', 7379)
        ops.failPrepareSlot = (short) 2
        def controller = new RoleController(ops)
        def errRef = new AtomicReference<Exception>()

        when: 'prepare fails on slot 2'
        controller.promoteToMaster(false, { ex -> errRef.set(ex) })

        then: 'slots 0, 1, 3 that prepared are rolled back, ABORTED is persisted, and fence is cleared'
        errRef.get() != null
        errRef.get().message.contains('prepare master failed on slot 2')
        !controller.isTransitionInProgress()
        !controller.isWriteFenced()
        controller.currentTransitionState().phase() == RoleTransitionState.Phase.ABORTED
        ops.slotState(0).rollbackCount == 1
        ops.slotState(1).rollbackCount == 1
        ops.slotState(2).rollbackCount == 0
        ops.slotState(3).rollbackCount == 1
        ops.slotState(0).lastRollbackTargetRole == RoleTransitionState.TargetRole.MASTER
        (0..3).every { !ops.slotState(it).fenced && ops.slotState(it).commitMasterCount == 0 }

        def persisted = new RoleTransitionState.Store(ops.persistDir()).load()
        persisted.phase() == RoleTransitionState.Phase.ABORTED
    }

    def 'test begin records the prior role and a prepare abort hands it to every rollbackSlotOnAbort'() {
        given: 'a node that converged to STABLE as a slave of 10.0.0.10:7379'
        def ops = newOps('abort-prior-role')
        def controller = new RoleController(ops)
        def cbErr = new AtomicReference<Exception>(new RuntimeException('not-called'))
        controller.demoteToSlave('10.0.0.10', 7379, { ex -> cbErr.set(ex) })
        assert cbErr.get() == null
        assert controller.role() == RoleController.Role.SLAVE
        ops.failPrepareSlot = (short) 2

        when: 'REPLICAOF NO ONE aborts in prepare on slot 2'
        cbErr.set(null)
        controller.promoteToMaster(false, { ex -> cbErr.set(ex) })

        then: 'the transition recorded SLAVE of 10.0.0.10:7379 as what it started from, and every rolled-back slot received it'
        cbErr.get() != null
        controller.currentTransitionState().phase() == RoleTransitionState.Phase.ABORTED
        def prior = new RoleTransitionState.PriorRole(RoleTransitionState.TargetRole.SLAVE, '10.0.0.10', 7379)
        controller.currentTransitionState().priorRole() == prior
        [0, 1, 3].every { ops.slotState(it).lastRollbackPriorRole == prior }
        ops.slotState(2).rollbackCount == 0
        and: 'the aborted transition is persisted with its prior role, and the node role is untouched'
        new RoleTransitionState.Store(ops.persistDir()).load().priorRole() == prior
        controller.role() == RoleController.Role.SLAVE
        controller.masterHostAndPort() == new HostAndPort('10.0.0.10', 7379)
        !controller.isWriteFenced()
    }

    def 'test rollback failure during prepare abort marks FAILED_FENCED and keeps write fence'() {
        given:
        def ops = newOps('rollback-fail')
        ops.markAllAsSlave('10.0.0.10', 7379)
        ops.failPrepareSlot = (short) 2
        ops.failRollbackSlot = (short) 1
        def controller = new RoleController(ops)
        def errRef = new AtomicReference<Exception>()

        when: 'prepare fails on slot 2 and rollback fails on slot 1'
        controller.promoteToMaster(false, { ex -> errRef.set(ex) })

        then: 'remains FAILED_FENCED with write fence active'
        errRef.get() != null
        controller.isWriteFenced()
        !controller.isTransitionInProgress()
        controller.currentTransitionState().phase() == RoleTransitionState.Phase.FAILED_FENCED
        controller.masterFailoverState() == RoleController.FAILOVER_FAILED_FENCED
        (0..3).every { ops.slotState(it).fenced }
    }

    def 'test commit failure marks FAILED_FENCED rejects opposite direction and allows same direction retry'() {
        given:
        def ops = newOps('commit-fail')
        ops.markAllAsSlave('10.0.0.10', 7379)
        ops.failCommitSlot = (short) 2
        def controller = new RoleController(ops)
        def errRef = new AtomicReference<Exception>()

        when: 'commit fails on slot 2 during promotion'
        controller.promoteToMaster(false, { ex -> errRef.set(ex) })

        then: 'FAILED_FENCED is persisted and write fence stays active'
        errRef.get() != null
        errRef.get().message.contains('commit master failed on slot 2')
        controller.isWriteFenced()
        !controller.isTransitionInProgress()
        controller.currentTransitionState().phase() == RoleTransitionState.Phase.FAILED_FENCED
        controller.currentTransitionState().committedSlots() == [0, 1, 3].collect { (short) it } as Set
        controller.masterFailoverState() == RoleController.FAILOVER_FAILED_FENCED
        new RoleTransitionState.Store(ops.persistDir()).load().phase() == RoleTransitionState.Phase.FAILED_FENCED

        when: 'opposite direction demoteToSlave without force is attempted while FAILED_FENCED'
        def oppositeErr = new AtomicReference<Exception>()
        controller.demoteToSlave('10.0.0.30', 7379, { ex -> oppositeErr.set(ex) })

        then: 'rejected and remains fenced'
        oppositeErr.get() instanceof IllegalStateException
        controller.isWriteFenced()
        controller.currentTransitionState().phase() == RoleTransitionState.Phase.FAILED_FENCED

        when: 'same direction promoteToMaster is retried after clearing fault'
        ops.failCommitSlot = null
        def retryErr = new AtomicReference<Exception>(new RuntimeException('not-called'))
        controller.promoteToMaster(false, { ex -> retryErr.set(ex) })

        then: 'only uncommitted slot 2 commits, converges to STABLE, clears fence, and resets failover state'
        retryErr.get() == null
        !controller.isWriteFenced()
        controller.isMaster()
        controller.masterFailoverState() == RoleController.NO_FAILOVER
        controller.currentTransitionState().phase() == RoleTransitionState.Phase.STABLE
        ops.slotState(0).commitMasterCount == 1
        ops.slotState(1).commitMasterCount == 1
        ops.slotState(2).commitMasterCount == 1
        ops.slotState(3).commitMasterCount == 1
        (0..3).every { !ops.slotState(it).fenced && !ops.slotState(it).readonly && ops.slotState(it).canRead }
    }

    def 'test slave commit failure marks FAILED_FENCED rejects mismatched targets and allows same target retry'() {
        given:
        def ops = newOps('slave-commit-fail')
        ops.failCommitSlot = (short) 1
        def controller = new RoleController(ops)
        def errRef = new AtomicReference<Exception>()

        when: 'commit fails on slot 1 during demotion'
        controller.demoteToSlave('10.0.0.20', 7380, { ex -> errRef.set(ex) })

        then: 'FAILED_FENCED is persisted and write fence stays active'
        errRef.get() != null
        controller.isWriteFenced()
        controller.currentTransitionState().phase() == RoleTransitionState.Phase.FAILED_FENCED

        when: 'promoteToMaster without force or demoteToSlave to different host/port without force is attempted'
        def oppPromoteErr = new AtomicReference<Exception>()
        def diffHostErr = new AtomicReference<Exception>()
        def diffPortErr = new AtomicReference<Exception>()
        controller.promoteToMaster(false, { ex -> oppPromoteErr.set(ex) })
        controller.demoteToSlave('10.0.0.21', 7380, { ex -> diffHostErr.set(ex) })
        controller.demoteToSlave('10.0.0.20', 7381, { ex -> diffPortErr.set(ex) })

        then: 'all mismatched directions are rejected while staying fenced'
        oppPromoteErr.get() instanceof IllegalStateException
        diffHostErr.get() instanceof IllegalStateException
        diffPortErr.get() instanceof IllegalStateException
        controller.isWriteFenced()

        when: 'same direction demoteToSlave is retried after clearing fault'
        ops.failCommitSlot = null
        def retryErr = new AtomicReference<Exception>(new RuntimeException('not-called'))
        controller.demoteToSlave('10.0.0.20', 7380, { ex -> retryErr.set(ex) })

        then: 'only remaining uncommitted slot 1 commits and converges to SLAVE'
        retryErr.get() == null
        !controller.isWriteFenced()
        controller.isSlave()
        controller.masterHost() == '10.0.0.20'
        controller.masterPort() == 7380
        controller.masterFailoverState() == RoleController.NO_FAILOVER
        (0..3).every { ops.slotState(it).commitSlaveCount == 1 }
    }

    def 'test force allows overriding FAILED_FENCED with opposite direction'() {
        given:
        def ops = newOps('force-override')
        ops.markAllAsSlave('10.0.0.10', 7379)
        ops.failCommitSlot = (short) 1
        def controller = new RoleController(ops)
        controller.promoteToMaster(false, { ex -> })
        assert controller.currentTransitionState().phase() == RoleTransitionState.Phase.FAILED_FENCED
        assert controller.isWriteFenced()

        when: 'forced demoteToSlave overrides FAILED_FENCED MASTER transition'
        ops.failCommitSlot = null
        def errRef = new AtomicReference<Exception>(new RuntimeException('not-called'))
        controller.demoteToSlave('10.0.0.50', 7390, true, { ex -> errRef.set(ex) })

        then: 'succeeds and converges to SLAVE'
        errRef.get() == null
        !controller.isWriteFenced()
        controller.isSlave()
        controller.masterHost() == '10.0.0.50'
        controller.masterPort() == 7390
        controller.masterFailoverState() == RoleController.NO_FAILOVER
        controller.currentTransitionState().phase() == RoleTransitionState.Phase.STABLE
    }

    def 'test resume pending role transition aborts persisted PREPARING state'() {
        given:
        def ops = newOps('resume-preparing')
        def store = new RoleTransitionState.Store(ops.persistDir())
        def targets = new LinkedHashMap<Short, RoleTransitionState.BinlogTarget>()
        targets.put((short) 0, new RoleTransitionState.BinlogTarget(0, 5001L))
        targets.put((short) 1, new RoleTransitionState.BinlogTarget(0, 5002L))
        targets.put((short) 2, new RoleTransitionState.BinlogTarget(0, 5003L))
        targets.put((short) 3, new RoleTransitionState.BinlogTarget(0, 5004L))
        def persisted = RoleTransitionState.begin(5L, RoleTransitionState.TargetRole.MASTER, '', 0, targets)
                .withPreparedSlot((short) 0)
                .withPreparedSlot((short) 1)
        store.save(persisted)

        def controller = new RoleController(ops)
        def errRef = new AtomicReference<Exception>(new RuntimeException('not-called'))

        when: 'resumePendingRoleTransition runs at startup'
        controller.resumePendingRoleTransition({ ex -> errRef.set(ex) })

        then: 'prepared slots 0 and 1 are rolled back, ABORTED is persisted, and fence is cleared'
        errRef.get() == null
        !controller.isWriteFenced()
        controller.masterFailoverState() == RoleController.NO_FAILOVER
        controller.currentTransitionState().phase() == RoleTransitionState.Phase.ABORTED
        ops.slotState(0).rollbackCount == 1
        ops.slotState(1).rollbackCount == 1
        ops.slotState(2).rollbackCount == 0
        ops.slotState(3).rollbackCount == 0
        store.load().phase() == RoleTransitionState.Phase.ABORTED

        when: 'resumePendingRoleTransition aborts persisted PREPARING with priorRole=MASTER'
        def opsMasterPrior = newOps('resume-preparing-master-prior')
        def storeMasterPrior = new RoleTransitionState.Store(opsMasterPrior.persistDir())
        storeMasterPrior.save(RoleTransitionState.begin(6L, RoleTransitionState.TargetRole.SLAVE, '10.0.0.9', 7379, [:],
                new RoleTransitionState.PriorRole(RoleTransitionState.TargetRole.MASTER, '', 0))
                .withPreparedSlot((short) 0))
        def cMasterPrior = new RoleController(opsMasterPrior)
        def errMasterPrior = new AtomicReference<Exception>(new RuntimeException('not-called'))
        cMasterPrior.resumePendingRoleTransition({ ex -> errMasterPrior.set(ex) })

        then: 'only prepared slot 0 is rolled back and node remains MASTER'
        errMasterPrior.get() == null
        !cMasterPrior.isWriteFenced()
        cMasterPrior.isMaster()
        cMasterPrior.currentTransitionState().phase() == RoleTransitionState.Phase.ABORTED
        opsMasterPrior.slotState(0).rollbackCount == 1
        opsMasterPrior.slotState(1).rollbackCount == 0
        opsMasterPrior.slotState(2).rollbackCount == 0
        opsMasterPrior.slotState(3).rollbackCount == 0
    }

    def 'test resume pending role transition completes COMMITTING master for remaining slots only'() {
        given:
        def ops = newOps('resume-committing-master')
        def store = new RoleTransitionState.Store(ops.persistDir())
        def targets = new LinkedHashMap<Short, RoleTransitionState.BinlogTarget>()
        targets.put((short) 0, new RoleTransitionState.BinlogTarget(0, 9001L))
        targets.put((short) 1, new RoleTransitionState.BinlogTarget(0, 9002L))
        targets.put((short) 2, new RoleTransitionState.BinlogTarget(0, 9003L))
        targets.put((short) 3, new RoleTransitionState.BinlogTarget(0, 9004L))
        def persisted = RoleTransitionState.begin(12L, RoleTransitionState.TargetRole.MASTER, '', 0, targets)
                .withPreparedSlot((short) 0).withPreparedSlot((short) 1)
                .withPreparedSlot((short) 2).withPreparedSlot((short) 3)
                .withPhase(RoleTransitionState.Phase.COMMITTING)
                .withCommittedSlot((short) 0)
        store.save(persisted)

        def controller = new RoleController(ops)
        controller.setMasterFailoverState('promotion-in-progress')
        def errRef = new AtomicReference<Exception>(new RuntimeException('not-called'))

        when: 'resumePendingRoleTransition finishes remaining uncommitted slots'
        controller.resumePendingRoleTransition({ ex -> errRef.set(ex) })

        then: 'slot 0 is NOT re-committed, slots 1..3 commit with persisted replIds, reaches STABLE'
        errRef.get() == null
        !controller.isWriteFenced()
        controller.isMaster()
        controller.masterFailoverState() == RoleController.NO_FAILOVER
        controller.currentTransitionState().phase() == RoleTransitionState.Phase.STABLE
        controller.currentTransitionState().epoch() == 12L
        ops.slotState(0).commitMasterCount == 0
        ops.slotState(1).commitMasterCount == 1
        ops.slotState(1).replId == 9002L
        ops.slotState(2).commitMasterCount == 1
        ops.slotState(2).replId == 9003L
        ops.slotState(3).commitMasterCount == 1
        ops.slotState(3).replId == 9004L
        store.load().phase() == RoleTransitionState.Phase.STABLE
    }

    def 'test resume pending role transition completes PREPARED slave transition'() {
        given:
        def ops = newOps('resume-prepared-slave')
        def store = new RoleTransitionState.Store(ops.persistDir())
        def persisted = RoleTransitionState.begin(15L, RoleTransitionState.TargetRole.SLAVE, '10.0.0.88', 7388, [:])
                .withPreparedSlot((short) 0).withPreparedSlot((short) 1)
                .withPreparedSlot((short) 2).withPreparedSlot((short) 3)
                .withPhase(RoleTransitionState.Phase.PREPARED)
        store.save(persisted)

        def controller = new RoleController(ops)
        def errRef = new AtomicReference<Exception>(new RuntimeException('not-called'))

        when:
        controller.resumePendingRoleTransition({ ex -> errRef.set(ex) })

        then: 'commits all 4 slots as slave of persisted upstream and converges to STABLE'
        errRef.get() == null
        !controller.isWriteFenced()
        controller.isSlave()
        controller.masterHost() == '10.0.0.88'
        controller.masterPort() == 7388
        controller.masterFailoverState() == RoleController.NO_FAILOVER
        controller.currentTransitionState().phase() == RoleTransitionState.Phase.STABLE
        (0..3).every { int i ->
            ops.slotState(i).commitSlaveCount == 1 &&
                    ops.slotState(i).upstreamHost == '10.0.0.88' &&
                    ops.slotState(i).upstreamPort == 7388
        }
    }

    def 'test resume pending role transition handles FAILED_FENCED STABLE ABORTED null and corrupt file'() {
        given:
        def opsFenced = newOps('resume-fenced')
        def storeFenced = new RoleTransitionState.Store(opsFenced.persistDir())
        storeFenced.save(RoleTransitionState.begin(20L, RoleTransitionState.TargetRole.MASTER, '', 0, [:])
                .withError(RoleTransitionState.Phase.FAILED_FENCED, 'slot 2 boom'))
        def cFenced = new RoleController(opsFenced)
        def errFenced = new AtomicReference<Exception>()

        when: 'resuming FAILED_FENCED'
        cFenced.resumePendingRoleTransition({ ex -> errFenced.set(ex) })

        then: 'remains fenced and surfaces error'
        errFenced.get() instanceof IllegalStateException
        cFenced.isWriteFenced()
        cFenced.masterFailoverState() == RoleController.FAILOVER_FAILED_FENCED

        when: 'resuming null (no file), STABLE, and ABORTED'
        def opsNull = newOps('resume-null')
        def cNull = new RoleController(opsNull)
        def errNull = new AtomicReference<Exception>(new RuntimeException('not-called'))
        cNull.resumePendingRoleTransition({ ex -> errNull.set(ex) })

        def opsStable = newOps('resume-stable')
        new RoleTransitionState.Store(opsStable.persistDir()).save(
                RoleTransitionState.begin(21L, RoleTransitionState.TargetRole.SLAVE, '10.0.0.9', 7379, [:])
                        .withPhase(RoleTransitionState.Phase.STABLE))
        def cStable = new RoleController(opsStable)
        def errStable = new AtomicReference<Exception>(new RuntimeException('not-called'))
        cStable.resumePendingRoleTransition({ ex -> errStable.set(ex) })

        def opsAborted = newOps('resume-aborted')
        new RoleTransitionState.Store(opsAborted.persistDir()).save(
                RoleTransitionState.begin(22L, RoleTransitionState.TargetRole.MASTER, '', 0, [:])
                        .withPhase(RoleTransitionState.Phase.ABORTED))
        def cAborted = new RoleController(opsAborted)
        def errAborted = new AtomicReference<Exception>(new RuntimeException('not-called'))
        cAborted.resumePendingRoleTransition({ ex -> errAborted.set(ex) })

        def opsAbortedMasterPrior = newOps('resume-aborted-master-prior')
        new RoleTransitionState.Store(opsAbortedMasterPrior.persistDir()).save(
                RoleTransitionState.begin(23L, RoleTransitionState.TargetRole.SLAVE, '10.0.0.9', 7379, [:],
                        new RoleTransitionState.PriorRole(RoleTransitionState.TargetRole.MASTER, '', 0))
                        .withPhase(RoleTransitionState.Phase.ABORTED))
        def cAbortedMasterPrior = new RoleController(opsAbortedMasterPrior)
        def errAbortedMasterPrior = new AtomicReference<Exception>(new RuntimeException('not-called'))
        cAbortedMasterPrior.resumePendingRoleTransition({ ex -> errAbortedMasterPrior.set(ex) })

        then: 'all four succeed cleanly and clear fence'
        errNull.get() == null && !cNull.isWriteFenced() && cNull.masterFailoverState() == RoleController.NO_FAILOVER
        errStable.get() == null && !cStable.isWriteFenced() && cStable.isSlave() && cStable.masterHost() == '10.0.0.9'
        errAborted.get() == null && !cAborted.isWriteFenced() && cAborted.isMaster()
        errAbortedMasterPrior.get() == null && !cAbortedMasterPrior.isWriteFenced() && cAbortedMasterPrior.isMaster()

        when: 'resuming corrupt JSON file'
        def opsCorrupt = newOps('resume-corrupt')
        Files.writeString(opsCorrupt.persistDir().toPath().resolve(RoleTransitionState.Store.FILE_NAME), '{not-valid-json')
        def cCorrupt = new RoleController(opsCorrupt)
        def errCorrupt = new AtomicReference<Exception>()
        cCorrupt.resumePendingRoleTransition({ ex -> errCorrupt.set(ex) })

        then: 'fails closed with write fence active'
        errCorrupt.get() instanceof IOException
        cCorrupt.isWriteFenced()
    }

    def 'test concurrent role transition is rejected with IllegalStateException'() {
        given:
        def ops = newOps('concurrent')
        ops.markAllAsSlave('10.0.0.10', 7379)
        ops.deferRunOnSlot = true
        def controller = new RoleController(ops)

        def firstErr = new AtomicReference<Exception>(new RuntimeException('not-called'))
        def secondErr = new AtomicReference<Exception>()
        def thirdErr = new AtomicReference<Exception>()

        when: 'first transition is in progress and concurrent calls arrive'
        controller.promoteToMaster(false, { ex -> firstErr.set(ex) })
        def concurrentPromoteErr = new AtomicReference<Exception>()
        controller.promoteToMaster(false, { ex -> concurrentPromoteErr.set(ex) })
        controller.demoteToSlave('10.0.0.20', 7379, { ex -> secondErr.set(ex) })
        controller.resumePendingRoleTransition({ ex -> thirdErr.set(ex) })

        then: 'concurrent transitions fail fast and configure throws while first remains in progress'
        controller.isTransitionInProgress()
        concurrentPromoteErr.get() instanceof IllegalStateException
        secondErr.get() instanceof IllegalStateException
        secondErr.get().message.contains('already in progress')
        thirdErr.get() instanceof IllegalStateException

        when: 'configure is called while transition is in progress'
        controller.configure(ops)

        then:
        thrown(IllegalStateException)

        when: 'first transition finishes'
        ops.runAllDeferred()

        then: 'first succeeds cleanly'
        firstErr.get() == null
        !controller.isTransitionInProgress()
        controller.isMaster()
    }

    def 'test dual role migration attachUpstream and detachUpstream affect single slot only'() {
        given:
        def ops = newOps('dual-role')
        (0..3).each { ops.slotState(it).hasDownstream = true }
        def controller = new RoleController(ops)
        def attachErr = new AtomicReference<Exception>(new RuntimeException('not-called'))

        when: 'attachUpstream is called on slot 2'
        controller.attachUpstream((short) 2, '10.0.0.77', 7379, { ex -> attachErr.set(ex) })

        then: 'only slot 2 gets upstream, node role stays MASTER, downstream preserved'
        attachErr.get() == null
        controller.isMaster()
        controller.masterHost() == null
        ops.slotState(2).upstreamHost == '10.0.0.77'
        ops.slotState(2).upstreamPort == 7379
        ops.slotState(2).hasDownstream
        ops.slotState(0).upstreamHost == null
        ops.slotState(1).upstreamHost == null
        ops.slotState(3).upstreamHost == null

        when: 'detachUpstream is called on slot 2'
        def detachErr = new AtomicReference<Exception>(new RuntimeException('not-called'))
        controller.detachUpstream((short) 2, { ex -> detachErr.set(ex) })

        then: 'slot 2 upstream is detached, node stays MASTER, downstream preserved'
        detachErr.get() == null
        controller.isMaster()
        ops.slotState(2).upstreamHost == null
        !ops.slotState(2).readonly
        ops.slotState(2).canRead
        ops.slotState(2).hasDownstream

        when: 'invalid args or self-address are passed to attachUpstream'
        def badHostErr = new AtomicReference<Exception>()
        def badPortErr = new AtomicReference<Exception>()
        def selfErr = new AtomicReference<Exception>()
        controller.attachUpstream((short) 1, '', 7379, { ex -> badHostErr.set(ex) })
        controller.attachUpstream((short) 1, '10.0.0.77', 0, { ex -> badPortErr.set(ex) })
        controller.attachUpstream((short) 1, '127.0.0.1', 7379, { ex -> selfErr.set(ex) })

        then:
        badHostErr.get() instanceof IllegalArgumentException
        badPortErr.get() instanceof IllegalArgumentException
        selfErr.get() instanceof IllegalArgumentException

        when: 'node is write-fenced'
        ops.deferRunOnSlot = true
        ops.markAllAsSlave('10.0.0.10', 7379)
        controller.promoteToMaster(false, { ex -> })
        assert controller.isWriteFenced()

        def fencedAttachErr = new AtomicReference<Exception>()
        def fencedDetachErr = new AtomicReference<Exception>()
        controller.attachUpstream((short) 2, '10.0.0.77', 7379, { ex -> fencedAttachErr.set(ex) })
        controller.detachUpstream((short) 2, { ex -> fencedDetachErr.set(ex) })

        then: 'both attachUpstream and detachUpstream are rejected while fenced'
        fencedAttachErr.get() instanceof IllegalStateException
        fencedDetachErr.get() instanceof IllegalStateException

        cleanup:
        ops.runAllDeferred()
    }

    def 'test attach and detach propagate slot execution exceptions'() {
        given:
        def ops = newOps('dual-role-fail')
        ops.failAttachSlot = (short) 1
        ops.failDetachSlot = (short) 2
        def controller = new RoleController(ops)
        def attachErr = new AtomicReference<Exception>()
        def detachErr = new AtomicReference<Exception>()

        when:
        controller.attachUpstream((short) 1, '10.0.0.77', 7379, { ex -> attachErr.set(ex) })
        controller.detachUpstream((short) 2, { ex -> detachErr.set(ex) })

        then:
        attachErr.get() != null && attachErr.get().message.contains('attach upstream failed')
        detachErr.get() != null && detachErr.get().message.contains('detach upstream failed')
    }

    def 'test singleton lifecycle configure cleanUp and empty slots'() {
        given:
        RoleController.resetForTest()
        def ops = newOps('singleton', 0)

        when: 'singleton is used before configure'
        def unconfiguredPromoteErr = new AtomicReference<Exception>()
        def unconfiguredDemoteErr = new AtomicReference<Exception>()
        def unconfiguredResumeErr = new AtomicReference<Exception>()
        def unconfiguredAttachErr = new AtomicReference<Exception>()
        def unconfiguredDetachErr = new AtomicReference<Exception>()
        RoleController.getInstance().promoteToMaster(false, { ex -> unconfiguredPromoteErr.set(ex) })
        RoleController.getInstance().demoteToSlave('10.0.0.99', 7379, { ex -> unconfiguredDemoteErr.set(ex) })
        RoleController.getInstance().resumePendingRoleTransition({ ex -> unconfiguredResumeErr.set(ex) })
        RoleController.getInstance().attachUpstream((short) 0, '10.0.0.99', 7379, { ex -> unconfiguredAttachErr.set(ex) })
        RoleController.getInstance().detachUpstream((short) 0, { ex -> unconfiguredDetachErr.set(ex) })

        then:
        unconfiguredPromoteErr.get() instanceof IllegalStateException
        unconfiguredDemoteErr.get() instanceof IllegalStateException
        unconfiguredResumeErr.get() instanceof IllegalStateException
        unconfiguredAttachErr.get() instanceof IllegalStateException
        unconfiguredDetachErr.get() instanceof IllegalStateException

        when: 'setInstanceForTest swaps the singleton and null resets it'
        def custom = new RoleController(ops)
        RoleController.setInstanceForTest(custom)
        assert RoleController.getInstance().is(custom)
        RoleController.setInstanceForTest(null)

        then:
        !RoleController.getInstance().is(custom)

        when: 'singleton is configured with 0 slots and promoted/demoted'
        RoleController.getInstance().configure(ops)
        def demoteErr = new AtomicReference<Exception>(new RuntimeException('not-called'))
        RoleController.getInstance().demoteToSlave('10.0.0.99', 7379, { ex -> demoteErr.set(ex) })

        then:
        demoteErr.get() == null
        RoleController.getInstance().isSlave()
        RoleController.getInstance().masterHostAndPort() == new HostAndPort('10.0.0.99', 7379)

        when: 'cleanUp is invoked'
        RoleController.getInstance().cleanUp()

        then:
        !RoleController.getInstance().isWriteFenced()
        !RoleController.getInstance().isTransitionInProgress()
        RoleController.getInstance().masterFailoverState() == RoleController.NO_FAILOVER

        cleanup:
        RoleController.resetForTest()
    }

    def 'test store save failures during prepare and commit fail safely'() {
        given:
        def ops = newOps('store-fail')
        ops.markAllAsSlave('10.0.0.10', 7379)
        def controller = new RoleController(ops)
        controller.getTransitionStoreForTest().setFailSavePhaseForTest(RoleTransitionState.Phase.PREPARING)
        def err1 = new AtomicReference<Exception>()

        when: 'initial PREPARING save fails'
        controller.promoteToMaster(false, { ex -> err1.set(ex) })

        then: 'fails cleanly without leaving write fence or inProgress stuck'
        err1.get() instanceof IOException
        !controller.isWriteFenced()
        !controller.isTransitionInProgress()

        when: 'PREPARED save fails before commit starts'
        controller.getTransitionStoreForTest().setFailSavePhaseForTest(RoleTransitionState.Phase.PREPARED)
        def errPrepared = new AtomicReference<Exception>()
        controller.promoteToMaster(false, { ex -> errPrepared.set(ex) })

        then: 'aborts cleanly before commit and clears fence'
        errPrepared.get() instanceof IOException
        !controller.isWriteFenced()
        controller.currentTransitionState().phase() == RoleTransitionState.Phase.ABORTED

        when: 'STABLE save fails after commit completes'
        controller.getTransitionStoreForTest().setFailSavePhaseForTest(RoleTransitionState.Phase.STABLE)
        def err2 = new AtomicReference<Exception>()
        controller.promoteToMaster(false, { ex -> err2.set(ex) })

        then: 'transitions to FAILED_FENCED and stays fenced'
        err2.get() instanceof IOException
        controller.isWriteFenced()
        controller.currentTransitionState().phase() == RoleTransitionState.Phase.FAILED_FENCED

        when: 'store load fails during promoteToMaster and demoteToSlave'
        def opsLoad = newOps('store-load-fail')
        def cLoadPromote = new RoleController(opsLoad)
        cLoadPromote.getTransitionStoreForTest().setFailLoadForTest(true)
        def errLoadPromote = new AtomicReference<Exception>()
        cLoadPromote.promoteToMaster(false, { ex -> errLoadPromote.set(ex) })

        def cLoadDemote = new RoleController(opsLoad)
        cLoadDemote.getTransitionStoreForTest().setFailLoadForTest(true)
        def errLoadDemote = new AtomicReference<Exception>()
        cLoadDemote.demoteToSlave('10.0.0.20', 7379, { ex -> errLoadDemote.set(ex) })

        then: 'both fail closed with write fence active'
        errLoadPromote.get() instanceof IOException
        cLoadPromote.isWriteFenced()
        errLoadDemote.get() instanceof IOException
        cLoadDemote.isWriteFenced()

        when: 'startup resume fails to save COMMITTING or fails rollback on PREPARING'
        def opsResCommit = newOps('resume-commit-save-fail')
        new RoleTransitionState.Store(opsResCommit.persistDir()).save(
                RoleTransitionState.begin(30L, RoleTransitionState.TargetRole.SLAVE, '10.0.0.20', 7379, [:])
                        .withPhase(RoleTransitionState.Phase.PREPARED))
        def cResCommit = new RoleController(opsResCommit)
        cResCommit.getTransitionStoreForTest().setFailSavePhaseForTest(RoleTransitionState.Phase.COMMITTING)
        def errResCommit = new AtomicReference<Exception>()
        cResCommit.resumePendingRoleTransition({ ex -> errResCommit.set(ex) })

        def opsResRb = newOps('resume-rb-fail')
        opsResRb.failRollbackSlot = (short) 0
        new RoleTransitionState.Store(opsResRb.persistDir()).save(
                RoleTransitionState.begin(31L, RoleTransitionState.TargetRole.MASTER, '', 0, [:])
                        .withPreparedSlot((short) 0))
        def cResRb = new RoleController(opsResRb)
        def errResRb = new AtomicReference<Exception>()
        cResRb.resumePendingRoleTransition({ ex -> errResRb.set(ex) })

        then: 'both transition to FAILED_FENCED and keep fence'
        errResCommit.get() instanceof IOException
        cResCommit.isWriteFenced()
        cResCommit.currentTransitionState().phase() == RoleTransitionState.Phase.FAILED_FENCED
        errResRb.get() != null
        cResRb.isWriteFenced()
        cResRb.currentTransitionState().phase() == RoleTransitionState.Phase.FAILED_FENCED
    }

    def 'test dispatch failure and zero replId guard'() {
        given:
        def ops = newOps('dispatch-fail')
        ops.markAllAsSlave('10.0.0.10', 7379)
        ops.returnZeroReplId = true
        def controller = new RoleController(ops)
        def zeroErr = new AtomicReference<Exception>()

        when: 'generateNewReplId returns 0'
        controller.promoteToMaster(false, { ex -> zeroErr.set(ex) })

        then: 'rejected before mutating slots'
        zeroErr.get() instanceof IllegalStateException
        !controller.isWriteFenced()

        when: 'runOnSlot throws synchronously on slot 1 during prepare'
        ops.returnZeroReplId = false
        ops.failDispatchSlot = (short) 1
        def dispatchErr = new AtomicReference<Exception>()
        controller.promoteToMaster(false, { ex -> dispatchErr.set(ex) })

        then: 'aborts cleanly and reports error'
        dispatchErr.get() instanceof IllegalStateException
        !controller.isTransitionInProgress()

        when: 'runOnSlot throws synchronously on attachUpstream'
        def dispatchAttachErr = new AtomicReference<Exception>()
        controller.attachUpstream((short) 1, '10.0.0.77', 7379, { ex -> dispatchAttachErr.set(ex) })

        then:
        dispatchAttachErr.get() instanceof IllegalStateException
    }

    def 'test prepare abort after overriding FAILED_FENCED preserves write fence and FAILED_FENCED phase'() {
        given:
        def ops = newOps('fenced-override-prepare-abort')
        ops.markAllAsSlave('10.0.0.10', 7379)
        ops.failCommitSlot = (short) 2
        def controller = new RoleController(ops)
        controller.promoteToMaster(false, { ex -> })
        assert controller.currentTransitionState().phase() == RoleTransitionState.Phase.FAILED_FENCED
        assert controller.isWriteFenced()

        when: 'forced demoteToSlave overrides FAILED_FENCED but fails in PREPARING on slot 2'
        ops.failCommitSlot = null
        ops.failPrepareSlot = (short) 2
        def overrideErr = new AtomicReference<Exception>()
        controller.demoteToSlave('10.0.0.50', 7390, true, { ex -> overrideErr.set(ex) })

        then: 'write fence stays active, phase stays FAILED_FENCED (never ABORTED), and preparedSlots is cleared'
        overrideErr.get() != null
        overrideErr.get().message.contains('prepare slave failed on slot 2')
        controller.isWriteFenced()
        !controller.isTransitionInProgress()
        controller.currentTransitionState().phase() == RoleTransitionState.Phase.FAILED_FENCED
        controller.currentTransitionState().preparedSlots().isEmpty()
        controller.masterFailoverState() == RoleController.FAILOVER_FAILED_FENCED
        (0..3).every { ops.slotState(it).fenced }
        new RoleTransitionState.Store(ops.persistDir()).load().phase() == RoleTransitionState.Phase.FAILED_FENCED
    }

    def 'test rollback failure after all slots prepared clears preparedSlots so retry re-runs prepare'() {
        given:
        def ops = newOps('rollback-clears-prepared')
        ops.markAllAsSlave('10.0.0.10', 7379)
        def controller = new RoleController(ops)
        controller.getTransitionStoreForTest().setFailSavePhaseForTest(RoleTransitionState.Phase.PREPARED)
        ops.failRollbackSlot = (short) 1
        def failErr = new AtomicReference<Exception>()

        when: 'all 4 slots prepare, save(PREPARED) fails, and rollback fails on slot 1'
        controller.promoteToMaster(false, { ex -> failErr.set(ex) })

        then: 'FAILED_FENCED persists with empty preparedSlots so rolled-back slots are not skipped on retry'
        failErr.get() instanceof IOException
        controller.isWriteFenced()
        controller.currentTransitionState().phase() == RoleTransitionState.Phase.FAILED_FENCED
        controller.currentTransitionState().preparedSlots().isEmpty()
        new RoleTransitionState.Store(ops.persistDir()).load().preparedSlots().isEmpty()
        (0..3).every { ops.slotState(it).prepareMasterCount == 1 && ops.slotState(it).commitMasterCount == 0 }

        when: 'same-direction promoteToMaster retries after clearing fault'
        ops.failRollbackSlot = null
        def retryErr = new AtomicReference<Exception>(new RuntimeException('not-called'))
        controller.promoteToMaster(false, { ex -> retryErr.set(ex) })

        then: 're-runs full 2-phase prepare and commit on all 4 slots'
        retryErr.get() == null
        !controller.isWriteFenced()
        controller.isMaster()
        controller.currentTransitionState().phase() == RoleTransitionState.Phase.STABLE
        (0..3).every { ops.slotState(it).prepareMasterCount == 2 && ops.slotState(it).commitMasterCount == 1 }
    }

    def 'test save COMMITTING failure after PREPARED keeps FAILED_FENCED with preparedSlots intact'() {
        given:
        def ops = newOps('save-committing-fail')
        ops.markAllAsSlave('10.0.0.10', 7379)
        def controller = new RoleController(ops)
        controller.getTransitionStoreForTest().setFailSavePhaseForTest(RoleTransitionState.Phase.COMMITTING)
        def failErr = new AtomicReference<Exception>()

        when: 'save(PREPARED) succeeds and save(COMMITTING) fails'
        controller.promoteToMaster(false, { ex -> failErr.set(ex) })

        then: 'transitions to FAILED_FENCED without rolling back and preserves preparedSlots'
        failErr.get() instanceof IOException
        controller.isWriteFenced()
        controller.currentTransitionState().phase() == RoleTransitionState.Phase.FAILED_FENCED
        controller.currentTransitionState().preparedSlots() == [0, 1, 2, 3].collect { (short) it } as Set
        (0..3).every { ops.slotState(it).rollbackCount == 0 && ops.slotState(it).commitMasterCount == 0 }

        when: 'same-direction promoteToMaster retries'
        def retryErr = new AtomicReference<Exception>(new RuntimeException('not-called'))
        controller.promoteToMaster(false, { ex -> retryErr.set(ex) })

        then: 'resumes directly into commit without re-preparing'
        retryErr.get() == null
        !controller.isWriteFenced()
        controller.currentTransitionState().phase() == RoleTransitionState.Phase.STABLE
        (0..3).every { ops.slotState(it).prepareMasterCount == 1 && ops.slotState(it).commitMasterCount == 1 }
    }

    def 'test save withPreparedSlot IO failure still rolls back in-memory prepared slot'() {
        given:
        def ops = newOps('save-prepared-slot-fail')
        ops.markAllAsSlave('10.0.0.10', 7379)
        def controller = new RoleController(ops)
        ops.afterPrepareHook = { Short slot ->
            if (slot == (short) 0) {
                controller.getTransitionStoreForTest().setFailSavePhaseForTest(RoleTransitionState.Phase.PREPARING)
            }
        }
        def errRef = new AtomicReference<Exception>()

        when: 'slot 0 prepares in memory and save(withPreparedSlot(0)) fails'
        controller.promoteToMaster(false, { ex -> errRef.set(ex) })

        then: 'slot 0 is still rolled back even though it was never persisted in preparedSlots'
        errRef.get() instanceof IOException
        !controller.isWriteFenced()
        controller.currentTransitionState().phase() == RoleTransitionState.Phase.ABORTED
        ops.slotState(0).prepareMasterCount == 1
        ops.slotState(0).rollbackCount == 1
        (0..3).every { ops.slotState(it).commitMasterCount == 0 }
    }

    def 'test direct promoteToMaster on persisted PREPARED or COMMITTING preserves binlogTargets'() {
        given:
        def ops = newOps('direct-resume-committing')
        def store = new RoleTransitionState.Store(ops.persistDir())
        def targets = new LinkedHashMap<Short, RoleTransitionState.BinlogTarget>()
        targets.put((short) 0, new RoleTransitionState.BinlogTarget(0, 7701L))
        targets.put((short) 1, new RoleTransitionState.BinlogTarget(0, 7702L))
        targets.put((short) 2, new RoleTransitionState.BinlogTarget(0, 7703L))
        targets.put((short) 3, new RoleTransitionState.BinlogTarget(0, 7704L))
        store.save(RoleTransitionState.begin(40L, RoleTransitionState.TargetRole.MASTER, '', 0, targets)
                .withPreparedSlot((short) 0).withPreparedSlot((short) 1)
                .withPreparedSlot((short) 2).withPreparedSlot((short) 3)
                .withPhase(RoleTransitionState.Phase.COMMITTING)
                .withCommittedSlot((short) 0))

        def controller = new RoleController(ops)
        def errRef = new AtomicReference<Exception>(new RuntimeException('not-called'))

        when: 'promoteToMaster is invoked directly without calling resumePendingRoleTransition first'
        controller.promoteToMaster(false, { ex -> errRef.set(ex) })

        then: 'resumes remaining slots 1..3 with exact persisted replIds without re-preparing'
        errRef.get() == null
        !controller.isWriteFenced()
        controller.isMaster()
        controller.currentTransitionState().epoch() == 40L
        controller.currentTransitionState().phase() == RoleTransitionState.Phase.STABLE
        (0..3).every { ops.slotState(it).prepareMasterCount == 0 }
        ops.slotState(0).commitMasterCount == 0
        ops.slotState(1).commitMasterCount == 1 && ops.slotState(1).replId == 7702L
        ops.slotState(2).commitMasterCount == 1 && ops.slotState(2).replId == 7703L
        ops.slotState(3).commitMasterCount == 1 && ops.slotState(3).replId == 7704L

        when: 'direct promoteToMaster on persisted PREPARED state'
        def ops2 = newOps('direct-resume-prepared')
        new RoleTransitionState.Store(ops2.persistDir()).save(
                RoleTransitionState.begin(41L, RoleTransitionState.TargetRole.MASTER, '', 0, targets)
                        .withPreparedSlot((short) 0).withPreparedSlot((short) 1)
                        .withPreparedSlot((short) 2).withPreparedSlot((short) 3)
                        .withPhase(RoleTransitionState.Phase.PREPARED))
        def controller2 = new RoleController(ops2)
        def errRef2 = new AtomicReference<Exception>(new RuntimeException('not-called'))
        controller2.promoteToMaster(false, { ex -> errRef2.set(ex) })

        then: 'commits all 4 slots with exact persisted replIds without re-preparing'
        errRef2.get() == null
        controller2.currentTransitionState().epoch() == 41L
        controller2.currentTransitionState().phase() == RoleTransitionState.Phase.STABLE
        (0..3).every { ops2.slotState(it).prepareMasterCount == 0 && ops2.slotState(it).commitMasterCount == 1 }
        ops2.slotState(0).replId == 7701L
        ops2.slotState(3).replId == 7704L
    }

    def 'test FAILED_FENCED same direction retry with incomplete preparedSlots reruns full two phase'() {
        given:
        def ops = newOps('incomplete-prepared-retry')
        ops.markAllAsSlave('10.0.0.10', 7379)
        def store = new RoleTransitionState.Store(ops.persistDir())
        store.save(RoleTransitionState.begin(50L, RoleTransitionState.TargetRole.MASTER, '', 0, [:])
                .withPreparedSlot((short) 0)
                .withError(RoleTransitionState.Phase.FAILED_FENCED, 'partial prepare failure'))
        def controller = new RoleController(ops)
        def errRef = new AtomicReference<Exception>(new RuntimeException('not-called'))

        when: 'same-direction promoteToMaster retries with only slot 0 in preparedSlots'
        controller.promoteToMaster(false, { ex -> errRef.set(ex) })

        then: 'starts a new epoch and runs full prepare and commit across all 4 slots'
        errRef.get() == null
        !controller.isWriteFenced()
        controller.isMaster()
        controller.currentTransitionState().epoch() == 51L
        controller.currentTransitionState().phase() == RoleTransitionState.Phase.STABLE
        (0..3).every { ops.slotState(it).prepareMasterCount == 1 && ops.slotState(it).commitMasterCount == 1 }
    }

    def 'test attachUpstream and detachUpstream recheck write fence inside slot worker task'() {
        given:
        def ops = newOps('dual-role-toctou')
        ops.deferRunOnSlot = true
        def controller = new RoleController(ops)
        def attachErr = new AtomicReference<Exception>()
        def detachErr = new AtomicReference<Exception>()

        when: 'attach and detach are dispatched before a transition starts, then a transition fences the node'
        controller.attachUpstream((short) 1, '10.0.0.77', 7379, { ex -> attachErr.set(ex) })
        controller.detachUpstream((short) 2, { ex -> detachErr.set(ex) })
        assert ops.deferredTasks.size() == 2

        def queuedDualRoleTasks = new ArrayList<Runnable>(ops.deferredTasks)
        ops.deferredTasks.clear()

        ops.markAllAsSlave('10.0.0.10', 7379)
        controller.promoteToMaster(false, { ex -> })
        assert controller.isWriteFenced()

        queuedDualRoleTasks.each { it.run() }

        then: 'queued dual-role tasks see the fence and reject without mutating slots'
        attachErr.get() instanceof IllegalStateException
        detachErr.get() instanceof IllegalStateException
        ops.slotState(1).attachUpstreamCount == 0
        ops.slotState(2).detachUpstreamCount == 0

        cleanup:
        ops.runAllDeferred()
    }

    def 'test multithreaded slot workers complete concurrent promotion and demotion safely'() {
        given:
        def ops = newOps('mt-workers')
        def executors = (0..3).collect { int i ->
            Executors.newSingleThreadExecutor { Runnable r ->
                def t = new Thread(r, "test-slot-worker-${i}")
                t.daemon = true
                return t
            }
        } as ExecutorService[]
        ops.slotExecutors = executors
        def controller = new RoleController(ops)

        when: 'demoting to slave across 4 concurrent worker threads'
        def demoteLatch = new CountDownLatch(1)
        def demoteErr = new AtomicReference<Exception>()
        controller.demoteToSlave('10.0.0.80', 7380, { ex ->
            demoteErr.set(ex)
            demoteLatch.countDown()
        })

        then:
        demoteLatch.await(5, TimeUnit.SECONDS)
        demoteErr.get() == null
        controller.isSlave()
        !controller.isWriteFenced()
        !controller.isTransitionInProgress()
        controller.currentTransitionState().phase() == RoleTransitionState.Phase.STABLE
        controller.currentTransitionState().committedSlots() == [0, 1, 2, 3].collect { (short) it } as Set

        when: 'promoting back to master across 4 concurrent worker threads'
        def promoteLatch = new CountDownLatch(1)
        def promoteErr = new AtomicReference<Exception>()
        controller.promoteToMaster(false, { ex ->
            promoteErr.set(ex)
            promoteLatch.countDown()
        })

        then:
        promoteLatch.await(5, TimeUnit.SECONDS)
        promoteErr.get() == null
        controller.isMaster()
        !controller.isWriteFenced()
        !controller.isTransitionInProgress()
        controller.currentTransitionState().phase() == RoleTransitionState.Phase.STABLE
        controller.currentTransitionState().committedSlots() == [0, 1, 2, 3].collect { (short) it } as Set
        (0..3).every { ops.slotState(it).replId != 0L && ops.slotState(it).canRead && !ops.slotState(it).readonly }

        cleanup:
        executors.each { it.shutdownNow() }
    }

    def 'test dispatchOnSlots does not wedge inProgress when Error is thrown on non-last slot'() {
        given: 'an Error thrown inside action on slot 0 of 4'
        def opsAction = newOps('error-action-slot0')
        opsAction.markAllAsSlave('10.0.0.10', 7379)
        opsAction.errorPrepareSlot = (short) 0
        def controllerAction = new RoleController(opsAction)
        def actionCbErr = new AtomicReference<Exception>()

        when:
        controllerAction.promoteToMaster(false, { ex -> actionCbErr.set(ex) })

        then: 'AssertionError propagates AND inProgress is cleanly unwedged via onAllDone'
        thrown(AssertionError)
        !controllerAction.isTransitionInProgress()
        !controllerAction.isWriteFenced()
        actionCbErr.get() instanceof IllegalStateException
        controllerAction.currentTransitionState().phase() == RoleTransitionState.Phase.ABORTED

        when: 'an Error is thrown inside runOnSlot before task starts on slot 0 of 4'
        def opsDispatch = newOps('error-dispatch-slot0')
        opsDispatch.markAllAsSlave('10.0.0.10', 7379)
        opsDispatch.errorDispatchSlot = (short) 0
        def controllerDispatch = new RoleController(opsDispatch)
        def dispatchCbErr = new AtomicReference<Exception>()
        controllerDispatch.promoteToMaster(false, { ex -> dispatchCbErr.set(ex) })

        then: 'AssertionError propagates AND inProgress is cleanly unwedged via onAllDone'
        thrown(AssertionError)
        !controllerDispatch.isTransitionInProgress()
        !controllerDispatch.isWriteFenced()
        dispatchCbErr.get() instanceof IllegalStateException
        controllerDispatch.currentTransitionState().phase() == RoleTransitionState.Phase.ABORTED
    }

    def 'test executeCommitPhase rejects zero fallback replId when binlogTargets entry is missing'() {
        given:
        def ops = newOps('commit-zero-fallback-replid')
        def store = new RoleTransitionState.Store(ops.persistDir())
        // Persist COMMITTING state with binlogTargets missing slot 2 while generateNewReplId returns 0
        def partialTargets = new LinkedHashMap<Short, RoleTransitionState.BinlogTarget>()
        partialTargets.put((short) 0, new RoleTransitionState.BinlogTarget(0, 8100L))
        partialTargets.put((short) 1, new RoleTransitionState.BinlogTarget(0, 8101L))
        partialTargets.put((short) 3, new RoleTransitionState.BinlogTarget(0, 8103L))
        store.save(RoleTransitionState.begin(60L, RoleTransitionState.TargetRole.MASTER, '', 0, partialTargets)
                .withPreparedSlot((short) 0).withPreparedSlot((short) 1)
                .withPreparedSlot((short) 2).withPreparedSlot((short) 3)
                .withPhase(RoleTransitionState.Phase.COMMITTING))
        ops.returnZeroReplId = true
        def controller = new RoleController(ops)
        def errRef = new AtomicReference<Exception>()

        when:
        controller.resumePendingRoleTransition({ ex -> errRef.set(ex) })

        then: 'slot 2 zero fallback replId fails commit and fences node'
        errRef.get() instanceof IllegalStateException
        errRef.get().message.contains('non-zero')
        controller.isWriteFenced()
        !controller.isTransitionInProgress()
        controller.currentTransitionState().phase() == RoleTransitionState.Phase.FAILED_FENCED
        ops.slotState(2).commitMasterCount == 0
    }

    def 'test initial save failure when already fenced preserves node and slot write fences'() {
        given:
        def ops = newOps('initial-save-fail-fenced')
        def store = new RoleTransitionState.Store(ops.persistDir())
        store.save(RoleTransitionState.begin(70L, RoleTransitionState.TargetRole.MASTER, '', 0, [:])
                .withError(RoleTransitionState.Phase.FAILED_FENCED, 'prior commit failure'))
        def controller = new RoleController(ops)
        controller.getTransitionStoreForTest().setFailSavePhaseForTest(RoleTransitionState.Phase.PREPARING)
        def errRef = new AtomicReference<Exception>()

        when: 'forced demoteToSlave fails on initial save(PREPARING) while persisted state is FAILED_FENCED'
        controller.demoteToSlave('10.0.0.50', 7390, true, { ex -> errRef.set(ex) })

        then: 'IOException is reported and both node and slot write fences remain active'
        errRef.get() instanceof IOException
        controller.isWriteFenced()
        !controller.isTransitionInProgress()
        controller.masterFailoverState() == RoleController.FAILOVER_FAILED_FENCED
        (0..3).every { ops.slotState(it).fenced }
    }

    def 'test dispatchOnSlots records error when runOnSlot throws after synchronous task with skipped slots'() {
        given:
        def ops = newOps('post-task-dispatch-throw')
        ops.markAllAsSlave('10.0.0.10', 7379)
        ops.throwAfterTaskDispatchSlot = (short) 0
        def controller = new RoleController(ops)
        def cbErr = new AtomicReference<Exception>()

        when: 'runOnSlot executes slot 0 task synchronously and then throws before dispatching slots 1..3'
        controller.promoteToMaster(false, { ex -> cbErr.set(ex) })

        then: 'error is recorded so transition aborts instead of falsely advancing to STABLE'
        thrown(RuntimeException)
        cbErr.get() != null
        cbErr.get().message.contains('post-task dispatch error on slot 0')
        !controller.isTransitionInProgress()
        !controller.isWriteFenced()
        controller.currentTransitionState().phase() == RoleTransitionState.Phase.ABORTED
        ops.slotState(0).prepareMasterCount == 1
        ops.slotState(0).rollbackCount == 1
        (0..3).every { ops.slotState(it).commitMasterCount == 0 }
        (1..3).every { ops.slotState(it).prepareMasterCount == 0 }
    }

    def 'test dispatchSingleSlot invokes throwing callback exactly once'() {
        given:
        def ops = newOps('single-slot-cb-throws')
        def controller = new RoleController(ops)
        def callCount = new AtomicInteger(0)

        when: 'attachUpstream callback throws RuntimeException on success'
        controller.attachUpstream((short) 1, '10.0.0.77', 7379, { ex ->
            callCount.incrementAndGet()
            throw new RuntimeException('cb boom')
        })

        then: 'exception propagates and callback is never invoked a second time'
        def thrownEx = thrown(RuntimeException)
        thrownEx.message == 'cb boom'
        callCount.get() == 1
        ops.slotState(1).attachUpstreamCount == 1
    }

    def 'test RoleController has zero ZooKeeper Curator or Jedis imports'() {
        given:
        def source = Files.readString(Path.of('src/main/java/io/velo/repl/v2/RoleController.java'))

        expect:
        !source.contains('org.apache.curator')
        !source.contains('org.apache.zookeeper')
        !source.contains('redis.clients.jedis')
        !source.contains('JedisPoolHolder')
        !source.contains('LeaderSelector')
        !source.contains('ReplPair')
        !source.contains('import io.velo.repl.Binlog')
    }

    def 'test resumePendingRoleTransition reattaches STABLE SLAVE slots on restart and skips already attached slots'() {
        given:
        def ops = newOps('resume-stable-slave-reattach')
        new RoleTransitionState.Store(ops.persistDir()).save(
                RoleTransitionState.begin(31L, RoleTransitionState.TargetRole.SLAVE, '10.0.0.9', 7379, [:])
                        .withPhase(RoleTransitionState.Phase.STABLE))
        def controller = new RoleController(ops)
        def err1 = new AtomicReference<Exception>(new RuntimeException('not-called'))

        when: 'resumePendingRoleTransition runs on fresh restart where slots are not yet attached'
        controller.resumePendingRoleTransition({ ex -> err1.set(ex) })

        then: 'all 4 slots are reattached to 10.0.0.9:7379, role is SLAVE, and fence is cleared'
        err1.get() == null
        controller.isSlave()
        controller.masterHost() == '10.0.0.9'
        controller.masterPort() == 7379
        !controller.isWriteFenced()
        !controller.isTransitionInProgress()
        (0..3).every { int i ->
            ops.slotState(i).commitSlaveCount == 1 && ops.isSlaveOf((short) i, '10.0.0.9', 7379)
        }

        when: 'resumePendingRoleTransition runs again when slots are already attached'
        def err2 = new AtomicReference<Exception>(new RuntimeException('not-called'))
        controller.resumePendingRoleTransition({ ex -> err2.set(ex) })

        then: 'already-attached slots are skipped idempotently'
        err2.get() == null
        (0..3).every { int i -> ops.slotState(i).commitSlaveCount == 1 }

        when: 'reattaching a STABLE SLAVE fails on one slot'
        def opsFail = newOps('resume-stable-slave-fail')
        new RoleTransitionState.Store(opsFail.persistDir()).save(
                RoleTransitionState.begin(32L, RoleTransitionState.TargetRole.SLAVE, '10.0.0.9', 7379, [:])
                        .withPhase(RoleTransitionState.Phase.STABLE))
        opsFail.failCommitSlot = (short) 2
        def controllerFail = new RoleController(opsFail)
        def errFail = new AtomicReference<Exception>()
        controllerFail.resumePendingRoleTransition({ ex -> errFail.set(ex) })

        then: 'error is surfaced and node stays write-fenced'
        errFail.get() != null
        errFail.get().message.contains('commit slave failed on slot 2')
        controllerFail.isWriteFenced()
        controllerFail.masterFailoverState() == RoleController.FAILOVER_FAILED_FENCED
        !controllerFail.isTransitionInProgress()
    }
}
