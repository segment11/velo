package io.velo.repl.v2

import java.io.IOException
import java.io.UncheckedIOException
import java.nio.file.Files
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference

import io.activej.eventloop.Eventloop
import spock.lang.Specification

import io.velo.HostAndPort
import io.velo.persist.Consts
import io.velo.persist.LocalPersist
import io.velo.persist.LocalPersistTest
import io.velo.repl.RoleTransitionState

class LocalPersistSlotRoleOperationsTest extends Specification {
    final short slot0 = 0
    final short slot1 = 1

    /** A real 2-slot LocalPersist owned by this thread, every slot with an event loop (the OneSlotTest role-lifecycle fixture). */
    private LocalPersist prepareTwoSlotNode() {
        LocalPersistTest.prepareLocalPersist((byte) 1, (short) 2)
        def localPersist = LocalPersist.instance
        for (short s : [slot0, slot1] as short[]) {
            localPersist.fixSlotThreadId(s, Thread.currentThread().threadId())
            localPersist.oneSlot(s).setSlotWorkerEventloop(Eventloop.builder().withCurrentThread().build())
        }
        return localPersist
    }

    private static int freeClosedPort() {
        def ss = new ServerSocket(0)
        int port = ss.getLocalPort()
        ss.close()
        return port
    }

    private void cleanUpNode(LocalPersist localPersist) {
        for (short s : [slot0, slot1] as short[]) {
            localPersist.oneSlot(s).cleanUp()
        }
        Consts.persistDir.deleteDir()
    }

    def 'test an aborted slave retarget rolls the prepared slot back to a slave of the old master not to a writable master'() {
        given: 'a real 2-slot node and the production slot role operations with a prepare failure armed on slot 1 for the retarget only'
        def localPersist = prepareTwoSlotNode()
        def failPrepareOnSlot1 = new AtomicBoolean(false)
        def ops = new LocalPersistSlotRoleOperations(localPersist) {
            @Override
            void prepareSlotForSlave(short slot) {
                if (slot == slot1 && failPrepareOnSlot1.get()) {
                    throw new UncheckedIOException("Injected prepare failure for slot=" + slot, new IOException("disk full"))
                }
                super.prepareSlotForSlave(slot)
            }
        }
        def controller = new RoleController(ops)
        def err = new AtomicReference<Exception>()
        int portA = freeClosedPort()
        int portB = freeClosedPort()
        localPersist.oneSlot(slot0).setUpstreamCheckpointForTest(77L, 4096L)

        when: 'the node becomes a slave of A - a full transition to STABLE'
        controller.demoteToSlave('127.0.0.1', portA, { e -> err.set(e) })

        then: 'a stable slave of A, both slots attached to A, slot 0 carrying its checkpoint'
        err.get() == null
        controller.role() == RoleController.Role.SLAVE
        controller.masterHostAndPort() == new HostAndPort('127.0.0.1', portA)
        controller.currentTransitionState().phase() == RoleTransitionState.Phase.STABLE
        !controller.isWriteFenced()
        [slot0, slot1].every { localPersist.oneSlot((short) it).isAsSlave() }
        localPersist.oneSlot(slot0).upstreamSession.replId() == 77L

        when: 'REPLICAOF B: slot 0 prepares, slot 1 fails in prepare'
        failPrepareOnSlot1.set(true)
        err.set(null)
        controller.demoteToSlave('127.0.0.1', portB, { e -> err.set(e) })

        then: 'the transition is ABORTED, unfenced, and slot 0 is what it was before: a slave slot of A'
        err.get() != null
        err.get().message.contains('slot=1')
        controller.currentTransitionState().phase() == RoleTransitionState.Phase.ABORTED
        new RoleTransitionState.Store(localPersist.persistDir).load().phase() == RoleTransitionState.Phase.ABORTED
        !controller.isWriteFenced()
        !controller.isTransitionInProgress()
        controller.role() == RoleController.Role.SLAVE
        controller.masterHostAndPort() == new HostAndPort('127.0.0.1', portA)
        localPersist.oneSlot(slot0).isReadonly()
        !localPersist.oneSlot(slot0).isCanRead()
        !localPersist.oneSlot(slot0).dynConfig.isBinlogOn()
        !localPersist.oneSlot(slot0).isServingSlotForDownstream()
        localPersist.oneSlot(slot0).isAsSlave()
        localPersist.oneSlot(slot0).upstreamSession.masterHost() == '127.0.0.1'
        localPersist.oneSlot(slot0).upstreamSession.masterPort() == portA
        localPersist.oneSlot(slot0).upstreamSession.state() != UpstreamSession.State.CLOSED
        and: 'the checkpoint survived the prepare and the rollback, so the session handshakes with it and resumes incrementally'
        localPersist.oneSlot(slot0).upstreamSession.replId() == 77L
        localPersist.oneSlot(slot0).upstreamSession.appliedLsn() == 4096L
        and: 'the aborted transition recorded what it started from'
        controller.currentTransitionState().priorRole() ==
                new RoleTransitionState.PriorRole(RoleTransitionState.TargetRole.SLAVE, '127.0.0.1', portA)

        cleanup:
        cleanUpNode(localPersist)
    }

    def 'test startup recovery of an interrupted promotion rolls the prepared slot back to a slave of the recorded prior master'() {
        given: 'a real 2-slot node; both slots were slaves of A with checkpoints (readonly on disk, no upstream yet on restart), and slot 1 was prepared for MASTER before the crash'
        def localPersist = prepareTwoSlotNode()
        def unprepared = localPersist.oneSlot(slot0)
        def prepared = localPersist.oneSlot(slot1)
        int portA = freeClosedPort()
        unprepared.setUpstreamCheckpointForTest(88L, 4096L)
        unprepared.setReadonly(true)
        prepared.setUpstreamCheckpointForTest(88L, 8192L)
        prepared.commitAsSlaveRole('127.0.0.1', portA)
        assert prepared.isAsSlave() && prepared.isReadonly()
        prepared.prepareForMasterRole()
        assert prepared.isReadonly() && !prepared.isAsSlave()
        assert !unprepared.isAsSlave()
        and: 'role-transition.json = PREPARING / MASTER / prepared=[1], started from SLAVE of A'
        def store = new RoleTransitionState.Store(localPersist.persistDir)
        def targets = new LinkedHashMap<Short, RoleTransitionState.BinlogTarget>()
        targets.put(unprepared.slot(), new RoleTransitionState.BinlogTarget(0, 5000L))
        targets.put(prepared.slot(), new RoleTransitionState.BinlogTarget(0, 5001L))
        store.save(RoleTransitionState.begin(5L, RoleTransitionState.TargetRole.MASTER, '', 0, targets,
                new RoleTransitionState.PriorRole(RoleTransitionState.TargetRole.SLAVE, '127.0.0.1', portA))
                .withPreparedSlot(prepared.slot()))

        when: 'the node restarts and resumes the pending transition'
        def controller = new RoleController(new LocalPersistSlotRoleOperations(localPersist))
        def err = new AtomicReference<Exception>()
        controller.resumePendingRoleTransition({ e -> err.set(e) })

        then: 'the promotion is ABORTED and the node unfenced, and both the node role and every slot (prepared and unprepared) are slaves of A'
        err.get() == null
        !controller.isWriteFenced()
        controller.masterFailoverState() == RoleController.NO_FAILOVER
        controller.currentTransitionState().phase() == RoleTransitionState.Phase.ABORTED
        store.load().phase() == RoleTransitionState.Phase.ABORTED
        controller.role() == RoleController.Role.SLAVE
        controller.masterHostAndPort() == new HostAndPort('127.0.0.1', portA)
        prepared.isReadonly()
        !prepared.isCanRead()
        !prepared.dynConfig.isBinlogOn()
        prepared.isAsSlave()
        prepared.upstreamSession.masterHost() == '127.0.0.1'
        prepared.upstreamSession.masterPort() == portA
        and: 'unprepared slot 0 is also re-attached to Master A (bug 100.4 C1)'
        unprepared.isAsSlave()
        unprepared.upstreamSession.masterHost() == '127.0.0.1'
        unprepared.upstreamSession.masterPort() == portA
        unprepared.isReadonly()
        !unprepared.isCanRead()
        !unprepared.dynConfig.isBinlogOn()
        and: 'both re-attached sessions resume incrementally from their untouched checkpoints'
        unprepared.upstreamSession.replId() == 88L
        unprepared.upstreamSession.appliedLsn() == 4096L
        prepared.upstreamSession.replId() == 88L
        prepared.upstreamSession.appliedLsn() == 8192L
        !unprepared.isServingSlotForDownstream()
        !prepared.isServingSlotForDownstream()

        cleanup:
        cleanUpNode(localPersist)
    }

    def 'test startup recovery of an interrupted slave retarget rolls the prepared slot back to a slave of the old master'() {
        given: 'a real 2-slot node; both slots were slaves of A with checkpoints (readonly on disk, no upstream yet on restart), and slot 1 was prepared for SLAVE of B before the crash'
        def localPersist = prepareTwoSlotNode()
        def unprepared = localPersist.oneSlot(slot0)
        def prepared = localPersist.oneSlot(slot1)
        int portA = freeClosedPort()
        int portB = freeClosedPort()
        unprepared.setUpstreamCheckpointForTest(99L, 8192L)
        unprepared.setReadonly(true)
        prepared.setUpstreamCheckpointForTest(99L, 16384L)
        prepared.commitAsSlaveRole('127.0.0.1', portA)
        prepared.prepareForSlaveRole()
        assert prepared.isReadonly() && !prepared.isCanRead()
        assert !unprepared.isAsSlave()
        and: 'role-transition.json = PREPARING / SLAVE of B / prepared=[1], started from SLAVE of A'
        def store = new RoleTransitionState.Store(localPersist.persistDir)
        store.save(RoleTransitionState.begin(6L, RoleTransitionState.TargetRole.SLAVE, '127.0.0.1', portB, [:],
                new RoleTransitionState.PriorRole(RoleTransitionState.TargetRole.SLAVE, '127.0.0.1', portA))
                .withPreparedSlot(prepared.slot()))

        when: 'the node restarts and resumes the pending transition'
        def controller = new RoleController(new LocalPersistSlotRoleOperations(localPersist))
        def err = new AtomicReference<Exception>()
        controller.resumePendingRoleTransition({ e -> err.set(e) })

        then: 'the retarget is ABORTED and the node and both slots (prepared and unprepared) are again slaves of A'
        err.get() == null
        !controller.isWriteFenced()
        controller.currentTransitionState().phase() == RoleTransitionState.Phase.ABORTED
        controller.role() == RoleController.Role.SLAVE
        controller.masterHostAndPort() == new HostAndPort('127.0.0.1', portA)
        prepared.isReadonly()
        !prepared.isCanRead()
        !prepared.dynConfig.isBinlogOn()
        prepared.isAsSlave()
        prepared.upstreamSession.masterHost() == '127.0.0.1'
        prepared.upstreamSession.masterPort() == portA
        prepared.upstreamSession.replId() == 99L
        prepared.upstreamSession.appliedLsn() == 16384L
        and: 'unprepared slot 0 is also re-attached to Master A (bug 100.4 C1)'
        unprepared.isAsSlave()
        unprepared.upstreamSession.masterHost() == '127.0.0.1'
        unprepared.upstreamSession.masterPort() == portA
        unprepared.isReadonly()
        !unprepared.isCanRead()
        !unprepared.dynConfig.isBinlogOn()
        unprepared.upstreamSession.replId() == 99L
        unprepared.upstreamSession.appliedLsn() == 8192L

        cleanup:
        cleanUpNode(localPersist)
    }

    def 'test an aborted demotion of a master rolls the prepared slot back to a writable master slot'() {
        given: 'a real 2-slot node serving as a master (binlog on) and the production slot role operations with a prepare failure armed on slot 1'
        def localPersist = prepareTwoSlotNode()
        def ops = new LocalPersistSlotRoleOperations(localPersist) {
            @Override
            void prepareSlotForSlave(short slot) {
                if (slot == slot1) {
                    throw new UncheckedIOException("Injected prepare failure for slot=" + slot, new IOException("disk full"))
                }
                super.prepareSlotForSlave(slot)
            }
        }
        def controller = new RoleController(ops)
        def err = new AtomicReference<Exception>()
        for (short s : [slot0, slot1] as short[]) {
            localPersist.oneSlot(s).dynConfig.setBinlogOn(true)
        }

        when: 'REPLICAOF B: slot 0 is demoted (fenced, unreadable, binlog off, replicas closed), slot 1 fails in prepare'
        controller.demoteToSlave('127.0.0.1', freeClosedPort(), { e -> err.set(e) })

        then: 'the transition is ABORTED and slot 0 is again what a master slot is: writable, readable, binlog on, serving replicas'
        err.get() != null
        err.get().message.contains('slot=1')
        controller.currentTransitionState().phase() == RoleTransitionState.Phase.ABORTED
        !controller.isWriteFenced()
        !localPersist.oneSlot(slot0).isReadonly()
        localPersist.oneSlot(slot0).isCanRead()
        localPersist.oneSlot(slot0).dynConfig.isBinlogOn()
        localPersist.oneSlot(slot0).isServingSlotForDownstream()
        !localPersist.oneSlot(slot0).isAsSlave()
        and: 'the node role is MASTER, as recorded'
        controller.role() == RoleController.Role.MASTER
        controller.masterHostAndPort() == null
        controller.currentTransitionState().priorRole() ==
                new RoleTransitionState.PriorRole(RoleTransitionState.TargetRole.MASTER, '', 0)

        cleanup:
        cleanUpNode(localPersist)
    }

    def 'test a persisted transition without a recorded prior role keeps the previous rollback behaviour'() {
        given: 'a real 2-slot node; slot 1 was prepared for MASTER and role-transition.json was written by an older build (no priorRole)'
        def localPersist = prepareTwoSlotNode()
        def prepared = localPersist.oneSlot(slot1)
        prepared.commitAsSlaveRole('127.0.0.1', freeClosedPort())
        prepared.prepareForMasterRole()
        def store = new RoleTransitionState.Store(localPersist.persistDir)
        def targets = new LinkedHashMap<Short, RoleTransitionState.BinlogTarget>()
        targets.put(prepared.slot(), new RoleTransitionState.BinlogTarget(0, 5002L))
        store.save(RoleTransitionState.begin(7L, RoleTransitionState.TargetRole.MASTER, '', 0, targets).withPreparedSlot(prepared.slot()))
        assert store.load().priorRole() == null

        when: 'the node restarts and resumes the pending transition'
        def controller = new RoleController(new LocalPersistSlotRoleOperations(localPersist))
        def err = new AtomicReference<Exception>()
        controller.resumePendingRoleTransition({ e -> err.set(e) })

        then: 'the transition is still ABORTED and the node unfenced; with nothing recorded to restore, the slot is left as it was (no upstream, readonly)'
        err.get() == null
        !controller.isWriteFenced()
        controller.currentTransitionState().phase() == RoleTransitionState.Phase.ABORTED
        controller.role() == RoleController.Role.MASTER
        prepared.isReadonly()
        !prepared.isAsSlave()

        cleanup:
        cleanUpNode(localPersist)
    }

    def 'test restart after an aborted transition on a slave restores the slave role and reattaches all slots to the prior master'() {
        given: 'a 2-slot slave of A whose retarget to B aborted in PREPARING, persisting Phase.ABORTED with priorRole=(SLAVE, A)'
        def localPersist = prepareTwoSlotNode()
        def failPrepareOnSlot1 = new AtomicBoolean(false)
        def ops = new LocalPersistSlotRoleOperations(localPersist) {
            @Override
            void prepareSlotForSlave(short slot) {
                if (slot == slot1 && failPrepareOnSlot1.get()) {
                    throw new UncheckedIOException("Injected prepare failure for slot=" + slot, new IOException("disk full"))
                }
                super.prepareSlotForSlave(slot)
            }
        }
        def controller1 = new RoleController(ops)
        def err = new AtomicReference<Exception>()
        int portA = freeClosedPort()
        int portB = freeClosedPort()
        localPersist.oneSlot(slot0).setUpstreamCheckpointForTest(66L, 2048L)
        localPersist.oneSlot(slot1).setUpstreamCheckpointForTest(66L, 4096L)
        controller1.demoteToSlave('127.0.0.1', portA, { e -> err.set(e) })
        assert err.get() == null && controller1.role() == RoleController.Role.SLAVE
        failPrepareOnSlot1.set(true)
        controller1.demoteToSlave('127.0.0.1', portB, { e -> err.set(e) })
        assert err.get() != null
        assert new RoleTransitionState.Store(localPersist.persistDir).load().phase() == RoleTransitionState.Phase.ABORTED
        // Simulate a clean process restart: close in-memory upstream sessions while keeping persisted state on disk
        [slot0, slot1].each { s ->
            def os = localPersist.oneSlot((short) s)
            os.upstreamSession?.close()
            assert !os.isAsSlave()
        }

        when: 'a fresh RoleController boots and calls resumePendingRoleTransition'
        def controller2 = new RoleController(new LocalPersistSlotRoleOperations(localPersist))
        err.set(null)
        controller2.resumePendingRoleTransition({ e -> err.set(e) })

        then: 'RoleController restores SLAVE of A and re-attaches both slots to Master A (bug 100.4 C2)'
        err.get() == null
        !controller2.isWriteFenced()
        !controller2.isTransitionInProgress()
        controller2.masterFailoverState() == RoleController.NO_FAILOVER
        controller2.currentTransitionState().phase() == RoleTransitionState.Phase.ABORTED
        controller2.role() == RoleController.Role.SLAVE
        controller2.masterHostAndPort() == new HostAndPort('127.0.0.1', portA)
        localPersist.oneSlot(slot0).isAsSlave()
        localPersist.oneSlot(slot0).upstreamSession.masterHost() == '127.0.0.1'
        localPersist.oneSlot(slot0).upstreamSession.masterPort() == portA
        localPersist.oneSlot(slot0).upstreamSession.replId() == 66L
        localPersist.oneSlot(slot0).upstreamSession.appliedLsn() == 2048L
        localPersist.oneSlot(slot0).isReadonly()
        !localPersist.oneSlot(slot0).isCanRead()
        !localPersist.oneSlot(slot0).dynConfig.isBinlogOn()
        localPersist.oneSlot(slot1).isAsSlave()
        localPersist.oneSlot(slot1).upstreamSession.masterHost() == '127.0.0.1'
        localPersist.oneSlot(slot1).upstreamSession.masterPort() == portA
        localPersist.oneSlot(slot1).upstreamSession.replId() == 66L
        localPersist.oneSlot(slot1).upstreamSession.appliedLsn() == 4096L
        localPersist.oneSlot(slot1).isReadonly()
        !localPersist.oneSlot(slot1).isCanRead()
        !localPersist.oneSlot(slot1).dynConfig.isBinlogOn()

        when: 'resumePendingRoleTransition is called again when both slots are already attached to A'
        err.set(null)
        controller2.resumePendingRoleTransition({ e -> err.set(e) })

        then: 'it completes immediately and idempotently as SLAVE of A'
        err.get() == null
        !controller2.isWriteFenced()
        controller2.role() == RoleController.Role.SLAVE
        controller2.masterHostAndPort() == new HostAndPort('127.0.0.1', portA)
        localPersist.oneSlot(slot0).isAsSlave()
        localPersist.oneSlot(slot1).isAsSlave()

        cleanup:
        cleanUpNode(localPersist)
    }

    def 'test a real ioexception in prepare slot for slave rolls back the failed slot and fences if rollback also fails'() {
        given: 'a real 2-slot node that is a slave of master A with slot 1 in dual-role migration state'
        def localPersist = prepareTwoSlotNode()
        def ops = new LocalPersistSlotRoleOperations(localPersist)
        def controller = new RoleController(ops)
        int portA = freeClosedPort()
        int portB = freeClosedPort()
        def err = new AtomicReference<Exception>()

        controller.demoteToSlave('127.0.0.1', portA, { e -> err.set(e) })
        assert err.get() == null
        assert localPersist.oneSlot(slot0).isAsSlave()
        assert localPersist.oneSlot(slot1).isAsSlave()

        localPersist.oneSlot(slot1).getDynConfig().setBinlogOn(true)

        and: 'slot 1 dyn-config.json.tmp is blocked by a non-empty directory so prepareSlotForSlave throws a real IOException'
        def slot1Dir = new File(Consts.persistDir, 'slot-1')
        def tmpDir = new File(slot1Dir, 'dyn-config.json.tmp')
        Files.createDirectories(tmpDir.toPath())
        new File(tmpDir, 'keep').text = 'x'

        when: 'retargeting SLAVE A -> SLAVE B fails partway through prepareSlotForSlave(1) with the disk fault still present'
        err.set(null)
        controller.demoteToSlave('127.0.0.1', portB, { e -> err.set(e) })

        then: 'abortBeforeCommit attempts to roll back slot 1 too; because the disk fault persists it fences (FAILED_FENCED) instead of silently unfencing an orphaned slot'
        err.get() != null
        err.get().message.contains('prepareSlotForSlave failed for slot=1')
        err.get().getSuppressed().any { it.message?.contains('rollbackSlotOnAbort failed for slot=1') }
        controller.currentTransitionState().phase() == RoleTransitionState.Phase.FAILED_FENCED
        controller.isWriteFenced()
        !controller.currentTransitionState().preparedSlots().contains(slot1)

        when: 'the disk fault is cleared and the operator retries the retarget'
        new File(tmpDir, 'keep').delete()
        Files.deleteIfExists(tmpDir.toPath())
        err.set(null)
        controller.demoteToSlave('127.0.0.1', portB, { e -> err.set(e) })

        then: 'both slots converge to SLAVE of B'
        err.get() == null
        controller.currentTransitionState().phase() == RoleTransitionState.Phase.STABLE
        !controller.isWriteFenced()
        localPersist.oneSlot(slot0).getUpstreamSession().masterPort() == portB
        localPersist.oneSlot(slot1).getUpstreamSession().masterPort() == portB

        when: 'a transient prepareSlotForSlave(1) IOException happens after closing upstream and clears before rollback'
        def s1 = localPersist.oneSlot(slot1)
        s1.getDynConfig().setBinlogOn(true)
        def transientOps = new LocalPersistSlotRoleOperations(localPersist) {
            @Override
            void prepareSlotForSlave(short slot) {
                if (slot == slot1) {
                    // Simulate a real partial prepare that closes upstream and fails on dyn-config write,
                    // then the transient fault clears before rollback runs.
                    Files.createDirectories(tmpDir.toPath())
                    new File(tmpDir, 'keep').text = 'x'
                    try {
                        super.prepareSlotForSlave(slot)
                    } finally {
                        new File(tmpDir, 'keep').delete()
                        Files.deleteIfExists(tmpDir.toPath())
                    }
                } else {
                    super.prepareSlotForSlave(slot)
                }
            }
        }
        def controller2 = new RoleController(transientOps)
        controller2.resumePendingRoleTransition({ e -> err.set(e) })
        assert err.get() == null
        err.set(null)
        controller2.demoteToSlave('127.0.0.1', portA, { e -> err.set(e) })

        then: 'abortBeforeCommit rolls back slot 1 as well as slot 0 and re-attaches both to master B'
        err.get() != null
        err.get().message.contains('prepareSlotForSlave failed for slot=1')
        controller2.currentTransitionState().phase() == RoleTransitionState.Phase.ABORTED
        !controller2.isWriteFenced()
        controller2.role() == RoleController.Role.SLAVE
        !controller2.currentTransitionState().preparedSlots().contains(slot1)
        localPersist.oneSlot(slot0).isAsSlave()
        localPersist.oneSlot(slot0).getUpstreamSession().masterPort() == portB
        localPersist.oneSlot(slot1).isAsSlave()
        localPersist.oneSlot(slot1).getUpstreamSession().masterPort() == portB

        cleanup:
        new File(tmpDir, 'keep').delete()
        Files.deleteIfExists(tmpDir.toPath())
        cleanUpNode(localPersist)
    }

    def 'test a real first write failure during MASTER to SLAVE demotion leaves clean master state'() {
        given: 'a real 2-slot master node (binlog on) whose slot 1 dyn-config cannot be persisted'
        def localPersist = prepareTwoSlotNode()
        for (short s : [slot0, slot1] as short[]) {
            localPersist.oneSlot(s).getDynConfig().setBinlogOn(true)
        }
        def ops = new LocalPersistSlotRoleOperations(localPersist)
        def controller = new RoleController(ops)
        int portB = freeClosedPort()
        def err = new AtomicReference<Exception>()

        def s1 = localPersist.oneSlot(slot1)
        def slot1Dir = new File(Consts.persistDir, 'slot-1')
        def tmpDir = new File(slot1Dir, 'dyn-config.json.tmp')
        Files.createDirectories(tmpDir.toPath())
        new File(tmpDir, 'keep').text = 'x'

        when: 'demotion fails on slot 1 first dyn-config write'
        controller.demoteToSlave('127.0.0.1', portB, { e -> err.set(e) })

        then: 'transition aborts and slot 1 remains clean writable master'
        err.get() != null
        controller.currentTransitionState().phase() == RoleTransitionState.Phase.ABORTED
        !controller.isWriteFenced()
        controller.role() == RoleController.Role.MASTER
        !s1.isReadonly()
        s1.isCanRead()
        s1.getDynConfig().isBinlogOn()
        !s1.isAsSlave()

        cleanup:
        new File(tmpDir, 'keep').delete()
        Files.deleteIfExists(tmpDir.toPath())
        cleanUpNode(localPersist)
    }

    def 'test startup recovery of an interrupted MASTER to SLAVE demotion rolls back unrecorded mutated slots without rebasing'() {
        given: 'a real 2-slot master node with an active binlog on slot 1, crashed in PREPARING after slot 1 persisted readonly/canRead=false before being recorded'
        def localPersist = prepareTwoSlotNode()
        def ops = new LocalPersistSlotRoleOperations(localPersist)
        int portB = freeClosedPort()

        def s0 = localPersist.oneSlot(slot0)
        def s1 = localPersist.oneSlot(slot1)
        s0.getDynConfig().setBinlogOn(true)
        s1.getDynConfig().setBinlogOn(true)
        long headLsnBefore = s1.getSeqBinlog().append(new BinlogPayloadCodec.UpdateSeqPayload(1L, 0L).toRecord())
        long replIdBefore = s1.getSeqBinlog().replId()
        assert headLsnBefore > 0L

        // Crash state left on disk: both slots already persisted readonly=true / canRead=false,
        // but role-transition.json only recorded slot 0 in preparedSlots.
        s0.setReadonly(true)
        s0.setCanRead(false)
        s1.setReadonly(true)
        s1.setCanRead(false)
        def store = new RoleTransitionState.Store(localPersist.persistDir)
        store.save(RoleTransitionState.begin(7L, RoleTransitionState.TargetRole.SLAVE, '127.0.0.1', portB, Map.of(),
                new RoleTransitionState.PriorRole(RoleTransitionState.TargetRole.MASTER, '', 0))
                .withPreparedSlot(slot0))

        and: 'a fresh RoleController representing the restarted process'
        def restarted = new RoleController(ops)
        def err = new AtomicReference<Exception>()

        when: 'startup resume rolls back the interrupted PREPARING demotion'
        restarted.resumePendingRoleTransition({ e -> err.set(e) })

        then: 'the node boots as unfenced MASTER and both slot 0 and unrecorded slot 1 are writable again with binlog intact'
        err.get() == null
        restarted.role() == RoleController.Role.MASTER
        !restarted.isWriteFenced()
        restarted.masterFailoverState() == RoleController.NO_FAILOVER
        restarted.currentTransitionState().phase() == RoleTransitionState.Phase.ABORTED
        !s0.isReadonly()
        s0.isCanRead()
        !ops.needsPromotion(slot0)
        !s1.isReadonly()
        s1.isCanRead()
        !ops.needsPromotion(slot1)
        s1.getSeqBinlog().replId() == replIdBefore
        s1.getSeqBinlog().headLsn() == headLsnBefore

        cleanup:
        cleanUpNode(localPersist)
    }

    def 'test commit slot as master preserves replica seq binlog files and records PSYNC2 repl id2 and second repl offset'() {
        given: 'a 2-slot node whose slot 0 has mirrored records under old master replId=5555'
        def localPersist = prepareTwoSlotNode()
        def ops = new LocalPersistSlotRoleOperations(localPersist)
        def s0 = localPersist.oneSlot(slot0)
        def binlog = s0.getSeqBinlog()
        binlog.resetTo(5555L, 100L)
        long lsn1 = binlog.append(new BinlogPayloadCodec.UpdateSeqPayload(1L, 1000L).toRecord())
        long lsn2 = binlog.append(new BinlogPayloadCodec.UpdateSeqPayload(2L, 2000L).toRecord())

        when: 'slot 0 is committed as master with newReplId=6666'
        ops.commitSlotAsMaster(slot0, 6666L)

        then: 'SeqBinlog retains prior records, shifts replId to 6666, and records replId2=5555 at secondReplOffset=lsn2'
        binlog.replId() == 6666L
        binlog.replId2() == 5555L
        binlog.secondReplOffset() == lsn2
        binlog.headLsn() == lsn2
        binlog.earliestLsn() == 100L
        !binlog.readBatch(100L, 4096).expired()
        binlog.readBatch(100L, 4096).nextLsn() == lsn2
        !s0.isReadonly()
        s0.isCanRead()
        s0.getDynConfig().isBinlogOn()

        cleanup:
        cleanUpNode(localPersist)
    }
}
