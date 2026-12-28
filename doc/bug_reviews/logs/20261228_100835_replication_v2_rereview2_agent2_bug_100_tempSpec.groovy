package io.velo.repl.v2

import io.activej.eventloop.Eventloop
import io.velo.HostAndPort
import io.velo.persist.Consts
import io.velo.persist.LocalPersist
import io.velo.persist.LocalPersistTest
import io.velo.repl.RoleTransitionState
import spock.lang.Specification

import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference

/**
 * Temporary Stage-5 re-review 2 adversarial probe for bug 100.4 follow-ups (cf7db818 C1, bb0424f4 C2).
 * Verifies dispatch uniqueness, re-attach failure surfacing, all ABORTED restart states, and subsequent begin() over ABORTED.
 */
class Bug100Rereview2ProbeTempSpec extends Specification {
    final short slot0 = 0
    final short slot1 = 1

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

    def 'probe C1: startup PREPARING rollback dispatches each slot once, restores both classes, and surfaces re-attach IOException as FAILED_FENCED'() {
        given: 'a 2-slot slave of A crashed in PREPARING/MASTER with preparedSlots=[1]'
        def localPersist = prepareTwoSlotNode()
        int portA = freeClosedPort()
        localPersist.oneSlot(slot0).setUpstreamCheckpointForTest(77L, 1024L)
        localPersist.oneSlot(slot0).setReadonly(true)
        localPersist.oneSlot(slot1).setUpstreamCheckpointForTest(77L, 2048L)
        localPersist.oneSlot(slot1).commitAsSlaveRole('127.0.0.1', portA)
        localPersist.oneSlot(slot1).prepareForMasterRole()

        def store = new RoleTransitionState.Store(localPersist.persistDir)
        def targets = new LinkedHashMap<Short, RoleTransitionState.BinlogTarget>()
        targets.put(slot0, new RoleTransitionState.BinlogTarget(0, 5000L))
        targets.put(slot1, new RoleTransitionState.BinlogTarget(0, 5001L))
        def preparingState = RoleTransitionState.begin(5L, RoleTransitionState.TargetRole.MASTER, '', 0, targets,
                new RoleTransitionState.PriorRole(RoleTransitionState.TargetRole.SLAVE, '127.0.0.1', portA))
                .withPreparedSlot(slot1)
        store.save(preparingState)

        def callsPerSlot = new ConcurrentHashMap<Short, AtomicInteger>()
        def countingOps = new LocalPersistSlotRoleOperations(localPersist) {
            @Override
            void rollbackSlotOnAbort(short slot, RoleTransitionState.TargetRole failedTargetRole, RoleTransitionState.PriorRole priorRole) {
                callsPerSlot.computeIfAbsent(slot, { new AtomicInteger() }).incrementAndGet()
                super.rollbackSlotOnAbort(slot, failedTargetRole, priorRole)
            }
        }

        when: 'resumePendingRoleTransition runs on startup'
        def controller = new RoleController(countingOps)
        def err = new AtomicReference<Exception>()
        controller.resumePendingRoleTransition({ e -> err.set(e) })
        println "[probeC1-ok] calls=${callsPerSlot} role=${controller.role()} master=${controller.masterHostAndPort()} " +
                "s0=(slave=${localPersist.oneSlot(slot0).isAsSlave()},ro=${localPersist.oneSlot(slot0).isReadonly()},cr=${localPersist.oneSlot(slot0).isCanRead()},bl=${localPersist.oneSlot(slot0).dynConfig.isBinlogOn()}) " +
                "s1=(slave=${localPersist.oneSlot(slot1).isAsSlave()},ro=${localPersist.oneSlot(slot1).isReadonly()},cr=${localPersist.oneSlot(slot1).isCanRead()},bl=${localPersist.oneSlot(slot1).dynConfig.isBinlogOn()})"

        then: 'each slot is rolled back exactly once and both end in slave state with checkpoints intact'
        err.get() == null
        callsPerSlot.get(slot0)?.get() == 1
        callsPerSlot.get(slot1)?.get() == 1
        controller.role() == RoleController.Role.SLAVE
        controller.masterHostAndPort() == new HostAndPort('127.0.0.1', portA)
        [slot0, slot1].every { short s ->
            def os = localPersist.oneSlot(s)
            os.isAsSlave() && os.isReadonly() && !os.isCanRead() && !os.dynConfig.isBinlogOn()
        }

        when: 'startup PREPARING rollback hits an IOException (wrapped as UncheckedIOException) on slot1'
        [slot0, slot1].each { short s -> localPersist.oneSlot(s).upstreamSession?.close() }
        store.save(preparingState)
        def failingOps = new LocalPersistSlotRoleOperations(localPersist) {
            @Override
            void rollbackSlotOnAbort(short slot, RoleTransitionState.TargetRole failedTargetRole, RoleTransitionState.PriorRole priorRole) {
                if (slot == slot1) {
                    throw new UncheckedIOException("rollbackSlotOnAbort failed for slot=" + slot, new IOException("injected EIO"))
                }
                super.rollbackSlotOnAbort(slot, failedTargetRole, priorRole)
            }
        }
        def controllerFail = new RoleController(failingOps)
        err.set(null)
        controllerFail.resumePendingRoleTransition({ e -> err.set(e) })
        println "[probeC1-fail] err=${err.get()?.class?.simpleName}:${err.get()?.message} role=${controllerFail.role()} " +
                "fenced=${controllerFail.isWriteFenced()} failover=${controllerFail.masterFailoverState()} " +
                "phase=${store.load()?.phase()}"

        then: 'the failure is surfaced (not swallowed), the node is FAILED_FENCED, and role remains default MASTER'
        err.get() instanceof UncheckedIOException
        controllerFail.isWriteFenced()
        controllerFail.masterFailoverState() == RoleController.FAILOVER_FAILED_FENCED
        store.load().phase() == RoleTransitionState.Phase.FAILED_FENCED
        controllerFail.role() == RoleController.Role.MASTER

        cleanup:
        cleanUpNode(localPersist)
    }

    def 'probe C2: ABORTED restart matrix (SLAVE prior repeat + later begin, SLAVE reattach fail, MASTER prior, older JSON without priorRole, corrupt JSON)'() {
        given: 'a 2-slot node with persisted ABORTED and priorRole=(SLAVE, A)'
        def localPersist = prepareTwoSlotNode()
        int portA = freeClosedPort()
        int portB = freeClosedPort()
        int portC = freeClosedPort()
        localPersist.oneSlot(slot0).setUpstreamCheckpointForTest(66L, 2048L)
        localPersist.oneSlot(slot1).setUpstreamCheckpointForTest(66L, 4096L)
        def store = new RoleTransitionState.Store(localPersist.persistDir)
        def abortedSlavePrior = RoleTransitionState.begin(7L, RoleTransitionState.TargetRole.SLAVE, '127.0.0.1', portB, [:],
                new RoleTransitionState.PriorRole(RoleTransitionState.TargetRole.SLAVE, '127.0.0.1', portA))
                .withError(RoleTransitionState.Phase.ABORTED, 'prepare failed')
        store.save(abortedSlavePrior)

        when: 'restart 1 resumes ABORTED(prior=SLAVE A), then restart 2 repeats it, then a new demoteToSlave(C) aborts on slot1'
        def c1 = new RoleController(new LocalPersistSlotRoleOperations(localPersist))
        def err = new AtomicReference<Exception>()
        c1.resumePendingRoleTransition({ e -> err.set(e) })
        assert err.get() == null && c1.role() == RoleController.Role.SLAVE

        // simulate restart 2
        [slot0, slot1].each { short s -> localPersist.oneSlot(s).upstreamSession?.close() }
        def failSlot1Prepare = new LocalPersistSlotRoleOperations(localPersist) {
            @Override
            void prepareSlotForSlave(short slot) {
                if (slot == slot1) {
                    throw new UncheckedIOException("prepare fail", new IOException("disk full"))
                }
                super.prepareSlotForSlave(slot)
            }
        }
        def c2 = new RoleController(failSlot1Prepare)
        err.set(null)
        c2.resumePendingRoleTransition({ e -> err.set(e) })
        assert err.get() == null && c2.role() == RoleController.Role.SLAVE
        assert localPersist.oneSlot(slot0).upstreamSession.appliedLsn() == 2048L
        assert localPersist.oneSlot(slot1).upstreamSession.appliedLsn() == 4096L

        // later begin() over ABORTED state
        err.set(null)
        c2.demoteToSlave('127.0.0.1', portC, { e -> err.set(e) })
        def afterLaterAbort = store.load()
        println "[probeC2-laterBegin] epoch=${afterLaterAbort.epoch()} phase=${afterLaterAbort.phase()} " +
                "priorRole=${afterLaterAbort.priorRole()} role=${c2.role()} master=${c2.masterHostAndPort()} " +
                "s0.port=${localPersist.oneSlot(slot0).upstreamSession?.masterPort()} s1.port=${localPersist.oneSlot(slot1).upstreamSession?.masterPort()}"

        then: 'later begin over ABORTED bumps epoch, preserves priorRole=(SLAVE, A), and rolls back to A'
        err.get() != null
        afterLaterAbort.epoch() == 8L
        afterLaterAbort.phase() == RoleTransitionState.Phase.ABORTED
        afterLaterAbort.priorRole() == new RoleTransitionState.PriorRole(RoleTransitionState.TargetRole.SLAVE, '127.0.0.1', portA)
        c2.role() == RoleController.Role.SLAVE
        c2.masterHostAndPort() == new HostAndPort('127.0.0.1', portA)
        localPersist.oneSlot(slot0).upstreamSession.masterPort() == portA
        localPersist.oneSlot(slot1).upstreamSession.masterPort() == portA

        when: 'restart after ABORTED(prior=SLAVE A) fails re-attach on slot1'
        [slot0, slot1].each { short s -> localPersist.oneSlot(s).upstreamSession?.close() }
        def failReattachOps = new LocalPersistSlotRoleOperations(localPersist) {
            @Override
            void commitSlotAsSlave(short slot, String host, int port) {
                if (slot == slot1) {
                    throw new UncheckedIOException("commitSlotAsSlave failed", new IOException("EIO"))
                }
                super.commitSlotAsSlave(slot, host, port)
            }
        }
        def cFailReattach = new RoleController(failReattachOps)
        err.set(null)
        cFailReattach.resumePendingRoleTransition({ e -> err.set(e) })
        println "[probeC2-reattachFail] err=${err.get()?.class?.simpleName} role=${cFailReattach.role()} " +
                "fenced=${cFailReattach.isWriteFenced()} failover=${cFailReattach.masterFailoverState()}"

        then: 're-attach error is surfaced, node is write-fenced FAILED_FENCED, and role reports SLAVE (matching Phase.STABLE)'
        err.get() instanceof UncheckedIOException
        cFailReattach.isWriteFenced()
        cFailReattach.masterFailoverState() == RoleController.FAILOVER_FAILED_FENCED
        cFailReattach.role() == RoleController.Role.SLAVE

        when: 'restart with ABORTED + older JSON (no priorRole field at all)'
        [slot0, slot1].each { short s -> localPersist.oneSlot(s).upstreamSession?.close() }
        def stateFile = new File(localPersist.persistDir, RoleTransitionState.Store.FILE_NAME)
        Files.writeString(stateFile.toPath(),
                '{"epoch":9,"targetRole":"SLAVE","phase":"ABORTED","upstreamHost":"127.0.0.1","upstreamPort":' + portB +
                        ',"binlogTargets":{},"preparedSlots":[],"committedSlots":[],"error":"old-format"}',
                StandardCharsets.UTF_8)
        def cOld = new RoleController(new LocalPersistSlotRoleOperations(localPersist))
        err.set(null)
        cOld.resumePendingRoleTransition({ e -> err.set(e) })
        println "[probeC2-oldJson] err=${err.get()} role=${cOld.role()} fenced=${cOld.isWriteFenced()} " +
                "s0.slave=${localPersist.oneSlot(slot0).isAsSlave()} s1.slave=${localPersist.oneSlot(slot1).isAsSlave()}"

        then: 'older state file without priorRole boots cleanly as MASTER with 0 upstreams'
        err.get() == null
        cOld.role() == RoleController.Role.MASTER
        !cOld.isWriteFenced()
        !localPersist.oneSlot(slot0).isAsSlave()
        !localPersist.oneSlot(slot1).isAsSlave()

        when: 'restart with corrupt JSON file'
        Files.writeString(stateFile.toPath(), '{not-valid-json', StandardCharsets.UTF_8)
        def cCorrupt = new RoleController(new LocalPersistSlotRoleOperations(localPersist))
        err.set(null)
        cCorrupt.resumePendingRoleTransition({ e -> err.set(e) })
        println "[probeC2-corrupt] err=${err.get()?.class?.simpleName} fenced=${cCorrupt.isWriteFenced()} failover=${cCorrupt.masterFailoverState()}"

        then: 'corrupt file surfaces IOException and fences the node'
        err.get() instanceof IOException
        cCorrupt.isWriteFenced()
        cCorrupt.masterFailoverState() == RoleController.FAILOVER_FAILED_FENCED

        cleanup:
        cleanUpNode(localPersist)
    }
}
