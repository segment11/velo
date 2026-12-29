package io.velo.repl.v2

import io.activej.eventloop.Eventloop
import spock.lang.Specification

import java.io.File
import java.io.IOException
import java.io.UncheckedIOException
import java.nio.file.Files
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference

import io.velo.HostAndPort
import io.velo.persist.Consts
import io.velo.persist.LocalPersist
import io.velo.persist.LocalPersistTest
import io.velo.repl.RoleTransitionState

/**
 * Bug 101 stage 5 re-review probes (AI agent 2) for the 101.4 / 101.5 fixes. TEMPORARY — archived next to the evidence log.
 * Fixture copied from LocalPersistSlotRoleOperationsTest (real 2-slot LocalPersist + production slot role operations + durable Store).
 */
class Bug101RereviewRoleProbeTempSpec extends Specification {
    final short slot0 = 0
    final short slot1 = 1

    private LocalPersist prepareTwoSlotNode() {
        LocalPersistTest.prepareLocalPersist((byte) 1, (short) 2)
        LocalPersist localPersist = LocalPersist.instance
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

    private static File blockSlot1DynConfigTmp() {
        def tmpDir = new File(new File(Consts.persistDir, 'slot-1'), 'dyn-config.json.tmp')
        Files.createDirectories(tmpDir.toPath())
        new File(tmpDir, 'keep').text = 'x'
        return tmpDir
    }

    private static void unblock(File tmpDir) {
        new File(tmpDir, 'keep').delete()
        Files.deleteIfExists(tmpDir.toPath())
    }

    private static String flags(LocalPersist lp, short s) {
        def os = lp.oneSlot(s)
        return "slot$s[readonly=${os.isReadonly()}, canRead=${os.isCanRead()}, binlogOn=${os.dynConfig.isBinlogOn()}, asSlave=${os.isAsSlave()}, " +
                "port=${os.upstreamSession == null ? null : os.upstreamSession.masterPort()}, needsPromotion=${os.upstreamSession != null || os.isReadonly() || !os.isCanRead()}]"
    }

    private void cleanUpNode(LocalPersist localPersist) {
        for (short s : [slot0, slot1] as short[]) {
            localPersist.oneSlot(s).cleanUp()
        }
        Consts.persistDir.deleteDir()
    }

    def 'probe R1: a failed rollback fences, survives a restart fenced, and a retry after the fault clears converges'() {
        given: 'a 2-slot slave of A with slot 1 in dual-role state (binlog on) and its dyn-config.json.tmp blocked'
        LocalPersist localPersist = prepareTwoSlotNode()
        RoleController controller1 = new RoleController(new LocalPersistSlotRoleOperations(localPersist))
        AtomicReference<Exception> err = new AtomicReference<Exception>()
        int portA = freeClosedPort()
        int portB = freeClosedPort()
        controller1.demoteToSlave('127.0.0.1', portA, { Exception e -> err.set(e) })
        assert err.get() == null
        localPersist.oneSlot(slot1).getDynConfig().setBinlogOn(true)
        File tmpDir = blockSlot1DynConfigTmp()

        when: 'REPLICAOF B: prepareSlotForSlave(1) hits the real disk fault and the rollback of slot 1 hits it too'
        err.set(null)
        controller1.demoteToSlave('127.0.0.1', portB, { Exception e -> err.set(e) })
        String afterFailedRollback = "phase=${controller1.currentTransitionState().phase()} fenced=${controller1.isWriteFenced()} failover=${controller1.masterFailoverState()} " +
                "role=${controller1.role()} suppressed=${err.get()?.getSuppressed()?.collect { it.getMessage() }} ${flags(localPersist, slot0)} ${flags(localPersist, slot1)}"

        then: 'FAILED_FENCED with the rollback error attached; the node is fenced, no slot is left silently unhealthy'
        controller1.currentTransitionState().phase() == RoleTransitionState.Phase.FAILED_FENCED
        controller1.isWriteFenced()
        err.get() != null && err.get().getSuppressed().any { it.getMessage()?.contains('rollbackSlotOnAbort failed for slot=1') }

        when: 'the fault clears and the process restarts'
        unblock(tmpDir)
        for (short s : [slot0, slot1] as short[]) {
            localPersist.oneSlot(s).upstreamSession?.close()
        }
        RoleController controller2 = new RoleController(new LocalPersistSlotRoleOperations(localPersist))
        err.set(null)
        controller2.resumePendingRoleTransition({ Exception e -> err.set(e) })
        String afterRestart = "phase=${controller2.currentTransitionState().phase()} fenced=${controller2.isWriteFenced()} failover=${controller2.masterFailoverState()} " +
                "role=${controller2.role()} err=${err.get()?.getMessage()?.take(60)} ${flags(localPersist, slot0)} ${flags(localPersist, slot1)}"

        then: 'it boots fenced with the FAILED_FENCED error surfaced to the callback'
        controller2.isWriteFenced()
        controller2.masterFailoverState() == RoleController.FAILOVER_FAILED_FENCED
        err.get() != null

        when: 'the operator re-issues REPLICAOF B (no force)'
        err.set(null)
        controller2.demoteToSlave('127.0.0.1', portB, { Exception e -> err.set(e) })

        then: 'the transition converges: STABLE, unfenced, both slots slaves of B'
        err.get() == null
        controller2.currentTransitionState().phase() == RoleTransitionState.Phase.STABLE
        !controller2.isWriteFenced()
        localPersist.oneSlot(slot0).isAsSlave() && localPersist.oneSlot(slot0).upstreamSession.masterPort() == portB
        localPersist.oneSlot(slot1).isAsSlave() && localPersist.oneSlot(slot1).upstreamSession.masterPort() == portB
        println "[probeR1] after failed rollback: $afterFailedRollback"
        println "[probeR1] after restart:         $afterRestart"
        println "[probeR1] after retry:           phase=${controller2.currentTransitionState().phase()} fenced=${controller2.isWriteFenced()} ${flags(localPersist, slot0)} ${flags(localPersist, slot1)}"

        cleanup:
        unblock(tmpDir)
        cleanUpNode(localPersist)
    }

    def 'probe R2: live abort with the prepare failure on the FIRST slot rolls back both slots'() {
        given: 'a 2-slot slave of A with an injected prepare failure armed on slot 0'
        LocalPersist localPersist = prepareTwoSlotNode()
        AtomicBoolean failOn0 = new AtomicBoolean(false)
        def ops = new LocalPersistSlotRoleOperations(localPersist) {
            @Override
            void prepareSlotForSlave(short slot) {
                if (slot == slot0 && failOn0.get()) {
                    super.prepareSlotForSlave(slot)
                    throw new UncheckedIOException("after a full partial prepare, slot=" + slot, new IOException("disk full"))
                }
                super.prepareSlotForSlave(slot)
            }
        }
        RoleController controller = new RoleController(ops)
        AtomicReference<Exception> err = new AtomicReference<Exception>()
        int portA = freeClosedPort()
        int portB = freeClosedPort()
        controller.demoteToSlave('127.0.0.1', portA, { Exception e -> err.set(e) })
        assert err.get() == null

        when: 'REPLICAOF B: slot 0 prepares then throws, slot 1 prepares fine'
        failOn0.set(true)
        err.set(null)
        controller.demoteToSlave('127.0.0.1', portB, { Exception e -> err.set(e) })

        then: 'ABORTED, unfenced, both slots re-attached to A; the failing slot is in preparedSlots? no'
        err.get() != null
        controller.currentTransitionState().phase() == RoleTransitionState.Phase.ABORTED
        !controller.isWriteFenced()
        !controller.currentTransitionState().preparedSlots().contains(slot0)
        controller.currentTransitionState().preparedSlots().contains(slot1)
        localPersist.oneSlot(slot0).isAsSlave() && localPersist.oneSlot(slot0).upstreamSession.masterPort() == portA
        localPersist.oneSlot(slot1).isAsSlave() && localPersist.oneSlot(slot1).upstreamSession.masterPort() == portA
        println "[probeR2] phase=${controller.currentTransitionState().phase()} preparedSlots=${controller.currentTransitionState().preparedSlots()} ${flags(localPersist, slot0)} ${flags(localPersist, slot1)}"

        cleanup:
        cleanUpNode(localPersist)
    }

    def 'probe R3: crash windows on the startup path — (#label)'() {
        given: 'a 2-slot node and the on-disk state the crash leaves'
        LocalPersist localPersist = prepareTwoSlotNode()
        int portA = freeClosedPort()
        int portB = freeClosedPort()
        def s0 = localPersist.oneSlot(slot0)
        def s1 = localPersist.oneSlot(slot1)
        RoleTransitionState.PriorRole prior = null
        RoleTransitionState.TargetRole target = RoleTransitionState.TargetRole.SLAVE
        short[] prepared = [] as short[]
        String upstreamHost = '127.0.0.1'
        int upstreamPort = portB
        switch (label) {
            case 'PREPARING demotion, prior MASTER, slot 1 mutated but unrecorded':
                s1.setReadonly(true)
                s1.setCanRead(false)
                prepared = [slot0] as short[]
                prior = new RoleTransitionState.PriorRole(RoleTransitionState.TargetRole.MASTER, '', 0)
                break
            case 'PREPARING demotion, older JSON without priorRole, slot 0 mutated but unrecorded':
                s0.setReadonly(true)
                s0.setCanRead(false)
                s1.setReadonly(true)
                s1.setCanRead(false)
                s1.dynConfig.setBinlogOn(false)
                prepared = [slot1] as short[]
                break
            case 'PREPARING retarget, prior SLAVE(A), crash before any slot was recorded':
                s0.setReadonly(true)
                s1.setReadonly(true)
                prior = new RoleTransitionState.PriorRole(RoleTransitionState.TargetRole.SLAVE, '127.0.0.1', portA)
                break
            case 'PREPARING promotion, prior MASTER, slot 1 recorded, slot 0 readonly but unrecorded':
                target = RoleTransitionState.TargetRole.MASTER
                upstreamHost = ''
                upstreamPort = 0
                s1.setReadonly(true)
                s0.setReadonly(true)
                prepared = [slot1] as short[]
                prior = new RoleTransitionState.PriorRole(RoleTransitionState.TargetRole.MASTER, '', 0)
                break
        }
        def store = new RoleTransitionState.Store(localPersist.persistDir)
        def state = RoleTransitionState.begin(9L, target, upstreamHost, upstreamPort, [:], prior)
        for (short p : prepared) {
            state = state.withPreparedSlot(p)
        }
        store.save(state)
        String before = "${flags(localPersist, slot0)} ${flags(localPersist, slot1)}"

        when: 'the node restarts and resumes the pending transition'
        RoleController controller = new RoleController(new LocalPersistSlotRoleOperations(localPersist))
        AtomicReference<Exception> err = new AtomicReference<Exception>()
        controller.resumePendingRoleTransition({ Exception e -> err.set(e) })

        then: 'the outcome is recorded'
        String after = "phase=${controller.currentTransitionState().phase()} fenced=${controller.isWriteFenced()} role=${controller.role()} err=${err.get()} ${flags(localPersist, slot0)} ${flags(localPersist, slot1)}"
        println "[probeR3] $label\n  before restart: $before\n  after  restart: $after"
        err.get() == null
        !controller.isWriteFenced()
        controller.currentTransitionState().phase() == RoleTransitionState.Phase.ABORTED

        cleanup:
        cleanUpNode(localPersist)

        where:
        label << ['PREPARING demotion, prior MASTER, slot 1 mutated but unrecorded',
                  'PREPARING demotion, older JSON without priorRole, slot 0 mutated but unrecorded',
                  'PREPARING retarget, prior SLAVE(A), crash before any slot was recorded',
                  'PREPARING promotion, prior MASTER, slot 1 recorded, slot 0 readonly but unrecorded']
    }

    def 'probe R4: rolling back ALL slots also restores binlogOn on an untouched slot whose configured value was off'() {
        given: 'a 2-slot MASTER node; slot 0 runs with binlog off by config (the persist-config default), slot 1 with binlog on; an interrupted demotion recorded slot 1 only'
        LocalPersist localPersist = prepareTwoSlotNode()
        def s0 = localPersist.oneSlot(slot0)
        def s1 = localPersist.oneSlot(slot1)
        s0.dynConfig.setBinlogOn(false)
        s1.dynConfig.setBinlogOn(true)
        s1.setReadonly(true)
        s1.setCanRead(false)
        s1.dynConfig.setBinlogOn(false)
        def store = new RoleTransitionState.Store(localPersist.persistDir)
        store.save(RoleTransitionState.begin(11L, RoleTransitionState.TargetRole.SLAVE, '127.0.0.1', freeClosedPort(), [:],
                new RoleTransitionState.PriorRole(RoleTransitionState.TargetRole.MASTER, '', 0)).withPreparedSlot(slot1))
        String before = "${flags(localPersist, slot0)} ${flags(localPersist, slot1)}"

        when: 'the node restarts'
        RoleController controller = new RoleController(new LocalPersistSlotRoleOperations(localPersist))
        AtomicReference<Exception> err = new AtomicReference<Exception>()
        controller.resumePendingRoleTransition({ Exception e -> err.set(e) })

        then: 'both slots are writable masters again — and the untouched slot 0 now has binlog on'
        err.get() == null
        !s1.isReadonly() && s1.isCanRead() && s1.dynConfig.isBinlogOn()
        s0.dynConfig.isBinlogOn()
        println "[probeR4] before restart: $before\n  after  restart: ${flags(localPersist, slot0)} ${flags(localPersist, slot1)}"

        cleanup:
        cleanUpNode(localPersist)
    }
}
