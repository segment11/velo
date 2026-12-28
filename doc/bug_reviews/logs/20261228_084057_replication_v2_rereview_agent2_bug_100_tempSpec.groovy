package io.velo.repl.v2

import io.activej.eventloop.Eventloop
import io.velo.HostAndPort
import io.velo.persist.Consts
import io.velo.persist.LocalPersist
import io.velo.persist.LocalPersistTest
import io.velo.repl.RoleTransitionState
import spock.lang.Specification

import java.io.IOException
import java.io.UncheckedIOException
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference

/**
 * Temporary Stage-5 adversarial probe for bug 100.4 (7db9f27f).
 * Asserts the CURRENT behaviour at HEAD d5d3a043 to prove two gaps in 100.4's startup/restart recovery.
 */
class Bug100Stage5ProbeTempSpec extends Specification {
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

    def 'probe A: startup recovery of interrupted PREPARING on a 2-slot slave leaves unprepared slot0 with no upstream'() {
        given: 'a freshly booted 2-slot node after crashing in PREPARING/MASTER with preparedSlots=[1] and priorRole=(SLAVE, A)'
        def localPersist = prepareTwoSlotNode()
        int portA = freeClosedPort()
        // On a real restart, neither slot has an upstream session yet until resumePendingRoleTransition attaches them.
        // Slot 1 had been prepared before the crash (readonly=true, canRead=false); slot 0 was a slave on disk (readonly=true).
        localPersist.oneSlot(slot0).setReadonly(true)
        localPersist.oneSlot(slot1).setReadonly(true)
        def store = new RoleTransitionState.Store(localPersist.persistDir)
        def targets = new LinkedHashMap<Short, RoleTransitionState.BinlogTarget>()
        targets.put(slot0, new RoleTransitionState.BinlogTarget(0, 5001L))
        targets.put(slot1, new RoleTransitionState.BinlogTarget(0, 5002L))
        store.save(RoleTransitionState.begin(5L, RoleTransitionState.TargetRole.MASTER, '', 0, targets,
                new RoleTransitionState.PriorRole(RoleTransitionState.TargetRole.SLAVE, '127.0.0.1', portA))
                .withPreparedSlot(slot1))

        when: 'the node restarts and calls resumePendingRoleTransition'
        def controller = new RoleController(new LocalPersistSlotRoleOperations(localPersist))
        def err = new AtomicReference<Exception>()
        controller.resumePendingRoleTransition({ e -> err.set(e) })
        println "[probeA] role=${controller.role()} master=${controller.masterHostAndPort()} " +
                "slot0.isAsSlave=${localPersist.oneSlot(slot0).isAsSlave()} slot0.readonly=${localPersist.oneSlot(slot0).isReadonly()} " +
                "slot1.isAsSlave=${localPersist.oneSlot(slot1).isAsSlave()} slot1.readonly=${localPersist.oneSlot(slot1).isReadonly()}"

        then: 'controller reports SLAVE of A and slot1 is attached, but unprepared slot0 has NO upstream session'
        err.get() == null
        controller.role() == RoleController.Role.SLAVE
        controller.masterHostAndPort() == new HostAndPort('127.0.0.1', portA)
        localPersist.oneSlot(slot1).isAsSlave()
        localPersist.oneSlot(slot1).upstreamSession.masterPort() == portA
        !localPersist.oneSlot(slot0).isAsSlave()
        localPersist.oneSlot(slot0).upstreamSession == null

        cleanup:
        cleanUpNode(localPersist)
    }

    def 'probe B: any restart after an ABORTED transition on a slave forgets the slave role and boots as MASTER with no upstreams'() {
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
        controller1.demoteToSlave('127.0.0.1', portA, { e -> err.set(e) })
        assert err.get() == null && controller1.role() == RoleController.Role.SLAVE
        failPrepareOnSlot1.set(true)
        controller1.demoteToSlave('127.0.0.1', portB, { e -> err.set(e) })
        assert err.get() != null
        assert new RoleTransitionState.Store(localPersist.persistDir).load().phase() == RoleTransitionState.Phase.ABORTED
        // Simulate a clean process restart: close in-memory upstream sessions (onClosed nulls upstreamSession), keep persisted state
        [slot0, slot1].each { s ->
            def os = localPersist.oneSlot((short) s)
            os.upstreamSession?.close()
            assert !os.isAsSlave()
        }

        when: 'a fresh RoleController boots and calls resumePendingRoleTransition'
        def controller2 = new RoleController(new LocalPersistSlotRoleOperations(localPersist))
        err.set(null)
        controller2.resumePendingRoleTransition({ e -> err.set(e) })
        println "[probeB] after restart: phase=${controller2.currentTransitionState()?.phase()} " +
                "priorRole=${controller2.currentTransitionState()?.priorRole()} " +
                "role=${controller2.role()} master=${controller2.masterHostAndPort()} " +
                "slot0.isAsSlave=${localPersist.oneSlot(slot0).isAsSlave()} slot0.readonly=${localPersist.oneSlot(slot0).isReadonly()} " +
                "slot1.isAsSlave=${localPersist.oneSlot(slot1).isAsSlave()} slot1.readonly=${localPersist.oneSlot(slot1).isReadonly()}"

        then: 'RoleController forgets SLAVE A, boots as MASTER, and neither slot has an upstream while both remain readonly'
        err.get() == null
        controller2.currentTransitionState().phase() == RoleTransitionState.Phase.ABORTED
        controller2.role() == RoleController.Role.MASTER
        controller2.masterHostAndPort() == null
        !localPersist.oneSlot(slot0).isAsSlave()
        !localPersist.oneSlot(slot1).isAsSlave()
        localPersist.oneSlot(slot0).isReadonly()
        localPersist.oneSlot(slot1).isReadonly()

        cleanup:
        cleanUpNode(localPersist)
    }
}
