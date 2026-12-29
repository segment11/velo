package io.velo

import spock.lang.Specification

import io.velo.command.SGroup
import io.velo.persist.LocalPersist
import io.velo.type.RedisHashKeys

/**
 * A cross-slot write through a {@code save*} {@code ShardContext} overload must <b>return</b> the
 * destination slot's binlog head LSN so the origin worker can attribute it. The client socket still
 * travels inside {@link ShardOpts} (the blocking wake-ups attribute to the waiter's socket through
 * it), but no slot worker writes the per-slot {@code WAIT} table any more — the net worker owns it.
 */
class CrossSlotLsnTest extends Specification {

    MultiWorkerTestHarness harness

    def setup() {
        harness = new MultiWorkerTestHarness(2, (short) 4)
    }

    def cleanup() {
        harness?.stop()
    }

    def 'test cross slot store returns the destination slot lsn'() {
        given: 'a real slot owner with binlog on, and a client socket carrying VeloUserDataInSocket'
        def localPersist = LocalPersist.instance
        def sock = SocketInspectorTest.mockTcpSocket()
        // pick a destination key on worker 1 (odd slot) and write from worker 0, so the store crosses a worker
        def dstKey = (1..200).collect { 'lsn-dst-' + it }.find { BaseCommand.slot(it, 4).slot() % 2 == 1 }
        def dstS = BaseCommand.slot(dstKey, 4 as short)
        def oneSlot = localPersist.oneSlot(dstS.slot())
        harness.runOnWorker(1) { oneSlot.dynConfig.setBinlogOn(true) }

        when: 'a set is stored on the destination slot through the ShardContext overload, on its owner'
        def rhk = new RedisHashKeys()
        rhk.add('m1')
        def group = new SGroup(null, null, null)
        group.from(BaseCommand.mockAGroup((byte) 0, (byte) 2, (short) 4))
        group.socket = sock
        def lsn = harness.runOnWorker(dstS.slot() % 2) {
            def ctx = ShardContext.of(localPersist.oneSlot(dstS.slot()), group.servicesSnapshot())
            SGroup.saveRedisSet(rhk, dstS, ctx, ShardOpts.of(group), DictMap.instance)
        }

        then: 'the twin returns the destination slot LSN'
        lsn != null
        lsn > 0L
        lsn == oneSlot.seqBinlog.headLsn()
        and: 'a slot worker no longer writes the client table'
        SocketInspector.createUserDataIfNotSet(sock).getLastLsnBySlot().isEmpty()
        and: 'the socket still travels inside ShardOpts'
        ShardOpts.of(group).socket() == sock
    }
}
