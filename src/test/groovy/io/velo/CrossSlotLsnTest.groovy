package io.velo

import io.velo.command.SGroup
import io.velo.persist.LocalPersist
import io.velo.type.RedisHashKeys
import spock.lang.Specification

/**
 * A cross-slot write through a {@code save*} {@code ShardContext} overload must advance the
 * destination slot's LSN in the requesting client's {@link VeloUserDataInSocket} — the table
 * {@code WAIT} iterates. The socket travels inside {@link ShardOpts}; dropping it silently stops
 * cross-slot writes from counting toward WAIT.
 */
class CrossSlotLsnTest extends Specification {

    MultiWorkerTestHarness harness

    def setup() {
        harness = new MultiWorkerTestHarness(2, (short) 4)
    }

    def cleanup() {
        harness?.stop()
    }

    def 'test cross slot store records the destination slot lsn'() {
        given: 'a real slot owner with binlog on, and a client socket carrying VeloUserDataInSocket'
        def localPersist = LocalPersist.instance
        def sock = SocketInspectorTest.mockTcpSocket()
        def userData = SocketInspector.createUserDataIfNotSet(sock)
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
        harness.runOnWorker(dstS.slot() % 2) {
            def ctx = ShardContext.of(localPersist.oneSlot(dstS.slot()), group.servicesSnapshot())
            SGroup.saveRedisSet(rhk, dstS, ctx, ShardOpts.of(group), DictMap.instance)
        }

        then: 'the destination slot LSN advanced in the client socket table'
        def lsn = userData.lastLsnBySlot[dstS.slot()]
        lsn != null
        lsn > 0L
        lsn == oneSlot.seqBinlog.headLsn()
        and: 'only the destination slot was recorded'
        userData.lastLsnBySlot.keySet() == [dstS.slot()] as Set
    }
}
