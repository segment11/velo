package io.velo.command

import java.lang.management.MemoryUsage

import spock.lang.Specification

import io.velo.BaseCommand
import io.velo.ConfForGlobal
import io.velo.ConfForSlot
import io.velo.MultiWorkerServer
import io.velo.MultiWorkerTestHarness
import io.velo.SocketInspector
import io.velo.monitor.RuntimeCpuCollector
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
import io.velo.reply.BulkReply

class InfoCommandTest extends Specification {
    def _InfoCommand = new InfoCommand()

    final short slot = 0

    def 'test parse slot'() {
        given:
        def data1 = new byte[1][]

        expect:
        _InfoCommand.parseSlots('info', data1, 1).size() == 1
    }

    def 'test handle'() {
        given:
        def data3 = new byte[3][]

        def iGroup = new IGroup('info', data3, null)
        iGroup.from(BaseCommand.mockAGroup())
        def infoCommand = new InfoCommand(iGroup)

        and:
        def localPersist = LocalPersist.instance
        LocalPersistTest.prepareLocalPersist()
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())

        and:
        MultiWorkerServer.STATIC_GLOBAL_V.socketInspector = new SocketInspector()

        when:
        def reply = infoCommand.handle()
        then:
        reply instanceof BulkReply

        when:
        data3[1] = 'server'.bytes
        data3[2] = 'keyspace'.bytes
        reply = infoCommand.handle()
        then:
        reply instanceof AsyncReply

        when:
        def data1 = new byte[1][]
        data1[0] = 'info'.bytes
        infoCommand.data = data1
        reply = infoCommand.handle()
        then:
        reply instanceof AsyncReply

        when: 'an unknown section returns the default content, not a bogus placeholder'
        def data2 = new byte[2][]
        data2[0] = 'info'.bytes
        data2[1] = 'zzz'.bytes
        infoCommand.data = data2
        reply = infoCommand.handle()
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString() == ''

        when: 'an empty section must not throw and returns default content'
        def data2Empty = new byte[2][]
        data2Empty[0] = 'info'.bytes
        data2Empty[1] = new byte[0]
        infoCommand.data = data2Empty
        reply = infoCommand.handle()
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString() == ''

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test server'() {
        given:
        def iGroup = new IGroup('info', null, null)
        iGroup.from(BaseCommand.mockAGroup())
        def infoCommand = new InfoCommand(iGroup)

        and:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())

        when:
        // 10 seconds ago
        MultiWorkerServer.UP_TIME = System.currentTimeMillis() - 1000 * 10
        def reply = infoCommand.execute('info server')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString().contains('uptime_in_seconds:10')

        when: 'in the cluster this node does not own the first to-client slot, so it has no first slot'
        def savedClusterEnabled = ConfForGlobal.clusterEnabled
        ConfForGlobal.clusterEnabled = true
        localPersist.multiShard.mySelfShard().multiSlotRange.list.clear()
        localPersist.multiShard.syncSnapshotForTest()
        def clusterReply = infoCommand.execute('info server')

        then: 'info server still answers, with the run id of the first initialized slot'
        localPersist.firstOneSlot() == null
        clusterReply instanceof BulkReply
        (clusterReply as BulkReply).asString().contains('run_id:' + localPersist.oneSlot(slot).masterUuid.toString().padLeft(40, '0'))

        when: 'no slot is initialized at all'
        localPersist.clearOneSlotsForTest()
        def noSlotReply = infoCommand.execute('info server')

        then: 'info server still answers, with a run id of zeros'
        noSlotReply instanceof BulkReply
        (noSlotReply as BulkReply).asString().contains('run_id:' + '0' * 40)

        cleanup:
        ConfForGlobal.clusterEnabled = savedClusterEnabled
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test clients'() {
        given:
        def iGroup = new IGroup('info', null, null)
        iGroup.from(BaseCommand.mockAGroup())
        def infoCommand = new InfoCommand(iGroup)

        and:
        MultiWorkerServer.STATIC_GLOBAL_V.socketInspector = new SocketInspector()

        when:
        def reply = infoCommand.execute('info clients')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString().contains('connected_clients:')

        when: 'a blocked sorted set client is counted'
        BlockingZSet.clearBlockingZSetPromisesForAllKeys()
        def zsetWaiter = new BlockingZSet.PromiseWithMinOrMaxAndCreatedTime(new AsyncReply(), null, true,
                System.currentTimeMillis(), 0)
        BlockingZSet.addOne('info-blocked-zset', zsetWaiter)
        def zsetReply = infoCommand.execute('info clients')
        then:
        (zsetReply as BulkReply).asString().contains("blocked_clients:${BlockingList.blockingClientCount() + BlockingZSet.blockingClientCount()}")
        (zsetReply as BulkReply).asString().contains("total_blocking_keys:${BlockingList.blockingKeyCount() + BlockingZSet.blockingKeyCount()}")

        cleanup:
        BlockingZSet.clearBlockingZSetPromisesForAllKeys()
    }

    def 'test memory'() {
        given:
        def iGroup = new IGroup('info', null, null)
        iGroup.from(BaseCommand.mockAGroup())
        def infoCommand = new InfoCommand(iGroup)

        when:
        def reply = infoCommand.execute('info memory')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString().contains('total_system_memory:')
    }

    def 'test memory handles undefined (-1) max without corrupting totals'() {
        given: 'non-heap max is -1 (the JVM "undefined" sentinel), as is common'
        def heap = new MemoryUsage(0L, 1000L, 5000L, 10000L)
        def nonHeap = new MemoryUsage(0L, 500L, 2000L, -1L)

        when:
        def lines = InfoCommand.memory(heap, nonHeap).split('\n')

        then: 'the -1 sentinel must not subtract from the heap max'
        lines.find { it.trim().startsWith('used_memory_peak:') }.trim() == 'used_memory_peak:10000'
        lines.find { it.trim().startsWith('maxmemory:') }.trim() == 'maxmemory:10000'

        when: 'both maxes are undefined (-1)'
        def heapUndef = new MemoryUsage(0L, 1000L, 5000L, -1L)
        def nonHeapUndef = new MemoryUsage(0L, 500L, 2000L, -1L)
        lines = InfoCommand.memory(heapUndef, nonHeapUndef).split('\n')
        def peakPercLine = lines.find { it.trim().startsWith('used_memory_peak_perc:') }.trim()

        then: 'totals are non-negative and percent never divides by zero / goes negative'
        lines.find { it.trim().startsWith('used_memory_peak:') }.trim() == 'used_memory_peak:0'
        !peakPercLine.startsWith('used_memory_peak_perc:-')
    }

    def 'test replication'() {
        given:
        def data2 = new byte[2][]
        data2[0] = 'info'.bytes
        data2[1] = 'replication'.bytes

        def iGroup = new IGroup('info', data2, null)
        iGroup.from(BaseCommand.mockAGroup())
        def infoCommand = new InfoCommand(iGroup)

        and:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)
        def bucketsPerSlot = ConfForSlot.global.confBucket.bucketsPerSlot

        when:
        def reply = infoCommand.handle()
        def lines = ClusterxCommandTest.infoToLines(reply)
        then:
        lines.find { it.contains('role:master') } != null
        lines.find { it.contains('master_host:') } != null
        lines.find { it.contains('master_port:') } != null
        lines.find { it.contains('connected_slaves:0') } != null

        when: 'as slave with active upstream session'
        DownstreamRegistry.TimerScheduler noOpTimer = { long d, Runnable r -> ({ -> } as DownstreamRegistry.Cancellable) }
        oneSlot.setUpstreamSession(new UpstreamSession(
                oneSlot, (short) 1, 'localhost', 7379, 'localhost:7380',
                Stub(UpstreamTransport), Stub(UpstreamSession.CheckpointStore), noOpTimer) {
            @Override
            UpstreamSession.State state() { UpstreamSession.State.STREAMING }

            @Override
            long appliedLsn() { 1024L }

            @Override
            long lastMasterHeadLsn() { 1024L }

            @Override
            long replId() { 42L }
        })
        reply = infoCommand.handle()
        lines = ClusterxCommandTest.infoToLines(reply)
        then:
        lines.find { it.contains('role:slave') } != null
        lines.find { it.contains('master_link_status:up') } != null
        lines.find { it.contains('connected_slaves:0') } != null
        lines.find { it.contains('master_repl_offset:1024') } != null
        lines.find { it.contains('slave_repl_offset:1024') } != null

        when: 'as master with 1 connected downstream replica and binlog records'
        oneSlot.setUpstreamSession(null)
        oneSlot.seqBinlog.append(new BinlogPayloadCodec.UpdateSeqPayload(1L, 0L).toRecord())
        def replId = oneSlot.seqBinlog.replId()
        def headLsn = oneSlot.seqBinlog.headLsn()
        oneSlot.downstreamRegistry.handleHello(11L,
                new ReplPayloads.HelloPayload((short) 1, bucketsPerSlot, 'localhost:7380', replId, headLsn))
        reply = infoCommand.handle()
        lines = ClusterxCommandTest.infoToLines(reply)
        then:
        lines.find { it.contains('role:master') } != null
        lines.find { it.contains('connected_slaves:1') } != null
        lines.find { it.contains("master_repl_offset:${headLsn}") } != null
        lines.find { it.contains("slave0:ip=localhost,port=7380,state=online,offset=${headLsn}") } != null

        when: 'sentinel-grade: a healthy master with NO replicas must NOT report master_repl_offset:-1'
        oneSlot.downstreamRegistry.closeAll()
        reply = infoCommand.handle()
        lines = ClusterxCommandTest.infoToLines(reply)
        then:
        lines.find { it.contains('master_repl_offset:-1') } == null
        lines.find { it.contains('connected_slaves:0') } != null

        when: 'sentinel-grade: master_host/port follow replicaAnnounceIp/Port when configured'
        ConfForGlobal.replicaAnnounceIp = '127.0.0.1'
        ConfForGlobal.replicaAnnouncePort = 9999
        reply = infoCommand.handle()
        lines = ClusterxCommandTest.infoToLines(reply)
        then:
        lines.find { it.contains('master_host:127.0.0.1') } != null
        lines.find { it.contains('master_port:9999') } != null

        when: 'sentinel-grade: failover state surfaces from RoleController'
        RoleController.instance.setMasterFailoverState(RoleController.FAILOVER_PROMOTION_IN_PROGRESS)
        reply = infoCommand.handle()
        lines = ClusterxCommandTest.infoToLines(reply)
        then:
        lines.find { it.contains('master_failover_state:promotion-in-progress') } != null

        cleanup:
        ConfForGlobal.replicaAnnounceIp = null
        ConfForGlobal.replicaAnnouncePort = 0
        RoleController.resetForTest()
        oneSlot.setUpstreamSession(null)
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test replication emits a slaveN line for every connected replica'() {
        given:
        def data2 = new byte[2][]
        data2[0] = 'info'.bytes
        data2[1] = 'replication'.bytes

        def iGroup = new IGroup('info', data2, null)
        iGroup.from(BaseCommand.mockAGroup())
        def infoCommand = new InfoCommand(iGroup)

        and:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)
        def bucketsPerSlot = ConfForSlot.global.confBucket.bucketsPerSlot

        when: 'three replicas are attached while acting as master'
        oneSlot.downstreamRegistry.handleHello(11L,
                new ReplPayloads.HelloPayload((short) 1, bucketsPerSlot, 'localhost:7380', 0L, 0L))
        oneSlot.downstreamRegistry.handleHello(12L,
                new ReplPayloads.HelloPayload((short) 1, bucketsPerSlot, 'localhost:7381', 0L, 0L))
        oneSlot.downstreamRegistry.handleHello(13L,
                new ReplPayloads.HelloPayload((short) 1, bucketsPerSlot, 'localhost:7382', 0L, 0L))
        def reply = infoCommand.handle()
        def lines = ClusterxCommandTest.infoToLines(reply)

        then: 'connected_slaves and the number of slaveN lines must agree'
        lines.find { it.contains('connected_slaves:3') } != null
        lines.find { it.contains('slave0:') } != null
        lines.find { it.contains('slave1:') } != null
        lines.find { it.contains('slave2:') } != null

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test cpu'() {
        given:
        def iGroup = new IGroup('info', null, null)
        iGroup.from(BaseCommand.mockAGroup())
        def infoCommand = new InfoCommand(iGroup)

        when:
        def reply = infoCommand.execute('info cpu')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString().contains('used_cpu_sys:')

        cleanup:
        RuntimeCpuCollector.close()
    }

    def 'test cluster'() {
        given:
        def iGroup = new IGroup('info', null, null)
        iGroup.from(BaseCommand.mockAGroup())
        def infoCommand = new InfoCommand(iGroup)

        when:
        def reply = infoCommand.execute('info cluster')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString().contains('cluster_enabled:')

    }

    def 'test keyspace'() {
        given:
        def iGroup = new IGroup('info', null, null)
        iGroup.from(BaseCommand.mockAGroup())
        def infoCommand = new InfoCommand(iGroup)

        and:
        def localPersist = LocalPersist.instance
        LocalPersistTest.prepareLocalPersist()
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())

        when:
        def reply = infoCommand.execute('info keyspace')
        then:
        reply instanceof AsyncReply
        def keyspaceResult = (reply as AsyncReply).future.getNow(null)
        keyspaceResult instanceof BulkReply
        (keyspaceResult as BulkReply).asString().contains('keys=0')

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test info command runs on two bound workers'() {
        given: 'a fresh 2-worker harness'
        def harness = new MultiWorkerTestHarness(2, (short) 4)
        def localPersist = LocalPersist.instance
        harness.assertEverySlotBound()
        def info = new InfoCommand()

        when: 'info keyspace fans out to every slot owner from worker 0'
        def k0 = harness.keyForWorker(0, 'info')
        def k1 = harness.keyForWorker(1, 'info')
        harness.seedString(k0, 'v0')
        harness.seedString(k1, 'v1')
        def before = MultiWorkerTestHarness.handoffCount()
        def reply = MultiWorkerTestHarness.awaitReply(
                harness.runOnWorker(0) { info.execute('info') })

        then: 'the reply type and value are exact'
        reply instanceof BulkReply
        (reply as BulkReply).asString().contains('db0:keys=2')

        and: 'a cross-slot SlotHub hand-off really was dispatched'
        MultiWorkerTestHarness.handoffCount() > before

        and: 'the two slot owners are on pairwise distinct threads'
        harness.owners.collect { it.ownerThreadId() }.toSet().size() == 2

        cleanup:
        harness.stop()
    }

    def 'test info replication succeeds when current thread owns no initialized slot'() {
        given: 'a 2-slot persist where no slot is owned by the current thread (simulating worker 0 on a non-slot-0 cluster shard)'
        def localPersist = LocalPersist.instance
        LocalPersistTest.prepareLocalPersist((byte) 1, (short) 2)
        long otherTid = Thread.currentThread().threadId() + 99999L
        localPersist.fixSlotThreadId((short) 0, otherTid)
        localPersist.fixSlotThreadId((short) 1, otherTid)

        def iGroup = new IGroup('info', null, null)
        iGroup.from(BaseCommand.mockAGroup())
        def infoCommand = new InfoCommand(iGroup)

        when: 'INFO replication is executed on a thread owning no slots'
        def replReply = infoCommand.execute('info replication')

        then: 'it returns the replication section without throwing IllegalStateException'
        replReply instanceof BulkReply
        def replStr = (replReply as BulkReply).asString()
        replStr.contains('# Replication')
        replStr.contains('role:master')

        when: 'cluster mode is enabled and firstOneSlot() returns null (fallback to initializedOneSlots)'
        def prevCluster = io.velo.ConfForGlobal.clusterEnabled
        io.velo.ConfForGlobal.clusterEnabled = true
        assert localPersist.firstOneSlot() == null
        def clusterReplReply = infoCommand.execute('info replication')

        then: 'it falls back to initializedOneSlots() and still returns valid replication info'
        clusterReplReply instanceof BulkReply
        (clusterReplReply as BulkReply).asString().contains('role:master')

        cleanup:
        io.velo.ConfForGlobal.clusterEnabled = prevCluster
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }
}
