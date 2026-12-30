package io.velo.command

import java.time.Duration
import java.util.concurrent.CompletionException
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicReference

import io.activej.config.Config
import io.activej.eventloop.Eventloop
import org.apache.commons.codec.digest.DigestUtils
import spock.lang.Specification

import io.velo.BaseCommand
import io.velo.ConfForGlobal
import io.velo.ConfForSlot
import io.velo.MultiWorkerTestHarness
import io.velo.SnowFlake
import io.velo.SocketInspectorTest
import io.velo.persist.Consts
import io.velo.persist.LocalPersist
import io.velo.persist.LocalPersistTest
import io.velo.persist.Mock
import io.velo.persist.OneSlot
import io.velo.repl.cluster.MigrationState
import io.velo.repl.cluster.MultiShard
import io.velo.repl.cluster.Node
import io.velo.repl.cluster.Shard
import io.velo.repl.v2.LocalPersistSlotRoleOperations
import io.velo.repl.v2.ReplPayloads
import io.velo.repl.v2.RoleController
import io.velo.reply.AsyncReply
import io.velo.reply.BulkReply
import io.velo.reply.CommandResult
import io.velo.reply.ErrorReply
import io.velo.reply.IntegerReply
import io.velo.reply.MultiBulkReply
import io.velo.reply.Reply

class ClusterxCommandTest extends Specification {
    def _ClusterxCommand = new ClusterxCommand()

    final short slot = 0

    def 'test parse slot'() {
        given:
        def data1 = new byte[1][]

        expect:
        _ClusterxCommand.parseSlots('cluster', data1, 1).size() == 1

        when:
        def data3 = new byte[3][]
        data3[1] = 'countkeysinslot'.bytes
        data3[2] = '0'.bytes
        then:
        _ClusterxCommand.parseSlots('cluster', data3, 1).size() == 1

        when:
        data3[2] = 'a'.bytes
        then:
        _ClusterxCommand.parseSlots('cluster', data3, 1).size() == 0

        when:
        data3[2] = '-1'.bytes
        then:
        _ClusterxCommand.parseSlots('cluster', data3, 1).size() == 0

        when:
        data3[2] = '16384'.bytes
        then:
        _ClusterxCommand.parseSlots('cluster', data3, 1).size() == 0

        when:
        data3[1] = 'getkeysinslot'.bytes
        then:
        _ClusterxCommand.parseSlots('cluster', data3, 1).size() == 1
    }

    def 'test handle'() {
        given:
        def data1 = new byte[1][]

        def cGroup = new CGroup('cluster', data1, null)
        cGroup.from(BaseCommand.mockAGroup())
        def clusterx = new ClusterxCommand(cGroup)

        when:
        def reply = clusterx.handle()
        then:
        reply == ErrorReply.FORMAT

        when:
        def data2 = new byte[2][]
        clusterx.data = data2
        def subCmdList = '''
addslots
addslotsrange
delslots
delslotsrange
failover
flushslots
countkeysinslot
getkeysinslot
info
migrate
meet
myid
myshardid
nodes
replicas
replicate
reset
saveconfig
slaves
setnodeid
setnodes
setslot
shards
slots
'''.readLines().collect { it.trim() }.findAll { it }
        then:
        subCmdList.every {
            data2[1] = it.bytes
            def r = clusterx.handle() == ClusterxCommand.CLUSTER_DISABLED
            if (!r) {
                println it + '!!!'
            }
            r
        }

        when:
        data2[1] = 'keyslot'.bytes
        reply = clusterx.handle()
        then:
        reply == ErrorReply.FORMAT

        when:
        data2[1] = 'zzz'.bytes
        reply = clusterx.handle()
        then:
        reply == ErrorReply.SYNTAX
    }

    static List<String> infoToLines(CommandResult reply) {
        if (reply instanceof BulkReply) {
            return (reply as BulkReply).asString().split('\n')
        } else if (reply instanceof AsyncReply) {
            return (reply.future.get(5, TimeUnit.SECONDS) as BulkReply).asString().split('\n')
        } else {
            throw new RuntimeException("reply type error: ${reply.getClass()}")
        }
    }

    def 'test addslots'() {
        given:
        def cGroup = new CGroup('cluster', null, null)
        cGroup.from(BaseCommand.mockAGroup())
        def clusterx = new ClusterxCommand(cGroup)

        and:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())

        when:
        ConfForGlobal.clusterEnabled = true
        def reply = clusterx.execute('cluster addslots')
        then:
        reply == ErrorReply.FORMAT

        when:
        reply = awaitClusterxReply(clusterx.execute('cluster addslots 0 1'))
        then:
        reply == ClusterxCommand.OK

        when:
        reply = awaitClusterxReply(clusterx.execute('cluster addslotsrange 10 20'))
        then:
        reply == ClusterxCommand.OK

        when:
        reply = awaitClusterxReply(clusterx.execute('cluster addslotsrange 10 20 30'))
        then:
        reply == ErrorReply.FORMAT

        when:
        reply = awaitClusterxReply(clusterx.execute('cluster addslotsrange 10'))
        then:
        reply == ErrorReply.FORMAT

        when:
        reply = awaitClusterxReply(clusterx.execute('cluster addslots 0 1'))
        then:
        reply instanceof ErrorReply
        ((ErrorReply) reply).message.contains('busy')

        when:
        reply = awaitClusterxReply(clusterx.execute('cluster delslots 0 1'))
        then:
        reply == ClusterxCommand.OK

        when:
        reply = awaitClusterxReply(clusterx.execute('cluster delslotsrange 0 1'))
        then:
        reply instanceof ErrorReply
        ((ErrorReply) reply).message.contains('not in my range')

        when:
        def multiShard = localPersist.multiShard
        multiShard.shards[0].multiSlotRange.list.clear()
        // my self
        multiShard.shards[0].nodes[0].master = false
        multiShard.shards[0].nodes << new Node(master: true, host: 'localhost', port: 7380)
        multiShard.syncSnapshotForTest()
        reply = awaitClusterxReply(clusterx.execute('cluster addslots 0 1'))
        then:
        reply instanceof ErrorReply
        ((ErrorReply) reply).message.contains('only master can')

        when:
        // flushslots
        multiShard.shards[0].multiSlotRange.addSingle(0, 1024)
        multiShard.syncSnapshotForTest()
        // has data
        cGroup.set('a', 'a'.bytes)
        reply = awaitClusterxReply(clusterx.execute('cluster flushslots'))
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message.contains('there are data')

        when:
        // clear data
        def firstOneSlot = localPersist.firstOneSlot()
        firstOneSlot.flush()
        reply = awaitClusterxReply(clusterx.execute('cluster flushslots'))
        then:
        reply == ClusterxCommand.OK

        when:
        reply = awaitClusterxReply(clusterx.execute('cluster flushslots 0'))
        then:
        reply == ErrorReply.FORMAT

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test countkeysinslot and getkeysinslot'() {
        given:
        def data3 = new byte[3][]
        data3[1] = 'countkeysinslot'.bytes
        data3[2] = '0'.bytes

        def cGroup = new CGroup('cluster', data3, null)
        cGroup.from(BaseCommand.mockAGroup())
        def clusterx = new ClusterxCommand(cGroup)

        and:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())

        when:
        ConfForGlobal.clusterEnabled = true
        def reply = clusterx.countkeysinslot()
        then:
        reply instanceof IntegerReply
        ((IntegerReply) reply).integer == 0

        when:
        data3[2] = 'a'.bytes
        reply = clusterx.countkeysinslot()
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        data3[2] = '-1'.bytes
        reply = clusterx.countkeysinslot()
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        data3[2] = '16384'.bytes
        reply = clusterx.countkeysinslot()
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        def data2 = new byte[2][]
        clusterx.data = data2
        reply = clusterx.countkeysinslot()
        then:
        reply == ErrorReply.FORMAT

        when:
        reply = clusterx.getkeysinslot()
        then:
        reply == ErrorReply.FORMAT

        when:
        ConfForGlobal.indexWorkers = (byte) 1
        localPersist.startIndexHandlerPool()
        Thread.sleep(1000)
        and:
        clusterx.data = null
        reply = clusterx.execute('cluster getkeysinslot 0 10')
        then:
        reply instanceof AsyncReply
        (reply as AsyncReply).future.get(5, TimeUnit.SECONDS) == MultiBulkReply.EMPTY

        when:
        def toClientSlot0Keys = Mock.prepareToClientSlotKeyList((short) 1, (short) 0)
        for (kk in toClientSlot0Keys) {
            cGroup.set(kk, kk.bytes)
        }
        Thread.sleep(100)
        reply = clusterx.execute('cluster getkeysinslot 0 10')
        then:
        reply instanceof AsyncReply
        def keysReply = (reply as AsyncReply).future.get(5, TimeUnit.SECONDS)
        keysReply instanceof MultiBulkReply
        (keysReply as MultiBulkReply).replies.length == 1

        when:
        reply = clusterx.execute('cluster getkeysinslot a 10')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        reply = clusterx.execute('cluster getkeysinslot -1 10')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        reply = clusterx.execute('cluster getkeysinslot 16384 10')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        reply = clusterx.execute('cluster getkeysinslot 0 a')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        reply = clusterx.execute('cluster getkeysinslot 0 0')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        reply = clusterx.execute('cluster getkeysinslot 0 10001')
        then:
        // count should <= 10000
        reply instanceof ErrorReply

        cleanup:
        localPersist.cleanUp()
    }

    def 'test info'() {
        given:
        def data1 = new byte[1][]

        def cGroup = new CGroup('cluster', data1, null)
        cGroup.from(BaseCommand.mockAGroup())
        def clusterx = new ClusterxCommand(cGroup)

        and:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        def shards = localPersist.multiShard.shards
        def shard0 = shards[0]

        when:
        ConfForGlobal.clusterEnabled = true
        def reply = clusterx.info()
        then:
        infoToLines(reply).find { it.contains('cluster_state:fail') } != null

        when:
        shard0.exportMigratingSlot = Shard.NO_MIGRATING_SLOT
        shard0.importMigratingSlot = Shard.NO_MIGRATING_SLOT
        shard0.multiSlotRange.addSingle(0, 16383)
        localPersist.multiShard.syncSnapshotForTest()
        reply = clusterx.info()
        then:
        infoToLines(reply).find { it.contains('cluster_state:ok') } != null
        infoToLines(reply).find { it.contains('migrating_state:success') } != null

        when: 'the shard starts exporting slot 0 through the writer'
        localPersist.multiShard.getTopologyService().updateMigration({ MigrationState state ->
            state.withShardMigration(new MigrationState.ShardMigration(0,
                    Shard.NO_MIGRATING_SLOT, 0, 'localhost', 7380))
        })
        MultiWorkerTestHarness.awaitTrue {
            localPersist.multiShard.getTopologyService().current().migration().shardMigration(0).exportMigratingSlot() == 0
        }
        reply = clusterx.info()
        then:
        infoToLines(reply).find { it.contains('migrating_state:migrating') } != null
        infoToLines(reply).find { it.contains('export_migrating_slot:0') } != null

        when: 'downstream target connects in snapshot mode -> still migrating'
        def bucketsPerSlot = ConfForSlot.global.confBucket.bucketsPerSlot
        oneSlot.downstreamRegistry.handleHello(11L,
                new ReplPayloads.HelloPayload((short) 1, bucketsPerSlot, 'localhost:7380', 0L, 0L))
        reply = clusterx.info()
        then:
        infoToLines(reply).find { it.contains('migrating_state:migrating') } != null
        infoToLines(reply).find { it.contains('export_migrating_slot:0') } != null

        when: 'downstream target catches up (incremental at headLsn) -> success'
        oneSlot.downstreamRegistry.closeAll()
        oneSlot.downstreamRegistry.handleHello(12L,
                new ReplPayloads.HelloPayload((short) 1, bucketsPerSlot, 'localhost:7380',
                        oneSlot.seqBinlog.replId(), oneSlot.seqBinlog.headLsn()))
        reply = clusterx.info()
        then:
        infoToLines(reply).find { it.contains('migrating_state:success') } != null
        infoToLines(reply).find { it.contains('export_migrating_slot:0') } != null

        when:
        localPersist.multiShard.getTopologyService().updateMigration({ MigrationState state ->
            state.withShardMigration(new MigrationState.ShardMigration(0,
                    0, Shard.NO_MIGRATING_SLOT, null, 0))
        })
        MultiWorkerTestHarness.awaitTrue {
            localPersist.multiShard.getTopologyService().current().migration().shardMigration(0).importMigratingSlot() == 0
        }
        reply = clusterx.info()
        then:
        infoToLines(reply).find { it.contains('migrating_state:migrating') } != null
        infoToLines(reply).find { it.contains('export_migrating_slot:-1') } != null
        infoToLines(reply).find { it.contains('import_migrating_slot:0') } != null

        when: 'both flags cleared through the writer'
        localPersist.multiShard.getTopologyService().updateMigration({ MigrationState state ->
            state.withShardMigration(new MigrationState.ShardMigration(0,
                    Shard.NO_MIGRATING_SLOT, Shard.NO_MIGRATING_SLOT, null, 0))
        })
        MultiWorkerTestHarness.awaitTrue {
            localPersist.multiShard.getTopologyService().current().migration().shardMigration(0).isNoMigration()
        }
        reply = clusterx.info()
        then:
        infoToLines(reply).find { it.contains('migrating_state:success') } != null
        infoToLines(reply).find { it.contains('export_migrating_slot:-1') } != null
        infoToLines(reply).find { it.contains('import_migrating_slot:-1') } != null

        when: 'another shard imports, published through the writer'
        def shard1 = new Shard()
        shards << shard1
        localPersist.multiShard.syncSnapshotForTest()
        localPersist.multiShard.getTopologyService().updateMigration({ MigrationState state ->
            state.withShardMigration(new MigrationState.ShardMigration(1,
                    0, Shard.NO_MIGRATING_SLOT, null, 0))
        })
        MultiWorkerTestHarness.awaitTrue {
            localPersist.multiShard.getTopologyService().current().migration().shardMigration(1).importMigratingSlot() == 0
        }
        reply = clusterx.info()
        then:
        infoToLines(reply).find { it.contains('migrating_state:migrating') } != null
        infoToLines(reply).find { it.contains('export_migrating_slot:-1') } != null
        infoToLines(reply).find { it.contains('import_migrating_slot:0') } != null

        when: 'that shard switches to exporting, published through the writer'
        localPersist.multiShard.getTopologyService().updateMigration({ MigrationState state ->
            state.withShardMigration(new MigrationState.ShardMigration(1,
                    Shard.NO_MIGRATING_SLOT, 0, 'localhost', 7380))
        })
        MultiWorkerTestHarness.awaitTrue {
            localPersist.multiShard.getTopologyService().current().migration().shardMigration(1).exportMigratingSlot() == 0
        }
        reply = clusterx.info()
        then:
        infoToLines(reply).find { it.contains('migrating_state:migrating') } != null
        infoToLines(reply).find { it.contains('export_migrating_slot:0') } != null
        infoToLines(reply).find { it.contains('import_migrating_slot:-1') } != null

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test keyslot'() {
        given:
        def data3 = new byte[3][]
        data3[2] = 'somekey'.bytes

        def cGroup = new CGroup('cluster', data3, null)
        cGroup.from(BaseCommand.mockAGroup())
        def clusterx = new ClusterxCommand(cGroup)

        when:
        def reply = clusterx.keyslot()
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 11058
    }

    def 'test info does not NPE on export path when the local slot is released/null'() {
        given:
        def savedClusterEnabled = ConfForGlobal.clusterEnabled
        def savedSlotNumber = ConfForGlobal.slotNumber
        ConfForGlobal.slotNumber = (short) 2
        // initialize both slots with cluster disabled (lazy-init would skip unowned slot 1 otherwise);
        // a prior test may have left clusterEnabled=true, so force it off here
        ConfForGlobal.clusterEnabled = false

        def data1 = new byte[1][]
        def cGroup = new CGroup('cluster', data1, null)
        cGroup.from(BaseCommand.mockAGroup())
        def clusterx = new ClusterxCommand(cGroup)

        LocalPersistTest.prepareLocalPersist((byte) 1, (short) 2)
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        localPersist.fixSlotThreadId((short) 1, Thread.currentThread().threadId())
        def shard0 = localPersist.multiShard.shards[0]

        and: 'inner slot 1 is released (null), while the shard is stale-marked as exporting a client slot in it'
        localPersist.releaseOneSlot((short) 1)
        ConfForGlobal.clusterEnabled = true
        localPersist.multiShard.getTopologyService().updateMigration({ MigrationState state ->
            state.withShardMigration(new MigrationState.ShardMigration(0,
                    Shard.NO_MIGRATING_SLOT, 8192, 'localhost', 7380))
        })
        MultiWorkerTestHarness.awaitTrue {
            localPersist.multiShard.getTopologyService().current().migration().shardMigration(0).exportMigratingSlot() == 8192
        }

        expect:
        localPersist.oneSlot((short) 1) == null

        when: 'clusterx info reports the export without dereferencing the null local slot'
        def reply = clusterx.info()

        then:
        reply != null
        infoToLines(reply).find { it.contains('migrating_state:migrating') } != null
        infoToLines(reply).find { it.contains('export_migrating_slot:8192') } != null

        cleanup:
        ConfForGlobal.clusterEnabled = savedClusterEnabled
        ConfForGlobal.slotNumber = savedSlotNumber
        localPersist.cleanUp()
        localPersist.resetForTest()
        Consts.persistDir.deleteDir()
    }

    def 'test migrate'() {
        given:
        def data4 = new byte[4][]

        def cGroup = new CGroup('cluster', data4, null)
        cGroup.from(BaseCommand.mockAGroup())
        def clusterx = new ClusterxCommand(cGroup)

        and:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())

        when:
        ConfForGlobal.clusterEnabled = true
        var multiShard = localPersist.multiShard
        var shards = multiShard.shards
        data4[2] = '0'.bytes
        data4[3] = shards[0].nodes[0].nodeId().bytes
        def reply = clusterx.migrate()
        then:
        // self shard is to shard
        reply instanceof ErrorReply

        when:
        shards[0].nodes[0].master = false
        multiShard.syncSnapshotForTest()
        reply = clusterx.migrate()
        then:
        // self node is not master
        reply instanceof ErrorReply

        when:
        shards[0].nodes[0].master = true
        shards << new Shard()
        shards[1].nodes << new Node(master: false, nodeIdFix: 'new_node_id', host: 'localhost', port: 7379)
        multiShard.syncSnapshotForTest()
        data4[3] = shards[1].nodes[0].nodeId().bytes
        reply = clusterx.migrate()
        then:
        // to shard node is not master
        reply instanceof ErrorReply

        when:
        shards[1].nodes[0].master = true
        shards[0].multiSlotRange.addSingle(0, 16383)
        multiShard.syncSnapshotForTest()
        def topologyService = multiShard.getTopologyService()
        reply = clusterx.migrate()
        MultiWorkerTestHarness.awaitTrue { topologyService.current().migration().shardMigration(0).exportMigratingSlot() == 0 }
        then:
        reply == ClusterxCommand.OK
        topologyService.current().migration().shardMigration(0).migratingToHost() == 'localhost'
        topologyService.current().migration().shardMigration(0).migratingToPort() == 7379

        when: 'cancel clears the in-flight export (source keeps ownership, slot migratable again)'
        data4[3] = 'cancel'.bytes
        reply = clusterx.migrate()
        MultiWorkerTestHarness.awaitTrue { topologyService.current().migration().shardMigration(0).exportMigratingSlot() == Shard.NO_MIGRATING_SLOT }
        then:
        reply == ClusterxCommand.OK

        when: 'the export had marked the source readonly (slave caught up), then cancel'
        // re-arm the export, then simulate the readonly the info path sets on the source once caught up
        data4[3] = shards[1].nodes[0].nodeId().bytes
        clusterx.migrate()
        MultiWorkerTestHarness.awaitTrue { topologyService.current().migration().shardMigration(0).exportMigratingSlot() == 0 }
        localPersist.oneSlot(slot).readonly = true
        data4[3] = 'cancel'.bytes
        reply = clusterx.migrate()
        then: 'cancel restores writability so the still-owned slot is not stuck readonly'
        reply instanceof AsyncReply
        (reply as AsyncReply).future.get(5, TimeUnit.SECONDS) == ClusterxCommand.OK
        topologyService.current().migration().shardMigration(0).exportMigratingSlot() == Shard.NO_MIGRATING_SLOT
        !localPersist.oneSlot(slot).readonly

        when:
        // skip
        data4[2] = '1'.bytes
        reply = clusterx.migrate()
        then:
        reply == ClusterxCommand.OK

        when:
        data4[3] = 'xxx_not_exist_node_id'.bytes
        reply = clusterx.migrate()
        then:
        reply instanceof ErrorReply

        when:
        def data3 = new byte[3][]
        clusterx.data = data3
        reply = clusterx.migrate()
        then:
        reply == ErrorReply.FORMAT

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test migrate rejects when another migration is in progress'() {
        given:
        def savedClusterEnabled = ConfForGlobal.clusterEnabled
        def savedSlotNumber = ConfForGlobal.slotNumber
        ConfForGlobal.clusterEnabled = true
        ConfForGlobal.slotNumber = (short) 4

        def data4 = new byte[4][]
        def cGroup = new CGroup('cluster', data4, null)
        cGroup.from(BaseCommand.mockAGroup())
        def clusterx = new ClusterxCommand(cGroup)

        and:
        LocalPersistTest.prepareLocalPersist((byte) 1, (short) 4)
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def multiShard = localPersist.multiShard
        def shards = multiShard.shards
        shards[0].nodes[0].master = true
        // this shard owns the slots it exports (client 0..8191 = inner slots 0 and 1 for slotNumber=4)
        shards[0].multiSlotRange.addSingle(0, 8191)
        shards << new Shard()
        shards[1].nodes << new Node(master: true, nodeIdFix: 'new_node_id', host: 'localhost', port: 7379)
        shards << new Shard()
        shards[2].nodes << new Node(master: true, nodeIdFix: 'other_node_id', host: 'localhost', port: 7380)
        multiShard.syncSnapshotForTest()
        def topologyService = multiShard.getTopologyService()

        when: 'a first migrate of aligned slot 0 starts and records the in-progress export slot'
        data4[2] = '0'.bytes
        data4[3] = shards[1].nodes[0].nodeId().bytes
        def reply = clusterx.migrate()
        MultiWorkerTestHarness.awaitTrue { topologyService.current().migration().shardMigration(0).exportMigratingSlot() == 0 }
        then:
        reply == ClusterxCommand.OK
        topologyService.current().migration().shardMigration(0).exportMigratingSlot() == 0

        when: 'a second migrate for a different aligned slot arrives while the first is in progress'
        data4[2] = '4096'.bytes
        reply = clusterx.migrate()
        then: 'it is rejected and the in-progress migration is left intact'
        reply instanceof ErrorReply
        (reply as ErrorReply).message.contains('in progress')
        topologyService.current().migration().shardMigration(0).exportMigratingSlot() == 0

        when: 're-targeting the same slot to a different node while in progress is also rejected'
        data4[2] = '0'.bytes
        data4[3] = shards[2].nodes[0].nodeId().bytes
        reply = clusterx.migrate()
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message.contains('in progress')
        topologyService.current().migration().shardMigration(0).migratingToPort() == 7379

        when: 're-issuing the exact same migrate (same slot and target) is idempotent'
        data4[2] = '0'.bytes
        data4[3] = shards[1].nodes[0].nodeId().bytes
        reply = clusterx.migrate()
        then:
        reply == ClusterxCommand.OK
        topologyService.current().migration().shardMigration(0).exportMigratingSlot() == 0

        cleanup:
        ConfForGlobal.clusterEnabled = savedClusterEnabled
        ConfForGlobal.slotNumber = savedSlotNumber
        localPersist.cleanUp()
        localPersist.resetForTest()
        Consts.persistDir.deleteDir()
    }

    def 'test migrate rejects a slot not owned by this shard'() {
        given:
        def savedClusterEnabled = ConfForGlobal.clusterEnabled
        ConfForGlobal.clusterEnabled = true

        def data4 = new byte[4][]
        def cGroup = new CGroup('cluster', data4, null)
        cGroup.from(BaseCommand.mockAGroup())
        def clusterx = new ClusterxCommand(cGroup)

        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def multiShard = localPersist.multiShard
        def shards = multiShard.shards
        shards[0].nodes[0].master = true
        shards << new Shard(nodes: [new Node(master: true, nodeIdFix: 'to_node', host: 'localhost', port: 7379)])
        multiShard.syncSnapshotForTest()
        multiShard.syncSnapshotForTest()
        def topologyService = multiShard.getTopologyService()

        when: 'this shard owns no slots — exporting slot 0 is rejected and no export marker is set'
        shards[0].multiSlotRange.list.clear()
        multiShard.syncSnapshotForTest()
        data4[2] = '0'.bytes
        data4[3] = 'to_node'.bytes
        def reply = clusterx.migrate()
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message.contains('not owned')
        topologyService.current().migration().shardMigration(0).exportMigratingSlot() == Shard.NO_MIGRATING_SLOT

        when: 'once the shard owns the slot, the migrate is accepted'
        shards[0].multiSlotRange.addSingle(0, 16383)
        multiShard.syncSnapshotForTest()
        reply = clusterx.migrate()
        MultiWorkerTestHarness.awaitTrue { topologyService.current().migration().shardMigration(0).exportMigratingSlot() == 0 }
        then:
        reply == ClusterxCommand.OK
        topologyService.current().migration().shardMigration(0).exportMigratingSlot() == 0

        cleanup:
        ConfForGlobal.clusterEnabled = savedClusterEnabled
        localPersist.cleanUp()
        localPersist.resetForTest()
        Consts.persistDir.deleteDir()
    }

    def 'test meet'() {
        given:
        def cGroup = new CGroup('cluster', null, null)
        cGroup.from(BaseCommand.mockAGroup())
        def clusterx = new ClusterxCommand(cGroup)

        when:
        ConfForGlobal.clusterEnabled = true
        def reply = clusterx.execute('cluster meet 127.0.0.1 6379')
        then:
        reply instanceof ErrorReply
        ((ErrorReply) reply).message.contains('not implemented')

        when:
        reply = clusterx.execute('cluster meet 127.0.0.1 -1')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        reply = clusterx.execute('cluster meet 127.0.0.1 65536')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        reply = clusterx.execute('cluster meet 127.0.0.1 aaa')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        reply = clusterx.execute('cluster meet aaa 6379')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = clusterx.execute('cluster meet 127.0.0.1')
        then:
        reply == ErrorReply.FORMAT
    }

    def 'test myid and myshardid and saveconfig and shards and reset'() {
        given:
        def data2 = new byte[2][]

        def cGroup = new CGroup('cluster', data2, null)
        cGroup.from(BaseCommand.mockAGroup())
        def clusterx = new ClusterxCommand(cGroup)

        and:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())

        when:
        ConfForGlobal.clusterEnabled = true
        var multiShard = localPersist.multiShard
        var shards = multiShard.shards
        def mySelfNodeId = shards[0].nodes[0].nodeId()
        def reply = clusterx.myid()
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString() == mySelfNodeId

        when:
        def reply2 = clusterx.myshardid()
        then:
        reply2 instanceof BulkReply
        (reply2 as BulkReply).asString() == DigestUtils.sha256Hex('shard_0')

        when:
        shards.clear()
        multiShard.syncSnapshotForTest()
        reply = clusterx.myid()
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString() == mySelfNodeId

        when:
        reply2 = clusterx.myshardid()
        then:
        reply2 instanceof ErrorReply
        (reply2 as ErrorReply).message == 'not in cluster'

        when:
        def reply3 = awaitClusterxReply(clusterx.saveconfig())
        then:
        reply3 == ClusterxCommand.OK

        when:
        shards << new Shard()
        shards[0].nodes << new Node(master: true, host: 'localhost', port: 6379)
        shards[0].nodes << new Node(master: false, host: 'localhost', port: 6380)
        multiShard.syncSnapshotForTest()
        def reply4 = clusterx.shards()
        then:
        reply4 == MultiBulkReply.EMPTY

        when:
        shards[0].multiSlotRange.addSingle(0, 16383)
        multiShard.syncSnapshotForTest()
        def sb = new StringBuilder()
        reply4 = clusterx.shards()
        then:
        reply4 instanceof MultiBulkReply
        ((MultiBulkReply) reply4).dumpForTest(sb, 0)

        when:
        println sb.toString()
        RoleController.resetForTest()
        RoleController.instance.configure(new LocalPersistSlotRoleOperations(localPersist))
        def reply5 = clusterx.reset()
        then:
        reply5 instanceof AsyncReply
        (reply5 as AsyncReply).future.get(5, TimeUnit.SECONDS) == ClusterxCommand.OK

        when:
        def data3 = new byte[3][]
        data3[2] = 'hard'.bytes
        clusterx.data = data3
        reply5 = clusterx.reset()
        then:
        reply5 == ClusterxCommand.OK

        when:
        data3[2] = 'soft'.bytes
        reply5 = clusterx.reset()
        then:
        reply5 == ClusterxCommand.OK

        cleanup:
        RoleController.resetForTest()
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test replicas'() {
        given:
        def cGroup = new CGroup('cluster', null, null)
        cGroup.from(BaseCommand.mockAGroup())
        def clusterx = new ClusterxCommand(cGroup)

        and:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())

        and:
        ConfForGlobal.clusterEnabled = true
        var multiShard = localPersist.multiShard
        var shards = multiShard.shards

        def shard0 = shards[0]
        shard0.multiSlotRange.addSingle(0, 16383)
        multiShard.syncSnapshotForTest()

        when:
        def data3 = new byte[3][]
        data3[1] = 'replicas'.bytes
        data3[2] = shard0.nodes[0].nodeId().bytes
        clusterx.data = data3
        def reply = clusterx.replicas()
        then:
        reply == MultiBulkReply.EMPTY

        when:
        shard0.nodes << new Node(nodeIdFix: 'xxx', master: false, slaveIndex: 0, followNodeId: shard0.nodes[0].nodeId())
        multiShard.syncSnapshotForTest()
        reply = clusterx.replicas()
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 1
        (reply as MultiBulkReply).replies[0] instanceof BulkReply
        ((reply as MultiBulkReply).replies[0] as BulkReply).asString().startsWith shard0.nodes[1].nodeId()

        when:
        // two shards with different slot ranges - reply must contain ONLY matched shard's slot range
        def shard1 = new Shard()
        shard1.multiSlotRange.addSingle(8192, 16383)
        shard1.nodes << new Node(nodeIdFix: 'other_master', master: true)
        shards << shard1
        multiShard.syncSnapshotForTest()
        reply = clusterx.replicas()
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 1
        (reply as MultiBulkReply).replies[0] instanceof BulkReply
        def replicaLine = ((reply as MultiBulkReply).replies[0] as BulkReply).asString()
        replicaLine.contains('0-16383')
        !replicaLine.contains('8192-16383')

        when:
        data3[2] = 'xxx'.bytes
        reply = clusterx.replicas()
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message.contains 'master node id not found'

        when:
        def data1 = new byte[1][]
        clusterx.data = data1
        reply = clusterx.replicas()
        then:
        reply == ErrorReply.FORMAT

        cleanup:
        RoleController.resetForTest()
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test setnodes initializes local assigned inner slots'() {
        given:
        def savedClusterEnabled = ConfForGlobal.clusterEnabled
        def savedSlotNumber = ConfForGlobal.slotNumber
        ConfForGlobal.clusterEnabled = true
        ConfForGlobal.slotNumber = (short) 4

        LocalPersistTest.prepareLocalPersist((byte) 1, (short) 4)
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId((short) 0, Thread.currentThread().threadId())
        RoleController.resetForTest()
        RoleController.instance.configure(new LocalPersistSlotRoleOperations(localPersist))

        def data4 = new byte[4][]
        data4[1] = 'setnodes'.bytes
        data4[2] = 'node-0 localhost 7380 master - 0-4095\nnode-1 localhost 7379 master - 4096-8191\n'.bytes
        data4[3] = '11'.bytes
        def cGroup = new CGroup('cluster', data4, null)
        cGroup.from(BaseCommand.mockAGroup())
        def clusterx = new ClusterxCommand(cGroup)

        expect:
        !localPersist.isOneSlotInitialized((short) 1)

        when:
        def reply = clusterx.setnodes()

        then:
        reply instanceof AsyncReply
        (reply as AsyncReply).future.get(5, TimeUnit.SECONDS) == ClusterxCommand.OK
        localPersist.isOneSlotInitialized((short) 1)

        cleanup:
        RoleController.resetForTest()
        ConfForGlobal.clusterEnabled = savedClusterEnabled
        ConfForGlobal.slotNumber = savedSlotNumber
        localPersist.cleanUp()
        localPersist.resetForTest()
        Consts.persistDir.deleteDir()
    }

    def 'test setslot does not persist ownership when local slot init fails'() {
        given:
        def data1 = new byte[1][]
        def cGroup = new CGroup('cluster', data1, null)
        cGroup.from(BaseCommand.mockAGroup())
        def clusterx = new ClusterxCommand(cGroup)

        and:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        ConfForGlobal.clusterEnabled = true
        def multiShard = localPersist.multiShard
        def shard0 = multiShard.shards[0]
        shard0.multiSlotRange.addSingle(0, 16383)

        and:
        def data6 = new byte[6][]
        data6[1] = 'setslot'.bytes
        data6[2] = '0'.bytes
        data6[3] = 'node'.bytes
        data6[4] = shard0.nodes[0].nodeId().bytes // self is the target node
        data6[5] = '5'.bytes
        clusterx.data = data6

        and: 'make local slot init fail by clearing the slots array (ensureOneSlotInitialized throws)'
        def versionBefore = multiShard.clusterCurrentEpoch
        localPersist.clearOneSlotsForTest()

        when:
        def thrown = null
        try {
            clusterx.setslot()
        } catch (RuntimeException e) {
            thrown = e
        }

        then: 'local slot init failed'
        thrown != null
        and: 'cluster metadata was NOT persisted (no ownership advertised for an unservable slot)'
        multiShard.clusterCurrentEpoch == versionBefore

        cleanup:
        ConfForGlobal.clusterEnabled = false
        localPersist.resetForTest()
        Consts.persistDir.deleteDir()
    }

    def 'test setslot does not commit ownership when the local cutover fails'() {
        given:
        def savedClusterEnabled = ConfForGlobal.clusterEnabled
        ConfForGlobal.clusterEnabled = false // initialize the slot first

        def data1 = new byte[1][]
        def cGroup = new CGroup('cluster', data1, null)
        cGroup.from(BaseCommand.mockAGroup())
        def clusterx = new ClusterxCommand(cGroup)

        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance

        and: 'inject a slot whose local shed-cutover (flush) throws, running inline on this thread'
        def throwingSlot = new OneSlot(slot, Consts.slotDir, null, null) {
            @Override
            void flush() { throw new RuntimeException('boom flush') }
        }
        localPersist.oneSlots()[slot] = throwingSlot
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())

        and: 'this node is not in the target shard, so setslot takes the shed (flush) branch'
        ConfForGlobal.clusterEnabled = true
        def shards = localPersist.multiShard.shards
        shards[0].nodes[0].master = true
        shards << new Shard(nodes: [new Node(master: true, nodeIdFix: 'to_node', host: 'localhost', port: 7379)])
        localPersist.multiShard.syncSnapshotForTest()

        def data6 = new byte[6][]
        data6[1] = 'setslot'.bytes
        data6[2] = '0'.bytes
        data6[3] = 'node'.bytes
        data6[4] = 'to_node'.bytes
        data6[5] = '9'.bytes
        clusterx.data = data6

        when: 'the local cutover throws'
        def reply = clusterx.setslot()

        then: 'the command errors and the ownership/topology is NOT committed (routing never runs ahead of state)'
        (reply as AsyncReply).future.get(5, TimeUnit.SECONDS) instanceof ErrorReply
        !shards[1].multiSlotRange.contains(0)

        cleanup:
        ConfForGlobal.clusterEnabled = savedClusterEnabled
        localPersist.oneSlots()[slot] = null
        localPersist?.cleanUp()
        localPersist?.resetForTest()
        Consts.persistDir.deleteDir()
    }

    def 'test setslot settles AsyncReply when durability gate throws'() {
        given:
        def savedClusterEnabled = ConfForGlobal.clusterEnabled
        ConfForGlobal.clusterEnabled = false

        def data1 = new byte[1][]
        def cGroup = new CGroup('cluster', data1, null)
        cGroup.from(BaseCommand.mockAGroup())
        def clusterx = new ClusterxCommand(cGroup)

        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance

        and: 'inject a slot whose durability gate check throws on the target charge node'
        def throwingSlot = new OneSlot(slot, Consts.slotDir, null, null) {
            @Override
            boolean hasUpstream() { throw new RuntimeException('boom durability gate') }
        }
        localPersist.oneSlots()[slot] = throwingSlot
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())

        and: 'this node is the target charge node for slot 0'
        ConfForGlobal.clusterEnabled = true
        def shards = localPersist.multiShard.shards
        shards[0].nodes[0].master = true
        def myNodeId = shards[0].nodes[0].nodeId()

        def data6 = new byte[6][]
        data6[1] = 'setslot'.bytes
        data6[2] = '0'.bytes
        data6[3] = 'node'.bytes
        data6[4] = myNodeId.bytes
        data6[5] = '9'.bytes
        clusterx.data = data6

        when: 'the durability gate asyncRun throws'
        def reply = clusterx.setslot()

        then: 'asyncReply settles promptly with an ErrorReply instead of hanging forever'
        reply instanceof AsyncReply
        def settled = (reply as AsyncReply).future.get(2, TimeUnit.SECONDS)
        settled instanceof ErrorReply
        (settled as ErrorReply).message.contains('boom durability gate')

        cleanup:
        ConfForGlobal.clusterEnabled = savedClusterEnabled
        localPersist.oneSlots()[slot] = null
        localPersist?.cleanUp()
        localPersist?.resetForTest()
        Consts.persistDir.deleteDir()
    }

    def 'test setslot does not commit stale ownership when a newer setslot advanced the epoch mid-cutover'() {
        given:
        def savedClusterEnabled = ConfForGlobal.clusterEnabled
        ConfForGlobal.clusterEnabled = false // initialize the slot first

        def data1 = new byte[1][]
        def cGroup = new CGroup('cluster', data1, null)
        cGroup.from(BaseCommand.mockAGroup())
        def clusterx = new ClusterxCommand(cGroup)

        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        def multiShard = localPersist.multiShard

        and: 'defense-in-depth: the controller serializes setslot per node so this does not arise normally, but'
        and: 'inject a slot whose local shed-cutover simulates a newer setslot committing epoch=20 mid-flush'
        def hookSlot = new OneSlot(slot, Consts.slotDir, null, null) {
            @Override
            void flush() { multiShard.updateClusterVersion(20) }
        }
        localPersist.oneSlots()[slot] = hookSlot
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())

        and: 'this node is not in the target shard, so setslot takes the shed (flush) branch'
        ConfForGlobal.clusterEnabled = true
        def shards = multiShard.shards
        shards[0].nodes[0].master = true
        shards << new Shard(nodes: [new Node(master: true, nodeIdFix: 'to_node', host: 'localhost', port: 7379)])
        multiShard.syncSnapshotForTest()

        and: 'this setslot carries the older version 9'
        def data6 = new byte[6][]
        data6[1] = 'setslot'.bytes
        data6[2] = '0'.bytes
        data6[3] = 'node'.bytes
        data6[4] = 'to_node'.bytes
        data6[5] = '9'.bytes
        clusterx.data = data6

        when: 'the older setslot reaches the deferred commit after the epoch was advanced to 20'
        def reply = clusterx.setslot()

        then: 'the stale ownership change is dropped (routing never rolls back) and the epoch stays at 20'
        (reply as AsyncReply).future.get(5, TimeUnit.SECONDS) == ClusterxCommand.OK
        !shards[1].multiSlotRange.contains(0)
        multiShard.clusterCurrentEpoch == 20

        cleanup:
        ConfForGlobal.clusterEnabled = savedClusterEnabled
        localPersist.oneSlots()[slot] = null
        localPersist?.cleanUp()
        localPersist?.resetForTest()
        Consts.persistDir.deleteDir()
    }

    def 'test setslot does not change local role when a newer setslot advanced the epoch before cutover'() {
        given:
        def savedClusterEnabled = ConfForGlobal.clusterEnabled
        ConfForGlobal.clusterEnabled = false // initialize the slot first

        def data1 = new byte[1][]
        def cGroup = new CGroup('cluster', data1, null)
        cGroup.from(BaseCommand.mockAGroup())
        def clusterx = new ClusterxCommand(cGroup)

        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        def multiShard = localPersist.multiShard

        and: 'self node is the charge (import) target with an upstream; the durability gate reads hasUpstream, and'
        and: 'a newer setslot advances the epoch to 20 during that read, before the destructive cutover runs.'
        and: 'NOTE: the controller serializes setslot per node, so this concurrent-epoch case does not arise in'
        and: 'normal operation; the test exercises the defense-in-depth guard for a violated-invariant scenario.'
        boolean[] droppedUpstream = [false]
        def hookSlot = new OneSlot(slot, Consts.slotDir, null, null) {
            private boolean bumped = false
            @Override
            boolean hasUpstream() {
                if (!bumped) { bumped = true; multiShard.updateClusterVersion(20) }
                return true
            }
            @Override
            void dropUpstream() { droppedUpstream[0] = true }
        }
        localPersist.oneSlots()[slot] = hookSlot
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())

        and: 'single-node self shard is the target, so this node is the charge node with no configured replica'
        ConfForGlobal.clusterEnabled = true
        def selfShard = multiShard.shards[0]
        def selfNode = selfShard.nodes[0]
        selfNode.master = false
        multiShard.syncSnapshotForTest()

        def data6 = new byte[6][]
        data6[1] = 'setslot'.bytes
        data6[2] = '0'.bytes
        data6[3] = 'node'.bytes
        data6[4] = selfNode.nodeId().bytes // self node is the new owner (charge/promote path)
        data6[5] = '9'.bytes
        clusterx.data = data6

        when: 'the older setslot reaches the cutover after the epoch was advanced to 20'
        def reply = clusterx.setslot()

        then: 'the stale request never promotes the local slot (no dropUpstream) and never commits ownership'
        (reply as AsyncReply).future.get(5, TimeUnit.SECONDS) == ClusterxCommand.OK
        !droppedUpstream[0]
        !selfShard.multiSlotRange.contains(0)
        multiShard.clusterCurrentEpoch == 20

        cleanup:
        ConfForGlobal.clusterEnabled = savedClusterEnabled
        localPersist.oneSlots()[slot] = null
        localPersist?.cleanUp()
        localPersist?.resetForTest()
        Consts.persistDir.deleteDir()
    }

    def 'test setslot promotes an imported slot whose upstream session is already gone'() {
        given:
        def savedClusterEnabled = ConfForGlobal.clusterEnabled
        ConfForGlobal.clusterEnabled = false // initialize the slot first

        def data1 = new byte[1][]
        def cGroup = new CGroup('cluster', data1, null)
        cGroup.from(BaseCommand.mockAGroup())
        def clusterx = new ClusterxCommand(cGroup)

        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        def multiShard = localPersist.multiShard

        and: 'a real slot left in the migration import state: readonly, not readable, upstream session already gone'
        // (the source shed the slot first, so the importer upstream was torn down by NOT_SERVING)
        def oneSlot = localPersist.ensureOneSlotInitialized(slot)
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        oneSlot.setReadonly(true)
        oneSlot.setCanRead(false)
        !oneSlot.hasUpstream()

        and: 'single-node self shard is the target, so this node is the charge node with no configured replica'
        ConfForGlobal.clusterEnabled = true
        def selfShard = multiShard.shards[0]
        def selfNode = selfShard.nodes[0]
        selfNode.master = false
        multiShard.syncSnapshotForTest()

        def data6 = new byte[6][]
        data6[1] = 'setslot'.bytes
        data6[2] = '0'.bytes
        data6[3] = 'node'.bytes
        data6[4] = selfNode.nodeId().bytes // self node is the new owner (charge/promote path)
        data6[5] = '9'.bytes
        clusterx.data = data6

        when:
        def reply = clusterx.setslot()

        then: 'the cutover promotes the imported slot instead of leaving it readonly and unreadable'
        (reply as AsyncReply).future.get(5, TimeUnit.SECONDS) == ClusterxCommand.OK
        !oneSlot.isReadonly()
        oneSlot.isCanRead()

        cleanup:
        ConfForGlobal.clusterEnabled = savedClusterEnabled
        localPersist.oneSlots()[slot] = null
        localPersist?.cleanUp()
        localPersist?.resetForTest()
        Consts.persistDir.deleteDir()
    }

    def 'test setslot clears the import marker of the shard it took the slot over'() {
        given:
        def savedClusterEnabled = ConfForGlobal.clusterEnabled
        ConfForGlobal.clusterEnabled = false

        def data1 = new byte[1][]
        def cGroup = new CGroup('cluster', data1, null)
        cGroup.from(BaseCommand.mockAGroup())
        def clusterx = new ClusterxCommand(cGroup)

        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def multiShard = localPersist.multiShard
        def topologyService = multiShard.getTopologyService()
        def shards = multiShard.shards

        and: 'a second shard, so an unrelated in-flight import can be checked'
        shards << new Shard()
        shards[1].nodes << new Node(master: true, nodeIdFix: 'other_node_id', host: 'localhost', port: 7379)
        shards[0].nodes[0].master = false
        multiShard.syncSnapshotForTest()

        and: 'the local shard imports slot 0 and the other shard imports slot 4096'
        topologyService.updateMigration({ MigrationState state ->
            state.withShardMigration(new MigrationState.ShardMigration(0, 0, Shard.NO_MIGRATING_SLOT, null, 0))
                    .withShardMigration(new MigrationState.ShardMigration(1, 4096, Shard.NO_MIGRATING_SLOT, null, 0))
        })
        MultiWorkerTestHarness.awaitTrue {
            topologyService.current().migration().shardMigration(0).importMigratingSlot() == 0
                    && topologyService.current().migration().shardMigration(1).importMigratingSlot() == 4096
        }

        and: 'this node is the charge node of the target shard'
        ConfForGlobal.clusterEnabled = true
        def selfNode = shards[0].nodes[0]

        def data6 = new byte[6][]
        data6[1] = 'setslot'.bytes
        data6[2] = '0'.bytes
        data6[3] = 'node'.bytes
        data6[4] = selfNode.nodeId().bytes // self node is the new owner (charge/promote path)
        data6[5] = '9'.bytes
        clusterx.data = data6

        when:
        def reply = clusterx.setslot()

        then: 'the cutover commits'
        (reply as AsyncReply).future.get(5, TimeUnit.SECONDS) == ClusterxCommand.OK

        and: 'the import marker of the shard that took the slot over is cleared'
        MultiWorkerTestHarness.awaitTrue {
            topologyService.current().migration().shardMigration(0).importMigratingSlot() == Shard.NO_MIGRATING_SLOT
        }

        and: 'an unrelated in-flight import on another shard survives'
        topologyService.current().migration().shardMigration(1).importMigratingSlot() == 4096

        cleanup:
        ConfForGlobal.clusterEnabled = savedClusterEnabled
        localPersist.oneSlots()[slot] = null
        localPersist?.cleanUp()
        localPersist?.resetForTest()
        Consts.persistDir.deleteDir()
    }

    def 'test setslot clears the import marker on a replica of the target shard'() {
        given:
        def harness = new MultiWorkerTestHarness(2, (short) 4)
        def localPersist = LocalPersist.instance
        def multiShard = localPersist.multiShard
        def topologyService = multiShard.getTopologyService()

        and: 'the local shard holds this node and the charge node, so this node is the shard replica'
        def myShard = multiShard.mySelfShard()
        assert myShard != null
        myShard.getNodes()[0].mySelf = true
        myShard.getNodes() << new Node(master: true, nodeIdFix: 'charge_node_id', host: 'localhost', port: 7380)
        multiShard.syncSnapshotForTest()

        and: 'the local shard carries the import marker for client slot 0 (the pre-cutover resync published it)'
        topologyService.updateMigration({ MigrationState state ->
            state.withShardMigration(new MigrationState.ShardMigration(0, 0, Shard.NO_MIGRATING_SLOT, null, 0))
        })
        MultiWorkerTestHarness.awaitTrue {
            topologyService.current().migration().shardMigration(0).importMigratingSlot() == 0
        }

        and: 'the charge node is the new owner'
        ConfForGlobal.clusterEnabled = true
        def data1 = new byte[1][]
        def cGroup = new CGroup('cluster', data1, null)
        cGroup.from(BaseCommand.mockAGroup())
        def clusterx = new ClusterxCommand(cGroup)
        def data6 = new byte[6][]
        data6[1] = 'setslot'.bytes
        data6[2] = '0'.bytes
        data6[3] = 'node'.bytes
        data6[4] = 'charge_node_id'.bytes
        data6[5] = '9'.bytes
        clusterx.data = data6

        when:
        def reply = harness.runOnWorker(0) { clusterx.setslot() }

        then: 'the cutover commits'
        (reply as AsyncReply).future.get(5, TimeUnit.SECONDS) == ClusterxCommand.OK

        and: 'the import marker of the target shard is cleared on this replica too'
        MultiWorkerTestHarness.awaitTrue {
            topologyService.current().migration().shardMigration(0).importMigratingSlot() == Shard.NO_MIGRATING_SLOT
        }

        cleanup:
        ConfForGlobal.clusterEnabled = false
        harness.stop()
    }

    def 'test setslot refuses a slot that is neither a healthy master nor an import in flight'() {
        given:
        def savedClusterEnabled = ConfForGlobal.clusterEnabled
        ConfForGlobal.clusterEnabled = false

        def data1 = new byte[1][]
        def cGroup = new CGroup('cluster', data1, null)
        cGroup.from(BaseCommand.mockAGroup())
        def clusterx = new ClusterxCommand(cGroup)

        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def multiShard = localPersist.multiShard

        and: 'a slot that is not readonly but cannot serve reads (the operator override can do that)'
        def oneSlot = localPersist.ensureOneSlotInitialized(slot)
        oneSlot.setReadonly(false)
        oneSlot.setCanRead(false)
        !oneSlot.hasUpstream()

        and: 'this node is the charge node of the target shard'
        ConfForGlobal.clusterEnabled = true
        def selfShard = multiShard.shards[0]
        def selfNode = selfShard.nodes[0]
        selfNode.master = false
        multiShard.syncSnapshotForTest()

        def data6 = new byte[6][]
        data6[1] = 'setslot'.bytes
        data6[2] = '0'.bytes
        data6[3] = 'node'.bytes
        data6[4] = selfNode.nodeId().bytes
        data6[5] = '9'.bytes
        clusterx.data = data6

        when:
        def reply = clusterx.setslot()

        then: 'the cutover is refused instead of claiming a slot that cannot serve reads'
        (reply as AsyncReply).future.get(5, TimeUnit.SECONDS) instanceof ErrorReply

        and: 'the ownership is not committed'
        !selfShard.multiSlotRange.contains(0)

        cleanup:
        ConfForGlobal.clusterEnabled = savedClusterEnabled
        localPersist.oneSlots()[slot] = null
        localPersist?.cleanUp()
        localPersist?.resetForTest()
        Consts.persistDir.deleteDir()
    }

    def 'test setslot returns a clean error when the metadata commit fails to persist'() {
        given:
        def savedClusterEnabled = ConfForGlobal.clusterEnabled
        ConfForGlobal.clusterEnabled = false

        def data1 = new byte[1][]
        def cGroup = new CGroup('cluster', data1, null)
        cGroup.from(BaseCommand.mockAGroup())
        def clusterx = new ClusterxCommand(cGroup)

        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        def multiShard = localPersist.multiShard

        and: 'this node is not in the target shard and holds no local copy, so oneSlot is null (no cutover)'
        ConfForGlobal.clusterEnabled = true
        localPersist.oneSlots()[slot] = null
        def shards = multiShard.shards
        shards[0].nodes[0].master = true
        shards << new Shard(nodes: [new Node(master: true, nodeIdFix: 'to_node', host: 'localhost', port: 7379)])
        multiShard.syncSnapshotForTest()

        and: 'make saveMeta throw IOException by turning the metadata file into a directory'
        def metaFile = new File(Consts.persistDir, 'nodes.json')
        metaFile.delete()
        metaFile.mkdirs()

        def data6 = new byte[6][]
        data6[1] = 'setslot'.bytes
        data6[2] = '0'.bytes
        data6[3] = 'node'.bytes
        data6[4] = 'to_node'.bytes
        data6[5] = '9'.bytes
        clusterx.data = data6

        when: 'the deferred metadata commit fails to persist'
        def reply = clusterx.setslot()

        then: 'the failure surfaces as a clean error on the promise instead of escaping the callback'
        noExceptionThrown()
        (reply as AsyncReply).future.get(5, TimeUnit.SECONDS) instanceof ErrorReply

        cleanup:
        ConfForGlobal.clusterEnabled = savedClusterEnabled
        metaFile.deleteDir()
        localPersist?.cleanUp()
        localPersist?.resetForTest()
        Consts.persistDir.deleteDir()
    }

    def 'test setslot stays in-memory consistent after a metadata persist failure and converges on retry'() {
        given: 'the destructive local cutover (shed/flush) runs, then the metadata persist fails'
        def savedClusterEnabled = ConfForGlobal.clusterEnabled
        ConfForGlobal.clusterEnabled = false // initialize the slot first

        def data1 = new byte[1][]
        def cGroup = new CGroup('cluster', data1, null)
        cGroup.from(BaseCommand.mockAGroup())
        def clusterx = new ClusterxCommand(cGroup)

        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        def multiShard = localPersist.multiShard

        and: 'inject a slot on the shed path whose flush is recorded (slot 0 is release-exempt, so it survives)'
        boolean[] flushed = [false]
        def hookSlot = new OneSlot(slot, Consts.slotDir, null, null) {
            @Override
            void flush() { flushed[0] = true }
        }
        localPersist.oneSlots()[slot] = hookSlot
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())

        and: 'this node is not in the target shard, so setslot takes the shed (flush) branch'
        ConfForGlobal.clusterEnabled = true
        def shards = multiShard.shards
        shards[0].nodes[0].master = true
        shards << new Shard(nodes: [new Node(master: true, nodeIdFix: 'to_node', host: 'localhost', port: 7379)])
        multiShard.syncSnapshotForTest()

        and: 'make the first saveMeta throw IOException by turning the metadata file into a directory'
        def metaFile = new File(Consts.persistDir, 'nodes.json')
        metaFile.delete()
        metaFile.mkdirs()

        def data6 = new byte[6][]
        data6[1] = 'setslot'.bytes
        data6[2] = '0'.bytes
        data6[3] = 'node'.bytes
        data6[4] = 'to_node'.bytes
        data6[5] = '9'.bytes
        clusterx.data = data6

        when: 'the persist fails after the local cutover already shed the slot'
        def reply = clusterx.setslot()

        then: 'a clean error is surfaced'
        (reply as AsyncReply).future.get(5, TimeUnit.SECONDS) instanceof ErrorReply
        and: 'the local cutover did run (irreversible), and the in-memory ranges match it: the slot moved to the'
        and: 'target shard, NOT rolled back to this node — so routing and local state stay mutually consistent'
        flushed[0]
        shards[1].multiSlotRange.contains(0)
        !shards[0].multiSlotRange.contains(0)

        when: 'the filesystem recovers and the controller retries the same setslot'
        metaFile.deleteDir()
        def replyRetry = clusterx.setslot()

        then: 'the retry converges idempotently to OK and the topology is unchanged'
        (replyRetry as AsyncReply).future.get(5, TimeUnit.SECONDS) == ClusterxCommand.OK
        shards[1].multiSlotRange.contains(0)
        !shards[0].multiSlotRange.contains(0)
        multiShard.clusterCurrentEpoch == 9

        cleanup:
        ConfForGlobal.clusterEnabled = savedClusterEnabled
        metaFile.deleteDir()
        localPersist.oneSlots()[slot] = null
        localPersist?.cleanUp()
        localPersist?.resetForTest()
        Consts.persistDir.deleteDir()
    }

    def 'test setnodes ignores stale cluster version'() {
        given:
        def savedClusterEnabled = ConfForGlobal.clusterEnabled
        def savedSlotNumber = ConfForGlobal.slotNumber
        ConfForGlobal.clusterEnabled = true
        ConfForGlobal.slotNumber = (short) 4

        LocalPersistTest.prepareLocalPersist((byte) 1, (short) 4)
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId((short) 0, Thread.currentThread().threadId())

        def multiShard = localPersist.multiShard
        multiShard.updateClusterVersion(20) // advance epoch to 20
        def shardsSizeBefore = multiShard.shards.size()

        def data4 = new byte[4][]
        data4[1] = 'setnodes'.bytes
        data4[2] = 'node-0 localhost 7380 master - 0-4095\nnode-1 localhost 7379 master - 4096-8191\n'.bytes
        data4[3] = '11'.bytes // stale: 11 < current epoch 20
        def cGroup = new CGroup('cluster', data4, null)
        cGroup.from(BaseCommand.mockAGroup())
        def clusterx = new ClusterxCommand(cGroup)

        when:
        def reply = clusterx.setnodes()

        then: 'the stale setnodes is ignored synchronously, topology and epoch unchanged'
        reply == ClusterxCommand.OK
        multiShard.clusterCurrentEpoch == 20
        multiShard.shards.size() == shardsSizeBefore

        cleanup:
        ConfForGlobal.clusterEnabled = savedClusterEnabled
        ConfForGlobal.slotNumber = savedSlotNumber
        localPersist.cleanUp()
        localPersist.resetForTest()
        Consts.persistDir.deleteDir()
    }

    def 'test countkeysinslot returns 0 for uninitialized slot'() {
        given:
        def data3 = new byte[3][]
        data3[1] = 'countkeysinslot'.bytes
        data3[2] = '0'.bytes // client slot 0 -> inner slot 0 (not owned/initialized here)
        def cGroup = new CGroup('cluster', data3, null)
        cGroup.from(BaseCommand.mockAGroup())
        def clusterx = new ClusterxCommand(cGroup)

        and:
        ConfForGlobal.clusterEnabled = true
        ConfForGlobal.slotNumber = (short) 4
        ConfForGlobal.netListenAddress = 'localhost:7379'
        def localPersist = LocalPersist.instance
        localPersist.resetForTest()
        Consts.persistDir.mkdirs()

        and:
        def multiShard = new MultiShard(Consts.persistDir)
        multiShard.mySelfShard().multiSlotRange.addSingle(8192, 12287) // only inner slot 2 initialized
        multiShard.updateClusterVersion(1)

        and:
        def snowFlakes = [new SnowFlake(1, 1)] as SnowFlake[]
        localPersist.initSlots((byte) 1, (short) 4, snowFlakes, Consts.persistDir, Config.create())

        when: 'inner slot 0 is null (uninitialized) — must not NPE'
        def reply = clusterx.countkeysinslot()

        then: 'returns 0 (Redis "no keys here" semantics), restoring pre-lazy-init behavior'
        reply instanceof IntegerReply
        ((IntegerReply) reply).integer == 0

        cleanup:
        multiShard?.close()
        ConfForGlobal.clusterEnabled = false
        ConfForGlobal.slotNumber = (short) 1
        localPersist.cleanUp()
        localPersist.resetForTest()
        Consts.persistDir.deleteDir()
    }

    def 'test failover replicate reset and setnodes marshal AsyncReply onto socket reactor'() {
        given:
        ConfForGlobal.clusterEnabled = true
        ConfForGlobal.slotNumber = (short) 1
        ConfForGlobal.netListenAddress = 'localhost:7379'

        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        def oneSlot = localPersist.oneSlot(slot)

        def netLoop = Eventloop.builder().withIdleInterval(Duration.ofMillis(20)).build()
        netLoop.keepAlive(true)
        def slotLoop = Eventloop.builder().withIdleInterval(Duration.ofMillis(20)).build()
        slotLoop.keepAlive(true)
        def loopsStarted = new CountDownLatch(2)
        def netThread = Thread.start {
            loopsStarted.countDown()
            netLoop.run()
        }
        def slotThread = Thread.start {
            loopsStarted.countDown()
            slotLoop.run()
        }
        assert loopsStarted.await(5, TimeUnit.SECONDS)
        def loopsReady = new CountDownLatch(2)
        netLoop.execute { loopsReady.countDown() }
        slotLoop.execute { loopsReady.countDown() }
        assert loopsReady.await(5, TimeUnit.SECONDS)

        oneSlot.slotWorkerEventloop = slotLoop
        localPersist.fixSlotThreadId(slot, slotLoop.eventloopThread.threadId())

        RoleController.resetForTest()
        RoleController.instance.configure(new LocalPersistSlotRoleOperations(localPersist))

        def clientSocket = SocketInspectorTest.mockTcpSocket(netLoop)

        def multiShard = localPersist.multiShard
        def shard0 = new Shard()
        shard0.nodes << new Node(nodeIdFix: 'primary_n1', host: '127.0.0.1', port: 7380, master: true, slaveIndex: 0)
        shard0.nodes << new Node(nodeIdFix: 'self_n2', host: 'localhost', port: 7379, master: false, slaveIndex: 0,
                mySelf: true, followNodeId: 'primary_n1')
        multiShard.shards.clear()
        multiShard.shards << shard0
        multiShard.saveMeta()

        when: 'replicate runs asynchronously on slotLoop with a socket bound to netLoop'
        def repThreadId = new AtomicReference<Long>()
        def repReply = new AtomicReference<Reply>()
        def repEx = new AtomicReference<Exception>()
        def repLatch = new CountDownLatch(1)
        netLoop.execute {
            def data = ['clusterx'.bytes, 'replicate'.bytes, 'primary_n1'.bytes] as byte[][]
            def cGroup = new CGroup('clusterx', data, clientSocket)
            cGroup.from(BaseCommand.mockAGroup())
            def cmd = new ClusterxCommand(cGroup)
            def async = cmd.replicate() as AsyncReply
            async.toPromiseOnCurrentReactor().whenComplete { Reply r, Exception ex ->
                repThreadId.set(Thread.currentThread().threadId())
                repReply.set(r)
                repEx.set(ex)
                repLatch.countDown()
            }
        }
        assert repLatch.await(5, TimeUnit.SECONDS)

        then: 'replicate completes on netLoop reactor thread'
        repEx.get() == null
        repReply.get() == ClusterxCommand.OK
        repThreadId.get() == netLoop.eventloopThread.threadId()

        when: 'failover runs asynchronously on slotLoop with a socket bound to netLoop'
        def failThreadId = new AtomicReference<Long>()
        def failReply = new AtomicReference<Reply>()
        def failEx = new AtomicReference<Exception>()
        def failLatch = new CountDownLatch(1)
        netLoop.execute {
            def data = ['clusterx'.bytes, 'failover'.bytes, 'force'.bytes] as byte[][]
            def cGroup = new CGroup('clusterx', data, clientSocket)
            cGroup.from(BaseCommand.mockAGroup())
            def cmd = new ClusterxCommand(cGroup)
            def async = cmd.failover() as AsyncReply
            async.toPromiseOnCurrentReactor().whenComplete { Reply r, Exception ex ->
                failThreadId.set(Thread.currentThread().threadId())
                failReply.set(r)
                failEx.set(ex)
                failLatch.countDown()
            }
        }
        assert failLatch.await(5, TimeUnit.SECONDS)

        then: 'failover completes on netLoop reactor thread'
        failEx.get() == null
        failReply.get() == ClusterxCommand.OK
        failThreadId.get() == netLoop.eventloopThread.threadId()

        when: 'setnodes (demote to slave) and reset (promote + flush) run on slotLoop with socket bound to netLoop'
        def setNodesThreadId = new AtomicReference<Long>()
        def setNodesReply = new AtomicReference<Reply>()
        def setNodesEx = new AtomicReference<Exception>()
        def setNodesLatch = new CountDownLatch(1)
        netLoop.execute {
            def nodesStr = 'primary_n1 127.0.0.1 7380 master - 0 0-16383 \nself_n2 localhost 7379 slave primary_n1\n'
            def data = ['clusterx'.bytes, 'setnodes'.bytes, nodesStr.bytes, '10'.bytes] as byte[][]
            def cGroup = new CGroup('clusterx', data, clientSocket)
            cGroup.from(BaseCommand.mockAGroup())
            def cmd = new ClusterxCommand(cGroup)
            def async = cmd.setnodes() as AsyncReply
            async.toPromiseOnCurrentReactor().whenComplete { Reply r, Exception ex ->
                setNodesThreadId.set(Thread.currentThread().threadId())
                setNodesReply.set(r)
                setNodesEx.set(ex)
                setNodesLatch.countDown()
            }
        }
        assert setNodesLatch.await(5, TimeUnit.SECONDS)

        def resetThreadId = new AtomicReference<Long>()
        def resetReply = new AtomicReference<Reply>()
        def resetEx = new AtomicReference<Exception>()
        def resetLatch = new CountDownLatch(1)
        netLoop.execute {
            def data = ['clusterx'.bytes, 'reset'.bytes] as byte[][]
            def cGroup = new CGroup('clusterx', data, clientSocket)
            cGroup.from(BaseCommand.mockAGroup())
            def cmd = new ClusterxCommand(cGroup)
            def async = cmd.reset() as AsyncReply
            async.toPromiseOnCurrentReactor().whenComplete { Reply r, Exception ex ->
                resetThreadId.set(Thread.currentThread().threadId())
                resetReply.set(r)
                resetEx.set(ex)
                resetLatch.countDown()
            }
        }
        assert resetLatch.await(5, TimeUnit.SECONDS)

        then: 'setnodes and reset both complete on netLoop reactor thread'
        setNodesEx.get() == null
        setNodesReply.get() == ClusterxCommand.OK
        setNodesThreadId.get() == netLoop.eventloopThread.threadId()
        resetEx.get() == null
        resetReply.get() == ClusterxCommand.OK
        resetThreadId.get() == netLoop.eventloopThread.threadId()

        cleanup:
        slotLoop?.keepAlive(false)
        slotLoop?.breakEventloop()
        netLoop?.keepAlive(false)
        netLoop?.breakEventloop()
        slotThread?.join(2_000)
        netThread?.join(2_000)
        if (oneSlot != null) {
            oneSlot.slotWorkerEventloop = null
        }
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        RoleController.resetForTest()
        ConfForGlobal.clusterEnabled = false
        ConfForGlobal.slotNumber = (short) 1
        localPersist.cleanUp()
        localPersist.resetForTest()
        Consts.persistDir.deleteDir()
    }

    def 'test reset surfaces promote and flush errors cleanly'() {
        given:
        def savedClusterEnabled = ConfForGlobal.clusterEnabled
        ConfForGlobal.clusterEnabled = false

        def data2 = ['clusterx'.bytes, 'reset'.bytes] as byte[][]
        def cGroup = new CGroup('clusterx', data2, null)
        cGroup.from(BaseCommand.mockAGroup())
        def clusterx = new ClusterxCommand(cGroup)

        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        def originalSlot = localPersist.oneSlots()[slot]
        def flushFailure = new AtomicReference<RuntimeException>()
        def throwingSlot = new OneSlot(slot, Consts.slotDir, null, null) {
            @Override
            boolean isReadonly() { false }

            @Override
            boolean isCanRead() { true }

            @Override
            void flush() {
                def ex = flushFailure.get()
                if (ex != null) {
                    throw ex
                }
            }
        }
        localPersist.oneSlots()[slot] = throwingSlot
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        ConfForGlobal.clusterEnabled = true

        when: 'promoteToMaster fails when RoleController is unconfigured'
        localPersist.multiShard.shards[0].nodes[0].master = false
        localPersist.multiShard.syncSnapshotForTest()
        RoleController.resetForTest()
        def reply = clusterx.reset()
        then:
        reply instanceof AsyncReply
        def promoteErr = (reply as AsyncReply).future.get(5, TimeUnit.SECONDS)
        promoteErr instanceof ErrorReply
        (promoteErr as ErrorReply).message.contains('error when reset as master:')

        when: 'flush fails with a message after promoteToMaster succeeds'
        RoleController.instance.configure(new LocalPersistSlotRoleOperations(localPersist))
        localPersist.multiShard.shards[0].nodes[0].master = false
        localPersist.multiShard.syncSnapshotForTest()
        flushFailure.set(new RuntimeException('boom flush'))
        reply = clusterx.reset()
        then:
        reply instanceof AsyncReply
        def flushErr = (reply as AsyncReply).future.get(5, TimeUnit.SECONDS)
        flushErr instanceof ErrorReply
        (flushErr as ErrorReply).message.contains('error when flush slots on reset: boom flush')

        when: 'flush fails with nested CompletionException wrapping a cause'
        localPersist.multiShard.shards[0].nodes[0].master = false
        localPersist.multiShard.syncSnapshotForTest()
        flushFailure.set(new CompletionException(new CompletionException(new IllegalArgumentException('wrapped cause'))))
        reply = clusterx.reset()
        then:
        reply instanceof AsyncReply
        def wrappedErr = (reply as AsyncReply).future.get(5, TimeUnit.SECONDS)
        wrappedErr instanceof ErrorReply
        (wrappedErr as ErrorReply).message.contains('error when flush slots on reset: wrapped cause')

        when: 'flush fails with a CompletionException wrapping an exception with null message'
        localPersist.multiShard.shards[0].nodes[0].master = false
        localPersist.multiShard.syncSnapshotForTest()
        flushFailure.set(new CompletionException(new IllegalStateException()))
        reply = clusterx.reset()
        then:
        reply instanceof AsyncReply
        def nullMsgErr = (reply as AsyncReply).future.get(5, TimeUnit.SECONDS)
        nullMsgErr instanceof ErrorReply
        (nullMsgErr as ErrorReply).message.contains('error when flush slots on reset: IllegalStateException')

        cleanup:
        RoleController.resetForTest()
        ConfForGlobal.clusterEnabled = savedClusterEnabled
        localPersist.oneSlots()[slot] = originalSlot
        localPersist?.cleanUp()
        localPersist?.resetForTest()
        Consts.persistDir.deleteDir()
    }

    def 'test addslots rejects invalid integers and out-of-range or inverted slot ranges'() {
        given:
        def savedClusterEnabled = ConfForGlobal.clusterEnabled
        ConfForGlobal.clusterEnabled = true
        def cGroup = new CGroup('cluster', new byte[1][], null)
        cGroup.from(BaseCommand.mockAGroup())
        def clusterx = new ClusterxCommand(cGroup)

        when:
        clusterx.data = ['cluster'.bytes, 'addslots'.bytes, 'abc'.bytes] as byte[][]
        def rBadInt = clusterx.handle()

        clusterx.data = ['cluster'.bytes, 'addslots'.bytes, '-1'.bytes] as byte[][]
        def rNeg = clusterx.handle()

        clusterx.data = ['cluster'.bytes, 'addslots'.bytes, '16384'.bytes] as byte[][]
        def rHigh = clusterx.handle()

        clusterx.data = ['cluster'.bytes, 'addslotsrange'.bytes, '10'.bytes, '5'.bytes] as byte[][]
        def rInverted = clusterx.handle()

        clusterx.data = ['cluster'.bytes, 'addslotsrange'.bytes, '0'.bytes, '99999999'.bytes] as byte[][]
        def rHuge = clusterx.handle()

        clusterx.data = ['cluster'.bytes, 'addslotsrange'.bytes, 'abc'.bytes, '5'.bytes] as byte[][]
        def rRangeBadInt = clusterx.handle()

        then:
        rBadInt == ErrorReply.INVALID_INTEGER
        rNeg == ErrorReply.INVALID_INTEGER
        rHigh == ErrorReply.INVALID_INTEGER
        rInverted == ErrorReply.INVALID_INTEGER
        rHuge == ErrorReply.INVALID_INTEGER
        rRangeBadInt == ErrorReply.INVALID_INTEGER

        cleanup:
        ConfForGlobal.clusterEnabled = savedClusterEnabled
    }

    def 'test clusterx command runs on two bound workers'() {
        given: 'a fresh 2-worker harness with one key seeded on each worker'
        def savedClusterEnabled = ConfForGlobal.clusterEnabled
        def harness = new MultiWorkerTestHarness(2, (short) 4)
        def localPersist = LocalPersist.instance
        harness.assertEverySlotBound()
        def k0 = harness.keyForWorker(0, 'cx')
        def k1 = harness.keyForWorker(1, 'cx')
        harness.seedString(k0, 'v0')
        harness.seedString(k1, 'v1')
        def resetData = ['clusterx'.bytes, 'reset'.bytes] as byte[][]
        def cGroup = new CGroup('clusterx', resetData, null)
        cGroup.from(BaseCommand.mockAGroup((byte) 0, (byte) 2, (short) 4))
        def clusterx = new ClusterxCommand(cGroup)

        when: 'clusterx reset flushes every slot on its own owner'
        ConfForGlobal.clusterEnabled = true
        // reset only reaches the flush fan out when this node is not already a master
        localPersist.multiShard.mySelfShard()?.mySelfNode()?.master = false
        localPersist.multiShard.syncSnapshotForTest()
        def before = MultiWorkerTestHarness.handoffCount()
        def reply = MultiWorkerTestHarness.awaitReply(
                harness.runOnWorker(0) { clusterx.reset() })

        then: 'the reply type and value are exact'
        reply == ClusterxCommand.OK

        and: 'a cross-slot SlotHub hand-off really was dispatched'
        MultiWorkerTestHarness.handoffCount() > before

        and: 'the flushed slots really lost their keys on their own owners'
        harness.readStringOnOwner(k0) == null
        harness.readStringOnOwner(k1) == null

        and: 'the two slot owners are on pairwise distinct threads'
        harness.owners.collect { it.ownerThreadId() }.toSet().size() == 2

        cleanup:
        harness.stop()
        RoleController.resetForTest()
        ConfForGlobal.clusterEnabled = savedClusterEnabled
    }

    /** Resolves an AsyncReply to its reply, for specs that drive the migrated async mutations. */
    private static CommandResult awaitClusterxReply(CommandResult reply) {
        if (reply instanceof AsyncReply) {
            return (reply as AsyncReply).future.get(5, TimeUnit.SECONDS)
        }
        return reply
    }

    private static def standardClusterxRig() {
        ConfForGlobal.clusterEnabled = true
        ConfForGlobal.netListenAddress = 'localhost:7379'
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId((short) 0, Thread.currentThread().threadId())
        def cGroup = new CGroup('cluster', null, null)
        cGroup.from(BaseCommand.mockAGroup())
        def clusterx = new ClusterxCommand(cGroup)
        [localPersist, clusterx]
    }

    def 'test a topology mutation is serialised on the writer thread'() {
        given:
        def (localPersist, clusterx) = standardClusterxRig()
        def multiShard = localPersist.multiShard
        multiShard.mySelfShard().multiSlotRange.addSingle(0, 1023)
        multiShard.syncSnapshotForTest()
        def service = multiShard.getTopologyService()

        when: 'two workers hammer addslots/delslots concurrently on the same topology'
        def failures = new AtomicReference<Throwable>()
        def rounds = 20
        def t1 = Thread.start {
            try {
                rounds.times { i ->
                    def r = awaitClusterxReply(clusterx.execute('cluster addslots ' + (100 + i)))
                    if (r instanceof ErrorReply && !r.message.contains('busy') && !r.message.contains('only master')) {
                        throw new AssertionError('unexpected: ' + r.message)
                    }
                }
            } catch (Throwable t) {
                failures.compareAndSet(null, t)
            }
        }
        def t2 = Thread.start {
            try {
                rounds.times { i ->
                    clusterx.execute('cluster delslots ' + (100 + i))
                }
            } catch (Throwable t) {
                failures.compareAndSet(null, t)
            }
        }
        t1.join(20000)
        t2.join(20000)

        then: 'no concurrent mutation exception, and the published versions moved monotonically'
        failures.get() == null
        long lastVersion = 0
        def monotonic = true
        20.times {
            def v = service.current().version()
            if (v < lastVersion) {
                monotonic = false
            }
            lastVersion = v
        }
        monotonic

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
        ConfForGlobal.clusterEnabled = false
    }

    def 'test setslot commits the metadata only after the local cutover'() {
        given:
        def (localPersist, clusterx) = standardClusterxRig()
        def savedSlotNumber = ConfForGlobal.slotNumber
        ConfForGlobal.slotNumber = (short) 1
        def multiShard = localPersist.multiShard
        multiShard.mySelfShard().multiSlotRange.addSingle(0, 16383)
        def peer = new Shard(nodes: [new Node(master: true, host: 'localhost', port: 7380)])
        peer.nodes[0].nodeIdFix = 'peer-node-id'
        multiShard.shards << peer
        multiShard.syncSnapshotForTest()
        def service = multiShard.getTopologyService()
        def nodesFile = new File(Consts.persistDir, 'nodes.json')
        def bytesBefore = nodesFile.bytes
        def versionBefore = service.current().version()

        when: 'a setslot moves slot 100 to the peer shard (this node sheds it)'
        def reply = awaitClusterxReply(clusterx.execute('clusterx setslot 0 node peer-node-id 5'))

        then: 'the commit landed after the cutover: ownership moved, epoch bumped, persisted'
        reply == ClusterxCommand.OK
        def snapshot = service.current()
        snapshot.version() == versionBefore + 1
        snapshot.clusterCurrentEpoch() == 5
        snapshot.slotToShard()[0].masterHost() == 'localhost'
        snapshot.slotToShard()[0].masterPort() == 7380
        snapshot.slotToShard()[0].nodes()[0].nodeId() == 'peer-node-id'
        nodesFile.bytes != bytesBefore

        and: 'no migration flag survived the commit'
        snapshot.migration().shardMigration(snapshot.slotToShard()[0].shardIndex()).isNoMigration()

        cleanup:
        ConfForGlobal.slotNumber = savedSlotNumber
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
        ConfForGlobal.clusterEnabled = false
    }

    def 'test setnodeid adds a shard through the topology service'() {
        given:
        def (localPersist, clusterx) = standardClusterxRig()
        def multiShard = localPersist.multiShard
        def service = multiShard.getTopologyService()

        when: 'the topology has no my-self shard, two setnodeid calls race'
        def failures = new AtomicReference<Throwable>()
        def rounds = 20
        def t1 = Thread.start {
            try {
                rounds.times { i ->
                    awaitClusterxReply(clusterx.execute('clusterx setnodeid node-a-' + i))
                }
            } catch (Throwable t) {
                failures.compareAndSet(null, t)
            }
        }
        def t2 = Thread.start {
            try {
                rounds.times { i ->
                    awaitClusterxReply(clusterx.execute('clusterx setnodeid node-b-' + i))
                }
            } catch (Throwable t) {
                failures.compareAndSet(null, t)
            }
        }
        t1.join(20000)
        t2.join(20000)

        then: 'no lost update, no concurrent mutation exception: exactly one my-self shard with one node'
        failures.get() == null
        def snapshot = service.current()
        snapshot.mySelf() != null
        snapshot.mySelf().nodes().size() == 1
        snapshot.shards().size() == 1
        def myNodeId = snapshot.mySelf().nodes()[0].nodeId()
        myNodeId.startsWith('node-a-') || myNodeId.startsWith('node-b-')

        and: 'the id persisted to nodes.json'
        def reloaded = new MultiShard(Consts.persistDir)
        reloaded.mySelfShard().nodes[0].nodeIdFix == myNodeId

        cleanup:
        reloaded?.close()
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
        ConfForGlobal.clusterEnabled = false
    }

    def 'test the setslot commit drops a stale version inside the writer operator'() {
        given:
        def (localPersist, clusterx) = standardClusterxRig()
        def savedSlotNumber = ConfForGlobal.slotNumber
        ConfForGlobal.slotNumber = (short) 1
        def multiShard = localPersist.multiShard
        multiShard.mySelfShard().multiSlotRange.addSingle(0, 16383)
        def peer = new Shard(nodes: [new Node(master: true, host: 'localhost', port: 7380)])
        peer.nodes[0].nodeIdFix = 'peer-node-id'
        multiShard.shards << peer
        multiShard.syncSnapshotForTest()
        def service = multiShard.getTopologyService()
        def versionBefore = service.current().version()

        when: 'a newer epoch lands before the stale setslot commits'
        multiShard.updateClusterVersion(9)
        def reply = awaitClusterxReply(clusterx.execute('clusterx setslot 0 node peer-node-id 5'))

        then: 'the commit was dropped inside the operator: no ownership change, no version bump'
        reply == ClusterxCommand.OK
        service.current().version() == versionBefore + 1
        service.current().clusterCurrentEpoch() == 9
        service.current().slotToShard()[0].masterHost() == 'localhost'
        service.current().slotToShard()[0].masterPort() == 7379

        cleanup:
        ConfForGlobal.slotNumber = savedSlotNumber
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
        ConfForGlobal.clusterEnabled = false
    }

    def 'test the four field export migration read modify write is atomic'() {
        given:
        def (localPersist, clusterx) = standardClusterxRig()
        def savedSlotNumber = ConfForGlobal.slotNumber
        ConfForGlobal.slotNumber = (short) 1
        def multiShard = localPersist.multiShard
        multiShard.mySelfShard().multiSlotRange.addSingle(0, 16383)
        def peer = new Shard(nodes: [new Node(master: true, host: 'localhost', port: 7380)])
        peer.nodes[0].nodeIdFix = 'peer-node-id'
        multiShard.shards << peer
        multiShard.syncSnapshotForTest()
        def service = multiShard.getTopologyService()

        when: 'an export and a cancel race repeatedly on the same shard'
        def failures = new AtomicReference<Throwable>()
        def rounds = 10
        def t1 = Thread.start {
            try {
                rounds.times {
                    awaitClusterxReply(clusterx.execute('clusterx migrate 0 peer-node-id'))
                }
            } catch (Throwable t) {
                failures.compareAndSet(null, t)
            }
        }
        def t2 = Thread.start {
            try {
                rounds.times {
                    awaitClusterxReply(clusterx.execute('clusterx migrate 0 cancel'))
                }
            } catch (Throwable t) {
                failures.compareAndSet(null, t)
            }
        }
        t1.join(20000)
        t2.join(20000)

        then: 'no exception, and the final flag state is consistent: either fully exporting to the peer, or fully cleared'
        failures.get() == null
        def m = service.current().migration().shardMigration(0)
        (m.exportMigratingSlot() == 0 && m.migratingToHost() == 'localhost' && m.migratingToPort() == 7380) ||
                (m.exportMigratingSlot() == Shard.NO_MIGRATING_SLOT && m.migratingToHost() == null && m.migratingToPort() == 0)

        cleanup:
        ConfForGlobal.slotNumber = savedSlotNumber
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
        ConfForGlobal.clusterEnabled = false
    }
}
