package io.velo.repl.cluster

import java.nio.file.Files
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference

import spock.lang.Specification

import io.velo.ConfForGlobal
import io.velo.persist.Consts
import io.velo.persist.LocalPersist
import io.velo.persist.LocalPersistTest

class TopologyServiceTest extends Specification {

    /** Two shards: this node masters 0..8191, another node masters 8192..16383. */
    private static ArrayList<Shard> twoShards(String selfHost = 'localhost', int selfPort = 7379) {
        def s1 = new Shard(nodes: [new Node(master: true, mySelf: true, host: selfHost, port: selfPort)])
        s1.multiSlotRange.addSingle(0, 8191)
        def s2 = new Shard(nodes: [new Node(master: true, host: 'localhost', port: 7380)])
        s2.multiSlotRange.addSingle(8192, 16383)
        [s1, s2] as ArrayList<Shard>
    }

    def 'test apply persists before it publishes'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        ConfForGlobal.netListenAddress = 'localhost:7379'
        def tmpDir = Files.createTempDirectory('topology-svc-p1-').toFile()
        def multiShard = new MultiShard(tmpDir)
        multiShard.refreshAllShards(twoShards(), 7)
        def versionBefore = multiShard.getTopologyService().current().version()
        def currentEpochBefore = multiShard.getClusterCurrentEpoch()
        def myEpochBefore = multiShard.getClusterMyEpoch()
        def nodesJsonBefore = new File(tmpDir, MultiShard.metaFileName).text

        when: 'the persist fails, so nothing may be published'
        def tmpBlocker = new File(tmpDir, MultiShard.metaFileName + '.tmp')
        assert tmpBlocker.mkdir()
        boolean saveThrew = false
        try {
            multiShard.updateClusterVersion(9)
        } catch (IOException ignored) {
            saveThrew = true
        } finally {
            tmpBlocker.deleteDir()
        }

        then: 'the IOException surfaced synchronously to the caller'
        saveThrew

        and: 'the snapshot keeps the previous version and epochs — never a partial mutation'
        def current = multiShard.getTopologyService().current()
        current.version() == versionBefore
        current.clusterCurrentEpoch() == currentEpochBefore
        current.clusterMyEpoch() == myEpochBefore

        and: 'MultiShard committed nothing either'
        multiShard.getClusterCurrentEpoch() == currentEpochBefore
        multiShard.getClusterMyEpoch() == myEpochBefore

        and: 'nodes.json is byte-identical'
        new File(tmpDir, MultiShard.metaFileName).text == nodesJsonBefore

        cleanup:
        multiShard?.close()
        tmpDir?.deleteDir()
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test concurrent apply and readers see a monotonic version and never a partial mutation'() {
        given: 'a standalone service with a no-op persist hook, seeded with two shards'
        def persistCalls = new AtomicInteger()
        def service = new TopologyService({ shards, myEpoch, currentEpoch -> persistCalls.incrementAndGet() })
        service.seedCanonical(twoShards(), 1, 1)

        and: '16 reader threads watching the published snapshots'
        def stop = new AtomicBoolean(false)
        def failure = new AtomicReference<Throwable>()
        def ready = new CountDownLatch(16)
        def readers = (1..16).collect {
            Thread.start {
                ready.countDown()
                try {
                    long lastVersion = 0
                    int lastEpoch = 0
                    while (!stop.get() && failure.get() == null) {
                        def s = service.current()
                        if (s.version() < lastVersion) {
                            failure.compareAndSet(null, new AssertionError("version went back: " + s.version() + " < " + lastVersion))
                        }
                        if (s.clusterCurrentEpoch() < lastEpoch) {
                            failure.compareAndSet(null, new AssertionError("epoch went back: " + s.clusterCurrentEpoch() + " < " + lastEpoch))
                        }
                        lastVersion = s.version()
                        lastEpoch = s.clusterCurrentEpoch()
                    }
                } catch (Throwable t) {
                    failure.compareAndSet(null, t)
                }
            }
        }
        assert ready.await(5, TimeUnit.SECONDS)

        when: '1000 mutations are applied through the single writer'
        def futures = (1..1000).collect { i ->
            service.apply { builder ->
                builder.setClusterCurrentEpoch(builder.clusterCurrentEpoch() + 1)
                builder.setBumpMyEpochOnPersist(true)
                builder
            }
        }
        futures.each { it.get(10, TimeUnit.SECONDS) }
        stop.set(true)
        readers.each { it.join(5000) }

        then: 'every apply committed, no reader ever saw a partial or regressed snapshot'
        failure.get() == null
        persistCalls.get() == 1000
        service.current().version() == 1001L
        service.current().clusterCurrentEpoch() == 1001
        service.current().clusterMyEpoch() == 1001

        cleanup:
        service?.close()
    }

    def 'test a reader never blocks on the writer'() {
        given: 'a service whose persist is slow'
        def service = new TopologyService({ shards, myEpoch, currentEpoch -> sleep(300) })
        service.seedCanonical(twoShards(), 1, 1)

        when: 'a slow apply is in flight'
        def f = service.apply { builder ->
            builder.setClusterCurrentEpoch(builder.clusterCurrentEpoch() + 1)
            builder
        }

        and: 'a reader reads the published snapshot immediately'
        long begin = System.currentTimeMillis()
        def seen = service.current()
        long elapsed = System.currentTimeMillis() - begin

        then: 'the read returned the pre-apply snapshot at once, without waiting for the writer'
        seen.version() == 1L
        elapsed < 100L

        when: 'the slow apply finishes'
        f.get(5, TimeUnit.SECONDS)

        then: 'the new snapshot is published with the bumped epoch'
        service.current().clusterCurrentEpoch() == 2

        cleanup:
        service?.close()
    }

    def 'test snapshot first last next client slot helpers match multi shard'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        ConfForGlobal.netListenAddress = 'localhost:7379'
        def tmpDir = Files.createTempDirectory('topology-svc-helpers-').toFile()
        def multiShard = new MultiShard(tmpDir)

        when: 'two shards are applied at version 1'
        multiShard.refreshAllShards(twoShards(), 1)
        def snapshot = multiShard.getTopologyService().current()

        then: 'the slot helpers match the MultiShard readers'
        snapshot.firstToClientSlot() == multiShard.firstToClientSlot()
        snapshot.lastToClientSlot() == multiShard.lastToClientSlot()
        snapshot.nextToClientSlot(0) == multiShard.nextToClientSlot(0)
        snapshot.nextToClientSlot(8191) == multiShard.nextToClientSlot(8191)
        snapshot.nextToClientSlot(16383) == null
        snapshot.firstToClientSlot() == 0
        snapshot.lastToClientSlot() == 16383
        snapshot.nextToClientSlot(5000) == 8192

        and: 'both epochs are published'
        snapshot.clusterMyEpoch() == multiShard.getClusterMyEpoch()
        snapshot.clusterCurrentEpoch() == multiShard.getClusterCurrentEpoch()

        and: 'the shard views carry the ranges, nodes and the my-self view'
        snapshot.shards().size() == 2
        def shard0 = snapshot.shards()[0]
        def shard1 = snapshot.shards()[1]
        snapshot.slotToShard()[0] == shard0
        snapshot.slotToShard()[8191] == shard0
        snapshot.slotToShard()[8192] == shard1
        snapshot.slotToShard()[16383] == shard1
        snapshot.mySelf() == shard0
        snapshot.mySelf().mySelfNode().host() == 'localhost'
        snapshot.mySelf().mySelfNode().port() == 7379
        snapshot.mySelf().mySelfNode().isMySelf()
        snapshot.mySelf().mySelfNode().isMaster()
        snapshot.mySelf().masterHost() == 'localhost'
        snapshot.mySelf().masterPort() == 7379
        !shard1.mySelfNode()
        shard1.masterHost() == 'localhost'
        shard1.masterPort() == 7380
        shard0.contains(0)
        shard0.contains(8191)
        !shard0.contains(8192)
        shard1.contains(16383)
        shard0.shardIndex() == 0
        shard1.shardIndex() == 1

        and: 'the node view carries every field of the live node'
        def liveNode = multiShard.shards[0].nodes[0]
        def nodeView = shard0.nodes()[0]
        nodeView.host() == liveNode.host
        nodeView.port() == liveNode.port
        nodeView.nodeId() == liveNode.nodeId()
        nodeView.isMaster() == liveNode.isMaster()
        nodeView.isMySelf() == liveNode.isMySelf()
        nodeView.followNodeId() == liveNode.getFollowNodeId()
        nodeView.slaveIndex() == liveNode.slaveIndex
        shard0.nodes().size() == 1

        when: 'the returned ranges are mutated by a caller'
        def ranges = shard0.slotRanges()
        int liveBegin = multiShard.shards[0].multiSlotRange.list[0].begin
        ranges[0].begin = -1
        def nodesCopy = shard0.nodes()

        then: 'the live shard is unaffected — the view holds publish-time copies of its ranges'
        multiShard.shards[0].multiSlotRange.list[0].begin == liveBegin

        and: 'the nodes list is an immutable copy'
        when:
        nodesCopy.add(new NodeView('n', 'h', 1, true, false, null, 0))
        then:
        thrown(UnsupportedOperationException)

        cleanup:
        multiShard?.close()
        tmpDir?.deleteDir()
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }
    def 'test reset via the writer chain and the empty master and null node views'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        ConfForGlobal.netListenAddress = 'localhost:7379'
        def tmpDir = Files.createTempDirectory('topology-svc-reset-').toFile()
        def multiShard = new MultiShard(tmpDir)
        multiShard.refreshAllShards(twoShards(), 5)
        def versionBefore = multiShard.getTopologyService().current().version()

        when: 'reset(true) rebuilds a single-shard topology with zeroed epochs'
        multiShard.reset(true)

        then: 'the local fields and the published snapshot agree on the fresh topology'
        multiShard.clusterMyEpoch == 0
        multiShard.clusterCurrentEpoch == 0
        def snapshot = multiShard.getTopologyService().current()
        snapshot.version() == versionBefore + 1
        snapshot.clusterMyEpoch() == 0
        snapshot.clusterCurrentEpoch() == 0
        snapshot.shards().size() == 1
        snapshot.mySelf() != null

        and: 'a reload of nodes.json sees the zeroed epochs'
        def reloaded = new MultiShard(tmpDir)
        reloaded.clusterMyEpoch == 0
        reloaded.clusterCurrentEpoch == 0

        when: 'reset(false) keeps the epochs but bumps my epoch on persist'
        multiShard.reset(false)

        then:
        multiShard.clusterMyEpoch == 1
        multiShard.clusterCurrentEpoch == 0

        and: 'a shard view without any master answers null/0 master accessors'
        def replicaOnlyShard = new Shard(nodes: [new Node(master: false, host: 'h', port: 1)])
        def view = new ShardView(0, replicaOnlyShard)
        view.masterHost() == null
        view.masterPort() == 0
        view.mySelfNode() == null

        and: 'the degenerate null-node view answers the defaults'
        new NodeView(null).nodeId() == null
        new NodeView(null).host() == null
        new NodeView(null).port() == 0
        !new NodeView(null).isMaster()
        !new NodeView(null).isMySelf()
        new NodeView(null).followNodeId() == null
        new NodeView(null).slaveIndex() == 0

        cleanup:
        multiShard?.close()
        reloaded?.close()
        tmpDir?.deleteDir()
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test the writer wrapper rethrows operator failures and interrupted waits'() {
        given:
        def service = new TopologyService({ shards, myEpoch, currentEpoch -> })
        service.seedCanonical(twoShards(), 1, 1)

        when: 'the operator throws a RuntimeException'
        service.applyOnWriterThread { builder ->
            throw new IllegalStateException('bad operator')
        }

        then: 'it surfaces as-is and nothing is published'
        thrown(IllegalStateException)
        service.current().version() == 1L

        when: 'the waiting caller is interrupted while a slow persist runs'
        def slowPersist = new TopologyService({ shards, my, cur -> sleep(400) })
        slowPersist.seedCanonical(twoShards(), 1, 1)
        def holder = new AtomicReference<RuntimeException>()
        def waiter = Thread.start {
            try {
                slowPersist.applyOnWriterThread { builder ->
                    builder.setClusterCurrentEpoch(builder.clusterCurrentEpoch() + 1)
                    builder
                }
            } catch (RuntimeException e) {
                holder.set(e)
            }
        }
        sleep(100)
        waiter.interrupt()
        waiter.join(5000)

        then: 'the wait fails with the interrupted marker and the writer still commits its chain'
        holder.get() != null
        holder.get().cause instanceof InterruptedException
        service.current().version() == 1L

        cleanup:
        service?.close()
        slowPersist?.close()
    }

    def 'test a rejected operator persists and publishes nothing'() {
        given:
        def service = new TopologyService({ shards, myEpoch, currentEpoch -> })
        service.seedCanonical(twoShards(), 1, 1)

        when: 'the operator rejects the mutation by returning null'
        def committed = service.applyOnWriterThread { builder ->
            builder.setClusterCurrentEpoch(builder.clusterCurrentEpoch() + 1)
            null
        }

        then: 'nothing was persisted and nothing was published'
        committed == null
        service.current().version() == 1L
        service.current().clusterCurrentEpoch() == 1

        cleanup:
        service?.close()
    }

    def 'test an interrupted seeding wait reports the interrupt'() {
        given: 'a writer held busy by a slow apply, so the seeding has to queue behind it'
        def slowPersist = new TopologyService({ shards, my, cur -> sleep(400) })
        slowPersist.seedCanonical(twoShards(), 1, 1)
        slowPersist.apply { builder ->
            builder.setClusterCurrentEpoch(builder.clusterCurrentEpoch() + 1)
            builder
        }
        def holder = new AtomicReference<RuntimeException>()
        def seeder = Thread.start {
            try {
                slowPersist.seedCanonical(twoShards(), 2, 2)
            } catch (RuntimeException e) {
                holder.set(e)
            }
        }
        sleep(100)

        when: 'the seeding caller is interrupted while waiting'
        seeder.interrupt()
        seeder.join(5000)

        then: 'the wait reports the interrupt — failing the caller, not the queued work'
        holder.get() != null
        holder.get().cause instanceof InterruptedException

        and: 'the writer still committed the slow apply and then the queued seeding, in order'
        long deadline = System.currentTimeMillis() + 3000
        while (System.currentTimeMillis() < deadline && slowPersist.current().version() < 3L) {
            sleep(20)
        }
        slowPersist.current().version() == 3L
        slowPersist.current().clusterCurrentEpoch() == 2
        slowPersist.current().clusterMyEpoch() == 2

        cleanup:
        slowPersist?.close()
    }

    def 'test snapshot slot helpers on unsorted shard orders'() {
        given: 'a low, a mid and a high shard, published in both orders'
        def low = new Shard(nodes: [new Node(master: true, host: 'h', port: 1)])
        low.multiSlotRange.addSingle(0, 100)
        def mid = new Shard(nodes: [new Node(master: true, host: 'h2', port: 2)])
        mid.multiSlotRange.addSingle(150, 180)
        def high = new Shard(nodes: [new Node(master: true, host: 'h3', port: 3)])
        high.multiSlotRange.addSingle(200, 300)
        def lowView = new ShardView(0, low)
        def midView = new ShardView(1, mid)
        def highView = new ShardView(2, high)
        def ordered = new TopologySnapshot(1L, 1, 1, [lowView, midView, highView],
                new ShardView[MultiShard.TO_CLIENT_SLOT_NUMBER], null, MigrationState.EMPTY)
        def reversed = new TopologySnapshot(2L, 1, 1, [highView, midView, lowView],
                new ShardView[MultiShard.TO_CLIENT_SLOT_NUMBER], null, MigrationState.EMPTY)

        expect: 'the min/max helpers agree regardless of the published order'
        ordered.firstToClientSlot() == 0
        reversed.firstToClientSlot() == 0
        ordered.lastToClientSlot() == 300
        reversed.lastToClientSlot() == 300

        and: 'the next helper skips the ranges of the slot and keeps the smallest begin above it'
        ordered.nextToClientSlot(0) == 150
        ordered.nextToClientSlot(50) == 150
        ordered.nextToClientSlot(100) == 150
        ordered.nextToClientSlot(120) == 150
        ordered.nextToClientSlot(150) == 200
        ordered.nextToClientSlot(180) == 200
        ordered.nextToClientSlot(300) == null
        reversed.nextToClientSlot(100) == 150
        reversed.nextToClientSlot(199) == 200
        reversed.nextToClientSlot(299) == null
    }

    def 'test update migration publishes without writing nodes json'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        ConfForGlobal.netListenAddress = 'localhost:7379'
        def tmpDir = Files.createTempDirectory('topology-svc-migration-').toFile()
        def multiShard = new MultiShard(tmpDir)
        multiShard.refreshAllShards(twoShards(), 1)
        def service = multiShard.getTopologyService()
        def nodesFile = new File(tmpDir, MultiShard.metaFileName)
        def bytesBefore = nodesFile.bytes
        def mtimeBefore = nodesFile.lastModified()
        def versionBefore = service.current().version()

        when: 'the transient migration state changes on the writer thread'
        def snapshot = service.updateMigration({ state ->
            state.withShardMigration(new MigrationState.ShardMigration(0,
                    Shard.NO_MIGRATING_SLOT, 0, 'localhost', 7380))
        }).get(5, TimeUnit.SECONDS)

        then: 'the new snapshot carries it, with a new version'
        snapshot.version() == versionBefore + 1
        snapshot.migration().shardMigration(0).exportMigratingSlot() == 0
        snapshot.migration().shardMigration(0).migratingToHost() == 'localhost'
        snapshot.migration().shardMigration(0).migratingToPort() == 7380
        snapshot.migration().shardMigration(1) == MigrationState.ShardMigration.defaultValue(1)
        service.current().migration().shardMigration(0).migratingToPort() == 7380

        and: 'a shard that never carried migration answers the default, which reports no migration'
        snapshot.migration().shardMigration(1).isNoMigration()

        when: 'another shard gets its own migration state'
        def snapshot2 = service.updateMigration({ state ->
            state.withShardMigration(new MigrationState.ShardMigration(1,
                    5, Shard.NO_MIGRATING_SLOT, null, 0))
        }).get(5, TimeUnit.SECONDS)

        then: 'both shards are carried, sorted by index, each keeping its own flags'
        snapshot2.migration().shards().size() == 2
        snapshot2.migration().shardMigration(0).migratingToHost() == 'localhost'
        snapshot2.migration().shardMigration(1).importMigratingSlot() == 5
        snapshot2.migration().shardMigration(1).isNoMigration() == false

        and: 'nodes.json is untouched — same bytes, same mtime'
        nodesFile.bytes == bytesBefore
        nodesFile.lastModified() == mtimeBefore

        when: 'a normal apply runs — still the only persisting path'
        multiShard.updateClusterVersion(2)

        then: 'nodes.json changed and the migration state carried into the new snapshot'
        nodesFile.bytes != bytesBefore
        service.current().clusterCurrentEpoch() == 2
        service.current().migration().shardMigration(0).migratingToPort() == 7380

        cleanup:
        multiShard?.close()
        tmpDir?.deleteDir()
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test update migration reproduces the four field read modify write atomically'() {
        given:
        def service = new TopologyService({ shards, myEpoch, currentEpoch -> })
        service.seedCanonical(twoShards(), 1, 1)

        when: 'two concurrent four-field read-modify-writes race on the same shard'
        def f1 = service.updateMigration({ state ->
            state.withShardMigration(new MigrationState.ShardMigration(0,
                    Shard.NO_MIGRATING_SLOT, 0, 'host-one', 7380))
        })
        def f2 = service.updateMigration({ state ->
            // the :755-764 idempotent-retry shape: skip when the target already matches
            def current = state.shardMigration(0)
            if (current.migratingToHost() == 'host-two' && current.migratingToPort() == 7381) {
                return state
            }
            state.withShardMigration(new MigrationState.ShardMigration(0,
                    Shard.NO_MIGRATING_SLOT, 0, 'host-two', 7381))
        })
        f1.get(5, TimeUnit.SECONDS)
        f2.get(5, TimeUnit.SECONDS)

        then: 'the final state is exactly one operator\'s full write, never a mix of the two'
        def m = service.current().migration().shardMigration(0)
        m.importMigratingSlot() == Shard.NO_MIGRATING_SLOT
        m.exportMigratingSlot() == 0
        (m.migratingToHost() == 'host-one' && m.migratingToPort() == 7380) ||
                (m.migratingToHost() == 'host-two' && m.migratingToPort() == 7381)

        cleanup:
        service?.close()
    }
}
