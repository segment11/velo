package io.velo.repl.cluster

import spock.lang.IgnoreIf

/**
 * Opt-in process-level cluster regression tests.
 *
 * Run only when explicitly requested:
 *   VELO_CLUSTER_MANUAL=true ./gradlew :test --tests "io.velo.repl.cluster.ClusterMigrationFailoverManualTest" --rerun-tasks
 *
 * The temp base dir (per-node data and server logs) is deleted after each run; add
 * VELO_CLUSTER_KEEP_DIR=true to keep it for post-mortem when a scenario fails.
 */
@IgnoreIf({ System.getenv('VELO_CLUSTER_MANUAL') != 'true' && System.getProperty('velo.cluster.manual') != 'true' })
class ClusterMigrationFailoverManualTest extends ClusterxBase {
    def 'manual repro: slot migration should preserve data on the new owner and target shard replica'() {
        given:
        startCluster()
        bootstrapInitialTopology()
        def key = findKeyForSlot(0)
        assert nodes[0].jedis.set(key, 'before-migrate') == 'OK'
        assert nodes[0].jedis.get(key) == 'before-migrate'

        when:
        // the documented sequence: import on the target, export on the source, wait for the catch-up,
        // resync the target shard's replica, then cut over with the target first and the source last
        migrateSlot(0, nodes[0], nodes[1], [nodes[3]])

        then:
        movedFrom(nodes[0], key)
        nodes[1].jedis.get(key) == 'before-migrate'

        and: 'the new owner does not report a migration in flight any more'
        clusterInfo(nodes[1]).contains('migrating_state:success')
        clusterInfo(nodes[1]).contains('import_migrating_slot:-1')

        and: 'the target shard replica published an import marker too, for the pre-cutover resync, and it is cleared as well'
        clusterInfo(nodes[3]).contains('migrating_state:success')
        clusterInfo(nodes[3]).contains('import_migrating_slot:-1')

        when: 'an abort is issued on the new owner'
        def abortReply = {
            try {
                status(manage(nodes[1], 'slot', '0', 'migrate_from_abort'))
            } catch (Exception e) {
                "ERR: ${e.message}"
            }
        }()

        then: 'the abort does not destroy the migrated data'
        abortReply == 'OK' || abortReply.startsWith('ERR')
        nodes[1].jedis.get(key) == 'before-migrate'

        and: 'node3 is node1\'s replica; velo routes by shard (MultiWorkerServer.checkMoved), so a replica in the owning shard serves reads locally without READONLY'
        waitForValue(nodes[3], key, 'before-migrate')
    }

    def 'manual repro: forced failover should preserve replicated data on promoted replica'() {
        given:
        startCluster()
        bootstrapInitialTopology()
        def key = findKeyForSlot(STEP)
        assert nodes[1].jedis.set(key, 'before-failover') == 'OK'
        // node3 is node1's replica and serves shard-local reads (see the migration test's note).
        waitForValue(nodes[3], key, 'before-failover')

        when:
        // failover promotes node3; broadcastSetNodes then publishes the new topology at the harness's
        // own monotonic clusterVersion. This assumes 'failover force' does not itself bump the shard
        // version past it, otherwise the SETNODES would be rejected as stale and time out.
        assert status(clusterx(nodes[3], 'failover', 'force')) == 'OK'
        broadcastSetNodes(failoverNodesArgs(false))

        then:
        clusterInfo(nodes[3]).contains('cluster_state:ok')
        nodes[3].jedis.get(key) == 'before-failover'
    }
}
