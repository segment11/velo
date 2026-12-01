package io.velo.repl.cluster.watch

import groovy.transform.CompileStatic
import groovy.util.logging.Slf4j
import io.velo.ConfForGlobal
import org.apache.curator.framework.CuratorFramework
import org.apache.curator.framework.CuratorFrameworkFactory
import org.apache.curator.framework.recipes.leader.LeaderLatch
import org.apache.curator.framework.state.ConnectionState
import org.apache.curator.retry.ExponentialBackoffRetry

/**
 * Self-contained ZooKeeper / Curator leader-latch client used solely by the standalone
 * {@code cluster/watch} Guarder and {@link FailoverManager} tool.
 */
@CompileStatic
@Slf4j
class ClusterWatchZkClient {
    static final String LEADER_LATCH_NODE_NAME = 'leader_latch'
    static final String LEADER_LATCH_PATH = '/' + LEADER_LATCH_NODE_NAME

    private static final ClusterWatchZkClient INSTANCE = new ClusterWatchZkClient()

    static ClusterWatchZkClient getInstance() {
        return INSTANCE
    }

    String zookeeperConnectString
    String zookeeperRootPath = '/velo/failover_manager'
    int zookeeperSessionTimeoutMs = 30000
    int zookeeperConnectionTimeoutMs = 10000

    private CuratorFramework client
    private LeaderLatch leaderLatch
    private volatile boolean isConnected = false
    private volatile String lastGetMasterListenAddressAsSlave

    CuratorFramework getClient() {
        return client
    }

    String getLastGetMasterListenAddressAsSlave() {
        return lastGetMasterListenAddressAsSlave
    }

    synchronized boolean hasLeadership() {
        if (leaderLatch == null) {
            return false
        }
        return leaderLatch.hasLeadership()
    }

    synchronized String tryConnectAndGetMasterListenAddress(boolean doStartLeaderLatch) {
        if (zookeeperConnectString == null || zookeeperConnectString.isEmpty()) {
            return null
        }

        if (client == null) {
            def retryPolicy = new ExponentialBackoffRetry(1000, 3)
            client = CuratorFrameworkFactory.builder()
                    .connectString(zookeeperConnectString)
                    .sessionTimeoutMs(zookeeperSessionTimeoutMs)
                    .connectionTimeoutMs(zookeeperConnectionTimeoutMs)
                    .retryPolicy(retryPolicy)
                    .build()
            client.getConnectionStateListenable().addListener { CuratorFramework c, ConnectionState newState ->
                isConnected = (newState == ConnectionState.CONNECTED || newState == ConnectionState.RECONNECTED)
                log.info 'cluster watch zk connection state changed: {}', newState
            }
            client.start()
            try {
                client.blockUntilConnected()
                isConnected = true
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt()
                log.error 'cluster watch zk connect interrupted', e
                return null
            }
        }

        if (!isConnected) {
            return null
        }

        if (doStartLeaderLatch && leaderLatch == null) {
            def latchPath = zookeeperRootPath + LEADER_LATCH_PATH
            def id = ConfForGlobal.announcedHostPortString() ?: ConfForGlobal.netListenAddress
            leaderLatch = new LeaderLatch(client, latchPath, id)
            try {
                leaderLatch.start()
            } catch (Exception e) {
                log.error 'cluster watch zk start leader latch error', e
                leaderLatch = null
                return null
            }
        }

        if (leaderLatch == null) {
            return null
        }

        try {
            def leader = leaderLatch.getLeader()
            if (leader != null && leader.isLeader()) {
                def leaderId = leader.getId()
                if (!leaderLatch.hasLeadership()) {
                    lastGetMasterListenAddressAsSlave = leaderId
                }
                return leaderId
            }
        } catch (Exception e) {
            log.error 'cluster watch zk get leader error', e
        }
        return null
    }

    synchronized void cleanUp() {
        if (leaderLatch != null) {
            try {
                leaderLatch.close()
            } catch (Exception e) {
                log.warn 'cluster watch zk close leader latch error', e
            }
            leaderLatch = null
        }
        if (client != null) {
            try {
                client.close()
            } catch (Exception e) {
                log.warn 'cluster watch zk close client error', e
            }
            client = null
        }
        isConnected = false
    }
}
