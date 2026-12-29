package io.velo.repl.cluster.watch

import java.util.concurrent.TimeUnit

import groovy.transform.CompileStatic
import groovy.util.logging.Slf4j
import org.apache.curator.framework.CuratorFramework
import org.apache.curator.framework.CuratorFrameworkFactory
import org.apache.curator.framework.recipes.leader.LeaderLatch
import org.apache.curator.framework.state.ConnectionState
import org.apache.curator.retry.ExponentialBackoffRetry

import io.velo.ConfForGlobal
import io.velo.HostAndPort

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

    private volatile CuratorFramework client
    private volatile LeaderLatch leaderLatch
    private volatile boolean isConnected = false
    private volatile String lastGetMasterListenAddressAsSlave

    /**
     * Parses a ZooKeeper connect string (single host, comma-separated ensemble, optional {@code /chroot})
     * into individual {@link HostAndPort} endpoints.
     *
     * @param connectString ZooKeeper connect string
     * @return list of parsed endpoints
     */
    static List<HostAndPort> parseConnectEndpoints(String connectString) {
        if (connectString == null || connectString.trim().isEmpty()) {
            return []
        }
        int slashIdx = connectString.indexOf('/')
        String hostList = slashIdx >= 0 ? connectString.substring(0, slashIdx) : connectString
        List<HostAndPort> endpoints = []
        for (String token : hostList.split(',')) {
            String trimmed = token.trim()
            if (!trimmed.isEmpty()) {
                endpoints.add(HostAndPort.parse(trimmed))
            }
        }
        return endpoints
    }

    CuratorFramework getClient() {
        return client
    }

    String getLastGetMasterListenAddressAsSlave() {
        return lastGetMasterListenAddressAsSlave
    }

    boolean hasLeadership() {
        def latch = leaderLatch
        if (latch == null) {
            return false
        }
        return latch.hasLeadership()
    }

    synchronized String tryConnectAndGetMasterListenAddress(boolean doStartLeaderLatch) {
        if (zookeeperConnectString == null || zookeeperConnectString.isEmpty()) {
            return null
        }

        if (client == null) {
            def retryPolicy = new ExponentialBackoffRetry(1000, 3)
            def newClient = CuratorFrameworkFactory.builder()
                    .connectString(zookeeperConnectString)
                    .sessionTimeoutMs(zookeeperSessionTimeoutMs)
                    .connectionTimeoutMs(zookeeperConnectionTimeoutMs)
                    .retryPolicy(retryPolicy)
                    .build()
            newClient.getConnectionStateListenable().addListener { CuratorFramework c, ConnectionState newState ->
                isConnected = (newState == ConnectionState.CONNECTED || newState == ConnectionState.RECONNECTED)
                log.info 'cluster watch zk connection state changed: {}', newState
            }
            newClient.start()
            client = newClient
            try {
                boolean connected = newClient.blockUntilConnected(zookeeperConnectionTimeoutMs, TimeUnit.MILLISECONDS)
                isConnected = connected
                if (!connected) {
                    log.warn 'cluster watch zk connect timed out after {}ms', zookeeperConnectionTimeoutMs
                    return null
                }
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
            def newLatch = new LeaderLatch(client, latchPath, id)
            try {
                newLatch.start()
                leaderLatch = newLatch
            } catch (Exception e) {
                log.error 'cluster watch zk start leader latch error', e
                try {
                    newLatch.close()
                } catch (Exception closeEx) {
                    log.warn 'cluster watch zk close failed leader latch error', closeEx
                }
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
