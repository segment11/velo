package io.velo.repl.cluster.watch

import java.lang.reflect.Modifier
import java.util.concurrent.TimeUnit

import spock.lang.Specification
import spock.lang.Timeout

import io.velo.HostAndPort

class ClusterWatchZkClientTest extends Specification {
    def 'test client and leader latch are volatile and has leadership does not block on synchronized monitor'() {
        expect:
        Modifier.isVolatile(ClusterWatchZkClient.getDeclaredField('client').modifiers)
        Modifier.isVolatile(ClusterWatchZkClient.getDeclaredField('leaderLatch').modifiers)
        !Modifier.isSynchronized(ClusterWatchZkClient.getDeclaredMethod('hasLeadership').modifiers)
    }

    def 'test parse connect endpoints handles single multi node and chroot zk strings'() {
        expect:
        ClusterWatchZkClient.parseConnectEndpoints('127.0.0.1:2181') == [new HostAndPort('127.0.0.1', 2181)]
        ClusterWatchZkClient.parseConnectEndpoints('h1:2181,h2:2182,h3:2183') == [
                new HostAndPort('h1', 2181),
                new HostAndPort('h2', 2182),
                new HostAndPort('h3', 2183)
        ]
        ClusterWatchZkClient.parseConnectEndpoints('h1:2181,h2:2182/velo/watch') == [
                new HostAndPort('h1', 2181),
                new HostAndPort('h2', 2182)
        ]
    }

    @Timeout(value = 5, unit = TimeUnit.SECONDS)
    def 'test try connect and get master listen address bounds block until connected when zk is unreachable'() {
        given:
        def zk = new ClusterWatchZkClient()
        zk.zookeeperConnectString = '127.0.0.1:1'
        zk.zookeeperConnectionTimeoutMs = 200
        zk.zookeeperSessionTimeoutMs = 1000

        when:
        def leader = zk.tryConnectAndGetMasterListenAddress(true)

        then:
        leader == null
        !zk.hasLeadership()

        cleanup:
        zk.cleanUp()
    }
}
