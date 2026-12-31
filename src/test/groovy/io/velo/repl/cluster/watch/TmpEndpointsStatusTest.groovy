package io.velo.repl.cluster.watch

import com.fasterxml.jackson.databind.ObjectMapper
import spock.lang.Specification

import io.velo.HostAndPort

class TmpEndpointsStatusTest extends Specification {
    def 'test all'() {
        given:
        def tmp = new TmpEndpointsStatus()
        tmp.slaveListenAddress = 'localhost:27380'
        tmp.oneEndpointStatusMapByClusterName = [:]

        expect:
        tmp.slaveListenAddress == 'localhost:27380'
        tmp.oneEndpointStatusMapByClusterName.size() == 0
    }

    def 'test jackson round trip preserves host and port keys and failed endpoint status'() {
        given:
        def okStatus = new OneEndpointStatus()
        def failStatus = new OneEndpointStatus()
        10.times {
            failStatus.addStatus(OneEndpointStatus.Status.PING_FAIL)
        }
        def hpOk = new HostAndPort('127.0.0.1', 7379)
        def hpFail = new HostAndPort('127.0.0.1', 7380)
        def tmp = new TmpEndpointsStatus('localhost:27380', [
                cluster1: [
                        (hpOk)  : okStatus,
                        (hpFail): failStatus
                ]
        ])
        def mapper = new ObjectMapper()

        when:
        def json = mapper.writeValueAsString(tmp)
        def restored = mapper.readValue(json, TmpEndpointsStatus)
        def restoredHostPort = mapper.readValue('{"host":"127.0.0.1","port":7379}', HostAndPort)

        then:
        restoredHostPort == hpOk
        restored.slaveListenAddress == 'localhost:27380'
        restored.oneEndpointStatusMapByClusterName.size() == 1
        def clusterMap = restored.oneEndpointStatusMapByClusterName['cluster1']
        clusterMap.size() == 2
        clusterMap[hpOk].isPingOk()
        !clusterMap[hpFail].isPingOk()
    }
}
