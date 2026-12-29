package io.velo.repl.cluster.watch

import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

import com.github.kevinsawicki.http.HttpRequest
import com.segment.common.Conf
import com.segment.common.Utils
import io.prometheus.client.exporter.HTTPServer
import io.prometheus.client.hotspot.DefaultExports
import org.segment.web.RouteRefreshLoader
import org.segment.web.RouteServer
import org.segment.web.common.CachedGroovyClassLoader
import org.segment.web.handler.ChainHandler
import org.slf4j.LoggerFactory

import io.velo.ConfForGlobal
import io.velo.repl.support.JedisPoolHolder

def log = LoggerFactory.getLogger(this.getClass())

// project work directory set
String[] x = super.binding.getProperty('args') as String[]
def c = Conf.instance.resetWorkDir().load().loadArgs(x)
log.info c.toString()

def projectDir = new File(c.projectPath('/'))
projectDir.eachFile {
    if (it.name.endsWith('.jar') && it.name.startsWith('velo')) {
        c.on('server.runtime.jar')
        log.info 'running in jar'
    }
}

ConfForGlobal.jedisPoolMaxTotal = c.getInt('jedisPoolMaxTotal', 2)
ConfForGlobal.jedisPoolMaxIdle = c.getInt('jedisPoolMaxIdle', 1)
ConfForGlobal.jedisPoolMaxWaitMillis = c.getInt('jedisPoolMaxWaitMillis', 5000)

HttpRequest.keepAlive(true)

def listenPort = c.getInt('listenPort', 27379)
def listenHost = c.getString('listenHost', '0.0.0.0')

if (!Utils.isPortListenAvailable(listenPort, listenHost)) {
    log.info 'velo guarder server is already running'
    return
}
ConfForGlobal.netListenAddress = listenHost + ':' + listenPort

def zookeeperConnectString = c.get('zookeeperConnectString')
if (zookeeperConnectString == null) {
    log.error 'config zookeeperConnectString is null'
    return
}
def zkEndpoints = ClusterWatchZkClient.parseConnectEndpoints(zookeeperConnectString)
if (zkEndpoints.isEmpty() || zkEndpoints.every { Utils.isPortListenAvailable(it.port, it.host) }) {
    log.error 'zookeeper is not available: {}', zookeeperConnectString
    return
}
ClusterWatchZkClient.instance.zookeeperConnectString = zookeeperConnectString

def zookeeperVeloMetaBasePath = c.getString('zookeeperVeloFailoverManagerBasePath', '/velo/failover_manager')
FailoverManager.instance.zookeeperVeloMetaBasePath = zookeeperVeloMetaBasePath
ClusterWatchZkClient.instance.zookeeperRootPath = zookeeperVeloMetaBasePath

def schedulePeriodSeconds = c.getInt('schedulePeriodSeconds', 5)

def singleThreadScheduledExecutor = Executors.newSingleThreadScheduledExecutor()
singleThreadScheduledExecutor.scheduleAtFixedRate(() -> {
    try {
        def zkClient = ClusterWatchZkClient.instance
        zkClient.tryConnectAndGetMasterListenAddress(true)
        FailoverManager.instance.checkFailover()
    } catch (Throwable t) {
        log.error 'failover manager scheduled tick error', t
    }
}, schedulePeriodSeconds, schedulePeriodSeconds, TimeUnit.SECONDS)
log.info 'leader selector and failover manager scheduled'

// chain filter uri prefix set
ChainHandler.instance.context('/velo')

def srcDirPath = c.projectPath('/dyn/ctrl')

// groovy class loader init
def loader = CachedGroovyClassLoader.instance
loader.init(c.class.classLoader, srcDirPath)

def server = RouteServer.instance
server.loader = RouteRefreshLoader.create(loader.gcl).addClasspath(srcDirPath).
        addDir(c.projectPath('/dyn/ctrl')).jarLoad(c.isOn('server.runtime.jar'))

server.start(listenPort, listenHost)
log.info 'velo guarder server started - {}', listenPort

// prometheus metrics
DefaultExports.initialize()
def metricsServer = new HTTPServer.Builder().
        withPort(listenPort + 10000).withHostname(listenHost).withDaemonThreads(true).build()
log.info 'velo guarder prometheus metrics server started - {}', listenPort + 10000

def stopCl = {
    try {
        singleThreadScheduledExecutor.shutdown()
        singleThreadScheduledExecutor.awaitTermination(5, TimeUnit.SECONDS)
        log.info 'leader selector and failover manager scheduled stopped'
    } catch (Throwable t) {
        log.warn 'stop failover scheduler error', t
    }
    try {
        ClusterWatchZkClient.instance.cleanUp()
    } catch (Throwable t) {
        log.warn 'cluster watch zk clean up error', t
    }
    try {
        JedisPoolHolder.instance.cleanUp()
        log.info 'jedis pool holder clean up'
    } catch (Throwable t) {
        log.warn 'jedis pool holder clean up error', t
    }
    try {
        metricsServer.close()
        log.info 'velo guarder prometheus metrics server stopped'
    } catch (Throwable t) {
        log.warn 'metrics server close error', t
    }
    try {
        server.stop()
        log.info 'velo guarder server stopped'
    } catch (Throwable t) {
        log.warn 'guarder http server stop error', t
    }
}
Runtime.addShutdownHook stopCl
