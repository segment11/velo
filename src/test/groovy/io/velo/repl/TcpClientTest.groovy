package io.velo.repl

import io.activej.bytebuf.ByteBuf
import io.activej.csp.binary.BinaryChannelSupplier
import io.activej.csp.consumer.ChannelConsumers
import io.activej.csp.supplier.ChannelSuppliers
import io.activej.eventloop.Eventloop
import io.activej.net.SimpleServer
import io.activej.net.socket.tcp.TcpSocket
import io.activej.promise.Promise
import io.velo.DictMap
import io.velo.MultiWorkerServer
import io.velo.SocketInspector
import io.velo.decode.RequestDecoder
import io.velo.persist.BigStringFiles
import io.velo.persist.OneSlot
import io.velo.repl.v2.BigStringStaging
import io.velo.repl.v2.DownstreamRegistry
import io.velo.repl.v2.ReplMessageType
import io.velo.repl.v2.ReplPayloads
import io.velo.repl.v2.UpstreamSession
import io.velo.repl.v2.UpstreamTransport
import spock.lang.Specification

import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference

class TcpClientTest extends Specification {
    def 'test connect send receive and close'() {
        given:
        short slot = 0
        long sessionId = 101L

        def eventloop = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(50))
                .build()
        eventloop.keepAlive(true)
        Thread.start {
            eventloop.run()
        }

        def receivedType = new AtomicReference<ReplMessageType>()
        def receivedSessionId = new AtomicReference<Long>()
        def messageLatch = new CountDownLatch(1)
        def tempDir = File.createTempDir('velo-tcp-', '')
        DownstreamRegistry.TimerScheduler noOpTimer = { long d, Runnable r -> ({ -> } as DownstreamRegistry.Cancellable) }
        def upstreamSession = new UpstreamSession(
                new OneSlot(slot), (short) 1, '127.0.0.1', 6379, '127.0.0.1:6380',
                Stub(UpstreamTransport), Stub(UpstreamSession.CheckpointStore), noOpTimer,
                sessionId, DictMap.instance, null, null,
                UpstreamSession.DEFAULT_SNAPSHOT_MAX_BYTES,
                UpstreamSession.DEFAULT_FETCH_MAX_BYTES,
                UpstreamSession.DEFAULT_FETCH_WAIT_MS,
                UpstreamSession.DEFAULT_FETCH_TIMEOUT_GRACE_MS,
                UpstreamSession.DEFAULT_CATCH_UP_LAG_BYTES,
                new BigStringStaging(new BigStringFiles(slot, tempDir))) {
            @Override
            void onMessage(long sid, ReplMessageType type, byte[] data) {
                receivedSessionId.set(sid)
                receivedType.set(type)
                messageLatch.countDown()
            }
        }

        def tcpClient = new TcpClient(slot, eventloop, 2000L)
        tcpClient.setUpstreamSession(upstreamSession)

        expect:
        !tcpClient.isConnected()

        when: 'send while disconnected throws'
        tcpClient.send(sessionId, slot, ReplMessageType.BYE, ReplPayloads.ByePayload.INSTANCE)
        then:
        thrown(IllegalStateException)

        when: 'connecting to loopback mock X-REPL server exchanges framed messages'
        MultiWorkerServer.STATIC_GLOBAL_V.socketInspector = new SocketInspector() {
            @Override
            void onConnect(TcpSocket socket) {
            }

            @Override
            void onRead(TcpSocket socket, ByteBuf buf) {
            }

            @Override
            void onWrite(TcpSocket socket, ByteBuf buf, int bytes) {
            }
        }

        def serverLoop = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(50))
                .build()
        serverLoop.keepAlive(true)
        def server = SimpleServer.builder(
                serverLoop,
                socket -> {
                    BinaryChannelSupplier.of(ChannelSuppliers.ofSocket(socket))
                            .decodeStream(new RequestDecoder())
                            .mapAsync { pipeline ->
                                Promise<ByteBuf>[] promiseN = new Promise[pipeline.size()]
                                for (int i = 0; i < pipeline.size(); i++) {
                                    def req = pipeline[i].replRequest
                                    def hi = new ReplPayloads.HiPayload(
                                            ReplPayloads.HiMode.INCREMENTAL, 77L, 0L, 0L, false, true)
                                    promiseN[i] = Promise.of(Repl.reply(req.sessionId, req.slot, ReplMessageType.HI, hi).buffer())
                                }
                                MultiWorkerServer.allPipelineByteBuf(promiseN)
                            }.streamTo(ChannelConsumers.ofSocket(socket))
                })
                .withListenAddress(new InetSocketAddress('127.0.0.1', 0))
                .withAcceptOnce()
                .build()

        def listenPortRef = new AtomicReference<Integer>()
        def serverReady = new CountDownLatch(1)
        Thread.start {
            serverLoop.execute {
                server.listen()
                listenPortRef.set(server.boundAddresses.first().port)
                serverReady.countDown()
            }
            serverLoop.run()
        }
        assert serverReady.await(5, TimeUnit.SECONDS)

        def connectedLatch = new CountDownLatch(1)
        def disconnected = new AtomicBoolean(false)
        def hello = new ReplPayloads.HelloPayload((short) 1, 1024, '127.0.0.1:6380', 0L, 0L)
        eventloop.execute {
            tcpClient.connect('127.0.0.1', listenPortRef.get(), {
                connectedLatch.countDown()
                tcpClient.send(sessionId, slot, ReplMessageType.HELLO, hello)
            }, { Throwable err ->
                disconnected.set(true)
            })
        }

        then:
        connectedLatch.await(5, TimeUnit.SECONDS)
        messageLatch.await(5, TimeUnit.SECONDS)
        receivedSessionId.get() == sessionId
        receivedType.get() == ReplMessageType.HI
        tcpClient.isConnected()

        when: 'closing disconnects and cleanUp is idempotent'
        def closeLatch = new CountDownLatch(1)
        eventloop.execute {
            tcpClient.close()
            tcpClient.cleanUp()
            closeLatch.countDown()
        }
        closeLatch.await(5, TimeUnit.SECONDS)
        then:
        !tcpClient.isConnected()

        cleanup:
        serverLoop?.execute { server?.close() }
        serverLoop?.breakEventloop()
        eventloop?.breakEventloop()
        MultiWorkerServer.STATIC_GLOBAL_V.socketInspector = null
        tempDir?.deleteDir()
    }

    def 'test connect failure invokes onDisconnected callback'() {
        given:
        short slot = 0
        def eventloop = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(50))
                .build()
        eventloop.keepAlive(true)
        Thread.start {
            eventloop.run()
        }
        def tcpClient = new TcpClient(slot, eventloop, 500L)
        def failedLatch = new CountDownLatch(1)
        def errRef = new AtomicReference<Throwable>()

        // Pick an ephemeral port that is immediately closed so connection is refused
        def ss = new ServerSocket(0)
        int unusedPort = ss.localPort
        ss.close()

        when:
        eventloop.execute {
            tcpClient.connect('127.0.0.1', unusedPort, {
                // should not connect
            }, { Throwable e ->
                errRef.set(e)
                failedLatch.countDown()
            })
        }

        then:
        failedLatch.await(5, TimeUnit.SECONDS)
        errRef.get() != null
        !tcpClient.isConnected()

        cleanup:
        eventloop.breakEventloop()
    }
}
