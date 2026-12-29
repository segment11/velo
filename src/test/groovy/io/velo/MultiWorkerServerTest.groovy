package io.velo

import io.activej.bytebuf.ByteBuf
import io.activej.config.Config
import io.activej.eventloop.Eventloop
import io.activej.net.socket.tcp.ITcpSocket
import io.activej.inject.binding.OptionalDependency
import io.velo.acl.AclUsers
import io.velo.acl.RCmd
import io.velo.acl.U
import io.velo.decode.Request
import io.velo.persist.*
import io.velo.repl.ReplRequest
import io.velo.repl.v2.DownstreamRegistry
import io.velo.repl.v2.ReplMessageType
import io.velo.repl.v2.ReplPayloads
import io.velo.repl.v2.UpstreamSession
import io.velo.repl.v2.UpstreamTransport
import io.velo.repl.cluster.MultiSlotRange
import io.velo.repl.cluster.Node
import io.velo.repl.cluster.Shard
import io.velo.reply.AsyncReply
import io.velo.reply.CommandResult
import io.velo.reply.OKReply
import io.velo.reply.Reply
import io.velo.reply.NullArrayReply
import io.velo.reply.BulkReply
import io.velo.reply.IntegerReply
import io.velo.reply.ErrorReply
import io.velo.reply.NilReply
import io.velo.task.TaskRunnable
import org.jetbrains.annotations.NotNull
import spock.lang.Specification

import java.lang.reflect.Modifier
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.channels.FileLock
import java.nio.charset.StandardCharsets
import java.nio.file.StandardOpenOption
import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference

class MultiWorkerServerTest extends Specification {
    final short slot0 = 0
    final short slot1 = 1
    final byte workerId0 = 0
    final byte workerId1 = 1
    final short slotNumber = 2
    final byte slotWorkers = 2
    final byte netWorkers = 2

    def 'test shutdown command requests server stop when acl permits'() {
        given:
        def oldPassword = ConfForGlobal.PASSWORD
        def oldSocketInspector = MultiWorkerServer.STATIC_GLOBAL_V.socketInspector
        def config = Config.create()
                .with('doFileLock', "false")
                .with('slotNumber', '1')
                .with('slotWorkers', '1')
                .with('netWorkers', '1')
                .with("net.listenAddresses", "localhost:7379")
        def eventloopCurrent = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        eventloopCurrent.keepAlive(true)
        def waitLatch = new CountDownLatch(1)
        Thread.start {
            waitLatch.countDown()
            eventloopCurrent.run()
        }
        waitLatch.await()
        def socket = SocketInspectorTest.mockTcpSocket(eventloopCurrent)
        Eventloop[] eventloopArray = [eventloopCurrent]
        def inspector = new SocketInspector()
        inspector.initByNetWorkerEventloopArray(eventloopArray, eventloopArray)
        MultiWorkerServer.STATIC_GLOBAL_V.socketInspector = inspector

        LocalPersistTest.prepareLocalPersist((byte) 1, (short) 1)
        LocalPersist.instance.fixSlotThreadId((short) 0, Thread.currentThread().threadId())

        def m = new MultiWorkerServer()
        m.configInject = config
        m.primaryReactor(config)
        m.netWorkerEventloopArray = eventloopArray
        m.requestHandlerArray = new RequestHandler[1]
        m.requestHandlerArray[0] = new RequestHandler((byte) 0, (byte) 1, (short) 1, new SnowFlake(1, 1), config)
        m.scheduleRunnableArray = new TaskRunnable[1]
        m.scheduleRunnableArray[0] = new TaskRunnable((byte) 0, (byte) 1)
        m.socketInspector = inspector
        m.onStart()

        AclUsers.instance.initForTest()
        ConfForGlobal.PASSWORD = null
        def firstShutdownLatch = new CountDownLatch(1)
        def duplicateShutdownLatch = new CountDownLatch(1)
        def shutdownCount = new AtomicInteger()
        m.shutdownHandler = {
            def count = shutdownCount.incrementAndGet()
            if (count == 1) {
                firstShutdownLatch.countDown()
            }
            if (count == 2) {
                duplicateShutdownLatch.countDown()
            }
        }

        def badData = new byte[2][]
        badData[0] = 'shutdown'.bytes
        badData[1] = 'later'.bytes
        def badRequest = new Request(badData, false, false)
        def duplicateSaveData = new byte[3][]
        duplicateSaveData[0] = 'shutdown'.bytes
        duplicateSaveData[1] = 'save'.bytes
        duplicateSaveData[2] = 'nosave'.bytes
        def duplicateSaveRequest = new Request(duplicateSaveData, false, false)
        def goodData = new byte[3][]
        goodData[0] = 'shutdown'.bytes
        goodData[1] = 'nosave'.bytes
        goodData[2] = 'now'.bytes
        def goodRequest = new Request(goodData, false, false)
        def secondGoodData = new byte[3][]
        secondGoodData[0] = 'shutdown'.bytes
        secondGoodData[1] = 'nosave'.bytes
        secondGoodData[2] = 'force'.bytes
        def secondGoodRequest = new Request(secondGoodData, false, false)
        def pingData = new byte[1][]
        pingData[0] = 'ping'.bytes
        def pingRequest = new Request(pingData, false, false)
        def pingMsgData = new byte[2][]
        pingMsgData[0] = 'ping'.bytes
        pingMsgData[1] = 'hello'.bytes
        def pingMsgRequest = new Request(pingMsgData, false, false)
        def pingExtraArgsData = new byte[3][]
        pingExtraArgsData[0] = 'ping'.bytes
        pingExtraArgsData[1] = 'a'.bytes
        pingExtraArgsData[2] = 'b'.bytes
        def pingExtraArgsRequest = new Request(pingExtraArgsData, false, false)
        def echoNoArgData = new byte[1][]
        echoNoArgData[0] = 'echo'.bytes
        def echoNoArgRequest = new Request(echoNoArgData, false, false)
        def echoTwoArgsData = new byte[3][]
        echoTwoArgsData[0] = 'echo'.bytes
        echoTwoArgsData[1] = 'a'.bytes
        echoTwoArgsData[2] = 'b'.bytes
        def echoTwoArgsRequest = new Request(echoTwoArgsData, false, false)
        def echoOkData = new byte[2][]
        echoOkData[0] = 'echo'.bytes
        echoOkData[1] = 'hello'.bytes
        def echoOkRequest = new Request(echoOkData, false, false)
        String pingResponseText = null
        String pingMsgResponseText = null
        String pingExtraArgsResponseText = null
        String badResponseText = null
        String duplicateSaveResponseText = null
        String echoNoArgResponseText = null
        String echoTwoArgsResponseText = null
        String echoOkResponseText = null
        String responseText = null
        String secondResponseText = null

        when:
        def pingP = m.handleRequest(pingRequest, socket)
        pingP.whenResult { reply ->
            pingResponseText = new String(reply.array())
        }.result
        def pingMsgP = m.handleRequest(pingMsgRequest, socket)
        pingMsgP.whenResult { reply ->
            pingMsgResponseText = new String(reply.array())
        }.result
        def pingExtraArgsP = m.handleRequest(pingExtraArgsRequest, socket)
        pingExtraArgsP.whenResult { reply ->
            pingExtraArgsResponseText = new String(reply.array())
        }.result
        def badP = m.handleRequest(badRequest, socket)
        badP.whenResult { reply ->
            badResponseText = new String(reply.array())
        }.result
        def duplicateSaveP = m.handleRequest(duplicateSaveRequest, socket)
        duplicateSaveP.whenResult { reply ->
            duplicateSaveResponseText = new String(reply.array())
        }.result
        def echoNoArgP = m.handleRequest(echoNoArgRequest, socket)
        echoNoArgP.whenResult { reply ->
            echoNoArgResponseText = new String(reply.array())
        }.result
        def echoTwoArgsP = m.handleRequest(echoTwoArgsRequest, socket)
        echoTwoArgsP.whenResult { reply ->
            echoTwoArgsResponseText = new String(reply.array())
        }.result
        def echoOkP = m.handleRequest(echoOkRequest, socket)
        echoOkP.whenResult { reply ->
            echoOkResponseText = new String(reply.array())
        }.result
        def shutdownNotRequestedForBadOption = firstShutdownLatch.await(150, TimeUnit.MILLISECONDS)
        def p = m.handleRequest(goodRequest, socket)
        p.whenResult { reply ->
            responseText = new String(reply.array())
        }.result
        def p2 = m.handleRequest(secondGoodRequest, socket)
        p2.whenResult { reply ->
            secondResponseText = new String(reply.array())
        }.result

        then:
        pingResponseText == '+PONG\r\n'
        // redis-aligned: one message arg echoes it, more than one arg replies WRONG_NUMBER
        pingMsgResponseText == "\$5\r\nhello\r\n"
        pingExtraArgsResponseText == "-ERR wrong number of arguments for 'ping' command\r\n"
        badResponseText == '-ERR syntax error\r\n'
        duplicateSaveResponseText == '-ERR syntax error\r\n'
        // redis-aligned: wrong arity for echo replies WRONG_NUMBER, not syntax error
        echoNoArgResponseText == "-ERR wrong number of arguments for 'echo' command\r\n"
        echoTwoArgsResponseText == "-ERR wrong number of arguments for 'echo' command\r\n"
        echoOkResponseText == "\$5\r\nhello\r\n"
        !shutdownNotRequestedForBadOption
        responseText == '+OK\r\n'
        secondResponseText == '+OK\r\n'
        firstShutdownLatch.await(1, TimeUnit.SECONDS)
        !duplicateShutdownLatch.await(300, TimeUnit.MILLISECONDS)
        shutdownCount.get() == 1

        cleanup:
        ConfForGlobal.PASSWORD = oldPassword
        MultiWorkerServer.STATIC_GLOBAL_V.socketInspector = oldSocketInspector
        if (m?.primaryScheduleRunnable != null) {
            m.onStop()
        }
    }

    def 'test shutdown command is blocked by acl dangerous disallow'() {
        given:
        def oldPassword = ConfForGlobal.PASSWORD
        def oldSocketInspector = MultiWorkerServer.STATIC_GLOBAL_V.socketInspector
        def config = Config.create()
                .with('doFileLock', "false")
                .with('slotNumber', '1')
                .with('slotWorkers', '1')
                .with('netWorkers', '1')
                .with("net.listenAddresses", "localhost:7379")
        def eventloopCurrent = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        eventloopCurrent.keepAlive(true)
        def waitLatch = new CountDownLatch(1)
        Thread.start {
            waitLatch.countDown()
            eventloopCurrent.run()
        }
        waitLatch.await()
        def socket = SocketInspectorTest.mockTcpSocket(eventloopCurrent)
        Eventloop[] eventloopArray = [eventloopCurrent]
        def inspector = new SocketInspector()
        inspector.initByNetWorkerEventloopArray(eventloopArray, eventloopArray)
        MultiWorkerServer.STATIC_GLOBAL_V.socketInspector = inspector

        LocalPersistTest.prepareLocalPersist((byte) 1, (short) 1)
        LocalPersist.instance.fixSlotThreadId((short) 0, Thread.currentThread().threadId())

        def m = new MultiWorkerServer()
        m.configInject = config
        m.primaryReactor(config)
        m.netWorkerEventloopArray = eventloopArray
        m.requestHandlerArray = new RequestHandler[1]
        m.requestHandlerArray[0] = new RequestHandler((byte) 0, (byte) 1, (short) 1, new SnowFlake(1, 1), config)
        m.scheduleRunnableArray = new TaskRunnable[1]
        m.scheduleRunnableArray[0] = new TaskRunnable((byte) 0, (byte) 1)
        m.socketInspector = inspector
        m.onStart()

        AclUsers.instance.initForTest()
        AclUsers.instance.upInsert('default') { u ->
            u.addRCmd(true, RCmd.fromLiteral('+@all'))
            u.addRCmdDisallow(true, RCmd.fromLiteral('-@dangerous'))
        }
        ConfForGlobal.PASSWORD = null
        def shutdownLatch = new CountDownLatch(1)
        m.shutdownHandler = { shutdownLatch.countDown() }

        def data = new byte[1][]
        data[0] = 'shutdown'.bytes
        def request = new Request(data, false, false)
        String responseText = null

        when:
        def p = m.handleRequest(request, socket)
        p.whenResult { reply ->
            responseText = new String(reply.array())
        }.result

        then:
        responseText == '-NOPERM this user has no permissions to run the command\r\n'
        !shutdownLatch.await(100, TimeUnit.MILLISECONDS)

        cleanup:
        ConfForGlobal.PASSWORD = oldPassword
        MultiWorkerServer.STATIC_GLOBAL_V.socketInspector = oldSocketInspector
        if (m?.primaryScheduleRunnable != null) {
            m.onStop()
        }
    }

    /**
     * Bug 73 R1 follow-up — {@code CLIENT KILL} of the calling client defers the close until the
     * reply has been written (Redis {@code CLIENT CLOSE_AFTER_REPLY}, consumed in
     * {@link SocketInspector#onWrite}). When the reply is suppressed ({@code CLIENT REPLY OFF} /
     * {@code SKIP}) no byte is ever written, so the pending flag has to be consumed where the
     * suppression happens — otherwise the self-killed connection stays open forever.
     */
    def 'test pending client kill close fires when the reply is suppressed'() {
        given:
        def oldPassword = ConfForGlobal.PASSWORD
        def oldSocketInspector = MultiWorkerServer.STATIC_GLOBAL_V.socketInspector
        def config = Config.create()
                .with('doFileLock', "false")
                .with('slotNumber', '1')
                .with('slotWorkers', '1')
                .with('netWorkers', '1')
                .with("net.listenAddresses", "localhost:7379")
        def eventloopCurrent = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        eventloopCurrent.keepAlive(true)
        def waitLatch = new CountDownLatch(1)
        Thread.start {
            waitLatch.countDown()
            eventloopCurrent.run()
        }
        waitLatch.await()
        def socket = SocketInspectorTest.mockTcpSocket(eventloopCurrent)
        Eventloop[] eventloopArray = [eventloopCurrent]
        def inspector = new SocketInspector()
        inspector.initByNetWorkerEventloopArray(eventloopArray, eventloopArray)
        MultiWorkerServer.STATIC_GLOBAL_V.socketInspector = inspector

        LocalPersistTest.prepareLocalPersist((byte) 1, (short) 1)
        LocalPersist.instance.fixSlotThreadId((short) 0, Thread.currentThread().threadId())

        def m = new MultiWorkerServer()
        m.configInject = config
        m.primaryReactor(config)
        m.netWorkerEventloopArray = eventloopArray
        m.requestHandlerArray = new RequestHandler[1]
        m.requestHandlerArray[0] = new RequestHandler((byte) 0, (byte) 1, (short) 1, new SnowFlake(1, 1), config)
        m.scheduleRunnableArray = new TaskRunnable[1]
        m.scheduleRunnableArray[0] = new TaskRunnable((byte) 0, (byte) 1)
        m.socketInspector = inspector
        m.onStart()

        AclUsers.instance.initForTest()
        ConfForGlobal.PASSWORD = null
        // not PING/ECHO: handleFast answers those before the reply mode is consulted
        def data = new byte[2][]
        data[0] = 'client'.bytes
        data[1] = 'getname'.bytes
        def request = new Request(data, false, false)
        String responseText = null

        and: 'the client is in CLIENT REPLY OFF with a CLIENT KILL self-close pending'
        def veloUserData = (VeloUserDataInSocket) socket.getUserData()
        veloUserData.setReplyMode(VeloUserDataInSocket.ReplyMode.off)
        veloUserData.setCloseAfterReply(true)
        println "DEBUG reuse=${m.isReuseNetWorkerEventloop} mode=${veloUserData.replyMode} same=${veloUserData.is(SocketInspector.createUserDataIfNotSet(socket))} flag=${veloUserData.isCloseAfterReply()}"

        when:
        m.handleRequest(request, socket).whenResult { reply ->
            responseText = new String(reply.array())
        }.result

        then: 'the reply itself is suppressed, exactly as CLIENT REPLY OFF requires'
        responseText == ''

        and: 'but the pending self-close is consumed here instead of waiting for a write that never comes'
        def deadline = System.currentTimeMillis() + 2000
        while (!socket.isClosed() && System.currentTimeMillis() < deadline) {
            Thread.sleep(20)
        }
        socket.isClosed()
        !veloUserData.isCloseAfterReply()

        cleanup:
        ConfForGlobal.PASSWORD = oldPassword
        MultiWorkerServer.STATIC_GLOBAL_V.socketInspector = oldSocketInspector
        if (m?.primaryScheduleRunnable != null) {
            m.onStop()
        }
        eventloopCurrent.breakEventloop()
    }

    def 'test fast auth gate keeps quit available'() {
        given:
        def oldPassword = ConfForGlobal.PASSWORD
        def oldSocketInspector = MultiWorkerServer.STATIC_GLOBAL_V.socketInspector
        def config = Config.create()
                .with('doFileLock', "false")
                .with('slotNumber', '1')
                .with('slotWorkers', '1')
                .with('netWorkers', '1')
                .with("net.listenAddresses", "localhost:7379")
        def eventloopCurrent = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        eventloopCurrent.keepAlive(true)
        def waitLatch = new CountDownLatch(1)
        Thread.start {
            waitLatch.countDown()
            eventloopCurrent.run()
        }
        waitLatch.await()
        def pingSocket = SocketInspectorTest.mockTcpSocket(eventloopCurrent)
        def echoSocket = SocketInspectorTest.mockTcpSocket(eventloopCurrent, 46380)
        def quitSocket = SocketInspectorTest.mockTcpSocket(eventloopCurrent, 46381)
        Eventloop[] eventloopArray = [eventloopCurrent]
        def inspector = new SocketInspector()
        inspector.initByNetWorkerEventloopArray(eventloopArray, eventloopArray)
        MultiWorkerServer.STATIC_GLOBAL_V.socketInspector = inspector

        LocalPersistTest.prepareLocalPersist((byte) 1, (short) 1)
        LocalPersist.instance.fixSlotThreadId((short) 0, Thread.currentThread().threadId())

        def m = new MultiWorkerServer()
        m.configInject = config
        m.primaryReactor(config)
        m.netWorkerEventloopArray = eventloopArray
        m.requestHandlerArray = new RequestHandler[1]
        m.requestHandlerArray[0] = new RequestHandler((byte) 0, (byte) 1, (short) 1, new SnowFlake(1, 1), config)
        m.scheduleRunnableArray = new TaskRunnable[1]
        m.scheduleRunnableArray[0] = new TaskRunnable((byte) 0, (byte) 1)
        m.socketInspector = inspector
        m.onStart()

        ConfForGlobal.PASSWORD = 'password'

        def pingData = new byte[1][]
        pingData[0] = 'ping'.bytes
        def pingRequest = new Request(pingData, false, false)
        def echoData = new byte[2][]
        echoData[0] = 'echo'.bytes
        echoData[1] = 'hello'.bytes
        def echoRequest = new Request(echoData, false, false)
        def quitData = new byte[1][]
        quitData[0] = 'quit'.bytes
        def quitRequest = new Request(quitData, false, false)
        String pingResponseText = null
        String echoResponseText = null
        String quitResponseText = null

        when:
        def pingPromise = m.handleRequest(pingRequest, pingSocket)
        pingPromise.whenResult { reply ->
            pingResponseText = new String(reply.array())
        }.result
        def echoPromise = m.handleRequest(echoRequest, echoSocket)
        echoPromise.whenResult { reply ->
            echoResponseText = new String(reply.array())
        }.result
        def quitPromise = m.handleRequest(quitRequest, quitSocket)
        quitPromise.whenResult { reply ->
            quitResponseText = new String(reply.array())
        }.result

        then:
        pingResponseText == '-NOAUTH Authentication required.\r\n'
        echoResponseText == '-NOAUTH Authentication required.\r\n'
        quitResponseText == '+OK\r\n'
        quitSocket.isClosed()

        cleanup:
        ConfForGlobal.PASSWORD = oldPassword
        MultiWorkerServer.STATIC_GLOBAL_V.socketInspector = oldSocketInspector
        if (m?.primaryScheduleRunnable != null) {
            m.onStop()
        }
    }

    def 'test pipeline auth refresh acl state'() {
        given:
        def oldPassword = ConfForGlobal.PASSWORD
        def oldSocketInspector = MultiWorkerServer.STATIC_GLOBAL_V.socketInspector
        def config = Config.create()
                .with('doFileLock', "false")
                .with('slotNumber', '1')
                .with('slotWorkers', '1')
                .with('netWorkers', '1')
                .with("net.listenAddresses", "localhost:7379")
        def eventloopCurrent = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        eventloopCurrent.keepAlive(true)
        def waitLatch = new CountDownLatch(1)
        Thread.start {
            waitLatch.countDown()
            eventloopCurrent.run()
        }
        waitLatch.await()
        def socket = SocketInspectorTest.mockTcpSocket(eventloopCurrent)
        Eventloop[] eventloopArray = [eventloopCurrent]
        def inspector = new SocketInspector()
        inspector.initByNetWorkerEventloopArray(eventloopArray, eventloopArray)
        MultiWorkerServer.STATIC_GLOBAL_V.socketInspector = inspector

        LocalPersistTest.prepareLocalPersist((byte) 1, (short) 1)
        LocalPersist.instance.fixSlotThreadId((short) 0, Thread.currentThread().threadId())

        def m = new MultiWorkerServer()
        m.configInject = config
        m.primaryReactor(config)
        m.netWorkerEventloopArray = eventloopArray
        m.requestHandlerArray = new RequestHandler[1]
        m.requestHandlerArray[0] = new RequestHandler((byte) 0, (byte) 1, (short) 1, new SnowFlake(1, 1), config)
        m.scheduleRunnableArray = new TaskRunnable[1]
        m.scheduleRunnableArray[0] = new TaskRunnable((byte) 0, (byte) 1)
        m.socketInspector = inspector
        m.onStart()

        AclUsers.instance.initForTest()
        AclUsers.instance.upInsert('limited-user') { u ->
            u.on = true
            u.password = U.Password.plain('password')
        }
        ConfForGlobal.PASSWORD = null

        def authData = new byte[3][]
        authData[0] = 'auth'.bytes
        authData[1] = 'limited-user'.bytes
        authData[2] = 'password'.bytes
        def authRequest = new Request(authData, false, false)

        def pingData = new byte[1][]
        pingData[0] = 'ping'.bytes
        def pingRequest = new Request(pingData, false, false)

        ArrayList<Request> pipeline = [authRequest, pingRequest]
        String responseText = null

        when:
        def p = m.handlePipeline(pipeline, socket, (short) 1)
        p.whenResult { reply ->
            responseText = new String(reply.array())
        }.result

        then:
        responseText == '+OK\r\n-NOPERM this user has no permissions to run the command\r\n'

        cleanup:
        ConfForGlobal.PASSWORD = oldPassword
        MultiWorkerServer.STATIC_GLOBAL_V.socketInspector = oldSocketInspector
        if (m?.primaryScheduleRunnable != null) {
            m.onStop()
        }
    }

    def 'test pipeline auth barrier before later commands'() {
        given:
        def oldPassword = ConfForGlobal.PASSWORD
        def oldSocketInspector = MultiWorkerServer.STATIC_GLOBAL_V.socketInspector
        def config = Config.create()
                .with('doFileLock', "false")
                .with('slotNumber', '1')
                .with('slotWorkers', '1')
                .with('netWorkers', '1')
                .with("net.listenAddresses", "localhost:7379")

        def netEventloop = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        netEventloop.keepAlive(true)
        def waitLatch1 = new CountDownLatch(1)
        Thread.start {
            waitLatch1.countDown()
            netEventloop.run()
        }
        waitLatch1.await()

        def slotEventloop = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        slotEventloop.keepAlive(true)
        def waitLatch2 = new CountDownLatch(1)
        def slotThreadId = new long[1]
        Thread.start {
            slotThreadId[0] = Thread.currentThread().threadId()
            waitLatch2.countDown()
            slotEventloop.run()
        }
        waitLatch2.await()

        def socket = SocketInspectorTest.mockTcpSocket(netEventloop)
        Eventloop[] netEventloopArray = [netEventloop]
        Eventloop[] slotEventloopArray = [slotEventloop]
        def inspector = new SocketInspector()
        inspector.initByNetWorkerEventloopArray(netEventloopArray, slotEventloopArray)
        MultiWorkerServer.STATIC_GLOBAL_V.socketInspector = inspector

        LocalPersistTest.prepareLocalPersist((byte) 1, (short) 1)
        LocalPersist.instance.fixSlotThreadId((short) 0, slotThreadId[0])

        def m = new MultiWorkerServer()
        m.configInject = config
        m.primaryReactor(config)
        m.netWorkerEventloopArray = netEventloopArray
        m.slotWorkerEventloopArray = slotEventloopArray
        m.isReuseNetWorkerEventloop = false
        m.requestHandlerArray = new RequestHandler[1]
        m.requestHandlerArray[0] = new RequestHandler((byte) 0, (byte) 1, (short) 1, new SnowFlake(1, 1), config)
        m.scheduleRunnableArray = new TaskRunnable[1]
        m.scheduleRunnableArray[0] = new TaskRunnable((byte) 0, (byte) 1)
        m.socketInspector = inspector
        m.onStart()

        AclUsers.instance.initForTest()
        AclUsers.instance.upInsert('default') { u ->
            u.on = true
            u.password = U.Password.plain('password')
        }
        ConfForGlobal.PASSWORD = 'password'

        def authData = new byte[2][]
        authData[0] = 'auth'.bytes
        authData[1] = 'password'.bytes
        def authRequest = new Request(authData, false, false)

        def pingData = new byte[1][]
        pingData[0] = 'ping'.bytes
        def pingRequest = new Request(pingData, false, false)

        ArrayList<Request> pipeline = [authRequest, pingRequest]
        String responseText = null

        when:
        def p = m.handlePipeline(pipeline, socket, (short) 1)
        p.whenResult { reply ->
            responseText = new String(reply.array())
        }.result

        then:
        responseText == '+OK\r\n+PONG\r\n'

        cleanup:
        ConfForGlobal.PASSWORD = oldPassword
        MultiWorkerServer.STATIC_GLOBAL_V.socketInspector = oldSocketInspector
        if (m?.primaryScheduleRunnable != null) {
            m.onStop()
        }
    }

    def 'test pipeline readonly barrier before write commands'() {
        given:
        def oldClusterEnabled = ConfForGlobal.clusterEnabled
        ConfForGlobal.clusterEnabled = true
        def oldSocketInspector = MultiWorkerServer.STATIC_GLOBAL_V.socketInspector
        def config = Config.create()
                .with('doFileLock', "false")
                .with('slotNumber', '1')
                .with('slotWorkers', '1')
                .with('netWorkers', '1')
                .with("net.listenAddresses", "localhost:7379")

        def netEventloop = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        netEventloop.keepAlive(true)
        def waitLatch1 = new CountDownLatch(1)
        Thread.start {
            waitLatch1.countDown()
            netEventloop.run()
        }
        waitLatch1.await()

        def slotEventloop = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        slotEventloop.keepAlive(true)
        def waitLatch2 = new CountDownLatch(1)
        def slotThreadId = new long[1]
        Thread.start {
            slotThreadId[0] = Thread.currentThread().threadId()
            waitLatch2.countDown()
            slotEventloop.run()
        }
        waitLatch2.await()

        def socket = SocketInspectorTest.mockTcpSocket(netEventloop)
        Eventloop[] netEventloopArray = [netEventloop]
        Eventloop[] slotEventloopArray = [slotEventloop]
        def inspector = new SocketInspector()
        inspector.initByNetWorkerEventloopArray(netEventloopArray, slotEventloopArray)
        MultiWorkerServer.STATIC_GLOBAL_V.socketInspector = inspector

        LocalPersistTest.prepareLocalPersist((byte) 1, (short) 1)
        LocalPersist.instance.fixSlotThreadId((short) 0, slotThreadId[0])

        def m = new MultiWorkerServer()
        m.configInject = config
        m.primaryReactor(config)
        m.netWorkerEventloopArray = netEventloopArray
        m.slotWorkerEventloopArray = slotEventloopArray
        m.isReuseNetWorkerEventloop = false
        m.requestHandlerArray = new RequestHandler[1]
        m.requestHandlerArray[0] = new RequestHandler((byte) 0, (byte) 1, (short) 1, new SnowFlake(1, 1), config)
        m.scheduleRunnableArray = new TaskRunnable[1]
        m.scheduleRunnableArray[0] = new TaskRunnable((byte) 0, (byte) 1)
        m.socketInspector = inspector
        m.onStart()

        AclUsers.instance.initForTest()
        ConfForGlobal.PASSWORD = null

        SocketInspector.setAuthUser(socket, 'default')

        // set connection to readonly
        SocketInspector.setConnectionReadonly(socket, true)

        // PING is not a write command, so readonly check won't block it
        // Use a pipeline: READWRITE, PING to verify the barrier and updated state
        def readwriteData = new byte[1][]
        readwriteData[0] = 'readwrite'.bytes
        def readwriteRequest = new Request(readwriteData, false, false)

        def pingData = new byte[1][]
        pingData[0] = 'ping'.bytes
        def pingRequest = new Request(pingData, false, false)

        // pipeline: READWRITE, PING
        ArrayList<Request> pipeline = [readwriteRequest, pingRequest]
        String responseText = null

        when:
        def p = m.handlePipeline(pipeline, socket, (short) 1)
        p.whenResult { reply ->
            responseText = new String(reply.array())
        }.result

        then:
        // READWRITE returns OK, PING returns PONG — no READONLY error for PING
        responseText == '+OK\r\n+PONG\r\n'
        // verify readonly was cleared by READWRITE
        !SocketInspector.isConnectionReadonly(socket)

        cleanup:
        ConfForGlobal.clusterEnabled = oldClusterEnabled
        ConfForGlobal.PASSWORD = null
        MultiWorkerServer.STATIC_GLOBAL_V.socketInspector = oldSocketInspector
        if (m?.primaryScheduleRunnable != null) {
            m.onStop()
        }
    }

    def 'test pipeline wait is a barrier after the preceding write'() {
        given:
        def oldSocketInspector = MultiWorkerServer.STATIC_GLOBAL_V.socketInspector
        def config = Config.create()
                .with('doFileLock', "false")
                .with('slotNumber', '1')
                .with('slotWorkers', '2')
                .with('netWorkers', '1')
                .with("net.listenAddresses", "localhost:7379")

        def eventloop0 = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        eventloop0.keepAlive(true)
        def eventloop1 = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        eventloop1.keepAlive(true)
        Thread.start {
            eventloop0.run()
        }
        Thread.start {
            eventloop1.run()
        }
        Thread.sleep(100)

        def socket = SocketInspectorTest.mockTcpSocket(eventloop0)
        def inspector = new SocketInspector()
        inspector.initByNetWorkerEventloopArray([eventloop0] as Eventloop[], [eventloop0, eventloop1] as Eventloop[])
        MultiWorkerServer.STATIC_GLOBAL_V.socketInspector = inspector

        LocalPersistTest.prepareLocalPersist((byte) 2, (short) 1)
        def localPersist = LocalPersist.instance
        localPersist.initSlotRuntimeBindings([eventloop0, eventloop1] as Eventloop[], null,
                [ShardOwner.forTestThreadId(0, eventloop0.eventloopThread.threadId()),
                 ShardOwner.forTestThreadId(1, eventloop1.eventloopThread.threadId())] as ShardOwner[])
        // the write attribution of WAIT is the per slot lsn table, so the binlog has to be on
        localPersist.oneSlot((short) 0).dynConfig.setBinlogOn(true)

        def m = new MultiWorkerServer()
        m.configInject = config
        m.primaryReactor(config)
        m.netWorkerEventloopArray = [eventloop0] as Eventloop[]
        m.slotWorkerEventloopArray = [eventloop0, eventloop1] as Eventloop[]
        m.isReuseNetWorkerEventloop = false
        m.requestHandlerArray = new RequestHandler[2]
        m.requestHandlerArray[0] = new RequestHandler((byte) 0, (byte) 2, (short) 1, new SnowFlake(1, 1), config)
        m.requestHandlerArray[1] = new RequestHandler((byte) 1, (byte) 2, (short) 1, new SnowFlake(2, 1), config)
        m.scheduleRunnableArray = new TaskRunnable[2]
        m.scheduleRunnableArray[0] = new TaskRunnable((byte) 0, (byte) 2)
        m.scheduleRunnableArray[1] = new TaskRunnable((byte) 1, (byte) 2)
        m.socketInspector = inspector
        m.onStart()

        AclUsers.instance.initForTest()
        ConfForGlobal.PASSWORD = null

        def setData = new byte[3][]
        setData[0] = 'set'.bytes
        setData[1] = 'barrierkey'.bytes
        setData[2] = 'v'.bytes
        def setRequest = new Request(setData, false, false)

        def waitData = new byte[3][]
        waitData[0] = 'wait'.bytes
        waitData[1] = '1'.bytes
        waitData[2] = '50'.bytes
        def waitRequest = new Request(waitData, false, false)

        when: 'a pipeline of SET and WAIT is handled on the net worker, the WAIT has to run after the write'
        int rounds = 10
        List<String> responseTexts = []
        List<Map<Short, Long>> writeTables = []
        for (int i = 0; i < rounds; i++) {
            ArrayList<Request> pipeline = [setRequest, waitRequest]
            def done = new CountDownLatch(1)
            String[] responseText = new String[1]
            eventloop0.execute {
                def p = m.handlePipeline(pipeline, socket, (short) 1)
                p.whenResult { reply ->
                    responseText[0] = new String(reply.array())
                    done.countDown()
                }
            }
            assert done.await(30, TimeUnit.SECONDS)
            responseTexts.add(responseText[0])
            writeTables.add(SocketInspector.createUserDataIfNotSet(socket).getLastLsnBySlot())
        }

        then: 'each round recorded the preceding SET write and retained it across WAIT'
        responseTexts.every { it.startsWith('+OK\r\n') }
        writeTables.size() == rounds
        writeTables.every { (it[(short) 0] ?: 0L) > 0L }
        (1..<rounds).every { writeTables[it][(short) 0] > writeTables[it - 1][(short) 0] }

        cleanup:
        ConfForGlobal.PASSWORD = null
        MultiWorkerServer.STATIC_GLOBAL_V.socketInspector = oldSocketInspector
        if (m?.primaryScheduleRunnable != null) {
            m.onStop()
        }
        eventloop0.breakEventloop()
        eventloop1.breakEventloop()
    }

    /**
     * Bug 101 C1: the WAIT table is retained across replies, so an entry that can never be satisfied (its slot was
     * released, or is as slave) must not stay in it for good. The WAIT that observes such a slot answers by the
     * rule (0, or the replica error) and the net worker, which owns the table, drops that entry with the reply, so
     * the later WAITs of the same connection reflect its live slots. Runs the real commands on the real
     * multi-worker path: one net worker, two slot workers, the real WGroup on a slot worker.
     */
    def 'test wait drops the entries of released or replica slots on the net worker so later waits reflect the live slots'() {
        given: 'a real two-slot server on two slot workers behind one net worker, binlog on'
        def oldSocketInspector = MultiWorkerServer.STATIC_GLOBAL_V.socketInspector
        def config = Config.create()
                .with('doFileLock', "false")
                .with('slotNumber', '2')
                .with('slotWorkers', '2')
                .with('netWorkers', '1')
                .with("net.listenAddresses", "localhost:7379")

        def eventloop0 = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        eventloop0.keepAlive(true)
        def eventloop1 = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        eventloop1.keepAlive(true)
        Thread.start {
            eventloop0.run()
        }
        Thread.start {
            eventloop1.run()
        }
        Thread.sleep(100)

        def socket = SocketInspectorTest.mockTcpSocket(eventloop0)
        def inspector = new SocketInspector()
        inspector.initByNetWorkerEventloopArray([eventloop0] as Eventloop[], [eventloop0, eventloop1] as Eventloop[])
        MultiWorkerServer.STATIC_GLOBAL_V.socketInspector = inspector

        LocalPersistTest.prepareLocalPersist((byte) 2, (short) 2)
        def localPersist = LocalPersist.instance
        localPersist.initSlotRuntimeBindings([eventloop0, eventloop1] as Eventloop[], null,
                [ShardOwner.forTestThreadId(0, eventloop0.eventloopThread.threadId()),
                 ShardOwner.forTestThreadId(1, eventloop1.eventloopThread.threadId())] as ShardOwner[])
        // the write attribution of WAIT is the per slot lsn table, so the binlog has to be on
        localPersist.oneSlot((short) 0).dynConfig.setBinlogOn(true)
        localPersist.oneSlot((short) 1).dynConfig.setBinlogOn(true)

        def m = new MultiWorkerServer()
        m.configInject = config
        m.primaryReactor(config)
        m.netWorkerEventloopArray = [eventloop0] as Eventloop[]
        m.slotWorkerEventloopArray = [eventloop0, eventloop1] as Eventloop[]
        m.isReuseNetWorkerEventloop = false
        m.requestHandlerArray = new RequestHandler[2]
        m.requestHandlerArray[0] = new RequestHandler((byte) 0, (byte) 2, (short) 2, new SnowFlake(1, 1), config)
        m.requestHandlerArray[1] = new RequestHandler((byte) 1, (byte) 2, (short) 2, new SnowFlake(2, 1), config)
        m.scheduleRunnableArray = new TaskRunnable[2]
        m.scheduleRunnableArray[0] = new TaskRunnable((byte) 0, (byte) 2)
        m.scheduleRunnableArray[1] = new TaskRunnable((byte) 1, (byte) 2)
        m.socketInspector = inspector
        m.onStart()

        AclUsers.instance.initForTest()
        ConfForGlobal.PASSWORD = null

        and: 'one replica, online on both slots; a slot is only touched on the slot worker that owns it'
        def oneSlot0 = localPersist.oneSlot(slot0)
        def oneSlot1 = localPersist.oneSlot(slot1)
        def bucketsPerSlot = ConfForSlot.global.confBucket.bucketsPerSlot
        def noOpTimer = { long d, Runnable r -> ({ -> } as DownstreamRegistry.Cancellable) } as DownstreamRegistry.TimerScheduler
        def onWorker = { Eventloop loop, Closure task ->
            def done = new CountDownLatch(1)
            loop.execute {
                try {
                    task.call()
                } finally {
                    done.countDown()
                }
            }
            assert done.await(5, TimeUnit.SECONDS)
        }
        // onStart() bound every slot to its own slot worker
        def slotLoop = { short slot -> m.slotWorkerEventloopArray[slot % m.slotWorkerEventloopArray.length] }
        onWorker(slotLoop(slot0)) {
            oneSlot0.downstreamRegistry.handleHello(7L,
                    new ReplPayloads.HelloPayload((short) 2, bucketsPerSlot, '127.0.0.1:6380',
                            oneSlot0.seqBinlog.replId(), oneSlot0.seqBinlog.headLsn()))
        }
        onWorker(slotLoop(slot1)) {
            oneSlot1.downstreamRegistry.handleHello(8L,
                    new ReplPayloads.HelloPayload((short) 2, bucketsPerSlot, '127.0.0.1:6380',
                            oneSlot1.seqBinlog.replId(), oneSlot1.seqBinlog.headLsn()))
        }
        // the replica acknowledges the writes of the given slot up to lsn
        def replicaAcks = { short slot, long lsn ->
            onWorker(slotLoop(slot)) {
                localPersist.oneSlot(slot).downstreamRegistry
                        .handleFetch(slot == slot0 ? 7L : 8L, new ReplPayloads.FetchPayload(lsn, 1024, 0), noOpTimer)
            }
        }

        and: 'the client sends pipelines on the net worker and reads the reply bytes'
        def cmd = { String... args ->
            new Request((args.collect { it.getBytes(StandardCharsets.UTF_8) }) as byte[][], false, false)
        }
        def roundTrip = { List<Request> pipeline ->
            def done = new CountDownLatch(1)
            String[] text = new String[1]
            eventloop0.execute {
                m.handlePipeline(pipeline, socket, (short) 2).whenResult { ByteBuf reply ->
                    text[0] = new String(reply.array())
                    done.countDown()
                }
            }
            assert done.await(30, TimeUnit.SECONDS)
            text[0]
        }
        def table = { SocketInspector.createUserDataIfNotSet(socket).getLastLsnBySlot() }
        // with two slots a key hashes to slot 1 only when its key hash is negative
        String key0 = (1..1000).findResult { BaseCommand.slot("wait0_$it", 2).slot() == 0 ? "wait0_$it" : null }
        String key1 = (1..1000).findResult { BaseCommand.slot("wait1_$it", 2).slot() == 1 ? "wait1_$it" : null }
        assert key0 != null && key1 != null

        when: 'the client wrote on both slots and the replica is caught up on both'
        def set1 = roundTrip([cmd('set', key1, 'v1')])
        def set0 = roundTrip([cmd('set', key0, 'v1')])
        def lsn0 = table()[slot0]
        def lsn1 = table()[slot1]
        replicaAcks(slot0, lsn0)
        replicaAcks(slot1, lsn1)

        then:
        set1 == '+OK\r\n'
        set0 == '+OK\r\n'
        lsn0 > 0L
        lsn1 > 0L
        table() == [(slot0): lsn0, (slot1): lsn1]

        when: 'slot 0 is as slave (re-imported from the new owner) and the client waits'
        onWorker(slotLoop(slot0)) {
            oneSlot0.setUpstreamSession(new UpstreamSession(oneSlot0, (short) 2, '127.0.0.1', 6379, '127.0.0.1:6380',
                    Stub(UpstreamTransport), Stub(UpstreamSession.CheckpointStore), noOpTimer))
        }
        def replicaReply = roundTrip([cmd('wait', '1', '500')])
        def tableAfterReplica = table()

        then: 'the error reply is the rule for a written slot that is a replica, and the net worker dropped that entry with it'
        // ErrorReply serialises with the ERR prefix, as Redis addReplyError does when the message has no code
        replicaReply == "-ERR WAIT cannot be used with replica instances. Please also note that since Redis 4.0 if a replica is configured to be writable (which is not the default) writes to replicas are just local and are not propagated.\r\n"
        tableAfterReplica == [(slot1): lsn1]

        when: 'the slot is master again: the client writes on it, the replica acknowledges, and the client waits'
        onWorker(slotLoop(slot0)) { oneSlot0.setUpstreamSession(null) }
        def set0Again = roundTrip([cmd('set', key0, 'v2')])
        def lsn0Again = table()[slot0]
        replicaAcks(slot0, lsn0Again)
        def backReply = roundTrip([cmd('wait', '1', '500')])

        then: 'the connection waits for its new write on that slot and for its write on the other slot'
        set0Again == '+OK\r\n'
        lsn0Again > lsn0
        backReply == ':1\r\n'

        when: 'slot 1 is released (a reshard moved it away) and the client waits'
        onWorker(slotLoop(slot1)) { localPersist.releaseOneSlot(slot1) }
        def releasedReply = roundTrip([cmd('wait', '1', '500')])
        def tableAfterReleased = table()

        then: 'the WAIT that observes the released slot answers 0, and the net worker dropped that entry with the reply'
        releasedReply == ':0\r\n'
        tableAfterReleased == [(slot0): lsn0Again]

        when: 'the client writes again on the live slot, the replica acknowledges it, and the client waits'
        def set0Live = roundTrip([cmd('set', key0, 'v3')])
        def lsn0Live = table()[slot0]
        replicaAcks(slot0, lsn0Live)
        long began = System.currentTimeMillis()
        def liveReply = roundTrip([cmd('wait', '1', '500')])

        then: 'the later WAIT reflects the live slot: the write is acknowledged, so it answers 1 at once'
        set0Live == '+OK\r\n'
        lsn0Live > lsn0Again
        liveReply == ':1\r\n'
        System.currentTimeMillis() - began < 400L

        cleanup:
        ConfForGlobal.PASSWORD = null
        MultiWorkerServer.STATIC_GLOBAL_V.socketInspector = oldSocketInspector
        if (m?.primaryScheduleRunnable != null) {
            m.onStop()
        }
        eventloop0.breakEventloop()
        eventloop1.breakEventloop()
    }

    def 'test on start binds one shard owner per slot worker'() {
        given:
        def oldSocketInspector = MultiWorkerServer.STATIC_GLOBAL_V.socketInspector
        def config = Config.create()
                .with('doFileLock', "false")
                .with('slotNumber', '1')
                .with('slotWorkers', '2')
                .with('netWorkers', '1')
                .with("net.listenAddresses", "localhost:7379")

        def eventloop0 = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        eventloop0.keepAlive(true)
        Thread.start { eventloop0.run() }
        Thread.sleep(100)

        def socket = SocketInspectorTest.mockTcpSocket(eventloop0)
        def inspector = new SocketInspector()
        inspector.initByNetWorkerEventloopArray([eventloop0] as Eventloop[], [eventloop0] as Eventloop[])
        MultiWorkerServer.STATIC_GLOBAL_V.socketInspector = inspector

        LocalPersistTest.prepareLocalPersist((byte) 2, (short) 1)
        LocalPersist.instance.fixSlotThreadId((short) 0, Thread.currentThread().threadId())

        def m = new MultiWorkerServer()
        m.configInject = config
        m.primaryReactor(config)
        m.netWorkerEventloopArray = [eventloop0] as Eventloop[]
        m.requestHandlerArray = new RequestHandler[2]
        m.requestHandlerArray[0] = new RequestHandler((byte) 0, (byte) 2, (short) 1, new SnowFlake(1, 1), config)
        m.requestHandlerArray[1] = new RequestHandler((byte) 1, (byte) 2, (short) 1, new SnowFlake(2, 1), config)
        m.scheduleRunnableArray = new TaskRunnable[2]
        m.scheduleRunnableArray[0] = new TaskRunnable((byte) 0, (byte) 2)
        m.scheduleRunnableArray[1] = new TaskRunnable((byte) 1, (byte) 2)
        m.socketInspector = inspector
        m.onStart()

        AclUsers.instance.initForTest()

        expect: 'one owner per slot worker, each bound on its own worker thread'
        MultiWorkerServer.STATIC_GLOBAL_V.slotWorkerOwners.length == 2
        MultiWorkerServer.STATIC_GLOBAL_V.slotWorkerOwners.eachWithIndex { owner, i ->
            assert owner.workerId() == i
            def current = new AtomicReference<ShardOwner>()
            def latched = new CountDownLatch(1)
            m.slotWorkerEventloopArray[i].execute {
                current.set(ShardOwner.current())
                latched.countDown()
            }
            assert latched.await(2, TimeUnit.SECONDS)
            assert current.get().is(owner)
        }
        LocalPersist.instance.oneSlot((short) 0).owner().is(MultiWorkerServer.STATIC_GLOBAL_V.slotWorkerOwners[0])

        cleanup:
        MultiWorkerServer.STATIC_GLOBAL_V.socketInspector = oldSocketInspector
        if (m?.primaryScheduleRunnable != null) {
            m.onStop()
        }
        eventloop0.breakEventloop()
    }

    def 'test pipeline connection state command at end'() {
        given:
        def oldClusterEnabled = ConfForGlobal.clusterEnabled
        ConfForGlobal.clusterEnabled = true
        def oldSocketInspector = MultiWorkerServer.STATIC_GLOBAL_V.socketInspector
        def config = Config.create()
                .with('doFileLock', "false")
                .with('slotNumber', '1')
                .with('slotWorkers', '1')
                .with('netWorkers', '1')
                .with("net.listenAddresses", "localhost:7379")

        def netEventloop = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        netEventloop.keepAlive(true)
        def waitLatch1 = new CountDownLatch(1)
        Thread.start {
            waitLatch1.countDown()
            netEventloop.run()
        }
        waitLatch1.await()

        def slotEventloop = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        slotEventloop.keepAlive(true)
        def waitLatch2 = new CountDownLatch(1)
        def slotThreadId = new long[1]
        Thread.start {
            slotThreadId[0] = Thread.currentThread().threadId()
            waitLatch2.countDown()
            slotEventloop.run()
        }
        waitLatch2.await()

        def socket = SocketInspectorTest.mockTcpSocket(netEventloop)
        Eventloop[] netEventloopArray = [netEventloop]
        Eventloop[] slotEventloopArray = [slotEventloop]
        def inspector = new SocketInspector()
        inspector.initByNetWorkerEventloopArray(netEventloopArray, slotEventloopArray)
        MultiWorkerServer.STATIC_GLOBAL_V.socketInspector = inspector

        LocalPersistTest.prepareLocalPersist((byte) 1, (short) 1)
        LocalPersist.instance.fixSlotThreadId((short) 0, slotThreadId[0])

        def m = new MultiWorkerServer()
        m.configInject = config
        m.primaryReactor(config)
        m.netWorkerEventloopArray = netEventloopArray
        m.slotWorkerEventloopArray = slotEventloopArray
        m.isReuseNetWorkerEventloop = false
        m.requestHandlerArray = new RequestHandler[1]
        m.requestHandlerArray[0] = new RequestHandler((byte) 0, (byte) 1, (short) 1, new SnowFlake(1, 1), config)
        m.scheduleRunnableArray = new TaskRunnable[1]
        m.scheduleRunnableArray[0] = new TaskRunnable((byte) 0, (byte) 1)
        m.socketInspector = inspector
        m.onStart()

        AclUsers.instance.initForTest()
        ConfForGlobal.PASSWORD = null

        def pingData = new byte[1][]
        pingData[0] = 'ping'.bytes
        def pingRequest = new Request(pingData, false, false)

        def readonlyData = new byte[1][]
        readonlyData[0] = 'readonly'.bytes
        def readonlyRequest = new Request(readonlyData, false, false)

        // pipeline: PING, READONLY — state command at end
        ArrayList<Request> pipeline = [pingRequest, readonlyRequest]
        String responseText = null

        when:
        def p = m.handlePipeline(pipeline, socket, (short) 1)
        p.whenResult { reply ->
            responseText = new String(reply.array())
        }.result

        then:
        responseText.contains('+PONG')
        responseText.contains('+OK')

        cleanup:
        ConfForGlobal.clusterEnabled = oldClusterEnabled
        ConfForGlobal.PASSWORD = null
        MultiWorkerServer.STATIC_GLOBAL_V.socketInspector = oldSocketInspector
        if (m?.primaryScheduleRunnable != null) {
            m.onStop()
        }
    }

    def 'test pipeline with commands before and after barrier'() {
        given:
        def oldClusterEnabled = ConfForGlobal.clusterEnabled
        ConfForGlobal.clusterEnabled = true
        def oldPassword = ConfForGlobal.PASSWORD
        def oldSocketInspector = MultiWorkerServer.STATIC_GLOBAL_V.socketInspector
        def config = Config.create()
                .with('doFileLock', "false")
                .with('slotNumber', '1')
                .with('slotWorkers', '1')
                .with('netWorkers', '1')
                .with("net.listenAddresses", "localhost:7379")

        def netEventloop = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        netEventloop.keepAlive(true)
        def waitLatch1 = new CountDownLatch(1)
        Thread.start {
            waitLatch1.countDown()
            netEventloop.run()
        }
        waitLatch1.await()

        def slotEventloop = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        slotEventloop.keepAlive(true)
        def waitLatch2 = new CountDownLatch(1)
        def slotThreadId = new long[1]
        Thread.start {
            slotThreadId[0] = Thread.currentThread().threadId()
            waitLatch2.countDown()
            slotEventloop.run()
        }
        waitLatch2.await()

        def socket = SocketInspectorTest.mockTcpSocket(netEventloop)
        Eventloop[] netEventloopArray = [netEventloop]
        Eventloop[] slotEventloopArray = [slotEventloop]
        def inspector = new SocketInspector()
        inspector.initByNetWorkerEventloopArray(netEventloopArray, slotEventloopArray)
        MultiWorkerServer.STATIC_GLOBAL_V.socketInspector = inspector

        LocalPersistTest.prepareLocalPersist((byte) 1, (short) 1)
        LocalPersist.instance.fixSlotThreadId((short) 0, slotThreadId[0])

        def m = new MultiWorkerServer()
        m.configInject = config
        m.primaryReactor(config)
        m.netWorkerEventloopArray = netEventloopArray
        m.slotWorkerEventloopArray = slotEventloopArray
        m.isReuseNetWorkerEventloop = false
        m.requestHandlerArray = new RequestHandler[1]
        m.requestHandlerArray[0] = new RequestHandler((byte) 0, (byte) 1, (short) 1, new SnowFlake(1, 1), config)
        m.scheduleRunnableArray = new TaskRunnable[1]
        m.scheduleRunnableArray[0] = new TaskRunnable((byte) 0, (byte) 1)
        m.socketInspector = inspector
        m.onStart()

        AclUsers.instance.initForTest()
        AclUsers.instance.upInsert('default') { u ->
            u.on = true
            u.password = U.Password.plain('password')
        }
        ConfForGlobal.PASSWORD = 'password'

        // pre-authenticate so first PING passes the auth gate
        SocketInspector.setAuthUser(socket, 'default')

        def pingData = new byte[1][]
        pingData[0] = 'ping'.bytes
        def pingRequest = new Request(pingData, false, false)

        // second auth request to a different user won't work since only 'default' exists
        // use readwrite as the barrier command instead
        def readwriteData = new byte[1][]
        readwriteData[0] = 'readwrite'.bytes
        def readwriteRequest = new Request(readwriteData, false, false)

        SocketInspector.setConnectionReadonly(socket, true)

        // pipeline: PING, READWRITE, PING — commands before and after barrier
        ArrayList<Request> pipeline = [pingRequest, readwriteRequest, pingRequest]
        String responseText = null

        when:
        def p = m.handlePipeline(pipeline, socket, (short) 1)
        p.whenResult { reply ->
            responseText = new String(reply.array())
        }.result

        then:
        responseText == '+PONG\r\n+OK\r\n+PONG\r\n'
        !SocketInspector.isConnectionReadonly(socket)

        cleanup:
        ConfForGlobal.clusterEnabled = oldClusterEnabled
        ConfForGlobal.PASSWORD = oldPassword
        MultiWorkerServer.STATIC_GLOBAL_V.socketInspector = oldSocketInspector
        if (m?.primaryScheduleRunnable != null) {
            m.onStop()
        }
    }

    def 'test transfer async reply'() {
        given:
        def server = new MultiWorkerServer()
        def request = new Request(['blpop'.bytes] as byte[][], false, false)
        def pending = new AsyncReply()
        def encoded = server.transferAsyncReply(request, pending, false)

        expect:
        !encoded.isComplete()

        when:
        pending.complete(ErrorReply.WRONG_TYPE)
        then:
        new String(encoded.getResult().asArray()) ==
                '-WRONGTYPE Operation against a key holding the wrong kind of value\r\n'

        when:
        def failed = new AsyncReply()
        encoded = server.transferAsyncReply(request, failed, false)
        failed.completeExceptionally(new IllegalStateException('read failed'))
        then:
        new String(encoded.getResult().asArray()) == '-ERR read failed\r\n'

        when:
        def format = new AsyncReply()
        encoded = server.transferAsyncReply(request, format, false)
        format.complete(ErrorReply.FORMAT)
        then:
        new String(encoded.getResult().asArray()) == "-ERR wrong number of arguments for 'blpop' command\r\n"

        when:
        def syntax = new AsyncReply()
        encoded = server.transferAsyncReply(request, syntax, false)
        syntax.complete(ErrorReply.SYNTAX)
        then:
        // genuine syntax errors are never refined into WRONG_NUMBER, unlike the FORMAT arity marker
        new String(encoded.getResult().asArray()) == '-ERR syntax error\r\n'

        when:
        def timeout = new AsyncReply()
        encoded = server.transferAsyncReply(request, timeout, true)
        timeout.complete(NullArrayReply.INSTANCE)
        then:
        new String(encoded.getResult().asArray()) == '_\r\n'

        when:
        def http = new Request(['blpop'.bytes] as byte[][], true, false)
        def httpReply = new AsyncReply()
        encoded = server.transferAsyncReply(http, httpReply, false)
        httpReply.complete(new BulkReply('value'))
        then:
        new String(encoded.getResult().asArray()).startsWith('HTTP/1.1 200')
        new String(encoded.getResult().asArray()).endsWith('value')

        when:
        def httpFailure = new AsyncReply()
        encoded = server.transferAsyncReply(http, httpFailure, false)
        httpFailure.completeExceptionally(new IllegalStateException('read failed'))
        then:
        new String(encoded.getResult().asArray()).startsWith('HTTP/1.1 500')
        new String(encoded.getResult().asArray()).endsWith('read failed')
    }

    def 'test mock inject and handle'() {
        // only for coverage
        given:
        def dirFile = new File('/tmp/velo-data')
        def config = Config.create()
                .with('doFileLock', "false")
                .with('slotNumber', slotNumber.toString())
                .with('slotWorkers', slotWorkers.toString())
                .with('netWorkers', netWorkers.toString())
                .with("net.listenAddresses", "localhost:7379")

        dirFile.deleteDir()

        def m = new MultiWorkerServer()
        m.slotWorkerEventloopArray = new Eventloop[2]
        m.netWorkerEventloopArray = new Eventloop[2]
        m.requestHandlerArray = new RequestHandler[2]
        m.scheduleRunnableArray = new TaskRunnable[2]
        m.refreshLoader = m.refreshLoader()
        println MultiWorkerServer.UP_TIME

        def dirFile2 = m.dirFile(config, true)
        def dirFile3 = m.dirFile(config, false)

        def snowFlakes = m.snowFlakes(ConfForSlot.global, config)

        expect:
        dirFile2.exists()
        dirFile3.exists()
        m.STATIC_GLOBAL_V.socketInspector == null
        m.primaryReactor(config) != null
        m.workerPool(null, config) == null
        m.workerReactor(workerId0, OptionalDependency.empty(), config) != null
        m.config() != null
        snowFlakes != null
        m.getModule() != null
        m.getBusinessLogicModule() != null

        when:
        boolean hasException = false
        try {
            m.dirFile(config, true)
        } catch (Exception e) {
            println e.message
            hasException = true
        }
        then:
        hasException

        when:
        MultiWorkerServer.MAIN_ARGS = ['/etc/velo.properties']
        m.config()
        then:
        1 == 1

        when:
        MultiWorkerServer.MAIN_ARGS = []
        m.config()
        then:
        1 == 1

        when:
        def givenConfigFile = new File(Utils.projectPath("/" + MultiWorkerServer.PROPERTIES_FILE))
        if (!givenConfigFile.exists()) {
            givenConfigFile.createNewFile()
        }
        m.config()
        then:
        1 == 1

        when:
        def httpReply = m.wrapHttpResponse(new BulkReply('xxx'))
        def httpResponseBody = new String(httpReply.array())
        then:
        httpResponseBody.contains('200')

        when:
        httpReply = m.wrapHttpResponse(ErrorReply.FORMAT)
        httpResponseBody = new String(httpReply.array())
        then:
        httpResponseBody.contains('500')

        when:
        httpReply = m.wrapHttpResponse(ErrorReply.NO_AUTH)
        httpResponseBody = new String(httpReply.array())
        then:
        httpResponseBody.contains('401')

        when:
        httpReply = m.wrapHttpResponse(NilReply.INSTANCE)
        httpResponseBody = new String(httpReply.array())
        then:
        httpResponseBody.contains('404')

        when:
        def localPersist = LocalPersist.instance
        LocalPersistTest.prepareLocalPersist(netWorkers, slotNumber)
        localPersist.fixSlotThreadId(slot0, Thread.currentThread().threadId())
        localPersist.fixSlotThreadId(slot1, Thread.currentThread().threadId())
        def snowFlake = new SnowFlake(1, 1)
        m.requestHandlerArray[0] = new RequestHandler(workerId0, netWorkers, slotNumber, snowFlake, config)
        m.requestHandlerArray[1] = new RequestHandler(workerId1, netWorkers, slotNumber, snowFlake, config)
        m.scheduleRunnableArray[0] = new TaskRunnable(workerId0, netWorkers)
        m.scheduleRunnableArray[1] = new TaskRunnable(workerId1, netWorkers)
        then:
        1 == 1

        when:
        m.configInject = config
        def eventloop0 = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        eventloop0.keepAlive(true)
        def eventloop1 = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        eventloop1.keepAlive(true)
        Thread.start {
            eventloop0.run()
        }
        Thread.start {
            eventloop1.run()
        }
        Thread.sleep(100)
        m.slotWorkerEventloopArray[0] = eventloop0
        m.slotWorkerEventloopArray[1] = eventloop1
        m.netWorkerEventloopArray[0] = eventloop0
        m.netWorkerEventloopArray[1] = eventloop1
        m.socketInspector = new SocketInspector()
        m.onStart()
        m.primaryScheduleRunnable.run()
        then:
        1 == 1

        when:
        def eventloopCurrent = Eventloop.builder()
                .withCurrentThread()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        def socket = SocketInspectorTest.mockTcpSocket(eventloop0)
        // handle request
        def getData2 = new byte[2][]
        getData2[0] = 'get'.bytes
        getData2[1] = 'key'.bytes
        def getRequest = new Request(getData2, false, false)
        getRequest.slotNumber = slotNumber
        m.requestHandlerArray[0].parseSlots(getRequest)
        def p = m.handleRequest(getRequest, socket)
        eventloopCurrent.run()
        then:
        p.whenResult { reply ->
            reply != null
        }.result

        when:
        boolean exception = false
        try {
            m.consumer(config).accept(socket)
        } catch (IllegalStateException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        def data3 = new byte[3][]
        data3[0] = 'copy'.bytes
        data3[1] = 'a'.bytes
        data3[2] = 'b'.bytes
        // for async reply
        def copyRequest = new Request(data3, false, false)
        copyRequest.slotNumber = slotNumber
        m.requestHandlerArray[0].parseSlots(copyRequest)
        p = m.handleRequest(copyRequest, socket)
        eventloopCurrent.run()
        then:
        p != null

        when:
        SocketInspector.setConnectionReadonly(socket, true)
        p = m.handleRequest(copyRequest, socket)
        eventloopCurrent.run()
        then:
        p.whenResult { reply ->
            reply.toString().contains('READONLY')
        }.result

        when:
        copyRequest.u = new U('test')
        copyRequest.u.on = false
        p = m.handleRequest(copyRequest, socket)
        eventloopCurrent.run()
        then:
        p.whenResult { reply ->
            reply.toString().contains('permit limit')
        }.result

        when:
        def mgetData6 = new byte[6][]
        mgetData6[0] = 'mget'.bytes
        mgetData6[1] = 'key1'.bytes
        mgetData6[2] = 'key2'.bytes
        mgetData6[3] = 'key3'.bytes
        mgetData6[4] = 'key4'.bytes
        mgetData6[5] = 'key5'.bytes
        def mgetRequest = new Request(mgetData6, true, false)
        mgetRequest.slotNumber = slotNumber
        m.requestHandlerArray[0].parseSlots(mgetRequest)
        p = m.handleRequest(mgetRequest, socket)
        eventloopCurrent.run()
        then:
        p != null

        when:
        // ping need not parse slots, any slot worker can handle it
        def pingData = new byte[1][]
        pingData[0] = 'ping'.bytes
        def pingRequest = new Request(pingData, false, false)
        pingRequest.slotNumber = slotNumber
        m.requestHandlerArray[0].parseSlots(pingRequest)
        p = m.handleRequest(pingRequest, socket)
        eventloopCurrent.run()
        then:
        p != null

        when:
        pingRequest = new Request(pingData, true, false)
        p = m.handleRequest(pingRequest, socket)
        eventloopCurrent.run()
        then:
        p != null

        when:
        def pingData2 = new byte[2][]
        pingData2[0] = 'ping'.bytes
        pingData2[1] = 'world'.bytes
        def pingRequest2 = new Request(pingData2, false, false)
        p = m.handleRequest(pingRequest2, socket)
        eventloopCurrent.run()
        then:
        p != null

        when:
        Debug.instance.logCmd = true
        def echoData = new byte[1][]
        echoData[0] = 'echo'.bytes
        def echoRequest = new Request(echoData, false, false)
        p = m.handleRequest(echoRequest, socket)
        eventloopCurrent.run()
        then:
        p != null

        when:
        def echoData2 = new byte[2][]
        echoData2[0] = 'echo'.bytes
        echoData2[1] = 'world'.bytes
        def echoRequest2 = new Request(echoData2, false, false)
        p = m.handleRequest(echoRequest2, socket)
        eventloopCurrent.run()
        then:
        p != null

        when:
        // no slots and cross request worker
        def flushdbData = new byte[1][]
        flushdbData[0] = 'flushdb'.bytes
        def flushdbRequest = new Request(flushdbData, false, false)
        flushdbRequest.slotNumber = slotNumber
        m.requestHandlerArray[0].parseSlots(flushdbRequest)
        p = m.handleRequest(flushdbRequest, socket)
        eventloopCurrent.run()
        then:
        p != null

        when:
        def flushdbRequest2 = new Request(flushdbData, true, false)
        p = m.handleRequest(flushdbRequest2, socket)
        eventloopCurrent.run()
        then:
        p != null

        when:
        ArrayList<Request> pipeline = new ArrayList<>()
        pipeline << getRequest
        p = m.handlePipeline(pipeline, socket, slotNumber)
        eventloopCurrent.run()
        then:
        p != null

        when:
        pipeline << getRequest
        p = m.handlePipeline(pipeline, socket, slotNumber)
        eventloopCurrent.run()
        then:
        p != null

        when:
        pipeline.clear()
        def replRequest = new Request(null, false, true)
        replRequest.replRequest = new ReplRequest(11L, (short) 0, ReplMessageType.BYE, new byte[0], 0)
        pipeline << replRequest
        p = m.handlePipeline(pipeline, socket, slotNumber)
        eventloopCurrent.run()
        then:
        p != null

        when:
        // Set oneSlots to empty to avoid timeout in cleanUpAsync()
        // because LocalPersist.instance has internal eventloops that aren't the test's eventloop0/eventloop1
        LocalPersist.instance.clearOneSlotsForTest()
        m.onStop()
        then:
        m.requestHandlerArray[0].isStopped
        m.requestHandlerArray[1].isStopped

        when:
        def m1 = new MultiWorkerServer.InnerModule()
        def c = m1.confForSlot(config)
        then:
        1 == 1

        when:
        def b = m1.beforeCreateHandler(c, snowFlakes, config)
        then:
        1 == 1

        when:
        def cc = ConfForSlot.global
        def configX = Config.create()
                .with('doFileLock', "false")
                .with("net.listenAddresses", "localhost:7379")
                .with("debugMode", "true")
                .with("pureMemory", "true")
                .with("bucket.bucketsPerSlot", cc.confBucket.bucketsPerSlot.toString())
                .with("bucket.initialSplitNumber", cc.confBucket.initialSplitNumber.toString())
                .with("bucket.lruPerFd.percent", "100")
                .with("chunk.segmentNumberPerFd", cc.confChunk.segmentNumberPerFd.toString())
                .with("chunk.fdPerChunk", cc.confChunk.fdPerChunk.toString())
                .with("chunk.segmentLength", cc.confChunk.segmentLength.toString())
                .with("chunk.lruPerFd.maxSize", cc.confChunk.lruPerFd.maxSize.toString())
                .with("wal.oneChargeBucketNumber", cc.confWal.oneChargeBucketNumber.toString())
                .with("wal.valueSizeTrigger", cc.confWal.valueSizeTrigger.toString())
                .with("wal.shortValueSizeTrigger", cc.confWal.shortValueSizeTrigger.toString())
                .with("repl.binlogFileKeepMaxCount", cc.confRepl.binlogFileKeepMaxCount.toString())
                .with("bigString.lru.maxSize", cc.lruBigString.maxSize.toString())
                .with("kv.lru.maxSize", cc.lruKeyAndCompressedValueEncoded.maxSize.toString())
                .with("dynConfig", Config.create().with("repl_connect_timeout_millis", "6000"))
        m1.confForSlot(configX)
        m1.beforeCreateHandler(c, snowFlakes, configX)
        then:
        ConfForGlobal.initDynConfigItems.size() == 1
        1 == 1

        when:
        exception = false
        def config2 = Config.create()
                .with("slotNumber", (LocalPersist.MAX_SLOT_NUMBER + 1).toString())

        def snowFlakes1 = m.snowFlakes(ConfForSlot.global, config2)
        try {
            m1.beforeCreateHandler(c, snowFlakes1, config2)
        } catch (IllegalArgumentException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        exception = false
        def config22 = Config.create()
                .with("slotNumber", "0")
        try {
            m1.beforeCreateHandler(c, snowFlakes1, config22)
        } catch (IllegalArgumentException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        exception = false
        def config3 = Config.create()
                .with("slotNumber", "3")
        try {
            m1.beforeCreateHandler(c, snowFlakes1, config3)
        } catch (IllegalArgumentException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        ConfForGlobal.clusterEnabled = false
        exception = false
        def config4 = Config.create()
                .with("slotNumber", "1")
                .with("netWorkers", (MultiWorkerServer.MAX_NET_WORKERS + 1).toString())
        try {
            m1.beforeCreateHandler(c, snowFlakes1, config4)
        } catch (IllegalArgumentException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        exception = false
        def cpuNumber = Runtime.getRuntime().availableProcessors()
        def config5 = Config.create()
                .with("slotNumber", "1")
                .with("netWorkers", (cpuNumber + 1).toString())
        try {
            m1.beforeCreateHandler(c, snowFlakes1, config5)
        } catch (IllegalArgumentException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        exception = false
        def config6 = Config.create()
                .with("slotNumber", "2")
                .with("netWorkers", '3')
        try {
            m1.beforeCreateHandler(c, snowFlakes1, config6)
        } catch (IllegalArgumentException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        exception = false
        def config7 = Config.create()
                .with("slotNumber", "4")
                .with("netWorkers", '3')
        try {
            m1.beforeCreateHandler(c, snowFlakes1, config7)
        } catch (IllegalArgumentException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        exception = false
        def config77 = Config.create()
                .with("slotNumber", "4")
                .with("slotWorkers", '3')
        try {
            m1.beforeCreateHandler(c, snowFlakes1, config77)
        } catch (IllegalArgumentException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        exception = false
        def config44 = Config.create()
                .with("indexWorkers", (MultiWorkerServer.MAX_INDEX_WORKERS + 1).toString())
        try {
            m1.beforeCreateHandler(c, snowFlakes1, config44)
        } catch (IllegalArgumentException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when: 'indexWorkers > cpu number should still be rejected'
        exception = false
        def config55 = Config.create()
                .with("indexWorkers", (cpuNumber + 1).toString())
        try {
            m1.beforeCreateHandler(c, snowFlakes1, config55)
        } catch (IllegalArgumentException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        exception = false
        def config8 = Config.create()
                .with("bucket.bucketsPerSlot", (KeyBucket.MAX_BUCKETS_PER_SLOT + 1).toString())
        try {
            m1.confForSlot(config8)
        } catch (IllegalArgumentException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        exception = false
        def config9 = Config.create()
                .with("bucket.bucketsPerSlot", '1023')
        try {
            m1.confForSlot(config9)
        } catch (IllegalArgumentException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        exception = false
        def config10 = Config.create()
                .with("bucket.bucketsPerSlot", '1024')
                .with("chunk.fdPerChunk", (ConfForSlot.ConfChunk.MAX_FD_PER_CHUNK + 1).toString())
        try {
            m1.confForSlot(config10)
        } catch (IllegalArgumentException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        exception = false
        def config11 = Config.create()
                .with("chunk.fdPerChunk", '16')
                .with("wal.oneChargeBucketNumber", '4')
        try {
            m1.confForSlot(config11)
        } catch (IllegalArgumentException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        m1.requestHandlerArray(snowFlakes, b, config)
        then:
        1 == 1

        when:
        m1.scheduleRunnableArray(b, config)
        then:
        1 == 1

        when:
        m1.socketInspector(config)
        then:
        1 == 1

        cleanup:
        ConfForSlot.c1m.confBucket.bucketsPerSlot = KeyBucket.DEFAULT_BUCKETS_PER_SLOT
        ConfForSlot.c1m.confChunk.fdPerChunk = (byte) 1
        ConfForSlot.c1m.confWal.oneChargeBucketNumber = 32
        ConfForSlot.debugMode.confBucket.bucketsPerSlot = 4096
        ConfForSlot.debugMode.confChunk.fdPerChunk = (byte) 2
        ConfForSlot.debugMode.confWal.oneChargeBucketNumber = 32
        ConfForSlot.global = ConfForSlot.c1m
        givenConfigFile.delete()
        eventloop0.breakEventloop()
        eventloop1.breakEventloop()
    }

    def 'test static global v'() {
        given:
        def staticGlobalV = MultiWorkerServer.STATIC_GLOBAL_V

        when:
        ConfForGlobal.netListenAddress = 'localhost:7379'
        def config = Config.create()
        staticGlobalV.resetInfoServer(config)
        def infoServerList = staticGlobalV.infoServerList
        then:
        infoServerList.size() == 12
    }

    def 'test cluster slot cross shards'() {
        given:
        ConfForGlobal.clusterEnabled = true
        def eventloop0 = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        eventloop0.keepAlive(true)
        Thread.start {
            eventloop0.run()
        }
        Thread.sleep(100)

        def m = new MultiWorkerServer()
        m.isMockHandle = true
        m.slotWorkerEventloopArray = new Eventloop[1]
        m.slotWorkerEventloopArray[0] = eventloop0

        and:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        def snowFlake = new SnowFlake(1, 1)
        def requestHandler = new RequestHandler(workerId0, netWorkers, slotNumber, snowFlake, Config.create())
        m.requestHandlerArray = new RequestHandler[1]
        m.requestHandlerArray[0] = requestHandler

        and:
        ConfForGlobal.netListenAddress = 'localhost:7379'
        def multiShard = localPersist.getMultiShard()
        multiShard.mySelfShard().multiSlotRange.addSingle(0, 8191)
        def shard1 = new Shard()
        shard1.nodes << new Node(master: true, host: 'localhost', port: 7380)
        shard1.multiSlotRange = new MultiSlotRange(list: [])
        shard1.multiSlotRange.addSingle(8192, 16383)
        multiShard.shards << shard1
        multiShard.syncSnapshotForTest()

        when:
        AclUsers.instance.initForTest()
        // handle request
        def getData2 = new byte[2][]
        getData2[0] = 'get'.bytes
        getData2[1] = 'key'.bytes
        def getRequest = new Request(getData2, false, false)
        getRequest.slotNumber = slotNumber
        requestHandler.parseSlots(getRequest)
        // MOVED
        m.handleRequest(getRequest, null)
        then:
        1 == 1

        when:
        def checkResult = m.checkClusterSlot(getRequest.slotWithKeyHashList)
        then:
        checkResult instanceof ErrorReply
        (checkResult as ErrorReply).message == "MOVED ${getRequest.slotWithKeyHashList.first().toClientSlot()} localhost:7380"

        when:
        ArrayList<BaseCommand.SlotWithKeyHash> ignoreSlotWithKeyHashList = [BaseCommand.SlotWithKeyHash.TO_FIX_FIRST_SLOT]
        def checkResult2 = m.checkClusterSlot(ignoreSlotWithKeyHashList)
        then:
        checkResult2 == null

        when:
        def socket = SocketInspectorTest.mockTcpSocket()
        multiShard.shards[0].nodes[0].mySelf = false
        multiShard.shards[1].nodes[0].mySelf = true
        multiShard.syncSnapshotForTest()
        m.handleRequest(getRequest, socket)
        then:
        1 == 1

        when:
        def getData5 = new byte[5][]
        getData5[0] = 'mget'.bytes
        for (i in 1..<5) {
            getData5[i] = ('key:' + i).bytes
        }
        def getRequest2 = new Request(getData5, false, false)
        getRequest2.slotNumber = slotNumber
        requestHandler.parseSlots(getRequest2)
        m.handleRequest(getRequest2, socket)
        then:
        1 == 1

        when:
        multiShard.shards[0].multiSlotRange.list[0].end = 4095
        def shard2 = new Shard()
        shard2.nodes << new Node(master: true, host: 'localhost', port: 7381)
        shard2.multiSlotRange = new MultiSlotRange(list: [])
        shard2.multiSlotRange.addSingle(4096, 8191)
        multiShard.shards << shard2
        multiShard.syncSnapshotForTest()
        m.handleRequest(getRequest2, socket)
        then:
        1 == 1

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
        ConfForGlobal.clusterEnabled = false
    }

    def 'test cluster slot cross shards from non slot thread'() {
        given:
        ConfForGlobal.clusterEnabled = true
        def eventloop0 = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        eventloop0.keepAlive(true)
        Thread.start {
            eventloop0.run()
        }
        Thread.sleep(100)

        def m = new MultiWorkerServer()
        m.isMockHandle = true
        m.slotWorkerEventloopArray = new Eventloop[1]
        m.slotWorkerEventloopArray[0] = eventloop0

        and:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        def snowFlake = new SnowFlake(1, 1)
        def requestHandler = new RequestHandler(workerId0, netWorkers, slotNumber, snowFlake, Config.create())
        m.requestHandlerArray = new RequestHandler[1]
        m.requestHandlerArray[0] = requestHandler

        and:
        ConfForGlobal.netListenAddress = 'localhost:7379'
        def multiShard = localPersist.getMultiShard()
        multiShard.mySelfShard().multiSlotRange.addSingle(0, 8191)
        def shard1 = new Shard()
        shard1.nodes << new Node(master: true, host: 'localhost', port: 7380)
        shard1.multiSlotRange = new MultiSlotRange(list: [])
        shard1.multiSlotRange.addSingle(8192, 16383)
        multiShard.shards << shard1
        multiShard.syncSnapshotForTest()
        and:
        def getData2 = new byte[2][]
        getData2[0] = 'get'.bytes
        getData2[1] = 'key'.bytes
        def getRequest = new Request(getData2, false, false)
        getRequest.slotNumber = slotNumber
        requestHandler.parseSlots(getRequest)

        when:
        def resultRef = new AtomicReference<ErrorReply>()
        def errorRef = new AtomicReference<Throwable>()
        def worker = Thread.start {
            try {
                resultRef.set(m.checkClusterSlot(getRequest.slotWithKeyHashList))
            } catch (Throwable t) {
                errorRef.set(t)
            }
        }
        worker.join()

        then:
        errorRef.get() == null
        resultRef.get() != null
        resultRef.get().message == "MOVED ${getRequest.slotWithKeyHashList.first().toClientSlot()} localhost:7380"

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
        ConfForGlobal.clusterEnabled = false
    }

    def 'test bucket LRU percent computes correct maxSize for non-100 percent'() {
        given:
        var m1 = new MultiWorkerServer.InnerModule()
        var cc = ConfForSlot.global

        def config50 = Config.create()
                .with('doFileLock', "false")
                .with("net.listenAddresses", "localhost:7379")
                .with("debugMode", "true")
                .with("pureMemory", "true")
                .with("bucket.bucketsPerSlot", cc.confBucket.bucketsPerSlot.toString())
                .with("bucket.initialSplitNumber", cc.confBucket.initialSplitNumber.toString())
                .with("bucket.lruPerFd.percent", "50")
                .with("chunk.segmentNumberPerFd", cc.confChunk.segmentNumberPerFd.toString())
                .with("chunk.fdPerChunk", cc.confChunk.fdPerChunk.toString())
                .with("chunk.segmentLength", cc.confChunk.segmentLength.toString())
                .with("wal.oneChargeBucketNumber", cc.confWal.oneChargeBucketNumber.toString())
                .with("wal.valueSizeTrigger", cc.confWal.valueSizeTrigger.toString())
                .with("wal.shortValueSizeTrigger", cc.confWal.shortValueSizeTrigger.toString())

        when:
        m1.confForSlot(config50)

        then:
        def buckets = ConfForSlot.global.confBucket.bucketsPerSlot
        ConfForSlot.global.confBucket.lruPerFd.maxSize == buckets / 2
    }

    def 'test startup dyn config items clear when config omits dynConfig'() {
        given:
        var m1 = new MultiWorkerServer.InnerModule()
        var cc = ConfForSlot.global
        ConfForGlobal.initDynConfigItems.clear()

        def baseConfig = {
            Config.create()
                    .with('doFileLock', "false")
                    .with("net.listenAddresses", "localhost:7379")
                    .with("debugMode", "true")
                    .with("pureMemory", "true")
                    .with("bucket.bucketsPerSlot", cc.confBucket.bucketsPerSlot.toString())
                    .with("bucket.initialSplitNumber", cc.confBucket.initialSplitNumber.toString())
                    .with("chunk.segmentNumberPerFd", cc.confChunk.segmentNumberPerFd.toString())
                    .with("chunk.fdPerChunk", cc.confChunk.fdPerChunk.toString())
                    .with("chunk.segmentLength", cc.confChunk.segmentLength.toString())
                    .with("wal.oneChargeBucketNumber", cc.confWal.oneChargeBucketNumber.toString())
                    .with("wal.valueSizeTrigger", cc.confWal.valueSizeTrigger.toString())
                    .with("wal.shortValueSizeTrigger", cc.confWal.shortValueSizeTrigger.toString())
        }

        when:
        m1.confForSlot(baseConfig().with("dynConfig", Config.create().with("type_zset_max_size", "4096")))

        then:
        ConfForGlobal.initDynConfigItems["type_zset_max_size"] == "4096"

        when:
        m1.confForSlot(baseConfig())

        then:
        ConfForGlobal.initDynConfigItems.isEmpty()

        cleanup:
        ConfForGlobal.initDynConfigItems.clear()
    }

    def 'test onceScanMaxLoopCount accepts values above 127 via config'() {
        given:
        var m1 = new MultiWorkerServer.InnerModule()
        var cc = ConfForSlot.global

        def config = Config.create()
                .with('doFileLock', "false")
                .with("net.listenAddresses", "localhost:7379")
                .with("debugMode", "true")
                .with("pureMemory", "true")
                .with("bucket.bucketsPerSlot", cc.confBucket.bucketsPerSlot.toString())
                .with("bucket.initialSplitNumber", cc.confBucket.initialSplitNumber.toString())
                .with("bucket.onceScanMaxLoopCount", "512")
                .with("chunk.segmentNumberPerFd", cc.confChunk.segmentNumberPerFd.toString())
                .with("chunk.fdPerChunk", cc.confChunk.fdPerChunk.toString())
                .with("chunk.segmentLength", cc.confChunk.segmentLength.toString())
                .with("wal.oneChargeBucketNumber", cc.confWal.oneChargeBucketNumber.toString())
                .with("wal.valueSizeTrigger", cc.confWal.valueSizeTrigger.toString())
                .with("wal.shortValueSizeTrigger", cc.confWal.shortValueSizeTrigger.toString())
                .with("wal.onceScanMaxLoopCount", "512")

        when:
        m1.confForSlot(config)

        then:
        ConfForSlot.global.confBucket.onceScanMaxLoopCount == 512
        ConfForSlot.global.confWal.onceScanMaxLoopCount == 512
    }

    def 'test repl short config rejects overflow values'() {
        given:
        var m1 = new MultiWorkerServer.InnerModule()
        var cc = ConfForSlot.global

        def makeConfig = { String key, String value ->
            Config.create()
                    .with('doFileLock', "false")
                    .with("net.listenAddresses", "localhost:7379")
                    .with("debugMode", "true")
                    .with("pureMemory", "true")
                    .with("bucket.bucketsPerSlot", cc.confBucket.bucketsPerSlot.toString())
                    .with("bucket.initialSplitNumber", cc.confBucket.initialSplitNumber.toString())
                    .with("chunk.segmentNumberPerFd", cc.confChunk.segmentNumberPerFd.toString())
                    .with("chunk.fdPerChunk", cc.confChunk.fdPerChunk.toString())
                    .with("chunk.segmentLength", cc.confChunk.segmentLength.toString())
                    .with("wal.oneChargeBucketNumber", cc.confWal.oneChargeBucketNumber.toString())
                    .with("wal.valueSizeTrigger", cc.confWal.valueSizeTrigger.toString())
                    .with("wal.shortValueSizeTrigger", cc.confWal.shortValueSizeTrigger.toString())
                    .with(key, value)
        }

        when: '65538 would truncate to short 2, should be rejected'
        m1.confForSlot(makeConfig("repl.binlogFileKeepMaxCount", "65538"))
        then:
        def e2 = thrown(IllegalArgumentException)
        e2.message.contains("binlogFileKeepMaxCount")

        when: 'negative value should be rejected for file keep max count'
        m1.confForSlot(makeConfig("repl.binlogFileKeepMaxCount", "-1"))
        then:
        def e4 = thrown(IllegalArgumentException)
        e4.message.contains("binlogFileKeepMaxCount")

        when: 'valid values should be accepted'
        def validConfig = Config.create()
                .with('doFileLock', "false")
                .with("net.listenAddresses", "localhost:7379")
                .with("debugMode", "true")
                .with("pureMemory", "true")
                .with("bucket.bucketsPerSlot", cc.confBucket.bucketsPerSlot.toString())
                .with("bucket.initialSplitNumber", cc.confBucket.initialSplitNumber.toString())
                .with("chunk.segmentNumberPerFd", cc.confChunk.segmentNumberPerFd.toString())
                .with("chunk.fdPerChunk", cc.confChunk.fdPerChunk.toString())
                .with("chunk.segmentLength", cc.confChunk.segmentLength.toString())
                .with("wal.oneChargeBucketNumber", cc.confWal.oneChargeBucketNumber.toString())
                .with("wal.valueSizeTrigger", cc.confWal.valueSizeTrigger.toString())
                .with("wal.shortValueSizeTrigger", cc.confWal.shortValueSizeTrigger.toString())
                .with("repl.binlogFileKeepMaxCount", "30")
        m1.confForSlot(validConfig)
        then:
        ConfForSlot.global.confRepl.binlogFileKeepMaxCount == (short) 30
    }

    def 'test bucket initialSplitNumber rejects overflow and accepts only 1, 3, or 9'() {
        given:
        var m1 = new MultiWorkerServer.InnerModule()
        var cc = ConfForSlot.global

        def makeConfig = { String value ->
            Config.create()
                    .with('doFileLock', "false")
                    .with("net.listenAddresses", "localhost:7379")
                    .with("pureMemory", "true")
                    .with("bucket.bucketsPerSlot", cc.confBucket.bucketsPerSlot.toString())
                    .with("bucket.initialSplitNumber", value)
                    .with("chunk.segmentNumberPerFd", cc.confChunk.segmentNumberPerFd.toString())
                    .with("chunk.fdPerChunk", cc.confChunk.fdPerChunk.toString())
                    .with("chunk.segmentLength", cc.confChunk.segmentLength.toString())
                    .with("wal.oneChargeBucketNumber", cc.confWal.oneChargeBucketNumber.toString())
                    .with("wal.valueSizeTrigger", cc.confWal.valueSizeTrigger.toString())
                    .with("wal.shortValueSizeTrigger", cc.confWal.shortValueSizeTrigger.toString())
        }

        when: '257 would truncate to byte 1, should be rejected'
        m1.confForSlot(makeConfig("257"))
        then:
        def e1 = thrown(IllegalArgumentException)
        e1.message.contains("initialSplitNumber")

        when: '259 would truncate to byte 3, should be rejected'
        m1.confForSlot(makeConfig("259"))
        then:
        def e2 = thrown(IllegalArgumentException)
        e2.message.contains("initialSplitNumber")

        when: 'invalid value 2 should be rejected'
        m1.confForSlot(makeConfig("2"))
        then:
        def e3 = thrown(IllegalArgumentException)
        e3.message.contains("initialSplitNumber")

        when: 'valid value 1'
        m1.confForSlot(makeConfig("1"))
        then:
        ConfForSlot.global.confBucket.initialSplitNumber == (byte) 1

        when: 'valid value 3'
        m1.confForSlot(makeConfig("3"))
        then:
        ConfForSlot.global.confBucket.initialSplitNumber == (byte) 3

        when: 'valid value 9'
        m1.confForSlot(makeConfig("9"))
        then:
        ConfForSlot.global.confBucket.initialSplitNumber == (byte) 9
    }

    def 'test prepareConfig respects MAIN_ARGS for socket settings'() {
        given:
        def tempFile = File.createTempFile('velo-test-socket-', '.properties')
        tempFile.deleteOnExit()
        tempFile.text = '''
            ApplicationSettings.SocketSettings.sendBufferSize=222222
            ApplicationSettings.SocketSettings.receiveBufferSize=222222
            ApplicationSettings.ServerSocketSettings.backlog=333333
            ApplicationSettings.ServerSocketSettings.receiveBufferSize=333333
            '''.stripIndent()

        def oldMainArgs = MultiWorkerServer.MAIN_ARGS
        def oldSendBuf = System.getProperty('io.activej.reactor.net.SocketSettings.sendBufferSize')
        def oldRecvBuf = System.getProperty('io.activej.reactor.net.SocketSettings.receiveBufferSize')
        def oldBacklog = System.getProperty('io.activej.reactor.net.ServerSocketSettings.backlog')
        def oldSsRecvBuf = System.getProperty('io.activej.reactor.net.ServerSocketSettings.receiveBufferSize')

        when: 'prepareConfig with MAIN_ARGS null ignores custom file'
        MultiWorkerServer.MAIN_ARGS = null
        MultiWorkerServer.prepareConfig()
        def sendBufBeforeMainArgs = System.getProperty('io.activej.reactor.net.SocketSettings.sendBufferSize')

        then: 'socket settings come from default config, not our custom file'
        sendBufBeforeMainArgs != '222222'

        when: 'prepareConfig with MAIN_ARGS set to custom file'
        MultiWorkerServer.MAIN_ARGS = [tempFile.absolutePath] as String[]
        MultiWorkerServer.prepareConfig()

        then: 'socket settings come from our custom file'
        System.getProperty('io.activej.reactor.net.SocketSettings.sendBufferSize') == '222222'
        System.getProperty('io.activej.reactor.net.SocketSettings.receiveBufferSize') == '222222'
        System.getProperty('io.activej.reactor.net.ServerSocketSettings.backlog') == '333333'
        System.getProperty('io.activej.reactor.net.ServerSocketSettings.receiveBufferSize') == '333333'

        cleanup:
        MultiWorkerServer.MAIN_ARGS = oldMainArgs
        if (oldSendBuf != null) {
            System.setProperty('io.activej.reactor.net.SocketSettings.sendBufferSize', oldSendBuf)
        } else {
            System.clearProperty('io.activej.reactor.net.SocketSettings.sendBufferSize')
        }
        if (oldRecvBuf != null) {
            System.setProperty('io.activej.reactor.net.SocketSettings.receiveBufferSize', oldRecvBuf)
        } else {
            System.clearProperty('io.activej.reactor.net.SocketSettings.receiveBufferSize')
        }
        if (oldBacklog != null) {
            System.setProperty('io.activej.reactor.net.ServerSocketSettings.backlog', oldBacklog)
        } else {
            System.clearProperty('io.activej.reactor.net.ServerSocketSettings.backlog')
        }
        if (oldSsRecvBuf != null) {
            System.setProperty('io.activej.reactor.net.ServerSocketSettings.receiveBufferSize', oldSsRecvBuf)
        } else {
            System.clearProperty('io.activej.reactor.net.ServerSocketSettings.receiveBufferSize')
        }
        tempFile.delete()
    }

    def 'test beforeCreateHandler rejects non-positive worker counts'() {
        given:
        def m1 = new MultiWorkerServer.InnerModule()
        def c = ConfForSlot.global
        def snowFlakes1 = new SnowFlake[1]
        snowFlakes1[0] = new SnowFlake(1, 1)

        when: 'netWorkers=0 should be rejected'
        def configNetZero = Config.create()
                .with("slotNumber", "1")
                .with("netWorkers", "0")
        m1.beforeCreateHandler(c, snowFlakes1, configNetZero)
        then:
        def e1 = thrown(IllegalArgumentException)
        e1.message.contains("Net workers")

        when: 'netWorkers=-1 should be rejected'
        def configNetNeg = Config.create()
                .with("slotNumber", "1")
                .with("netWorkers", "-1")
        m1.beforeCreateHandler(c, snowFlakes1, configNetNeg)
        then:
        def e2 = thrown(IllegalArgumentException)
        e2.message.contains("Net workers")

        when: 'slotWorkers=0 should be rejected'
        def configSlotZero = Config.create()
                .with("slotNumber", "1")
                .with("netWorkers", "1")
                .with("slotWorkers", "0")
        m1.beforeCreateHandler(c, snowFlakes1, configSlotZero)
        then:
        def e3 = thrown(IllegalArgumentException)
        e3.message.contains("Slot workers")

        when: 'slotWorkers=-1 should be rejected'
        def configSlotNeg = Config.create()
                .with("slotNumber", "1")
                .with("netWorkers", "1")
                .with("slotWorkers", "-1")
        m1.beforeCreateHandler(c, snowFlakes1, configSlotNeg)
        then:
        def e4 = thrown(IllegalArgumentException)
        e4.message.contains("Slot workers")

        when: 'indexWorkers=0 should be rejected'
        def configIdxZero = Config.create()
                .with("slotNumber", "1")
                .with("netWorkers", "1")
                .with("slotWorkers", "1")
                .with("indexWorkers", "0")
        m1.beforeCreateHandler(c, snowFlakes1, configIdxZero)
        then:
        def e5 = thrown(IllegalArgumentException)
        e5.message.contains("Index workers")

        when: 'indexWorkers=-1 should be rejected'
        def configIdxNeg = Config.create()
                .with("slotNumber", "1")
                .with("netWorkers", "1")
                .with("slotWorkers", "1")
                .with("indexWorkers", "-1")
        m1.beforeCreateHandler(c, snowFlakes1, configIdxNeg)
        then:
        def e6 = thrown(IllegalArgumentException)
        e6.message.contains("Index workers")
    }

    def 'test pid file truncated when reused from prior process'() {
        given:
        def tempDir = new File(System.getProperty('java.io.tmpdir'), "velo-test-pid-${System.nanoTime()}")
        tempDir.mkdirs()
        def pidFile = new File(tempDir, 'velo.pid')

        // simulate a prior process that wrote a longer PID (e.g. 10 digits)
        pidFile.text = '9999999999'

        def config = Config.create()
                .with('dir', tempDir.absolutePath)
                .with('doFileLock', 'true')

        when:
        MultiWorkerServer.dirFile(config, true)

        then: 'pid file contains exactly the current PID, not stale trailing digits'
        def currentPid = String.valueOf(ProcessHandle.current().pid())
        pidFile.text == currentPid

        cleanup:
        // release file lock and channel via test only accessors since fields are private
        try {
            def lock = MultiWorkerServer.getPidFileLock()
            if (lock != null) {
                lock.release()
            }
            def channel = MultiWorkerServer.getPidFileChannel()
            if (channel != null) {
                channel.close()
            }
        } catch (Exception ignored) {
        }
        tempDir.deleteDir()
    }

    def 'test concurrent dirFile attempt does not truncate locked pid file'() {
        given:
        def tempDir = new File(System.getProperty('java.io.tmpdir'), "velo-test-pid2-${System.nanoTime()}")
        tempDir.mkdirs()
        def pidFile = new File(tempDir, 'velo.pid')

        // simulate a running process: write a long PID and hold a lock
        pidFile.text = '9999999999'
        def firstChannel = FileChannel.open(pidFile.toPath(), StandardOpenOption.CREATE, StandardOpenOption.WRITE)
        def firstLock = firstChannel.tryLock()
        assert firstLock != null: 'first lock should succeed'

        def config = Config.create()
                .with('dir', tempDir.absolutePath)
                .with('doFileLock', 'true')

        when: 'second startup attempt while first holds the lock'
        MultiWorkerServer.dirFile(config, true)

        then: 'should throw because lock is held'
        def ex = thrown(RuntimeException)

        and: 'pid file content is NOT destroyed — still has the original PID'
        pidFile.text == '9999999999'

        cleanup:
        firstLock.release()
        firstChannel.close()
        // release any channel dirFile may have opened before failing
        try {
            def channel = MultiWorkerServer.getPidFileChannel()
            if (channel != null) {
                channel.close()
            }
        } catch (Exception ignored) {
        }
        tempDir.deleteDir()
    }

    private static class StubResultRequestHandler extends RequestHandler {
        volatile Closure<CommandResult> responder

        StubResultRequestHandler() {
            super((byte) 0, (byte) 1, (short) 1, new SnowFlake(1, 1), Config.create())
        }

        @Override
        @NotNull
        CommandResult handle(@NotNull Request request, ITcpSocket socket) {
            return responder.call(request, socket)
        }
    }

    def 'test CommandResult return types on BaseCommand and RequestHandler'() {
        expect:
        BaseCommand.getDeclaredMethod('handle').returnType == CommandResult
        BaseCommand.getDeclaredMethod('execute', String).returnType == CommandResult
        BaseCommand.getDeclaredMethod('execute', String, BaseCommand.DataArrayReplacer).returnType == CommandResult
        RequestHandler.getDeclaredMethod('handle', Request, ITcpSocket).returnType == CommandResult
    }

    def 'test single-hop multi-worker dispatch with pending AsyncReply for RESP2 RESP3 HTTP and FORMAT'() {
        given:
        def oldSocketInspector = MultiWorkerServer.STATIC_GLOBAL_V.socketInspector
        def netLoop = Eventloop.builder().withThreadName('test-singlehop-net').build()
        def slotLoop = Eventloop.builder().withThreadName('test-singlehop-slot').build()
        netLoop.keepAlive(true)
        slotLoop.keepAlive(true)
        def netThread = new Thread({ netLoop.run() }, 'test-singlehop-net')
        def slotThread = new Thread({ slotLoop.run() }, 'test-singlehop-slot')
        netThread.start()
        slotThread.start()

        def socket = SocketInspectorTest.mockTcpSocket(netLoop)
        def inspector = new SocketInspector()
        inspector.initByNetWorkerEventloopArray([slotLoop] as Eventloop[], [netLoop] as Eventloop[])
        MultiWorkerServer.STATIC_GLOBAL_V.socketInspector = inspector

        def server = new MultiWorkerServer()
        server.socketInspector = inspector
        def stubHandler = new StubResultRequestHandler()

        def dispatchAsync = { Request req, boolean isResp3, Closure<Void> settler ->
            def userData = SocketInspector.createUserDataIfNotSet(socket)
            userData.isResp3 = isResp3
            userData.replyMode = VeloUserDataInSocket.ReplyMode.on

            def asyncReply = new AsyncReply()
            def handleThreadRef = new AtomicReference<Thread>()
            def handleDoneLatch = new CountDownLatch(1)
            stubHandler.responder = { Request r, ITcpSocket s ->
                handleThreadRef.set(Thread.currentThread())
                handleDoneLatch.countDown()
                return asyncReply
            }

            def callbackThreadRef = new AtomicReference<Thread>()
            def wireRef = new AtomicReference<String>()
            def errRef = new AtomicReference<Exception>()
            def doneLatch = new CountDownLatch(1)

            netLoop.execute {
                server.getByteBufPromiseByOtherEventloop(req, socket, stubHandler, slotLoop)
                        .whenComplete { ByteBuf buf, Exception ex ->
                            callbackThreadRef.set(Thread.currentThread())
                            if (ex != null) {
                                errRef.set(ex)
                            } else if (buf != null) {
                                wireRef.set(new String(buf.asArray(), StandardCharsets.UTF_8))
                            }
                            doneLatch.countDown()
                        }
            }

            assert handleDoneLatch.await(5, TimeUnit.SECONDS)
            // Single-hop guarantee: promise must remain pending until the AsyncReply settles
            assert !doneLatch.await(30, TimeUnit.MILLISECONDS)

            def settlerThread = new Thread({ settler.call(asyncReply) }, 'test-async-settler')
            settlerThread.start()
            settlerThread.join(5_000)

            assert doneLatch.await(5, TimeUnit.SECONDS)
            return [
                    handleThread  : handleThreadRef.get(),
                    callbackThread: callbackThreadRef.get(),
                    wire          : wireRef.get(),
                    error         : errRef.get()
            ]
        }

        when: 'RESP2 NilReply settled from another thread'
        def resp2Req = new Request(['get'.bytes, 'k'.bytes] as byte[][], false, false)
        def resp2Res = dispatchAsync(resp2Req, false) { AsyncReply ar -> ar.complete(NilReply.INSTANCE) }

        and: 'RESP3 NilReply settled from another thread'
        def resp3Req = new Request(['get'.bytes, 'k'.bytes] as byte[][], false, false)
        def resp3Res = dispatchAsync(resp3Req, true) { AsyncReply ar -> ar.complete(NilReply.INSTANCE) }

        and: 'HTTP BulkReply settled from another thread'
        def httpReq = new Request(['get'.bytes, 'k'.bytes] as byte[][], true, false)
        def httpRes = dispatchAsync(httpReq, false) { AsyncReply ar -> ar.complete(new BulkReply('hello'.bytes)) }

        and: 'ErrorReply FORMAT rewritten to WRONG_NUMBER'
        def fmtReq = new Request(['get'.bytes] as byte[][], false, false)
        def fmtRes = dispatchAsync(fmtReq, false) { AsyncReply ar -> ar.complete(ErrorReply.FORMAT) }

        then:
        resp2Res.error == null
        resp2Res.handleThread === slotThread
        resp2Res.callbackThread === netThread
        resp2Res.wire == '$-1\r\n'

        resp3Res.error == null
        resp3Res.handleThread === slotThread
        resp3Res.callbackThread === netThread
        resp3Res.wire == '_\r\n'

        httpRes.error == null
        httpRes.handleThread === slotThread
        httpRes.callbackThread === netThread
        httpRes.wire.startsWith('HTTP/1.1 200 OK\r\n')
        httpRes.wire.endsWith('\r\n\r\nhello')

        fmtRes.error == null
        fmtRes.handleThread === slotThread
        fmtRes.callbackThread === netThread
        fmtRes.wire == "-ERR wrong number of arguments for 'get' command\r\n"

        cleanup:
        stubHandler?.stop()
        MultiWorkerServer.STATIC_GLOBAL_V.socketInspector = oldSocketInspector
        netLoop.execute {
            netLoop.keepAlive(false)
            netLoop.breakEventloop()
        }
        slotLoop.execute {
            slotLoop.keepAlive(false)
            slotLoop.breakEventloop()
        }
        netThread.join(5_000)
        slotThread.join(5_000)
    }

    def 'test single-hop multi-worker dispatch handles async and sync exceptions on net worker'() {
        given:
        def oldSocketInspector = MultiWorkerServer.STATIC_GLOBAL_V.socketInspector
        def netLoop = Eventloop.builder().withThreadName('test-singlehop-ex-net').build()
        def slotLoop = Eventloop.builder().withThreadName('test-singlehop-ex-slot').build()
        netLoop.keepAlive(true)
        slotLoop.keepAlive(true)
        def netThread = new Thread({ netLoop.run() }, 'test-singlehop-ex-net')
        def slotThread = new Thread({ slotLoop.run() }, 'test-singlehop-ex-slot')
        netThread.start()
        slotThread.start()

        def socket = SocketInspectorTest.mockTcpSocket(netLoop)
        def inspector = new SocketInspector()
        inspector.initByNetWorkerEventloopArray([slotLoop] as Eventloop[], [netLoop] as Eventloop[])
        MultiWorkerServer.STATIC_GLOBAL_V.socketInspector = inspector

        def server = new MultiWorkerServer()
        server.socketInspector = inspector
        def stubHandler = new StubResultRequestHandler()

        def runCase = { Request req, Closure<CommandResult> responderFn, Closure<Void> postHandle ->
            def handleDoneLatch = new CountDownLatch(1)
            stubHandler.responder = { Request r, ITcpSocket s ->
                try {
                    return responderFn.call(r, s)
                } finally {
                    handleDoneLatch.countDown()
                }
            }
            def callbackThreadRef = new AtomicReference<Thread>()
            def wireRef = new AtomicReference<String>()
            def errRef = new AtomicReference<Exception>()
            def doneLatch = new CountDownLatch(1)

            netLoop.execute {
                server.getByteBufPromiseByOtherEventloop(req, socket, stubHandler, slotLoop)
                        .whenComplete { ByteBuf buf, Exception ex ->
                            callbackThreadRef.set(Thread.currentThread())
                            if (ex != null) {
                                errRef.set(ex)
                            } else if (buf != null) {
                                wireRef.set(new String(buf.asArray(), StandardCharsets.UTF_8))
                            }
                            doneLatch.countDown()
                        }
            }
            assert handleDoneLatch.await(5, TimeUnit.SECONDS)
            if (postHandle != null) {
                postHandle.call()
            }
            assert doneLatch.await(5, TimeUnit.SECONDS)
            return [callbackThread: callbackThreadRef.get(), wire: wireRef.get(), error: errRef.get()]
        }

        when: 'AsyncReply completed exceptionally for RESP request'
        def asyncResp = new AsyncReply()
        def respEx = runCase(new Request(['get'.bytes, 'k'.bytes] as byte[][], false, false),
                { r, s -> asyncResp },
                { asyncResp.completeExceptionally(new RuntimeException('async boom')) })

        and: 'AsyncReply completed exceptionally for HTTP request'
        def asyncHttp = new AsyncReply()
        def httpEx = runCase(new Request(['get'.bytes, 'k'.bytes] as byte[][], true, false),
                { r, s -> asyncHttp },
                { asyncHttp.completeExceptionally(new IllegalStateException('http async boom')) })

        and: 'synchronous handler throws RuntimeException on slot worker'
        def syncEx = runCase(new Request(['get'.bytes, 'k'.bytes] as byte[][], false, false),
                { r, s -> throw new RuntimeException('sync boom') },
                null)

        and: 'null-message exception on RESP and HTTP falls back to exception class name without NPE'
        def asyncNullMsgResp = new AsyncReply()
        def nullMsgRespEx = runCase(new Request(['get'.bytes, 'k'.bytes] as byte[][], false, false),
                { r, s -> asyncNullMsgResp },
                { asyncNullMsgResp.completeExceptionally(new IllegalStateException()) })

        def asyncNullMsgHttp = new AsyncReply()
        def nullMsgHttpEx = runCase(new Request(['get'.bytes, 'k'.bytes] as byte[][], true, false),
                { r, s -> asyncNullMsgHttp },
                { asyncNullMsgHttp.completeExceptionally(new NullPointerException()) })

        and: 'synchronous handler throws non-Exception Error on slot worker'
        def syncErrorEx = runCase(new Request(['get'.bytes, 'k'.bytes] as byte[][], false, false),
                { r, s -> throw new AssertionError('fatal slot error') },
                null)

        then:
        respEx.error == null
        respEx.callbackThread === netThread
        respEx.wire == '-ERR async boom\r\n'

        httpEx.error == null
        httpEx.callbackThread === netThread
        httpEx.wire.startsWith('HTTP/1.1 500 Internal Server Error\r\n')
        httpEx.wire.contains('http async boom')

        syncEx.error == null
        syncEx.callbackThread === netThread
        syncEx.wire == '-ERR sync boom\r\n'

        nullMsgRespEx.error == null
        nullMsgRespEx.callbackThread === netThread
        nullMsgRespEx.wire == '-ERR IllegalStateException\r\n'

        nullMsgHttpEx.error == null
        nullMsgHttpEx.callbackThread === netThread
        nullMsgHttpEx.wire.startsWith('HTTP/1.1 500 Internal Server Error\r\n')
        nullMsgHttpEx.wire.endsWith('\r\n\r\nNullPointerException')

        syncErrorEx.error == null
        syncErrorEx.callbackThread === netThread
        syncErrorEx.wire.startsWith('-ERR ')
        syncErrorEx.wire.contains('fatal slot error')

        cleanup:
        stubHandler?.stop()
        MultiWorkerServer.STATIC_GLOBAL_V.socketInspector = oldSocketInspector
        netLoop.execute {
            netLoop.keepAlive(false)
            netLoop.breakEventloop()
        }
        slotLoop.execute {
            slotLoop.keepAlive(false)
            slotLoop.breakEventloop()
        }
        netThread.join(5_000)
        slotThread.join(5_000)
    }

    def 'test single-hop multi-worker dispatch with sync Reply null reply and suppressed reply mode'() {
        given:
        def oldSocketInspector = MultiWorkerServer.STATIC_GLOBAL_V.socketInspector
        def netLoop = Eventloop.builder().withThreadName('test-singlehop-sync-net').build()
        def slotLoop = Eventloop.builder().withThreadName('test-singlehop-sync-slot').build()
        netLoop.keepAlive(true)
        slotLoop.keepAlive(true)
        def netThread = new Thread({ netLoop.run() }, 'test-singlehop-sync-net')
        def slotThread = new Thread({ slotLoop.run() }, 'test-singlehop-sync-slot')
        netThread.start()
        slotThread.start()

        def socket = SocketInspectorTest.mockTcpSocket(netLoop)
        def inspector = new SocketInspector()
        inspector.initByNetWorkerEventloopArray([slotLoop] as Eventloop[], [netLoop] as Eventloop[])
        MultiWorkerServer.STATIC_GLOBAL_V.socketInspector = inspector

        def server = new MultiWorkerServer()
        server.socketInspector = inspector
        def stubHandler = new StubResultRequestHandler()

        def dispatchSync = { Request req, boolean isResp3, CommandResult result ->
            def userData = SocketInspector.createUserDataIfNotSet(socket)
            userData.isResp3 = isResp3
            userData.replyMode = VeloUserDataInSocket.ReplyMode.on
            stubHandler.responder = { r, s -> result }

            def callbackThreadRef = new AtomicReference<Thread>()
            def bufRef = new AtomicReference<ByteBuf>()
            def errRef = new AtomicReference<Exception>()
            def doneLatch = new CountDownLatch(1)

            netLoop.execute {
                server.getByteBufPromiseByOtherEventloop(req, socket, stubHandler, slotLoop)
                        .whenComplete { ByteBuf buf, Exception ex ->
                            callbackThreadRef.set(Thread.currentThread())
                            bufRef.set(buf)
                            errRef.set(ex)
                            doneLatch.countDown()
                        }
            }
            assert doneLatch.await(5, TimeUnit.SECONDS)
            return [
                    callbackThread: callbackThreadRef.get(),
                    buf           : bufRef.get(),
                    wire          : bufRef.get() == null ? null : new String(bufRef.get().asArray(), StandardCharsets.UTF_8),
                    error         : errRef.get()
            ]
        }

        when: 'synchronous RESP2, RESP3, HTTP, FORMAT, and null replies'
        def syncResp2 = dispatchSync(new Request(['set'.bytes, 'k'.bytes, 'v'.bytes] as byte[][], false, false), false, OKReply.INSTANCE)
        def syncResp3 = dispatchSync(new Request(['get'.bytes, 'k'.bytes] as byte[][], false, false), true, NilReply.INSTANCE)
        def syncHttp = dispatchSync(new Request(['get'.bytes, 'k'.bytes] as byte[][], true, false), false, new BulkReply('val'.bytes))
        def syncFmt = dispatchSync(new Request(['set'.bytes] as byte[][], false, false), false, ErrorReply.FORMAT)
        def syncNull = dispatchSync(new Request(['get'.bytes, 'k'.bytes] as byte[][], false, false), false, null)

        and: 'suppressed reply mode returns ByteBuf empty and consumes closeAfterReply'
        def suppressedSocket = SocketInspectorTest.mockTcpSocket(netLoop, 46399)
        def suppressedUserData = SocketInspector.createUserDataIfNotSet(suppressedSocket)
        suppressedUserData.replyMode = VeloUserDataInSocket.ReplyMode.off
        suppressedUserData.setCloseAfterReply(true)

        def pendingSuppressed = new AsyncReply()
        def suppressedHandleLatch = new CountDownLatch(1)
        stubHandler.responder = { r, s ->
            suppressedHandleLatch.countDown()
            return pendingSuppressed
        }
        def suppressedDoneLatch = new CountDownLatch(1)
        def suppressedCallbackThread = new AtomicReference<Thread>()
        def suppressedBufRef = new AtomicReference<ByteBuf>()
        def suppressedErrRef = new AtomicReference<Exception>()
        netLoop.execute {
            server.getByteBufPromiseByOtherEventloop(
                    new Request(['get'.bytes, 'k'.bytes] as byte[][], false, false),
                    suppressedSocket, stubHandler, slotLoop
            ).whenComplete { ByteBuf buf, Exception ex ->
                suppressedCallbackThread.set(Thread.currentThread())
                suppressedBufRef.set(buf)
                suppressedErrRef.set(ex)
                suppressedDoneLatch.countDown()
            }
        }
        assert suppressedHandleLatch.await(5, TimeUnit.SECONDS)
        def completedBeforeSettle = suppressedDoneLatch.await(30, TimeUnit.MILLISECONDS)
        pendingSuppressed.complete(OKReply.INSTANCE)
        assert suppressedDoneLatch.await(5, TimeUnit.SECONDS)

        def closeBarrier = new CountDownLatch(1)
        netLoop.execute { closeBarrier.countDown() }
        assert closeBarrier.await(5, TimeUnit.SECONDS)

        then:
        syncResp2.error == null
        syncResp2.callbackThread === netThread
        syncResp2.wire == '+OK\r\n'

        syncResp3.error == null
        syncResp3.callbackThread === netThread
        syncResp3.wire == '_\r\n'

        syncHttp.error == null
        syncHttp.callbackThread === netThread
        syncHttp.wire.startsWith('HTTP/1.1 200 OK\r\n')
        syncHttp.wire.endsWith('\r\n\r\nval')

        syncFmt.error == null
        syncFmt.callbackThread === netThread
        syncFmt.wire == "-ERR wrong number of arguments for 'set' command\r\n"

        syncNull.error == null
        syncNull.callbackThread === netThread
        syncNull.buf == null

        !completedBeforeSettle
        suppressedErrRef.get() == null
        suppressedCallbackThread.get() === netThread
        suppressedBufRef.get() != null
        suppressedBufRef.get().readRemaining() == 0
        suppressedSocket.isClosed()
        !suppressedUserData.isCloseAfterReply()

        cleanup:
        stubHandler?.stop()
        MultiWorkerServer.STATIC_GLOBAL_V.socketInspector = oldSocketInspector
        netLoop.execute {
            netLoop.keepAlive(false)
            netLoop.breakEventloop()
        }
        slotLoop.execute {
            slotLoop.keepAlive(false)
            slotLoop.breakEventloop()
        }
        netThread.join(5_000)
        slotThread.join(5_000)
    }

    def 'test reuse net worker eventloop handles CommandResult for sync and async replies'() {
        given:
        def oldPassword = ConfForGlobal.PASSWORD
        def oldSocketInspector = MultiWorkerServer.STATIC_GLOBAL_V.socketInspector
        def netLoop = Eventloop.builder().withThreadName('test-reuse-net').build()
        netLoop.keepAlive(true)
        def netThread = new Thread({ netLoop.run() }, 'test-reuse-net')
        netThread.start()

        def socket = SocketInspectorTest.mockTcpSocket(netLoop)
        def inspector = new SocketInspector()
        inspector.initByNetWorkerEventloopArray([netLoop] as Eventloop[], [netLoop] as Eventloop[])
        MultiWorkerServer.STATIC_GLOBAL_V.socketInspector = inspector
        AclUsers.instance.initForTest()
        ConfForGlobal.PASSWORD = null

        def stubHandler = new StubResultRequestHandler()
        def server = new MultiWorkerServer()
        server.socketInspector = inspector
        server.isReuseNetWorkerEventloop = true
        server.requestHandlerArray = [stubHandler] as RequestHandler[]

        when: 'sync FORMAT reply, null reply, async reply, null async reply, and null-message error on reuse net worker eventloop'
        stubHandler.responder = { r, s -> ErrorReply.FORMAT }
        def syncDoneLatch = new CountDownLatch(1)
        def syncWire = new AtomicReference<String>()
        def syncErr = new AtomicReference<Exception>()
        netLoop.execute {
            server.handleRequest(new Request(['get'.bytes] as byte[][], false, false), socket)
                    .whenComplete { ByteBuf buf, Exception ex ->
                        if (ex != null) {
                            syncErr.set(ex)
                        } else if (buf != null) {
                            syncWire.set(new String(buf.asArray(), StandardCharsets.UTF_8))
                        }
                        syncDoneLatch.countDown()
                    }
        }
        assert syncDoneLatch.await(5, TimeUnit.SECONDS)

        stubHandler.responder = { r, s -> null }
        def nullSyncDoneLatch = new CountDownLatch(1)
        def nullSyncBuf = new AtomicReference<ByteBuf>()
        def nullSyncErr = new AtomicReference<Exception>()
        netLoop.execute {
            server.handleRequest(new Request(['get'.bytes, 'k'.bytes] as byte[][], false, false), socket)
                    .whenComplete { ByteBuf buf, Exception ex ->
                        nullSyncBuf.set(buf)
                        nullSyncErr.set(ex)
                        nullSyncDoneLatch.countDown()
                    }
        }
        assert nullSyncDoneLatch.await(5, TimeUnit.SECONDS)

        def asyncReply = new AsyncReply()
        def asyncHandleLatch = new CountDownLatch(1)
        stubHandler.responder = { r, s ->
            asyncHandleLatch.countDown()
            return asyncReply
        }
        def asyncDoneLatch = new CountDownLatch(1)
        def asyncWire = new AtomicReference<String>()
        def asyncErr = new AtomicReference<Exception>()
        def asyncCallbackThread = new AtomicReference<Thread>()
        netLoop.execute {
            server.handleRequest(new Request(['get'.bytes, 'k'.bytes] as byte[][], false, false), socket)
                    .whenComplete { ByteBuf buf, Exception ex ->
                        asyncCallbackThread.set(Thread.currentThread())
                        if (ex != null) {
                            asyncErr.set(ex)
                        } else if (buf != null) {
                            asyncWire.set(new String(buf.asArray(), StandardCharsets.UTF_8))
                        }
                        asyncDoneLatch.countDown()
                    }
        }
        assert asyncHandleLatch.await(5, TimeUnit.SECONDS)
        def bg = new Thread({
            asyncReply.complete(new BulkReply('reuse-ok'.bytes))
        }, 'test-reuse-settler')
        bg.start()
        bg.join(5_000)
        assert asyncDoneLatch.await(5, TimeUnit.SECONDS)

        and: 'transferAsyncReply handles null reply and null-message HTTP exception cleanly'
        def nullAsync = new AsyncReply()
        nullAsync.complete(null)
        def nullAsyncDone = new CountDownLatch(1)
        def nullAsyncBuf = new AtomicReference<ByteBuf>()
        def nullAsyncErr = new AtomicReference<Exception>()
        netLoop.execute {
            server.transferAsyncReply(new Request(['get'.bytes, 'k'.bytes] as byte[][], false, false), nullAsync, false)
                    .whenComplete { ByteBuf buf, Exception ex ->
                        nullAsyncBuf.set(buf)
                        nullAsyncErr.set(ex)
                        nullAsyncDone.countDown()
                    }
        }
        assert nullAsyncDone.await(5, TimeUnit.SECONDS)

        def nullMsgAsync = new AsyncReply()
        nullMsgAsync.completeExceptionally(new NullPointerException())
        def nullMsgAsyncDone = new CountDownLatch(1)
        def nullMsgAsyncWire = new AtomicReference<String>()
        def nullMsgAsyncErr = new AtomicReference<Exception>()
        netLoop.execute {
            server.transferAsyncReply(new Request(['get'.bytes, 'k'.bytes] as byte[][], true, false), nullMsgAsync, false)
                    .whenComplete { ByteBuf buf, Exception ex ->
                        if (ex != null) {
                            nullMsgAsyncErr.set(ex)
                        } else if (buf != null) {
                            nullMsgAsyncWire.set(new String(buf.asArray(), StandardCharsets.UTF_8))
                        }
                        nullMsgAsyncDone.countDown()
                    }
        }
        assert nullMsgAsyncDone.await(5, TimeUnit.SECONDS)

        then:
        syncErr.get() == null
        syncWire.get() == "-ERR wrong number of arguments for 'get' command\r\n"
        nullSyncErr.get() == null
        nullSyncBuf.get() == null
        asyncErr.get() == null
        asyncCallbackThread.get() === netThread
        asyncWire.get() == '$8\r\nreuse-ok\r\n'
        nullAsyncErr.get() == null
        nullAsyncBuf.get() == null
        nullMsgAsyncErr.get() == null
        nullMsgAsyncWire.get().startsWith('HTTP/1.1 500 Internal Server Error\r\n')
        nullMsgAsyncWire.get().endsWith('\r\n\r\nNullPointerException')

        cleanup:
        stubHandler?.stop()
        ConfForGlobal.PASSWORD = oldPassword
        MultiWorkerServer.STATIC_GLOBAL_V.socketInspector = oldSocketInspector
        netLoop.execute {
            netLoop.keepAlive(false)
            netLoop.breakEventloop()
        }
        netThread.join(5_000)
    }

    def 'test single-worker CLIENT REPLY OFF still executes commands and recovers on CLIENT REPLY ON'() {
        given:
        def oldPassword = ConfForGlobal.PASSWORD
        def oldSocketInspector = MultiWorkerServer.STATIC_GLOBAL_V.socketInspector
        def eventloopCurrent = Eventloop.builder().withCurrentThread().build()
        def m = new MultiWorkerServer()
        m.isReuseNetWorkerEventloop = true
        m.slotWorkerEventloopArray = [eventloopCurrent] as Eventloop[]
        def requestHandler = new RequestHandler((byte) 0, (byte) 1, (short) 1, new SnowFlake(1, 1), Config.create())
        m.requestHandlerArray = [requestHandler] as RequestHandler[]
        def socketInspector = new SocketInspector()
        m.socketInspector = socketInspector
        MultiWorkerServer.STATIC_GLOBAL_V.socketInspector = socketInspector

        def socket = SocketInspectorTest.mockTcpSocket(eventloopCurrent, 46401)
        def userData = SocketInspector.createUserDataIfNotSet(socket)
        ConfForGlobal.PASSWORD = null
        userData.setReplyMode(VeloUserDataInSocket.ReplyMode.off)

        when: 'CLIENT SETNAME runs while reply mode is OFF in single-worker mode'
        def setNameReq = new Request(['client'.bytes, 'setname'.bytes, 'myconn'.bytes] as byte[][], false, false)
        setNameReq.slotNumber = (short) 1
        requestHandler.parseSlots(setNameReq)
        def setNameBuf = m.handleRequest(setNameReq, socket).getResult()

        then: 'command actually executed while reply was suppressed'
        setNameBuf.readRemaining() == 0
        userData.getClientName() == 'myconn'

        when: 'CLIENT REPLY ON runs while reply mode is OFF in single-worker mode'
        def replyOnReq = new Request(['client'.bytes, 'reply'.bytes, 'on'.bytes] as byte[][], false, false)
        replyOnReq.slotNumber = (short) 1
        requestHandler.parseSlots(replyOnReq)
        def replyOnBuf = m.handleRequest(replyOnReq, socket).getResult()

        then: 'reply mode is restored to ON and +OK is returned'
        userData.getReplyMode() == VeloUserDataInSocket.ReplyMode.on
        new String(replyOnBuf.array(), replyOnBuf.head(), replyOnBuf.readRemaining(), StandardCharsets.UTF_8) == "+OK\r\n"

        and: 'StaticGlobalV cross-thread fields are volatile'
        java.lang.reflect.Modifier.isVolatile(MultiWorkerServer.StaticGlobalV.getDeclaredField('socketInspector').modifiers)
        java.lang.reflect.Modifier.isVolatile(MultiWorkerServer.StaticGlobalV.getDeclaredField('infoServerList').modifiers)

        cleanup:
        requestHandler.stop()
        ConfForGlobal.PASSWORD = oldPassword
        MultiWorkerServer.STATIC_GLOBAL_V.socketInspector = oldSocketInspector
    }

    /**
     * A net worker loop plus a slot worker loop, a client socket on the net worker, and a stub slot
     * handler — the two reply paths of a multi-worker dispatch, without starting a server.
     */
    private static class AttributionRig {
        Eventloop netLoop = Eventloop.builder().withThreadName('test-attribution-net').build()
        Eventloop slotLoop = Eventloop.builder().withThreadName('test-attribution-slot').build()
        Thread netThread
        Thread slotThread
        ITcpSocket socket
        SocketInspector inspector = new SocketInspector()
        MultiWorkerServer server = new MultiWorkerServer()
        StubResultRequestHandler stubHandler = new StubResultRequestHandler()
        def oldSocketInspector = MultiWorkerServer.STATIC_GLOBAL_V.socketInspector
        def oldPassword = ConfForGlobal.PASSWORD

        AttributionRig() {
            netLoop.keepAlive(true)
            slotLoop.keepAlive(true)
            netThread = new Thread({ netLoop.run() }, 'test-attribution-net')
            slotThread = new Thread({ slotLoop.run() }, 'test-attribution-slot')
            netThread.start()
            slotThread.start()
            socket = SocketInspectorTest.mockTcpSocket(netLoop)
            inspector.initByNetWorkerEventloopArray([slotLoop] as Eventloop[], [netLoop] as Eventloop[])
            MultiWorkerServer.STATIC_GLOBAL_V.socketInspector = inspector
            ConfForGlobal.PASSWORD = null
            server.socketInspector = inspector
        }

        VeloUserDataInSocket userData() {
            SocketInspector.createUserDataIfNotSet(socket)
        }

        void runOnNet(Closure c) {
            def done = new CountDownLatch(1)
            netLoop.execute {
                try {
                    c.call()
                } finally {
                    done.countDown()
                }
            }
            assert done.await(5, TimeUnit.SECONDS)
        }

        void stop() {
            ConfForGlobal.PASSWORD = oldPassword
            MultiWorkerServer.STATIC_GLOBAL_V.socketInspector = oldSocketInspector
            netLoop.breakEventloop()
            slotLoop.breakEventloop()
            netThread.join(3000)
            slotThread.join(3000)
        }
    }

    /**
     * Dispatches one request through the multi-worker path. The stub slot worker records
     * {@code attributions} on the request and then settles the reply with {@code reply} — the order a
     * real slot worker guarantees (the attribution precedes the reply's completion).
     *
     * @return the thread the net worker's reply callback ran on
     */
    private static Thread dispatchCrossWorker(AttributionRig rig, List<List> attributions, Closure<AsyncReply> settle) {
        dispatchCrossWorker(rig, new Request(['set'.bytes, 'k'.bytes, 'v'.bytes] as byte[][], false, false), attributions, settle)
    }

    /** The same dispatch for an arbitrary request. */
    private static Thread dispatchCrossWorker(AttributionRig rig, Request req, List<List> attributions,
                                              Closure<AsyncReply> settle) {
        def asyncReply = new AsyncReply()
        def handled = new CountDownLatch(1)
        rig.stubHandler.responder = { r, s ->
            attributions.each { r.recordWrite((short) it[0], (long) it[1]) }
            handled.countDown()
            return asyncReply
        }
        def done = new CountDownLatch(1)
        def callbackThread = new AtomicReference<Thread>()
        rig.netLoop.execute {
            rig.server.getByteBufPromiseByOtherEventloop(req, rig.socket, rig.stubHandler, rig.slotLoop)
                    .whenComplete { ByteBuf buf, Exception ex ->
                        callbackThread.set(Thread.currentThread())
                        done.countDown()
                    }
        }
        assert handled.await(5, TimeUnit.SECONDS)
        settle.call(asyncReply)
        assert done.await(5, TimeUnit.SECONDS)
        callbackThread.get()
    }

    def 'test a pipelined cross slot write is recorded by the net worker in completion order with max per slot'() {
        given:
        def rig = new AttributionRig()
        short slot0 = 0
        short slot1 = 1

        when: 'a cross-slot write lands on two slots, then two earlier-pipelined writes on slot 0 complete after it'
        def t1 = dispatchCrossWorker(rig, [[slot0, 30L], [slot1, 20L]]) { AsyncReply ar -> ar.complete(OKReply.INSTANCE) }
        def afterCrossSlot = rig.userData().getLastLsnBySlot()
        def t2 = dispatchCrossWorker(rig, [[slot0, 25L]]) { AsyncReply ar -> ar.complete(OKReply.INSTANCE) }
        def afterLowerLsn = rig.userData().getLastLsnBySlot()
        def t3 = dispatchCrossWorker(rig, [[slot0, 40L]]) { AsyncReply ar -> ar.complete(OKReply.INSTANCE) }
        def afterHigherLsn = rig.userData().getLastLsnBySlot()

        then: 'both slots are recorded, a later but lower LSN never wins, a higher one does'
        afterCrossSlot == [(slot0): 30L, (slot1): 20L]
        afterLowerLsn == [(slot0): 30L, (slot1): 20L]
        afterHigherLsn == [(slot0): 40L, (slot1): 20L]
        and: 'the reply callback that applied them ran on the net worker, not on the slot worker'
        t1 === rig.netThread
        t2 === rig.netThread
        t3 === rig.netThread

        when: 'a request without any write completes'
        dispatchCrossWorker(rig, []) { AsyncReply ar -> ar.complete(NilReply.INSTANCE) }

        then: 'the table is untouched by reads'
        rig.userData().getLastLsnBySlot() == [(slot0): 40L, (slot1): 20L]

        cleanup:
        rig?.stop()
    }

    def 'test the single worker path records the attribution too'() {
        given: 'the net worker loop reused as the slot worker loop'
        def rig = new AttributionRig()
        rig.server.isReuseNetWorkerEventloop = true
        rig.server.requestHandlerArray = [rig.stubHandler] as RequestHandler[]
        short slot0 = 0

        when: 'a synchronous write reply is produced on the reused loop'
        rig.stubHandler.responder = { r, s ->
            r.recordWrite(slot0, 7L)
            OKReply.INSTANCE
        }
        def syncDone = new CountDownLatch(1)
        rig.runOnNet {
            rig.server.handleRequest(new Request(['set'.bytes, 'k'.bytes, 'v'.bytes] as byte[][], false, false), rig.socket)
                    .whenComplete { ByteBuf buf, Exception ex -> syncDone.countDown() }
        }
        assert syncDone.await(5, TimeUnit.SECONDS)

        then:
        rig.userData().getLastLsnBySlot() == [(slot0): 7L]

        when: 'an asynchronous write reply is produced on the reused loop'
        def asyncReply = new AsyncReply()
        rig.stubHandler.responder = { r, s ->
            r.recordWrite(slot0, 9L)
            asyncReply
        }
        def asyncDone = new CountDownLatch(1)
        rig.runOnNet {
            rig.server.handleRequest(new Request(['set'.bytes, 'k'.bytes, 'v'.bytes] as byte[][], false, false), rig.socket)
                    .whenComplete { ByteBuf buf, Exception ex -> asyncDone.countDown() }
        }
        asyncReply.complete(OKReply.INSTANCE)
        assert asyncDone.await(5, TimeUnit.SECONDS)

        then: 'both the synchronous and the asynchronous reply applied their attribution'
        rig.userData().getLastLsnBySlot() == [(slot0): 9L]

        cleanup:
        rig?.stop()
    }

    def 'test an error reply records no attribution'() {
        given:
        def rig = new AttributionRig()
        short slot0 = 0

        when: 'the slot worker recorded a write, but the reply completes with an exception'
        dispatchCrossWorker(rig, [[slot0, 10L]]) { AsyncReply ar -> ar.completeExceptionally(new RuntimeException('boom')) }

        then: 'nothing reaches the table'
        rig.userData().getLastLsnBySlot().isEmpty()

        when: 'the slot worker recorded a write, but the reply is a Redis error returned as a normal Reply'
        dispatchCrossWorker(rig, [[slot0, 11L]]) { AsyncReply ar -> ar.complete(ErrorReply.WRONG_TYPE) }
        dispatchCrossWorker(rig, [[slot0, 12L]]) { AsyncReply ar -> ar.complete(ErrorReply.READONLY) }

        then: 'an ErrorReply is not a successful write either'
        rig.userData().getLastLsnBySlot().isEmpty()

        when: 'a zero LSN is attributed (nothing was written to a binlog)'
        dispatchCrossWorker(rig, [[slot0, 0L]]) { AsyncReply ar -> ar.complete(OKReply.INSTANCE) }

        then:
        rig.userData().getLastLsnBySlot().isEmpty()

        when: 'the single-worker path answers an asynchronous write with an ErrorReply, then with an exception'
        rig.server.isReuseNetWorkerEventloop = true
        rig.server.requestHandlerArray = [rig.stubHandler] as RequestHandler[]
        [ErrorReply.WRONG_TYPE, null].each { errorReply ->
            def asyncReply = new AsyncReply()
            rig.stubHandler.responder = { r, s ->
                r.recordWrite(slot0, 13L)
                asyncReply
            }
            def done = new CountDownLatch(1)
            rig.runOnNet {
                rig.server.handleRequest(new Request(['set'.bytes, 'k'.bytes, 'v'.bytes] as byte[][], false, false), rig.socket)
                        .whenComplete { ByteBuf buf, Exception ex -> done.countDown() }
            }
            if (errorReply != null) {
                asyncReply.complete(errorReply)
            } else {
                asyncReply.completeExceptionally(new RuntimeException('boom'))
            }
            assert done.await(5, TimeUnit.SECONDS)
        }

        then: 'the same guard holds on the reused-loop path'
        rig.userData().getLastLsnBySlot().isEmpty()

        cleanup:
        rig?.stop()
    }

    def 'test client reply off still records write attribution for subsequent wait'() {
        given:
        def rig = new AttributionRig()
        short slot0 = 0

        when: 'a write completes while the reply mode is OFF'
        rig.runOnNet { rig.userData().setReplyMode(VeloUserDataInSocket.ReplyMode.off) }
        dispatchCrossWorker(rig, [[slot0, 10L]]) { AsyncReply ar -> ar.complete(OKReply.INSTANCE) }

        then: 'the reply was suppressed but the write still counts for WAIT'
        rig.userData().getLastLsnBySlot() == [(slot0): 10L]
        rig.userData().getReplyMode() == VeloUserDataInSocket.ReplyMode.off

        when: 'a write completes while the reply mode is SKIP'
        rig.runOnNet { rig.userData().setReplyMode(VeloUserDataInSocket.ReplyMode.skip) }
        dispatchCrossWorker(rig, [[slot0, 15L]]) { AsyncReply ar -> ar.complete(OKReply.INSTANCE) }

        then:
        rig.userData().getLastLsnBySlot() == [(slot0): 15L]

        when: 'CLIENT REPLY ON runs — a suppressed-reply command itself, on the multi-worker path'
        rig.runOnNet { rig.userData().setReplyMode(VeloUserDataInSocket.ReplyMode.on) }
        def modeAfter = rig.userData().getReplyMode()

        then:
        modeAfter == VeloUserDataInSocket.ReplyMode.on
        rig.userData().getLastLsnBySlot() == [(slot0): 15L]

        cleanup:
        rig?.stop()
    }

    /** Dispatches {@code req} on the single-worker (reused event loop) path; the stub answers {@code resultFactory}. */
    private static void dispatchSingleWorker(AttributionRig rig, Request req, Closure<Object> resultFactory) {
        rig.stubHandler.responder = { r, s -> resultFactory.call(r) }
        def done = new CountDownLatch(1)
        rig.runOnNet {
            rig.server.handleRequest(req, rig.socket)
                    .whenComplete { ByteBuf buf, Exception ex -> done.countDown() }
        }
        assert done.await(5, TimeUnit.SECONDS)
    }

    private static Request waitRequest(String... args) {
        new Request((['wait'.bytes] + args.collect { it.getBytes(StandardCharsets.UTF_8) }) as byte[][], false, false)
    }

    def 'test the wait table is retained after wait replies'() {
        given:
        def rig = new AttributionRig()
        short slot0 = 0
        def seed = { rig.runOnNet { rig.userData().recordLastLsn(slot0, 10L) } }
        def table = { rig.userData().getLastLsnBySlot() }

        when: 'a wait with a bad arity answers ErrorReply.FORMAT on the multi-worker path'
        seed()
        rig.stubHandler.responder = { r, s -> ErrorReply.FORMAT }
        def fmtDone = new CountDownLatch(1)
        rig.runOnNet {
            rig.server.getByteBufPromiseByOtherEventloop(waitRequest('1'), rig.socket, rig.stubHandler, rig.slotLoop)
                    .whenComplete { ByteBuf buf, Exception ex -> fmtDone.countDown() }
        }
        assert fmtDone.await(5, TimeUnit.SECONDS)

        then: 'the table is untouched — the command never waited'
        table() == [(slot0): 10L]

        when: 'a wait answers asynchronously on the multi-worker path'
        dispatchCrossWorker(rig, waitRequest('1', '0'), []) { AsyncReply ar -> ar.complete(IntegerReply.REPLY_0) }

        then: 'the net worker retains the table across WAIT replies (Redis 7.2 c->woff semantics)'
        table() == [(slot0): 10L]

        when: 'a wait answers synchronously on the multi-worker path'
        rig.stubHandler.responder = { r, s -> IntegerReply.REPLY_0 }
        def syncDone = new CountDownLatch(1)
        rig.runOnNet {
            rig.server.getByteBufPromiseByOtherEventloop(waitRequest('1', '0'), rig.socket, rig.stubHandler, rig.slotLoop)
                    .whenComplete { ByteBuf buf, Exception ex -> syncDone.countDown() }
        }
        assert syncDone.await(5, TimeUnit.SECONDS)

        then:
        table() == [(slot0): 10L]

        when: 'a command other than wait answers'
        rig.stubHandler.responder = { r, s -> NilReply.INSTANCE }
        def otherDone = new CountDownLatch(1)
        rig.runOnNet {
            rig.server.getByteBufPromiseByOtherEventloop(new Request(['get'.bytes, 'k'.bytes] as byte[][], false, false),
                    rig.socket, rig.stubHandler, rig.slotLoop)
                    .whenComplete { ByteBuf buf, Exception ex -> otherDone.countDown() }
        }
        assert otherDone.await(5, TimeUnit.SECONDS)

        then:
        table() == [(slot0): 10L]

        when: 'a wait fails with an exception'
        dispatchCrossWorker(rig, waitRequest('1', '0'), []) { AsyncReply ar -> ar.completeExceptionally(new RuntimeException('boom')) }

        then:
        table() == [(slot0): 10L]

        when: 'the single-worker path answers a wait synchronously, then asynchronously'
        rig.server.isReuseNetWorkerEventloop = true
        rig.server.requestHandlerArray = [rig.stubHandler] as RequestHandler[]
        dispatchSingleWorker(rig, waitRequest('1', '0')) { r -> IntegerReply.REPLY_0 }
        then:
        table() == [(slot0): 10L]

        when: 'a wait answers asynchronously on the single-worker path'
        def asyncWait = new AsyncReply()
        rig.stubHandler.responder = { r, s -> asyncWait }
        def asyncDone = new CountDownLatch(1)
        rig.runOnNet {
            rig.server.handleRequest(waitRequest('1', '0'), rig.socket)
                    .whenComplete { ByteBuf buf, Exception ex -> asyncDone.countDown() }
        }
        asyncWait.complete(IntegerReply.REPLY_1)

        then: 'the reply was serialised on the net worker and the table is still retained'
        asyncDone.await(5, TimeUnit.SECONDS)
        table() == [(slot0): 10L]

        when: 'a wait answers with an ErrorReply on the single-worker path'
        dispatchSingleWorker(rig, waitRequest('1')) { r -> ErrorReply.FORMAT }
        then:
        table() == [(slot0): 10L]

        when: 'the reply mode is OFF: the wait reply is suppressed and the table is still retained'
        rig.runOnNet { rig.userData().setReplyMode(VeloUserDataInSocket.ReplyMode.off) }
        dispatchSingleWorker(rig, waitRequest('1', '0')) { r -> IntegerReply.REPLY_0 }
        def tableAfterSuppressedWait = table()
        rig.runOnNet { rig.userData().setReplyMode(VeloUserDataInSocket.ReplyMode.on) }

        then:
        tableAfterSuppressedWait == [(slot0): 10L]

        cleanup:
        rig?.stop()
    }

    def 'test the net worker drops the slots a wait found unsatisfiable with its reply on the single worker path'() {
        given: 'the net worker loop reused as the slot worker loop, the default deployment; writes on two slots'
        def rig = new AttributionRig()
        rig.server.isReuseNetWorkerEventloop = true
        rig.server.requestHandlerArray = [rig.stubHandler] as RequestHandler[]
        short slot0 = 0
        short slot1 = 1
        def replError = new ErrorReply('WAIT cannot be used with replica instances. Please also note that since Redis 4.0 if a replica is configured to be writable (which is not the default) writes to replicas are just local and are not propagated.')
        rig.runOnNet {
            rig.userData().recordLastLsn(slot0, 101L, 10L)
            rig.userData().recordLastLsn(slot1, 101L, 20L)
        }

        when: 'a WAIT answers 0 by rule for slot 1 and recorded that slot on the request'
        dispatchSingleWorker(rig, waitRequest('1', '0')) { Request r ->
            r.recordWaitUnsatisfiableSlot(slot1)
            IntegerReply.REPLY_0
        }

        then: 'the net worker dropped that entry with the reply, and only that one'
        rig.userData().getLastSlotLsnBySlot() == [(slot0): new VeloUserDataInSocket.SlotLsn(101L, 10L)]

        when: 'a WAIT answers with the replica error for slot 0 and recorded that slot'
        rig.runOnNet { rig.userData().recordLastLsn(slot1, 101L, 20L) }
        dispatchSingleWorker(rig, waitRequest('1', '0')) { Request r ->
            r.recordWaitUnsatisfiableSlot(slot0)
            replError
        }

        then: 'the error reply is that rule too: the entry is dropped, the other one is kept'
        rig.userData().getLastSlotLsnBySlot() == [(slot1): new VeloUserDataInSocket.SlotLsn(101L, 20L)]

        when: 'the reply mode is OFF: the reply is suppressed, the WAIT still ran'
        rig.runOnNet { rig.userData().setReplyMode(VeloUserDataInSocket.ReplyMode.off) }
        dispatchSingleWorker(rig, waitRequest('1', '0')) { Request r ->
            r.recordWaitUnsatisfiableSlot(slot1)
            IntegerReply.REPLY_0
        }
        def tableAfterSuppressed = rig.userData().getLastSlotLsnBySlot()
        rig.runOnNet { rig.userData().setReplyMode(VeloUserDataInSocket.ReplyMode.on) }

        then:
        tableAfterSuppressed == [:]

        when: 'a WAIT that found no such slot answers'
        rig.runOnNet { rig.userData().recordLastLsn(slot0, 101L, 30L) }
        dispatchSingleWorker(rig, waitRequest('1', '0')) { Request r -> IntegerReply.REPLY_0 }

        then: 'nothing is dropped: the table is retained across WAIT replies'
        rig.userData().getLastSlotLsnBySlot() == [(slot0): new VeloUserDataInSocket.SlotLsn(101L, 30L)]

        cleanup:
        rig?.stop()
    }

    def 'test check cluster slot never blocks on the topology writer'() {
        given:
        ConfForGlobal.clusterEnabled = true
        def m = new MultiWorkerServer()
        m.isMockHandle = true
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance

        and:
        ConfForGlobal.netListenAddress = 'localhost:7379'
        def multiShard = localPersist.getMultiShard()
        multiShard.mySelfShard().multiSlotRange.addSingle(0, 8191)
        def shard1 = new Shard()
        shard1.nodes << new Node(master: true, host: 'localhost', port: 7380)
        shard1.multiSlotRange = new MultiSlotRange(list: [])
        shard1.multiSlotRange.addSingle(8192, 16383)
        multiShard.shards << shard1
        multiShard.syncSnapshotForTest()

        and:
        def snowFlake = new SnowFlake(1, 1)
        def requestHandler = new RequestHandler(workerId0, netWorkers, slotNumber, snowFlake, Config.create())
        def getData = new byte[2][]
        getData[0] = 'get'.bytes
        getData[1] = 'key'.bytes
        def getRequest = new Request(getData, false, false)
        getRequest.slotNumber = slotNumber
        requestHandler.parseSlots(getRequest)

        when: 'the MultiShard monitor is held by a slow legacy reader'
        def holder = Thread.start {
            synchronized (multiShard) {
                sleep(400)
            }
        }
        sleep(100)

        and: 'check cluster slot runs from another thread'
        long begin = System.currentTimeMillis()
        def error = m.checkClusterSlot(getRequest.slotWithKeyHashList)
        long elapsed = System.currentTimeMillis() - begin

        then: 'it answered from the snapshot without waiting for the monitor'
        holder.join(5000)
        elapsed < 300L
        error instanceof ErrorReply
        (error as ErrorReply).message == "MOVED ${getRequest.slotWithKeyHashList.first().toClientSlot()} localhost:7380"

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
        ConfForGlobal.clusterEnabled = false
    }

    def 'test check cluster slot answers from a one step stale snapshot'() {
        given:
        ConfForGlobal.clusterEnabled = true
        def m = new MultiWorkerServer()
        m.isMockHandle = true
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance

        and:
        ConfForGlobal.netListenAddress = 'localhost:7379'
        def multiShard = localPersist.getMultiShard()
        multiShard.mySelfShard().multiSlotRange.addSingle(0, 8191)
        def shard1 = new Shard()
        shard1.nodes << new Node(master: true, host: 'localhost', port: 7380)
        shard1.multiSlotRange = new MultiSlotRange(list: [])
        shard1.multiSlotRange.addSingle(8192, 16383)
        multiShard.shards << shard1
        multiShard.syncSnapshotForTest()

        and:
        def snowFlake = new SnowFlake(1, 1)
        def requestHandler = new RequestHandler(workerId0, netWorkers, slotNumber, snowFlake, Config.create())
        def getData = new byte[2][]
        getData[0] = 'get'.bytes
        getData[1] = 'key'.bytes
        def getRequest = new Request(getData, false, false)
        getRequest.slotNumber = slotNumber
        requestHandler.parseSlots(getRequest)

        when: 'a mutator flips between two topologies, both covering every slot'
        def stop = new AtomicBoolean(false)
        def refreshFailed = new AtomicReference<Throwable>()
        def mutator = Thread.start {
            int version = 10
            try {
                while (!stop.get()) {
                    boolean even = version % 2 == 0
                    def mySelfNode = new Node(master: true, mySelf: true, host: 'localhost', port: 7379)
                    def peerNode = new Node(master: true, host: 'localhost', port: 7380)
                    def s0 = new Shard(nodes: [even ? mySelfNode : peerNode])
                    s0.multiSlotRange.addSingle(0, 8191)
                    def s1 = new Shard(nodes: [even ? peerNode : mySelfNode])
                    s1.multiSlotRange.addSingle(8192, 16383)
                    multiShard.refreshAllShards([s0, s1] as ArrayList<Shard>, version)
                    version++
                }
            } catch (Throwable t) {
                refreshFailed.set(t)
            }
        }

        and: 'a reader keeps checking a key in the 8192+ range for one second'
        def badReplies = []
        long deadline = System.currentTimeMillis() + 1000
        while (System.currentTimeMillis() < deadline) {
            def error = m.checkClusterSlot(getRequest.slotWithKeyHashList)
            boolean movedAway = error != null && error.message == "MOVED ${getRequest.slotWithKeyHashList.first().toClientSlot()} localhost:7380"
            if (error != null && !movedAway) {
                badReplies << error.message
            }
        }
        stop.set(true)
        mutator.join(5000)

        then: 'every answer was the pre-flip or post-flip one, never a half-applied topology'
        refreshFailed.get() == null
        badReplies.isEmpty()

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
        ConfForGlobal.clusterEnabled = false
    }

    def 'test check cluster slot answers not set for the degenerate topologies'() {
        given:
        ConfForGlobal.clusterEnabled = true
        def m = new MultiWorkerServer()
        m.isMockHandle = true
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance

        and:
        ConfForGlobal.netListenAddress = 'localhost:7379'
        def multiShard = localPersist.getMultiShard()

        and:
        def snowFlake = new SnowFlake(1, 1)
        def requestHandler = new RequestHandler(workerId0, netWorkers, slotNumber, snowFlake, Config.create())
        def getData = new byte[2][]
        getData[0] = 'get'.bytes
        getData[1] = 'key'.bytes
        def getRequest = new Request(getData, false, false)
        getRequest.slotNumber = slotNumber
        requestHandler.parseSlots(getRequest)

        when: 'the published topology has no my-self shard at all'
        def peerOnly = new Shard()
        peerOnly.nodes << new Node(master: true, host: 'localhost', port: 7380)
        peerOnly.multiSlotRange.addSingle(0, 16383)
        multiShard.shards.clear()
        multiShard.shards << peerOnly
        multiShard.syncSnapshotForTest()
        def error1 = m.checkClusterSlot(getRequest.slotWithKeyHashList)

        then:
        error1 == ErrorReply.CLUSTER_SLOT_NOT_SET

        when: 'no shard covers the key slot'
        def myselfOnly = new Shard()
        myselfOnly.nodes << new Node(master: true, mySelf: true, host: 'localhost', port: 7379)
        myselfOnly.multiSlotRange.addSingle(0, 100)
        multiShard.shards.clear()
        multiShard.shards << myselfOnly
        multiShard.syncSnapshotForTest()
        def error2 = m.checkClusterSlot(getRequest.slotWithKeyHashList)

        then:
        error2 == ErrorReply.CLUSTER_SLOT_NOT_SET

        when: 'there is no topology service yet'
        localPersist.resetForTest()
        def error3 = m.checkClusterSlot(getRequest.slotWithKeyHashList)

        then:
        error3 == ErrorReply.CLUSTER_SLOT_NOT_SET

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
        ConfForGlobal.clusterEnabled = false
    }
}
