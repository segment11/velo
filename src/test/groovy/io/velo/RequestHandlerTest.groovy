package io.velo

import io.activej.config.Config
import io.activej.eventloop.Eventloop
import io.velo.acl.AclUsers
import io.velo.acl.U
import io.velo.command.AGroup
import io.velo.command.XGroup
import io.velo.decode.Request
import io.velo.persist.Consts
import io.velo.persist.LocalPersist
import io.velo.persist.LocalPersistTest
import io.velo.repl.Repl
import io.velo.repl.ReplRequest
import io.velo.repl.v2.ReplMessageType
import io.velo.repl.v2.ReplPayloads
import io.velo.repl.v2.RoleController
import io.velo.reply.BulkReply
import io.velo.reply.ErrorReply
import io.velo.reply.MultiBulkReply
import io.velo.reply.NilReply
import io.velo.reply.OKReply
import spock.lang.Specification

import java.nio.ByteBuffer
import java.time.Duration

class RequestHandlerTest extends Specification {
    final short slot = 0
    final byte workerId = 0
    final byte netWorkers = 1
    final short slotNumber = 1

    def 'test stop unregisters metrics collectors'() {
        given:
        RequestHandler.requestHandlerGauge.clearRawGetterList()
        CompressStats.compressStatsGauge.clearRawGetterList()
        def requestHandler = new RequestHandler(workerId, netWorkers, slotNumber, new SnowFlake(1, 1), Config.create())

        expect:
        RequestHandler.requestHandlerGauge.rawGetterList.size() == 1
        CompressStats.compressStatsGauge.rawGetterList.size() == 1

        when:
        requestHandler.stop()

        then:
        RequestHandler.requestHandlerGauge.rawGetterList.size() == 0
        CompressStats.compressStatsGauge.rawGetterList.size() == 0

        cleanup:
        RequestHandler.requestHandlerGauge.clearRawGetterList()
        CompressStats.compressStatsGauge.clearRawGetterList()
    }

    def 'test error reply count metric'() {
        given:
        RequestHandler.requestHandlerGauge.clearRawGetterList()
        def eventloopCurrent = Eventloop.builder()
                .withCurrentThread()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        def socket = SocketInspectorTest.mockTcpSocket(eventloopCurrent)
        Eventloop[] eventloopArray = [eventloopCurrent]
        def inspector = new SocketInspector()
        inspector.initByNetWorkerEventloopArray(eventloopArray, eventloopArray)
        MultiWorkerServer.STATIC_GLOBAL_V.socketInspector = inspector
        def requestHandler = new RequestHandler(workerId, netWorkers, slotNumber, new SnowFlake(1, 1), Config.create())

        // an unknown command flows through the command dispatch and returns an error reply
        def errorData = new byte[1][]
        errorData[0] = 'jzzz'.bytes
        def errorRequest = new Request(errorData, false, false)

        expect:
        requestHandler.errorReplyCountTotal == 0

        when:
        def reply = requestHandler.handle(errorRequest, socket)
        then:
        reply instanceof ErrorReply
        requestHandler.errorReplyCountTotal == 1

        when:
        // a non-error reply does not increment the counter
        def echoData = new byte[2][]
        echoData[0] = 'echo'.bytes
        echoData[1] = 'hello'.bytes
        def echoReply = requestHandler.handle(new Request(echoData, false, false), socket)
        then:
        !(echoReply instanceof ErrorReply)
        requestHandler.errorReplyCountTotal == 1

        when:
        // a command that throws inside dispatch (slots not parsed -> NPE) is caught and counted
        def saddData = new byte[3][]
        saddData[0] = 'sadd'.bytes
        saddData[1] = 'key'.bytes
        saddData[2] = 'member'.bytes
        def saddRequest = new Request(saddData, false, false)
        def errorCountBeforeThrow = requestHandler.errorReplyCountTotal
        def thrownReply = requestHandler.handle(saddRequest, socket)
        then:
        thrownReply instanceof ErrorReply
        requestHandler.errorReplyCountTotal == errorCountBeforeThrow + 1

        when:
        def gaugeMap = RequestHandler.requestHandlerGauge.rawGetterList.last().get()
        then:
        gaugeMap.containsKey('request_error_reply_count_total')
        gaugeMap['request_error_reply_count_total'].value() == 2.0d

        cleanup:
        requestHandler.stop()
        RequestHandler.requestHandlerGauge.clearRawGetterList()
    }

    def 'test malformed http basic auth returns auth failed'() {
        given:
        def oldPassword = ConfForGlobal.PASSWORD
        def eventloopCurrent = Eventloop.builder()
                .withCurrentThread()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        def socket = SocketInspectorTest.mockTcpSocket(eventloopCurrent)
        Eventloop[] eventloopArray = [eventloopCurrent]
        def inspector = new SocketInspector()
        inspector.initByNetWorkerEventloopArray(eventloopArray, eventloopArray)
        MultiWorkerServer.STATIC_GLOBAL_V.socketInspector = inspector
        def requestHandler = new RequestHandler(workerId, netWorkers, slotNumber, new SnowFlake(1, 1), Config.create())
        ConfForGlobal.PASSWORD = 'password'

        def getData = new byte[2][]
        getData[0] = 'get'.bytes
        getData[1] = 'key'.bytes
        def httpRequest = new Request(getData, true, false)

        when:
        httpRequest.httpHeaders = ['Authorization': 'Basic']
        def reply = requestHandler.handle(httpRequest, socket)
        then:
        reply == ErrorReply.AUTH_FAILED

        when:
        SocketInspector.clearUserData(socket)
        httpRequest.httpHeaders = ['Authorization': 'Basic !!!']
        reply = requestHandler.handle(httpRequest, socket)
        then:
        reply == ErrorReply.AUTH_FAILED

        when:
        SocketInspector.clearUserData(socket)
        def withoutColon = new String(Base64.encoder.encode('nocolon'.bytes))
        httpRequest.httpHeaders = ['Authorization': 'Basic ' + withoutColon]
        reply = requestHandler.handle(httpRequest, socket)
        then:
        reply == ErrorReply.AUTH_FAILED

        cleanup:
        ConfForGlobal.PASSWORD = oldPassword
    }

    def 'test failed single token http basic auth is recorded in acl log'() {
        given:
        def oldPassword = ConfForGlobal.PASSWORD
        def eventloopCurrent = Eventloop.builder()
                .withCurrentThread()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        def socket = SocketInspectorTest.mockTcpSocket(eventloopCurrent)
        Eventloop[] eventloopArray = [eventloopCurrent]
        def inspector = new SocketInspector()
        inspector.initByNetWorkerEventloopArray(eventloopArray, eventloopArray)
        MultiWorkerServer.STATIC_GLOBAL_V.socketInspector = inspector
        def requestHandler = new RequestHandler(workerId, netWorkers, slotNumber, new SnowFlake(1, 1), Config.create())
        AclUsers.instance.initForTest()
        ConfForGlobal.PASSWORD = 'password'

        AclUsers.instance.upInsert('httpuser') { u ->
            u.on = true
            u.password = U.Password.plain('rightpass')
        }

        def metricsData = new byte[1][]
        metricsData[0] = '?metrics'.bytes
        def httpRequest = new Request(metricsData, true, false)
        httpRequest.httpHeaders = ['Authorization': 'Basic ' + new String(Base64.encoder.encode('nosuchuser:bad'.bytes))]

        when: 'unknown user'
        AclUsers.resetAclLogs()
        def reply = requestHandler.handle(httpRequest, socket)
        then:
        reply == ErrorReply.AUTH_FAILED
        AclUsers.getAclLogs(10).length == 1
        AclUsers.getAclLogs(10)[0].reason == 'auth'
        AclUsers.getAclLogs(10)[0].object == 'nosuchuser'

        when: 'wrong password for an existing user'
        SocketInspector.clearUserData(socket)
        httpRequest.httpHeaders = ['Authorization': 'Basic ' + new String(Base64.encoder.encode('httpuser:wrongpass'.bytes))]
        AclUsers.resetAclLogs()
        reply = requestHandler.handle(httpRequest, socket)
        then:
        reply == ErrorReply.AUTH_FAILED
        AclUsers.getAclLogs(10).length == 1
        AclUsers.getAclLogs(10)[0].reason == 'auth'
        AclUsers.getAclLogs(10)[0].object == 'httpuser'

        when: 'user is disabled'
        SocketInspector.clearUserData(socket)
        AclUsers.instance.upInsert('httpuser') { u ->
            u.on = false
        }
        httpRequest.httpHeaders = ['Authorization': 'Basic ' + new String(Base64.encoder.encode('httpuser:rightpass'.bytes))]
        AclUsers.resetAclLogs()
        reply = requestHandler.handle(httpRequest, socket)
        then:
        reply == ErrorReply.AUTH_FAILED
        AclUsers.getAclLogs(10).length == 1
        AclUsers.getAclLogs(10)[0].reason == 'auth'
        AclUsers.getAclLogs(10)[0].object == 'httpuser'

        cleanup:
        ConfForGlobal.PASSWORD = oldPassword
        AclUsers.resetAclLogs()
    }

    def 'test single token http basic auth success and malformed cases'() {
        given:
        def oldPassword = ConfForGlobal.PASSWORD
        def eventloopCurrent = Eventloop.builder()
                .withCurrentThread()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        def socket = SocketInspectorTest.mockTcpSocket(eventloopCurrent)
        Eventloop[] eventloopArray = [eventloopCurrent]
        def inspector = new SocketInspector()
        inspector.initByNetWorkerEventloopArray(eventloopArray, eventloopArray)
        MultiWorkerServer.STATIC_GLOBAL_V.socketInspector = inspector
        def requestHandler = new RequestHandler(workerId, netWorkers, slotNumber, new SnowFlake(1, 1), Config.create())
        AclUsers.instance.initForTest()
        ConfForGlobal.PASSWORD = 'password'

        AclUsers.instance.upInsert('httpuser') { u ->
            u.on = true
            u.password = U.Password.plain('rightpass')
        }

        def metricsData = new byte[1][]
        metricsData[0] = '?metrics'.bytes
        def httpRequest = new Request(metricsData, true, false)

        when: 'a valid credential authenticates the socket and logs nothing'
        httpRequest.httpHeaders = ['Authorization': 'Basic ' + new String(Base64.encoder.encode('httpuser:rightpass'.bytes))]
        AclUsers.resetAclLogs()
        def reply = requestHandler.handle(httpRequest, socket)
        then:
        SocketInspector.getAuthUser(socket) == 'httpuser'
        AclUsers.getAclLogs(10).length == 0

        when: 'a header without a colon is rejected'
        SocketInspector.clearUserData(socket)
        httpRequest.httpHeaders = ['Authorization': 'Basic ' + new String(Base64.encoder.encode('nocolon'.bytes))]
        AclUsers.resetAclLogs()
        reply = requestHandler.handle(httpRequest, socket)
        then:
        reply == ErrorReply.AUTH_FAILED
        SocketInspector.getAuthUser(socket) == null

        when: 'a non basic scheme is rejected'
        SocketInspector.clearUserData(socket)
        httpRequest.httpHeaders = ['Authorization': 'Bearer whatever']
        reply = requestHandler.handle(httpRequest, socket)
        then:
        reply == ErrorReply.AUTH_FAILED

        cleanup:
        ConfForGlobal.PASSWORD = oldPassword
        AclUsers.resetAclLogs()
    }

    def 'test auth keeps username case'() {
        given:
        def eventloopCurrent = Eventloop.builder()
                .withCurrentThread()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        def socket = SocketInspectorTest.mockTcpSocket(eventloopCurrent)
        Eventloop[] eventloopArray = [eventloopCurrent]
        def inspector = new SocketInspector()
        inspector.initByNetWorkerEventloopArray(eventloopArray, eventloopArray)
        MultiWorkerServer.STATIC_GLOBAL_V.socketInspector = inspector
        def requestHandler = new RequestHandler(workerId, netWorkers, slotNumber, new SnowFlake(1, 1), Config.create())
        AclUsers.instance.initForTest()
        AclUsers.resetAclLogs()

        def authData = new byte[3][]
        authData[0] = 'auth'.bytes
        authData[1] = 'CaseUser'.bytes
        authData[2] = 'password'.bytes
        def authRequest = new Request(authData, false, false)

        when:
        def reply = requestHandler.handle(authRequest, socket)
        then:
        reply == ErrorReply.AUTH_FAILED
        def logs = AclUsers.getAclLogs(10)
        logs.length == 1
        logs[0].reason == "auth"
        logs[0].object == "CaseUser"
        logs[0].username == "CaseUser"

        when:
        AclUsers.instance.upInsert('CaseUser') { u ->
            u.on = true
            u.password = U.Password.plain('password')
        }
        AclUsers.resetAclLogs()
        reply = requestHandler.handle(authRequest, socket)
        then:
        reply == OKReply.INSTANCE
        SocketInspector.getAuthUser(socket) == 'CaseUser'
        AclUsers.getAclLogs(10).length == 0

        cleanup:
        AclUsers.resetAclLogs()
    }

    def 'test handle'() {
        given:
        def eventloopCurrent = Eventloop.builder()
                .withCurrentThread()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        def socket = SocketInspectorTest.mockTcpSocket(eventloopCurrent)

        Eventloop[] eventloopArray = [eventloopCurrent]
        def inspector = new SocketInspector()
        inspector.initByNetWorkerEventloopArray(eventloopArray, eventloopArray)
        MultiWorkerServer.STATIC_GLOBAL_V.socketInspector = inspector

        def snowFlake = new SnowFlake(1, 1)
        def requestHandler = new RequestHandler(workerId, netWorkers, slotNumber, snowFlake, Config.create())
        println requestHandler
        requestHandler.requestHandlerGauge.collect()

        def config2 = Config.create().with('localTest', 'true')
        def requestHandler2 = new RequestHandler(workerId, netWorkers, slotNumber, snowFlake, config2)

        def localPersist = LocalPersist.instance
        LocalPersistTest.prepareLocalPersist()
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        expect:
        requestHandler.workerId == workerId
        requestHandler.slotWorkers == netWorkers
        requestHandler.slotNumber == slotNumber
        requestHandler.snowFlake == snowFlake
        requestHandler.getA_ZGroupCommand('a'.bytes[0]) instanceof AGroup

        when:
        def requestList = ('a'..'z').collect {
            def cmd = it + 'zzz'
            def data = new byte[1][]
            data[0] = cmd.bytes
            new Request(data, false, false)
        }
        def requestList2 = ('A'..'Z').collect {
            def cmd = it + 'zzz'
            def data = new byte[1][]
            data[0] = cmd.bytes
            new Request(data, false, false)
        }
        def otherData = new byte[1][]
        otherData[0] = '123'.bytes
        def otherRequest = new Request(otherData, false, false)
        requestHandler.parseSlots(otherRequest)
        then:
        requestList.every {
            requestHandler.parseSlots(it)
            it.slotWithKeyHashList.size() == 0
        }
        requestList2.every {
            requestHandler.parseSlots(it)
            it.slotWithKeyHashList.size() == 0
        }
        otherRequest.slotWithKeyHashList == null

        when:
        def skipParseSlotsRequestList = ['echo', 'ping', 'quit', 'hello', 'auth'].collect { cmd ->
            def data = new byte[1][]
            data[0] = cmd.bytes
            new Request(data, false, false)
        }
        then:
        skipParseSlotsRequestList.every {
            requestHandler.parseSlots(it)
            it.slotWithKeyHashList.size() == 0
        }

        when:
        def replParseData = new byte[1][]
        replParseData[0] = 'ignored'.bytes
        def replParseRequest = new Request(replParseData, false, true)
        replParseRequest.replRequest = new ReplRequest(0L, slot, ReplMessageType.HELLO, new byte[4], 4)
        requestHandler.parseSlots(replParseRequest)
        then:
        replParseRequest.slotWithKeyHashList.size() == 1
        replParseRequest.slotWithKeyHashList.first().slot() == slot

        // test handle
        when:
        requestHandler.stop()
        then:
        requestHandler.handle(requestList[0], socket) == ErrorReply.SERVER_STOPPED

        when:
        requestHandler.isStopped = false
        then:
        ['jzzz', 'nzzz', 'ozzz', 'qzzz', 'vzzz', 'yzzz', 'Jzzz', 'Nzzz', 'Ozzz', 'Qzzz', 'Vzzz', 'Yzzz'].every { cmd ->
            def data = new byte[1][]
            data[0] = cmd.bytes
            def commandReply = requestHandler.handle(new Request(data, false, false), socket)
            commandReply instanceof ErrorReply && (commandReply as ErrorReply).message == "unknown command '${cmd.toLowerCase()}'"
        }

        when:
        AclUsers.instance.initForTest()
        // default user nopass
        def authData = new byte[2][]
        authData[0] = 'auth'.bytes
        authData[1] = 'password'.bytes
        def authRequest = new Request(authData, false, false)
        def reply = requestHandler.handle(authRequest, socket)
        then:
        reply == OKReply.INSTANCE

        when:
        AclUsers.instance.upInsert('default') { u ->
            u.password = U.Password.plain('password1')
        }
        reply = requestHandler.handle(authRequest, socket)
        then:
        reply == ErrorReply.AUTH_FAILED

        when:
        AclUsers.instance.upInsert('default') { u ->
            u.password = U.Password.plain('password')
        }
        reply = requestHandler.handle(authRequest, socket)
        then:
        reply == OKReply.INSTANCE

        when:
        def authData3 = new byte[3][]
        authData3[0] = 'auth'.bytes
        authData3[1] = 'test-user'.bytes
        authData3[2] = 'password'.bytes
        def authRequest3 = new Request(authData3, false, false)
        reply = requestHandler.handle(authRequest3, socket)
        then:
        reply == ErrorReply.AUTH_FAILED

        when:
        AclUsers.instance.upInsert('test-user') { u ->
            u.on = false
            u.password = U.Password.plain('password')
        }
        reply = requestHandler.handle(authRequest3, socket)
        then:
        reply == ErrorReply.AUTH_FAILED

        when:
        AclUsers.instance.upInsert('test-user') { u ->
            u.on = true
        }
        reply = requestHandler.handle(authRequest3, socket)
        then:
        reply == OKReply.INSTANCE

        when:
        ConfForGlobal.PASSWORD = 'password'
        SocketInspector.clearUserData(socket)
        def getData1 = new byte[1][]
        getData1[0] = 'get'.bytes
        def getRequest = new Request(getData1, false, false)
        getRequest.u = new U('test-user')
        reply = requestHandler.handle(getRequest, socket)
        then:
        reply == ErrorReply.FORMAT

        when:
        // mock already authed
        SocketInspector.setAuthUser(socket, 'test-user')
        reply = requestHandler.handle(getRequest, socket)
        then:
        reply == ErrorReply.FORMAT

        when:
        ConfForGlobal.PASSWORD = null
        reply = requestHandler.handle(getRequest, socket)
        then:
        reply == ErrorReply.FORMAT

        when:
        AclUsers.instance.upInsert('default') { u ->
            u.password = U.Password.plain('password')
        }
        def socket2 = SocketInspectorTest.mockTcpSocket(eventloopCurrent, 46380)
        ConfForGlobal.PASSWORD = 'password'
        SocketInspector.clearUserData(socket2)
        def authRequestAsHttp = new Request(authData, true, false)
        def base64Encoded = new String(Base64.getEncoder().encode('default:123456'.bytes))
        authRequestAsHttp.httpHeaders = ['Authorization': 'Basic ' + base64Encoded]
        reply = requestHandler.handle(authRequestAsHttp, socket2)
        then:
        reply == ErrorReply.AUTH_FAILED

        when:
        AclUsers.instance.upInsert('default') { u ->
            u.password = U.Password.plain('123456')
        }
        reply = requestHandler.handle(authRequestAsHttp, socket2)
        then:
        // the auth command is not a command group command, it answers an unknown command error
        reply == ErrorReply.UNKNOWN_COMMAND('auth')

        when:
        SocketInspector.clearUserData(socket2)
        authRequestAsHttp.httpHeaders = ['authorization': 'Basic ' + base64Encoded]
        reply = requestHandler.handle(authRequestAsHttp, socket2)
        then:
        reply == ErrorReply.UNKNOWN_COMMAND('auth')

        when:
        AclUsers.instance.delete('test-user')
        SocketInspector.clearUserData(socket2)
        def base64Encoded2 = new String(Base64.getEncoder().encode('test-user:123456'.bytes))
        authRequestAsHttp.httpHeaders = ['Authorization': 'Basic ' + base64Encoded2]
        reply = requestHandler.handle(authRequestAsHttp, socket2)
        then:
        reply == ErrorReply.AUTH_FAILED

        when:
        AclUsers.instance.upInsert('test-user') { u ->
            u.on = false
            u.password = U.Password.plain('123456')
        }
        reply = requestHandler.handle(authRequestAsHttp, socket2)
        then:
        reply == ErrorReply.AUTH_FAILED

        when:
        // new client
        def socket3 = SocketInspectorTest.mockTcpSocket(eventloopCurrent, 46381)
        authRequestAsHttp.removeHttpHeader('Authorization')
        reply = requestHandler.handle(authRequestAsHttp, socket3)
        then:
        reply == ErrorReply.NO_AUTH

        when:
        ConfForGlobal.PASSWORD = null
        reply = requestHandler.handle(authRequestAsHttp, socket3)
        then:
        // the auth command is not a command group command, it answers an unknown command error
        reply == ErrorReply.UNKNOWN_COMMAND('auth')

        when:
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def key = 'key'
        def sKey = BaseCommand.slot(key, slotNumber)
        oneSlot.remove(key, sKey.bucketIndex(), sKey.keyHash())
        def getData2 = new byte[2][]
        getData2[0] = 'get'.bytes
        getData2[1] = key.bytes
        def getRequest2 = new Request(getData2, false, false)
        getRequest2.slotNumber = slotNumber
        requestHandler.parseSlots(getRequest2)
        reply = requestHandler.handle(getRequest2, socket)
        then:
        reply == NilReply.INSTANCE

        when:
        getData2[1] = new byte[CompressedValue.KEY_MAX_LENGTH + 1]
        reply = requestHandler.handle(getRequest2, socket)
        then:
        reply == ErrorReply.KEY_TOO_LONG

        when:
        oneSlot.readonly = false
        def cv = new CompressedValue()
        cv.compressedData = new byte[10]
        cv.keyHash = sKey.keyHash()
        oneSlot.put(key, sKey.bucketIndex(), cv)
        getData2[1] = key.bytes
        reply = requestHandler.handle(getRequest2, socket)
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString().length() == 10

        when:
        oneSlot.setCanRead(false)
        reply = requestHandler.handle(getRequest2, socket)
        then:
        reply == ErrorReply.CANNOT_READ

        when:
        oneSlot.setCanRead(true)
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_LIST
        cv.keyHash = sKey.keyHash()
        oneSlot.put(key, sKey.bucketIndex(), cv)
        reply = requestHandler.handle(getRequest2, socket)
        then:
        reply == ErrorReply.WRONG_TYPE

        when:
        def cvString = new CompressedValue()
        cvString.compressedData = 'value'.bytes
        cvString.keyHash = sKey.keyHash()
        oneSlot.put(key, sKey.bucketIndex(), cvString)
        def lindexData = new byte[3][]
        lindexData[0] = 'lindex'.bytes
        lindexData[1] = key.bytes
        lindexData[2] = '0'.bytes
        def lindexRequest = new Request(lindexData, false, false)
        lindexRequest.slotNumber = slotNumber
        requestHandler.parseSlots(lindexRequest)
        def errorCountBeforeWrongType = requestHandler.errorReplyCountTotal
        reply = requestHandler.handle(lindexRequest, socket)
        then:
        reply == ErrorReply.WRONG_TYPE
        // TypeMismatchException is caught in the command dispatch and counted
        requestHandler.errorReplyCountTotal == errorCountBeforeWrongType + 1

        when:
        getData2[1] = (XGroup.X_REPL_AS_GET_CMD_KEY_PREFIX_FOR_DISPATCH + ',' + XGroup.X_CONF_FOR_SLOT_AS_SUB_CMD).bytes
        requestHandler.parseSlots(getRequest2)
        reply = requestHandler.handle(getRequest2, socket)
        then:
        reply instanceof BulkReply

        when:
        def existsData2 = new byte[2][]
        existsData2[0] = 'exists'.bytes
        existsData2[1] = key.bytes
        def existsRequest = new Request(existsData2, false, false)
        existsRequest.slotNumber = slotNumber
        requestHandler.parseSlots(existsRequest)
        oneSlot.setCanRead(false)
        reply = requestHandler.handle(existsRequest, socket)
        then:
        reply == ErrorReply.CANNOT_READ

        when:
        oneSlot.setCanRead(true)
        def setData3 = new byte[3][]
        setData3[0] = 'set'.bytes
        setData3[1] = key.bytes
        setData3[2] = 'value'.bytes
        oneSlot.remove(key, sKey.bucketIndex(), sKey.keyHash())
        def setRequest = new Request(setData3, false, false)
        setRequest.slotNumber = slotNumber
        requestHandler.parseSlots(setRequest)
        reply = requestHandler.handle(setRequest, socket)
        then:
        reply == OKReply.INSTANCE

        when:
        setData3[1] = new byte[CompressedValue.KEY_MAX_LENGTH + 1]
        reply = requestHandler.handle(setRequest, socket)
        then:
        reply == ErrorReply.KEY_TOO_LONG

        when:
        setData3[1] = key.bytes
        setData3[2] = new byte[CompressedValue.VALUE_MAX_LENGTH + 1]
        reply = requestHandler.handle(setRequest, socket)
        then:
        reply == ErrorReply.VALUE_TOO_LONG

        when:
        oneSlot.readonly = true
        setData3[2] = 'value'.bytes
        reply = requestHandler.handle(setRequest, socket)
        then:
        reply == ErrorReply.READONLY

        when:
        oneSlot.readonly = false
        setData3[0] = '123'.bytes
        def setRequest2 = new Request(setData3, false, false)
        reply = requestHandler.handle(setRequest2, socket)
        then:
        reply == ErrorReply.FORMAT

        when:
        def delData2 = new byte[2][]
        delData2[0] = 'del'.bytes
        delData2[1] = key.bytes
        def delRequest = new Request(delData2, false, false)
        delRequest.slotNumber = slotNumber
        requestHandler.parseSlots(delRequest)
        oneSlot.readonly = true
        reply = requestHandler.handle(delRequest, socket)
        then:
        reply == ErrorReply.READONLY

        when:
        oneSlot.readonly = false
        // repl v2
        def helloPayload = new ReplPayloads.HelloPayload(slotNumber, ConfForSlot.global.confBucket.bucketsPerSlot, 'localhost:6380', 0L, 0L)
        def helloBytes = helloPayload.encode()
        def replRequest = new Request(null, false, true)
        replRequest.slotNumber = slotNumber
        replRequest.replRequest = new ReplRequest(11L, slot, ReplMessageType.HELLO, helloBytes, helloBytes.length)
        reply = requestHandler.handle(replRequest, socket)
        then:
        reply instanceof Repl.ReplReply

        when:
        // http metrics
        def httpData = new byte[1][]
        httpData[0] = 'metrics'.bytes
        def httpRequest = new Request(httpData, true, false)
        reply = requestHandler.handle(httpRequest, socket)
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString().contains('request_time_count')

        when:
        // for haproxy
        def rcTempDir = File.createTempDir('velo-rh-rc-', '')
        def rcOps = Stub(RoleController.SlotRoleOperations) {
            initializedSlots() >> ([] as short[])
            persistDir() >> rcTempDir
            runOnSlot(_, _) >> { short s, Runnable r -> r.run() }
        }
        def rc = new RoleController(rcOps)
        RoleController.setInstanceForTest(rc)
        httpData[0] = 'master'.bytes
        reply = requestHandler.handle(httpRequest, socket)
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString().contains('master')

        when:
        rc.demoteToSlave('127.0.0.1', 6379, null)
        reply = requestHandler.handle(httpRequest, socket)
        then:
        reply == NilReply.INSTANCE

        when:
        httpData[0] = 'master_or_slave'.bytes
        reply = requestHandler.handle(httpRequest, socket)
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString().contains('master or slave')

        when:
        rc.promoteToMaster(null)
        httpData[0] = 'slave'.bytes
        reply = requestHandler.handle(httpRequest, socket)
        then:
        reply == NilReply.INSTANCE

        when:
        rc.demoteToSlave('127.0.0.1', 6379, null)
        httpData[0] = 'slave'.bytes
        reply = requestHandler.handle(httpRequest, socket)
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString().contains('slave')

        when:
        httpData[0] = 'slave_with_zone=zone1'.bytes
        reply = requestHandler.handle(httpRequest, socket)
        then:
        reply == NilReply.INSTANCE

        when:
        rc.promoteToMaster(null)
        reply = requestHandler.handle(httpRequest, socket)
        then:
        reply == NilReply.INSTANCE

        when:
        rc.demoteToSlave('127.0.0.1', 6379, null)
        ConfForGlobal.targetAvailableZone = 'zone1'
        reply = requestHandler.handle(httpRequest, socket)
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString().contains('zone1')

        when:
        httpData[0] = null
        reply = requestHandler.handle(httpRequest, socket)
        then:
        reply == ErrorReply.FORMAT

        when:
        httpData[0] = '123'.bytes
        reply = requestHandler.handle(httpRequest, socket)
        then:
        reply == ErrorReply.FORMAT

        when:
        Debug.instance.logCmd = true
        reply = requestHandler.handle(httpRequest, socket)
        then:
        reply == ErrorReply.FORMAT

        when:
        def httpData2 = new byte[2][]
        httpData2[0] = '123'.bytes
        httpData2[1] = '123'.bytes
        def httpRequest2 = new Request(httpData2, true, false)
        reply = requestHandler.handle(httpRequest2, socket)
        then:
        reply == ErrorReply.FORMAT

        when:
        httpData2[0] = null
        reply = requestHandler.handle(httpRequest2, socket)
        then:
        reply == ErrorReply.FORMAT

        cleanup:
        RoleController.resetForTest()
        rcTempDir?.deleteDir()
        ConfForGlobal.targetAvailableZone = null
        Debug.instance.logCmd = false
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test http metrics requires auth when PASSWORD is set'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)
        oneSlot.dynConfig.binlogOn = false

        and:
        AclUsers.instance.initForTest()
        AclUsers.instance.upInsert('default') { u ->
            u.on = true
            u.password = U.Password.plain('secret123')
        }

        and:
        def snowFlake = new SnowFlake(1, 1)
        def requestHandler = new RequestHandler(workerId, netWorkers, slotNumber, snowFlake, Config.create())

        def eventloopCurrent = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        def socket = SocketInspectorTest.mockTcpSocket(eventloopCurrent, 46390)
        SocketInspector.setAuthUser(socket, 'default')

        when:
        ConfForGlobal.PASSWORD = 'secret123'
        SocketInspector.clearUserData(socket)
        def httpData = new byte[1][]
        httpData[0] = 'metrics'.bytes
        def httpRequest = new Request(httpData, true, false)
        def reply = requestHandler.handle(httpRequest, socket)
        then:
        reply == ErrorReply.NO_AUTH

        when:
        // HAProxy endpoints should work without auth (RoleController defaults to MASTER)
        RoleController.resetForTest()
        httpData[0] = 'master'.bytes
        reply = requestHandler.handle(httpRequest, socket)
        then:
        reply instanceof BulkReply

        when:
        httpData[0] = 'master_or_slave'.bytes
        reply = requestHandler.handle(httpRequest, socket)
        then:
        reply instanceof BulkReply

        cleanup:
        RoleController.resetForTest()
        ConfForGlobal.PASSWORD = null
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test per request command isolation and dedicated get set shortcuts'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)
        oneSlot.dynConfig.binlogOn = false

        def snowFlake = new SnowFlake(1, 1)
        def requestHandler = new RequestHandler(workerId, netWorkers, slotNumber, snowFlake, Config.create())
        oneSlot.setRequestHandler(requestHandler)

        def loop = Eventloop.builder().withIdleInterval(Duration.ofMillis(100)).build()
        def socket = SocketInspectorTest.mockTcpSocket(loop, 46395)

        when: 'parseSlots is called for two slotless PING requests'
        def pingReq1 = new Request(['ping'.bytes] as byte[][], false, false)
        def pingReq2 = new Request(['ping'.bytes] as byte[][], false, false)
        pingReq1.slotNumber = slotNumber
        pingReq2.slotNumber = slotNumber
        requestHandler.parseSlots(pingReq1)
        requestHandler.parseSlots(pingReq2)
        then: 'each request gets its own empty slot list rather than a shared mutable field'
        pingReq1.slotWithKeyHashList.isEmpty()
        pingReq2.slotWithKeyHashList.isEmpty()
        !pingReq1.slotWithKeyHashList.is(pingReq2.slotWithKeyHashList)

        when: 'GET, 3-arg SET, and MGET execute through RequestHandler.handle'
        def setReq = new Request(['set'.bytes, 'k1'.bytes, 'v1'.bytes] as byte[][], false, false)
        setReq.slotNumber = slotNumber
        requestHandler.parseSlots(setReq)
        def setReply = requestHandler.handle(setReq, socket)

        def getReq = new Request(['get'.bytes, 'k1'.bytes] as byte[][], false, false)
        getReq.slotNumber = slotNumber
        requestHandler.parseSlots(getReq)
        def getReply = requestHandler.handle(getReq, socket)

        def mgetReq = new Request(['mget'.bytes, 'k1'.bytes] as byte[][], false, false)
        mgetReq.slotNumber = slotNumber
        requestHandler.parseSlots(mgetReq)
        def mgetReply = requestHandler.handle(mgetReq, socket)

        then: 'the parser instances returned by getA_ZGroupCommand stay read-only and unmutated'
        setReply == OKReply.INSTANCE
        getReply instanceof BulkReply && (getReply as BulkReply).asString() == 'v1'
        mgetReply instanceof MultiBulkReply
        requestHandler.getA_ZGroupCommand((byte) 'g').cmd == null
        requestHandler.getA_ZGroupCommand((byte) 'g').data == null
        requestHandler.getA_ZGroupCommand((byte) 's').cmd == null
        requestHandler.getA_ZGroupCommand((byte) 's').data == null
        requestHandler.getA_ZGroupCommand((byte) 'm').cmd == null
        requestHandler.getA_ZGroupCommand((byte) 'm').data == null

        when: 'every a..z command group dispatches a fresh per-request instance'
        def unknownReplies = ('a'..'z').collect { ch ->
            def req = new Request([(ch + 'unknowncmd').bytes] as byte[][], false, false)
            req.slotNumber = slotNumber
            requestHandler.parseSlots(req)
            requestHandler.handle(req, socket)
        }
        then: 'every group answers an error reply and none of the 26 parser instances are mutated'
        unknownReplies.every { it instanceof ErrorReply }
        ('a'..'z').every { ch ->
            def parser = requestHandler.getA_ZGroupCommand((byte) ch.charAt(0))
            parser.cmd == null && parser.data == null
        }

        cleanup:
        requestHandler.stop()
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test malformed slave_with_zone and empty command byte array do not crash'() {
        given:
        def requestHandler = new RequestHandler((byte) 0, (byte) 1, (short) 1, new SnowFlake(1, 1), Config.create())
        def socket = SocketInspectorTest.mockTcpSocket()

        when: 'HTTP query is bare slave_with_zone without =zone'
        def bareZoneReq = new Request(['slave_with_zone'.bytes] as byte[][], true, false)
        def bareZoneReply = requestHandler.handle(bareZoneReq, socket)

        and: 'empty command token passed to parseSlots and handle'
        def emptyCmdReq = new Request([new byte[0]] as byte[][], false, false)
        requestHandler.parseSlots(emptyCmdReq)
        def emptyCmdReply = requestHandler.handle(emptyCmdReq, socket)

        then:
        bareZoneReply instanceof ErrorReply
        emptyCmdReply == ErrorReply.FORMAT

        cleanup:
        requestHandler.stop()
    }
}
