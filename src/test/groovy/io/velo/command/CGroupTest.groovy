package io.velo.command

import java.nio.channels.SocketChannel
import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

import io.activej.bytebuf.ByteBuf
import io.activej.eventloop.Eventloop
import io.activej.net.socket.tcp.ITcpSocket
import io.activej.net.socket.tcp.TcpSocket
import spock.lang.Specification

import io.velo.BaseCommand
import io.velo.CompressedValue
import io.velo.ConfForGlobal
import io.velo.MultiWorkerTestHarness
import io.velo.ShardOwner
import io.velo.ShardStorage
import io.velo.SlotHub
import io.velo.SocketInspector
import io.velo.SocketInspectorTest
import io.velo.Utils
import io.velo.VeloUserDataInSocket
import io.velo.dyn.CachedGroovyClassLoader
import io.velo.mock.InMemoryGetSet
import io.velo.persist.CannotReadException
import io.velo.persist.LocalPersist
import io.velo.persist.Mock
import io.velo.reply.AsyncReply
import io.velo.reply.BulkReply
import io.velo.reply.EmptyReply
import io.velo.reply.ErrorReply
import io.velo.reply.IntegerReply
import io.velo.reply.MultiBulkReply
import io.velo.reply.NilReply
import io.velo.reply.OKReply

class CGroupTest extends Specification {
    def _CGroup = new CGroup(null, null, null)
    final short slot = 0

    def 'test parse slot'() {
        given:
        int slotNumber = 128
        def data3 = new byte[3][]
        data3[1] = 'a'.bytes
        data3[2] = 'b'.bytes

        and:
        LocalPersist.instance.addOneSlotForTest2(slot)
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())

        expect:
        _CGroup.parseSlots('copy', data3, slotNumber).size() == 2

        and: 'insufficient data'
        def data2 = new byte[2][]
        _CGroup.parseSlots('copy', data2, slotNumber).size() == 0
    }

    def 'test handle'() {
        given:
        def cGroup = new CGroup(null, null, null)
        cGroup.from(BaseCommand.mockAGroup())

        expect:
        cGroup.execute(input) == expected

        where:
        input      | expected
        'client'   | ErrorReply.FORMAT
        'clusterx' | ErrorReply.FORMAT
        'config'   | ErrorReply.FORMAT
        'copy'     | ErrorReply.FORMAT
        'zzz'      | ErrorReply.UNKNOWN_COMMAND('zzz')
    }

    def 'test client'() {
        given:
        def fixture = clientFixture()
        def cGroup = fixture.cGroup
        def socket = fixture.socket
        def inspector = fixture.inspector
        def fixtureEventloop = fixture.eventloop

        // Track extra sockets we add during the test so we can clean them all up
        // in a single method-level cleanup block (Spock does not allow per-when
        // cleanup blocks).
        def extras = []
        def eventloopsToBreak = []

        def reply

        // ----- arity / format errors -----

        when: 'no subcommand — format error'
        reply = cGroup.execute('client')
        then:
        reply == ErrorReply.FORMAT

        when: 'CLIENT ID with extra args is rejected'
        reply = cGroup.execute('client id extra')
        then:
        reply == ErrorReply.FORMAT

        when: 'CLIENT INFO with extra args is rejected'
        reply = cGroup.execute('client info extra')
        then:
        reply == ErrorReply.FORMAT

        when: 'CLIENT GETNAME with extra args is rejected'
        reply = cGroup.execute('client getname extra')
        then:
        reply == ErrorReply.FORMAT

        when: 'CLIENT SETNAME with no name is rejected'
        reply = cGroup.execute('client setname')
        then:
        reply == ErrorReply.FORMAT

        when: 'CLIENT REPLY with no mode is rejected'
        reply = cGroup.execute('client reply')
        then:
        reply == ErrorReply.FORMAT

        when: 'CLIENT REPLY with extra args is rejected'
        reply = cGroup.execute('client reply on xxx')
        then:
        reply == ErrorReply.FORMAT

        when: 'CLIENT SETINFO with no fields is rejected'
        reply = cGroup.execute('client setinfo')
        then:
        reply == ErrorReply.FORMAT

        when: 'CLIENT SETINFO with unknown option is rejected'
        reply = cGroup.execute('client setinfo lib-version 1.0')
        then:
        reply == ErrorReply.SYNTAX

        // ----- metadata subcommands -----

        when: 'CLIENT ID returns the monotonic id stamped at connect'
        reply = cGroup.execute('client id')
        then:
        reply instanceof IntegerReply
        // The fixture registered the issuing socket, so it has a monotonic id >= 1
        (reply as IntegerReply).integer >= 1L
        (reply as IntegerReply).integer == SocketInspector.createUserDataIfNotSet(socket).getClientId()

        when: 'CLIENT INFO returns a bulk reply with id=, addr=, user=default'
        reply = cGroup.execute('client info')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString().contains('id=')
        (reply as BulkReply).asString().contains('addr=')
        (reply as BulkReply).asString().contains('user=default')

        when: 'CLIENT REPLY on returns OK'
        reply = cGroup.execute('client reply on')
        then:
        reply == OKReply.INSTANCE

        when: 'CLIENT REPLY off returns EmptyReply'
        reply = cGroup.execute('client reply off')
        then:
        reply == EmptyReply.INSTANCE

        when: 'CLIENT REPLY with an unknown mode is rejected as a syntax error'
        reply = cGroup.execute('client reply maybe')
        then:
        reply == ErrorReply.SYNTAX
        // the rejected call must not change the stored reply mode (still off from the
        // previous valid case — the pre-73.6 bug folded unknown modes into ON)
        SocketInspector.createUserDataIfNotSet(socket).getReplyMode() == VeloUserDataInSocket.ReplyMode.off

        when: 'CLIENT REPLY skip returns EmptyReply'
        reply = cGroup.execute('client reply skip')
        then:
        reply == EmptyReply.INSTANCE

        when: 'CLIENT REPLY on returns OK again'
        reply = cGroup.execute('client reply on')
        then:
        reply == OKReply.INSTANCE

        when: 'CLIENT SETINFO lib-name + lib-ver is accepted'
        reply = cGroup.execute('client setinfo lib-name Jedis lib-ver 4.3')
        then:
        reply == OKReply.INSTANCE

        when: 'CLIENT GETNAME with no prior SETNAME returns nil'
        reply = cGroup.execute('client getname')
        then:
        reply == NilReply.INSTANCE

        when: 'CLIENT SETNAME persists a client name'
        reply = cGroup.execute('client setname xxx')
        then:
        reply == OKReply.INSTANCE

        when: 'CLIENT GETNAME returns the persisted name'
        reply = cGroup.execute('client getname')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString() == 'xxx'

        // ----- CLIENT LIST (Task 2) -----

        when: 'CLIENT LIST with extra args is rejected (no filters supported yet)'
        reply = cGroup.execute('client list extra')
        then:
        reply == ErrorReply.FORMAT

        when: 'CLIENT LIST returns a bulk reply containing one line per socket, including the issuing socket'
        reply = cGroup.execute('client list')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString().contains('id=')
        (reply as BulkReply).asString().contains('addr=')
        (reply as BulkReply).asString().contains('user=default')
        (reply as BulkReply).asString().contains('name=xxx')
        // The addr= field is in Redis ip:port form (not "host/ip:port"), so a
        // user can feed the value back into CLIENT KILL ADDR verbatim.
        (reply as BulkReply).asString().contains('addr=127.0.0.1:46379')
        // Exactly one line for the only registered socket (the issuing one)
        (reply as BulkReply).asString().split('\n').length == 1

        when: 'CLIENT LIST also reports an extra registered socket'
        def secondSocket = SocketInspectorTest.mockTcpSocket(fixtureEventloop, 46410)
        secondSocket.setInspector(inspector)
        registerSocketOnInspector(inspector, fixtureEventloop, secondSocket)
        extras << secondSocket
        reply = cGroup.execute('client list')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString().split('\n').length == 2

        when: 'CLIENT SETNAME with a space is rejected (Redis validates printable ASCII only)'
        reply = cGroup.execute('client setname "a b"')
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message == 'Client names cannot contain spaces, newlines or special characters.'

        when: 'CLIENT SETNAME with a newline is rejected'
        reply = cGroup.execute('client setname "a\nb"')
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message == 'Client names cannot contain spaces, newlines or special characters.'

        when: 'CLIENT SETNAME with a byte above 0x7E is rejected'
        reply = cGroup.execute('client setname "a' + (char) 0x7F + 'b"')
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message == 'Client names cannot contain spaces, newlines or special characters.'

        when: 'CLIENT SETNAME with printable ASCII punctuation is accepted'
        reply = cGroup.execute('client setname abc!~')
        then:
        reply == OKReply.INSTANCE

        when: 'CLIENT SETNAME with an empty name clears the name so GETNAME returns nil'
        reply = cGroup.execute('client setname ""')
        then:
        reply == OKReply.INSTANCE
        cGroup.execute('client getname') == NilReply.INSTANCE

        when: 'restore the name for later cases'
        reply = cGroup.execute('client setname xxx')
        then:
        reply == OKReply.INSTANCE

        // ----- CLIENT KILL filter parsing (Task 3) -----

        when: 'CLIENT KILL with no filter args is format error'
        reply = cGroup.execute('client kill')
        then:
        reply == ErrorReply.FORMAT

        when: 'CLIENT KILL with only a filter name is syntax error'
        reply = cGroup.execute('client kill id')
        then:
        reply == ErrorReply.SYNTAX

        when: 'CLIENT KILL with a non-numeric id is syntax error'
        reply = cGroup.execute('client kill id not-a-number')
        then:
        reply == ErrorReply.SYNTAX

        when: 'CLIENT KILL with unsupported type is syntax error'
        reply = cGroup.execute('client kill type whatever')
        then:
        reply == ErrorReply.SYNTAX

        when: 'CLIENT KILL with invalid SKIPME value is syntax error'
        reply = cGroup.execute('client kill skipme maybe')
        then:
        reply == ErrorReply.SYNTAX

        when: 'CLIENT KILL with negative MAXAGE is syntax error'
        reply = cGroup.execute('client kill maxage -1')
        then:
        reply == ErrorReply.SYNTAX

        when: 'CLIENT KILL with non-numeric MAXAGE is syntax error'
        reply = cGroup.execute('client kill maxage abc')
        then:
        reply == ErrorReply.SYNTAX

        when: 'CLIENT KILL with no id/value is a syntax error (legacy form needs ip:port)'
        reply = cGroup.execute('client kill type')
        then:
        reply == ErrorReply.SYNTAX

        when: 'CLIENT KILL with unknown filter name is syntax error'
        reply = cGroup.execute('client kill bogus value')
        then:
        reply == ErrorReply.SYNTAX

        when: 'CLIENT KILL with odd number of filter args is syntax error'
        reply = cGroup.execute('client kill id 1 extra')
        then:
        reply == ErrorReply.SYNTAX

        when: 'CLIENT KILL ADDR with no match returns 0'
        reply = cGroup.execute('client kill addr 127.0.0.1:1')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 0L

        when: 'CLIENT KILL ID with no match returns 0'
        reply = cGroup.execute('client kill id 999999')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 0L

        when: 'CLIENT KILL USER with no match returns 0'
        reply = cGroup.execute('client kill user unknown')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 0L

        when: 'CLIENT KILL LADDR with no match returns 0 (LADDR is best-effort against listen addresses)'
        reply = cGroup.execute('client kill laddr 0.0.0.0:0')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 0L

        when: 'CLIENT KILL MAXAGE 0 matches clients at least 0s old; the non-issuing socket is killed'
        // secondSocket (port 46410) was added by the earlier LIST test and is still registered.
        // The issuing socket is skipped by SKIPME yes default, so exactly one non-issuing
        // socket should be reported killed.
        def maxAgeSizeBefore = inspector.socketMap.size()
        reply = cGroup.execute('client kill maxage 0')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1L
        // poll for the reactor-driven close to complete
        def maxAgeDeadline = System.currentTimeMillis() + 2000
        while (inspector.socketMap.containsValue(secondSocket) && System.currentTimeMillis() < maxAgeDeadline) {
            Thread.sleep(20)
        }
        !inspector.socketMap.containsValue(secondSocket)
        inspector.socketMap.size() == maxAgeSizeBefore - 1
        // the issuing socket is preserved
        inspector.socketMap.containsValue(socket)

        when: 'CLIENT KILL LADDR matching the announced address passes the filter and kills the non-issuing socket'
        def laddrSocket = SocketInspectorTest.mockTcpSocket(fixtureEventloop, 46420)
        laddrSocket.setInspector(inspector)
        registerSocketOnInspector(inspector, fixtureEventloop, laddrSocket)
        extras << laddrSocket
        def laddrSizeBefore = inspector.socketMap.size()
        reply = cGroup.execute("client kill laddr ${ConfForGlobal.announcedHostPortString()}")
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1L
        def laddrDeadline = System.currentTimeMillis() + 2000
        while (inspector.socketMap.containsValue(laddrSocket) && System.currentTimeMillis() < laddrDeadline) {
            Thread.sleep(20)
        }
        !inspector.socketMap.containsValue(laddrSocket)
        inspector.socketMap.size() == laddrSizeBefore - 1

        // ----- CLIENT KILL behavior (Task 3 continued) -----

        when: 'CLIENT KILL legacy form ip:port matches by remote address in Redis form'
        def addrToKill = SocketInspectorTest.mockTcpSocket(fixtureEventloop, 46411)
        addrToKill.setInspector(inspector)
        registerSocketOnInspector(inspector, fixtureEventloop, addrToKill)
        extras << addrToKill
        // Use the Redis ip:port form (the same shape CLIENT LIST emits) rather
        // than InetSocketAddress.toString() which prepends "host/" for resolved
        // hostnames and would never match in production.
        def addrToKillInet = addrToKill.remoteAddress.address
        def addrToKillStr = (addrToKillInet == null ? addrToKill.remoteAddress.hostString : addrToKillInet.hostAddress) + ':' + addrToKill.remoteAddress.port
        def sizeBefore = inspector.socketMap.size()
        reply = cGroup.execute("client kill ${addrToKillStr}")
        then:
        // Redis old form replies +OK on a successful kill (not an integer count)
        reply == OKReply.INSTANCE
        // poll for the reactor-driven close to complete on the eventloop
        def addrDeadline = System.currentTimeMillis() + 2000
        while (inspector.socketMap.containsValue(addrToKill) && System.currentTimeMillis() < addrDeadline) {
            Thread.sleep(20)
        }
        !inspector.socketMap.containsValue(addrToKill)
        inspector.socketMap.size() == sizeBefore - 1

        when: 'CLIENT KILL legacy form with no match replies an error (Redis: No such client)'
        reply = cGroup.execute('client kill 127.0.0.1:1')
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message == 'No such client'

        when: 'CLIENT KILL legacy form can kill the calling client itself (Redis sets skipme=0 for the old form)'
        // use a dedicated issuing socket so the fixture socket lifecycle is untouched
        def selfKillSocket = SocketInspectorTest.mockTcpSocket(fixtureEventloop, 46416)
        selfKillSocket.setInspector(inspector)
        registerSocketOnInspector(inspector, fixtureEventloop, selfKillSocket)
        extras << selfKillSocket
        def selfCGroup = new CGroup(null, null, selfKillSocket)
        selfCGroup.from(BaseCommand.mockAGroup())
        def selfAddrInet = selfKillSocket.remoteAddress.address
        def selfAddrStr = (selfAddrInet == null ? selfKillSocket.remoteAddress.hostString : selfAddrInet.hostAddress) + ':' + selfKillSocket.remoteAddress.port
        reply = selfCGroup.execute("client kill ${selfAddrStr}")
        then:
        reply == OKReply.INSTANCE
        // Redis CLOSE_AFTER_REPLY: the caller is closed only after its reply is
        // written, so right after the command the socket must still be registered
        Thread.sleep(200)
        inspector.socketMap.containsValue(selfKillSocket)

        when: 'the reply write fires the inspector hook, the caller is closed'
        def writeLatch = new CountDownLatch(1)
        fixtureEventloop.execute {
            inspector.onWrite(selfKillSocket, ByteBuf.empty(), 1)
            writeLatch.countDown()
        }
        writeLatch.await(2, TimeUnit.SECONDS)
        then:
        def selfKillDeadline = System.currentTimeMillis() + 2000
        while (inspector.socketMap.containsValue(selfKillSocket) && System.currentTimeMillis() < selfKillDeadline) {
            Thread.sleep(20)
        }
        !inspector.socketMap.containsValue(selfKillSocket)

        when: 'the reply write happens on a slot worker thread, the deferred close is still reactor-safe'
        // TcpSocket.write() runs doWrite() inline on the calling thread and its reactor
        // check is checks-gated (off by default), so async-reply writes make onWrite run
        // on a slot worker — closing the socket there must go through its reactor
        def slotWriteSocket = SocketInspectorTest.mockTcpSocket(fixtureEventloop, 46417)
        slotWriteSocket.setInspector(inspector)
        registerSocketOnInspector(inspector, fixtureEventloop, slotWriteSocket)
        extras << slotWriteSocket
        def slotCGroup = new CGroup(null, null, slotWriteSocket)
        slotCGroup.from(BaseCommand.mockAGroup())
        def slotAddrInet = slotWriteSocket.remoteAddress.address
        def slotAddrStr = (slotAddrInet == null ? slotWriteSocket.remoteAddress.hostString : slotAddrInet.hostAddress) + ':' + slotWriteSocket.remoteAddress.port
        def slotReply = slotCGroup.execute("client kill ${slotAddrStr}")
        // make the current thread look like THE slot worker (and NOT a net worker);
        // replacing (not appending) keeps the accounting arrays' indexing valid
        ShardOwner.bindOnWorkerThread(new ShardOwner(0, null))
        inspector.onWrite(slotWriteSocket, ByteBuf.empty(), 1)
        then:
        slotReply == OKReply.INSTANCE
        noExceptionThrown()
        def slotCloseDeadline = System.currentTimeMillis() + 2000
        while (inspector.socketMap.containsValue(slotWriteSocket) && System.currentTimeMillis() < slotCloseDeadline) {
            Thread.sleep(20)
        }
        !inspector.socketMap.containsValue(slotWriteSocket)

        when: 'CLIENT KILL ADDR matches by remote address in Redis form'
        def addrSocket = SocketInspectorTest.mockTcpSocket(fixtureEventloop, 46412)
        addrSocket.setInspector(inspector)
        registerSocketOnInspector(inspector, fixtureEventloop, addrSocket)
        extras << addrSocket
        def addrSocketInet = addrSocket.remoteAddress.address
        def addrSocketStr = (addrSocketInet == null ? addrSocket.remoteAddress.hostString : addrSocketInet.hostAddress) + ':' + addrSocket.remoteAddress.port
        reply = cGroup.execute("client kill addr ${addrSocketStr}")
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1L
        def addrSocketDeadline = System.currentTimeMillis() + 2000
        while (inspector.socketMap.containsValue(addrSocket) && System.currentTimeMillis() < addrSocketDeadline) {
            Thread.sleep(20)
        }
        !inspector.socketMap.containsValue(addrSocket)

        when: 'CLIENT KILL ID matches by monotonic id'
        def idSocket = SocketInspectorTest.mockTcpSocket(fixtureEventloop, 46413)
        idSocket.setInspector(inspector)
        registerSocketOnInspector(inspector, fixtureEventloop, idSocket)
        extras << idSocket
        def idToKill = idSocket.userData.clientId
        def sizeBefore2 = inspector.socketMap.size()
        reply = cGroup.execute("client kill id ${idToKill}")
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1L
        def idSocketDeadline = System.currentTimeMillis() + 2000
        while (inspector.socketMap.containsValue(idSocket) && System.currentTimeMillis() < idSocketDeadline) {
            Thread.sleep(20)
        }
        !inspector.socketMap.containsValue(idSocket)
        inspector.socketMap.size() == sizeBefore2 - 1

        when: 'CLIENT KILL TYPE normal SKIPME yes does not kill the issuing socket'
        def sizeBefore3 = inspector.socketMap.size()
        reply = cGroup.execute('client kill type normal skipme yes')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 0L
        // the issuing socket is still present
        inspector.socketMap.containsValue(socket)
        inspector.socketMap.size() == sizeBefore3

        when: 'CLIENT KILL TYPE normal SKIPME no kills the issuing socket too (after its reply)'
        def sizeBefore4 = inspector.socketMap.size()
        reply = cGroup.execute('client kill type normal skipme no')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1L
        // CLOSE_AFTER_REPLY: the caller is closed only when its reply is written
        inspector.socketMap.containsValue(socket)

        when: 'the reply write fires the inspector hook, the issuing socket is closed'
        def skipMeWriteLatch = new CountDownLatch(1)
        fixtureEventloop.execute {
            inspector.onWrite(socket, ByteBuf.empty(), 1)
            skipMeWriteLatch.countDown()
        }
        skipMeWriteLatch.await(2, TimeUnit.SECONDS)
        def skipMeDeadline = System.currentTimeMillis() + 2000
        while (inspector.socketMap.containsValue(socket) && System.currentTimeMillis() < skipMeDeadline) {
            Thread.sleep(20)
        }

        then:
        !inspector.socketMap.containsValue(socket)
        inspector.socketMap.size() == sizeBefore4 - 1
        // re-register the issuing socket so later cases can still issue commands on it
        registerSocketOnInspector(inspector, fixtureEventloop, socket)

        when: 'CLIENT KILL USER matches by authenticated username'
        def aliceSocket = SocketInspectorTest.mockTcpSocket(fixtureEventloop, 46414)
        aliceSocket.setInspector(inspector)
        registerSocketOnInspector(inspector, fixtureEventloop, aliceSocket)
        extras << aliceSocket
        SocketInspector.setAuthUser(aliceSocket, 'alice')
        def sizeBefore5 = inspector.socketMap.size()
        reply = cGroup.execute('client kill user alice')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1L
        def aliceDeadline = System.currentTimeMillis() + 2000
        while (inspector.socketMap.containsValue(aliceSocket) && System.currentTimeMillis() < aliceDeadline) {
            Thread.sleep(20)
        }
        !inspector.socketMap.containsValue(aliceSocket)
        inspector.socketMap.size() == sizeBefore5 - 1

        when: 'CLIENT KILL TYPE pubsub with no subscribers returns 0'
        reply = cGroup.execute('client kill type pubsub')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 0L

        when: 'CLIENT KILL TYPE slave / replica return SYNTAX (Velo cannot iterate real repl sockets)'
        reply = cGroup.execute('client kill type slave')
        then:
        reply == ErrorReply.SYNTAX

        when: 'CLIENT KILL TYPE replica returns SYNTAX'
        reply = cGroup.execute('client kill type replica')
        then:
        reply == ErrorReply.SYNTAX

        when: 'CLIENT KILL TYPE master is accepted in parsing (Redis-compat) but matches nothing in Velo'
        reply = cGroup.execute('client kill type master')
        then:
        reply instanceof IntegerReply
        // Velo has no incoming master connection concept, so the parsed filter
        // never matches a registered socket. This is the documented behavior.
        (reply as IntegerReply).integer == 0L

        when: 'CLIENT KILL MAXAGE 99999 matches no client because none are old enough'
        reply = cGroup.execute('client kill maxage 99999')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 0L
        // issuing socket preserved (its age is well under 99999 seconds)
        inspector.socketMap.containsValue(socket)

        when: 'CLIENT KILL TYPE normal skips sockets bound to a downstream replica session'
        def replicaSocket = SocketInspectorTest.mockTcpSocket(fixtureEventloop, 46418)
        replicaSocket.setInspector(inspector)
        registerSocketOnInspector(inspector, fixtureEventloop, replicaSocket)
        SocketInspector.createUserDataIfNotSet(replicaSocket).setDownstreamSessionId(999L)
        extras << replicaSocket
        reply = cGroup.execute('client kill type normal skipme yes')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 0L
        inspector.socketMap.containsValue(replicaSocket)

        when: 'CLIENT KILL TYPE normal with reactor on a different net worker (reactor-safe close)'
        def netWorkerEventloop = Eventloop.builder()
                .withThreadName('client-kill-test-net')
                .withIdleInterval(Duration.ofMillis(50))
                .build()
        netWorkerEventloop.keepAlive(true)
        Thread.start { netWorkerEventloop.run() }
        Thread.sleep(200)
        // Make the second net worker visible to the inspector + STATIC_GLOBAL_V
        // so onConnect running on the other reactor finds its thread index.
        // re-init so the inspector's net loop array holds both loops and loop identity resolves the index
        inspector.initByNetWorkerEventloopArray([fixtureEventloop] as Eventloop[],
                [fixtureEventloop, netWorkerEventloop] as Eventloop[])
        inspector.connectedClientCountArray = [0, 0]
        eventloopsToBreak << netWorkerEventloop
        def otherSocket = SocketInspectorTest.mockTcpSocket(netWorkerEventloop, 46415)
        otherSocket.setInspector(inspector)
        // Register on the OTHER eventloop (the socket's owning reactor), not
        // the fixture's, since onConnect reads connectedClientCountArray via
        // the owning net-thread index.
        registerSocketOnInspector(inspector, netWorkerEventloop, otherSocket)
        extras << otherSocket
        def sizeBefore6 = inspector.socketMap.size()
        reply = cGroup.execute('client kill type normal skipme yes')
        then:
        reply instanceof IntegerReply
        // the only non-issuing normal socket must have been queued for close
        (reply as IntegerReply).integer == 1L

        and: 'after the owning reactor processes the close, the non-issuing socket is removed'
        def deadline = System.currentTimeMillis() + 2000
        while (inspector.socketMap.size() != sizeBefore6 - 1 && System.currentTimeMillis() < deadline) {
            Thread.sleep(20)
        }
        inspector.socketMap.size() == sizeBefore6 - 1
        !inspector.socketMap.containsValue(otherSocket)

        // ----- CLIENT NO-EVICT / CLIENT NO-TOUCH (Task 5) — safe compatibility no-ops -----

        when: 'CLIENT NO-EVICT on returns OK'
        reply = cGroup.execute('client no-evict on')
        then:
        reply == OKReply.INSTANCE

        when: 'CLIENT NO-EVICT off returns OK'
        reply = cGroup.execute('client no-evict off')
        then:
        reply == OKReply.INSTANCE

        when: 'CLIENT NO-EVICT with no value is format error'
        reply = cGroup.execute('client no-evict')
        then:
        reply == ErrorReply.FORMAT

        when: 'CLIENT NO-EVICT with unknown value is syntax error'
        reply = cGroup.execute('client no-evict maybe')
        then:
        reply == ErrorReply.SYNTAX

        when: 'CLIENT NO-TOUCH on returns OK'
        reply = cGroup.execute('client no-touch on')
        then:
        reply == OKReply.INSTANCE

        when: 'CLIENT NO-TOUCH off returns OK'
        reply = cGroup.execute('client no-touch off')
        then:
        reply == OKReply.INSTANCE

        when: 'CLIENT NO-TOUCH with no value is format error'
        reply = cGroup.execute('client no-touch')
        then:
        reply == ErrorReply.FORMAT

        when: 'CLIENT NO-TOUCH with unknown value is syntax error'
        reply = cGroup.execute('client no-touch maybe')
        then:
        reply == ErrorReply.SYNTAX

        // ----- unsupported stateful CLIENT subcommands (Task 6) -----

        expect:
        cGroup.execute('client caching yes') == ErrorReply.NOT_SUPPORT
        cGroup.execute('client getredir') == ErrorReply.NOT_SUPPORT
        cGroup.execute('client tracking on') == ErrorReply.NOT_SUPPORT
        cGroup.execute('client trackinginfo') == ErrorReply.NOT_SUPPORT
        cGroup.execute('client pause 10') == ErrorReply.NOT_SUPPORT
        cGroup.execute('client unpause') == ErrorReply.NOT_SUPPORT
        cGroup.execute('client unblock 1') == ErrorReply.NOT_SUPPORT

        // ----- unknown CLIENT subcommand (Open Decision N2) returns syntax error -----

        when: 'unknown CLIENT subcommand returns syntax error (Redis-compatible)'
        reply = cGroup.execute('client zzz')
        then:
        reply == ErrorReply.SYNTAX

        cleanup:
        extras.each { unregisterSocketOnInspector(inspector, fixtureEventloop, it) }
        eventloopsToBreak.each { it.breakEventloop() }
        ShardOwner.unbindForTest()
        fixture.cleanup()
    }

    /**
     * Registers a socket with the inspector on the eventloop thread (so the
     * thread index for {@code connectedClientCountArray} is correct) and
     * returns when registration is done.
     */
    private static void registerSocketOnInspector(SocketInspector inspector, Eventloop eventloop, ITcpSocket socket) {
        def latch = new CountDownLatch(1)
        eventloop.execute {
            inspector.onConnect(socket)
            latch.countDown()
        }
        latch.await(2, TimeUnit.SECONDS)
    }

    /**
     * Unregisters a socket from the inspector on the eventloop thread. The
     * test no-ops on a null socket (e.g. one that was killed and whose
     * reactor-driven onDisconnect already removed it).
     */
    private static void unregisterSocketOnInspector(SocketInspector inspector, Eventloop eventloop, ITcpSocket socket) {
        if (socket == null || !inspector.socketMap.containsValue(socket)) {
            return
        }
        def latch = new CountDownLatch(1)
        eventloop.execute {
            inspector.onDisconnect(socket)
            latch.countDown()
        }
        latch.await(2, TimeUnit.SECONDS)
    }

    /**
     * Builds a focused fixture for the {@code CLIENT} command tests.
     *
     * <p>Creates a background-thread {@link Eventloop} (so reactor-submitted
     * closes actually run while the test polls for them), a fresh
     * {@link SocketInspector} with a single net-worker/slot-worker reactor, a
     * mocked issuing socket, and a {@link CGroup} ready to call
     * {@code execute(...)} on. The issuing socket is registered with the
     * inspector on the eventloop thread (so {@code onConnect} sees the
     * correct net-thread index) so {@code CLIENT ID}, {@code CLIENT INFO},
     * and {@code CLIENT LIST} see it; the cleanup closure unregisters it and
     * breaks the eventloop.
     */
    private static Map clientFixture() {
        def eventloop = Eventloop.builder()
                .withThreadName('client-test')
                .withIdleInterval(Duration.ofMillis(50))
                .build()
        eventloop.keepAlive(true)
        Thread.start { eventloop.run() }
        Thread.sleep(200)
        Eventloop[] eventloopArray = [eventloop]
        def inspector = new SocketInspector()
        inspector.initByNetWorkerEventloopArray(eventloopArray, eventloopArray)
        inspector.connectedClientCountArray = [0]
        BlockingList.initBySlotWorkerEventloopArray(eventloopArray)

        def socket = TcpSocket.wrapChannel(eventloop, SocketChannel.open(),
                new InetSocketAddress(InetAddress.getByName('127.0.0.1'), 46379), null)
        SocketInspector.createUserDataIfNotSet(socket)
        socket.setInspector(inspector)
        LocalPersist.instance.setSocketInspector(inspector)
        registerSocketOnInspector(inspector, eventloop, socket)

        def cGroup = new CGroup(null, null, socket)
        cGroup.from(BaseCommand.mockAGroup())

        [
                inspector: inspector,
                socket   : socket,
                cGroup   : cGroup,
                eventloop: eventloop,
                cleanup  : {
                    unregisterSocketOnInspector(inspector, eventloop, socket)
                    LocalPersist.instance.setSocketInspector(null)
                    eventloop.breakEventloop()
                }
        ]
    }

    def 'test clusterx'() {
        given:
        def cGroup = new CGroup(null, null, null)

        and:
        def loader = CachedGroovyClassLoader.instance
        def classpath = Utils.projectPath('/dyn/src')
        loader.init(GroovyClassLoader.getClass().classLoader, classpath, null)

        when:
        def reply = cGroup.execute('clusterx setnodeid')
        then:
        // cluster disabled
        reply instanceof ErrorReply
    }

    def 'test config'() {
        given:
        def cGroup = new CGroup(null, null, null)

        and:
        def loader = CachedGroovyClassLoader.instance
        def classpath = Utils.projectPath('/dyn/src')
        loader.init(GroovyClassLoader.getClass().classLoader, classpath, null)

        when:
        def reply = cGroup.execute('config zzz')
        then:
        reply == ErrorReply.SYNTAX
    }

    def 'test command'() {
        given:
        def cGroup = new CGroup(null, null, null)

        and:
        def loader = CachedGroovyClassLoader.instance
        def classpath = Utils.projectPath('/dyn/src')
        loader.init(GroovyClassLoader.getClass().classLoader, classpath, null)

        when: 'bare COMMAND (no subcommand) delegates to the script and returns info for all commands'
        def reply = cGroup.execute('command')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == CommandRegistry.size()
        (reply as MultiBulkReply).replies.length > 0

        when: 'COMMAND COUNT still delegates and returns the registry size'
        reply = cGroup.execute('command count')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == CommandRegistry.size()
    }

    def 'test copy'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def cGroup = new CGroup(null, null, null)
        cGroup.byPassGetSet = inMemoryGetSet
        cGroup.from(BaseCommand.mockAGroup())

        when:
        def reply = cGroup.execute('copy a b')
        then:
        reply == IntegerReply.REPLY_0

        when:
        def cv = Mock.prepareCompressedValueList(1)[0]
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = cGroup.execute('copy a b')
        then:
        reply == IntegerReply.REPLY_1

        when: 'same-worker copy onto an existing destination without REPLACE returns 0'
        reply = cGroup.execute('copy a b')
        then:
        reply == IntegerReply.REPLY_0

        when: 'typo option replace_ is a syntax error (used to be silently ignored)'
        reply = cGroup.execute('copy a b replace_')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = cGroup.execute('copy a b replace')
        then:
        reply == IntegerReply.REPLY_1

        when: 'unknown option is a syntax error (Redis rejects, Velo used to silently ignore)'
        reply = cGroup.execute('copy a b replce')
        then:
        reply == ErrorReply.SYNTAX

        when: 'trailing garbage after REPLACE is a syntax error'
        reply = cGroup.execute('copy a b replace whatever')
        then:
        reply == ErrorReply.SYNTAX

        when: 'dangling DB without a value is a syntax error'
        reply = cGroup.execute('copy a b db')
        then:
        reply == ErrorReply.SYNTAX

        when: 'non-numeric DB value is not integer'
        reply = cGroup.execute('copy a b db nonsense')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when: 'nonzero DB is out of range (Velo is single-db)'
        reply = cGroup.execute('copy a b db 5')
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message == 'DB index is out of range'

        when: 'DB 0 is accepted and performs the copy'
        inMemoryGetSet.remove(slot, 'b')
        reply = cGroup.execute('copy a b db 0')
        then:
        reply == IntegerReply.REPLY_1

        when: 'copy onto the same key is rejected (Redis: source and destination objects are the same)'
        reply = cGroup.execute('copy a a')
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message == 'source and destination objects are the same'

        when: 'same-key copy with REPLACE is also rejected'
        reply = cGroup.execute('copy a a replace')
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message == 'source and destination objects are the same'

        when: 'same-key copy with a garbage option is a syntax error first (Redis parses options first)'
        reply = cGroup.execute('copy a a garbage')
        then:
        reply == ErrorReply.SYNTAX

        when:
        def eventloop = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        eventloop.keepAlive(true)
        Thread.start {
            eventloop.run()
        }
        LocalPersist.instance.addOneSlot(slot, eventloop)
        def eventloopCurrent = Eventloop.builder()
                .withCurrentThread()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        cGroup.crossRequestWorker = true
        reply = cGroup.execute('copy a b replace')
        eventloopCurrent.run()
        then:
        reply instanceof AsyncReply
        (reply as AsyncReply).future.get(3, TimeUnit.SECONDS) == IntegerReply.REPLY_1

        when:
        inMemoryGetSet.remove(slot, 'b')
        reply = cGroup.execute('copy a b replace')
        then:
        reply instanceof AsyncReply
        (reply as AsyncReply).future.get(3, TimeUnit.SECONDS) == IntegerReply.REPLY_1

        when: 'cross-worker copy without options when dst exists returns async 0'
        reply = cGroup.execute('copy a b')
        then:
        reply instanceof AsyncReply
        (reply as AsyncReply).future.get(3, TimeUnit.SECONDS) == IntegerReply.REPLY_0

        when: 'cross-worker copy completes the async reply even when the dst worker throws'
        def throwCGroup = new ThrowOnDstCGroup(null, null, null)
        // The cross-worker COPY lambda now reads/writes through ShardStorage, which under byPass
        // delegates to the store — so the dst-failure injection moves to the store. The contract is
        // unchanged: a dst-side throw must complete the async reply exceptionally, not hang.
        throwCGroup.byPassGetSet = new ThrowingByPassGetSet(inMemoryGetSet, 'b', new CannotReadException())
        throwCGroup.from(BaseCommand.mockAGroup())
        throwCGroup.crossRequestWorker = true
        reply = throwCGroup.execute('copy a b')
        then:
        reply instanceof AsyncReply
        // before 73.1 the exception was swallowed by the dst eventloop and the
        // reply never completed — the client connection hung forever
        def hangDeadline = System.currentTimeMillis() + 3000
        while (!(reply as AsyncReply).isDone() && System.currentTimeMillis() < hangDeadline) {
            Thread.sleep(20)
        }
        (reply as AsyncReply).isDone()
        (reply as AsyncReply).future.isCompletedExceptionally()
        // completed exceptionally, with a non-null message so the error reply is not empty
        def captured = new Throwable[1]
        (reply as AsyncReply).future.whenComplete { r, e -> captured[0] = e }
        captured[0] instanceof RuntimeException
        captured[0].message != null

        when: 'cross-worker copy keeps the original message when the exception carries one'
        throwCGroup.byPassGetSet = new ThrowingByPassGetSet(inMemoryGetSet, 'b2', new RuntimeException('boom'))
        reply = throwCGroup.execute('copy a b2')
        then:
        reply instanceof AsyncReply
        def hangDeadline2 = System.currentTimeMillis() + 3000
        while (!(reply as AsyncReply).isDone() && System.currentTimeMillis() < hangDeadline2) {
            Thread.sleep(20)
        }
        (reply as AsyncReply).isDone()
        (reply as AsyncReply).future.isCompletedExceptionally()
        def captured2 = new Throwable[1]
        (reply as AsyncReply).future.whenComplete { r, e -> captured2[0] = e }
        captured2[0].message == 'boom'

        cleanup:
        eventloop.breakEventloop()
    }

    /**
     * A bypass store that throws for one key, the injection seam the migrated cross-worker COPY
     * lambda actually reaches (it calls ShardStorage.exists / setCv, which delegate to the store
     * under byPass). Proves the dst-side failure still completes the async reply exceptionally.
     */
    private static class ThrowingByPassGetSet extends InMemoryGetSet {
        private final InMemoryGetSet delegate
        private final String throwKey
        private final RuntimeException toThrow

        ThrowingByPassGetSet(InMemoryGetSet delegate, String throwKey, RuntimeException toThrow) {
            this.delegate = delegate
            this.throwKey = throwKey
            this.toThrow = toThrow
        }

        @Override
        io.velo.persist.OneSlot.BufOrCompressedValue getBuf(short slot, String key, int bucketIndex, long keyHash) {
            if (throwKey == key) {
                throw toThrow
            }
            return delegate.getBuf(slot, key, bucketIndex, keyHash)
        }

        @Override
        void put(short slot, String key, int bucketIndex, CompressedValue cv) {
            if (throwKey == key) {
                throw toThrow
            }
            delegate.put(slot, key, bucketIndex, cv)
        }

        @Override
        boolean remove(short slot, String key) {
            return delegate.remove(slot, key)
        }
    }

    /**
     * A CGroup whose dst-slot read always fails, used to prove the cross-worker
     * COPY path completes its async promise (with an exception) instead of hanging.
     */
    private static class ThrowOnDstCGroup extends CGroup {
        ThrowOnDstCGroup(String cmd, byte[][] data, ITcpSocket socket) {
            super(cmd, data, socket)
        }

        @Override
        CompressedValue getCv(SlotWithKeyHash s) {
            if ('b' == new String(s.rawKey())) {
                throw new CannotReadException()
            }
            if ('b2' == new String(s.rawKey())) {
                throw new RuntimeException('boom')
            }
            return super.getCv(s)
        }

        // the dst existence check reads metadata via exists(), not getCv()
        @Override
        boolean exists(SlotWithKeyHash s) {
            if ('b' == new String(s.rawKey())) {
                throw new CannotReadException()
            }
            if ('b2' == new String(s.rawKey())) {
                throw new RuntimeException('boom')
            }
            return super.exists(s)
        }
    }

    def 'test c group runs on two bound workers'() {
        given: 'a fresh 2-worker harness'
        def harness = new MultiWorkerTestHarness(2, (short) 4)
        def localPersist = LocalPersist.instance
        harness.assertEverySlotBound()
        def srcKey = harness.keyForWorker(0, 'csrc')
        def dstKey = harness.keyForWorker(1, 'cdst')
        harness.seedString(srcKey, 'v')
        def cGroup = new CGroup(null, null, null)
        cGroup.from(BaseCommand.mockAGroup((byte) 0, (byte) 2, (short) 4))

        when: 'copy writes the destination key on the other worker'
        cGroup.crossRequestWorker = true
        def before = MultiWorkerTestHarness.handoffCount()
        def reply = MultiWorkerTestHarness.awaitReply(
                harness.runOnWorker(0) { cGroup.execute("copy ${srcKey} ${dstKey}") })

        then: 'the reply type and value are exact'
        reply === IntegerReply.REPLY_1
        MultiWorkerTestHarness.integerOf(reply) == 1L

        and: 'a cross-slot SlotHub hand-off really was dispatched'
        MultiWorkerTestHarness.handoffCount() > before

        and: 'the copied value is readable on the worker that owns the destination key'
        harness.readStringOnOwner(dstKey) == 'v'

        and: 'the two slot owners are on pairwise distinct threads'
        harness.owners.collect { it.ownerThreadId() }.toSet().size() == 2

        cleanup:
        harness.stop()
    }
}
