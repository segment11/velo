package io.velo.command

import io.activej.config.Config
import io.activej.eventloop.Eventloop
import io.velo.BaseCommand
import io.velo.RequestHandler
import io.velo.decode.Request
import io.velo.ConfForSlot
import io.velo.SocketInspector
import io.velo.SocketInspectorTest
import io.velo.persist.Consts
import io.velo.persist.LocalPersist
import io.velo.persist.LocalPersistTest
import io.velo.repl.Repl
import io.velo.repl.ReplRequest
import io.velo.repl.v2.BinlogPayloadCodec
import io.velo.repl.v2.DownstreamRegistry
import io.velo.repl.v2.ReplErrorCode
import io.velo.repl.v2.ReplMessageType
import io.velo.repl.v2.ReplPayloads
import io.velo.reply.AsyncReply
import io.velo.reply.BulkReply
import io.velo.reply.ErrorReply
import io.velo.reply.NilReply
import spock.lang.Specification

import java.time.Duration
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletionException
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

class XGroupTest extends Specification {
    final short slot = 0

    def 'test the request constructor attaches the request the repl dispatch built'() {
        given: 'a request with the two fields the constructor copies by hand'
        def handler = new RequestHandler((byte) 0, (byte) 1, (short) 1, null, Config.create())
        def request = new Request(['x-repl', 'slot'].collect { it.bytes } as byte[][], false, false)
        request.setSlotWithKeyHashList(new ArrayList<BaseCommand.SlotWithKeyHash>())
        request.setCrossRequestWorker(true)

        when: 'the 5-arg constructor the X-REPL dispatch uses runs, then a write is recorded'
        def xGroup = new XGroup(Request.REPL_AS_CMD, null, null, handler, request)
        xGroup.recordWrite((short) 0, 5L)

        then: 'the attribution reaches the request built for it — the delegating 1-arg init must not have nulled it'
        request.writeLsn() == 5L
        and: 'the two hand-copied fields came along'
        request.slotWithKeyHashList.isEmpty()
        request.isCrossRequestWorker()
    }

    def 'test parse slot and admin handle'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)
        def bucketsPerSlot = ConfForSlot.global.confBucket.bucketsPerSlot

        def xGroup = new XGroup(null, null, null)
        xGroup.from(BaseCommand.mockAGroup())

        expect: 'parseSlots handles invalid and valid slot queries'
        xGroup.parseSlots('x_repl', ['x_repl'.bytes] as byte[][], 4).isEmpty()
        xGroup.parseSlots('x_repl', ['x_repl'.bytes, 'other'.bytes] as byte[][], 4).isEmpty()
        xGroup.parseSlots('x_repl', ['x_repl'.bytes, 'slot'.bytes, '0'.bytes] as byte[][], 4).isEmpty()
        xGroup.parseSlots('x_repl', ['x_repl'.bytes, 'slot'.bytes, 'nan'.bytes, 'sub'.bytes] as byte[][], 4).isEmpty()
        xGroup.parseSlots('x_repl', ['x_repl'.bytes, 'slot'.bytes, '-1'.bytes, 'sub'.bytes] as byte[][], 4).isEmpty()
        xGroup.parseSlots('x_repl', ['x_repl'.bytes, 'slot'.bytes, '5'.bytes, 'sub'.bytes] as byte[][], 4).first().slot() == (short) 1
        xGroup.parseSlots('x_repl', ['x_repl'.bytes, 'slot'.bytes, '0'.bytes, 'sub'.bytes] as byte[][], 4).first().slot() == (short) 0

        when: 'unknown command name'
        def reply = xGroup.execute('xother')
        then:
        reply == ErrorReply.UNKNOWN_COMMAND('xother')

        when: 'x_repl with no subcommand'
        reply = xGroup.execute('x_repl')
        then:
        reply == NilReply.INSTANCE

        when: 'x_repl x_conf_for_slot returns JSON metadata'
        reply = xGroup.execute('x_repl ' + XGroup.X_CONF_FOR_SLOT_AS_SUB_CMD)
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString().contains('slotNumber')

        when: 'x_repl missing slot syntax'
        reply = xGroup.execute('x_repl slot 0')
        then:
        reply == ErrorReply.SYNTAX

        when: 'x_get_first_slave_listen_address when no downstream sessions exist'
        reply = xGroup.execute('x_repl slot 0 ' + XGroup.X_GET_FIRST_SLAVE_LISTEN_ADDRESS_AS_SUB_CMD)
        then:
        reply == NilReply.INSTANCE

        when: 'x_get_first_slave_listen_address when a downstream session is registered'
        oneSlot.downstreamRegistry.handleHello(11L,
                new ReplPayloads.HelloPayload((short) 1, bucketsPerSlot, '10.0.0.2:7380', 0L, 0L))
        reply = xGroup.execute('x_repl slot 0 ' + XGroup.X_GET_FIRST_SLAVE_LISTEN_ADDRESS_AS_SUB_CMD)
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString() == '10.0.0.2:7380'

        when: 'unknown subCmd2 returns NilReply'
        reply = xGroup.execute('x_repl slot 0 unknown_sub')
        then:
        reply == NilReply.INSTANCE

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

}
