package io.velo.command

import io.activej.eventloop.Eventloop
import io.velo.BaseCommand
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

    def 'test handleReplRequest hello snapshot fetch bye and errors'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)
        oneSlot.dynConfig.setBinlogOn(false)
        def bucketsPerSlot = ConfForSlot.global.confBucket.bucketsPerSlot

        def socket = SocketInspectorTest.mockTcpSocket()
        def xGroup = new XGroup(null, null, socket)
        xGroup.from(BaseCommand.mockAGroup())

        long sessionId = 777L

        when: 'null request returns empty reply'
        def reply = xGroup.handleReplRequest(null)
        then:
        reply == Repl.emptyReply()

        when: 'uninitialized slot returns NOT_SERVING error'
        def badSlotBytes = new ReplPayloads.HelloPayload((short) 1, bucketsPerSlot, '127.0.0.1:6380', 0L, 0L).encode()
        reply = xGroup.handleReplRequest(new ReplRequest(sessionId, (short) 9, ReplMessageType.HELLO, badSlotBytes, badSlotBytes.length))
        then:
        reply instanceof Repl.ReplReply
        (reply as Repl.ReplReply).isMessageType(ReplMessageType.ERROR)
        ((reply as Repl.ReplReply).content() as ReplPayloads.ErrorPayload).code() == ReplErrorCode.NOT_SERVING

        when: 'unsupported server-side message type returns INTERNAL error'
        reply = xGroup.handleReplRequest(new ReplRequest(sessionId, slot, ReplMessageType.HI, new byte[0], 0))
        then:
        reply instanceof Repl.ReplReply
        (reply as Repl.ReplReply).isMessageType(ReplMessageType.ERROR)
        ((reply as Repl.ReplReply).content() as ReplPayloads.ErrorPayload).code() == ReplErrorCode.INTERNAL

        when: 'malformed payload returns INCOMPATIBLE error'
        reply = xGroup.handleReplRequest(new ReplRequest(sessionId, slot, ReplMessageType.HELLO, [1, 2] as byte[], 2))
        then:
        reply instanceof Repl.ReplReply
        (reply as Repl.ReplReply).isMessageType(ReplMessageType.ERROR)
        ((reply as Repl.ReplReply).content() as ReplPayloads.ErrorPayload).code() == ReplErrorCode.INCOMPATIBLE

        when: 'HELLO auto-enables binlogOn, stamps socket userData, and returns HI (FULL_SNAPSHOT)'
        def helloBytes = new ReplPayloads.HelloPayload((short) 1, bucketsPerSlot, '127.0.0.1:6380', 0L, 0L).encode()
        reply = xGroup.handleReplRequest(new ReplRequest(sessionId, slot, ReplMessageType.HELLO, helloBytes, helloBytes.length))
        def ud = SocketInspector.createUserDataIfNotSet(socket)
        then:
        oneSlot.dynConfig.isBinlogOn()
        reply instanceof Repl.ReplReply
        (reply as Repl.ReplReply).isMessageType(ReplMessageType.HI)
        def hi = (reply as Repl.ReplReply).content() as ReplPayloads.HiPayload
        hi.mode() == ReplPayloads.HiMode.FULL_SNAPSHOT
        ud.downstreamSessionId == sessionId
        ud.downstreamSlot == slot

        when: 'SNAPSHOT_NEXT streams until done'
        def snapReqBytes = new ReplPayloads.SnapshotNextPayload(1024 * 1024).encode()
        ReplPayloads.SnapshotDataPayload snapData = null
        for (int i = 0; i < 10; i++) {
            reply = xGroup.handleReplRequest(
                    new ReplRequest(sessionId, slot, ReplMessageType.SNAPSHOT_NEXT, snapReqBytes, snapReqBytes.length))
            assert reply instanceof Repl.ReplReply
            assert (reply as Repl.ReplReply).isMessageType(ReplMessageType.SNAPSHOT_DATA)
            snapData = (reply as Repl.ReplReply).content() as ReplPayloads.SnapshotDataPayload
            if (snapData.done()) {
                break
            }
        }
        then:
        snapData != null
        snapData.done()

        when: 'FETCH with new binlog records returns synchronous FETCH_BATCH'
        long beforeHead = oneSlot.seqBinlog.headLsn()
        oneSlot.seqBinlog.append(new BinlogPayloadCodec.UpdateSeqPayload(100L, 0L).toRecord())
        def fetchBytes = new ReplPayloads.FetchPayload(beforeHead, 1024 * 1024, 0).encode()
        reply = xGroup.handleReplRequest(new ReplRequest(sessionId, slot, ReplMessageType.FETCH, fetchBytes, fetchBytes.length))
        then:
        reply instanceof Repl.ReplReply
        (reply as Repl.ReplReply).isMessageType(ReplMessageType.FETCH_BATCH)
        def batch = (reply as Repl.ReplReply).content() as ReplPayloads.FetchBatchPayload
        batch.nextLsn() == oneSlot.seqBinlog.headLsn()
        batch.nextLsn() > beforeHead

        when: 'FETCH at headLsn with waitMs > 0 parks as AsyncReply and wakes on notifyNewRecords'
        long caughtUpLsn = oneSlot.seqBinlog.headLsn()
        def longPollBytes = new ReplPayloads.FetchPayload(caughtUpLsn, 1024 * 1024, 2000).encode()
        reply = xGroup.handleReplRequest(new ReplRequest(sessionId, slot, ReplMessageType.FETCH, longPollBytes, longPollBytes.length))
        then:
        reply instanceof AsyncReply
        !(reply as AsyncReply).isDone()

        when: 'append a record wakes parked long-poll fetch automatically'
        oneSlot.seqBinlog.append(new BinlogPayloadCodec.UpdateSeqPayload(200L, 0L).toRecord())
        def asyncResult = (reply as AsyncReply).future.getNow(null)
        then:
        (reply as AsyncReply).isDone()
        asyncResult instanceof Repl.ReplReply
        (asyncResult as Repl.ReplReply).isMessageType(ReplMessageType.FETCH_BATCH)
        ((asyncResult as Repl.ReplReply).content() as ReplPayloads.FetchBatchPayload).nextLsn() == oneSlot.seqBinlog.headLsn()

        when: 'FETCH parked with eventloop timer expires after waitMs'
        def loop = Eventloop.builder().withIdleInterval(Duration.ofMillis(20)).build()
        loop.keepAlive(true)
        def started = new CountDownLatch(1)
        Thread.start {
            started.countDown()
            loop.run()
        }
        assert started.await(2, TimeUnit.SECONDS)
        oneSlot.slotWorkerEventloop = loop
        long headNow = oneSlot.seqBinlog.headLsn()
        def timeoutFetchBytes = new ReplPayloads.FetchPayload(headNow, 1024 * 1024, 50).encode()
        def parkedReplyRef = new AsyncReply[1]
        def parkedLatch = new CountDownLatch(1)
        loop.execute {
            localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
            parkedReplyRef[0] = xGroup.handleReplRequest(
                    new ReplRequest(sessionId, slot, ReplMessageType.FETCH, timeoutFetchBytes, timeoutFetchBytes.length)) as AsyncReply
            parkedLatch.countDown()
        }
        assert parkedLatch.await(2, TimeUnit.SECONDS)
        def parkedResult = parkedReplyRef[0].future.get(2, TimeUnit.SECONDS)
        then:
        parkedReplyRef[0].isDone()
        parkedResult instanceof Repl.ReplReply
        (parkedResult as Repl.ReplReply).isMessageType(ReplMessageType.FETCH_BATCH)

        when: 'BYE clears socket downstream binding and returns BYE_ACK'
        loop.breakEventloop()
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        oneSlot.slotWorkerEventloop = null
        reply = xGroup.handleReplRequest(new ReplRequest(sessionId, slot, ReplMessageType.BYE, new byte[0], 0))
        then:
        reply instanceof Repl.ReplReply
        (reply as Repl.ReplReply).isMessageType(ReplMessageType.BYE_ACK)
        ud.downstreamSessionId == 0L
        ud.downstreamSlot == (short) -1
        oneSlot.downstreamRegistry.sessionCount() == 0

        when: 'deferred FETCH error unwraps CompletionException and falls back to simple class name on null message'
        def origRegistry = oneSlot.downstreamRegistry
        def failedFutureHolder = new CompletableFuture<DownstreamRegistry.WireReply>[1]
        oneSlot.setDownstreamRegistry(new DownstreamRegistry(oneSlot, oneSlot.seqBinlog) {
            @Override
            DownstreamRegistry.HandleResult handleFetch(long sid, ReplPayloads.FetchPayload req,
                                                        DownstreamRegistry.TimerScheduler scheduler) {
                return new DownstreamRegistry.DeferredResult(failedFutureHolder[0])
            }
        })
        def errFetchBytes = new ReplPayloads.FetchPayload(0L, 1024, 50).encode()
        failedFutureHolder[0] = CompletableFuture.failedFuture(new CompletionException(new IllegalStateException('fetch boom')))
        def wrappedErrReply = (xGroup.handleReplRequest(
                new ReplRequest(sessionId, slot, ReplMessageType.FETCH, errFetchBytes, errFetchBytes.length)) as AsyncReply)
                .future.get(2, TimeUnit.SECONDS) as Repl.ReplReply
        failedFutureHolder[0] = CompletableFuture.failedFuture(new IllegalStateException())
        def nullMsgErrReply = (xGroup.handleReplRequest(
                new ReplRequest(sessionId, slot, ReplMessageType.FETCH, errFetchBytes, errFetchBytes.length)) as AsyncReply)
                .future.get(2, TimeUnit.SECONDS) as Repl.ReplReply
        oneSlot.setDownstreamRegistry(origRegistry)
        then:
        wrappedErrReply.isMessageType(ReplMessageType.ERROR)
        (wrappedErrReply.content() as ReplPayloads.ErrorPayload).code() == ReplErrorCode.INTERNAL
        (wrappedErrReply.content() as ReplPayloads.ErrorPayload).message() == 'fetch boom'
        nullMsgErrReply.isMessageType(ReplMessageType.ERROR)
        (nullMsgErrReply.content() as ReplPayloads.ErrorPayload).code() == ReplErrorCode.INTERNAL
        (nullMsgErrReply.content() as ReplPayloads.ErrorPayload).message() == 'IllegalStateException'

        cleanup:
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }
}
