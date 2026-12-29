package io.velo.command

import io.activej.eventloop.Eventloop
import spock.lang.Specification

import java.nio.channels.SocketChannel
import java.net.InetSocketAddress
import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException

import io.velo.BaseCommand
import io.velo.ConfForSlot
import io.velo.SocketInspector
import io.activej.net.socket.tcp.TcpSocket
import io.velo.VeloUserDataInSocket
import io.velo.mock.InMemoryGetSet
import io.velo.persist.Consts
import io.velo.persist.LocalPersist
import io.velo.persist.LocalPersistTest
import io.velo.repl.v2.BinlogPayloadCodec
import io.velo.repl.v2.DownstreamRegistry
import io.velo.repl.v2.ReplPayloads
import io.velo.repl.v2.RoleController
import io.velo.reply.AsyncReply
import io.velo.reply.CommandResult
import io.velo.reply.IntegerReply
import io.velo.reply.Reply

/**
 * Bug 101 stage 5 re-review probes (AI agent 2) for the 101.2 fix. TEMPORARY — archived next to the evidence log.
 * Fixture copied from WGroupTest (real WGroup + real DownstreamRegistry + real SeqBinlog on a 1- or 2-slot LocalPersist).
 */
class Bug101RereviewWaitProbeTempSpec extends Specification {
    static final short slot = 0

    private static TcpSocket mockTcpSocket() {
        TcpSocket.wrapChannel(null, SocketChannel.open(), new InetSocketAddress('localhost', 46379), null)
    }

    private static Reply awaitReply(CommandResult reply, long timeoutMs = 2000L) {
        if (reply instanceof AsyncReply) {
            return ((AsyncReply) reply).future.get(timeoutMs, TimeUnit.MILLISECONDS)
        }
        return reply as Reply
    }

    def 'probe W1: once a written slot is released, every later WAIT of the same connection answers 0'() {
        given: 'two slots, one replica caught up on both; the client wrote on both'
        TcpSocket socket = mockTcpSocket()
        WGroup wGroup = new WGroup(null, null, socket)
        wGroup.from(BaseCommand.mockAGroup())
        InMemoryGetSet inMemoryGetSet = new InMemoryGetSet()
        wGroup.setByPassGetSet(inMemoryGetSet)

        LocalPersistTest.prepareLocalPersist((byte) 1, (short) 2)
        LocalPersist localPersist = LocalPersist.instance
        def oneSlot0 = localPersist.oneSlot((short) 0)
        def oneSlot1 = localPersist.oneSlot((short) 1)
        int bucketsPerSlot = ConfForSlot.global.confBucket.bucketsPerSlot

        Eventloop eventloop = Eventloop.builder().withIdleInterval(Duration.ofMillis(20)).build()
        eventloop.keepAlive(true)
        CountDownLatch started = new CountDownLatch(1)
        Thread.start {
            started.countDown()
            eventloop.run()
        }
        assert started.await(2, TimeUnit.SECONDS)
        Thread.sleep(50)
        localPersist.fixSlotThreadId((short) 0, eventloop.eventloopThread.threadId())
        localPersist.fixSlotThreadId((short) 1, eventloop.eventloopThread.threadId())
        oneSlot0.slotWorkerEventloop = eventloop
        oneSlot1.slotWorkerEventloop = eventloop
        def runOnLoop = { Runnable task ->
            CountDownLatch latch = new CountDownLatch(1)
            eventloop.execute {
                try {
                    task.run()
                } finally {
                    latch.countDown()
                }
            }
            assert latch.await(2, TimeUnit.SECONDS)
        }
        oneSlot0.dynConfig.setBinlogOn(true)
        oneSlot1.dynConfig.setBinlogOn(true)
        VeloUserDataInSocket userData = SocketInspector.createUserDataIfNotSet(socket)
        DownstreamRegistry.TimerScheduler noOpTimer = { long d, Runnable r -> ({ -> } as DownstreamRegistry.Cancellable) }

        long lsn0 = oneSlot0.seqBinlog.append(new BinlogPayloadCodec.UpdateSeqPayload(1L, 0L).toRecord())
        long lsn1 = oneSlot1.seqBinlog.append(new BinlogPayloadCodec.UpdateSeqPayload(2L, 0L).toRecord())
        runOnLoop {
            oneSlot0.downstreamRegistry.handleHello(1L,
                    new ReplPayloads.HelloPayload((short) 2, bucketsPerSlot, '127.0.0.1:6380', oneSlot0.seqBinlog.replId(), lsn0))
            oneSlot1.downstreamRegistry.handleHello(2L,
                    new ReplPayloads.HelloPayload((short) 2, bucketsPerSlot, '127.0.0.1:6380', oneSlot1.seqBinlog.replId(), lsn1))
        }

        when: 'the client writes on both slots and slot 1 is then released (cluster slot migration out)'
        userData.recordLastLsn((short) 1, lsn1)
        userData.recordLastLsn((short) 0, lsn0)
        runOnLoop { localPersist.releaseOneSlot((short) 1) }
        Reply firstWait = awaitReply(wGroup.execute('wait 1 100'))

        then: 'the first WAIT answers 0 — the pre-existing rule for a released slot'
        firstWait == IntegerReply.REPLY_0

        when: 'the client keeps working on the live slot only: a new write on slot 0, acknowledged by the replica, then WAIT — nothing re-records slot 1'
        long lsn0b = oneSlot0.seqBinlog.append(new BinlogPayloadCodec.UpdateSeqPayload(3L, 0L).toRecord())
        runOnLoop {
            oneSlot0.downstreamRegistry.handleFetch(1L, new ReplPayloads.FetchPayload(lsn0b, 1024, 0), noOpTimer)
        }
        userData.recordLastLsn((short) 0, lsn0b)
        Reply secondWait = awaitReply(wGroup.execute('wait 1 100'))
        Reply thirdWait = awaitReply(wGroup.execute('wait 1 100'))
        Map<Short, Long> retained = new LinkedHashMap<Short, Long>()
        retained.put((Short) 0, Long.valueOf(lsn0b))
        retained.put((Short) 1, Long.valueOf(lsn1))
        Map<Short, Long> tableAfter = userData.getLastLsnBySlot()

        then: 'at HEAD every later WAIT of this connection still answers 0 although the live slot is caught up'
        secondWait == IntegerReply.REPLY_0
        thirdWait == IntegerReply.REPLY_0
        tableAfter == retained

        when: 'the table is cleared the way the pre-fix net worker did after every WAIT reply (MultiWorkerServer.clearWaitTableIfWait)'
        userData.clearLastLsnBySlot()
        userData.recordLastLsn((short) 0, lsn0b)
        Reply afterClear = awaitReply(wGroup.execute('wait 1 100'))

        then: 'and the very same WAIT answers 1'
        println "[probeW1] released slot 1: first WAIT=${((IntegerReply) firstWait).integer}, later WAITs on the caught-up slot 0 = ${((IntegerReply) secondWait).integer}, ${((IntegerReply) thirdWait).integer} (table=$tableAfter); after the pre-fix clear: ${((IntegerReply) afterClear).integer}"
        (afterClear as IntegerReply).integer == 1L

        cleanup:
        RoleController.resetForTest()
        eventloop.breakEventloop()
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'probe W2: an attribution applied after a rebase is bound to the NEW replId with the OLD-stream LSN'() {
        given: 'one slot, binlog on, the client made a write under replId R1 with a high LSN'
        TcpSocket socket = mockTcpSocket()
        WGroup wGroup = new WGroup(null, null, socket)
        wGroup.from(BaseCommand.mockAGroup())
        wGroup.setByPassGetSet(new InMemoryGetSet())

        LocalPersistTest.prepareLocalPersist()
        LocalPersist localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)
        int bucketsPerSlot = ConfForSlot.global.confBucket.bucketsPerSlot
        oneSlot.dynConfig.setBinlogOn(true)
        long oldHighLsn = 0L
        20.times { int i ->
            oldHighLsn = oneSlot.seqBinlog.append(new BinlogPayloadCodec.UpdateSeqPayload(100L + i, 0L).toRecord())
        }
        long r1 = oneSlot.seqBinlog.replId()

        Eventloop eventloop = Eventloop.builder().withIdleInterval(Duration.ofMillis(20)).build()
        eventloop.keepAlive(true)
        CountDownLatch started = new CountDownLatch(1)
        Thread.start {
            started.countDown()
            eventloop.run()
        }
        assert started.await(2, TimeUnit.SECONDS)
        Thread.sleep(50)
        localPersist.fixSlotThreadId(slot, eventloop.eventloopThread.threadId())
        oneSlot.slotWorkerEventloop = eventloop
        def runOnLoop = { Runnable task ->
            CountDownLatch latch = new CountDownLatch(1)
            eventloop.execute {
                try {
                    task.run()
                } finally {
                    latch.countDown()
                }
            }
            assert latch.await(2, TimeUnit.SECONDS)
        }
        DownstreamRegistry.TimerScheduler noOpTimer = { long d, Runnable r -> ({ -> } as DownstreamRegistry.Cancellable) }
        VeloUserDataInSocket userData = SocketInspector.createUserDataIfNotSet(socket)

        when: 'the slot is rebased BEFORE the net worker applies the attribution of that write (reply still in flight); the net worker reads the replId at attribution time'
        long r2 = r1 + 777L
        oneSlot.seqBinlog.rebase(r2)
        long boundAtHead = SocketInspector.currentSlotReplId(slot)
        userData.clearLastLsnBySlot()
        userData.recordLastLsn(slot, boundAtHead, oldHighLsn)
        Map<Short, VeloUserDataInSocket.SlotLsn> entryAtHead = userData.getLastSlotLsnBySlot()

        then: 'the entry carries the new replId with the old-stream LSN, so the superseded-replId guard does not skip it'
        boundAtHead == r2
        entryAtHead == [(slot): new VeloUserDataInSocket.SlotLsn(r2, oldHighLsn)] as Map
        println "[probeW2] write under R1=$r1 lsn=$oldHighLsn; rebase -> R2=$r2; replId read by the net worker at attribution time=$boundAtHead; entry=$entryAtHead"

        when: 'a replica is caught up on the new stream (acked the highest new-stream LSN) and the client retries WAIT'
        long newTop = oneSlot.seqBinlog.append(new BinlogPayloadCodec.UpdateSeqPayload(500L, 0L).toRecord())
        runOnLoop {
            oneSlot.downstreamRegistry.handleHello(7L,
                    new ReplPayloads.HelloPayload((short) 1, bucketsPerSlot, '127.0.0.1:6399', r2, newTop))
            oneSlot.downstreamRegistry.handleFetch(7L, new ReplPayloads.FetchPayload(newTop, 1024, 0), noOpTimer)
        }
        assert newTop < oldHighLsn
        CommandResult staleWait = wGroup.execute('wait 1 100')
        boolean staleSatisfiedAtOnce = !(staleWait instanceof AsyncReply) || ((AsyncReply) staleWait).isDone()

        then: 'the WAIT is evaluated against oldHighLsn on the new stream: not satisfied (false negative / stall), never a false 1'
        !staleSatisfiedAtOnce
        println "[probeW2] replica on R2 acked newTop=$newTop (< oldHighLsn=$oldHighLsn); WAIT for the misbound entry satisfied at once: $staleSatisfiedAtOnce (AsyncReply pending; fixture timer is a no-op)"

        when: 'the client then writes under R2 with a low LSN and the replica acks it; Math::max keeps the stale high LSN'
        long newLow = oneSlot.seqBinlog.append(new BinlogPayloadCodec.UpdateSeqPayload(600L, 0L).toRecord())
        userData.recordLastLsn(slot, SocketInspector.currentSlotReplId(slot), newLow)
        runOnLoop {
            oneSlot.downstreamRegistry.handleFetch(7L, new ReplPayloads.FetchPayload(newLow, 1024, 0), noOpTimer)
        }
        CommandResult clampedWait = wGroup.execute('wait 1 100')

        then: 'the entry is clamped to oldHighLsn, so even the acknowledged new write does not satisfy WAIT'
        userData.getLastLsnBySlot() == [(slot): oldHighLsn] as Map
        clampedWait instanceof AsyncReply && !((AsyncReply) clampedWait).isDone()
        println "[probeW2] new write under R2 lsn=$newLow acked by the replica; table still ${userData.getLastLsnBySlot()}; WAIT satisfied: ${((AsyncReply) clampedWait).isDone()}"

        when: 'the faithful binding (replId captured on the slot worker at write time) is used instead'
        userData.clearLastLsnBySlot()
        userData.recordLastLsn(slot, r1, oldHighLsn)
        Reply faithful = awaitReply(wGroup.execute('wait 1 100'))

        then: 'the entry is superseded, WAIT falls back to the no-writes rule and answers the online replica count at once'
        println "[probeW2] faithful binding (R1, $oldHighLsn): superseded -> WAIT answers ${((IntegerReply) faithful).integer} at once"
        (faithful as IntegerReply).integer == 1L

        cleanup:
        RoleController.resetForTest()
        eventloop.breakEventloop()
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'probe W3: an acknowledgement from a session on the OLD stream never satisfies WAIT'() {
        given: 'one slot, binlog on; a replica handshook under R1 and acked a high LSN'
        TcpSocket socket = mockTcpSocket()
        WGroup wGroup = new WGroup(null, null, socket)
        wGroup.from(BaseCommand.mockAGroup())
        wGroup.setByPassGetSet(new InMemoryGetSet())

        LocalPersistTest.prepareLocalPersist()
        LocalPersist localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)
        int bucketsPerSlot = ConfForSlot.global.confBucket.bucketsPerSlot
        oneSlot.dynConfig.setBinlogOn(true)
        long oldHighLsn = 0L
        20.times { int i ->
            oldHighLsn = oneSlot.seqBinlog.append(new BinlogPayloadCodec.UpdateSeqPayload(100L + i, 0L).toRecord())
        }
        long r1 = oneSlot.seqBinlog.replId()

        Eventloop eventloop = Eventloop.builder().withIdleInterval(Duration.ofMillis(20)).build()
        eventloop.keepAlive(true)
        CountDownLatch started = new CountDownLatch(1)
        Thread.start {
            started.countDown()
            eventloop.run()
        }
        assert started.await(2, TimeUnit.SECONDS)
        Thread.sleep(50)
        localPersist.fixSlotThreadId(slot, eventloop.eventloopThread.threadId())
        oneSlot.slotWorkerEventloop = eventloop
        def runOnLoop = { Runnable task ->
            CountDownLatch latch = new CountDownLatch(1)
            eventloop.execute {
                try {
                    task.run()
                } finally {
                    latch.countDown()
                }
            }
            assert latch.await(2, TimeUnit.SECONDS)
        }
        DownstreamRegistry.TimerScheduler noOpTimer = { long d, Runnable r -> ({ -> } as DownstreamRegistry.Cancellable) }
        VeloUserDataInSocket userData = SocketInspector.createUserDataIfNotSet(socket)
        runOnLoop {
            oneSlot.downstreamRegistry.handleHello(8L,
                    new ReplPayloads.HelloPayload((short) 1, bucketsPerSlot, '127.0.0.1:6381', r1, oldHighLsn))
        }

        when: 'the slot rebases and the client (misbound or not) waits for an LSN that only the old-stream session has acknowledged'
        oneSlot.seqBinlog.rebase(r1 + 1L)
        userData.clearLastLsnBySlot()
        userData.recordLastLsn(slot, SocketInspector.currentSlotReplId(slot), oldHighLsn)
        CommandResult waitReply = wGroup.execute('wait 1 0')
        Thread.sleep(60)
        boolean satisfied = !(waitReply instanceof AsyncReply) || ((AsyncReply) waitReply).isDone()

        then: 'not satisfied: replicasAtOrAbove excludes the session whose replId differs from the current one'
        println "[probeW3] old-stream session acked $oldHighLsn under R1; after rebase the WAIT for that LSN is satisfied: $satisfied"
        !satisfied

        cleanup:
        RoleController.resetForTest()
        eventloop.breakEventloop()
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }
}
