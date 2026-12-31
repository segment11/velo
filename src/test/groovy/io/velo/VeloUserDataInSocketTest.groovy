package io.velo

import java.lang.reflect.Modifier

import spock.lang.Specification

import io.velo.persist.BigStringFiles
import io.velo.persist.OneSlot
import io.velo.repl.v2.BigStringStaging
import io.velo.repl.v2.DownstreamRegistry
import io.velo.repl.v2.UpstreamSession
import io.velo.repl.v2.UpstreamTransport

class VeloUserDataInSocketTest extends Specification {
    def 'test base'() {
        given:
        def tempDir = File.createTempDir('velo-ud-', '')
        def dummySlot = new OneSlot((short) 0)
        def upstream = new UpstreamSession(
                dummySlot, (short) 1, '127.0.0.1', 6379, '127.0.0.1:6380',
                Stub(UpstreamTransport), Stub(UpstreamSession.CheckpointStore),
                { long d, Runnable r -> ({ -> } as DownstreamRegistry.Cancellable) } as DownstreamRegistry.TimerScheduler,
                1L, DictMap.instance, null, null,
                UpstreamSession.DEFAULT_SNAPSHOT_MAX_BYTES,
                UpstreamSession.DEFAULT_FETCH_MAX_BYTES,
                UpstreamSession.DEFAULT_FETCH_WAIT_MS,
                UpstreamSession.DEFAULT_FETCH_TIMEOUT_GRACE_MS,
                UpstreamSession.DEFAULT_CATCH_UP_LAG_BYTES,
                new BigStringStaging(new BigStringFiles((short) 0, tempDir)))

        def one = new VeloUserDataInSocket()
        def two = new VeloUserDataInSocket(upstream)

        expect:
        one.connectedTimeMillis > 0L
        one.lastSendCommandTimeMillis > 0L
        one.lastSendCommand == null
        one.sendCommandCount == 0L
        one.getLastLsnBySlot().isEmpty()
        one.getLastLsnBySlot() == [:]
        one.netInBytesLength == 0L
        one.netOutBytesLength == 0L
        one.authUser == null
        !one.isResp3
        one.libName == null
        one.libVer == null
        !one.isConnectionReadonly
        one.replyMode == VeloUserDataInSocket.ReplyMode.on
        one.lastScanAssignCursor == 0
        one.beginScanSeq == 0
        one.upstreamSessionInTcpClient == null
        two.upstreamSessionInTcpClient.is(upstream)
        one.downstreamSessionId == 0L
        one.downstreamSlot == (short) -1

        VeloUserDataInSocket.ReplyMode.from('on') == VeloUserDataInSocket.ReplyMode.on
        VeloUserDataInSocket.ReplyMode.from('off') == VeloUserDataInSocket.ReplyMode.off
        VeloUserDataInSocket.ReplyMode.from('skip') == VeloUserDataInSocket.ReplyMode.skip

        // ----- new monotonic clientId field (stamped by SocketInspector.onConnect) -----
        one.clientId == 0L
        one.getClientId() == 0L

        // ----- new getConnectedTimeMillis() (used by CLIENT KILL MAXAGE) -----
        def before = System.currentTimeMillis()
        def fresh = new VeloUserDataInSocket()
        def after = System.currentTimeMillis()
        fresh.getConnectedTimeMillis() >= before
        fresh.getConnectedTimeMillis() <= after

        when:
        one.replyMode = VeloUserDataInSocket.ReplyMode.off
        one.lastScanAssignCursor = 1
        one.beginScanSeq = 1
        one.clientName = 'xxx'
        one.libName = 'Jedis'
        one.libVer = '4.3'
        one.setClientId(42L)
        one.setDownstreamSessionId(99L)
        one.setDownstreamSlot((short) 2)
        then:
        one.replyMode == VeloUserDataInSocket.ReplyMode.off
        one.lastScanAssignCursor == 1
        one.beginScanSeq == 1
        one.clientName == 'xxx'
        one.libName == 'Jedis'
        one.libVer == '4.3'
        one.getClientId() == 42L
        one.clientId == 42L
        one.getDownstreamSessionId() == 99L
        one.getDownstreamSlot() == (short) 2

        cleanup:
        tempDir.deleteDir()
    }

    def 'test cross thread mutable fields are volatile and connected time millis is final'() {
        expect:
        Modifier.isFinal(VeloUserDataInSocket.getDeclaredField('connectedTimeMillis').modifiers)
        [
                'clientId',
                'lastSendCommandTimeMillis',
                'lastSendCommand',
                'sendCommandCount',
                'netInBytesLength',
                'netOutBytesLength',
                'authUser',
                'isResp3',
                'libName',
                'libVer',
                'isConnectionReadonly',
                'closeAfterReply',
                'replyMode',
                'lastScanAssignCursor',
                'beginScanSeq',
                'clientName',
                'upstreamSessionInTcpClient',
                'downstreamSessionId',
                'downstreamSlot',
                'netWorkerEventloop'
        ].every { String name ->
            Modifier.isVolatile(VeloUserDataInSocket.getDeclaredField(name).modifiers)
        }

        and: 'the per slot write table of WAIT is a concurrent map, written by several slot workers'
        Modifier.isFinal(VeloUserDataInSocket.getDeclaredField('lastLsnBySlot').modifiers)
        VeloUserDataInSocket.getDeclaredField('lastLsnBySlot').getType() == java.util.concurrent.ConcurrentHashMap
    }

    def 'test record last lsn binds repl id and replaces on rebase'() {
        given:
        def ud = new VeloUserDataInSocket()
        short slot0 = 0

        when: 'recording LSNs under the same replId keeps the maximum'
        ud.recordLastLsn(slot0, 101L, 500L)
        ud.recordLastLsn(slot0, 101L, 300L)
        ud.recordLastLsn(slot0, 101L, 700L)

        then:
        ud.getLastLsnBySlot() == [(slot0): 700L]
        ud.getLastSlotLsnBySlot() == [(slot0): new VeloUserDataInSocket.SlotLsn(101L, 700L)]

        when: 'recording a lower LSN under a new replId replaces the stale entry'
        ud.recordLastLsn(slot0, 202L, 40L)

        then:
        ud.getLastLsnBySlot() == [(slot0): 40L]
        ud.getLastSlotLsnBySlot() == [(slot0): new VeloUserDataInSocket.SlotLsn(202L, 40L)]
    }

    def 'test drop last lsn by slot drops only the given slots'() {
        given: 'writes on three slots'
        def ud = new VeloUserDataInSocket()
        short slot0 = 0
        short slot1 = 1
        short slot2 = 2
        ud.recordLastLsn(slot0, 101L, 500L)
        ud.recordLastLsn(slot1, 101L, 300L)
        ud.recordLastLsn(slot2, 101L, 700L)

        when: 'the net worker drops the entry of a slot the WAIT found unsatisfiable'
        ud.dropLastLsnBySlot([slot1])

        then: 'only that entry is gone'
        ud.getLastSlotLsnBySlot() == [(slot0): new VeloUserDataInSocket.SlotLsn(101L, 500L),
                                      (slot2): new VeloUserDataInSocket.SlotLsn(101L, 700L)]

        when: 'a slot without an entry, then an empty collection'
        ud.dropLastLsnBySlot([(short) 9])
        ud.dropLastLsnBySlot([])

        then: 'nothing changes'
        ud.getLastLsnBySlot() == [(slot0): 500L, (slot2): 700L]

        when: 'the client writes again on the dropped slot'
        ud.recordLastLsn(slot1, 101L, 900L)

        then: 'its entry is a fresh one, the others are kept'
        ud.getLastLsnBySlot() == [(slot0): 500L, (slot1): 900L, (slot2): 700L]
    }
}
