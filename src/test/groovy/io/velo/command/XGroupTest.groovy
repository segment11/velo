package io.velo.command

import io.activej.eventloop.Eventloop
import io.netty.buffer.Unpooled
import io.velo.*
import io.velo.mock.InMemoryGetSet
import io.velo.persist.*
import io.velo.repl.*
import io.velo.repl.Repl.ReplReply
import io.velo.repl.content.Hello
import io.velo.repl.content.Hi
import io.velo.repl.content.Ping
import io.velo.repl.content.Pong
import io.velo.repl.incremental.XBigStrings
import io.velo.repl.incremental.XWalV
import io.velo.reply.AsyncReply
import io.velo.reply.BulkReply
import io.velo.reply.ErrorReply
import io.velo.reply.NilReply
import redis.clients.jedis.util.JedisClusterCRC16
import spock.lang.Specification

import java.nio.ByteBuffer
import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

class XGroupTest extends Specification {
    def _XXGroup = new XGroup(null, null, null)

    final short slot = 0
    final short slot1 = 1
    final short slotNumber = 2

    def 'test grouped cv keeps bigger seq'() {
        given:
        HashMap<Short, HashMap<String, CompressedValue>> groupedBySlot = new HashMap<>()
        def key = 'dup-key'
        def older = new CompressedValue()
        older.seq = 10L
        def newer = new CompressedValue()
        newer.seq = 11L

        when:
        XGroup.putGroupedCvIfSeqBigger(groupedBySlot, slot, key, newer)
        XGroup.putGroupedCvIfSeqBigger(groupedBySlot, slot, key, older)

        then:
        groupedBySlot[slot][key].seq == 11L

        when:
        def newest = new CompressedValue()
        newest.seq = 12L
        XGroup.putGroupedCvIfSeqBigger(groupedBySlot, slot, key, newest)

        then:
        groupedBySlot[slot][key].seq == 12L
    }

    def 'test replication target slot uses redis cluster slot when cluster enabled'() {
        given:
        def savedClusterEnabled = ConfForGlobal.clusterEnabled
        def savedSlotNumber = ConfForGlobal.slotNumber
        ConfForGlobal.clusterEnabled = true
        ConfForGlobal.slotNumber = (short) 4

        expect:
        XGroup.targetSlotForReplKey(findKeyForClientSlot(0)) == 0
        XGroup.targetSlotForReplKey(findKeyForClientSlot(4096)) == 1
        XGroup.targetSlotForReplKey(findKeyForClientSlot(8192)) == 2
        XGroup.targetSlotForReplKey(findKeyForClientSlot(12288)) == 3

        cleanup:
        ConfForGlobal.clusterEnabled = savedClusterEnabled
        ConfForGlobal.slotNumber = savedSlotNumber
    }

    def 'test replication target slot honors hash tags in non-cluster mode (bug 95-6)'() {
        given:
        def savedClusterEnabled = ConfForGlobal.clusterEnabled
        def savedSlotNumber = ConfForGlobal.slotNumber
        ConfForGlobal.clusterEnabled = false
        ConfForGlobal.slotNumber = (short) 4

        and: 'find a hash-tagged key whose tag-based slot differs from its full-key hash slot'
        String taggedKey = null
        short expectedSlot = -1
        for (int i = 0; i < 1000; i++) {
            def candidate = "user:{tag${i}}:profile_${i}"
            def sTag = BaseCommand.slot(Wal.keyBytes(candidate), 4).slot()
            def sRaw = BaseCommand.calcSlotByKeyHash(KeyHash.hash(Wal.keyBytes(candidate)), 4)
            if (sTag != sRaw) {
                taggedKey = candidate
                expectedSlot = sTag
                break
            }
        }
        assert taggedKey != null

        expect: 'targetSlotForReplKey matches BaseCommand.slot for both hash-tagged and plain keys'
        XGroup.targetSlotForReplKey(taggedKey) == expectedSlot
        XGroup.targetSlotForReplKey('plain_key_1') == BaseCommand.slot(Wal.keyBytes('plain_key_1'), 4).slot()

        cleanup:
        ConfForGlobal.clusterEnabled = savedClusterEnabled
        ConfForGlobal.slotNumber = savedSlotNumber
    }

    def 'test exists big string replay uses redis cluster slot when cluster enabled'() {
        given:
        def savedClusterEnabled = ConfForGlobal.clusterEnabled
        def savedSlotNumber = ConfForGlobal.slotNumber
        ConfForGlobal.clusterEnabled = true
        ConfForGlobal.slotNumber = (short) 4

        and:
        def ctx = setupSlaveContext()
        def localPersist = ctx.localPersist
        def oneSlot = ctx.oneSlot
        def replPairAsMaster = ctx.replPairAsMaster
        def masterUuid = ctx.masterUuid
        def x = ctx.x

        and:
        localPersist.ensureOneSlotInitialized((short) 1)
        localPersist.fixSlotThreadId((short) 1, Thread.currentThread().threadId())
        oneSlot.createReplPairAsSlave('localhost', 6379)
        oneSlot.onlyOneReplPairAsSlave.setRemoteReplProperties(ConfForSlot.global.generateReplProperties())
        oneSlot.metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(masterUuid, true, 0, 0L)

        and:
        def key = findKeyForClientSlot(4096)
        def sKey = BaseCommand.slot(key.bytes, ConfForGlobal.slotNumber)
        def uuid = 11L
        def bigStringBytes = 'cluster-big-string'.bytes
        def keyBytes = key.bytes
        def contentBytes = new byte[4 + 4 + 1 + 8 + 8 + 4 + keyBytes.length + 4 + bigStringBytes.length]
        def requestBuffer = ByteBuffer.wrap(contentBytes)
        requestBuffer.putInt(0)
        requestBuffer.putInt(1)
        requestBuffer.put((byte) 1)
        requestBuffer.putLong(uuid)
        requestBuffer.putLong(sKey.keyHash())
        requestBuffer.putInt(keyBytes.length)
        requestBuffer.put(keyBytes)
        requestBuffer.putInt(bigStringBytes.length)
        requestBuffer.put(bigStringBytes)
        def replRequest = new ReplRequest(replPairAsMaster.slaveUuid, slot, ReplType.s_exists_big_string,
                contentBytes, contentBytes.length)

        when:
        ReplReply r = x.handleRepl(replRequest) as ReplReply

        then:
        r.isReplType(ReplType.exists_big_string)
        localPersist.oneSlot((short) 1).bigStringFiles.getBigStringBytes(uuid, sKey.bucketIndex(), sKey.keyHash()) == bigStringBytes
        oneSlot.bigStringFiles.getBigStringBytes(uuid, sKey.bucketIndex(), sKey.keyHash()) == null

        cleanup:
        ConfForGlobal.clusterEnabled = savedClusterEnabled
        ConfForGlobal.slotNumber = savedSlotNumber
        localPersist?.cleanUp()
        localPersist?.resetForTest()
        Consts.persistDir.deleteDir()
    }

    private static String findKeyForClientSlot(int clientSlot) {
        for (int i = 0; i < 200000; i++) {
            def key = "xgroup-repl-slot-${clientSlot}-${i}"
            if (JedisClusterCRC16.getSlot(key) == clientSlot) {
                return key
            }
        }
        throw new IllegalStateException("No key found for client slot ${clientSlot}")
    }

    private ReplRequest mockReplRequest(ReplPair replPair, ReplType replType, ReplContent content) {
        def reply = Repl.reply(slot, replPair, replType, content)
        mockReplRequest(reply)
    }

    private static ReplRequest mockReplRequest(ReplReply reply) {
        def nettyBuf = Unpooled.wrappedBuffer(reply.buffer().array())
        Repl.decode(nettyBuf)
    }

    private static String errorMessage(ReplReply reply) {
        Wal.keyString(mockReplRequest(reply).data)
    }

    static final class MasterContext {
        final LocalPersist localPersist
        final OneSlot oneSlot
        final ReplPair replPairAsSlave
        final XGroup x
        final long slaveUuid

        MasterContext(LocalPersist localPersist, OneSlot oneSlot,
                      ReplPair replPairAsSlave, XGroup x, long slaveUuid) {
            this.localPersist = localPersist
            this.oneSlot = oneSlot
            this.replPairAsSlave = replPairAsSlave
            this.x = x
            this.slaveUuid = slaveUuid
        }
    }

    static final class SlaveContext {
        final LocalPersist localPersist
        final OneSlot oneSlot
        final ReplPair replPairAsMaster
        final XGroup x
        final long masterUuid

        SlaveContext(LocalPersist localPersist, OneSlot oneSlot,
                     ReplPair replPairAsMaster, XGroup x, long masterUuid) {
            this.localPersist = localPersist
            this.oneSlot = oneSlot
            this.replPairAsMaster = replPairAsMaster
            this.x = x
            this.masterUuid = masterUuid
        }
    }

    private MasterContext setupMasterContext(long slaveUuid = 1L) {
        ConfForGlobal.netListenAddress = 'localhost:6379'

        LocalPersistTest.prepareLocalPersist((byte) 1, slotNumber)
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        ConfForGlobal.indexWorkers = (byte) 1
        localPersist.startIndexHandlerPool()
        Thread.sleep(1000)

        def replPairAsSlave = ReplPairTest.mockAsSlave(0L, slaveUuid)
        def x = new XGroup(null, null, null)
        x.from(BaseCommand.mockAGroup())

        new MasterContext(localPersist, oneSlot, replPairAsSlave, x, slaveUuid)
    }

    private SlaveContext setupSlaveContext(long masterUuid = 10L) {
        ConfForGlobal.netListenAddress = 'localhost:6380'

        LocalPersistTest.prepareLocalPersist((byte) 1, slotNumber)
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        ConfForGlobal.indexWorkers = (byte) 1
        localPersist.startIndexHandlerPool()
        Thread.sleep(1000)

        def replPairAsMaster = ReplPairTest.mockAsMaster(masterUuid)
        replPairAsMaster.slaveUuid = oneSlot.masterUuid

        def x = new XGroup(null, null, null)
        x.from(BaseCommand.mockAGroup())
        x.replPair = null

        new SlaveContext(localPersist, oneSlot, replPairAsMaster, x, masterUuid)
    }

    private void establishMasterReplPair(XGroup x, ReplPair replPairAsSlave, long slaveUuid) {
        def ping = new Ping('localhost:6380')
        x.handleRepl(mockReplRequest(replPairAsSlave, ReplType.ping, ping))
        def hello = new Hello(slaveUuid, 'localhost:6380')
        x.handleRepl(mockReplRequest(replPairAsSlave, ReplType.hello, hello))
    }

    def 'test parse slot'() {
        given:
        def data2 = new byte[2][]

        and:
        data2[1] = 'sub_cmd'.bytes

        when:
        def sList = _XXGroup.parseSlots('x_repl', data2, slotNumber)
        then:
        sList.size() == 0

        when:
        def data1 = new byte[1][]
        sList = _XXGroup.parseSlots('x_repl', data1, slotNumber)
        then:
        sList.size() == 0

        when:
        def data4 = new byte[4][]
        data4[1] = 'slot'.bytes
        data4[2] = '0'.bytes
        data4[3] = 'sub_cmd'.bytes
        sList = _XXGroup.parseSlots('x_repl', data4, slotNumber)
        then:
        sList.size() == 1

        when:
        data4[2] = '10'.bytes
        sList = _XXGroup.parseSlots('x_repl', data4, slotNumber)
        then:
        sList.size() == 1
        // >= slot number, return %
        sList.first.slot() == (short) 0

        when:
        data4[2] = 'a'.bytes
        sList = _XXGroup.parseSlots('x_repl', data4, slotNumber)
        then:
        // invalid int
        sList.size() == 0

        when:
        def data3 = new byte[3][]
        data3[1] = 'slot'.bytes
        data3[2] = '0'.bytes
        sList = _XXGroup.parseSlots('x_repl', data3, slotNumber)
        then:
        sList.size() == 0
    }

    def 'test handle'() {
        given:
        def data1 = new byte[1][]

        def xGroup = new XGroup('x_repl', data1, null)
        xGroup.from(BaseCommand.mockAGroup())

        when:
        def reply = xGroup.handle()
        then:
        reply == NilReply.INSTANCE

        when:
        def data4 = new byte[4][]
        data4[1] = 'slot'.bytes
        data4[2] = '0'.bytes
        data4[3] = 'xxx'.bytes
        xGroup.data = data4
        xGroup.slotWithKeyHashListParsed = _XXGroup.parseSlots('x_repl', data4, slotNumber)
        reply = xGroup.handle()
        then:
        reply == NilReply.INSTANCE

        when:
        def data3 = new byte[3][]
        data3[1] = 'slot'.bytes
        data3[2] = '0'.bytes
        xGroup.data = data3
        xGroup.slotWithKeyHashListParsed = _XXGroup.parseSlots('x_repl', data3, slotNumber)
        reply = xGroup.handle()
        then:
        reply == ErrorReply.SYNTAX

        when:
        def data2 = new byte[2][]
        data2[1] = XGroup.X_CONF_FOR_SLOT_AS_SUB_CMD.bytes
        xGroup.data = data2
        xGroup.slotWithKeyHashListParsed = _XXGroup.parseSlots('x_repl', data2, slotNumber)
        reply = xGroup.handle()
        then:
        reply instanceof BulkReply
    }

    def 'test handle2'() {
        given:
        def data4 = new byte[4][]
        data4[1] = 'slot'.bytes
        data4[2] = '0'.bytes
        data4[3] = XGroup.X_GET_FIRST_SLAVE_LISTEN_ADDRESS_AS_SUB_CMD.bytes

        def xGroup = new XGroup('x_repl', data4, null)
        xGroup.from(BaseCommand.mockAGroup())
        xGroup.slotWithKeyHashListParsed = _XXGroup.parseSlots('x_repl', data4, slotNumber)

        and:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        when:
        def reply = xGroup.handle()
        then:
        reply == NilReply.INSTANCE

        when:
        oneSlot.createIfNotExistReplPairAsMaster(11L, 'localhost', 6380)
        reply = xGroup.handle()
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString() == 'localhost:6380'

        when:
        data4[3] = 'x_catch_up'.bytes
        reply = xGroup.handle()
        then:
        reply == ErrorReply.SYNTAX

        when:
        xGroup.slotWithKeyHashListParsed = []
        reply = xGroup.handle()
        then:
        reply == ErrorReply.SYNTAX

        when:
        def binlogOneSegmentLength = ConfForSlot.global.confRepl.binlogOneSegmentLength
        def data9 = new byte[9][]
        data9[1] = 'slot'.bytes
        data9[2] = '0'.bytes
        data9[3] = 'x_catch_up'.bytes
        data9[4] = '10'.bytes
        data9[5] = oneSlot.masterUuid.toString().bytes
        data9[6] = '0'.bytes
        data9[7] = binlogOneSegmentLength.toString().bytes
        data9[8] = '0'.bytes
        xGroup.data = data9
        xGroup.slotWithKeyHashListParsed = _XXGroup.parseSlots('x_repl', data9, slotNumber)
        reply = xGroup.handle()
        then:
        reply instanceof BulkReply

        when:
        def replPairAsMaster = oneSlot.firstReplPairAsMaster
        oneSlot.replPairAsMasterList
        replPairAsMaster.bye()
        reply = xGroup.handle()
        then:
        reply instanceof BulkReply

        when:
        data9[5] = '0'.bytes
        reply = xGroup.handle()
        then:
        reply instanceof ErrorReply

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test x catch up error reply uses decoded repl error payload'() {
        given:
        def data9 = new byte[9][]
        data9[1] = 'slot'.bytes
        data9[2] = '0'.bytes
        data9[3] = 'x_catch_up'.bytes
        data9[4] = '10'.bytes

        def xGroup = new XGroup('x_repl', data9, null)
        xGroup.from(BaseCommand.mockAGroup())

        and:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)
        oneSlot.createIfNotExistReplPairAsMaster(10L, 'localhost', 6380)

        and:
        def stubBinlog = new Binlog(slot, oneSlot.slotDir, oneSlot.dynConfig) {
            @Override
            Binlog.FileIndexAndOffset currentFileIndexAndOffset() {
                new Binlog.FileIndexAndOffset(0, 0L)
            }

            @Override
            byte[] readPrevRafOneSegment(int fileIndex, long offset) throws IOException {
                throw new IOException('error')
            }
        }
        oneSlot.binlog = stubBinlog

        and:
        data9[5] = oneSlot.masterUuid.toString().bytes
        data9[6] = '0'.bytes
        data9[7] = '0'.bytes
        data9[8] = '0'.bytes
        xGroup.slotWithKeyHashListParsed = _XXGroup.parseSlots('x_repl', data9, slotNumber)

        when:
        def reply = xGroup.handle()

        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message == 'Repl master handle error: read binlog file error=error'

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test x catch up past eof returns error reply'() {
        given:
        def data9 = new byte[9][]
        data9[1] = 'slot'.bytes
        data9[2] = '0'.bytes
        data9[3] = 'x_catch_up'.bytes
        data9[4] = '10'.bytes

        def xGroup = new XGroup('x_repl', data9, null)
        xGroup.from(BaseCommand.mockAGroup())

        and:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)
        oneSlot.createIfNotExistReplPairAsMaster(10L, 'localhost', 6380)

        and:
        def oneSegmentLength = ConfForSlot.global.confRepl.binlogOneSegmentLength
        data9[5] = oneSlot.masterUuid.toString().bytes
        data9[6] = '0'.bytes
        data9[7] = (oneSegmentLength * 10).toString().bytes
        data9[8] = (oneSegmentLength * 10).toString().bytes
        xGroup.slotWithKeyHashListParsed = _XXGroup.parseSlots('x_repl', data9, slotNumber)

        when:
        def reply = xGroup.handle()

        then:
        reply instanceof ErrorReply

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test as master handle ping'() {
        given:
        def ctx = setupMasterContext()
        def localPersist = ctx.localPersist

        when:
        def ping = new Ping('localhost:6380')
        def replRequest = mockReplRequest(ctx.replPairAsSlave, ReplType.ping, ping)
        ReplReply r = ctx.x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.pong)

        when:
        r = ctx.x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.pong)

        when: 'a pair already exists (established via hello): a subsequent ping updates it and replies pong through the pair'
        establishMasterReplPair(ctx.x, ctx.replPairAsSlave, ctx.slaveUuid)
        r = ctx.x.handleRepl(mockReplRequest(ctx.replPairAsSlave, ReplType.ping, ping)) as ReplReply
        then:
        r.isReplType(ReplType.pong)
        ctx.oneSlot.getReplPairAsMaster(ctx.slaveUuid) != null

        when:
        def malformedPing = new Ping('localhost:6380:extra')
        replRequest = mockReplRequest(ctx.replPairAsSlave, ReplType.ping, malformedPing)
        r = ctx.x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test as master handle ping serve flag by shard ownership in cluster mode'() {
        given:
        def ctx = setupMasterContext()
        def localPersist = ctx.localPersist
        def oneSlot = ctx.oneSlot
        def x = ctx.x
        def slaveUuid = ctx.slaveUuid
        def multiShard = localPersist.multiShard

        and: 'cluster mode on, this shard owns no slots yet (does not own inner slot 0)'
        ConfForGlobal.clusterEnabled = true
        multiShard.mySelfShard().multiSlotRange.list.clear()

        when: 'a fresh ping arrives for a slot this shard does not own'
        x.replPair = null
        def ping = new Ping('localhost:6380', 0)
        def r = x.handleRepl(mockReplRequest(ctx.replPairAsSlave, ReplType.ping, ping)) as ReplReply

        then: 'it replies pong with serve flag 0 and does not create a master repl pair'
        r.isReplType(ReplType.pong)
        Wal.keyString(mockReplRequest(r).data).endsWith('\n0')
        oneSlot.getReplPairAsMaster(slaveUuid) == null

        when: 'the shard now owns inner slot 0 (client block 0..8191)'
        multiShard.mySelfShard().multiSlotRange.addSingle(0, 8191)
        x.replPair = null
        r = x.handleRepl(mockReplRequest(ctx.replPairAsSlave, ReplType.ping, ping)) as ReplReply

        then: 'it serves the slot (serve flag 1) but ping is pure liveness: no master repl pair is created (hello is the sole creator)'
        r.isReplType(ReplType.pong)
        Wal.keyString(mockReplRequest(r).data).endsWith('\n1')
        oneSlot.getReplPairAsMaster(slaveUuid) == null

        when: 'a hello arrives for the now-owned slot'
        x.replPair = null
        def helloOwned = new Hello(slaveUuid, 'localhost:6380')
        r = x.handleRepl(mockReplRequest(ctx.replPairAsSlave, ReplType.hello, helloOwned)) as ReplReply

        then: 'hello establishes the master repl pair (the sole creation path)'
        r.isReplType(ReplType.hi)
        oneSlot.getReplPairAsMaster(slaveUuid) != null

        when: 'a hello arrives for a slot this shard does not own'
        multiShard.mySelfShard().multiSlotRange.list.clear()
        x.replPair = null
        oneSlot.removeReplPairAsMaster()
        def hello = new Hello(slaveUuid, 'localhost:6380')
        r = x.handleRepl(mockReplRequest(ctx.replPairAsSlave, ReplType.hello, hello)) as ReplReply

        then: 'the master declines: empty reply and no master repl pair created'
        r.isEmpty()
        oneSlot.getReplPairAsMaster(slaveUuid) == null

        cleanup:
        ConfForGlobal.clusterEnabled = false
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test as slave handle pong drops or keeps repl pair by serve flag and epoch'() {
        given:
        def ctx = setupSlaveContext()
        def localPersist = ctx.localPersist
        def oneSlot = ctx.oneSlot
        def x = ctx.x
        def multiShard = localPersist.multiShard

        when: 'cluster on, master says serve=false with an epoch at least as new as ours'
        ConfForGlobal.clusterEnabled = true
        def myEpoch = multiShard.clusterMyEpoch
        def dropPair = oneSlot.createReplPairAsSlave('localhost', 6379)
        x.replPair = dropPair
        def r = x.handleRepl(mockReplRequest(dropPair, ReplType.pong, new Pong('localhost:6379', myEpoch, false))) as ReplReply

        then: 'the slave drops its repl pair, stops replicating this slot'
        r.isEmpty()
        dropPair.isSendBye()

        when: 'a stale master (older epoch than ours) says serve=false'
        def keepPair = oneSlot.createReplPairAsSlave('localhost', 6379)
        x.replPair = keepPair
        x.handleRepl(mockReplRequest(keepPair, ReplType.pong, new Pong('localhost:6379', multiShard.clusterMyEpoch - 1, false)))

        then: 'the stale master cannot make us abandon the slot'
        !keepPair.isSendBye()

        when: 'cluster disabled: a serve=false pong is ignored entirely'
        ConfForGlobal.clusterEnabled = false
        def nonClusterPair = oneSlot.createReplPairAsSlave('localhost', 6379)
        x.replPair = nonClusterPair
        x.handleRepl(mockReplRequest(nonClusterPair, ReplType.pong, new Pong('localhost:6379', 0, false)))

        then: 'plain master-slave replication is untouched by the serve flag'
        !nonClusterPair.isSendBye()

        cleanup:
        ConfForGlobal.clusterEnabled = false
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test as slave handle pong re-hellos when master serves but no hi received yet (bug 67)'() {
        given:
        def ctx = setupSlaveContext()
        def localPersist = ctx.localPersist
        def oneSlot = ctx.oneSlot
        def x = ctx.x
        def multiShard = localPersist.multiShard
        def myEpoch = multiShard.clusterMyEpoch

        when: 'cluster on, master serves the slot (serve=1) but we never received a Hi (masterUuid still 0)'
        ConfForGlobal.clusterEnabled = true
        def stuckPair = oneSlot.createReplPairAsSlave('localhost', 6379)
        x.replPair = stuckPair
        assert stuckPair.masterUuid == 0
        def r = x.handleRepl(mockReplRequest(stuckPair, ReplType.pong, new Pong('localhost:6379', myEpoch, true))) as ReplReply

        then: 'the slave re-sends hello so the master records our repl properties and replies with a Hi'
        r.isReplType(ReplType.hello)

        when: 'a Hi has already been received (masterUuid set): a serve=1 pong does not re-hello'
        stuckPair.masterUuid = 123L
        r = x.handleRepl(mockReplRequest(stuckPair, ReplType.pong, new Pong('localhost:6379', myEpoch, true))) as ReplReply

        then:
        r.isEmpty()

        when: 'cluster disabled: no re-hello even if masterUuid is 0'
        ConfForGlobal.clusterEnabled = false
        def nonClusterPair = oneSlot.createReplPairAsSlave('localhost', 6379)
        x.replPair = nonClusterPair
        r = x.handleRepl(mockReplRequest(nonClusterPair, ReplType.pong, new Pong('localhost:6379', myEpoch, true))) as ReplReply

        then:
        r.isEmpty()

        cleanup:
        ConfForGlobal.clusterEnabled = false
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test as slave handle received error resets catch-up progress and session (bug 68)'() {
        given:
        def ctx = setupSlaveContext()
        def localPersist = ctx.localPersist
        def oneSlot = ctx.oneSlot
        def x = ctx.x
        def masterUuid = ctx.masterUuid

        and: 'a slave that has finished the exists phase and saved a catch-up offset into a now-deleted master file'
        def slavePair = oneSlot.createReplPairAsSlave('localhost', 6379)
        slavePair.masterUuid = masterUuid
        x.replPair = slavePair
        def metaChunkSegmentIndex = oneSlot.metaChunkSegmentIndex
        metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(masterUuid, true, 3, 4096L)
        assert metaChunkSegmentIndex.isExistsDataAllFetched()

        when: 'the master replies with an error (e.g. requested binlog file aged out of retention)'
        def errReply = Repl.error(slot, slavePair, 'Repl master handle error: read binlog file error')
        def r = x.handleRepl(mockReplRequest(errReply)) as ReplReply

        then: 'the slave invalidates its catch-up progress and re-sends hello over the live connection to restart the exists phase'
        r.isReplType(ReplType.hello)
        !metaChunkSegmentIndex.isExistsDataAllFetched()
        metaChunkSegmentIndex.masterBinlogFileIndexAndOffset.fileIndex() == 0
        metaChunkSegmentIndex.masterBinlogFileIndexAndOffset.offset() == 0L
        slavePair.masterUuid == 0

        when: 'a received error with no resolvable slave repl pair falls back to a no-op'
        oneSlot.removeReplPairAsSlave()
        def x2 = new XGroup(null, null, null)
        x2.from(BaseCommand.mockAGroup())
        def r2 = x2.handleRepl(mockReplRequest(Repl.error(slot, slavePair, 'no pair'))) as ReplReply
        then:
        r2.isEmpty()

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test as master handle hello'() {
        given:
        def ctx = setupMasterContext()
        def localPersist = ctx.localPersist
        def oneSlot = ctx.oneSlot
        def replPairAsSlave = ctx.replPairAsSlave
        def x = ctx.x
        def slaveUuid = ctx.slaveUuid

        and:
        def ping = new Ping('localhost:6380')
        x.handleRepl(mockReplRequest(replPairAsSlave, ReplType.ping, ping))

        when:
        def hello = new Hello(slaveUuid, '测试:6380')
        def replRequest = mockReplRequest(replPairAsSlave, ReplType.hello, hello)
        ReplReply r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.hi)
        oneSlot.getReplPairAsMaster(slaveUuid) != null
        oneSlot.getReplPairAsMaster(slaveUuid).remoteReplProperties != null
        oneSlot.getReplPairAsMaster(slaveUuid).port == 6380
        oneSlot.dynConfig.binlogOn

        when:
        def shortHelloBytes = new byte[8 + 4]
        def shortHelloBuffer = ByteBuffer.wrap(shortHelloBytes)
        shortHelloBuffer.putLong(slaveUuid)
        shortHelloBuffer.putInt(0)
        replRequest.data = shortHelloBytes
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        when:
        replRequest = mockReplRequest(replPairAsSlave, ReplType.hello, hello)
        def malformedHelloBytes = new byte[replRequest.data.length + 1]
        System.arraycopy(replRequest.data, 0, malformedHelloBytes, 0, replRequest.data.length)
        malformedHelloBytes[malformedHelloBytes.length - 1] = (byte) 1
        replRequest.data = malformedHelloBytes
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        when:
        def malformedHelloAddress = new Hello(slaveUuid, '测试:6380:extra')
        replRequest = mockReplRequest(replPairAsSlave, ReplType.hello, malformedHelloAddress)
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        when:
        replRequest = mockReplRequest(replPairAsSlave, ReplType.hello, hello)
        ByteBuffer.wrap(replRequest.data).putInt(8 + 4 + '测试:6380'.getBytes('UTF-8').length + 2 + 4, 0)
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        when:
        replRequest = mockReplRequest(replPairAsSlave, ReplType.hello, new Hello(slaveUuid, 'a' * 257))
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)
        errorMessage(r).contains('hello address length invalid')

        when:
        replRequest = mockReplRequest(replPairAsSlave, ReplType.hello, hello)
        replRequest.data[replRequest.data.length - 1] = (byte) 2
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        when:
        replRequest = mockReplRequest(replPairAsSlave, ReplType.hello, hello)
        x.replPair = null
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.hi)

        when:
        replRequest.slot = ConfForGlobal.slotNumber
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isEmpty()

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test as master handle bye'() {
        given:
        def ctx = setupMasterContext()
        def localPersist = ctx.localPersist
        def oneSlot = ctx.oneSlot
        def replPairAsSlave = ctx.replPairAsSlave
        def x = ctx.x
        def slaveUuid = ctx.slaveUuid
        establishMasterReplPair(x, replPairAsSlave, slaveUuid)

        when:
        def ping = new Ping('localhost:6380')
        def replRequest = mockReplRequest(replPairAsSlave, ReplType.bye, new Ping('localhost:6379:extra'))
        ReplReply r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        when:
        replRequest = mockReplRequest(replPairAsSlave, ReplType.bye, ping)
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.byeBye)
        oneSlot.getReplPairAsMaster(slaveUuid) == null

        when:
        oneSlot.doTask(0)
        x.replPair = null
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isEmpty()

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test as master handle exists chunk segments'() {
        given:
        def ctx = setupMasterContext()
        def localPersist = ctx.localPersist
        def oneSlot = ctx.oneSlot
        def replPairAsSlave = ctx.replPairAsSlave
        def x = ctx.x
        def slaveUuid = ctx.slaveUuid
        establishMasterReplPair(x, replPairAsSlave, slaveUuid)

        when:
        def contentBytes = new byte[4]
        def requestBuffer = ByteBuffer.wrap(contentBytes)
        requestBuffer.putInt(0)
        def replRequest = new ReplRequest(slaveUuid, slot, ReplType.exists_chunk_segments, contentBytes, contentBytes.length)
        ReplReply r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.s_exists_chunk_segments)
        r.buffer().limit() == Repl.HEADER_LENGTH + 16

        when:
        contentBytes = new byte[3]
        replRequest.data = contentBytes
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        when:
        contentBytes = new byte[5]
        requestBuffer = ByteBuffer.wrap(contentBytes)
        requestBuffer.putInt(0)
        replRequest.data = contentBytes
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        when:
        contentBytes = new byte[4]
        requestBuffer = ByteBuffer.wrap(contentBytes)
        requestBuffer.putInt(ConfForSlot.global.confChunk.maxSegmentNumber())
        replRequest.data = contentBytes
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        when:
        def chunk = oneSlot.chunk
        def segmentLength = ConfForSlot.global.confChunk.segmentLength
        chunk.segmentIndex = 0
        chunk.writeSegments(new byte[segmentLength], 1)
        oneSlot.setSegmentMergeFlag(0, Chunk.SEGMENT_FLAG_HAS_DATA, 1, 0)

        contentBytes = new byte[4]
        requestBuffer = ByteBuffer.wrap(contentBytes)
        requestBuffer.putInt(0)
        replRequest.data = contentBytes
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.s_exists_chunk_segments)
        r.buffer().limit() > Repl.HEADER_LENGTH + 16

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test as master handle exists wal'() {
        given:
        def ctx = setupMasterContext()
        def localPersist = ctx.localPersist
        def replPairAsSlave = ctx.replPairAsSlave
        def x = ctx.x
        def slaveUuid = ctx.slaveUuid
        establishMasterReplPair(x, replPairAsSlave, slaveUuid)

        when:
        def contentBytes = new byte[4]
        def requestBuffer = ByteBuffer.wrap(contentBytes)
        requestBuffer.putInt(0)
        def replRequest = new ReplRequest(slaveUuid, slot, ReplType.exists_wal, contentBytes, contentBytes.length)
        ReplReply r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.s_exists_wal)

        when:
        contentBytes = new byte[3]
        replRequest.data = contentBytes
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        when:
        contentBytes = new byte[5]
        requestBuffer = ByteBuffer.wrap(contentBytes)
        requestBuffer.putInt(0)
        replRequest.data = contentBytes
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        when:
        def walGroupNumber = Wal.calcWalGroupNumber()
        contentBytes = new byte[4]
        requestBuffer = ByteBuffer.wrap(contentBytes)
        requestBuffer.putInt(walGroupNumber)
        replRequest.data = contentBytes
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        when:
        contentBytes = new byte[4]
        requestBuffer = ByteBuffer.wrap(contentBytes)
        requestBuffer.putInt(-1)
        replRequest.data = contentBytes
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test as master handle incremental big string'() {
        given:
        def ctx = setupMasterContext()
        def localPersist = ctx.localPersist
        def oneSlot = ctx.oneSlot
        def replPairAsSlave = ctx.replPairAsSlave
        def x = ctx.x
        def slaveUuid = ctx.slaveUuid
        establishMasterReplPair(x, replPairAsSlave, slaveUuid)

        and:
        def bigStringUuid = 1L
        def bigStringKey = 'big-string'
        def sBigString = BaseCommand.slot(bigStringKey, ConfForGlobal.slotNumber)
        oneSlot.bigStringFiles.writeBigStringBytes(bigStringUuid, sBigString.bucketIndex(), sBigString.keyHash(), new byte[1024])

        when:
        def contentBytes = new byte[8 + 4 + bigStringKey.length()]
        def requestBuffer = ByteBuffer.wrap(contentBytes)
        requestBuffer.putLong(bigStringUuid)
        requestBuffer.putInt(bigStringKey.length())
        requestBuffer.put(bigStringKey.getBytes())
        def replRequest = new ReplRequest(slaveUuid, slot, ReplType.incremental_big_string, contentBytes, contentBytes.length)
        ReplReply r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.s_incremental_big_string)
        r.buffer().limit() == Repl.HEADER_LENGTH + 8 + 4 + bigStringKey.length() + 1024

        when:
        def malformedIncrementalBigStringBytes = new byte[contentBytes.length + 1]
        System.arraycopy(contentBytes, 0, malformedIncrementalBigStringBytes, 0, contentBytes.length)
        malformedIncrementalBigStringBytes[malformedIncrementalBigStringBytes.length - 1] = (byte) 1
        replRequest.data = malformedIncrementalBigStringBytes
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test as master handle exists big string'() {
        given:
        def ctx = setupMasterContext()
        def localPersist = ctx.localPersist
        def oneSlot = ctx.oneSlot
        def replPairAsSlave = ctx.replPairAsSlave
        def x = ctx.x
        def slaveUuid = ctx.slaveUuid
        establishMasterReplPair(x, replPairAsSlave, slaveUuid)

        and:
        def bigStringUuid = 1L
        def bigStringKey = 'big-string'
        def sBigString = BaseCommand.slot(bigStringKey, ConfForGlobal.slotNumber)
        oneSlot.bigStringFiles.writeBigStringBytes(bigStringUuid, sBigString.bucketIndex(), sBigString.keyHash(), new byte[1024])
        // register the key so the master can send it (keyLength > 0 on the wire)
        def cvBig = new CompressedValue()
        cvBig.dictSeqOrSpType = CompressedValue.SP_TYPE_BIG_STRING
        cvBig.setCompressedDataAsBigString(bigStringUuid, CompressedValue.NULL_DICT_SEQ)
        oneSlot.bigStringFiles.updateUuidFromEncoded(bigStringKey, cvBig.encode())
        // an orphan big string in the same bucket with no recoverable key; the master must skip it
        oneSlot.bigStringFiles.writeBigStringBytes(2L, sBigString.bucketIndex(), 999L, new byte[8])

        when:
        def contentBytes = new byte[4 + 8 * 2]
        def requestBuffer = ByteBuffer.wrap(contentBytes)
        requestBuffer.putInt(sBigString.bucketIndex())
        def replRequest = new ReplRequest(slaveUuid, slot, ReplType.exists_big_string, contentBytes, contentBytes.length)
        ReplReply r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.s_exists_big_string)

        when:
        oneSlot.bigStringFiles.deleteBigStringFileIfExist(bigStringUuid, sBigString.bucketIndex(), sBigString.keyHash())
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.s_exists_big_string)

        when:
        requestBuffer.position(0)
        requestBuffer.putInt(ConfForSlot.global.confBucket.bucketsPerSlot)
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        when:
        contentBytes = new byte[4 + 8 * 2 + 1]
        replRequest.data = contentBytes
        requestBuffer = ByteBuffer.wrap(contentBytes)
        requestBuffer.putInt(sBigString.bucketIndex())
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test as master handle exists big string with null repl pair'() {
        given:
        def ctx = setupMasterContext()
        def localPersist = ctx.localPersist
        def x = ctx.x
        // do NOT establish a master repl pair, so replPair resolves to null (transient topology switch)

        when: 'a slave sends exists_big_string but no master repl pair exists'
        def contentBytes = new byte[4] // bucket index 0
        def replRequest = new ReplRequest(999L, slot, ReplType.exists_big_string, contentBytes, contentBytes.length)
        def r = x.handleRepl(replRequest) as ReplReply

        then: 'replies empty (slave retries) instead of NPEing'
        r.isEmpty()

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test as master handle exists short string'() {
        given:
        def ctx = setupMasterContext()
        def localPersist = ctx.localPersist
        def replPairAsSlave = ctx.replPairAsSlave
        def x = ctx.x
        def slaveUuid = ctx.slaveUuid
        establishMasterReplPair(x, replPairAsSlave, slaveUuid)

        when:
        def contentBytes = new byte[4]
        def requestBuffer = ByteBuffer.wrap(contentBytes)
        requestBuffer.putInt(0)
        def replRequest = new ReplRequest(slaveUuid, slot, ReplType.exists_short_string, contentBytes, contentBytes.length)
        def r2 = x.handleRepl(replRequest)
        then:
        r2 instanceof Repl.ReplReplyFromBytes

        when:
        contentBytes = new byte[3]
        replRequest.data = contentBytes
        def r3 = x.handleRepl(replRequest) as ReplReply
        then:
        r3.isReplType(ReplType.error)

        when:
        contentBytes = new byte[5]
        replRequest.data = contentBytes
        requestBuffer = ByteBuffer.wrap(contentBytes)
        requestBuffer.putInt(0)
        r3 = x.handleRepl(replRequest) as ReplReply
        then:
        r3.isReplType(ReplType.error)

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test as master handle exists dict'() {
        given:
        def ctx = setupMasterContext()
        def localPersist = ctx.localPersist
        def replPairAsSlave = ctx.replPairAsSlave
        def x = ctx.x
        def slaveUuid = ctx.slaveUuid
        establishMasterReplPair(x, replPairAsSlave, slaveUuid)

        when:
        def contentBytes = new byte[2]
        def replRequest = new ReplRequest(slaveUuid, slot, ReplType.exists_dict, contentBytes, contentBytes.length)
        ReplReply r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        when:
        contentBytes = new byte[4 * 2 + 1]
        def requestBuffer = ByteBuffer.wrap(contentBytes)
        requestBuffer.putInt(1)
        requestBuffer.putInt(2)
        replRequest.data = contentBytes
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        when:
        contentBytes = new byte[4 * 2]
        requestBuffer = ByteBuffer.wrap(contentBytes)
        requestBuffer.putInt(1)
        requestBuffer.putInt(2)
        replRequest.data = contentBytes
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.s_exists_dict)

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test as master handle exists all done'() {
        given:
        def ctx = setupMasterContext()
        def localPersist = ctx.localPersist
        def replPairAsSlave = ctx.replPairAsSlave
        def x = ctx.x
        def slaveUuid = ctx.slaveUuid
        establishMasterReplPair(x, replPairAsSlave, slaveUuid)

        when:
        def contentBytes = [0] as byte[]
        def replRequest = new ReplRequest(slaveUuid, slot, ReplType.exists_all_done, contentBytes, contentBytes.length)
        ReplReply r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.s_exists_all_done)

        when:
        contentBytes = new byte[0]
        replRequest.data = contentBytes
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        when:
        contentBytes = [1] as byte[]
        replRequest.data = contentBytes
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        when:
        contentBytes = [0, 0] as byte[]
        replRequest.data = contentBytes
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test as master handle catch up'() {
        given:
        def ctx = setupMasterContext()
        def localPersist = ctx.localPersist
        def oneSlot = ctx.oneSlot
        def replPairAsSlave = ctx.replPairAsSlave
        def x = ctx.x
        def slaveUuid = ctx.slaveUuid
        establishMasterReplPair(x, replPairAsSlave, slaveUuid)

        when:
        def contentBytes = new byte[8 + 4 + 8 + 8]
        def requestBuffer = ByteBuffer.wrap(contentBytes)
        requestBuffer.putLong(oneSlot.masterUuid + 1)
        requestBuffer.putInt(0)
        requestBuffer.putLong(0)
        requestBuffer.putLong(0)
        def replRequest = new ReplRequest(slaveUuid, slot, ReplType.catch_up, contentBytes, contentBytes.length)
        ReplReply r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        when:
        requestBuffer.position(0)
        requestBuffer.putLong(oneSlot.masterUuid)
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.s_catch_up)

        when:
        contentBytes = new byte[8 + 4 + 8 + 8 + 1]
        replRequest.data = contentBytes
        requestBuffer = ByteBuffer.wrap(contentBytes)
        requestBuffer.putLong(oneSlot.masterUuid)
        requestBuffer.putInt(0)
        requestBuffer.putLong(0)
        requestBuffer.putLong(0)
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        when:
        contentBytes = new byte[8 + 4 + 8 + 7]
        replRequest.data = contentBytes
        requestBuffer = ByteBuffer.wrap(contentBytes)
        requestBuffer.putLong(oneSlot.masterUuid)
        requestBuffer.putInt(0)
        requestBuffer.putLong(0)
        requestBuffer.put((byte) 0)
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        when:
        contentBytes = new byte[8 + 4 + 8 + 8]
        replRequest.data = contentBytes
        requestBuffer = ByteBuffer.wrap(contentBytes)
        requestBuffer.putLong(oneSlot.masterUuid)
        requestBuffer.putInt(0)
        requestBuffer.putLong(0)
        requestBuffer.putLong(0)
        oneSlot.readonly = true
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.s_catch_up)

        when:
        def vList = Mock.prepareValueList(10)
        for (v in vList) {
            def xWalV = new XWalV(v)
            oneSlot.appendBinlog(xWalV)
        }
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.s_catch_up)

        when:
        requestBuffer.position(8 + 4 + 8)
        requestBuffer.putLong(106)
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.s_catch_up)

        when:
        requestBuffer.position(8 + 4 + 8)
        requestBuffer.putLong(oneSlot.binlog.currentFileIndexAndOffset().offset())
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.s_catch_up)

        when:
        requestBuffer.position(8)
        requestBuffer.putInt(1)
        requestBuffer.putLong(0)
        requestBuffer.putLong(oneSlot.binlog.currentFileIndexAndOffset().offset())
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        when:
        def binlogOneSegmentLength = ConfForSlot.global.confRepl.binlogOneSegmentLength
        def binlogOneFileMaxLength = ConfForSlot.global.confRepl.binlogOneFileMaxLength
        (binlogOneFileMaxLength / binlogOneSegmentLength).intValue().times {
            oneSlot.binlog.moveToNextSegment(true)
        }
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.s_catch_up)

        when:
        requestBuffer.position(0)
        requestBuffer.putLong(oneSlot.masterUuid)
        requestBuffer.putInt(0)
        requestBuffer.putLong(1)
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test as slave handle pong'() {
        given:
        def ctx = setupSlaveContext()
        def localPersist = ctx.localPersist
        def oneSlot = ctx.oneSlot
        def replPairAsMaster = ctx.replPairAsMaster

        when:
        def pong = new Pong('localhost:6379')
        def replRequest = mockReplRequest(replPairAsMaster, ReplType.pong, pong)
        ReplReply r = ctx.x.handleRepl(replRequest) as ReplReply
        then:
        r.isEmpty()

        when:
        oneSlot.createReplPairAsSlave('localhost', 6379)
        r = ctx.x.handleRepl(replRequest) as ReplReply
        then:
        r.isEmpty()

        when:
        replRequest = mockReplRequest(replPairAsMaster, ReplType.pong, new Pong('localhost:6379:extra'))
        r = ctx.x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        when: 'a received master error now re-hellos to recover instead of being silently discarded (bug 68)'
        replRequest = mockReplRequest(Repl.error(slot, replPairAsMaster, 'error'))
        r = ctx.x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.hello)

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test as slave handle hi'() {
        given:
        def ctx = setupSlaveContext()
        def localPersist = ctx.localPersist
        def oneSlot = ctx.oneSlot
        def replPairAsMaster = ctx.replPairAsMaster
        def masterUuid = ctx.masterUuid

        and:
        oneSlot.createReplPairAsSlave('localhost', 6379)
        def metaChunkSegmentIndex = oneSlot.metaChunkSegmentIndex
        metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(masterUuid, false, 0, 0L)

        when:
        def hi = new Hi(replPairAsMaster.slaveUuid, masterUuid,
                new Binlog.FileIndexAndOffset(1, 1L),
                new Binlog.FileIndexAndOffset(0, 0L), 0)
        def replRequest = mockReplRequest(replPairAsMaster, ReplType.hi, hi)
        ReplReply r = ctx.x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.exists_dict)

        when:
        def dictMap = DictMap.instance
        dictMap.initDictMap(Consts.persistDir)
        dictMap.putDict('key:', new Dict(new byte[10]))
        r = ctx.x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.exists_dict)

        when:
        hi = new Hi(replPairAsMaster.slaveUuid, masterUuid,
                new Binlog.FileIndexAndOffset(1, 1L),
                new Binlog.FileIndexAndOffset(0, 0L), 0)
        replRequest = mockReplRequest(replPairAsMaster, ReplType.hi, hi)
        ByteBuffer.wrap(replRequest.data).putInt(46 + 4, 0)
        r = ctx.x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        when:
        hi = new Hi(replPairAsMaster.slaveUuid, masterUuid,
                new Binlog.FileIndexAndOffset(1, 1L),
                new Binlog.FileIndexAndOffset(0, 0L), 0)
        replRequest = mockReplRequest(replPairAsMaster, ReplType.hi, hi)
        metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(masterUuid, true, 0, 0L)
        r = ctx.x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.catch_up)

        when:
        metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(masterUuid, true, 0, 106L)
        r = ctx.x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.catch_up)

        when:
        def binlogOneSegmentLength = ConfForSlot.global.confRepl.binlogOneSegmentLength
        metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(masterUuid, true, 0, binlogOneSegmentLength)
        r = ctx.x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.catch_up)

        when:
        hi = new Hi(replPairAsMaster.slaveUuid + 1, masterUuid,
                new Binlog.FileIndexAndOffset(1, 1L),
                new Binlog.FileIndexAndOffset(0, 0L), 0)
        replRequest = mockReplRequest(replPairAsMaster, ReplType.hi, hi)
        r = ctx.x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        when:
        def shortHiBytes = new byte[64 - 1]
        replRequest.data = shortHiBytes
        r = ctx.x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        when:
        hi = new Hi(replPairAsMaster.slaveUuid, masterUuid,
                new Binlog.FileIndexAndOffset(1, 1L),
                new Binlog.FileIndexAndOffset(0, 0L), 0)
        replRequest = mockReplRequest(replPairAsMaster, ReplType.hi, hi)
        def malformedHiBytes = new byte[replRequest.data.length + 1]
        System.arraycopy(replRequest.data, 0, malformedHiBytes, 0, replRequest.data.length)
        malformedHiBytes[malformedHiBytes.length - 1] = (byte) 1
        replRequest.data = malformedHiBytes
        r = ctx.x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        when:
        hi = new Hi(replPairAsMaster.slaveUuid, masterUuid,
                new Binlog.FileIndexAndOffset(1, 1L),
                new Binlog.FileIndexAndOffset(0, 0L), 0)
        replRequest = mockReplRequest(replPairAsMaster, ReplType.hi, hi)
        replRequest.data[replRequest.data.length - 1] = (byte) 2
        r = ctx.x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        cleanup:
        localPersist.cleanUp()
        if (dictMap != null) dictMap.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test as slave handle hi when node owns no cluster slots'() {
        given:
        def savedClusterEnabled = ConfForGlobal.clusterEnabled
        ConfForGlobal.clusterEnabled = true
        def ctx = setupSlaveContext()
        def localPersist = ctx.localPersist
        def oneSlot = ctx.oneSlot
        def replPairAsMaster = ctx.replPairAsMaster
        def masterUuid = ctx.masterUuid

        and: 'a brand-new node in the cluster owns no client slots yet, so firstOneSlot() is null'
        assert localPersist.firstOneSlot() == null

        oneSlot.createReplPairAsSlave('localhost', 6379)
        def metaChunkSegmentIndex = oneSlot.metaChunkSegmentIndex
        metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(masterUuid, false, 0, 0L)

        when: 'the migrating-in slot runs the hi handshake; the null first slot must not NPE'
        def hi = new Hi(replPairAsMaster.slaveUuid, masterUuid,
                new Binlog.FileIndexAndOffset(1, 1L),
                new Binlog.FileIndexAndOffset(0, 0L), 0)
        def replRequest = mockReplRequest(replPairAsMaster, ReplType.hi, hi)
        ReplReply r = ctx.x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.exists_dict)

        cleanup:
        ConfForGlobal.clusterEnabled = savedClusterEnabled
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test as slave handle s exists all done when node owns no cluster slots'() {
        given:
        def savedClusterEnabled = ConfForGlobal.clusterEnabled
        ConfForGlobal.clusterEnabled = true
        def ctx = setupSlaveContext()
        def localPersist = ctx.localPersist
        def oneSlot = ctx.oneSlot
        def replPairAsMaster = ctx.replPairAsMaster
        def masterUuid = ctx.masterUuid
        def x = ctx.x

        and: 'a zero-owned node -> firstOneSlot() is null'
        assert localPersist.firstOneSlot() == null
        oneSlot.createReplPairAsSlave('localhost', 6379)
        oneSlot.onlyOneReplPairAsSlave.setRemoteReplProperties(ConfForSlot.global.generateReplProperties())
        oneSlot.metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(masterUuid, true, 0, 0L)

        when: 'the migrating-in slot handles exists-all-done and moves to catch up without NPEing'
        def contentBytes = [0] as byte[]
        def replRequest = new ReplRequest(replPairAsMaster.slaveUuid, slot, ReplType.s_exists_all_done, contentBytes, contentBytes.length)
        ReplReply r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.catch_up)

        cleanup:
        ConfForGlobal.clusterEnabled = savedClusterEnabled
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test as slave handle s catch up when node owns no cluster slots'() {
        given:
        def savedClusterEnabled = ConfForGlobal.clusterEnabled
        ConfForGlobal.clusterEnabled = true
        def ctx = setupSlaveContext()
        def localPersist = ctx.localPersist
        def oneSlot = ctx.oneSlot
        def replPairAsMaster = ctx.replPairAsMaster
        def masterUuid = ctx.masterUuid
        def x = ctx.x
        def metaChunkSegmentIndex = oneSlot.metaChunkSegmentIndex

        and: 'a zero-owned node -> firstOneSlot() is null'
        assert localPersist.firstOneSlot() == null
        oneSlot.createReplPairAsSlave('localhost', 6379)
        oneSlot.onlyOneReplPairAsSlave.setRemoteReplProperties(ConfForSlot.global.generateReplProperties())
        metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(masterUuid, true, 0, 0L)

        when: 'the migrating-in slot catches up (leads rather than waits) without NPEing'
        int n = 0
        def vList = Mock.prepareValueList(10)
        for (v in vList) {
            n += new XWalV(v).encodedLength()
        }
        def contentBytes = new byte[1 + 4 + 8 + 4 + 8 + 4 + n]
        def requestBuffer = ByteBuffer.wrap(contentBytes)
        requestBuffer.put((byte) 0)
        requestBuffer.putInt(0)
        requestBuffer.putLong(0)
        requestBuffer.putInt(0)
        requestBuffer.putLong(n)
        requestBuffer.putInt(n)
        for (v in vList) {
            requestBuffer.put(new XWalV(v).encodeWithType())
        }
        def replRequest = new ReplRequest(replPairAsMaster.slaveUuid, slot, ReplType.s_catch_up, contentBytes, contentBytes.length)
        ReplReply r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isEmpty()

        cleanup:
        ConfForGlobal.clusterEnabled = savedClusterEnabled
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test as slave non-first slot catch up proceeds without any first-slot barrier'() {
        given:
        def savedClusterEnabled = ConfForGlobal.clusterEnabled
        def savedSlotNumber = ConfForGlobal.slotNumber
        ConfForGlobal.clusterEnabled = true
        def ctx = setupSlaveContext()
        ConfForGlobal.slotNumber = slotNumber
        def localPersist = ctx.localPersist
        def oneSlot = ctx.oneSlot
        def masterUuid = ctx.masterUuid
        def x = ctx.x
        def multiShard = localPersist.multiShard

        and: 'the node owns both inner slots and the FIRST slot 0 is itself still slave-syncing (not done)'
        // this is exactly the state the removed barrier used to block on; it must no longer block
        multiShard.mySelfShard().multiSlotRange.list.clear()
        multiShard.mySelfShard().multiSlotRange.addSingle(0, 16383)
        oneSlot.createReplPairAsSlave('localhost', 6379)
        assert localPersist.firstOneSlot().slot() == slot
        assert localPersist.firstOneSlot().isAsSlave()

        and: 'a non-first slot (1) importing as a slave — it fetched its own dicts, so it need not wait for slot 0'
        def nonFirstOneSlot = localPersist.ensureOneSlotInitialized(slot1)
        localPersist.fixSlotThreadId(slot1, Thread.currentThread().threadId())
        def replPairAsSlave = nonFirstOneSlot.createReplPairAsSlave('localhost', 6379)
        nonFirstOneSlot.metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(masterUuid, true, 0, 0L)

        when: 'a readonly catch-up arrives for the non-first slot while the first slot is still not done'
        def contentBytes = new byte[13]
        def buffer = ByteBuffer.wrap(contentBytes)
        buffer.put((byte) 1)   // master readonly
        buffer.putInt(0)       // master current file index
        buffer.putLong(0L)     // master current offset
        def replRequest = new ReplRequest(replPairAsSlave.slaveUuid, slot1, ReplType.s_catch_up, contentBytes, contentBytes.length)
        ReplReply r = x.handleRepl(replRequest) as ReplReply

        then: 'no barrier: the stream is marked caught up immediately regardless of the first slot state'
        r.isEmpty()
        replPairAsSlave.isAllCaughtUp()

        cleanup:
        ConfForGlobal.clusterEnabled = savedClusterEnabled
        localPersist.fixSlotThreadId(slot1, Thread.currentThread().threadId())
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
        ConfForGlobal.slotNumber = savedSlotNumber
    }

    def 'test as slave handle byeBye'() {
        given:
        def ctx = setupSlaveContext()
        def localPersist = ctx.localPersist
        def oneSlot = ctx.oneSlot
        def replPairAsMaster = ctx.replPairAsMaster

        and:
        oneSlot.createReplPairAsSlave('localhost', 6379)
        def pong = new Pong('localhost:6379')

        when:
        def replRequest = mockReplRequest(Repl.test(slot, replPairAsMaster, 'test'))
        ReplReply r = ctx.x.handleRepl(replRequest) as ReplReply
        then:
        r.isEmpty()

        when:
        replRequest = mockReplRequest(replPairAsMaster, ReplType.byeBye, pong)
        r = ctx.x.handleRepl(replRequest) as ReplReply
        then:
        r.isEmpty()

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test as slave handle s exists chunk segments'() {
        given:
        def ctx = setupSlaveContext()
        def localPersist = ctx.localPersist
        def oneSlot = ctx.oneSlot
        def replPairAsMaster = ctx.replPairAsMaster
        def masterUuid = ctx.masterUuid
        def x = ctx.x

        and:
        oneSlot.createReplPairAsSlave('localhost', 6379)
        oneSlot.onlyOneReplPairAsSlave.setRemoteReplProperties(ConfForSlot.global.generateReplProperties())
        oneSlot.metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(masterUuid, true, 0, 0L)

        when:
        def contentBytes = new byte[16 + 4096]
        def requestBuffer = ByteBuffer.wrap(contentBytes)
        requestBuffer.putInt(0)
        requestBuffer.putInt(1)
        requestBuffer.putInt(ConfForSlot.global.confChunk.onceReadSegmentCountWhenRepl)
        requestBuffer.putInt(ConfForSlot.global.confChunk.segmentLength)
        def list = Mock.prepareValueList(800)
        ArrayList<PersistValueMeta> returnPvmList = []
        def snowFlake = new SnowFlake(1, 1)
        def segmentBatch2 = new SegmentBatch2(snowFlake)
        def splitResult = segmentBatch2.split(list, returnPvmList)
        requestBuffer.put(splitResult.getFirst().segmentBytes())
        def replRequest = new ReplRequest(replPairAsMaster.slaveUuid, slot, ReplType.s_exists_chunk_segments, contentBytes, contentBytes.length)
        ReplReply r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.exists_chunk_segments)

        when:
        def malformedChunkContentBytes = new byte[17]
        replRequest.data = malformedChunkContentBytes
        def malformedChunkRequestBuffer = ByteBuffer.wrap(malformedChunkContentBytes)
        malformedChunkRequestBuffer.putInt(0)
        malformedChunkRequestBuffer.putInt(0)
        malformedChunkRequestBuffer.putInt(ConfForSlot.global.confChunk.onceReadSegmentCountWhenRepl)
        malformedChunkRequestBuffer.putInt(ConfForSlot.global.confChunk.segmentLength)
        malformedChunkRequestBuffer.put((byte) 1)
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        when:
        def zeroBatchChunkContentBytes = new byte[16]
        replRequest.data = zeroBatchChunkContentBytes
        def zeroBatchChunkRequestBuffer = ByteBuffer.wrap(zeroBatchChunkContentBytes)
        zeroBatchChunkRequestBuffer.putInt(0)
        zeroBatchChunkRequestBuffer.putInt(0)
        zeroBatchChunkRequestBuffer.putInt(0)
        zeroBatchChunkRequestBuffer.putInt(ConfForSlot.global.confChunk.segmentLength)
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        when:
        def invalidCountChunkContentBytes = new byte[16 + ConfForSlot.global.confChunk.segmentLength * 2]
        replRequest.data = invalidCountChunkContentBytes
        def invalidCountChunkRequestBuffer = ByteBuffer.wrap(invalidCountChunkContentBytes)
        invalidCountChunkRequestBuffer.putInt(0)
        invalidCountChunkRequestBuffer.putInt(2)
        invalidCountChunkRequestBuffer.putInt(1)
        invalidCountChunkRequestBuffer.putInt(ConfForSlot.global.confChunk.segmentLength)
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        when:
        def invalidRangeChunkContentBytes = new byte[16]
        replRequest.data = invalidRangeChunkContentBytes
        def invalidRangeChunkRequestBuffer = ByteBuffer.wrap(invalidRangeChunkContentBytes)
        invalidRangeChunkRequestBuffer.putInt(ConfForSlot.global.confChunk.maxSegmentNumber() - 1)
        invalidRangeChunkRequestBuffer.putInt(0)
        invalidRangeChunkRequestBuffer.putInt(2)
        invalidRangeChunkRequestBuffer.putInt(ConfForSlot.global.confChunk.segmentLength)
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        when:
        replRequest.data = contentBytes
        requestBuffer = ByteBuffer.wrap(contentBytes)
        requestBuffer.putInt(0)
        requestBuffer.putInt(1)
        requestBuffer.putInt(ConfForSlot.global.confChunk.onceReadSegmentCountWhenRepl)
        requestBuffer.putInt(ConfForSlot.global.confChunk.segmentLength)
        var segmentBatch = new SegmentBatch(snowFlake)
        def splitAndTightResult = segmentBatch.split(list, returnPvmList)
        requestBuffer.position(16).put(splitAndTightResult.getFirst().segmentBytes())
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.exists_chunk_segments)

        when:
        def badSegmentLength = ConfForSlot.global.confChunk.segmentLength + 128
        def badContentBytes = new byte[16 + badSegmentLength]
        replRequest.data = badContentBytes
        def badRequestBuffer = ByteBuffer.wrap(badContentBytes)
        badRequestBuffer.putInt(0)
        badRequestBuffer.putInt(1)
        badRequestBuffer.putInt(ConfForSlot.global.confChunk.onceReadSegmentCountWhenRepl)
        badRequestBuffer.putInt(badSegmentLength)
        badRequestBuffer.put(splitResult.getFirst().segmentBytes())
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        when:
        replRequest.data = contentBytes
        requestBuffer.position(0)
        requestBuffer.putInt(ConfForSlot.global.confChunk.maxSegmentNumber() - ConfForSlot.global.confChunk.onceReadSegmentCountWhenRepl)
        requestBuffer.position(16)
        requestBuffer.put(new byte[4096])
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.exists_wal)

        when:
        requestBuffer.position(0)
        requestBuffer.putInt(ConfForSlot.global.confChunk.onceReadSegmentCountWhenRepl * 1023)
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isEmpty()

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test as slave handle s exists wal'() {
        given:
        def ctx = setupSlaveContext()
        def localPersist = ctx.localPersist
        def oneSlot = ctx.oneSlot
        def replPairAsMaster = ctx.replPairAsMaster
        def masterUuid = ctx.masterUuid
        def x = ctx.x

        and:
        oneSlot.createReplPairAsSlave('localhost', 6379)
        oneSlot.onlyOneReplPairAsSlave.setRemoteReplProperties(ConfForSlot.global.generateReplProperties())
        oneSlot.metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(masterUuid, true, 0, 0L)

        when:
        def contentBytes = new byte[8 + 2 * Wal.ONE_GROUP_BUFFER_SIZE]
        def requestBuffer = ByteBuffer.wrap(contentBytes)
        requestBuffer.putInt(0)
        requestBuffer.putInt(Wal.ONE_GROUP_BUFFER_SIZE)
        def vList2 = Mock.prepareValueList(20, 0)
        var vEncodedBytes = vList2[-1].encode(true)
        requestBuffer.put(vEncodedBytes)
        def replRequest = new ReplRequest(replPairAsMaster.slaveUuid, slot, ReplType.s_exists_wal, contentBytes, contentBytes.length)
        ReplReply r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.exists_wal)

        when:
        contentBytes = new byte[9]
        replRequest.data = contentBytes
        requestBuffer = ByteBuffer.wrap(contentBytes)
        requestBuffer.putInt(0)
        requestBuffer.putInt(0)
        requestBuffer.put((byte) 1)
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        when:
        def invalidWalSlot = findKeyMustInSlot(slot, 'wal-invalid-')
        def invalidWalKey = invalidWalSlot.rawKey()
        def invalidWalCv = new CompressedValue()
        invalidWalCv.seq = 12L
        invalidWalCv.keyHash = invalidWalSlot.keyHash()
        invalidWalCv.compressedData = new byte[10]
        def invalidWalV = new Wal.V(12L, invalidWalSlot.bucketIndex(), invalidWalSlot.keyHash(),
                CompressedValue.NO_EXPIRE, CompressedValue.NULL_DICT_SEQ,
                invalidWalKey, invalidWalCv.encode(), false)
        contentBytes = new byte[8 + 2 * Wal.ONE_GROUP_BUFFER_SIZE]
        replRequest.data = contentBytes
        requestBuffer = ByteBuffer.wrap(contentBytes)
        requestBuffer.putInt(-1)
        requestBuffer.putInt(Wal.ONE_GROUP_BUFFER_SIZE)
        requestBuffer.put(invalidWalV.encode(true))
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)
        oneSlot.get(invalidWalKey, invalidWalSlot.bucketIndex(), invalidWalSlot.keyHash()) == null

        when:
        contentBytes = new byte[4]
        replRequest.data = contentBytes
        requestBuffer = ByteBuffer.wrap(contentBytes)
        requestBuffer.putInt(1023)
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isEmpty()

        when:
        contentBytes = new byte[4]
        replRequest.data = contentBytes
        requestBuffer = ByteBuffer.wrap(contentBytes)
        requestBuffer.putInt(1024)
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.exists_wal)

        when:
        def walGroupNumber = Wal.calcWalGroupNumber()
        requestBuffer.position(0)
        requestBuffer.putInt(walGroupNumber - 1)
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.exists_all_done)

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test as slave handle s incremental big string'() {
        given:
        def ctx = setupSlaveContext()
        def localPersist = ctx.localPersist
        def oneSlot = ctx.oneSlot
        def replPairAsMaster = ctx.replPairAsMaster
        def masterUuid = ctx.masterUuid
        def x = ctx.x

        and:
        oneSlot.createReplPairAsSlave('localhost', 6379)
        oneSlot.onlyOneReplPairAsSlave.setRemoteReplProperties(ConfForSlot.global.generateReplProperties())
        oneSlot.metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(masterUuid, true, 0, 0L)

        when:
        def bigStringUuid = 1L
        def bigStringKey = 'big-string'
        def contentBytes = new byte[8 + 4 + bigStringKey.length() + 1024]
        def requestBuffer = ByteBuffer.wrap(contentBytes)
        requestBuffer.putLong(bigStringUuid)
        requestBuffer.putInt(bigStringKey.length())
        requestBuffer.put(bigStringKey.getBytes())
        requestBuffer.put(new byte[1024])
        def replRequest = new ReplRequest(replPairAsMaster.slaveUuid, slot, ReplType.s_incremental_big_string, contentBytes, contentBytes.length)
        ReplReply r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isEmpty()

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test as slave handle s exists big string'() {
        given:
        def ctx = setupSlaveContext()
        def localPersist = ctx.localPersist
        def oneSlot = ctx.oneSlot
        def replPairAsMaster = ctx.replPairAsMaster
        def masterUuid = ctx.masterUuid
        def x = ctx.x

        and:
        oneSlot.createReplPairAsSlave('localhost', 6379)
        oneSlot.onlyOneReplPairAsSlave.setRemoteReplProperties(ConfForSlot.global.generateReplProperties())
        oneSlot.metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(masterUuid, true, 0, 0L)

        when:
        def contentBytes = new byte[4 + 4 + 1]
        def requestBuffer = ByteBuffer.wrap(contentBytes)
        requestBuffer.putInt(0)
        requestBuffer.putInt(0)
        requestBuffer.put((byte) 1)
        def replRequest = new ReplRequest(replPairAsMaster.slaveUuid, slot, ReplType.s_exists_big_string, contentBytes, contentBytes.length)
        ReplReply r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.exists_big_string)

        when:
        contentBytes = new byte[4 + 4 + 1]
        replRequest.data = contentBytes
        requestBuffer = ByteBuffer.wrap(contentBytes)
        requestBuffer.putInt(-1)
        requestBuffer.putInt(0)
        requestBuffer.put((byte) 1)
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        when:
        contentBytes = new byte[4 + 4 + 1]
        replRequest.data = contentBytes
        requestBuffer = ByteBuffer.wrap(contentBytes)
        requestBuffer.putInt(0)
        requestBuffer.putInt(0)
        requestBuffer.put((byte) 2)
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        when:
        requestBuffer.position(0)
        requestBuffer.putInt(1)
        requestBuffer.putInt(0)
        requestBuffer.put((byte) 0)
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.exists_big_string)

        when:
        requestBuffer.position(0)
        requestBuffer.putInt(ConfForSlot.global.confBucket.bucketsPerSlot - 1)
        requestBuffer.putInt(0)
        requestBuffer.put((byte) 1)
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.exists_short_string)

        when:
        def bigKey1Bytes = 'big-string-key-a'.bytes
        def bigKey2Bytes = 'big-string-key-b'.bytes
        contentBytes = new byte[4 + 4 + 1 + (8 + 8 + 4 + bigKey1Bytes.length + 4 + 1024) + (8 + 8 + 4 + bigKey2Bytes.length + 4 + 1024)]
        replRequest.data = contentBytes
        requestBuffer = ByteBuffer.wrap(contentBytes)
        requestBuffer.putInt(0)
        requestBuffer.putInt(2)
        requestBuffer.put((byte) 1)
        requestBuffer.putLong(1L)
        requestBuffer.putLong(1L)
        requestBuffer.putInt(bigKey1Bytes.length)
        requestBuffer.put(bigKey1Bytes)
        requestBuffer.putInt(1024)
        requestBuffer.position(requestBuffer.position() + 1024)
        requestBuffer.putLong(2L)
        requestBuffer.putLong(2L)
        requestBuffer.putInt(bigKey2Bytes.length)
        requestBuffer.put(bigKey2Bytes)
        requestBuffer.putInt(1024)
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.exists_big_string)

        when:
        requestBuffer.put(4 + 4, (byte) 0)
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.exists_big_string)

        when:
        requestBuffer.position(0)
        requestBuffer.putInt(ConfForSlot.global.confBucket.bucketsPerSlot - 1)
        requestBuffer.put(4 + 4, (byte) 1)
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.exists_short_string)

        when:
        contentBytes = new byte[4 + 4 + 1]
        replRequest.data = contentBytes
        requestBuffer = ByteBuffer.wrap(contentBytes)
        requestBuffer.putInt(0)
        requestBuffer.putInt(-1)
        requestBuffer.put((byte) 1)
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        when:
        contentBytes = new byte[4 + 4]
        replRequest.data = contentBytes
        requestBuffer = ByteBuffer.wrap(contentBytes)
        requestBuffer.putInt(0)
        requestBuffer.putInt(0)
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        when:
        contentBytes = new byte[4 + 4 + 1 + 1]
        replRequest.data = contentBytes
        requestBuffer = ByteBuffer.wrap(contentBytes)
        requestBuffer.putInt(0)
        requestBuffer.putInt(0)
        requestBuffer.put((byte) 1)
        requestBuffer.put((byte) 1)
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        when:
        contentBytes = new byte[4 + 4 + 1 + 8]
        replRequest.data = contentBytes
        requestBuffer = ByteBuffer.wrap(contentBytes)
        requestBuffer.putInt(0)
        requestBuffer.putInt(1)
        requestBuffer.put((byte) 1)
        requestBuffer.putLong(1L)
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        when:
        contentBytes = new byte[4 + 4 + 1 + 8 + 8 + 4 + 1]
        replRequest.data = contentBytes
        requestBuffer = ByteBuffer.wrap(contentBytes)
        requestBuffer.putInt(0)
        requestBuffer.putInt(1)
        requestBuffer.put((byte) 1)
        requestBuffer.putLong(1L)
        requestBuffer.putLong(2L)
        requestBuffer.putInt(2)
        requestBuffer.put((byte) 1)
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        when:
        // key length must be > 0; an empty key is rejected
        contentBytes = new byte[4 + 4 + 1 + 8 + 8 + 4 + 4]
        replRequest.data = contentBytes
        requestBuffer = ByteBuffer.wrap(contentBytes)
        requestBuffer.putInt(0)
        requestBuffer.putInt(1)
        requestBuffer.put((byte) 1)
        requestBuffer.putLong(1L)
        requestBuffer.putLong(2L)
        requestBuffer.putInt(0)
        requestBuffer.putInt(0)
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        when:
        def inMemoryGetSet = new InMemoryGetSet()
        x.byPassGetSet = inMemoryGetSet
        def s = findKeyMustInSlot(slot, "exists_big_string_uuids_bucket_index_" + 0)
        oneSlot.onlyOneReplPairAsSlave.clearExistsBigStringSentIds(0)
        r = x.fetchExistsBigString(slot, 0)
        then:
        r.isReplType(ReplType.exists_big_string)

        when: 'continuation chunk on same bucket tracks sent ids in-memory without touching user keyspace'
        def uuidSetReads = new AtomicInteger()
        def countingGetSet = new InMemoryGetSet() {
            @Override
            OneSlot.BufOrCompressedValue getBuf(short sl, String key, int bucketIndex, long keyHash) {
                if (key == s.rawKey()) {
                    uuidSetReads.incrementAndGet()
                }
                return super.getBuf(sl, key, bucketIndex, keyHash)
            }
        }
        x.byPassGetSet = countingGetSet
        def contKeyBytes = 'big-string-cont-key'.bytes
        def contContent = ByteBuffer.allocate(4 + 4 + 1 + 8 + 8 + 4 + contKeyBytes.length + 4 + 16)
                .putInt(0)
                .putInt(1)
                .put((byte) 0)
                .putLong(77L)
                .putLong(88L)
                .putInt(contKeyBytes.length)
                .put(contKeyBytes)
                .putInt(16)
                .put(new byte[16])
                .array()
        replRequest.data = contContent
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.exists_big_string)
        uuidSetReads.get() == 0
        r.buffer().getArray().length == Repl.HEADER_LENGTH + 4 + 16

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test as slave handle s exists big string applies to a readonly migrating slot'() {
        given:
        def ctx = setupSlaveContext()
        def localPersist = ctx.localPersist
        def oneSlot = ctx.oneSlot
        def replPairAsMaster = ctx.replPairAsMaster
        def masterUuid = ctx.masterUuid
        def x = ctx.x

        and:
        oneSlot.createReplPairAsSlave('localhost', 6379)
        oneSlot.onlyOneReplPairAsSlave.setRemoteReplProperties(ConfForSlot.global.generateReplProperties())
        oneSlot.metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(masterUuid, true, 0, 0L)
        // simulate migration-in: the target slot is readonly during the exists phase
        oneSlot.setReadonly(true)

        when: 'apply one big-string entry while the slot is readonly'
        def keyBytes = 'big-key-a'.bytes
        def payload = new byte[16]
        def contentBytes = new byte[4 + 4 + 1 + (8 + 8 + 4 + keyBytes.length + 4 + payload.length)]
        def buf = ByteBuffer.wrap(contentBytes)
        buf.putInt(0)      // bucket index
        buf.putInt(1)      // big string count
        buf.put((byte) 1)  // current bucket done
        buf.putLong(1L)    // uuid
        buf.putLong(1L)    // key hash
        buf.putInt(keyBytes.length)
        buf.put(keyBytes)
        buf.putInt(payload.length)
        buf.put(payload)
        def replRequest = new ReplRequest(replPairAsMaster.slaveUuid, slot, ReplType.s_exists_big_string, contentBytes, contentBytes.length)
        ReplReply r = x.handleRepl(replRequest) as ReplReply

        then: 'the apply succeeds (bookkeeping write bypasses readonly), not a ReadonlyException error'
        r.isReplType(ReplType.exists_big_string)

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test as slave handle s exists short string'() {
        given:
        def ctx = setupSlaveContext()
        def localPersist = ctx.localPersist
        def oneSlot = ctx.oneSlot
        def replPairAsMaster = ctx.replPairAsMaster
        def masterUuid = ctx.masterUuid
        def x = ctx.x

        and:
        oneSlot.createReplPairAsSlave('localhost', 6379)
        oneSlot.onlyOneReplPairAsSlave.setRemoteReplProperties(ConfForSlot.global.generateReplProperties())
        oneSlot.metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(masterUuid, true, 0, 0L)

        when:
        def contentBytes = new byte[4]
        def replRequest = new ReplRequest(replPairAsMaster.slaveUuid, slot, ReplType.s_exists_short_string, contentBytes, contentBytes.length)
        ReplReply r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.exists_short_string)

        when:
        contentBytes = new byte[4]
        replRequest.data = contentBytes
        def requestBuffer = ByteBuffer.wrap(contentBytes)
        requestBuffer.putInt(-1)
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        when:
        def invalidShortStringSlot = findKeyMustInSlot(slot, 'short-string-invalid-')
        def invalidShortStringKey = invalidShortStringSlot.rawKey()
        def invalidShortStringCv = new CompressedValue()
        invalidShortStringCv.seq = 11L
        invalidShortStringCv.keyHash = invalidShortStringSlot.keyHash()
        invalidShortStringCv.compressedData = new byte[10]
        def invalidShortStringCvEncoded = invalidShortStringCv.encode()
        def invalidShortStringEncodedLength = 8 + 8 + 8 + 4 + invalidShortStringKey.length() + 4 + invalidShortStringCvEncoded.length
        contentBytes = new byte[4 + 4 + invalidShortStringEncodedLength]
        replRequest.data = contentBytes
        requestBuffer = ByteBuffer.wrap(contentBytes)
        requestBuffer.putInt(-1)
        requestBuffer.putInt(invalidShortStringEncodedLength)
        requestBuffer.putLong(invalidShortStringCv.seq)
        requestBuffer.putLong(invalidShortStringCv.keyHash)
        requestBuffer.putLong(0L)
        requestBuffer.putInt(invalidShortStringKey.length())
        requestBuffer.put(invalidShortStringKey.bytes)
        requestBuffer.putInt(invalidShortStringCvEncoded.length)
        requestBuffer.put(invalidShortStringCvEncoded)
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)
        oneSlot.get(invalidShortStringKey, invalidShortStringSlot.bucketIndex(), invalidShortStringSlot.keyHash()) == null

        when:
        var keyTest = 'key:000000000001'
        def cv = new CompressedValue()
        cv.seq = 1L
        cv.keyHash = KeyHash.hash(keyTest.bytes)
        cv.compressedData = new byte[10]
        def cvEncoded = cv.encode()
        contentBytes = new byte[4 + 4 + 48 + cvEncoded.length]
        replRequest.data = contentBytes
        requestBuffer = ByteBuffer.wrap(contentBytes)
        requestBuffer.putInt(0)
        requestBuffer.putInt(48 + cvEncoded.length)
        requestBuffer.putLong(cv.seq)
        requestBuffer.putLong(cv.keyHash)
        requestBuffer.putLong(0L)
        requestBuffer.putInt(16)
        requestBuffer.put(keyTest.bytes)
        requestBuffer.putInt(cvEncoded.length)
        requestBuffer.put(cvEncoded)
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.exists_short_string)

        when:
        def walGroupNumber = Wal.calcWalGroupNumber()
        requestBuffer.position(0)
        requestBuffer.putInt(walGroupNumber - 1)
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.exists_chunk_segments)

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test as slave handle s exists dict'() {
        given:
        def ctx = setupSlaveContext()
        def localPersist = ctx.localPersist
        def oneSlot = ctx.oneSlot
        def replPairAsMaster = ctx.replPairAsMaster
        def masterUuid = ctx.masterUuid
        def x = ctx.x

        and:
        oneSlot.createReplPairAsSlave('localhost', 6379)
        oneSlot.onlyOneReplPairAsSlave.setRemoteReplProperties(ConfForSlot.global.generateReplProperties())
        oneSlot.metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(masterUuid, true, 0, 0L)
        def dictMap = DictMap.instance
        dictMap.initDictMap(Consts.persistDir)

        when:
        def contentBytes = new byte[4]
        def replRequest = new ReplRequest(replPairAsMaster.slaveUuid, slot, ReplType.s_exists_dict, contentBytes, contentBytes.length)
        ReplReply r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.exists_big_string)

        when:
        def dict1 = new Dict(new byte[10])
        def dict2 = new Dict(new byte[20])
        def encoded1 = dict1.encode('k1')
        def encoded2 = dict2.encode('k2')
        contentBytes = new byte[4 + 4 + encoded1.length + 4 + encoded2.length]
        replRequest.data = contentBytes
        def requestBuffer = ByteBuffer.wrap(contentBytes)
        requestBuffer.putInt(2)
        requestBuffer.putInt(encoded1.length)
        requestBuffer.put(encoded1)
        requestBuffer.putInt(encoded2.length)
        requestBuffer.put(encoded2)
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.exists_big_string)
        dictMap.getDict('k1') != null
        dictMap.getDict('k2') != null

        cleanup:
        dictMap.cleanUp()
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test as slave handle s exists all done'() {
        given:
        def ctx = setupSlaveContext()
        def localPersist = ctx.localPersist
        def oneSlot = ctx.oneSlot
        def replPairAsMaster = ctx.replPairAsMaster
        def masterUuid = ctx.masterUuid
        def x = ctx.x

        and:
        oneSlot.createReplPairAsSlave('localhost', 6379)
        oneSlot.onlyOneReplPairAsSlave.setRemoteReplProperties(ConfForSlot.global.generateReplProperties())
        oneSlot.metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(masterUuid, true, 0, 0L)

        when:
        def contentBytes = [0] as byte[]
        def replRequest = new ReplRequest(replPairAsMaster.slaveUuid, slot, ReplType.s_exists_all_done, contentBytes, contentBytes.length)
        ReplReply r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.catch_up)
        oneSlot.metaChunkSegmentIndex.isExistsDataAllFetched()

        when:
        contentBytes = new byte[0]
        replRequest.data = contentBytes
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        when:
        contentBytes = [1] as byte[]
        replRequest.data = contentBytes
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        when:
        contentBytes = [0, 0] as byte[]
        replRequest.data = contentBytes
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test as slave handle s catch up'() {
        given:
        def ctx = setupSlaveContext()
        def localPersist = ctx.localPersist
        def oneSlot = ctx.oneSlot
        def replPairAsMaster = ctx.replPairAsMaster
        def masterUuid = ctx.masterUuid
        def x = ctx.x
        def metaChunkSegmentIndex = oneSlot.metaChunkSegmentIndex
        def binlogOneSegmentLength = ConfForSlot.global.confRepl.binlogOneSegmentLength

        and:
        oneSlot.createReplPairAsSlave('localhost', 6379)
        oneSlot.onlyOneReplPairAsSlave.setRemoteReplProperties(ConfForSlot.global.generateReplProperties())
        metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(masterUuid, true, 0, 0L)

        when:
        metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(masterUuid, true, 0, 0L)
        int n = 0
        def vList = Mock.prepareValueList(10)
        for (v in vList) {
            n += new XWalV(v).encodedLength()
        }
        def contentBytes = new byte[1 + 4 + 8 + 4 + 8 + 4 + n]
        def requestBuffer = ByteBuffer.wrap(contentBytes)
        requestBuffer.put((byte) 0)
        requestBuffer.putInt(0)
        requestBuffer.putLong(0)
        requestBuffer.putInt(0)
        requestBuffer.putLong(n)
        requestBuffer.putInt(n)
        for (v in vList) {
            def encoded = new XWalV(v).encodeWithType()
            requestBuffer.put(encoded)
        }
        def replRequest = new ReplRequest(replPairAsMaster.slaveUuid, slot, ReplType.s_catch_up, contentBytes, contentBytes.length)
        ReplReply r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isEmpty()

        when:
        contentBytes = new byte[1 + 4 + 8 + 4 + 8 + 4 + n + 1]
        replRequest.data = contentBytes
        requestBuffer = ByteBuffer.wrap(contentBytes)
        requestBuffer.put((byte) 0)
        requestBuffer.putInt(0)
        requestBuffer.putLong(0)
        requestBuffer.putInt(0)
        requestBuffer.putLong(n)
        requestBuffer.putInt(n)
        for (v in vList) {
            def encoded = new XWalV(v).encodeWithType()
            requestBuffer.put(encoded)
        }
        requestBuffer.put((byte) 1)
        metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(masterUuid, true, 0, 0L)
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        when:
        contentBytes = new byte[1 + 4 + 8 + 4 + 8 + 4]
        replRequest.data = contentBytes
        requestBuffer = ByteBuffer.wrap(contentBytes)
        requestBuffer.put((byte) 0)
        requestBuffer.putInt(0)
        requestBuffer.putLong(0)
        requestBuffer.putInt(0)
        requestBuffer.putLong(0)
        requestBuffer.putInt(0)
        metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(masterUuid, true, 0, 0L)
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        when:
        def oldCatchUpOffsetMinDiff = ConfForSlot.global.confRepl.catchUpOffsetMinDiff
        ConfForSlot.global.confRepl.catchUpOffsetMinDiff = n
        oneSlot.setCanRead(false)
        contentBytes = new byte[1 + 4 + 8 + 4 + 8 + 4 + n]
        replRequest.data = contentBytes
        requestBuffer = ByteBuffer.wrap(contentBytes)
        requestBuffer.put((byte) 0)
        requestBuffer.putInt(0)
        requestBuffer.putLong(0)
        requestBuffer.putInt(0)
        requestBuffer.putLong(n + 1L)
        requestBuffer.putInt(n)
        for (v in vList) {
            def encoded = new XWalV(v).encodeWithType()
            requestBuffer.put(encoded)
        }
        metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(masterUuid, true, 0, 0L)
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isEmpty()
        oneSlot.isCanRead()

        when:
        contentBytes[0] = (byte) 2
        metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(masterUuid, true, 0, 0L)
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        when:
        ConfForSlot.global.confRepl.catchUpOffsetMinDiff = oldCatchUpOffsetMinDiff
        contentBytes = new byte[1 + 4 + 8 + 4 + 8 + 4 + binlogOneSegmentLength]
        replRequest.data = contentBytes
        requestBuffer = ByteBuffer.wrap(contentBytes)
        requestBuffer.put((byte) 0)
        requestBuffer.putInt(0)
        requestBuffer.putLong(0)
        requestBuffer.putInt(0)
        requestBuffer.putLong(binlogOneSegmentLength * 2)
        requestBuffer.putInt(binlogOneSegmentLength)
        int mockSkipN = 0
        for (v in vList) {
            def encoded = new XWalV(v).encodeWithType()
            mockSkipN = encoded.length
            requestBuffer.put(encoded)
        }
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.catch_up)
        oneSlot.metaChunkSegmentIndex.masterBinlogFileIndexAndOffset.fileIndex() == 0
        oneSlot.metaChunkSegmentIndex.masterBinlogFileIndexAndOffset.offset() == binlogOneSegmentLength

        when:
        requestBuffer.position(1 + 4)
        requestBuffer.putLong(binlogOneSegmentLength)
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.catch_up)

        when:
        requestBuffer.position(1 + 4)
        requestBuffer.putLong(0)
        requestBuffer.putInt(0)
        requestBuffer.putLong(binlogOneSegmentLength - 1)
        requestBuffer.putInt(binlogOneSegmentLength)
        metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(masterUuid, true, 0, mockSkipN)
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isEmpty()

        when:
        requestBuffer.position(1 + 4)
        requestBuffer.putLong(0)
        requestBuffer.putInt(1)
        requestBuffer.putLong(binlogOneSegmentLength)
        requestBuffer.putInt(binlogOneSegmentLength)
        metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(masterUuid, true, 0, 0)
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.catch_up)

        when:
        contentBytes[0] = (byte) 1
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.catch_up)

        when:
        def binlogOneFileMaxLength = ConfForSlot.global.confRepl.binlogOneFileMaxLength
        requestBuffer.position(1 + 4)
        requestBuffer.putLong(binlogOneFileMaxLength - binlogOneSegmentLength)
        requestBuffer.putInt(1)
        requestBuffer.putLong(binlogOneSegmentLength)
        requestBuffer.putInt(binlogOneSegmentLength)
        metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(masterUuid, true, 0, 0)
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isEmpty()

        when:
        requestBuffer.position(1 + 4)
        requestBuffer.putLong(0)
        requestBuffer.putInt(1)
        requestBuffer.putLong(binlogOneSegmentLength)
        requestBuffer.putInt(1)
        requestBuffer.put((byte) 0)
        metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(masterUuid, true, 0, 0)
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        when:
        replRequest.slot = 0
        contentBytes = new byte[13]
        replRequest.data = contentBytes
        contentBytes[0] = (byte) 1
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isEmpty()
        oneSlot.onlyOneReplPairAsSlave.allCaughtUp && oneSlot.onlyOneReplPairAsSlave.masterReadonly

        when:
        contentBytes[0] = (byte) 0
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isEmpty()
        oneSlot.onlyOneReplPairAsSlave.allCaughtUp && !oneSlot.onlyOneReplPairAsSlave.masterReadonly

        when:
        contentBytes[0] = (byte) 2
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        when:
        contentBytes = new byte[2]
        replRequest.data = contentBytes
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isEmpty()

        when:
        contentBytes = [1, 0] as byte[]
        replRequest.data = contentBytes
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        cleanup:
        ConfForSlot.global.confRepl.catchUpOffsetMinDiff = 1024 * 1024
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test as slave handle pong trigger catch up'() {
        given:
        def ctx = setupSlaveContext()
        def localPersist = ctx.localPersist
        def oneSlot = ctx.oneSlot
        def replPairAsMaster = ctx.replPairAsMaster
        def masterUuid = ctx.masterUuid
        def x = ctx.x
        def metaChunkSegmentIndex = oneSlot.metaChunkSegmentIndex

        and:
        oneSlot.createReplPairAsSlave('localhost', 6379)
        oneSlot.onlyOneReplPairAsSlave.setRemoteReplProperties(ConfForSlot.global.generateReplProperties())
        metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(masterUuid, true, 0, 0L)
        def pong = new Pong('localhost:6379')

        when:
        def replRequest = mockReplRequest(replPairAsMaster, ReplType.pong, pong)
        metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(masterUuid, false, 0, 0L)
        ReplReply r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isEmpty()

        when:
        metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(masterUuid, true, 0, 0L)
        oneSlot.onlyOneReplPairAsSlave.lastGetCatchUpResponseMillis = 0
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isEmpty()

        when:
        metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(masterUuid, true, 0, 0L)
        oneSlot.onlyOneReplPairAsSlave.lastGetCatchUpResponseMillis = System.currentTimeMillis() - 1000
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isEmpty()

        when:
        oneSlot.onlyOneReplPairAsSlave.lastGetCatchUpResponseMillis = System.currentTimeMillis() - 10000
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isEmpty()

        when:
        replRequest = mockReplRequest(replPairAsMaster, ReplType.byeBye, new Pong('localhost:6379:extra'))
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }


    def 'test handle repl rejects malformed exists short string payload'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        and:
        ConfForGlobal.indexWorkers = (byte) 1
        localPersist.startIndexHandlerPool()
        Thread.sleep(1000)

        and:
        oneSlot.createReplPairAsSlave('localhost', 6379)

        def contentBytes = ByteBuffer.allocate(5)
                .putInt(0)
                .put((byte) 1)
                .array()
        def replRequest = new ReplRequest(oneSlot.masterUuid, slot, ReplType.s_exists_short_string, contentBytes, contentBytes.length)

        def x = new XGroup(null, null, null)
        x.from(BaseCommand.mockAGroup())
        x.replPair = null

        when:
        ReplReply r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)
        errorMessage(r).contains('remote repl properties missing before short string')

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test handle repl rejects too short exists short string payload'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        and:
        oneSlot.createReplPairAsSlave('localhost', 6379)

        def contentBytes = new byte[3]
        def replRequest = new ReplRequest(oneSlot.masterUuid, slot, ReplType.s_exists_short_string, contentBytes, contentBytes.length)

        def x = new XGroup(null, null, null)
        x.from(BaseCommand.mockAGroup())
        x.replPair = null

        when:
        ReplReply r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test handle repl rejects exists short string wal group out of range'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        and:
        def slaveUuid = 11L
        oneSlot.createIfNotExistReplPairAsMaster(slaveUuid, 'localhost', 6380)

        def x = new XGroup(null, null, null)
        x.from(BaseCommand.mockAGroup())
        x.replPair = null

        when:
        def negativeBytes = ByteBuffer.allocate(4)
                .putInt(-1)
                .array()
        ReplReply r = x.handleRepl(new ReplRequest(slaveUuid, slot, ReplType.exists_short_string, negativeBytes, negativeBytes.length)) as ReplReply
        then:
        r.isReplType(ReplType.error)
        errorMessage(r).contains('exists short string wal group index invalid')

        when:
        def tooLargeBytes = ByteBuffer.allocate(4)
                .putInt(Wal.calcWalGroupNumber())
                .array()
        r = x.handleRepl(new ReplRequest(slaveUuid, slot, ReplType.exists_short_string, tooLargeBytes, tooLargeBytes.length)) as ReplReply
        then:
        r.isReplType(ReplType.error)
        errorMessage(r).contains('exists short string wal group index invalid')

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test handle repl rejects malformed exists dict payload'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        and:
        oneSlot.createReplPairAsSlave('localhost', 6379)

        def contentBytes = ByteBuffer.allocate(4)
                .putInt(-1)
                .array()
        def replRequest = new ReplRequest(oneSlot.masterUuid, slot, ReplType.s_exists_dict, contentBytes, contentBytes.length)

        def x = new XGroup(null, null, null)
        x.from(BaseCommand.mockAGroup())
        x.replPair = null

        when:
        ReplReply r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test handle repl rejects too short exists dict payload'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        and:
        ConfForGlobal.indexWorkers = (byte) 1
        localPersist.startIndexHandlerPool()
        Thread.sleep(1000)

        and:
        oneSlot.createReplPairAsSlave('localhost', 6379)

        def contentBytes = new byte[3]
        def replRequest = new ReplRequest(oneSlot.masterUuid, slot, ReplType.s_exists_dict, contentBytes, contentBytes.length)

        def x = new XGroup(null, null, null)
        x.from(BaseCommand.mockAGroup())
        x.replPair = null

        when:
        ReplReply r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test handle repl rejects malformed exists dict payload before saving dict'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        and:
        ConfForGlobal.indexWorkers = (byte) 1
        localPersist.startIndexHandlerPool()
        Thread.sleep(1000)

        and:
        def dictMap = DictMap.instance
        dictMap.initDictMap(Consts.persistDir)
        dictMap.clearAll()

        and:
        oneSlot.createReplPairAsSlave('localhost', 6379)

        def dict = new Dict(new byte[10])
        def encoded = dict.encode('key:')
        def contentBytes = ByteBuffer.allocate(4 + 4 + encoded.length + 1)
                .putInt(1)
                .putInt(encoded.length)
                .put(encoded)
                .put((byte) 7)
                .array()
        def replRequest = new ReplRequest(oneSlot.masterUuid, slot, ReplType.s_exists_dict, contentBytes, contentBytes.length)

        def x = new XGroup(null, null, null)
        x.from(BaseCommand.mockAGroup())
        x.replPair = null

        when:
        ReplReply r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)
        errorMessage(r).contains('dict payload has trailing bytes')
        dictMap.getDict('key:') == null
        dictMap.dictSize() == 0

        cleanup:
        dictMap.clearAll()
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test handle repl rejects exists wal before remote repl properties ready'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        and:
        ConfForGlobal.indexWorkers = (byte) 1
        localPersist.startIndexHandlerPool()
        Thread.sleep(1000)

        and:
        oneSlot.createReplPairAsSlave('localhost', 6379)

        def contentBytes = ByteBuffer.allocate(4)
                .putInt(0)
                .array()
        def replRequest = new ReplRequest(oneSlot.masterUuid, slot, ReplType.s_exists_wal, contentBytes, contentBytes.length)

        def x = new XGroup(null, null, null)
        x.from(BaseCommand.mockAGroup())
        x.replPair = null

        when:
        ReplReply r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)
        errorMessage(r).contains('remote repl properties missing before wal')

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test handle repl rejects chunk segments before remote repl properties ready'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        and:
        ConfForGlobal.indexWorkers = (byte) 1
        localPersist.startIndexHandlerPool()
        Thread.sleep(1000)

        and:
        oneSlot.createReplPairAsSlave('localhost', 6379)

        def contentBytes = ByteBuffer.allocate(16)
                .putInt(0)
                .putInt(0)
                .putInt(ConfForSlot.global.confChunk.onceReadSegmentCountWhenRepl)
                .putInt(ConfForSlot.global.confChunk.segmentLength)
                .array()
        def replRequest = new ReplRequest(oneSlot.masterUuid, slot, ReplType.s_exists_chunk_segments, contentBytes, contentBytes.length)

        def x = new XGroup(null, null, null)
        x.from(BaseCommand.mockAGroup())
        x.replPair = null

        when:
        ReplReply r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)
        errorMessage(r).contains('remote repl properties missing before chunk segments')

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test handle repl rejects exists big string before remote repl properties ready'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        and:
        ConfForGlobal.indexWorkers = (byte) 1
        localPersist.startIndexHandlerPool()
        Thread.sleep(1000)

        and:
        oneSlot.createReplPairAsSlave('localhost', 6379)

        def contentBytes = ByteBuffer.allocate(9)
                .putInt(0)
                .putInt(0)
                .put((byte) 1)
                .array()
        def replRequest = new ReplRequest(oneSlot.masterUuid, slot, ReplType.s_exists_big_string, contentBytes, contentBytes.length)

        def x = new XGroup(null, null, null)
        x.from(BaseCommand.mockAGroup())
        x.replPair = null

        when:
        ReplReply r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)
        errorMessage(r).contains('remote repl properties missing before big string')

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test handle repl rejects malformed incremental big string payload'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        and:
        def masterUuid = 33L
        oneSlot.createReplPairAsSlave('localhost', 7379)
        def replPairAsMaster = ReplPairTest.mockAsMaster(masterUuid)
        replPairAsMaster.slaveUuid = oneSlot.masterUuid

        def x = new XGroup(null, null, null)
        x.from(BaseCommand.mockAGroup())
        x.replPair = null

        when:
        def tooShortBytes = new byte[8 + 4 - 1]
        ReplReply r = x.handleRepl(new ReplRequest(replPairAsMaster.slaveUuid, slot,
                ReplType.s_incremental_big_string, tooShortBytes, tooShortBytes.length)) as ReplReply
        then:
        r.isReplType(ReplType.error)
        errorMessage(r).contains('incremental big string payload too short')

        when:
        def invalidKeyLengthBytes = ByteBuffer.allocate(8 + 4)
                .putLong(1L)
                .putInt(1)
                .array()
        r = x.handleRepl(new ReplRequest(replPairAsMaster.slaveUuid, slot,
                ReplType.s_incremental_big_string, invalidKeyLengthBytes, invalidKeyLengthBytes.length)) as ReplReply
        then:
        r.isReplType(ReplType.error)
        errorMessage(r).contains('incremental big string key length invalid')

        when:
        def negativeKeyLengthBytes = ByteBuffer.allocate(8 + 4)
                .putLong(1L)
                .putInt(-1)
                .array()
        r = x.handleRepl(new ReplRequest(replPairAsMaster.slaveUuid, slot,
                ReplType.s_incremental_big_string, negativeKeyLengthBytes, negativeKeyLengthBytes.length)) as ReplReply
        then:
        r.isReplType(ReplType.error)
        errorMessage(r).contains('incremental big string key length invalid')

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test handle repl rejects malformed catch up positions'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        and:
        def masterUuid = 44L
        oneSlot.createReplPairAsSlave('localhost', 7379)
        oneSlot.metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(masterUuid, true, 0, 0L)

        def replPairAsMaster = ReplPairTest.mockAsMaster(masterUuid)
        replPairAsMaster.slaveUuid = oneSlot.masterUuid

        def x = new XGroup(null, null, null)
        x.from(BaseCommand.mockAGroup())
        x.replPair = null

        and:
        def v = Mock.prepareValueList(1).first()
        def segmentBytes = new XWalV(v).encodeWithType()

        when:
        def negativeFetchedFileIndexBytes = ByteBuffer.allocate(1 + 4 + 8 + 4 + 8 + 4 + segmentBytes.length)
                .put((byte) 0)
                .putInt(-1)
                .putLong(0L)
                .putInt(0)
                .putLong(segmentBytes.length)
                .putInt(segmentBytes.length)
                .put(segmentBytes)
                .array()
        ReplReply r = x.handleRepl(new ReplRequest(replPairAsMaster.slaveUuid, slot,
                ReplType.s_catch_up, negativeFetchedFileIndexBytes, negativeFetchedFileIndexBytes.length)) as ReplReply
        then:
        r.isReplType(ReplType.error)
        errorMessage(r).contains('catch up fetched file index invalid')

        when:
        def negativeFetchedOffsetBytes = ByteBuffer.allocate(1 + 4 + 8 + 4 + 8 + 4 + segmentBytes.length)
                .put((byte) 0)
                .putInt(0)
                .putLong(-1L)
                .putInt(0)
                .putLong(segmentBytes.length)
                .putInt(segmentBytes.length)
                .put(segmentBytes)
                .array()
        r = x.handleRepl(new ReplRequest(replPairAsMaster.slaveUuid, slot,
                ReplType.s_catch_up, negativeFetchedOffsetBytes, negativeFetchedOffsetBytes.length)) as ReplReply
        then:
        r.isReplType(ReplType.error)
        errorMessage(r).contains('catch up fetched offset invalid')

        when:
        def negativeCurrentFileIndexBytes = ByteBuffer.allocate(13)
                .put((byte) 0)
                .putInt(-1)
                .putLong(0L)
                .array()
        r = x.handleRepl(new ReplRequest(replPairAsMaster.slaveUuid, slot,
                ReplType.s_catch_up, negativeCurrentFileIndexBytes, negativeCurrentFileIndexBytes.length)) as ReplReply
        then:
        r.isReplType(ReplType.error)
        errorMessage(r).contains('catch up current file index invalid')

        when:
        def negativeCurrentOffsetBytes = ByteBuffer.allocate(13)
                .put((byte) 0)
                .putInt(0)
                .putLong(-1L)
                .array()
        r = x.handleRepl(new ReplRequest(replPairAsMaster.slaveUuid, slot,
                ReplType.s_catch_up, negativeCurrentOffsetBytes, negativeCurrentOffsetBytes.length)) as ReplReply
        then:
        r.isReplType(ReplType.error)
        errorMessage(r).contains('catch up current offset invalid')

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test handle repl rejects malformed master catch up positions'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        and:
        def slaveUuid = 55L
        oneSlot.createIfNotExistReplPairAsMaster(slaveUuid, 'localhost', 6380)

        def x = new XGroup(null, null, null)
        x.from(BaseCommand.mockAGroup())
        x.replPair = null

        when:
        def negativeFileIndexBytes = ByteBuffer.allocate(8 + 4 + 8 + 8)
                .putLong(oneSlot.masterUuid)
                .putInt(-1)
                .putLong(0L)
                .putLong(0L)
                .array()
        ReplReply r = x.handleRepl(new ReplRequest(slaveUuid, slot, ReplType.catch_up,
                negativeFileIndexBytes, negativeFileIndexBytes.length)) as ReplReply
        then:
        r.isReplType(ReplType.error)
        errorMessage(r).contains('catch up need fetch file index invalid')

        when:
        def negativeNeedFetchOffsetBytes = ByteBuffer.allocate(8 + 4 + 8 + 8)
                .putLong(oneSlot.masterUuid)
                .putInt(0)
                .putLong(-ConfForSlot.global.confRepl.binlogOneSegmentLength)
                .putLong(0L)
                .array()
        r = x.handleRepl(new ReplRequest(slaveUuid, slot, ReplType.catch_up,
                negativeNeedFetchOffsetBytes, negativeNeedFetchOffsetBytes.length)) as ReplReply
        then:
        r.isReplType(ReplType.error)
        errorMessage(r).contains('catch up need fetch offset invalid')

        when:
        def negativeLastUpdatedOffsetBytes = ByteBuffer.allocate(8 + 4 + 8 + 8)
                .putLong(oneSlot.masterUuid)
                .putInt(0)
                .putLong(0L)
                .putLong(-1L)
                .array()
        r = x.handleRepl(new ReplRequest(slaveUuid, slot, ReplType.catch_up,
                negativeLastUpdatedOffsetBytes, negativeLastUpdatedOffsetBytes.length)) as ReplReply
        then:
        r.isReplType(ReplType.error)
        errorMessage(r).contains('catch up last updated offset invalid')

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test handle repl rejects malformed hi positions'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        and:
        def masterUuid = 66L
        oneSlot.createReplPairAsSlave('localhost', 7379)
        def replPairAsMaster = ReplPairTest.mockAsMaster(masterUuid)
        replPairAsMaster.slaveUuid = oneSlot.masterUuid

        def x = new XGroup(null, null, null)
        x.from(BaseCommand.mockAGroup())
        x.replPair = null

        when:
        def hi = new Hi(replPairAsMaster.slaveUuid, masterUuid,
                new Binlog.FileIndexAndOffset(1, 1L),
                new Binlog.FileIndexAndOffset(0, 0L), 0)
        def replRequest = mockReplRequest(replPairAsMaster, ReplType.hi, hi)
        ByteBuffer.wrap(replRequest.data).putInt(16, -1)
        ReplReply r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)
        errorMessage(r).contains('hi current file index invalid')

        when:
        hi = new Hi(replPairAsMaster.slaveUuid, masterUuid,
                new Binlog.FileIndexAndOffset(1, 1L),
                new Binlog.FileIndexAndOffset(0, 0L), 0)
        replRequest = mockReplRequest(replPairAsMaster, ReplType.hi, hi)
        ByteBuffer.wrap(replRequest.data).putLong(20, -1L)
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)
        errorMessage(r).contains('hi current offset invalid')

        when:
        hi = new Hi(replPairAsMaster.slaveUuid, masterUuid,
                new Binlog.FileIndexAndOffset(1, 1L),
                new Binlog.FileIndexAndOffset(0, 0L), 0)
        replRequest = mockReplRequest(replPairAsMaster, ReplType.hi, hi)
        ByteBuffer.wrap(replRequest.data).putInt(28, -1)
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)
        errorMessage(r).contains('hi earliest file index invalid')

        when:
        hi = new Hi(replPairAsMaster.slaveUuid, masterUuid,
                new Binlog.FileIndexAndOffset(1, 1L),
                new Binlog.FileIndexAndOffset(0, 0L), 0)
        replRequest = mockReplRequest(replPairAsMaster, ReplType.hi, hi)
        ByteBuffer.wrap(replRequest.data).putLong(32, -1L)
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)
        errorMessage(r).contains('hi earliest offset invalid')

        when:
        hi = new Hi(replPairAsMaster.slaveUuid, masterUuid,
                new Binlog.FileIndexAndOffset(1, 1L),
                new Binlog.FileIndexAndOffset(0, 0L), 0)
        replRequest = mockReplRequest(replPairAsMaster, ReplType.hi, hi)
        ByteBuffer.wrap(replRequest.data).putInt(40, -1)
        r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isReplType(ReplType.error)
        errorMessage(r).contains('hi current segment index invalid')

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test handle repl rejects unaligned slave catch up offset before state change'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        and:
        def masterUuid = 99L
        oneSlot.createReplPairAsSlave('localhost', 7379)
        oneSlot.metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(masterUuid, true, 0, 0L)
        def replPairAsSlave = oneSlot.onlyOneReplPairAsSlave

        def replPairAsMaster = ReplPairTest.mockAsMaster(masterUuid)
        replPairAsMaster.slaveUuid = oneSlot.masterUuid

        def x = new XGroup(null, null, null)
        x.from(BaseCommand.mockAGroup())
        x.replPair = null

        and:
        def v = Mock.prepareValueList(1).first()
        def segmentBytes = new XWalV(v).encodeWithType()
        def unalignedOffset = 1L

        when:
        def contentBytes = ByteBuffer.allocate(1 + 4 + 8 + 4 + 8 + 4 + segmentBytes.length)
                .put((byte) 0)
                .putInt(0)
                .putLong(unalignedOffset)
                .putInt(0)
                .putLong(unalignedOffset + segmentBytes.length)
                .putInt(segmentBytes.length)
                .put(segmentBytes)
                .array()
        ReplReply r = x.handleRepl(new ReplRequest(replPairAsMaster.slaveUuid, slot,
                ReplType.s_catch_up, contentBytes, contentBytes.length)) as ReplReply
        then:
        r.isReplType(ReplType.error)
        errorMessage(r).contains('catch up fetched offset invalid')
        !replPairAsSlave.allCaughtUp
        replPairAsSlave.masterBinlogCurrentFileIndexAndOffset == null
        replPairAsSlave.slaveLastCatchUpBinlogFileIndexAndOffset == null

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test handle repl rejects short catch up segment before advancing slave offset'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        and:
        def masterUuid = 101L
        oneSlot.createReplPairAsSlave('localhost', 7379)
        oneSlot.metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(masterUuid, true, 0, 0L)
        def replPairAsSlave = oneSlot.onlyOneReplPairAsSlave

        def replPairAsMaster = ReplPairTest.mockAsMaster(masterUuid)
        replPairAsMaster.slaveUuid = oneSlot.masterUuid

        def x = new XGroup(null, null, null)
        x.from(BaseCommand.mockAGroup())
        x.replPair = null

        and:
        def v = Mock.prepareValueList(1).first()
        def segmentBytes = new XWalV(v).encodeWithType()
        def binlogOneSegmentLength = ConfForSlot.global.confRepl.binlogOneSegmentLength
        assert segmentBytes.length != binlogOneSegmentLength

        when:
        def contentBytes = ByteBuffer.allocate(1 + 4 + 8 + 4 + 8 + 4 + segmentBytes.length)
                .put((byte) 0)
                .putInt(0)
                .putLong(0L)
                .putInt(0)
                .putLong(binlogOneSegmentLength * 2L)
                .putInt(segmentBytes.length)
                .put(segmentBytes)
                .array()
        ReplReply r = x.handleRepl(new ReplRequest(replPairAsMaster.slaveUuid, slot,
                ReplType.s_catch_up, contentBytes, contentBytes.length)) as ReplReply

        then:
        r.isReplType(ReplType.error)
        errorMessage(r).contains('read segment length=')
        replPairAsSlave.slaveLastCatchUpBinlogFileIndexAndOffset == null
        oneSlot.metaChunkSegmentIndex.masterBinlogFileIndexAndOffset.offset() == 0L

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test finish catch up keeps captured scale up gate after role flag clears'() {
        given:
        def savedSlotNumber = ConfForGlobal.slotNumber
        def savedMasterSlotNumber = ConfForGlobal.masterSlotNumber

        LocalPersistTest.prepareLocalPersist((byte) 1, (short) 4)
        def localPersist = LocalPersist.instance
        for (short s = 0; s < 4; s++) {
            localPersist.fixSlotThreadId(s, Thread.currentThread().threadId())
            localPersist.oneSlot(s).canRead = false
        }

        and:
        ConfForGlobal.slotNumber = (short) 4
        ConfForGlobal.masterSlotNumber = (short) 2
        localPersist.resetScaleUpReadGate(2)
        def oneSlot = localPersist.oneSlot(slot)
        def masterUuid = 102L
        oneSlot.createReplPairAsSlave('localhost', 7379)
        oneSlot.metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(masterUuid, true, 0, 0L)
        def replPairAsSlave = oneSlot.onlyOneReplPairAsSlave

        def x = new XGroup(null, null, null)
        x.from(BaseCommand.mockAGroup())

        and: 'the role flag is cleared after dispatch but before completion'
        ConfForGlobal.masterSlotNumber = 0
        def binlogOneSegmentLength = ConfForSlot.global.confRepl.binlogOneSegmentLength
        def method = XGroup.getDeclaredMethod('finishSlaveCatchUpApply',
                Short.TYPE, ReplPair, OneSlot, MetaChunkSegmentIndex, Long.TYPE,
                Boolean.TYPE, Boolean.TYPE, Integer.TYPE, Long.TYPE, Integer.TYPE, Long.TYPE,
                Integer.TYPE, Integer.TYPE)
        method.accessible = true

        when:
        method.invoke(x, slot, replPairAsSlave, oneSlot, oneSlot.metaChunkSegmentIndex, masterUuid,
                true, false, 0, 0L, 0, (long) binlogOneSegmentLength, binlogOneSegmentLength, 1)

        then: 'captured scale-up mode publishes to the gate instead of setting only the stream slot readable'
        !localPersist.oneSlot((short) 0).canRead
        !localPersist.oneSlot((short) 1).canRead
        !localPersist.oneSlot((short) 2).canRead
        !localPersist.oneSlot((short) 3).canRead

        cleanup:
        ConfForGlobal.slotNumber = savedSlotNumber
        ConfForGlobal.masterSlotNumber = savedMasterSlotNumber
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test finish catch up gate stays closed when big string fetches pending'() {
        given:
        def savedSlotNumber = ConfForGlobal.slotNumber
        def savedMasterSlotNumber = ConfForGlobal.masterSlotNumber

        LocalPersistTest.prepareLocalPersist((byte) 1, (short) 4)
        def localPersist = LocalPersist.instance
        for (short s = 0; s < 4; s++) {
            localPersist.fixSlotThreadId(s, Thread.currentThread().threadId())
            localPersist.oneSlot(s).readonly = true
            localPersist.oneSlot(s).canRead = false
        }

        and: 'single master stream (slot 0), 3 extra slots'
        ConfForGlobal.slotNumber = (short) 4
        ConfForGlobal.masterSlotNumber = (short) 1
        localPersist.resetScaleUpReadGate(1)
        def oneSlot = localPersist.oneSlot(slot)
        def masterUuid = 102L
        oneSlot.createReplPairAsSlave('localhost', 7379)
        oneSlot.metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(masterUuid, true, 0, 0L)
        def replPairAsSlave = oneSlot.onlyOneReplPairAsSlave

        and: 'queue a pending big-string fetch on the slave repl pair'
        replPairAsSlave.addToFetchBigStringId(999L, 0, 1L, 'big-key')

        and:
        def x = new XGroup(null, null, null)
        x.from(BaseCommand.mockAGroup())

        def binlogOneSegmentLength = ConfForSlot.global.confRepl.binlogOneSegmentLength
        def method = XGroup.getDeclaredMethod('finishSlaveCatchUpApply',
                Short.TYPE, ReplPair, OneSlot, MetaChunkSegmentIndex, Long.TYPE,
                Boolean.TYPE, Boolean.TYPE, Integer.TYPE, Long.TYPE, Integer.TYPE, Long.TYPE,
                Integer.TYPE, Integer.TYPE)
        method.accessible = true

        and: '13-byte no-more-binlog response (readonly=1, fileIndex=0, offset=segmentLen)'
        def thirteenBytes = ByteBuffer.allocate(13)
                .put((byte) 1)
                .putInt(0)
                .putLong((long) binlogOneSegmentLength)
                .array()
        def sCatchUpMethod = XGroup.getDeclaredMethod('s_catch_up', Short.TYPE, byte[].class)
        sCatchUpMethod.accessible = true

        when: 'finishSlaveCatchUpApply — binlog caught up but big-string fetch pending'
        method.invoke(x, slot, replPairAsSlave, oneSlot, oneSlot.metaChunkSegmentIndex, masterUuid,
                true, false, 0, 0L, 0, (long) binlogOneSegmentLength, binlogOneSegmentLength, 1)

        then: 'gate must NOT open — all slots stay unreadable'
        !localPersist.oneSlot((short) 0).canRead
        !localPersist.oneSlot((short) 3).canRead

        when: '13-byte no-more-binlog response — still pending, gate stays closed'
        x.replPair = replPairAsSlave
        sCatchUpMethod.invoke(x, slot, thirteenBytes)

        then:
        !localPersist.oneSlot((short) 0).canRead
        !localPersist.oneSlot((short) 3).canRead

        when: 'pending fetch is consumed and 13-byte response arrives again'
        replPairAsSlave.doingFetchBigStringId()
        replPairAsSlave.doneFetchBigStringUuid(999L)
        sCatchUpMethod.invoke(x, slot, thirteenBytes)

        then: 'gate opens — all slots readable'
        localPersist.oneSlot((short) 0).canRead
        localPersist.oneSlot((short) 3).canRead

        cleanup:
        ConfForGlobal.slotNumber = savedSlotNumber
        ConfForGlobal.masterSlotNumber = savedMasterSlotNumber
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test gate opens after big string fetch completes without another catch up'() {
        given:
        def savedSlotNumber = ConfForGlobal.slotNumber
        def savedMasterSlotNumber = ConfForGlobal.masterSlotNumber

        LocalPersistTest.prepareLocalPersist((byte) 1, (short) 4)
        def localPersist = LocalPersist.instance
        for (short s = 0; s < 4; s++) {
            localPersist.fixSlotThreadId(s, Thread.currentThread().threadId())
            localPersist.oneSlot(s).readonly = true
            localPersist.oneSlot(s).canRead = false
        }

        and: 'single master stream (slot 0), 3 extra slots'
        ConfForGlobal.slotNumber = (short) 4
        ConfForGlobal.masterSlotNumber = (short) 1
        localPersist.resetScaleUpReadGate(1)
        def oneSlot = localPersist.oneSlot(slot)
        def masterUuid = 103L
        oneSlot.createReplPairAsSlave('localhost', 7379)
        oneSlot.metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(masterUuid, true, 0, 0L)
        def replPairAsSlave = oneSlot.onlyOneReplPairAsSlave

        and: 'a pending big-string fetch already polled into doFetching'
        def bigStringUuid = 888L
        def bigStringKey = 'big-key'
        replPairAsSlave.addToFetchBigStringId(bigStringUuid, 0, 1L, bigStringKey)
        replPairAsSlave.doingFetchBigStringId()

        and:
        def x = new XGroup(null, null, null)
        x.from(BaseCommand.mockAGroup())
        x.replPair = replPairAsSlave

        def binlogOneSegmentLength = ConfForSlot.global.confRepl.binlogOneSegmentLength

        and: '13-byte readonly no-more-binlog — gate stays closed due to pending fetch'
        def thirteenBytes = ByteBuffer.allocate(13)
                .put((byte) 1)
                .putInt(0)
                .putLong((long) binlogOneSegmentLength)
                .array()
        def sCatchUpMethod = XGroup.getDeclaredMethod('s_catch_up', Short.TYPE, byte[].class)
        sCatchUpMethod.accessible = true
        sCatchUpMethod.invoke(x, slot, thirteenBytes)
        assert !localPersist.oneSlot((short) 0).canRead

        when: 'big-string file arrives via s_incremental_big_string — NO more s_catch_up'
        def bsContent = ByteBuffer.allocate(8 + 4 + bigStringKey.length() + 10)
                .putLong(bigStringUuid)
                .putInt(bigStringKey.length())
                .put(bigStringKey.getBytes())
                .put(new byte[10])
                .array()
        def sIncrementalMethod = XGroup.getDeclaredMethod('s_incremental_big_string', Short.TYPE, byte[].class)
        sIncrementalMethod.accessible = true
        sIncrementalMethod.invoke(x, slot, bsContent)

        then: 'gate opens — last fetch completed, stream was all-caught-up'
        localPersist.oneSlot((short) 0).canRead
        localPersist.oneSlot((short) 3).canRead

        cleanup:
        ConfForGlobal.slotNumber = savedSlotNumber
        ConfForGlobal.masterSlotNumber = savedMasterSlotNumber
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test handle repl rejects malformed catch up binlog before state change'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        and:
        def masterUuid = 100L
        oneSlot.createReplPairAsSlave('localhost', 7379)
        // Set lastUpdatedOffset to 5, so skipBytesN will be 5 when fetchedOffset is 0
        oneSlot.metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(masterUuid, true, 0, 5L)
        def replPairAsSlave = oneSlot.onlyOneReplPairAsSlave

        def replPairAsMaster = ReplPairTest.mockAsMaster(masterUuid)
        replPairAsMaster.slaveUuid = oneSlot.masterUuid

        def x = new XGroup(null, null, null)
        x.from(BaseCommand.mockAGroup())
        x.replPair = null

        and:
        // Invalid segment bytes with type code=2, but readSegmentLength is only 3 (< skipBytesN=5)
        def invalidSegmentBytes = [(byte) 2, (byte) 0, (byte) 0] as byte[]

        when:
        // Construct payload: readonlyFlag(1) + fetchedFileIndex(0) + fetchedOffset(0) + 
        // masterCurrentFileIndex(0) + masterCurrentOffset(3) + readSegmentLength(3) + segmentBytes
        def contentBytes = ByteBuffer.allocate(1 + 4 + 8 + 4 + 8 + 4 + invalidSegmentBytes.length)
                .put((byte) 1)
                .putInt(0)
                .putLong(0L)
                .putInt(0)
                .putLong(invalidSegmentBytes.length)
                .putInt(invalidSegmentBytes.length)
                .put(invalidSegmentBytes)
                .array()
        ReplReply r = x.handleRepl(new ReplRequest(replPairAsMaster.slaveUuid, slot,
                ReplType.s_catch_up, contentBytes, contentBytes.length)) as ReplReply
        then:
        r.isReplType(ReplType.error)
        errorMessage(r).contains('skip bytes n=5')
        errorMessage(r).contains('is greater than read segment length=3')
        !replPairAsSlave.masterReadonly
        !replPairAsSlave.allCaughtUp
        replPairAsSlave.masterBinlogCurrentFileIndexAndOffset == null
        replPairAsSlave.slaveLastCatchUpBinlogFileIndexAndOffset == null

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test hello hi reply uses binlog offset after skip apply append'() {
        given:
        ConfForGlobal.netListenAddress = 'localhost:6379'

        LocalPersistTest.prepareLocalPersist((byte) 1, slotNumber)
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        and:
        ConfForGlobal.indexWorkers = (byte) 1
        localPersist.startIndexHandlerPool()
        Thread.sleep(1000)

        and:
        final long slaveUuid = 1L
        def replPairAsSlave = ReplPairTest.mockAsSlave(0L, slaveUuid)
        def x = new XGroup(null, null, null)
        x.from(BaseCommand.mockAGroup())

        when:
        def ping = new Ping('localhost:6380')
        x.handleRepl(mockReplRequest(replPairAsSlave, ReplType.ping, ping))
        ReplReply r = x.handleRepl(mockReplRequest(replPairAsSlave, ReplType.hello, new Hello(slaveUuid, 'localhost:6380'))) as ReplReply
        def hiRequest = mockReplRequest(r)
        def hiBuffer = ByteBuffer.wrap(hiRequest.data)
        hiBuffer.getLong()
        hiBuffer.getLong()
        hiBuffer.getInt()
        def currentOffset = hiBuffer.getLong()
        def currentFo = oneSlot.binlog.currentFileIndexAndOffset()

        then:
        r.isReplType(ReplType.hi)
        currentOffset == currentFo.offset()
        currentOffset > 0

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test handle repl waits for cross slot catch up apply before advancing offsets'() {
        given:
        ConfForGlobal.slotNumber = slotNumber
        LocalPersistTest.prepareLocalPersist((byte) 1, slotNumber)
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        and:
        def targetEventloop = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        targetEventloop.keepAlive(true)
        Thread.start {
            targetEventloop.run()
        }
        Thread.sleep(100)
        def targetSlot = localPersist.oneSlot(slot1)
        targetSlot.setSlotWorkerEventloop(targetEventloop)
        localPersist.fixSlotThreadId(slot1, targetEventloop.eventloopThread.threadId())

        def blockerEntered = new CountDownLatch(1)
        def unblockTargetSlot = new CountDownLatch(1)
        targetEventloop.execute {
            blockerEntered.countDown()
            unblockTargetSlot.await()
        }
        blockerEntered.await()

        and:
        def masterUuid = 101L
        oneSlot.createReplPairAsSlave('localhost', 7379)
        oneSlot.metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(masterUuid, true, 0, 0L)
        def replPairAsSlave = oneSlot.onlyOneReplPairAsSlave
        def replPairAsMaster = ReplPairTest.mockAsMaster(masterUuid)
        replPairAsMaster.slaveUuid = oneSlot.masterUuid

        def x = new XGroup(null, null, null)
        x.from(BaseCommand.mockAGroup())
        x.replPair = null

        and:
        def key = 'catch-up-cross-slot'
        while (BaseCommand.slot(key, slotNumber).slot() != slot1) {
            key += 'x'
        }
        def keySlot = BaseCommand.slot(key, slotNumber)
        def cv = new CompressedValue()
        cv.seq = 1L
        cv.keyHash = keySlot.keyHash()
        cv.expireAt = CompressedValue.NO_EXPIRE
        cv.dictSeqOrSpType = CompressedValue.NULL_DICT_SEQ
        cv.compressedData = 'v'.bytes
        def walV = new Wal.V(1L, keySlot.bucketIndex(), keySlot.keyHash(), cv.expireAt, cv.dictSeqOrSpType,
                key, cv.encodeAsShortString(), false)
        def segmentBytes = new XWalV(walV, true).encodeWithType()
        def contentBytes = ByteBuffer.allocate(1 + 4 + 8 + 4 + 8 + 4 + segmentBytes.length)
                .put((byte) 0)
                .putInt(0)
                .putLong(0L)
                .putInt(0)
                .putLong(segmentBytes.length)
                .putInt(segmentBytes.length)
                .put(segmentBytes)
                .array()

        when:
        def reply = x.handleRepl(new ReplRequest(replPairAsMaster.slaveUuid, slot,
                ReplType.s_catch_up, contentBytes, contentBytes.length))

        then:
        reply instanceof AsyncReply
        replPairAsSlave.masterBinlogCurrentFileIndexAndOffset == null
        replPairAsSlave.slaveLastCatchUpBinlogFileIndexAndOffset == null

        when:
        unblockTargetSlot.countDown()
        def nestedReply = (reply as AsyncReply).settablePromise.toCompletableFuture().get(5, TimeUnit.SECONDS) as ReplReply

        then:
        nestedReply != null
        nestedReply.isEmpty()
        replPairAsSlave.masterBinlogCurrentFileIndexAndOffset != null
        replPairAsSlave.masterBinlogCurrentFileIndexAndOffset.offset() == segmentBytes.length
        replPairAsSlave.slaveLastCatchUpBinlogFileIndexAndOffset != null
        replPairAsSlave.slaveLastCatchUpBinlogFileIndexAndOffset.offset() == segmentBytes.length

        cleanup:
        unblockTargetSlot.countDown()
        targetEventloop.breakEventloop()
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        localPersist.fixSlotThreadId(slot1, Thread.currentThread().threadId())
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
        ConfForGlobal.slotNumber = slot1
    }

    def 'test handle repl waits for cross slot big string catch up apply before advancing offsets'() {
        given:
        ConfForGlobal.slotNumber = slotNumber
        LocalPersistTest.prepareLocalPersist((byte) 1, slotNumber)
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        and:
        def targetEventloop = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        targetEventloop.keepAlive(true)
        Thread.start {
            targetEventloop.run()
        }
        Thread.sleep(100)
        def targetSlot = localPersist.oneSlot(slot1)
        targetSlot.setSlotWorkerEventloop(targetEventloop)
        localPersist.fixSlotThreadId(slot1, targetEventloop.eventloopThread.threadId())

        def blockerEntered = new CountDownLatch(1)
        def unblockTargetSlot = new CountDownLatch(1)
        targetEventloop.execute {
            blockerEntered.countDown()
            unblockTargetSlot.await()
        }
        blockerEntered.await()

        and:
        def masterUuid = 102L
        oneSlot.createReplPairAsSlave('localhost', 7379)
        oneSlot.metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(masterUuid, true, 0, 0L)
        def replPairAsSlave = oneSlot.onlyOneReplPairAsSlave
        def replPairAsMaster = ReplPairTest.mockAsMaster(masterUuid)
        replPairAsMaster.slaveUuid = oneSlot.masterUuid

        def x = new XGroup(null, null, null)
        x.from(BaseCommand.mockAGroup())
        x.replPair = null

        and:
        def key = 'catch-up-cross-slot-big-string'
        while (BaseCommand.slot(key, slotNumber).slot() != slot1) {
            key += 'x'
        }
        def keySlot = BaseCommand.slot(key, slotNumber)
        def uuid = 99L
        def cv = new CompressedValue()
        cv.seq = 2L
        cv.keyHash = keySlot.keyHash()
        cv.expireAt = CompressedValue.NO_EXPIRE
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_BIG_STRING
        cv.setCompressedDataAsBigString(uuid, CompressedValue.NULL_DICT_SEQ)
        def segmentBytes = new XBigStrings(uuid, keySlot.bucketIndex(), keySlot.keyHash(), key, cv.encode()).encodeWithType()
        def contentBytes = ByteBuffer.allocate(1 + 4 + 8 + 4 + 8 + 4 + segmentBytes.length)
                .put((byte) 0)
                .putInt(0)
                .putLong(0L)
                .putInt(0)
                .putLong(segmentBytes.length)
                .putInt(segmentBytes.length)
                .put(segmentBytes)
                .array()

        when:
        def reply = x.handleRepl(new ReplRequest(replPairAsMaster.slaveUuid, slot,
                ReplType.s_catch_up, contentBytes, contentBytes.length))

        then:
        reply instanceof AsyncReply
        replPairAsSlave.masterBinlogCurrentFileIndexAndOffset == null
        replPairAsSlave.slaveLastCatchUpBinlogFileIndexAndOffset == null
        replPairAsSlave.toFetchBigStringIdList.isEmpty()

        when:
        unblockTargetSlot.countDown()
        def nestedReply = (reply as AsyncReply).settablePromise.toCompletableFuture().get(5, TimeUnit.SECONDS) as ReplReply

        then:
        nestedReply != null
        nestedReply.isEmpty()
        replPairAsSlave.masterBinlogCurrentFileIndexAndOffset != null
        replPairAsSlave.masterBinlogCurrentFileIndexAndOffset.offset() == segmentBytes.length
        replPairAsSlave.slaveLastCatchUpBinlogFileIndexAndOffset != null
        replPairAsSlave.slaveLastCatchUpBinlogFileIndexAndOffset.offset() == segmentBytes.length
        replPairAsSlave.toFetchBigStringIdList.size() == 1
        replPairAsSlave.toFetchBigStringIdList.first().uuid() == uuid

        cleanup:
        unblockTargetSlot.countDown()
        targetEventloop.breakEventloop()
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        localPersist.fixSlotThreadId(slot1, Thread.currentThread().threadId())
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
        ConfForGlobal.slotNumber = slot1
    }

    def 'test hi skips exists fetch when last updated file is newer than earliest file'() {
        given:
        ConfForGlobal.netListenAddress = 'localhost:6380'

        LocalPersistTest.prepareLocalPersist((byte) 1, slotNumber)
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        and:
        ConfForGlobal.indexWorkers = (byte) 1
        localPersist.startIndexHandlerPool()
        Thread.sleep(1000)

        and:
        final long masterUuid = 10L
        def replPairAsMaster = ReplPairTest.mockAsMaster(masterUuid)
        replPairAsMaster.slaveUuid = oneSlot.masterUuid
        oneSlot.createReplPairAsSlave('localhost', 6379)

        def x = new XGroup(null, null, null)
        x.from(BaseCommand.mockAGroup())
        x.replPair = null

        and:
        def metaChunkSegmentIndex = oneSlot.metaChunkSegmentIndex
        metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(masterUuid, true, 1, 0L)

        when:
        def hi = new Hi(replPairAsMaster.slaveUuid, masterUuid,
                new Binlog.FileIndexAndOffset(1, 200L),
                new Binlog.FileIndexAndOffset(0, 100L), 0)
        ReplReply r = x.handleRepl(mockReplRequest(replPairAsMaster, ReplType.hi, hi)) as ReplReply

        then:
        r.isReplType(ReplType.catch_up)

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test hi on a non-first slot fetches its own dict rather than skipping'() {
        given:
        ConfForGlobal.netListenAddress = 'localhost:6380'
        ConfForGlobal.slotNumber = slotNumber

        LocalPersistTest.prepareLocalPersist((byte) 1, slotNumber)
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        localPersist.fixSlotThreadId(slot1, Thread.currentThread().threadId())
        def nonFirstSlot = localPersist.oneSlot(slot1)

        and:
        ConfForGlobal.indexWorkers = (byte) 1
        localPersist.startIndexHandlerPool()
        Thread.sleep(1000)

        and: 'the non-first slot had a different master persisted; a fresh hi arrives with a new master uuid'
        def oldMasterUuid = 500L
        nonFirstSlot.metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(oldMasterUuid, true, 0, 0L)

        def newMasterUuid = 501L
        def replPairAsMaster = ReplPairTest.mockAsMaster(newMasterUuid)
        replPairAsMaster.slaveUuid = nonFirstSlot.masterUuid
        nonFirstSlot.createReplPairAsSlave('localhost', 6379)

        def x = new XGroup(null, null, null)
        x.from(BaseCommand.mockAGroup())
        x.replPair = null

        when: 'the non-first slot (1) handles hi'
        def hi = new Hi(replPairAsMaster.slaveUuid, newMasterUuid,
                new Binlog.FileIndexAndOffset(0, 0L),
                new Binlog.FileIndexAndOffset(0, 0L), 0)
        def hiReply = Repl.reply(slot1, replPairAsMaster, ReplType.hi, hi)
        def nettyBuf = Unpooled.wrappedBuffer(hiReply.buffer().array())
        def hiReplRequest = Repl.decode(nettyBuf)
        def r = x.handleRepl(hiReplRequest) as ReplReply

        then: 'every slot now fetches its own dict during its exists phase — no first-slot-only skip'
        r.isReplType(ReplType.exists_dict)

        cleanup:
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        localPersist.fixSlotThreadId(slot1, Thread.currentThread().threadId())
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
        ConfForGlobal.slotNumber = slot1
    }

    def 'test handle repl waits for cross slot exists short string writes before replying'() {
        given:
        ConfForGlobal.slotNumber = slotNumber
        LocalPersistTest.prepareLocalPersist((byte) 1, slotNumber)
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        and:
        def targetEventloop = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        targetEventloop.keepAlive(true)
        Thread.start {
            targetEventloop.run()
        }
        Thread.sleep(100)
        def targetSlot = localPersist.oneSlot(slot1)
        targetSlot.setSlotWorkerEventloop(targetEventloop)
        localPersist.fixSlotThreadId(slot1, targetEventloop.eventloopThread.threadId())

        def blockerEntered = new CountDownLatch(1)
        def unblockTargetSlot = new CountDownLatch(1)
        targetEventloop.execute {
            blockerEntered.countDown()
            unblockTargetSlot.await()
        }
        blockerEntered.await()

        and:
        def masterUuid = 301L
        oneSlot.createReplPairAsSlave('localhost', 7379)
        oneSlot.onlyOneReplPairAsSlave.setRemoteReplProperties(ConfForSlot.global.generateReplProperties())
        def replPairAsMaster = ReplPairTest.mockAsMaster(masterUuid)
        replPairAsMaster.slaveUuid = oneSlot.masterUuid

        def x = new XGroup(null, null, null)
        x.from(BaseCommand.mockAGroup())
        x.replPair = null

        and:
        // pick a key that hashes to target slot 1 (cross-slot from replication slot 0)
        def key = 'exists-short-string-cross-slot'
        while (BaseCommand.slot(key, slotNumber).slot() != slot1) {
            key += 'x'
        }
        def keySlot = BaseCommand.slot(key, slotNumber)

        def keyBytes = key.bytes
        def cv = new CompressedValue()
        cv.seq = 7L
        cv.keyHash = keySlot.keyHash()
        cv.expireAt = CompressedValue.NO_EXPIRE
        cv.dictSeqOrSpType = CompressedValue.NULL_DICT_SEQ
        cv.compressedData = 'v'.bytes
        def valueBytes = cv.encodeAsShortString()

        // encode: 4-byte walGroupIndex + one short-string entry
        int entryLength = 8 + 8 + 8 + 4 + keyBytes.length + 4 + valueBytes.length
        def slice = new Slice(4 + 4 + entryLength)
        slice.writeInt(0) // walGroupIndex (remote, ignored)
        slice.writeInt(entryLength) // length of this short-string record
        slice.writeLong(cv.seq)
        slice.writeLong(keySlot.keyHash())
        slice.writeLong(cv.expireAt)
        slice.writeInt(keyBytes.length)
        slice.writeBytes(keyBytes)
        slice.writeInt(valueBytes.length)
        slice.writeBytes(valueBytes)

        def contentBytes = Arrays.copyOf(slice.getArray(), slice.getWriteIndex())

        when:
        def reply = x.handleRepl(new ReplRequest(replPairAsMaster.slaveUuid, slot,
                ReplType.s_exists_short_string, contentBytes, contentBytes.length))

        then:
        // reply is delayed because the cross-slot write to target slot 1 is blocked
        reply instanceof AsyncReply

        when:
        unblockTargetSlot.countDown()
        def nestedReply = (reply as AsyncReply).settablePromise.toCompletableFuture().get(5, TimeUnit.SECONDS) as ReplReply

        then:
        // reply resolves after the blocked write drains; advances to the next exists step
        nestedReply != null
        nestedReply.isReplType(ReplType.exists_short_string) || nestedReply.isReplType(ReplType.exists_chunk_segments)

        cleanup:
        unblockTargetSlot.countDown()
        targetEventloop.breakEventloop()
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        localPersist.fixSlotThreadId(slot1, Thread.currentThread().threadId())
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
        ConfForGlobal.slotNumber = slot1
    }

    def 'test handle repl waits for cross slot exists wal writes before replying'() {
        given:
        ConfForGlobal.slotNumber = slotNumber
        LocalPersistTest.prepareLocalPersist((byte) 1, slotNumber)
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        and:
        ConfForGlobal.indexWorkers = (byte) 1
        localPersist.startIndexHandlerPool()
        Thread.sleep(500)

        and:
        def targetEventloop = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        targetEventloop.keepAlive(true)
        Thread.start {
            targetEventloop.run()
        }
        Thread.sleep(100)
        def targetSlot = localPersist.oneSlot(slot1)
        targetSlot.setSlotWorkerEventloop(targetEventloop)
        localPersist.fixSlotThreadId(slot1, targetEventloop.eventloopThread.threadId())

        def blockerEntered = new CountDownLatch(1)
        def unblockTargetSlot = new CountDownLatch(1)
        targetEventloop.execute {
            blockerEntered.countDown()
            unblockTargetSlot.await()
        }
        blockerEntered.await()

        and:
        def masterUuid = 501L
        oneSlot.createReplPairAsSlave('localhost', 7379)
        oneSlot.onlyOneReplPairAsSlave.setRemoteReplProperties(ConfForSlot.global.generateReplProperties())
        def replPairAsMaster = ReplPairTest.mockAsMaster(masterUuid)
        replPairAsMaster.slaveUuid = oneSlot.masterUuid

        def x = new XGroup(null, null, null)
        x.from(BaseCommand.mockAGroup((byte) 0, (byte) 1, slotNumber))
        x.replPair = null

        and:
        // build a wal group payload with one short-value entry whose key hashes to target slot 1
        def walKeySlot = findKeyMustInSlot(slot1, 'exists-wal-cross-slot')
        def walKey = walKeySlot.rawKey()
        def cv = new CompressedValue()
        cv.seq = 42L
        cv.keyHash = walKeySlot.keyHash()
        cv.dictSeqOrSpType = 1
        cv.compressedData = new byte[10]
        def walV = new Wal.V(42L, walKeySlot.bucketIndex(), walKeySlot.keyHash(),
                CompressedValue.NO_EXPIRE, CompressedValue.NULL_DICT_SEQ, walKey, cv.encode(), false)

        def contentBytes = new byte[8 + 2 * Wal.ONE_GROUP_BUFFER_SIZE]
        def requestBuffer = ByteBuffer.wrap(contentBytes)
        requestBuffer.putInt(0)  // remote wal group index
        requestBuffer.putInt(Wal.ONE_GROUP_BUFFER_SIZE)
        // place the short-value entry in the short-value half (second half of the group buffer)
        requestBuffer.position(8 + Wal.ONE_GROUP_BUFFER_SIZE)
        requestBuffer.put(walV.encode(true))

        when:
        def reply = x.handleRepl(new ReplRequest(replPairAsMaster.slaveUuid, slot,
                ReplType.s_exists_wal, contentBytes, contentBytes.length))

        then:
        reply instanceof AsyncReply

        when:
        unblockTargetSlot.countDown()
        def nestedReply = (reply as AsyncReply).settablePromise.toCompletableFuture().get(5, TimeUnit.SECONDS) as ReplReply

        then:
        nestedReply != null
        nestedReply.isReplType(ReplType.exists_wal) || nestedReply.isReplType(ReplType.exists_all_done)

        cleanup:
        unblockTargetSlot.countDown()
        targetEventloop.breakEventloop()
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        localPersist.fixSlotThreadId(slot1, Thread.currentThread().threadId())
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
        ConfForGlobal.slotNumber = slot1
    }

    def 'test handle repl waits for cross slot exists big string writes before replying'() {
        given:
        ConfForGlobal.slotNumber = slotNumber
        LocalPersistTest.prepareLocalPersist((byte) 1, slotNumber)
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        and:
        ConfForGlobal.indexWorkers = (byte) 1
        localPersist.startIndexHandlerPool()
        Thread.sleep(500)

        and:
        def targetEventloop = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        targetEventloop.keepAlive(true)
        Thread.start {
            targetEventloop.run()
        }
        Thread.sleep(100)
        def targetSlot = localPersist.oneSlot(slot1)
        targetSlot.setSlotWorkerEventloop(targetEventloop)
        localPersist.fixSlotThreadId(slot1, targetEventloop.eventloopThread.threadId())

        def blockerEntered = new CountDownLatch(1)
        def unblockTargetSlot = new CountDownLatch(1)
        targetEventloop.execute {
            blockerEntered.countDown()
            unblockTargetSlot.await()
        }
        blockerEntered.await()

        and:
        def masterUuid = 401L
        oneSlot.createReplPairAsSlave('localhost', 7379)
        oneSlot.onlyOneReplPairAsSlave.setRemoteReplProperties(ConfForSlot.global.generateReplProperties())
        def replPairAsMaster = ReplPairTest.mockAsMaster(masterUuid)
        replPairAsMaster.slaveUuid = oneSlot.masterUuid

        def x = new XGroup(null, null, null)
        x.from(BaseCommand.mockAGroup((byte) 0, (byte) 1, slotNumber))
        x.replPair = null

        and:
        // find a key whose keyHash maps to target slot 1, so s_exists_big_string dispatches to the blocked eventloop
        def bigStringKeySlot = findKeyMustInSlot(slot1, 'exists-big-string-cross-slot')
        def bigStringUuid = 900L
        def bigStringBytes = new byte[16]
        ByteBuffer.wrap(bigStringBytes).putLong(0xCAFEBABEL).putLong(0xDEADBEEFL)

        def bigStringKeyBytes = bigStringKeySlot.rawKey().bytes
        def contentBytes = ByteBuffer.allocate(4 + 4 + 1 + 8 + 8 + 4 + bigStringKeyBytes.length + 4 + bigStringBytes.length)
                .putInt(bigStringKeySlot.bucketIndex())
                .putInt(1)
                .put((byte) 1)
                .putLong(bigStringUuid)
                .putLong(bigStringKeySlot.keyHash())
                .putInt(bigStringKeyBytes.length)
                .put(bigStringKeyBytes)
                .putInt(bigStringBytes.length)
                .put(bigStringBytes)
                .array()

        when:
        def reply = x.handleRepl(new ReplRequest(replPairAsMaster.slaveUuid, slot,
                ReplType.s_exists_big_string, contentBytes, contentBytes.length))

        then:
        reply instanceof AsyncReply

        when:
        unblockTargetSlot.countDown()
        def nestedReply = (reply as AsyncReply).settablePromise.toCompletableFuture().get(5, TimeUnit.SECONDS) as ReplReply

        then:
        nestedReply != null
        // after bucket is done (isCurrentBucketDone=1), advance to next bucket or exists_short_string
        nestedReply.isReplType(ReplType.exists_big_string) || nestedReply.isReplType(ReplType.exists_short_string)

        cleanup:
        unblockTargetSlot.countDown()
        targetEventloop.breakEventloop()
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        localPersist.fixSlotThreadId(slot1, Thread.currentThread().threadId())
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
        ConfForGlobal.slotNumber = slot1
    }

    def 'test handle repl rejects malformed big string payload before persisting entry'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        and:
        def masterUuid = 111L
        oneSlot.createReplPairAsSlave('localhost', 7379)
        oneSlot.onlyOneReplPairAsSlave.setRemoteReplProperties(ConfForSlot.global.generateReplProperties())
        def replPairAsMaster = ReplPairTest.mockAsMaster(masterUuid)
        replPairAsMaster.slaveUuid = oneSlot.masterUuid

        def x = new XGroup(null, null, null)
        x.from(BaseCommand.mockAGroup())
        x.replPair = null

        and:
        def bigStringSlot = findKeyMustInSlot(slot, 'exists-big-string')
        def bigStringUuid = 123L
        def bigStringBytes = new byte[32]
        def sSet = findKeyMustInSlot(slot, 'exists_big_string_uuids_bucket_index_' + bigStringSlot.bucketIndex())

        when:
        def bigStringKeyBytes = bigStringSlot.rawKey().bytes
        def contentBytes = ByteBuffer.allocate(4 + 4 + 1 + 8 + 8 + 4 + bigStringKeyBytes.length + 4 + bigStringBytes.length + 1)
                .putInt(bigStringSlot.bucketIndex())
                .putInt(1)
                .put((byte) 1)
                .putLong(bigStringUuid)
                .putLong(bigStringSlot.keyHash())
                .putInt(bigStringKeyBytes.length)
                .put(bigStringKeyBytes)
                .putInt(bigStringBytes.length)
                .put(bigStringBytes)
                .put((byte) 7)
                .array()
        ReplReply r = x.handleRepl(new ReplRequest(replPairAsMaster.slaveUuid, slot,
                ReplType.s_exists_big_string, contentBytes, contentBytes.length)) as ReplReply
        then:
        r.isReplType(ReplType.error)
        errorMessage(r).contains('big string payload has trailing bytes')
        oneSlot.bigStringFiles.getBigStringFileIdList(bigStringSlot.bucketIndex()).find { it.uuid() == bigStringUuid } == null
        SGroup.getRedisSet(sSet, x) == null

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test handle repl rejects invalid current bucket done flag'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        and:
        ConfForGlobal.indexWorkers = (byte) 1
        localPersist.startIndexHandlerPool()
        Thread.sleep(1000)

        and:
        oneSlot.createReplPairAsSlave('localhost', 6379)

        def contentBytes = ByteBuffer.allocate(4 + 4 + 1)
                .putInt(0)
                .putInt(0)
                .put((byte) 2)
                .array()
        def replRequest = new ReplRequest(oneSlot.masterUuid, slot, ReplType.s_exists_big_string, contentBytes, contentBytes.length)

        def x = new XGroup(null, null, null)
        x.from(BaseCommand.mockAGroup())
        x.replPair = null

        when:
        ReplReply r = x.handleRepl(replRequest) as ReplReply

        then:
        r.isReplType(ReplType.error)
        errorMessage(r).contains('big string current-bucket-done flag invalid')

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test try catch up again after slave tcp client closed'() {
        given:
        def replPair = ReplPairTest.mockAsSlave()

        and:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        when:
        def metaChunkSegmentIndex = oneSlot.metaChunkSegmentIndex
        metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(replPair.masterUuid, false, 0, 0L)
        XGroup.skipTryCatchUpAgainAfterSlaveTcpClientClosed = false
        XGroup.tryCatchUpAgainAfterSlaveTcpClientClosed(replPair)
        then:
        1 == 1

        when:
        metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(replPair.masterUuid + 1, true, 0, 0L)
        XGroup.tryCatchUpAgainAfterSlaveTcpClientClosed(replPair)
        then:
        1 == 1

        when:
        // mock 10 wal values in binlog
        int n = 0
        def vList = Mock.prepareValueList(10)
        for (v in vList) {
            n += new XWalV(v).encodedLength()
        }
        def contentBytes = new byte[1 + 4 + 4 + 4 + 8 + 4 + 8 + 4 + n]
        def requestBuffer = ByteBuffer.wrap(contentBytes)
        // is readonly flag
        requestBuffer.put((byte) 0)
        requestBuffer.putInt(0)
        requestBuffer.putInt(0)
        // response binlog file index
        requestBuffer.putInt(0)
        // response binlog file offset
        requestBuffer.putLong(0)
        // current(latest) binlog file index
        requestBuffer.putInt(0)
        // current(latest) binlog file offset
        requestBuffer.putLong(n)
        // one segment bytes response
        requestBuffer.putInt(n)
        for (v in vList) {
            def encoded = new XWalV(v).encodeWithType()
            requestBuffer.put(encoded)
        }
        metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(replPair.masterUuid, true, 0, 0L)
        XGroup.tryCatchUpAgainAfterSlaveTcpClientClosed(replPair, contentBytes)
        then:
        1 == 1

        when:
        XGroup.skipTryCatchUpAgainAfterSlaveTcpClientClosed = true
        XGroup.tryCatchUpAgainAfterSlaveTcpClientClosed(replPair, contentBytes)
        then:
        XGroup.skipTryCatchUpAgainAfterSlaveTcpClientClosed

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test as slave handle s incremental big string when master file missing'() {
        given:
        def ctx = setupSlaveContext()
        def localPersist = ctx.localPersist
        def oneSlot = ctx.oneSlot
        def replPairAsMaster = ctx.replPairAsMaster
        def masterUuid = ctx.masterUuid
        def x = ctx.x

        and:
        oneSlot.createReplPairAsSlave('localhost', 6379)
        oneSlot.onlyOneReplPairAsSlave.setRemoteReplProperties(ConfForSlot.global.generateReplProperties())
        oneSlot.metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(masterUuid, true, 0, 0L)

        and: 'simulate empty payload from master (no bytes after key = master file missing)'
        def bigStringUuid = 1L
        def bigStringKey = 'big-string'
        def contentBytes = new byte[8 + 4 + bigStringKey.length()]
        def requestBuffer = ByteBuffer.wrap(contentBytes)
        requestBuffer.putLong(bigStringUuid)
        requestBuffer.putInt(bigStringKey.length())
        requestBuffer.put(bigStringKey.getBytes())

        when:
        def replRequest = new ReplRequest(replPairAsMaster.slaveUuid, slot, ReplType.s_incremental_big_string, contentBytes, contentBytes.length)
        ReplReply r = x.handleRepl(replRequest) as ReplReply
        then:
        r.isEmpty()

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test s catch up 13-byte idle reply updates equal-slot canRead (bug 95.4)'() {
        given:
        def ctx = setupSlaveContext()
        def localPersist = ctx.localPersist
        def oneSlot = ctx.oneSlot
        def masterUuid = ctx.masterUuid
        def x = ctx.x

        and: 'equal-slot slave with canRead=false after exists_all_done'
        ConfForGlobal.masterSlotNumber = 0
        def slavePair = oneSlot.createReplPairAsSlave('localhost', 6379)
        slavePair.setRemoteReplProperties(ConfForSlot.global.generateReplProperties())
        oneSlot.setReadonly(true)
        oneSlot.setCanRead(false)
        oneSlot.metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(masterUuid, true, 0, 9L)

        def idlePayload = new byte[13]
        def buf = ByteBuffer.wrap(idlePayload)
        buf.put((byte) 0)
        buf.putInt(0)
        buf.putLong(9L)

        when: 'master sends 13-byte idle s_catch_up while a big-string fetch is still pending'
        slavePair.addToFetchBigStringId(123L, 0, 1L, 'big-k')
        def rPending = x.handleRepl(new ReplRequest(slavePair.slaveUuid, slot, ReplType.s_catch_up, idlePayload, idlePayload.length)) as ReplReply

        then: 'allCaughtUp becomes true, but canRead stays false until pending big string finishes'
        rPending.isEmpty()
        slavePair.isAllCaughtUp()
        !oneSlot.isCanRead()

        when: 'pending big string is cleared and master sends 13-byte idle s_catch_up'
        slavePair.getToFetchBigStringIdList().clear()
        def rReady = x.handleRepl(new ReplRequest(slavePair.slaveUuid, slot, ReplType.s_catch_up, idlePayload, idlePayload.length)) as ReplReply

        then: 'equal-slot replica becomes readable (canRead == true)'
        rReady.isEmpty()
        slavePair.isAllCaughtUp()
        oneSlot.isCanRead()

        when: 'another 13-byte idle s_catch_up arrives when already canRead == true'
        def rAlreadyReady = x.handleRepl(new ReplRequest(slavePair.slaveUuid, slot, ReplType.s_catch_up, idlePayload, idlePayload.length)) as ReplReply

        then: 'remains readable without error'
        rAlreadyReady.isEmpty()
        oneSlot.isCanRead()

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test case error and hi full resync reset canRead allCaughtUp 2N gate and big string queues (bug 95-5)'() {
        given:
        def ctx = setupSlaveContext()
        def localPersist = ctx.localPersist
        def oneSlot = ctx.oneSlot
        def masterUuid = ctx.masterUuid
        def x = ctx.x
        def savedSlotNumber = ConfForGlobal.slotNumber
        def savedMasterSlotNumber = ConfForGlobal.masterSlotNumber
        ConfForGlobal.masterSlotNumber = 0

        def slavePair = oneSlot.createReplPairAsSlave('localhost', 6379)
        slavePair.masterUuid = masterUuid
        x.replPair = slavePair

        when: 'synced equal-slot slave receives ReplType.error'
        oneSlot.setCanRead(true)
        slavePair.setAllCaughtUp(true)
        slavePair.addToFetchBigStringId(11L, 0, 1L, 'k1')
        slavePair.doingFetchBigStringId()
        slavePair.addToFetchBigStringId(22L, 0, 2L, 'k2')
        oneSlot.metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(masterUuid, true, 1, 4096L)

        def errReply = Repl.error(slot, slavePair, 'Repl master handle error: binlog aged out')
        def rErr = x.handleRepl(mockReplRequest(errReply)) as ReplReply

        then: 'case error resets canRead, isAllCaughtUp, and pending big-string queues before re-hello'
        rErr.isReplType(ReplType.hello)
        !oneSlot.isCanRead()
        !slavePair.isAllCaughtUp()
        !slavePair.hasPendingBigStringFetches()

        when: 'synced equal-slot slave receives hi with a new masterUuid triggering full flush'
        oneSlot.setCanRead(true)
        slavePair.setAllCaughtUp(true)
        slavePair.addToFetchBigStringId(33L, 0, 3L, 'k3')
        slavePair.doingFetchBigStringId()
        slavePair.addToFetchBigStringId(44L, 0, 4L, 'k4')

        def newMasterUuid = masterUuid + 100L
        def hiContent = new Hi(slavePair.slaveUuid, newMasterUuid,
                new Binlog.FileIndexAndOffset(0, 100L),
                new Binlog.FileIndexAndOffset(0, 0L), 0)
        def hiReply = Repl.reply(slot, slavePair, ReplType.hi, hiContent)
        def rHi = x.handleRepl(mockReplRequest(hiReply)) as ReplReply

        then: 'hi full-fetch flush resets canRead, isAllCaughtUp, and pending big-string queues'
        rHi.isReplType(ReplType.exists_dict)
        !oneSlot.isCanRead()
        !slavePair.isAllCaughtUp()
        !slavePair.hasPendingBigStringFetches()

        when: '2N scale-up slave with open read gate receives hi triggering full flush'
        ConfForGlobal.slotNumber = (short) 2
        ConfForGlobal.masterSlotNumber = 1
        localPersist.fixSlotThreadId((short) 1, Thread.currentThread().threadId())
        oneSlot.setReadonly(true)
        oneSlot.setCanRead(false)
        localPersist.oneSlot((short) 1).setReadonly(true)
        localPersist.oneSlot((short) 1).setCanRead(false)
        localPersist.resetScaleUpReadGate(1)
        localPersist.publishStreamReadyAndRefreshGate(slot, true)
        assert oneSlot.isCanRead()
        assert localPersist.oneSlot((short) 1).isCanRead()
        slavePair.setAllCaughtUp(true)

        def hiContent2 = new Hi(slavePair.slaveUuid, newMasterUuid + 1L,
                new Binlog.FileIndexAndOffset(0, 200L),
                new Binlog.FileIndexAndOffset(0, 0L), 0)
        def rHi2 = x.handleRepl(mockReplRequest(Repl.reply(slot, slavePair, ReplType.hi, hiContent2))) as ReplReply

        then: '2N scale-up read gate is closed across all local slots'
        rHi2.isReplType(ReplType.exists_dict)
        !oneSlot.isCanRead()
        !localPersist.oneSlot((short) 1).isCanRead()
        !slavePair.isAllCaughtUp()

        cleanup:
        ConfForGlobal.slotNumber = savedSlotNumber
        ConfForGlobal.masterSlotNumber = savedMasterSlotNumber
        localPersist.resetScaleUpReadGate(0)
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test s exists big string tracks pagination per repl pair without polluting firstOneSlot or losing keys on resync (bug 95-7)'() {
        given:
        def savedSlotNumber = ConfForGlobal.slotNumber
        LocalPersistTest.prepareLocalPersist((byte) 1, (short) 2)
        def localPersist = LocalPersist.instance
        ConfForGlobal.slotNumber = (short) 2
        localPersist.fixSlotThreadId((short) 0, Thread.currentThread().threadId())
        localPersist.fixSlotThreadId((short) 1, Thread.currentThread().threadId())
        def oneSlot0 = localPersist.oneSlot((short) 0)
        def oneSlot1 = localPersist.oneSlot((short) 1)

        def slavePair1 = oneSlot1.createReplPairAsSlave('localhost', 6379)
        slavePair1.setRemoteReplProperties(ConfForSlot.global.generateReplProperties())
        def x = new XGroup(null, null, null)
        x.from(BaseCommand.mockAGroup((byte) 0, (byte) 1, (short) 2))
        x.replPair = slavePair1

        def keySlot1 = findKeyMustInSlot((short) 1, 'big-resync-')
        def keyBytes = keySlot1.rawKey().bytes
        def payloadBytes = new byte[16]
        def uuid = 555L
        def bucketIndex = 0
        def sSetInSlot0 = findKeyMustInSlot((short) 0, 'exists_big_string_uuids_bucket_index_' + bucketIndex)

        when: 'slot 1 receives a partial page (isCurrentBucketDone=0) of exists big strings'
        def partialBytes = ByteBuffer.allocate(4 + 4 + 1 + 8 + 8 + 4 + keyBytes.length + 4 + payloadBytes.length)
                .putInt(bucketIndex)
                .putInt(1)
                .put((byte) 0)
                .putLong(uuid)
                .putLong(keySlot1.keyHash())
                .putInt(keyBytes.length)
                .put(keyBytes)
                .putInt(payloadBytes.length)
                .put(payloadBytes)
                .array()
        def rPartial = x.handleRepl(new ReplRequest(slavePair1.slaveUuid, (short) 1,
                ReplType.s_exists_big_string, partialBytes, partialBytes.length)) as ReplReply

        then: 'continuation request includes (uuid, keyHash) and slot 0 user keyspace is NOT polluted'
        rPartial.isReplType(ReplType.exists_big_string)
        rPartial.buffer().getArray().length == Repl.HEADER_LENGTH + 4 + 16
        SGroup.getRedisSet(sSetInSlot0, x) == null

        when: 'slot 1 undergoes full resync via flush() and restarts fetchExistsBigString for bucket 0'
        oneSlot1.flush()
        def rAfterFlush = x.fetchExistsBigString((short) 1, bucketIndex)

        then: 'sentIdList for slot 1 is empty (only 4-byte bucketIndex), so master will re-send the big string'
        rAfterFlush.isReplType(ReplType.exists_big_string)
        rAfterFlush.buffer().getArray().length == Repl.HEADER_LENGTH + 4

        when: 'slot 1 receives a partial page then a final page (isCurrentBucketDone=1) for bucket 0'
        x.handleRepl(new ReplRequest(slavePair1.slaveUuid, (short) 1,
                ReplType.s_exists_big_string, partialBytes, partialBytes.length))
        def doneBytes = ByteBuffer.allocate(4 + 4 + 1)
                .putInt(bucketIndex)
                .putInt(0)
                .put((byte) 1)
                .array()
        def rDone = x.handleRepl(new ReplRequest(slavePair1.slaveUuid, (short) 1,
                ReplType.s_exists_big_string, doneBytes, doneBytes.length)) as ReplReply
        def rBucket0Again = x.fetchExistsBigString((short) 1, bucketIndex)

        then: 'bucket 0 sent ids are cleared on completion and next bucket is requested'
        rDone.isReplType(ReplType.exists_big_string)
        rBucket0Again.buffer().getArray().length == Repl.HEADER_LENGTH + 4

        cleanup:
        ConfForGlobal.slotNumber = savedSlotNumber
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test big string write failure fails s_exists_big_string and keeps s_incremental_big_string pending (bug 95-13)'() {
        given:
        def ctx = setupSlaveContext()
        def localPersist = ctx.localPersist
        def oneSlot = ctx.oneSlot
        def masterUuid = ctx.masterUuid
        def x = ctx.x

        def slavePair = oneSlot.createReplPairAsSlave('localhost', 6379)
        slavePair.setRemoteReplProperties(ConfForSlot.global.generateReplProperties())
        oneSlot.metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(masterUuid, true, 0, 0L)
        oneSlot.setReadonly(true)
        oneSlot.setCanRead(false)
        slavePair.setAllCaughtUp(true)

        def bigKeySlot = findKeyMustInSlot(slot, 'big-write-fail-')
        def bucketIndex = bigKeySlot.bucketIndex()
        def bigKey = bigKeySlot.rawKey()
        def bigKeyBytes = bigKey.bytes
        def bigUuid = 9999L
        def bigPayload = '0123456789abcdef'.bytes

        and: 'place a regular file at the bucket directory path so writeBigStringBytes returns false'
        def blockerFile = new File(oneSlot.bigStringFiles.getBigStringDir(), String.valueOf(bucketIndex))
        blockerFile.deleteDir()
        assert blockerFile.createNewFile()

        when: 's_incremental_big_string fails to write the big-string file'
        slavePair.addToFetchBigStringId(bigUuid, bucketIndex, bigKeySlot.keyHash(), bigKey)
        slavePair.doingFetchBigStringId()
        def incrBytes = ByteBuffer.allocate(8 + 4 + bigKeyBytes.length + bigPayload.length)
                .putLong(bigUuid)
                .putInt(bigKeyBytes.length)
                .put(bigKeyBytes)
                .put(bigPayload)
                .array()
        def rIncr = x.handleRepl(new ReplRequest(slavePair.slaveUuid, slot,
                ReplType.s_incremental_big_string, incrBytes, incrBytes.length)) as ReplReply

        then: 'UUID remains pending and canRead stays false'
        rIncr.isEmpty()
        slavePair.hasPendingBigStringFetches()
        !oneSlot.isCanRead()

        when: 's_exists_big_string fails to write the big-string file'
        def existsBytes = ByteBuffer.allocate(4 + 4 + 1 + 8 + 8 + 4 + bigKeyBytes.length + 4 + bigPayload.length)
                .putInt(bucketIndex)
                .putInt(1)
                .put((byte) 0)
                .putLong(bigUuid)
                .putLong(bigKeySlot.keyHash())
                .putInt(bigKeyBytes.length)
                .put(bigKeyBytes)
                .putInt(bigPayload.length)
                .put(bigPayload)
                .array()
        def rExists = x.handleRepl(new ReplRequest(slavePair.slaveUuid, slot,
                ReplType.s_exists_big_string, existsBytes, existsBytes.length)) as ReplReply

        then: 's_exists_big_string surfaces an error reply and does not record the unwritten UUID'
        rExists.isReplType(ReplType.error)
        errorMessage(rExists).contains('write big string file error')
        slavePair.getExistsBigStringSentIds(bucketIndex) == null

        cleanup:
        blockerFile?.delete()
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test dual-role migration target relays XBigStrings to downstream binlog after file write (bug 95-14)'() {
        given:
        def ctx = setupSlaveContext()
        def localPersist = ctx.localPersist
        def oneSlot = ctx.oneSlot
        def x = ctx.x

        and: 'dual-role migration target keeps binlogOn=true while streaming from upstream'
        oneSlot.dynConfig.binlogOn = true
        def slavePair = oneSlot.createReplPairAsSlave('localhost', 6379)
        slavePair.setRemoteReplProperties(ConfForSlot.global.generateReplProperties())
        x.replPair = slavePair

        def keySlot = findKeyMustInSlot(slot, 'dual-role-big-')
        def key = keySlot.rawKey()
        def keyBytes = key.bytes
        def uuid = 7777L
        def cv = new CompressedValue()
        cv.seq = 500L
        cv.keyHash = keySlot.keyHash()
        cv.expireAt = CompressedValue.NO_EXPIRE
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_BIG_STRING
        cv.setCompressedDataAsBigString(uuid, CompressedValue.NULL_DICT_SEQ)

        when: 'upstream XBigStrings record is applied on dual-role target before file arrives'
        def xBig = new XBigStrings(uuid, keySlot.bucketIndex(), keySlot.keyHash(), key, cv.encode())
        xBig.apply(slot, slavePair)
        def offsetBeforeFile = oneSlot.binlog.currentFileOffset

        then: 'no premature XWalV is appended to downstream binlog before big-string file lands'
        offsetBeforeFile == 0L
        slavePair.toFetchBigStringIdList.size() == 1

        when: 's_incremental_big_string delivers the big-string file to the dual-role target'
        slavePair.doingFetchBigStringId()
        def bigPayload = 'dual-role-big-string-body'.bytes
        def incrBytes = ByteBuffer.allocate(8 + 4 + keyBytes.length + bigPayload.length)
                .putLong(uuid)
                .putInt(keyBytes.length)
                .put(keyBytes)
                .put(bigPayload)
                .array()
        def r = x.handleRepl(new ReplRequest(slavePair.slaveUuid, slot,
                ReplType.s_incremental_big_string, incrBytes, incrBytes.length)) as ReplReply

        def seg0 = oneSlot.binlog.readPrevRafOneSegment(0, 0)
        def decoded = Binlog.decode(seg0, 0)

        then: 'file is written and XBigStrings is relayed to downstream binlog'
        r.isEmpty()
        oneSlot.bigStringFiles.getBigStringBytes(uuid, keySlot.bucketIndex(), keySlot.keyHash()) == bigPayload
        decoded.size() == 1
        decoded[0] instanceof XBigStrings
        ((XBigStrings) decoded[0]).uuid == uuid
        ((XBigStrings) decoded[0]).key == key
        ((XBigStrings) decoded[0]).bucketIndex == keySlot.bucketIndex()

        when: 'key is overwritten before a stale s_incremental_big_string arrives'
        def offsetAfterFirst = oneSlot.binlog.currentFileOffset
        def newerCv = new CompressedValue()
        newerCv.seq = 600L
        newerCv.keyHash = keySlot.keyHash()
        newerCv.expireAt = CompressedValue.NO_EXPIRE
        newerCv.dictSeqOrSpType = CompressedValue.NULL_DICT_SEQ
        newerCv.compressedData = 'short-val'.bytes
        oneSlot.put(key, keySlot.bucketIndex(), newerCv, true)
        def offsetAfterOverwrite = oneSlot.binlog.currentFileOffset

        def staleUuid = 8888L
        def staleBytes = ByteBuffer.allocate(8 + 4 + keyBytes.length + bigPayload.length)
                .putLong(staleUuid)
                .putInt(keyBytes.length)
                .put(keyBytes)
                .put(bigPayload)
                .array()
        x.handleRepl(new ReplRequest(slavePair.slaveUuid, slot,
                ReplType.s_incremental_big_string, staleBytes, staleBytes.length))

        then: 'stale big-string arrival does not append a stale XBigStrings to downstream binlog'
        offsetAfterOverwrite > offsetAfterFirst
        oneSlot.binlog.currentFileOffset == offsetAfterOverwrite

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    private static BaseCommand.SlotWithKeyHash findKeyMustInSlot(short targetSlot, String prefix) {
        for (int i = 0; i < 10_000; i++) {
            def key = prefix + i
            def s = BaseCommand.slot(key, ConfForGlobal.slotNumber)
            if (s.slot() == targetSlot) {
                return s
            }
        }
        throw new RuntimeException("not found key must in slot: " + targetSlot)
    }
}
