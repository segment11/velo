package io.velo.command

import io.activej.eventloop.Eventloop
import io.velo.*
import io.velo.acl.AclUsers
import io.velo.acl.RPubSub
import io.velo.mock.InMemoryGetSet
import io.velo.persist.*
import io.velo.repl.v2.LocalPersistSlotRoleOperations
import io.velo.repl.v2.RoleController
import io.velo.repl.v2.UpstreamTransport
import io.velo.reply.*
import io.velo.type.RedisHH
import io.velo.type.RedisHashKeys
import io.velo.type.RedisList
import io.velo.type.RedisZSet
import spock.lang.Specification

import java.nio.ByteBuffer
import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.ExecutionException
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicReference
import java.util.function.Consumer

class SGroupTest extends Specification {
    final short slot = 0
    def _SGroup = new SGroup(null, null, null)

    def singleKeyCmdList1 = '''
set
setbit
setex
setnx
setrange
strlen
substr
sadd
scard
sismember
smembers
smismember
sort
sort_ro
spop
srandmember
srem
'''.readLines().collect { it.trim() }.findAll { it }

    def multiKeyCmdList2 = '''
sdiff
sdiffstore
sinter
sinterstore
sunion
sunionstore
'''.readLines().collect { it.trim() }.findAll { it }

    def 'test parse slot'() {
        given:
        def data4 = new byte[4][]
        def data1 = new byte[1][]
        int slotNumber = 128

        and:
        data4[1] = 'a'.bytes
        data4[2] = 'b'.bytes
        data4[3] = 'c'.bytes

        when:
        LocalPersist.instance.addOneSlotForTest2(slot)
        def dataSintercard = new byte[4][]
        dataSintercard[1] = '2'.bytes
        dataSintercard[2] = 'a'.bytes
        dataSintercard[3] = 'b'.bytes
        def sSintercardList = _SGroup.parseSlots('sintercard', dataSintercard, slotNumber)
        def sSmoveList = _SGroup.parseSlots('smove', data4, slotNumber)
        def sScanList = _SGroup.parseSlots('scan', data4, slotNumber)
        def sList = _SGroup.parseSlots('sxxx', data4, slotNumber)
        then:
        sSintercardList.size() == 2
        sSmoveList.size() == 2
        sScanList.size() == 0
        sList.size() == 0

        when:
        def data6 = new byte[6][]
        data6[1] = '2'.bytes
        data6[2] = 'a'.bytes
        data6[3] = 'b'.bytes
        data6[4] = 'limit'.bytes
        data6[5] = '1'.bytes
        def sSintercardWithLimit = _SGroup.parseSlots('sintercard', data6, slotNumber)
        then:
        sSintercardWithLimit.size() == 2

        when:
        def sDiffList = _SGroup.parseSlots('sdiff', data1, slotNumber)
        sSintercardList = _SGroup.parseSlots('sintercard', data1, slotNumber)
        sSmoveList = _SGroup.parseSlots('smove', data1, slotNumber)
        then:
        sDiffList.size() == 0
        sSintercardList.size() == 0
        sSmoveList.size() == 0

        when:
        def sListList1 = singleKeyCmdList1.collect {
            _SGroup.parseSlots(it, data4, slotNumber)
        }
        then:
        sListList1.size() == 17
        sListList1.every { it.size() == 1 }

        when:
        def sListList11 = singleKeyCmdList1.collect {
            _SGroup.parseSlots(it, data1, slotNumber)
        }
        then:
        sListList11.size() == 17
        sListList11.every { it.size() == 0 }

        when:
        def sListList2 = multiKeyCmdList2.collect {
            _SGroup.parseSlots(it, data4, slotNumber)
        }
        then:
        sListList2.size() == 6
        sListList2.every { it.size() > 1 }

        when:
        def sListList22 = multiKeyCmdList2.collect {
            _SGroup.parseSlots(it, data1, slotNumber)
        }
        then:
        sListList22.size() == 6
        sListList22.every { it.size() == 0 }

        when:
        // bug 70.3: scan cursor slot should be used for slot worker dispatch
        def dataScanCursor = new byte[2][]
        dataScanCursor[1] = new ScanCursor((short) 3, 0, (short) 0, (short) 0, (byte) 0, (byte) 0).toLong().toString().bytes
        def sScanCursorList = _SGroup.parseSlots('scan', dataScanCursor, slotNumber)
        def dataScanCursorZero = new byte[2][]
        dataScanCursorZero[1] = '0'.bytes
        def sScanCursorZeroList = _SGroup.parseSlots('scan', dataScanCursorZero, slotNumber)
        def dataScanCursorSlotTooBig = new byte[2][]
        dataScanCursorSlotTooBig[1] = new ScanCursor((short) slotNumber, 0, (short) 0, (short) 0, (byte) 0, (byte) 0).toLong().toString().bytes
        def sScanCursorSlotTooBigList = _SGroup.parseSlots('scan', dataScanCursorSlotTooBig, slotNumber)
        def dataScanCursorNegative = new byte[2][]
        dataScanCursorNegative[1] = '-1'.bytes
        def sScanCursorNegativeList = _SGroup.parseSlots('scan', dataScanCursorNegative, slotNumber)
        then:
        sScanCursorList.size() == 1
        sScanCursorList[0].slot() == 3
        sScanCursorList[0].rawKey() == null
        sScanCursorZeroList.size() == 1
        sScanCursorZeroList[0].slot() == 0
        sScanCursorSlotTooBigList.size() == 0
        sScanCursorNegativeList.size() == 0
    }

    def 'test handle - format errors'() {
        given:
        def sGroup = new SGroup(null, null, null)
        sGroup.from(BaseCommand.mockAGroup())

        when:
        def allCmdList = singleKeyCmdList1 + multiKeyCmdList2 + ['sintercard', 'smove', 'scan']
        def replyList = allCmdList.collect { sGroup.execute(it) }
        then:
        replyList.every { it == ErrorReply.FORMAT }
    }

    def 'test handle - special cases'() {
        given:
        def sGroup = new SGroup(null, null, null)
        sGroup.from(BaseCommand.mockAGroup())

        expect:
        sGroup.execute('sentinel') == ErrorReply.NOT_SUPPORT
        sGroup.execute('select 1') == ErrorReply.NOT_SUPPORT
        sGroup.execute('subscribe') == ErrorReply.FORMAT
        sGroup.execute('slaveof') == ErrorReply.FORMAT
        sGroup.execute('zzz') == ErrorReply.UNKNOWN_COMMAND('zzz')

        when:
        def data2 = new byte[2][]
        def sGroup2 = new SGroup('save', data2, null)
        sGroup2.from(BaseCommand.mockAGroup())
        then:
        sGroup2.handle() == OKReply.INSTANCE
    }

    def 'test save'() {
        given:
        def data1 = new byte[1][]
        def sGroup = new SGroup('save', data1, null)
        sGroup.from(BaseCommand.mockAGroup())

        when:
        def reply = sGroup.execute('save')
        then:
        reply == OKReply.INSTANCE
    }

    def 'test scan'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def socket = SocketInspectorTest.mockTcpSocket()
        def veloUserData = SocketInspector.createUserDataIfNotSet(socket)

        def sGroup = new SGroup('scan', null, socket)
        sGroup.byPassGetSet = inMemoryGetSet
        sGroup.from(BaseCommand.mockAGroup())

        and:
        ConfForSlot.global.confBucket.initialSplitNumber = (byte) 1
        ConfForSlot.global.confBucket.bucketsPerSlot = 4096
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        when:
        def scanCursor = new ScanCursor((short) 0, 0, (short) 0, (short) 0, (byte) 0, (byte) 0)
        def reply = sGroup.execute('scan . match key:* count 10 type string') { data ->
            data[1] = scanCursor.toLong().toString().bytes
        }
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 2

        when:
        reply = sGroup.execute('scan . match key:* count 10 type hash') { data ->
            data[1] = scanCursor.toLong().toString().bytes
        }
        then:
        reply instanceof MultiBulkReply

        when:
        reply = sGroup.execute('scan . match key:* count 10 type list') { data ->
            data[1] = scanCursor.toLong().toString().bytes
        }
        then:
        reply instanceof MultiBulkReply

        when:
        reply = sGroup.execute('scan . match key:* count 10 type set') { data ->
            data[1] = scanCursor.toLong().toString().bytes
        }
        then:
        reply instanceof MultiBulkReply

        when:
        reply = sGroup.execute('scan . match key:* count 10 type zset') { data ->
            data[1] = scanCursor.toLong().toString().bytes
        }
        then:
        reply instanceof MultiBulkReply

        when:
        reply = sGroup.execute('scan . match key:* count 10 type stream') { data ->
            data[1] = scanCursor.toLong().toString().bytes
        }
        then:
        reply instanceof MultiBulkReply

        when:
        reply = sGroup.execute('scan . match key:* count 10 type xxx') { data ->
            data[1] = scanCursor.toLong().toString().bytes
        }
        then:
        reply instanceof ErrorReply

        when:
        def shortValueList = Mock.prepareShortValueList(10, 0)
        def keyLoader = oneSlot.keyLoader
        keyLoader.persistShortValueListBatchInOneWalGroup(0, shortValueList)
        reply = sGroup.execute('scan . match key:* count 10 type string') { data ->
            data[1] = scanCursor.toLong().toString().bytes
        }
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 2
        (reply as MultiBulkReply).replies[1] instanceof MultiBulkReply
        ((MultiBulkReply) (reply as MultiBulkReply).replies[1]).replies.length == 10
        ScanCursor.fromLong(veloUserData.lastScanAssignCursor).keyBucketsSkipCount() == 10

        // bug 70.7: begin scan seq is the timestamp part only, comparable across slots
        (veloUserData.beginScanSeq & ((1L << SnowFlake.TIMESTAMP_LEFT) - 1)) == 0L

        when:
        // reset
        veloUserData.lastScanAssignCursor = 0L
        // count 5
        reply = sGroup.execute('scan . match key:* count 5 type string') { data ->
            data[1] = scanCursor.toLong().toString().bytes
        }
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 2
        (reply as MultiBulkReply).replies[1] instanceof MultiBulkReply
        ((MultiBulkReply) (reply as MultiBulkReply).replies[1]).replies.length == 5
        ScanCursor.fromLong(veloUserData.lastScanAssignCursor).keyBucketsSkipCount() == 5

        when:
        // add wal key values
        def shortValueList2 = Mock.prepareShortValueList(20, 0)[10..-1]
        def wal = oneSlot.getWalByGroupIndex(0)
        for (shortV in shortValueList2) {
            wal.put(true, shortV.key(), shortV)
        }
        // reset
        veloUserData.lastScanAssignCursor = 0L
        reply = sGroup.execute('scan . match key:* count 5 type string') { data ->
            data[1] = scanCursor.toLong().toString().bytes
        }
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 2
        (reply as MultiBulkReply).replies[1] instanceof MultiBulkReply
        ((MultiBulkReply) (reply as MultiBulkReply).replies[1]).replies.length == 5
        !ScanCursor.fromLong(veloUserData.lastScanAssignCursor).walIterateEnd
        ScanCursor.fromLong(veloUserData.lastScanAssignCursor).walSkipCount() == 5

        when:
        veloUserData.lastScanAssignCursor = 0L
        // wal 10 + key buckets 5
        reply = sGroup.execute('scan . match key:* count 15 type string') { data ->
            data[1] = scanCursor.toLong().toString().bytes
        }
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 2
        (reply as MultiBulkReply).replies[1] instanceof MultiBulkReply
        ((MultiBulkReply) (reply as MultiBulkReply).replies[1]).replies.length == 15
        ScanCursor.fromLong(veloUserData.lastScanAssignCursor).walIterateEnd
        ScanCursor.fromLong(veloUserData.lastScanAssignCursor).keyBucketsSkipCount() == 5

        when:
        veloUserData.lastScanAssignCursor = 0L
        // key buckets clear, only left wal key values
        keyLoader.flush()
        reply = sGroup.execute('scan . match key:* count 15 type string') { data ->
            data[1] = scanCursor.toLong().toString().bytes
        }
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 2
        (reply as MultiBulkReply).replies[1] instanceof MultiBulkReply
        ((MultiBulkReply) (reply as MultiBulkReply).replies[1]).replies.length == 10

        when:
        veloUserData.lastScanAssignCursor = 0L
        // wal not done
        ConfForSlot.global.confWal.onceScanMaxLoopCount = 1
        reply = sGroup.execute('scan . match key:* count 15 type string') { data ->
            data[1] = scanCursor.toLong().toString().bytes
        }
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 2
        (reply as MultiBulkReply).replies[1] instanceof MultiBulkReply
        ((MultiBulkReply) (reply as MultiBulkReply).replies[1]).replies.length == 10

        when:
        ConfForSlot.global.confWal.onceScanMaxLoopCount = 1024
        veloUserData.lastScanAssignCursor = 0L
        // wal key values clear
        wal.clear()
        reply = sGroup.execute('scan . match key:* count 15 type string') { data ->
            data[1] = scanCursor.toLong().toString().bytes
        }
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies[1] == MultiBulkReply.EMPTY

        when:
        // scan from key buckets
        def scanCursorFromKeyBuckets = new ScanCursor((short) 0, 0, ScanCursor.ONE_WAL_SKIP_COUNT_ITERATE_END, (short) 0, (byte) 0, (byte) 0)
        veloUserData.lastScanAssignCursor = scanCursorFromKeyBuckets.toLong()
        reply = sGroup.execute('scan . match key:* count 10 type string') { data ->
            data[1] = scanCursorFromKeyBuckets.toLong().toString().bytes
        }
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies[1] == MultiBulkReply.EMPTY

        when:
        // count, invalid integer
        reply = sGroup.execute('scan . match key:* count a type string') { data ->
            data[1] = scanCursor.toLong().toString().bytes
        }
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        reply = sGroup.execute('scan . match key:* count -1 type string') { data ->
            data[1] = scanCursor.toLong().toString().bytes
        }
        then:
        reply == ErrorReply.SYNTAX

        when:
        // bug 70.6: count 0 is not a positive integer, redis rejects it
        veloUserData.lastScanAssignCursor = 0L
        reply = sGroup.execute('scan . count 0') { data ->
            data[1] = scanCursor.toLong().toString().bytes
        }
        then:
        reply == ErrorReply.SYNTAX

        when:
        // cursor arg is not an integer, redis replies 'invalid cursor'
        reply = sGroup.execute('scan abc')
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message == 'invalid cursor'

        when:
        // follow-up review: cursor with out of range slot must reply an error, not throw
        def badSlotCursor = new ScanCursor((short) 3, 0, (short) 0, (short) 0, (byte) 0, (byte) 0)
        veloUserData.lastScanAssignCursor = badSlotCursor.toLong()
        reply = sGroup.execute('scan . count 10') { data ->
            data[1] = badSlotCursor.toLong().toString().bytes
        }
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message == 'invalid cursor'

        when:
        // negative slot from a crafted negative cursor
        veloUserData.lastScanAssignCursor = -1L
        reply = sGroup.execute('scan . count 10') { data ->
            data[1] = '-1'.bytes
        }
        then:
        reply instanceof ErrorReply

        when:
        reply = sGroup.execute('scan . match key:* xxx 10 type string') { data ->
            data[1] = scanCursor.toLong().toString().bytes
        }
        then:
        reply == ErrorReply.SYNTAX

        when:
        veloUserData.lastScanAssignCursor = 0L
        reply = sGroup.execute('scan 1 match key:* xxx 10 type string')
        then:
        reply instanceof ErrorReply

        when:
        reply = sGroup.execute('scan a match key:* xxx 10 type string')
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message == 'invalid cursor'

        when:
        def scanCursor1 = new ScanCursor((short) 0, 0, (short) 0, (short) 0, (byte) 0, (byte) 0)
        reply = sGroup.execute('scan . match key:* xxx 10 type') { data ->
            data[1] = scanCursor1.toLong().toString().bytes
        }
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = sGroup.execute('scan . match key:* xxx 10 count') { data ->
            data[1] = scanCursor1.toLong().toString().bytes
        }
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = sGroup.execute('scan . match match xxx 10 match') { data ->
            data[1] = scanCursor1.toLong().toString().bytes
        }
        then:
        reply == ErrorReply.SYNTAX

        when:
        // bug 70.1 regression: WAL phase ends exactly at COUNT on the last wal group,
        // the handed-back cursor must resume key buckets from wal group 0
        keyLoader.flush()
        wal.clear()
        def lastGroupIndex = Wal.calcWalGroupNumber() - 1
        // 10 keys persisted in key buckets of wal group 0
        keyLoader.persistShortValueListBatchInOneWalGroup(0, Mock.prepareShortValueList(10, 0))
        // 10 keys sitting in the WAL delay maps of the last wal group, distinct key names
        def lastGroupWal = oneSlot.getWalByGroupIndex(lastGroupIndex)
        def shortValueListForLastGroupWal = Mock.prepareShortValueList(10,
                lastGroupIndex * ConfForSlot.global.confWal.oneChargeBucketNumber) { v ->
            new Wal.V(v.seq(), v.bucketIndex(), v.keyHash(), v.expireAt(), v.spType(),
                    'key:w' + v.key().substring(4), v.cvEncoded(), v.isFromMerge())
        }
        for (shortV in shortValueListForLastGroupWal) {
            lastGroupWal.put(true, shortV.key(), shortV)
        }
        veloUserData.lastScanAssignCursor = 0L
        def allKeys = [] as Set
        reply = sGroup.execute('scan . count 10') { data ->
            data[1] = '0'.bytes
        }
        for (keyReply in ((MultiBulkReply) (reply as MultiBulkReply).replies[1]).replies) {
            allKeys << (keyReply as BulkReply).asString()
        }
        then:
        reply instanceof MultiBulkReply
        ((MultiBulkReply) (reply as MultiBulkReply).replies[1]).replies.length == 10
        // wal iterate end cursor must not leak the last wal group index
        ScanCursor.fromLong(veloUserData.lastScanAssignCursor).walIterateEnd
        ScanCursor.fromLong(veloUserData.lastScanAssignCursor).walGroupIndex() == 0

        when:
        // continue the iteration until end, key buckets of wal group 0 must be scanned too
        def nextCursor = veloUserData.lastScanAssignCursor.toString()
        int loops = 0
        while (nextCursor != '0' && loops < 100) {
            def r = sGroup.execute('scan . count 10') { data ->
                data[1] = nextCursor.bytes
            }
            def keyListReply = (r as MultiBulkReply).replies[1]
            if (keyListReply instanceof MultiBulkReply) {
                for (keyReply in ((MultiBulkReply) keyListReply).replies) {
                    allKeys << (keyReply as BulkReply).asString()
                }
            }
            nextCursor = ((r as MultiBulkReply).replies[0] as BulkReply).asString()
            loops++
        }
        then:
        loops < 100
        allKeys.size() == 20

        when:
        // bug 70.2 regression: keys spread across physical buckets of one wal group,
        // the resumed cursor must not skip never-examined buckets
        keyLoader.flush()
        lastGroupWal.clear()
        def targetKeys0 = Mock.prepareTargetBucketIndexKeyList(10, 0)
        def keysForBucket0 = Mock.prepareShortValueList(10, 0) { v ->
            def targetKey = targetKeys0[(int) v.seq()]
            new Wal.V(v.seq(), 0, KeyHash.hash(targetKey.bytes), v.expireAt(), v.spType(), targetKey, v.cvEncoded(), v.isFromMerge())
        }
        def targetKeys1 = Mock.prepareTargetBucketIndexKeyList(10, 1)
        def keysForBucket1 = Mock.prepareShortValueList(10, 1) { v ->
            def targetKey = targetKeys1[(int) v.seq()]
            new Wal.V(v.seq(), 1, KeyHash.hash(targetKey.bytes), v.expireAt(), v.spType(), targetKey, v.cvEncoded(), v.isFromMerge())
        }
        keyLoader.persistShortValueListBatchInOneWalGroup(0, keysForBucket0 + keysForBucket1)
        veloUserData.lastScanAssignCursor = 0L
        def allKeys2 = [] as Set
        def nextCursor2 = '0'
        int loops2 = 0
        while (loops2 < 100) {
            def r = sGroup.execute('scan . count 10') { data ->
                data[1] = nextCursor2.bytes
            }
            def keyListReply = (r as MultiBulkReply).replies[1]
            if (keyListReply instanceof MultiBulkReply) {
                for (keyReply in ((MultiBulkReply) keyListReply).replies) {
                    allKeys2 << (keyReply as BulkReply).asString()
                }
            }
            nextCursor2 = ((r as MultiBulkReply).replies[0] as BulkReply).asString()
            loops2++
            if (nextCursor2 == '0') {
                break
            }
        }
        then:
        loops2 < 100
        allKeys2.size() == 20

        cleanup:
        RoleController.resetForTest()
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test sentinel'() {
        given:
        def sGroup = new SGroup(null, null, null)

        when:
        def reply = sGroup.execute('sentinel zzz')
        then:
        reply == ErrorReply.NOT_SUPPORT
    }

    def 'test set'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def sGroup = new SGroup(null, null, null)
        sGroup.byPassGetSet = inMemoryGetSet
        sGroup.from(BaseCommand.mockAGroup())

        when:
        inMemoryGetSet.remove(slot, 'a')
        def reply = sGroup.execute('set a value')
        def slotWithKeyHash = sGroup.slotWithKeyHashListParsed[0]
        then:
        reply == OKReply.INSTANCE
        inMemoryGetSet.getBuf(slot, 'a', slotWithKeyHash.bucketIndex(), slotWithKeyHash.keyHash())
                .cv().compressedData == 'value'.bytes

        when:
        inMemoryGetSet.remove(slot, 'a')
        reply = sGroup.execute('set a value nx')
        then:
        reply == OKReply.INSTANCE

        when:
        // set nx again
        reply = sGroup.execute('set a value nx')
        then:
        reply == NilReply.INSTANCE

        when:
        reply = sGroup.execute('set a value xx')
        then:
        reply == OKReply.INSTANCE

        when:
        inMemoryGetSet.remove(slot, 'a')
        reply = sGroup.execute('set a value xx')
        then:
        reply == NilReply.INSTANCE

        when:
        inMemoryGetSet.remove(slot, 'a')
        reply = sGroup.execute('set a value keepttl')
        then:
        reply == OKReply.INSTANCE

        when:
        // keepttl set again
        reply = sGroup.execute('set a value keepttl')
        then:
        reply == OKReply.INSTANCE

        when:
        // bug 86.11: keepttl with an expire option is a syntax error in redis, in either order
        inMemoryGetSet.remove(slot, 'a')
        sGroup.execute('set a v ex 100')
        reply = sGroup.execute('set a v2 ex 50 keepttl')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = sGroup.execute('set a v2 keepttl px 5000')
        then:
        reply == ErrorReply.SYNTAX

        when:
        // bug 86.12: expire overflow must be rejected, not stored as an already-expired key
        inMemoryGetSet.remove(slot, 'a')
        reply = sGroup.execute('set a v ex 9223372036854775807')
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message.contains("invalid expire time in 'set' command")

        when:
        reply = sGroup.execute('set a v px 9223372036854775807')
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message.contains("invalid expire time in 'set' command")

        when:
        reply = sGroup.execute('set a v exat 9223372036854775807')
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message.contains("invalid expire time in 'set' command")

        when:
        inMemoryGetSet.remove(slot, 'a')
        reply = sGroup.execute('set a value get')
        then:
        reply == NilReply.INSTANCE

        when:
        reply = sGroup.execute('set a value get')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString() == 'value'

        when:
        def cv = Mock.prepareCompressedValueList(1)[0]
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_HASH
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = sGroup.execute('set a value get')
        then:
        reply == ErrorReply.WRONG_TYPE

        when:
        // redis replies syntax error when NX and XX are both given
        reply = sGroup.execute('set b value nx xx')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = sGroup.execute('set a value ex 10')
        then:
        reply == OKReply.INSTANCE
        inMemoryGetSet.getBuf(slot, 'a', slotWithKeyHash.bucketIndex(), slotWithKeyHash.keyHash())
                .cv().expireAt > System.currentTimeMillis() + 9000

        when:
        reply = sGroup.execute('set a value px 10000')
        then:
        reply == OKReply.INSTANCE
        inMemoryGetSet.getBuf(slot, 'a', slotWithKeyHash.bucketIndex(), slotWithKeyHash.keyHash())
                .cv().expireAt > System.currentTimeMillis() + 9000

        when:
        reply = sGroup.execute('set a value exat ' + ((System.currentTimeMillis() / 1000).intValue() + 10))
        then:
        reply == OKReply.INSTANCE
        inMemoryGetSet.getBuf(slot, 'a', slotWithKeyHash.bucketIndex(), slotWithKeyHash.keyHash())
                .cv().expireAt > System.currentTimeMillis() + 9000

        when:
        reply = sGroup.execute('set a value pxat ' + (System.currentTimeMillis() + 10000))
        then:
        reply == OKReply.INSTANCE
        inMemoryGetSet.getBuf(slot, 'a', slotWithKeyHash.bucketIndex(), slotWithKeyHash.keyHash())
                .cv().expireAt > System.currentTimeMillis() + 9000

        when:
        reply = sGroup.execute('set a value pxat -1')
        then:
        // redis answers "invalid expire time in 'set' command"
        reply instanceof ErrorReply
        (reply as ErrorReply).message == "invalid expire time in 'set' command"

        when:
        reply = sGroup.execute('set a value pxat 0')
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message == "invalid expire time in 'set' command"

        when:
        reply = sGroup.execute('set a value ex -1')
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message == "invalid expire time in 'set' command"

        when:
        reply = sGroup.execute('set a value ex 0')
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message == "invalid expire time in 'set' command"

        when:
        reply = sGroup.execute('set a value px -1')
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message == "invalid expire time in 'set' command"

        when:
        reply = sGroup.execute('set a value exat -1')
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message == "invalid expire time in 'set' command"

        when:
        reply = sGroup.execute('set a value pxat a')
        then:
        // redis answers 'value is not an integer or out of range'
        reply == ErrorReply.INVALID_INTEGER

        when:
        reply = sGroup.execute('set a value zz')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = sGroup.execute('set a value ex')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = sGroup.execute('set >key value')
        then:
        reply == ErrorReply.KEY_TOO_LONG

        when:
        reply = sGroup.execute('set a >value')
        then:
        reply == ErrorReply.VALUE_TOO_LONG
    }

    def 'test set nx get and xx get preserve flags'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def sGroup = new SGroup(null, null, null)
        sGroup.byPassGetSet = inMemoryGetSet
        sGroup.from(BaseCommand.mockAGroup())

        when: 'set a key first'
        inMemoryGetSet.remove(slot, 'a')
        def reply = sGroup.execute('set a oldvalue')
        def slotWithKeyHash = sGroup.slotWithKeyHashListParsed[0]
        then:
        reply == OKReply.INSTANCE

        when: 'SET a newvalue NX GET on existing key - NX prevents write but GET returns old value'
        reply = sGroup.execute('set a newvalue nx get')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString() == 'oldvalue'
        inMemoryGetSet.getBuf(slot, 'a', slotWithKeyHash.bucketIndex(), slotWithKeyHash.keyHash())
                .cv().compressedData == 'oldvalue'.bytes

        when: 'remove key, SET a value XX GET on non-existing key - XX should prevent write and return nil'
        inMemoryGetSet.remove(slot, 'a')
        reply = sGroup.execute('set a newvalue xx get')
        then:
        reply == NilReply.INSTANCE

        when: 'SET a value with TTL, then SET with KEEPTTL GET - should preserve TTL'
        inMemoryGetSet.remove(slot, 'a')
        reply = sGroup.execute('set a value ex 100')
        then:
        reply == OKReply.INSTANCE

        when:
        def savedExpireAt = inMemoryGetSet.getBuf(slot, 'a', slotWithKeyHash.bucketIndex(), slotWithKeyHash.keyHash())
                .cv().expireAt
        reply = sGroup.execute('set a newvalue keepttl get')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString() == 'value'
        inMemoryGetSet.getBuf(slot, 'a', slotWithKeyHash.bucketIndex(), slotWithKeyHash.keyHash())
                .cv().expireAt == savedExpireAt

        when: 'NX GET on existing non-string key returns WRONGTYPE error'
        inMemoryGetSet.remove(slot, 'a')
        def cvNotString = Mock.prepareCompressedValueList(1)[0]
        cvNotString.dictSeqOrSpType = CompressedValue.SP_TYPE_HASH
        inMemoryGetSet.put(slot, 'a', 0, cvNotString)
        reply = sGroup.execute('set a newvalue nx get')
        then:
        reply == ErrorReply.WRONG_TYPE
    }

    def 'test setbit'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def sGroup = new SGroup('setbit', null, null)
        sGroup.byPassGetSet = inMemoryGetSet
        sGroup.from(BaseCommand.mockAGroup())

        when:
        inMemoryGetSet.remove(slot, 'a')
        def reply = sGroup.execute('setbit a 0 1')
        then:
        reply == IntegerReply.REPLY_0

        when:
        reply = sGroup.execute('setbit a 0 1')
        then:
        reply == IntegerReply.REPLY_1

        when:
        reply = sGroup.execute('setbit a 0 0')
        then:
        reply == IntegerReply.REPLY_1

        when:
        reply = sGroup.execute('setbit a 0 0')
        then:
        reply == IntegerReply.REPLY_0

        when:
        def cv = Mock.prepareCompressedValueList(1)[0]
        cv.compressedData = 'foobar'.bytes
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = sGroup.execute('setbit a 1 0')
        then:
        reply == IntegerReply.REPLY_1

        when:
        reply = sGroup.execute('setbit a 1 1')
        then:
        reply == IntegerReply.REPLY_0

        when:
        reply = sGroup.execute('setbit a 0 2')
        then:
        reply == new ErrorReply('bit is not an integer or out of range')

        when:
        reply = sGroup.execute('setbit a 0 10')
        then:
        reply == new ErrorReply('bit is not an integer or out of range')

        when:
        reply = sGroup.execute('setbit a ' + 1024 * 1024 + ' 1')
        then:
        reply == new ErrorReply('bit offset is not an integer or out of range')

        when:
        reply = sGroup.execute('setbit a -1 1')
        then:
        reply == new ErrorReply('bit offset is not an integer or out of range')

        when:
        reply = sGroup.execute('setbit a _ 1')
        then:
        reply == new ErrorReply('bit offset is not an integer or out of range')

        when:
        reply = sGroup.execute('setbit >key 0 10')
        then:
        reply == ErrorReply.KEY_TOO_LONG

        when:
        // bug 86.4: a non-string key must answer WRONGTYPE instead of being rewritten as a corrupted string
        def cvWrongTypeSetbit = Mock.prepareCompressedValueList(1)[0]
        cvWrongTypeSetbit.dictSeqOrSpType = CompressedValue.SP_TYPE_SET
        def rhkWrongTypeSetbit = new RedisHashKeys()
        rhkWrongTypeSetbit.add('m1')
        cvWrongTypeSetbit.compressedData = rhkWrongTypeSetbit.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvWrongTypeSetbit)
        sGroup.execute('setbit a 0 1')
        then:
        def e2 = thrown(TypeMismatchException)
        e2.message.contains('Expect type string')

        when:
        // the wrong-type key must be untouched
        def cvAfterSetbit = inMemoryGetSet.getBuf(slot, 'a', 0, 0).cv()
        then:
        cvAfterSetbit.dictSeqOrSpType == CompressedValue.SP_TYPE_SET
        RedisHashKeys.decode(cvAfterSetbit.compressedData).contains('m1')
    }

    def 'test setex'() {
        given:
        def data4 = new byte[4][]
        data4[1] = 'a'.bytes
        data4[2] = '10'.bytes
        data4[3] = 'value'.bytes

        def inMemoryGetSet = new InMemoryGetSet()

        def sGroup = new SGroup('setex', data4, null)
        sGroup.byPassGetSet = inMemoryGetSet
        sGroup.from(BaseCommand.mockAGroup())

        when:
        sGroup.slotWithKeyHashListParsed = _SGroup.parseSlots('setex', data4, sGroup.slotNumber)
        inMemoryGetSet.remove(slot, 'a')
        def reply = sGroup.handle()
        then:
        reply == OKReply.INSTANCE
    }

    def 'test setnx'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def sGroup = new SGroup(null, null, null)
        sGroup.byPassGetSet = inMemoryGetSet
        sGroup.from(BaseCommand.mockAGroup())

        when:
        inMemoryGetSet.remove(slot, 'a')
        def reply = sGroup.execute('setnx a value')
        then:
        reply == IntegerReply.REPLY_1

        when:
        reply = sGroup.execute('setnx a value')
        then:
        reply == IntegerReply.REPLY_0

        when:
        reply = sGroup.execute('setnx >key value')
        then:
        reply == ErrorReply.KEY_TOO_LONG
    }

    def 'test setrange'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def sGroup = new SGroup(null, null, null)
        sGroup.byPassGetSet = inMemoryGetSet
        sGroup.from(BaseCommand.mockAGroup())

        when:
        inMemoryGetSet.remove(slot, 'a')
        def reply = sGroup.execute('setrange a 1 value')

        def slotWithKeyHash = sGroup.slotWithKeyHashListParsed[0]

        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 6
        inMemoryGetSet.getBuf(slot, 'a', slotWithKeyHash.bucketIndex(), slotWithKeyHash.keyHash())
                .cv().compressedData[1..-1] == 'value'.bytes

        when:
        reply = sGroup.execute('setrange a 1 value')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 6

        when:
        def cv = Mock.prepareCompressedValueList(1)[0]
        cv.compressedData = '1234567890'.bytes
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = sGroup.execute('setrange a 1 value')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 10
        inMemoryGetSet.getBuf(slot, 'a', slotWithKeyHash.bucketIndex(), slotWithKeyHash.keyHash())
                .cv().compressedData == '1value7890'.bytes

        when:
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = sGroup.execute('setrange a 0 value')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 10
        inMemoryGetSet.getBuf(slot, 'a', slotWithKeyHash.bucketIndex(), slotWithKeyHash.keyHash())
                .cv().compressedData == 'value67890'.bytes

        when:
        reply = sGroup.execute('setrange a -1 value')
        then:
        reply == new ErrorReply('offset is out of range')

        when:
        // bug 86.13: the resulting length must be bounded, a huge offset used to throw
        // NegativeArraySizeException or attempt a giant allocation instead of an error reply
        reply = sGroup.execute('setrange b 2147483647 v')
        then:
        reply == ErrorReply.VALUE_TOO_LONG

        when:
        reply = sGroup.execute('setrange b 1048577 v')
        then:
        reply == ErrorReply.VALUE_TOO_LONG

        when:
        // at the exact cap boundary the write is still allowed
        inMemoryGetSet.remove(slot, 'b')
        reply = sGroup.execute('setrange b 1048571 value')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1048576

        when:
        reply = sGroup.execute('setrange a a value')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        reply = sGroup.execute('setrange >key 1 value')
        then:
        reply == ErrorReply.KEY_TOO_LONG

        when:
        reply = sGroup.execute('setrange a 1 >value')
        then:
        reply == ErrorReply.VALUE_TOO_LONG

        when:
        // bug 86.4: a non-string key must answer WRONGTYPE instead of being rewritten as a corrupted string
        def cvWrongType = Mock.prepareCompressedValueList(1)[0]
        cvWrongType.dictSeqOrSpType = CompressedValue.SP_TYPE_SET
        def rhkWrongType = new RedisHashKeys()
        rhkWrongType.add('m1')
        cvWrongType.compressedData = rhkWrongType.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvWrongType)
        sGroup.execute('setrange a 1 value')
        then:
        def e1 = thrown(TypeMismatchException)
        e1.message.contains('Expect type string')

        when:
        // the wrong-type key must be untouched
        def cvAfterSetrange = inMemoryGetSet.getBuf(slot, 'a', slotWithKeyHash.bucketIndex(), slotWithKeyHash.keyHash())
                .cv()
        then:
        cvAfterSetrange.dictSeqOrSpType == CompressedValue.SP_TYPE_SET
        RedisHashKeys.decode(cvAfterSetrange.compressedData).contains('m1')
    }

    def 'test strlen'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def sGroup = new SGroup(null, null, null)
        sGroup.byPassGetSet = inMemoryGetSet
        sGroup.from(BaseCommand.mockAGroup())

        when:
        inMemoryGetSet.remove(slot, 'a')
        def reply = sGroup.execute('strlen a')
        then:
        reply == IntegerReply.REPLY_0

        when:
        def cv = Mock.prepareCompressedValueList(1)[0]
        cv.compressedData = '1234567890'.bytes

        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = sGroup.execute('strlen a')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 10

        when:
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_NUM_INT
        cv.compressedData = new byte[4]
        ByteBuffer.wrap(cv.compressedData).putInt(123456)
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = sGroup.execute('strlen a')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 6

        when:
        // bug 86.5: a non-string key must answer WRONGTYPE, not the encoded payload length
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_SET
        def rhkWrongTypeStrlen = new RedisHashKeys()
        rhkWrongTypeStrlen.add('m1')
        rhkWrongTypeStrlen.add('m2')
        cv.compressedData = rhkWrongTypeStrlen.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = sGroup.execute('strlen a')
        then:
        reply == ErrorReply.WRONG_TYPE
    }

    def 'test select'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def sGroup = new SGroup(null, null, null)
        sGroup.byPassGetSet = inMemoryGetSet
        sGroup.from(BaseCommand.mockAGroup())

        when:
        def reply = sGroup.execute('select 1')
        then:
        reply == ErrorReply.NOT_SUPPORT
//        reply == OKReply.INSTANCE
    }

    def 'test sadd'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def sGroup = new SGroup(null, null, null)
        sGroup.byPassGetSet = inMemoryGetSet
        sGroup.from(BaseCommand.mockAGroup())

        when:
        inMemoryGetSet.remove(slot, 'a')
        def reply = sGroup.execute('sadd a 1 2')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 2

        when:
        def cv = Mock.prepareCompressedValueList(1)[0]
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_SET
        def rhk = new RedisHashKeys()
        rhk.add('1')
        cv.compressedData = rhk.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = sGroup.execute('sadd a 1 2')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1

        when:
        rhk.remove('1')
        RedisHashKeys.HASH_MAX_SIZE.times {
            rhk.add(it.toString())
        }
        cv.compressedData = rhk.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = sGroup.execute('sadd a -1 -2')
        then:
        reply == ErrorReply.SET_SIZE_TO_LONG

        when:
        reply = sGroup.execute('sadd >key 1 2')
        then:
        reply == ErrorReply.KEY_TOO_LONG

        when:
        reply = sGroup.execute('sadd a >key 2')
        then:
        reply == ErrorReply.SET_MEMBER_LENGTH_TO_LONG
    }

    def 'test scard'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def sGroup = new SGroup(null, null, null)
        sGroup.byPassGetSet = inMemoryGetSet
        sGroup.from(BaseCommand.mockAGroup())

        when:
        inMemoryGetSet.remove(slot, 'a')
        def reply = sGroup.execute('scard a')
        then:
        reply == IntegerReply.REPLY_0

        when:
        def cv = Mock.prepareCompressedValueList(1)[0]
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_SET
        def rhk = new RedisHashKeys()
        rhk.add('1')
        cv.compressedData = rhk.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = sGroup.execute('scard a')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1

        when:
        reply = sGroup.execute('scard >key')
        then:
        reply == ErrorReply.KEY_TOO_LONG
    }

    def 'test sdiff'() {
        given:
        def data3 = new byte[3][]
        data3[1] = 'a'.bytes
        data3[2] = 'b'.bytes

        def inMemoryGetSet = new InMemoryGetSet()

        def sGroup = new SGroup('sdiff', data3, null)
        sGroup.byPassGetSet = inMemoryGetSet
        sGroup.from(BaseCommand.mockAGroup())

        when:
        sGroup.slotWithKeyHashListParsed = _SGroup.parseSlots('sdiff', data3, sGroup.slotNumber)
        inMemoryGetSet.remove(slot, 'a')
        inMemoryGetSet.remove(slot, 'b')
        def reply = sGroup.sdiff(false, false)
        then:
        reply == MultiBulkReply.EMPTY

        when:
        // a single missing key is still an empty union
        reply = sGroup.sdiff(false, true)
        then:
        reply == MultiBulkReply.EMPTY

        when:
        // bug 86.1: a missing first key does not empty the union, redis continues with the remaining keys
        def cvListU = Mock.prepareCompressedValueList(1)
        def cvBUnion = cvListU[0]
        cvBUnion.dictSeqOrSpType = CompressedValue.SP_TYPE_SET
        def rhkBUnion = new RedisHashKeys()
        rhkBUnion.add('x')
        rhkBUnion.add('y')
        rhkBUnion.add('z')
        cvBUnion.compressedData = rhkBUnion.encode()
        inMemoryGetSet.put(slot, 'b', 0, cvBUnion)
        reply = sGroup.sdiff(false, true)
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 3

        when:
        // cleanup for the following cases
        inMemoryGetSet.remove(slot, 'b')
        boolean wrongTypeException = false
        def cvList = Mock.prepareCompressedValueList(2)
        def cvA = cvList[0]
        cvA.dictSeqOrSpType = CompressedValue.SP_TYPE_HASH
        inMemoryGetSet.put(slot, 'a', 0, cvA)
        try {
            sGroup.sdiff(false, false)
        } catch (TypeMismatchException e) {
            println e.message
            wrongTypeException = true
        }
        then:
        wrongTypeException

        when:
        cvA.dictSeqOrSpType = CompressedValue.SP_TYPE_SET
        def rhkA = new RedisHashKeys()
        rhkA.add('1')
        cvA.compressedData = rhkA.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvA)
        reply = sGroup.sdiff(false, false)
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 1

        when:
        reply = sGroup.sdiff(true, false)
        then:
        reply == MultiBulkReply.EMPTY

        when:
        reply = sGroup.sdiff(false, true)
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 1

        when:
        // empty set
        rhkA.remove('1')
        cvA.compressedData = rhkA.encode()

        inMemoryGetSet.put(slot, 'a', 0, cvA)
        reply = sGroup.sdiff(false, false)
        then:
        reply == MultiBulkReply.EMPTY

        when:
        reply = sGroup.sdiff(true, false)
        then:
        reply == MultiBulkReply.EMPTY

        when:
        reply = sGroup.sdiff(false, true)
        then:
        reply == MultiBulkReply.EMPTY

        when:
        rhkA.add('1')
        rhkA.add('2')
        cvA.compressedData = rhkA.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvA)
        def cvB = cvList[1]
        cvB.dictSeqOrSpType = CompressedValue.SP_TYPE_SET
        def rhkB = new RedisHashKeys()
        cvB.compressedData = rhkB.encode()
        inMemoryGetSet.put(slot, 'b', 0, cvB)
        reply = sGroup.sdiff(false, false)
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 2

        when:
        reply = sGroup.sdiff(true, false)
        then:
        reply == MultiBulkReply.EMPTY

        when:
        reply = sGroup.sdiff(false, true)
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 2

        when:
        rhkB.add('1')
        cvB.compressedData = rhkB.encode()
        inMemoryGetSet.put(slot, 'b', 0, cvB)
        reply = sGroup.sdiff(false, false)
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 1
        ((reply as MultiBulkReply).replies[0] as BulkReply).asString() == '2'

        when:
        reply = sGroup.sdiff(true, false)
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 1
        ((reply as MultiBulkReply).replies[0] as BulkReply).asString() == '1'

        when:
        rhkB.remove('1')
        rhkB.add('3')
        cvB.compressedData = rhkB.encode()
        inMemoryGetSet.put(slot, 'b', 0, cvB)
        reply = sGroup.sdiff(true, false)
        then:
        reply == MultiBulkReply.EMPTY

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
        sGroup.crossRequestWorker = true
        reply = sGroup.sdiff(true, false)
        eventloopCurrent.run()
        then:
        reply instanceof AsyncReply
        (reply as AsyncReply).future.get(5, TimeUnit.SECONDS) == MultiBulkReply.EMPTY

        when:
        reply = sGroup.sdiff(false, true)
        eventloopCurrent.run()
        then:
        reply instanceof AsyncReply
        def sdiffUnionResult = (reply as AsyncReply).future.get(5, TimeUnit.SECONDS)
        sdiffUnionResult instanceof MultiBulkReply
        (sdiffUnionResult as MultiBulkReply).replies.length == 3

        when:
        data3[1] = new byte[CompressedValue.KEY_MAX_LENGTH + 1]
        reply = sGroup.sdiff(false, false)
        then:
        reply == ErrorReply.KEY_TOO_LONG

        cleanup:
        eventloop.breakEventloop()
    }

    def 'test sdiffstore'() {
        given:
        def data4 = new byte[4][]
        data4[1] = 'dst'.bytes
        data4[2] = 'a'.bytes
        data4[3] = 'b'.bytes

        def inMemoryGetSet = new InMemoryGetSet()

        def sGroup = new SGroup('sdiffstore', data4, null)
        sGroup.byPassGetSet = inMemoryGetSet
        sGroup.from(BaseCommand.mockAGroup())

        when:
        sGroup.slotWithKeyHashListParsed = _SGroup.parseSlots('sdiffstore', data4, sGroup.slotNumber)
        inMemoryGetSet.remove(slot, 'dst')
        inMemoryGetSet.remove(slot, 'a')
        inMemoryGetSet.remove(slot, 'b')
        def reply = sGroup.sdiffstore(false, false)
        then:
        reply == IntegerReply.REPLY_0

        when:
        // bug 86.1: sunionstore with a missing first key stores the union of the remaining keys
        def cvListU2 = Mock.prepareCompressedValueList(1)
        def cvBUnion2 = cvListU2[0]
        cvBUnion2.dictSeqOrSpType = CompressedValue.SP_TYPE_SET
        def rhkBUnion2 = new RedisHashKeys()
        rhkBUnion2.add('x')
        rhkBUnion2.add('y')
        rhkBUnion2.add('z')
        cvBUnion2.compressedData = rhkBUnion2.encode()
        inMemoryGetSet.put(slot, 'b', 0, cvBUnion2)
        reply = sGroup.sdiffstore(false, true)
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 3

        when:
        // the dst key must hold the union members now
        def cvDstUnion = inMemoryGetSet.getBuf(slot, 'dst', 0, 0).cv()
        then:
        cvDstUnion.dictSeqOrSpType == CompressedValue.SP_TYPE_SET
        def rhkDstUnion = RedisHashKeys.decode(cvDstUnion.compressedData)
        rhkDstUnion.contains('x') && rhkDstUnion.contains('y') && rhkDstUnion.contains('z')

        when:
        // cleanup for the following cases
        inMemoryGetSet.remove(slot, 'b')
        boolean wrongTypeException = false
        def cvList = Mock.prepareCompressedValueList(2)
        def cvA = cvList[0]
        cvA.dictSeqOrSpType = CompressedValue.SP_TYPE_HASH
        inMemoryGetSet.put(slot, 'a', 0, cvA)
        try {
            reply = sGroup.sdiffstore(false, false)
        } catch (TypeMismatchException e) {
            println e.message
            wrongTypeException = true
        }
        then:
        wrongTypeException

        when:
        cvA.dictSeqOrSpType = CompressedValue.SP_TYPE_SET
        def rhkA = new RedisHashKeys()
        rhkA.add('1')
        cvA.compressedData = rhkA.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvA)
        reply = sGroup.sdiffstore(false, false)
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1

        when:
        reply = sGroup.sdiffstore(true, false)
        then:
        reply == IntegerReply.REPLY_0

        when:
        reply = sGroup.sdiffstore(false, true)
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1

        when:
        // empty set
        rhkA.remove('1')
        cvA.compressedData = rhkA.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvA)
        reply = sGroup.sdiffstore(false, false)
        then:
        reply == IntegerReply.REPLY_0

        when:
        reply = sGroup.sdiffstore(true, false)
        then:
        reply == IntegerReply.REPLY_0

        when:
        reply = sGroup.sdiffstore(false, true)
        then:
        reply == IntegerReply.REPLY_0

        when:
        rhkA.add('1')
        rhkA.add('2')
        cvA.compressedData = rhkA.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvA)
        def cvB = cvList[1]
        cvB.dictSeqOrSpType = CompressedValue.SP_TYPE_SET
        def rhkB = new RedisHashKeys()
        cvB.compressedData = rhkB.encode()
        inMemoryGetSet.put(slot, 'b', 0, cvB)
        reply = sGroup.sdiffstore(false, false)
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 2

        when:
        reply = sGroup.sdiffstore(true, false)
        then:
        reply == IntegerReply.REPLY_0

        when:
        reply = sGroup.sdiffstore(false, true)
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 2

        when:
        rhkB.add('1')
        cvB.compressedData = rhkB.encode()
        inMemoryGetSet.put(slot, 'b', 0, cvB)
        reply = sGroup.sdiffstore(false, false)
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1
        RedisHashKeys.decode(inMemoryGetSet.getBuf(slot, 'dst', 0, 0L).cv().compressedData).contains('2')

        when:
        reply = sGroup.sdiffstore(true, false)
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1
        RedisHashKeys.decode(inMemoryGetSet.getBuf(slot, 'dst', 0, 0L).cv().compressedData).contains('1')

        when:
        rhkB.remove('1')
        rhkB.add('3')
        cvB.compressedData = rhkB.encode()
        inMemoryGetSet.put(slot, 'b', 0, cvB)
        reply = sGroup.sdiffstore(true, false)
        then:
        reply == IntegerReply.REPLY_0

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
        sGroup.crossRequestWorker = true
        reply = sGroup.sdiffstore(false, false)
        eventloopCurrent.run()
        then:
        reply instanceof AsyncReply
        def sdDiffAsyncResult = (reply as AsyncReply).future.get(5, TimeUnit.SECONDS)
        sdDiffAsyncResult instanceof IntegerReply
        (sdDiffAsyncResult as IntegerReply).integer == 2

        when:
        reply = sGroup.sdiffstore(true, false)
        eventloopCurrent.run()
        then:
        reply instanceof AsyncReply
        (reply as AsyncReply).future.get(5, TimeUnit.SECONDS) == IntegerReply.REPLY_0

        when:
        reply = sGroup.sdiffstore(false, true)
        eventloopCurrent.run()
        then:
        reply instanceof AsyncReply
        def sdUnionResult1 = (reply as AsyncReply).future.get(5, TimeUnit.SECONDS)
        sdUnionResult1 instanceof IntegerReply
        (sdUnionResult1 as IntegerReply).integer == 3

        when:
        rhkA.remove('1')
        rhkA.remove('2')
        cvA.compressedData = rhkA.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvA)
        reply = sGroup.sdiffstore(false, false)
        eventloopCurrent.run()
        then:
        reply instanceof AsyncReply
        (reply as AsyncReply).future.get(5, TimeUnit.SECONDS) == IntegerReply.REPLY_0

        when:
        reply = sGroup.sdiffstore(true, false)
        eventloopCurrent.run()
        then:
        reply instanceof AsyncReply
        (reply as AsyncReply).future.get(5, TimeUnit.SECONDS) == IntegerReply.REPLY_0

        when:
        reply = sGroup.sdiffstore(false, true)
        eventloopCurrent.run()
        then:
        reply instanceof AsyncReply
        def sdUnionResult2 = (reply as AsyncReply).future.get(5, TimeUnit.SECONDS)
        sdUnionResult2 instanceof IntegerReply
        (sdUnionResult2 as IntegerReply).integer == 1

        when:
        inMemoryGetSet.remove(slot, 'a')
        reply = sGroup.sdiffstore(false, false)
        eventloopCurrent.run()
        then:
        reply instanceof AsyncReply
        (reply as AsyncReply).future.get(5, TimeUnit.SECONDS) == IntegerReply.REPLY_0

        when:
        // bug 86.1 cross worker: sunionstore with a missing first key stores the union of the rest
        reply = sGroup.sdiffstore(false, true)
        eventloopCurrent.run()
        then:
        reply instanceof AsyncReply
        def sdUnionResult3 = (reply as AsyncReply).future.get(5, TimeUnit.SECONDS)
        sdUnionResult3 instanceof IntegerReply
        (sdUnionResult3 as IntegerReply).integer == 1

        when:
        data4[1] = new byte[CompressedValue.KEY_MAX_LENGTH + 1]
        reply = sGroup.sdiffstore(false, false)
        then:
        reply == ErrorReply.KEY_TOO_LONG

        when:
        data4[1] = 'dst'.bytes
        data4[2] = new byte[CompressedValue.KEY_MAX_LENGTH + 1]
        reply = sGroup.sdiffstore(false, false)
        then:
        reply == ErrorReply.KEY_TOO_LONG

        when: 'P1 regression: cross-slot sdiffstore routes dst writes to dst slot eventloop and settles errors'
        def dstLoop = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(10))
                .build()
        dstLoop.keepAlive(true)
        def dstThread = new Thread({ dstLoop.run() }, 'sdiffstore-dst-loop')
        dstThread.start()
        Thread.sleep(50)

        def lp = LocalPersist.instance
        lp.addOneSlot(slot, dstLoop)
        lp.fixSlotThreadId(slot, dstThread.threadId())
        def writeThreadId = new AtomicLong(-1L)
        def failMode = new AtomicInteger(0) // 0=ok, 1=readonly, 2=runtime
        def dstStore = new InMemoryGetSet() {
            @Override
            void put(short s, String key, int bucketIndex, CompressedValue cv) {
                if (s == slot && key == 'dst') {
                    writeThreadId.set(Thread.currentThread().threadId())
                    if (failMode.get() == 1) {
                        throw new ReadonlyException()
                    }
                    if (failMode.get() == 2) {
                        throw new IllegalStateException('sdiffstore dst boom')
                    }
                }
                super.put(s, key, bucketIndex, cv)
            }

            @Override
            boolean remove(short s, String key) {
                if (s == slot && key == 'dst') {
                    writeThreadId.set(Thread.currentThread().threadId())
                    if (failMode.get() == 1) {
                        throw new ReadonlyException()
                    }
                }
                return super.remove(s, key)
            }
        }
        def rhkSrc = new RedisHashKeys()
        rhkSrc.add('m1')
        def cvSrc = Mock.prepareCompressedValueList(1)[0]
        cvSrc.dictSeqOrSpType = CompressedValue.SP_TYPE_SET
        cvSrc.compressedData = rhkSrc.encode()
        dstStore.put(slot, 'src1', 0, cvSrc)

        def crossSGroup = new SGroup(null, null, null)
        crossSGroup.from(BaseCommand.mockAGroup())
        crossSGroup.byPassGetSet = dstStore
        crossSGroup.crossRequestWorker = true

        def okAsync = crossSGroup.execute('sdiffstore dst src1 src2')
        eventloopCurrent.run()
        def okReply = (okAsync as AsyncReply).future.get(5, TimeUnit.SECONDS)
        then:
        okReply instanceof IntegerReply
        (okReply as IntegerReply).integer == 1
        writeThreadId.get() == dstThread.threadId()

        when: 'dst slot throws ReadonlyException on save and on remove'
        failMode.set(1)
        def roSaveAsync = crossSGroup.execute('sdiffstore dst src1 src2')
        eventloopCurrent.run()
        def roSaveReply = (roSaveAsync as AsyncReply).future.get(5, TimeUnit.SECONDS)

        dstStore.remove(slot, 'src1')
        def roRemoveAsync = crossSGroup.execute('sdiffstore dst src1 src2')
        eventloopCurrent.run()
        def roRemoveReply = (roRemoveAsync as AsyncReply).future.get(5, TimeUnit.SECONDS)

        failMode.set(2)
        dstStore.put(slot, 'src1', 0, cvSrc)
        def errAsync = crossSGroup.execute('sdiffstore dst src1 src2')
        eventloopCurrent.run()
        boolean errFailed = false
        try {
            (errAsync as AsyncReply).future.get(5, TimeUnit.SECONDS)
        } catch (ExecutionException ignored) {
            errFailed = true
        }
        then:
        roSaveReply == ErrorReply.READONLY
        roRemoveReply == ErrorReply.READONLY
        errFailed

        cleanup:
        dstLoop?.breakEventloop()
        dstThread?.join(5000)
        eventloop.breakEventloop()
    }

    def 'test sintercard'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def sGroup = new SGroup(null, null, null)
        sGroup.byPassGetSet = inMemoryGetSet
        sGroup.from(BaseCommand.mockAGroup())

        when:
        inMemoryGetSet.remove(slot, 'a')
        inMemoryGetSet.remove(slot, 'b')
        def reply = sGroup.execute('sintercard 2 a b limit 0')
        then:
        reply == IntegerReply.REPLY_0

        when:
        def cvList = Mock.prepareCompressedValueList(2)
        def cvA = cvList[0]
        cvA.dictSeqOrSpType = CompressedValue.SP_TYPE_SET
        def rhkA = new RedisHashKeys()
        cvA.compressedData = rhkA.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvA)
        reply = sGroup.execute('sintercard 2 a b limit 0')
        then:
        reply == IntegerReply.REPLY_0

        when:
        rhkA.add('1')
        cvA.compressedData = rhkA.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvA)
        reply = sGroup.execute('sintercard 2 a b limit 0')
        then:
        reply == IntegerReply.REPLY_0

        when:
        def cvB = cvList[1]
        cvB.dictSeqOrSpType = CompressedValue.SP_TYPE_SET
        def rhkB = new RedisHashKeys()
        cvB.compressedData = rhkB.encode()
        inMemoryGetSet.put(slot, 'b', 0, cvB)
        reply = sGroup.execute('sintercard 2 a b limit 0')
        then:
        reply == IntegerReply.REPLY_0

        when:
        rhkB.add('1')
        cvB.compressedData = rhkB.encode()
        inMemoryGetSet.put(slot, 'b', 0, cvB)
        reply = sGroup.execute('sintercard 2 a b limit 0')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1

        when:
        reply = sGroup.execute('sintercard 2 a b limit 1')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1

        when:
        reply = sGroup.execute('sintercard 2 a b limit 2')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1

        when:
        reply = sGroup.execute('sintercard 1 a')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1

        when:
        reply = sGroup.execute('sintercard 1 a limit 0')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1

        when:
        rhkA.add('2')
        rhkA.add('3')
        cvA.compressedData = rhkA.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvA)
        reply = sGroup.execute('sintercard 1 a limit 2')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 2

        when:
        reply = sGroup.execute('sintercard 0 a')
        then:
        reply == new ErrorReply('numkeys should be greater than 0')

        when:
        reply = sGroup.execute('sintercard 2 a')
        then:
        reply instanceof ErrorReply

        when:
        reply = sGroup.execute('sintercard 2 a b LIMIT 1')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1

        when:
        reply = sGroup.execute('sintercard 2 a b limit -1')
        then:
        reply == new ErrorReply("LIMIT can't be negative")

        when:
        def cvC = Mock.prepareCompressedValueList(1)[0]
        cvC.dictSeqOrSpType = CompressedValue.SP_TYPE_SET
        def rhkC = new RedisHashKeys()
        rhkC.add('1')
        cvC.compressedData = rhkC.encode()
        inMemoryGetSet.put(slot, 'c', 0, cvC)
        reply = sGroup.execute('sintercard 3 a b c limit 2')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1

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
        sGroup.crossRequestWorker = true
        reply = sGroup.execute('sintercard 2 a b limit 2')
        eventloopCurrent.run()
        then:
        reply instanceof AsyncReply
        def sinterResult1 = (reply as AsyncReply).future.get(5, TimeUnit.SECONDS)
        sinterResult1 instanceof IntegerReply
        (sinterResult1 as IntegerReply).integer == 1

        when:
        reply = sGroup.execute('sintercard 2 a b limit 1')
        eventloopCurrent.run()
        then:
        reply instanceof AsyncReply
        def sinterResult2 = (reply as AsyncReply).future.get(5, TimeUnit.SECONDS)
        sinterResult2 instanceof IntegerReply
        (sinterResult2 as IntegerReply).integer == 1

        when:
        reply = sGroup.execute('sintercard 2 a b limit 0')
        eventloopCurrent.run()
        then:
        reply instanceof AsyncReply
        def sinterResult3 = (reply as AsyncReply).future.get(5, TimeUnit.SECONDS)
        sinterResult3 instanceof IntegerReply
        (sinterResult3 as IntegerReply).integer == 1

        when:
        rhkB.remove('1')
        cvB.compressedData = rhkB.encode()
        inMemoryGetSet.put(slot, 'b', 0, cvB)
        reply = sGroup.execute('sintercard 2 a b limit 0')
        eventloopCurrent.run()
        then:
        reply instanceof AsyncReply
        (reply as AsyncReply).future.get(5, TimeUnit.SECONDS) == IntegerReply.REPLY_0

        when:
        inMemoryGetSet.remove(slot, 'b')
        reply = sGroup.execute('sintercard 2 a b limit 0')
        eventloopCurrent.run()
        then:
        reply instanceof AsyncReply
        (reply as AsyncReply).future.get(5, TimeUnit.SECONDS) == IntegerReply.REPLY_0

        when:
        reply = sGroup.execute('sintercard 2 a >key limit 0')
        then:
        reply == ErrorReply.KEY_TOO_LONG

        when:
        reply = sGroup.execute('sintercard a a b limit 0')
        then:
        reply == new ErrorReply('numkeys should be greater than 0')

        when:
        reply = sGroup.execute('sintercard 1 a b limit 0')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = sGroup.execute('sintercard 2 a b limit a')
        then:
        reply == new ErrorReply("LIMIT can't be negative")

        when:
        reply = sGroup.execute('sintercard 2 a b limit_x 0')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = sGroup.execute('sintercard 2 a b limit')
        then:
        reply == ErrorReply.SYNTAX

        when:
        inMemoryGetSet.remove(slot, 'a')
        reply = sGroup.execute('sintercard 3 a b c')
        then:
        reply == IntegerReply.REPLY_0

        cleanup:
        eventloop.breakEventloop()
    }

    def 'test sismember'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def sGroup = new SGroup(null, null, null)
        sGroup.byPassGetSet = inMemoryGetSet
        sGroup.from(BaseCommand.mockAGroup())

        when:
        inMemoryGetSet.remove(slot, 'a')
        def reply = sGroup.execute('sismember a 1')
        then:
        reply == IntegerReply.REPLY_0

        when:
        def cvList = Mock.prepareCompressedValueList(1)
        def cvA = cvList[0]
        cvA.dictSeqOrSpType = CompressedValue.SP_TYPE_SET
        def rhkA = new RedisHashKeys()
        rhkA.add('2')
        rhkA.add('1')
        cvA.compressedData = rhkA.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvA)
        reply = sGroup.execute('sismember a 1')
        then:
        reply == IntegerReply.REPLY_1

        when:
        rhkA.remove('1')
        cvA.compressedData = rhkA.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvA)
        reply = sGroup.execute('sismember a 1')
        then:
        reply == IntegerReply.REPLY_0

        when:
        reply = sGroup.execute('sismember a >key')
        then:
        reply == ErrorReply.SET_MEMBER_LENGTH_TO_LONG

        when:
        reply = sGroup.execute('sismember >key 1')
        then:
        reply == ErrorReply.KEY_TOO_LONG
    }

    def 'test smembers'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def sGroup = new SGroup(null, null, null)
        sGroup.byPassGetSet = inMemoryGetSet
        sGroup.from(BaseCommand.mockAGroup())

        when:
        inMemoryGetSet.remove(slot, 'a')
        def reply = sGroup.execute('smembers a')
        then:
        reply == MultiBulkReply.EMPTY

        when:
        def cvList = Mock.prepareCompressedValueList(1)
        def cvA = cvList[0]
        cvA.dictSeqOrSpType = CompressedValue.SP_TYPE_SET
        def rhkA = new RedisHashKeys()
        rhkA.add('1')
        cvA.compressedData = rhkA.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvA)
        reply = sGroup.execute('smembers a')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 1

        when:
        rhkA.remove('1')
        cvA.compressedData = rhkA.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvA)
        reply = sGroup.execute('smembers a')
        then:
        reply == MultiBulkReply.EMPTY

        when:
        reply = sGroup.execute('smembers >key')
        then:
        reply == ErrorReply.KEY_TOO_LONG
    }

    def 'test smismember'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def sGroup = new SGroup(null, null, null)
        sGroup.byPassGetSet = inMemoryGetSet
        sGroup.from(BaseCommand.mockAGroup())

        when:
        inMemoryGetSet.remove(slot, 'a')
        def reply = sGroup.execute('smismember a 1 2')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 2
        (reply as MultiBulkReply).replies[0] == IntegerReply.REPLY_0
        (reply as MultiBulkReply).replies[1] == IntegerReply.REPLY_0

        when:
        def cvList = Mock.prepareCompressedValueList(1)
        def cvA = cvList[0]
        cvA.dictSeqOrSpType = CompressedValue.SP_TYPE_SET
        def rhkA = new RedisHashKeys()
        rhkA.add('1')
        cvA.compressedData = rhkA.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvA)
        reply = sGroup.execute('smismember a 1 2')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 2
        (reply as MultiBulkReply).replies[0] == IntegerReply.REPLY_1
        (reply as MultiBulkReply).replies[1] == IntegerReply.REPLY_0

        when:
        rhkA.remove('1')
        cvA.compressedData = rhkA.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvA)
        reply = sGroup.execute('smismember a 1 2')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 2
        (reply as MultiBulkReply).replies[0] == IntegerReply.REPLY_0
        (reply as MultiBulkReply).replies[1] == IntegerReply.REPLY_0

        when:
        reply = sGroup.execute('smismember a >key 2')
        then:
        reply == ErrorReply.SET_MEMBER_LENGTH_TO_LONG

        when:
        reply = sGroup.execute('smismember >key 1 2')
        then:
        reply == ErrorReply.KEY_TOO_LONG
    }

    def 'test sort'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def sGroup = new SGroup('sort', null, null)
        sGroup.byPassGetSet = inMemoryGetSet
        sGroup.from(BaseCommand.mockAGroup())

        when:
        inMemoryGetSet.remove(slot, 'a')
        def reply = sGroup.execute('sort a')
        then:
        reply == MultiBulkReply.EMPTY

        when:
        reply = sGroup.execute('sort a by weight_* desc alpha limit 0 1 get #')
        then:
        // sort by pattern not support yet
        reply instanceof ErrorReply

        when:
        reply = sGroup.execute('sort a by')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = sGroup.execute('sort a limit')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = sGroup.execute('sort a get')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = sGroup.execute('sort a store')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = sGroup.execute('sort a xxx')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = sGroup.execute('sort a limit a 10')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        reply = sGroup.execute('sort a limit 0 a')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        def cv = Mock.prepareCompressedValueList(1)[0]
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_SET
        def rhk = new RedisHashKeys()
        10.times {
            rhk.add(String.valueOf(it))
        }
        cv.compressedData = rhk.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = sGroup.execute('sort a limit 1 10')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 9

        when:
        // bug 86.6: GET patterns must not be silently ignored
        reply = sGroup.execute('sort a get obj_*')
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message.contains('not support')

        when:
        reply = sGroup.execute('sort a limit 1 5 alpha')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 5

        when:
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_LIST
        def rl = new RedisList()
        10.times {
            rl.addLast(String.valueOf(it).bytes)
        }
        cv.compressedData = rl.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = sGroup.execute('sort a limit 1 10')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 9

        when:
        reply = sGroup.execute('sort a limit 1 5 alpha')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 5

        when:
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_ZSET
        def rz = new RedisZSet()
        10.times {
            rz.add(it, String.valueOf(it))
        }
        cv.compressedData = rz.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = sGroup.execute('sort a limit 1 10')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 9

        when:
        reply = sGroup.execute('sort a limit 1 5 alpha')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 5

        when:
        // bug 86.9: numeric sort compares doubles, fractional members are sortable
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_LIST
        def rlFloat = new RedisList()
        rlFloat.addLast('1.5'.bytes)
        rlFloat.addLast('2'.bytes)
        rlFloat.addLast('0.5'.bytes)
        cv.compressedData = rlFloat.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = sGroup.execute('sort a')
        then:
        reply instanceof MultiBulkReply
        ((reply as MultiBulkReply).replies[0] as BulkReply).asString() == '0.5'
        ((reply as MultiBulkReply).replies[1] as BulkReply).asString() == '1.5'
        ((reply as MultiBulkReply).replies[2] as BulkReply).asString() == '2'

        when:
        // bug 86.10: extreme longs must not wrap the comparator sign
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_LIST
        def rlExtreme = new RedisList()
        rlExtreme.addLast('9223372036854775807'.bytes)
        rlExtreme.addLast('-1'.bytes)
        rlExtreme.addLast('0'.bytes)
        cv.compressedData = rlExtreme.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = sGroup.execute('sort a')
        then:
        reply instanceof MultiBulkReply
        ((reply as MultiBulkReply).replies[0] as BulkReply).asString() == '-1'
        ((reply as MultiBulkReply).replies[1] as BulkReply).asString() == '0'
        ((reply as MultiBulkReply).replies[2] as BulkReply).asString() == '9223372036854775807'

        when:
        // bug 86.8: a zset source is sorted by member value, not by score
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_ZSET
        def rzScoreNotMember = new RedisZSet()
        rzScoreNotMember.add(1, '9')
        rzScoreNotMember.add(2, '1')
        cv.compressedData = rzScoreNotMember.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = sGroup.execute('sort a')
        then:
        reply instanceof MultiBulkReply
        ((reply as MultiBulkReply).replies[0] as BulkReply).asString() == '1'
        ((reply as MultiBulkReply).replies[1] as BulkReply).asString() == '9'

        when:
        // a non-numeric member without ALPHA is an error, like redis
        def rzNonNumeric = new RedisZSet()
        rzNonNumeric.add(1, 'a')
        cv.compressedData = rzNonNumeric.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = sGroup.execute('sort a')
        then:
        // redis answers "One or more scores can't be converted into double"
        reply == ErrorReply.SORT_SCORE_NOT_DOUBLE

        when:
        // a non-numeric list member is an error too
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_LIST
        def rlNonNumeric = new RedisList()
        rlNonNumeric.addLast('x'.bytes)
        cv.compressedData = rlNonNumeric.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = sGroup.execute('sort a')
        then:
        // redis answers "One or more scores can't be converted into double"
        reply == ErrorReply.SORT_SCORE_NOT_DOUBLE

        when:
        // desc on a list sorts the doubles descending
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_LIST
        cv.compressedData = rlFloat.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = sGroup.execute('sort a desc')
        then:
        reply instanceof MultiBulkReply
        ((reply as MultiBulkReply).replies[0] as BulkReply).asString() == '2'
        ((reply as MultiBulkReply).replies[2] as BulkReply).asString() == '0.5'

        when:
        // a non-numeric set member is an error too
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_SET
        def rhkNonNumeric = new RedisHashKeys()
        rhkNonNumeric.add('x')
        cv.compressedData = rhkNonNumeric.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = sGroup.execute('sort a')
        then:
        // redis answers "One or more scores can't be converted into double"
        reply == ErrorReply.SORT_SCORE_NOT_DOUBLE

        when:
        // a numeric set with limit stops at count
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_SET
        cv.compressedData = rhk.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = sGroup.execute('sort a limit 0 2')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 2

        when:
        // bug 86.15: LIMIT offset 0 returns an empty array, not the whole collection
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_LIST
        cv.compressedData = rl.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = sGroup.execute('sort a limit 0 0')
        then:
        reply == MultiBulkReply.EMPTY

        when:
        // a negative offset clamps to 0 like redis
        reply = sGroup.execute('sort a limit -1 2')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 2
        ((reply as MultiBulkReply).replies[0] as BulkReply).asString() == '0'
        ((reply as MultiBulkReply).replies[1] as BulkReply).asString() == '1'

        when:
        // a negative count means no limit
        reply = sGroup.execute('sort a limit 0 -1')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 10

        when:
        // limit 0 with store answers 0
        def replyStoreLimit0 = sGroup.execute('sort a limit 0 0 store dst')
        then:
        replyStoreLimit0 == IntegerReply.REPLY_0

        when:
        // desc on a set sorts the members as doubles, descending
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_SET
        def rhkMixed = new RedisHashKeys()
        rhkMixed.add('1.5')
        rhkMixed.add('2')
        rhkMixed.add('0.5')
        cv.compressedData = rhkMixed.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = sGroup.execute('sort a desc')
        then:
        reply instanceof MultiBulkReply
        ((reply as MultiBulkReply).replies[0] as BulkReply).asString() == '2'
        ((reply as MultiBulkReply).replies[1] as BulkReply).asString() == '1.5'
        ((reply as MultiBulkReply).replies[2] as BulkReply).asString() == '0.5'

        when:
        // desc on a zset sorts the members, descending, scores ignored
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_ZSET
        def rzDesc = new RedisZSet()
        rzDesc.add(1, '9')
        rzDesc.add(2, '1')
        cv.compressedData = rzDesc.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = sGroup.execute('sort a desc')
        then:
        reply instanceof MultiBulkReply
        ((reply as MultiBulkReply).replies[0] as BulkReply).asString() == '9'
        ((reply as MultiBulkReply).replies[1] as BulkReply).asString() == '1'

        when:
        // test store
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        inMemoryGetSet.remove(slot, 'a')
        def reply2 = sGroup.execute('sort a store dst')
        then:
        reply2 == IntegerReply.REPLY_0

        when:
        reply2 = sGroup.execute('sort_ro a store dst')
        then:
        // sort_ro not support store
        reply2 instanceof ErrorReply

        when:
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_SET
        cv.compressedData = rhk.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply2 = sGroup.execute('sort a store dst')
        then:
        reply2 instanceof AsyncReply
        def sortSetResult = ((AsyncReply) reply2).future.get(5, TimeUnit.SECONDS)
        sortSetResult instanceof IntegerReply
        (sortSetResult as IntegerReply).integer == 10

        when:
        // bug 86.7: redis stores the sorted result as a list regardless of the source type
        def cvDstSortSet = inMemoryGetSet.getBuf(slot, 'dst', 0, 0).cv()
        then:
        cvDstSortSet.dictSeqOrSpType == CompressedValue.SP_TYPE_LIST
        RedisList.decode(cvDstSortSet.compressedData).getList().size() == 10

        when:
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_LIST
        cv.compressedData = rl.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply2 = sGroup.execute('sort a store dst')
        then:
        reply2 instanceof AsyncReply
        def sortListResult = ((AsyncReply) reply2).future.get(5, TimeUnit.SECONDS)
        sortListResult instanceof IntegerReply
        (sortListResult as IntegerReply).integer == 10

        when:
        def cvDstSortList = inMemoryGetSet.getBuf(slot, 'dst', 0, 0).cv()
        then:
        cvDstSortList.dictSeqOrSpType == CompressedValue.SP_TYPE_LIST

        when:
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_ZSET
        cv.compressedData = rz.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply2 = sGroup.execute('sort a store dst')
        then:
        reply2 instanceof AsyncReply
        def sortZsetResult = ((AsyncReply) reply2).future.get(5, TimeUnit.SECONDS)
        sortZsetResult instanceof IntegerReply
        (sortZsetResult as IntegerReply).integer == 10

        when:
        def cvDstSortZset = inMemoryGetSet.getBuf(slot, 'dst', 0, 0).cv()
        then:
        cvDstSortZset.dictSeqOrSpType == CompressedValue.SP_TYPE_LIST
        RedisList.decode(cvDstSortZset.compressedData).getList().size() == 10

        when:
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_SHORT_STRING
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply2 = sGroup.execute('sort a store dst')
        then:
        reply2 == ErrorReply.WRONG_TYPE

        when:
        reply = sGroup.execute('sort >key')
        then:
        reply == ErrorReply.KEY_TOO_LONG

        when:
        // bug 86.14: the STORE destination key length must be validated like every other
        // multi-key write path in this class
        reply = sGroup.execute('sort a store >key')
        then:
        reply == ErrorReply.KEY_TOO_LONG

        cleanup:
        RoleController.resetForTest()
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test smove'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def sGroup = new SGroup(null, null, null)
        sGroup.byPassGetSet = inMemoryGetSet
        sGroup.from(BaseCommand.mockAGroup())

        when:
        inMemoryGetSet.remove(slot, 'a')
        inMemoryGetSet.remove(slot, 'b')
        def reply = sGroup.execute('smove a b 1')
        then:
        reply == IntegerReply.REPLY_0

        when:
        def cvList = Mock.prepareCompressedValueList(2)
        def cvA = cvList[0]
        cvA.dictSeqOrSpType = CompressedValue.SP_TYPE_SET
        def rhkA = new RedisHashKeys()
        rhkA.add('11')
        cvA.compressedData = rhkA.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvA)
        reply = sGroup.execute('smove a b 1')
        then:
        reply == IntegerReply.REPLY_0

        when:
        rhkA.remove('11')
        rhkA.add('1')
        cvA.compressedData = rhkA.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvA)
        reply = sGroup.execute('smove a b 1')
        then:
        reply == IntegerReply.REPLY_1

        when:
        rhkA.add('2')
        cvA.compressedData = rhkA.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvA)
        reply = sGroup.execute('smove a b 1')
        then:
        reply == IntegerReply.REPLY_1

        when:
        // bug 86.2: dst holds a string-typed value, redis answers WRONGTYPE and the member must stay in src
        def rhkSrcOnly1 = new RedisHashKeys()
        rhkSrcOnly1.add('1')
        cvA.compressedData = rhkSrcOnly1.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvA)
        def cvString = cvList[1]
        cvString.compressedData = 'x'.bytes
        inMemoryGetSet.put(slot, 'b', 0, cvString)
        boolean wrongTypeThrown = false
        try {
            sGroup.execute('smove a b 1')
        } catch (TypeMismatchException e) {
            wrongTypeThrown = true
        }
        then:
        wrongTypeThrown

        when:
        // the failed move must not have persisted the source removal
        def replySmembers = sGroup.execute('smembers a')
        then:
        replySmembers instanceof MultiBulkReply
        (replySmembers as MultiBulkReply).replies.length == 1
        ((replySmembers as MultiBulkReply).replies[0] as BulkReply).asString() == '1'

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
        sGroup.crossRequestWorker = true
        rhkA.remove('2')
        rhkA.add('1')
        cvA.compressedData = rhkA.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvA)
        inMemoryGetSet.remove(slot, 'b')
        reply = sGroup.execute('smove a b 1')
        eventloopCurrent.run()
        then:
        reply instanceof AsyncReply
        (reply as AsyncReply).future.get(5, TimeUnit.SECONDS) == IntegerReply.REPLY_1

        when:
        rhkA.add('1')
        cvA.compressedData = rhkA.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvA)
        reply = sGroup.execute('smove a b 1')
        eventloopCurrent.run()
        then:
        reply instanceof AsyncReply
        (reply as AsyncReply).future.get(5, TimeUnit.SECONDS) == IntegerReply.REPLY_1

        when:
        // bug 86.3: cross worker dst holds a wrong-type value, the async reply must settle
        // with an error instead of hanging and the member must stay in src
        def rhkSrcOnly1Again = new RedisHashKeys()
        rhkSrcOnly1Again.add('1')
        cvA.compressedData = rhkSrcOnly1Again.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvA)
        inMemoryGetSet.put(slot, 'b', 0, cvString)
        reply = sGroup.execute('smove a b 1')
        eventloopCurrent.run()
        then:
        reply instanceof AsyncReply
        (reply as AsyncReply).isDone()
        (reply as AsyncReply).future.isCompletedExceptionally()

        when:
        def replySmembers2 = sGroup.execute('smembers a')
        then:
        replySmembers2 instanceof MultiBulkReply
        (replySmembers2 as MultiBulkReply).replies.length == 1
        ((replySmembers2 as MultiBulkReply).replies[0] as BulkReply).asString() == '1'

        when:
        reply = sGroup.execute('smove a b >key')
        then:
        reply == ErrorReply.SET_MEMBER_LENGTH_TO_LONG

        when:
        reply = sGroup.execute('smove >key b 1')
        then:
        reply == ErrorReply.KEY_TOO_LONG

        when:
        reply = sGroup.execute('smove a >key 1')
        then:
        reply == ErrorReply.KEY_TOO_LONG

        cleanup:
        eventloop.breakEventloop()
    }

    def 'test srandmember'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def sGroup = new SGroup(null, null, null)
        sGroup.byPassGetSet = inMemoryGetSet
        sGroup.from(BaseCommand.mockAGroup())

        when:
        inMemoryGetSet.remove(slot, 'a')
        def reply = sGroup.execute('srandmember a 1')
        then:
        reply == MultiBulkReply.EMPTY

        when:
        reply = sGroup.execute('srandmember a')
        then:
        reply == NilReply.INSTANCE

        when:
        def cvList = Mock.prepareCompressedValueList(1)
        def cvA = cvList[0]
        cvA.dictSeqOrSpType = CompressedValue.SP_TYPE_SET
        def rhkA = new RedisHashKeys()
        cvA.compressedData = rhkA.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvA)
        reply = sGroup.execute('srandmember a 1')
        then:
        reply == MultiBulkReply.EMPTY

        when:
        reply = sGroup.execute('srandmember a')
        then:
        reply == NilReply.INSTANCE

        when:
        10.times {
            rhkA.add(it.toString())
        }
        cvA.compressedData = rhkA.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvA)
        reply = sGroup.execute('srandmember a 1')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 1

        when:
        reply = sGroup.execute('srandmember a')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString() as int < 10

        when:
        reply = sGroup.execute('srandmember a 11')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 10

        when:
        reply = sGroup.execute('spop a -1')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        reply = sGroup.execute('srandmember a -5')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 5

        when:
        reply = sGroup.execute('spop a 5')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 5

        when:
        // pop all
        reply = sGroup.execute('spop a 5')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 5

        when:
        reply = sGroup.execute('srandmember a a')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        reply = sGroup.execute('srandmember >key 1')
        then:
        reply == ErrorReply.KEY_TOO_LONG
    }

    def 'test sscan'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def sGroup = new SGroup(null, null, null)
        sGroup.byPassGetSet = inMemoryGetSet
        sGroup.from(BaseCommand.mockAGroup())

        when:
        inMemoryGetSet.remove(slot, 'a')
        def reply = sGroup.execute('sscan a 0')
        then:
        reply == MultiBulkReply.SCAN_EMPTY

        when:
        def cvList = Mock.prepareCompressedValueList(1)
        def cvA = cvList[0]
        cvA.dictSeqOrSpType = CompressedValue.SP_TYPE_SET
        def rhkA = new RedisHashKeys()
        cvA.compressedData = rhkA.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvA)
        reply = sGroup.execute('sscan a 0')
        then:
        reply == MultiBulkReply.SCAN_EMPTY

        when:
        rhkA.add('x')
        rhkA.add('y')
        rhkA.add('z')
        cvA.compressedData = rhkA.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvA)
        reply = sGroup.execute('sscan a 0')
        then:
        reply instanceof MultiBulkReply
        def scanReply = reply as MultiBulkReply
        scanReply.replies.length == 2
        scanReply.replies[0] == BulkReply.ZERO
        (scanReply.replies[1] as MultiBulkReply).replies.length == 3

        when:
        reply = sGroup.execute('sscan a 0 count 2')
        then:
        reply instanceof MultiBulkReply
        def scanReply2 = reply as MultiBulkReply
        scanReply2.replies.length == 2

        when:
        rhkA.add('m')
        rhkA.add('n')
        cvA.compressedData = rhkA.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvA)
        def allMembers = [] as Set
        def nextCursor = '0'
        int pageCount = 0
        while (true) {
            reply = sGroup.execute("sscan a $nextCursor count 2")
            assert reply instanceof MultiBulkReply
            def page = reply as MultiBulkReply
            nextCursor = (page.replies[0] as BulkReply).asString()
            def members = (page.replies[1] as MultiBulkReply).replies.collect { (it as BulkReply).asString() }
            allMembers.addAll(members)
            pageCount++
            if (nextCursor == '0') break
            if (pageCount > 20) assert false: 'infinite loop in sscan pagination'
        }
        then:
        allMembers.size() == rhkA.size()
        allMembers.toSet().size() == allMembers.size()
        pageCount >= 3

        when:
        rhkA.remove('m')
        rhkA.remove('n')
        cvA.compressedData = rhkA.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvA)
        reply = sGroup.execute('sscan a 0 match x*')
        then:
        reply instanceof MultiBulkReply
        def scanReply3 = reply as MultiBulkReply
        scanReply3.replies.length == 2
        (scanReply3.replies[1] as MultiBulkReply).replies.length == 1
        ((scanReply3.replies[1] as MultiBulkReply).replies[0] as BulkReply).asString() == 'x'

        when:
        reply = sGroup.execute('sscan a 0 match nomatch*')
        then:
        reply == MultiBulkReply.SCAN_EMPTY

        when:
        reply = sGroup.execute('sscan a notanumber')
        then:
        reply == new ErrorReply('invalid cursor')

        when:
        reply = sGroup.execute('sscan >key 0')
        then:
        reply == ErrorReply.KEY_TOO_LONG

        when:
        reply = sGroup.execute('sscan a')
        then:
        reply == ErrorReply.FORMAT

        when:
        reply = sGroup.execute('sscan a 0 match')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = sGroup.execute('sscan a 0 count')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = sGroup.execute('sscan a 0 count notanumber')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        reply = sGroup.execute('sscan a 0 count -1')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = sGroup.execute('sscan a 0 unknownoption')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = sGroup.execute('sscan a 0 count 0')
        then:
        reply == ErrorReply.SYNTAX

        when:
        // A key holding another type must answer WRONGTYPE, not an empty scan
        def cvHash = Mock.prepareCompressedValueList(1)[0]
        def rhhA = new RedisHH()
        rhhA.put('f1', 'v1'.bytes)
        cvHash.dictSeqOrSpType = CompressedValue.SP_TYPE_HH
        cvHash.compressedData = rhhA.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvHash)
        reply = sGroup.execute('sscan a 0 count 10')
        then:
        reply == ErrorReply.WRONG_TYPE

        when:
        def cvString = Mock.prepareCompressedValueList(1)[0]
        cvString.dictSeqOrSpType = CompressedValue.SP_TYPE_SHORT_STRING
        cvString.compressedData = 'v'.bytes
        inMemoryGetSet.put(slot, 'a', 0, cvString)
        reply = sGroup.execute('sscan a 0 count 10')
        then:
        reply == ErrorReply.WRONG_TYPE

        when:
        // A split stored hash has no main key value, only the h_k_ index, which is still a hash
        inMemoryGetSet.remove(slot, 'a')
        def cvKeys = Mock.prepareCompressedValueList(1)[0]
        def rhkHash = new RedisHashKeys()
        rhkHash.add('f1')
        cvKeys.dictSeqOrSpType = CompressedValue.SP_TYPE_HASH
        cvKeys.compressedData = rhkHash.encode()
        inMemoryGetSet.put(slot, RedisHashKeys.keysKey('a'), 0, cvKeys)
        reply = sGroup.execute('sscan a 0 count 10')
        then:
        reply == ErrorReply.WRONG_TYPE

        when:
        // A missing key still answers an empty scan, like Redis
        inMemoryGetSet.remove(slot, RedisHashKeys.keysKey('a'))
        reply = sGroup.execute('sscan a 0 count 10')
        then:
        reply == MultiBulkReply.SCAN_EMPTY

        when: 'sscan reads the main key only once for existing, missing, and wrong-type keys'
        def sscanReads = new AtomicInteger()
        def countingStore = new InMemoryGetSet() {
            @Override
            OneSlot.BufOrCompressedValue getBuf(short s, String key, int bucketIndex, long keyHash) {
                if (key == 'single-sscan' || key == 'missing-sscan' || key == 'wrong-sscan') {
                    sscanReads.incrementAndGet()
                }
                return super.getBuf(s, key, bucketIndex, keyHash)
            }
        }
        def countingGroup = new SGroup(null, null, null)
        countingGroup.byPassGetSet = countingStore
        countingGroup.from(BaseCommand.mockAGroup())
        def singleSetCv = Mock.prepareCompressedValueList(1)[0]
        singleSetCv.dictSeqOrSpType = CompressedValue.SP_TYPE_SET
        def singleSetRhk = new RedisHashKeys()
        singleSetRhk.add('m1')
        singleSetCv.compressedData = singleSetRhk.encode()
        countingStore.put(slot, 'single-sscan', 0, singleSetCv)
        def existingReply = countingGroup.execute('sscan single-sscan 0 count 10')
        int existingReads = sscanReads.get()
        sscanReads.set(0)
        def missingReply = countingGroup.execute('sscan missing-sscan 0')
        int missingReads = sscanReads.get()
        sscanReads.set(0)
        countingStore.put(slot, 'wrong-sscan', 0, cvString)
        def wrongTypeReply = countingGroup.execute('sscan wrong-sscan 0 badopt')
        int wrongTypeReads = sscanReads.get()
        then:
        existingReply instanceof MultiBulkReply
        (((existingReply as MultiBulkReply).replies[1] as MultiBulkReply).replies[0] as BulkReply).asString() == 'm1'
        existingReads == 1
        missingReply == MultiBulkReply.SCAN_EMPTY
        missingReads == 1
        wrongTypeReply == ErrorReply.WRONG_TYPE
        wrongTypeReads == 1

        when: 'sscan rejects a 1 MiB big string or invalid options on a big-string set without loading big-string body bytes'
        def localPersist = LocalPersist.instance
        LocalPersistTest.prepareLocalPersist()
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)
        def realGroup = new SGroup(null, null, null)
        realGroup.from(BaseCommand.mockAGroup())

        def bigStrKey = 'kerry-test-big-string-sscan-str'
        def sBigStr = BaseCommand.slot(bigStrKey, 1)
        def oneMib = new byte[1024 * 1024]
        oneSlot.bigStringFiles.writeBigStringBytes(9001L, sBigStr.bucketIndex(), sBigStr.keyHash(), oneMib)
        def cvBigStr = Mock.prepareCompressedValueList(1)[0]
        cvBigStr.keyHash = sBigStr.keyHash()
        cvBigStr.dictSeqOrSpType = CompressedValue.SP_TYPE_BIG_STRING
        cvBigStr.setCompressedDataAsBigString(9001L, CompressedValue.NULL_DICT_SEQ)
        oneSlot.put(bigStrKey, sBigStr.bucketIndex(), cvBigStr)

        def bigSetKey = 'kerry-test-big-string-sscan-set'
        def sBigSet = BaseCommand.slot(bigSetKey, 1)
        def bigSetRhk = new RedisHashKeys()
        bigSetRhk.add('big-member')
        def bigSetBytes = bigSetRhk.encode()
        oneSlot.bigStringFiles.writeBigStringBytes(9002L, sBigSet.bucketIndex(), sBigSet.keyHash(), bigSetBytes)
        def cvBigSet = Mock.prepareCompressedValueList(1)[0]
        cvBigSet.keyHash = sBigSet.keyHash()
        cvBigSet.dictSeqOrSpType = CompressedValue.SP_TYPE_BIG_STRING
        cvBigSet.setCompressedDataAsBigString(9002L, CompressedValue.SP_TYPE_SET)
        oneSlot.put(bigSetKey, sBigSet.bucketIndex(), cvBigSet)
        oneSlot.bigStringFiles.clearLRUCache()

        def bigStrWrongReply = realGroup.execute("sscan ${bigStrKey} 0")
        long readsAfterWrong = oneSlot.bigStringFiles.readFileCountTotal
        long bytesAfterWrong = oneSlot.bigStringFiles.readByteLengthTotal

        def bigSetBadOptReply = realGroup.execute("sscan ${bigSetKey} 0 badopt")
        long readsAfterBadOpt = oneSlot.bigStringFiles.readFileCountTotal
        long bytesAfterBadOpt = oneSlot.bigStringFiles.readByteLengthTotal

        def bigSetValidReply = realGroup.execute("sscan ${bigSetKey} 0 count 10")
        long readsAfterValid = oneSlot.bigStringFiles.readFileCountTotal
        then:
        bigStrWrongReply == ErrorReply.WRONG_TYPE
        readsAfterWrong == 0
        bytesAfterWrong == 0
        bigSetBadOptReply == ErrorReply.SYNTAX
        readsAfterBadOpt == 0
        bytesAfterBadOpt == 0
        bigSetValidReply instanceof MultiBulkReply
        (((bigSetValidReply as MultiBulkReply).replies[1] as MultiBulkReply).replies[0] as BulkReply).asString() == 'big-member'
        readsAfterValid == 1

        cleanup:
        localPersist?.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test srem'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def sGroup = new SGroup(null, null, null)
        sGroup.byPassGetSet = inMemoryGetSet
        sGroup.from(BaseCommand.mockAGroup())

        when:
        inMemoryGetSet.remove(slot, 'a')
        def reply = sGroup.execute('srem a 1 2')
        then:
        reply == IntegerReply.REPLY_0

        when:
        def cvList = Mock.prepareCompressedValueList(1)
        def cvA = cvList[0]
        cvA.dictSeqOrSpType = CompressedValue.SP_TYPE_SET
        def rhkA = new RedisHashKeys()
        cvA.compressedData = rhkA.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvA)
        reply = sGroup.execute('srem a 1 2')
        then:
        reply == IntegerReply.REPLY_0

        when:
        rhkA.add('1')
        cvA.compressedData = rhkA.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvA)
        reply = sGroup.execute('srem a 1 2')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1

        when:
        rhkA.add('1')
        rhkA.add('2')
        rhkA.add('3')
        cvA.compressedData = rhkA.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvA)
        reply = sGroup.execute('srem a 1 2')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 2

        when:
        reply = sGroup.execute('srem a 1 >key')
        then:
        reply == ErrorReply.SET_MEMBER_LENGTH_TO_LONG

        when:
        reply = sGroup.execute('srem >key 1 2')
        then:
        reply == ErrorReply.KEY_TOO_LONG
    }

    def 'test subscribe'() {
        given:
        def inspector = new SocketInspector()
        LocalPersist.instance.socketInspector = inspector
        def netWorkerEventloop = Eventloop.builder()
                .withThreadName('sGroupTest-net-worker')
                .withIdleInterval(Duration.ofMillis(50))
                .build()
        netWorkerEventloop.keepAlive(true)
        Thread.start { netWorkerEventloop.run() }
        Thread.sleep(200)
        inspector.initByNetWorkerEventloopArray([netWorkerEventloop] as Eventloop[], [netWorkerEventloop] as Eventloop[])

        and:
        def socket = SocketInspectorTest.mockTcpSocket()
        def otherSocket = SocketInspectorTest.mockTcpSocket()

        def sGroup = new SGroup('subscribe', null, socket)
        sGroup.from(BaseCommand.mockAGroup())

        and:
        def aclUsers = AclUsers.instance
        aclUsers.initForTest()

        when:
        def data2 = new byte[3][]
        data2[1] = 'a'.bytes
        data2[2] = 'b'.bytes
        sGroup.data = data2
        def reply = sGroup.subscribe(false)
        then:
        // redis sends one 3-element frame per channel, not one flattened 3n-element array
        reply instanceof MultiFrameReply
        (reply as MultiFrameReply).frames.length == 2
        // the count is this client's own subscription count after each subscribe
        new String((reply as MultiFrameReply).buffer().asArray()) == '*3\r\n$9\r\nsubscribe\r\n$1\r\na\r\n:1\r\n*3\r\n$9\r\nsubscribe\r\n$1\r\nb\r\n:2\r\n'

        when:
        // another client subscribing a channel this client already holds still gets its own count
        def data2o = new byte[2][]
        data2o[1] = 'a'.bytes
        def sGroupOther = new SGroup('subscribe', data2o, otherSocket)
        sGroupOther.from(BaseCommand.mockAGroup())
        def replyOther = sGroupOther.subscribe(false)
        then:
        // a single confirmation is one frame
        replyOther instanceof MultiBulkReply
        (replyOther as MultiBulkReply).replies.length == 3
        ((replyOther as MultiBulkReply).replies[2] as IntegerReply).getInteger() == 1L

        when:
        aclUsers.upInsert('default') { u ->
            u.addRPubSub(true, RPubSub.fromLiteral('&special_channel'))
        }
        reply = sGroup.subscribe(false)
        then:
        reply == ErrorReply.ACL_PERMIT_LIMIT

        when:
        aclUsers.upInsert('default') { u ->
            u.on = false
        }
        reply = sGroup.subscribe(false)
        then:
        reply == ErrorReply.ACL_PERMIT_LIMIT

        when:
        def data1 = new byte[1][]
        sGroup.data = data1
        reply = sGroup.subscribe(false)
        then:
        reply == ErrorReply.FORMAT

        cleanup:
        netWorkerEventloop.breakEventloop()
    }

    def 'test slaveof'() {
        given:
        ConfForGlobal.netListenAddress = 'localhost:7380'
        LocalPersist.instance.socketInspector = new SocketInspector()

        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        and:
        oneSlot.setUpstreamTransportFactoryForTest { s, id -> Stub(UpstreamTransport) }
        RoleController.resetForTest()
        RoleController.instance.configure(new LocalPersistSlotRoleOperations(localPersist))

        and:
        def data3 = new byte[3][]
        def sGroup = new SGroup('slaveof', data3, null)
        sGroup.from(BaseCommand.mockAGroup())

        def reply

        // ----- format / parse errors -----

        when: 'wrong arity'
        def data2 = new byte[2][]
        def sGroupArity = new SGroup('slaveof', data2, null)
        sGroupArity.from(BaseCommand.mockAGroup())
        reply = sGroupArity.slaveof()
        then:
        reply == ErrorReply.FORMAT

        when: 'invalid host (contains spaces)'
        data3[1] = 'bad host name'.bytes
        data3[2] = '7379'.bytes
        reply = sGroup.slaveof()
        then:
        reply == ErrorReply.SYNTAX

        when: 'port out of range'
        data3[1] = '127.0.0.1'.bytes
        data3[2] = '-1'.bytes
        reply = sGroup.slaveof()
        then:
        reply == ErrorReply.INVALID_INTEGER

        when: 'port not a number'
        data3[1] = '127.0.0.1'.bytes
        data3[2] = 'a'.bytes
        reply = sGroup.slaveof()
        then:
        reply == ErrorReply.INVALID_INTEGER

        when: 'port above 65535'
        data3[1] = 'redis-master.local'.bytes
        data3[2] = '70000'.bytes
        reply = sGroup.slaveof()
        then:
        reply == ErrorReply.INVALID_INTEGER

        when: 'port is non-numeric with hostname'
        data3[1] = 'redis-master.local'.bytes
        data3[2] = 'abc'.bytes
        reply = sGroup.slaveof()
        then:
        reply == ErrorReply.INVALID_INTEGER

        // ----- NO ONE semantics (Redis Sentinel) -----

        when: 'redis sentinel calls SLAVEOF NO ONE — both args must be NO / ONE'
        data3[1] = 'NO'.bytes
        data3[2] = 'ONE'.bytes
        reply = sGroup.slaveof()
        then:
        reply instanceof AsyncReply
        (reply as AsyncReply).future.get(5, TimeUnit.SECONDS) == OKReply.INSTANCE

        when: 'mixed-case NO ONE'
        data3[1] = 'No'.bytes
        data3[2] = 'One'.bytes
        reply = sGroup.slaveof()
        then:
        reply instanceof AsyncReply
        (reply as AsyncReply).future.get(5, TimeUnit.SECONDS) == OKReply.INSTANCE

        when: 'NO with wrong second arg must NOT trigger no-one promotion; falls through to host parsing'
        data3[1] = 'NO'.bytes
        data3[2] = 'TWO'.bytes
        reply = sGroup.slaveof()
        then: 'NO alone parses as a valid hostname, then port parse fails on TWO'
        reply == ErrorReply.INVALID_INTEGER

        // ----- happy path: hostname / IPv4 slaveof -----

        when: 'fully qualified hostname as master host'
        data3[1] = 'redis-master.local'.bytes
        data3[2] = '6379'.bytes
        reply = sGroup.slaveof()
        then:
        reply instanceof AsyncReply
        (reply as AsyncReply).future.get(5, TimeUnit.SECONDS) == OKReply.INSTANCE

        when: 'short hostname'
        data3[1] = 'my-replica-host'.bytes
        data3[2] = '6380'.bytes
        reply = sGroup.slaveof()
        then:
        reply instanceof AsyncReply
        (reply as AsyncReply).future.get(5, TimeUnit.SECONDS) == OKReply.INSTANCE

        when: 'IPv4 literal still works'
        data3[1] = '127.0.0.1'.bytes
        data3[2] = '6381'.bytes
        reply = sGroup.slaveof()
        then:
        reply instanceof AsyncReply
        (reply as AsyncReply).future.get(5, TimeUnit.SECONDS) == OKReply.INSTANCE

        when: 'slaveof demote and promote complete on a foreign slot worker thread with a bound socket reactor'
        def netLoop = Eventloop.builder().withIdleInterval(Duration.ofMillis(20)).build()
        netLoop.keepAlive(true)
        def netLoopStarted = new CountDownLatch(1)
        Thread.start {
            netLoopStarted.countDown()
            netLoop.run()
        }
        assert netLoopStarted.await(5, TimeUnit.SECONDS)
        def slotLoop = Eventloop.builder().withIdleInterval(Duration.ofMillis(20)).build()
        slotLoop.keepAlive(true)
        def slotLoopStarted = new CountDownLatch(1)
        Thread.start {
            slotLoopStarted.countDown()
            slotLoop.run()
        }
        assert slotLoopStarted.await(5, TimeUnit.SECONDS)
        // Wait until eventloop threads are registered
        def initLatch = new CountDownLatch(2)
        netLoop.execute { initLatch.countDown() }
        slotLoop.execute { initLatch.countDown() }
        assert initLatch.await(5, TimeUnit.SECONDS)

        oneSlot.slotWorkerEventloop = slotLoop
        localPersist.fixSlotThreadId(slot, slotLoop.eventloopThread.threadId())
        def clientSocket = SocketInspectorTest.mockTcpSocket(netLoop)

        def sGroupNet = new SGroup('slaveof', data3, clientSocket)
        sGroupNet.from(BaseCommand.mockAGroup())

        def demoteThreadId = new AtomicReference<Long>()
        def demoteReplyRef = new AtomicReference<Reply>()
        def demoteLatch = new CountDownLatch(1)
        netLoop.execute {
            data3[1] = '127.0.0.1'.bytes
            data3[2] = '6382'.bytes
            def asyncReply = sGroupNet.slaveof() as AsyncReply
            asyncReply.toPromiseOnCurrentReactor().whenResult { Reply r ->
                demoteThreadId.set(Thread.currentThread().threadId())
                demoteReplyRef.set(r)
                demoteLatch.countDown()
            }
        }
        assert demoteLatch.await(5, TimeUnit.SECONDS)

        def promoteThreadId = new AtomicReference<Long>()
        def promoteReplyRef = new AtomicReference<Reply>()
        def promoteLatch = new CountDownLatch(1)
        netLoop.execute {
            data3[1] = 'NO'.bytes
            data3[2] = 'ONE'.bytes
            def asyncReply = sGroupNet.slaveof() as AsyncReply
            asyncReply.toPromiseOnCurrentReactor().whenResult { Reply r ->
                promoteThreadId.set(Thread.currentThread().threadId())
                promoteReplyRef.set(r)
                promoteLatch.countDown()
            }
        }
        assert promoteLatch.await(5, TimeUnit.SECONDS)

        then: 'AsyncReply is marshalled back onto the client socket reactor thread'
        demoteReplyRef.get() == OKReply.INSTANCE
        demoteThreadId.get() == netLoop.eventloopThread.threadId()
        promoteReplyRef.get() == OKReply.INSTANCE
        promoteThreadId.get() == netLoop.eventloopThread.threadId()

        when: 'slaveof error paths (unconfigured RoleController) also complete async reply via socket reactor'
        RoleController.resetForTest()
        def promoteErrReplyRef = new AtomicReference<Reply>()
        def promoteErrLatch = new CountDownLatch(1)
        def demoteErrReplyRef = new AtomicReference<Reply>()
        def demoteErrLatch = new CountDownLatch(1)
        netLoop.execute {
            data3[1] = 'NO'.bytes
            data3[2] = 'ONE'.bytes
            (sGroupNet.slaveof() as AsyncReply).toPromiseOnCurrentReactor().whenResult { Reply r ->
                promoteErrReplyRef.set(r)
                promoteErrLatch.countDown()
            }
            data3[1] = '127.0.0.1'.bytes
            data3[2] = '6382'.bytes
            (sGroupNet.slaveof() as AsyncReply).toPromiseOnCurrentReactor().whenResult { Reply r ->
                demoteErrReplyRef.set(r)
                demoteErrLatch.countDown()
            }
        }
        assert promoteErrLatch.await(5, TimeUnit.SECONDS)
        assert demoteErrLatch.await(5, TimeUnit.SECONDS)

        then:
        promoteErrReplyRef.get() instanceof ErrorReply
        demoteErrReplyRef.get() instanceof ErrorReply

        when: 'slaveof falls back to exception simple class name when RoleController fails with null message'
        def nullMsgOps = Stub(RoleController.SlotRoleOperations) {
            persistDir() >> Consts.persistDir
            initializedSlots() >> ([] as short[])
        }
        def nullMsgController = new RoleController(nullMsgOps) {
            @Override
            void promoteToMaster(boolean force, Consumer<Exception> cb) {
                cb.accept(new IllegalStateException())
            }

            @Override
            void demoteToSlave(String host, int port, Consumer<Exception> cb) {
                cb.accept(new IllegalStateException())
            }
        }
        RoleController.setInstanceForTest(nullMsgController)
        data3[1] = 'NO'.bytes
        data3[2] = 'ONE'.bytes
        def promoteNullMsgReply = (sGroup.slaveof() as AsyncReply).future.get(5, TimeUnit.SECONDS)
        data3[1] = '127.0.0.1'.bytes
        data3[2] = '6382'.bytes
        def demoteNullMsgReply = (sGroup.slaveof() as AsyncReply).future.get(5, TimeUnit.SECONDS)
        then:
        promoteNullMsgReply instanceof ErrorReply
        (promoteNullMsgReply as ErrorReply).message == 'IllegalStateException'
        demoteNullMsgReply instanceof ErrorReply
        (demoteNullMsgReply as ErrorReply).message == 'IllegalStateException'

        cleanup:
        if (oneSlot != null) {
            oneSlot.slotWorkerEventloop = null
        }
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        slotLoop?.breakEventloop()
        netLoop?.breakEventloop()
        RoleController.resetForTest()
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test s group runs on two bound workers'() {
        given: 'a fresh 2-worker harness'
        def harness = new MultiWorkerTestHarness(2, (short) 4)
        def localPersist = LocalPersist.instance
        harness.assertEverySlotBound()
        def sGroup = new SGroup(null, null, null)
        sGroup.from(BaseCommand.mockAGroup((byte) 0, (byte) 2, (short) 4))

        when: 'sdiff reads the worker-1 set on its owner'
        def k0 = harness.keyForWorker(0, 'sdiff')
        def k1 = harness.keyForWorker(1, 'sdiff')
        harness.runOnKeyOwner(k0) { sGroup.execute("sadd ${k0} a b") }
        harness.runOnKeyOwner(k1) { sGroup.execute("sadd ${k1} b") }
        sGroup.crossRequestWorker = true
        def before = MultiWorkerTestHarness.handoffCount()
        def reply = MultiWorkerTestHarness.awaitReply(
                harness.runOnWorker(0) { sGroup.execute("sdiff ${k0} ${k1}") })

        then: 'the reply type and value are exact'
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.collect { (it as BulkReply).asString() } == ['a']

        and: 'a cross-slot SlotHub hand-off really was dispatched'
        MultiWorkerTestHarness.handoffCount() > before

        and: 'a reply comes back'
        reply != null

        and: 'the two slot owners are on pairwise distinct threads'
        harness.owners.collect { it.ownerThreadId() }.toSet().size() == 2

        cleanup:
        harness.stop()
    }
}
