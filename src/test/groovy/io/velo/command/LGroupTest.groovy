package io.velo.command

import java.nio.file.Files
import java.time.Duration
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

import com.moilioncircle.redis.replicator.rdb.datatype.ExpiredType
import com.moilioncircle.redis.replicator.rdb.datatype.TTLValue
import com.moilioncircle.redis.replicator.rdb.datatype.ZSetEntry
import com.moilioncircle.redis.replicator.rdb.iterable.datatype.BatchedKeyStringValueHash
import com.moilioncircle.redis.replicator.rdb.iterable.datatype.BatchedKeyStringValueSet
import com.moilioncircle.redis.replicator.rdb.iterable.datatype.BatchedKeyStringValueTTLHash
import com.moilioncircle.redis.replicator.rdb.iterable.datatype.BatchedKeyStringValueZSet
import com.moilioncircle.redis.replicator.util.TTLByteArrayMap
import io.activej.eventloop.Eventloop
import io.activej.reactor.Reactor
import redis.clients.jedis.Jedis
import spock.lang.Specification

import io.velo.BaseCommand
import io.velo.CompressedValue
import io.velo.ConfForGlobal
import io.velo.MultiWorkerTestHarness
import io.velo.ShardOwner
import io.velo.SlotHub
import io.velo.SocketInspector
import io.velo.SocketInspectorTest
import io.velo.decode.Request
import io.velo.mock.InMemoryGetSet
import io.velo.persist.Consts
import io.velo.persist.LocalPersist
import io.velo.persist.LocalPersistTest
import io.velo.persist.Mock
import io.velo.persist.OneSlot
import io.velo.persist.ReadonlyException
import io.velo.rdb.RDBParser
import io.velo.reply.AsyncReply
import io.velo.reply.BulkReply
import io.velo.reply.CommandResult
import io.velo.reply.ErrorReply
import io.velo.reply.IntegerReply
import io.velo.reply.MultiBulkReply
import io.velo.reply.NilReply
import io.velo.reply.NullArrayReply
import io.velo.reply.OKReply
import io.velo.reply.Reply
import io.velo.type.RedisHH
import io.velo.type.RedisHashKeys
import io.velo.type.RedisList

class LGroupTest extends Specification {
    final short slot = 0
    def _LGroup = new LGroup(null, null, null)

    def 'test parse slot - single key'() {
        given:
        def data2 = new byte[2][]
        data2[1] = 'a'.bytes
        int slotNumber = 128

        expect:
        _LGroup.parseSlots(cmd, data2, slotNumber).size() == expectedSize

        where:
        cmd       | expectedSize
        'lindex'  | 1
        'linsert' | 1
        'llen'    | 1
        'lpop'    | 1
        'lpos'    | 1
        'lpush'   | 1
        'lpushx'  | 1
        'lrange'  | 1
        'lrem'    | 1
        'lset'    | 1
        'ltrim'   | 1
        'lxxx'    | 0
    }

    def 'test parse slot - multi key and edge cases'() {
        given:
        int slotNumber = 128
        def data1 = new byte[1][]
        def data5 = new byte[5][]
        data5[1] = 'a'.bytes
        data5[2] = 'a'.bytes
        def data6 = new byte[6][]
        data6[1] = 'a'.bytes
        data6[2] = 'b'.bytes
        def data7 = new byte[7][]
        data7[1] = 'a'.bytes
        data7[2] = 'b'.bytes

        expect:
        _LGroup.parseSlots('linsert', data1, slotNumber).size() == 0
        _LGroup.parseSlots('lmove', data5, slotNumber).size() == 2
        _LGroup.parseSlots('lmove', data6, slotNumber).size() == 2
        _LGroup.parseSlots('lmove', data7, slotNumber).size() == 0
    }

    def 'test handle - format errors'() {
        given:
        def lGroup = new LGroup(null, null, null)
        lGroup.from(BaseCommand.mockAGroup())

        expect:
        lGroup.execute(input) == expected

        where:
        input      | expected
        'lindex'   | ErrorReply.FORMAT
        'linsert'  | ErrorReply.FORMAT
        'llen'     | ErrorReply.FORMAT
        'lmove'    | ErrorReply.FORMAT
        'lpop'     | ErrorReply.FORMAT
        'lpos'     | ErrorReply.FORMAT
        'lpush'    | ErrorReply.FORMAT
        'lpushx'   | ErrorReply.FORMAT
        'lrange'   | ErrorReply.FORMAT
        'lrem'     | ErrorReply.FORMAT
        'lset'     | ErrorReply.FORMAT
        'ltrim'    | ErrorReply.FORMAT
        'load-rdb' | ErrorReply.FORMAT
        'zzz'      | ErrorReply.UNKNOWN_COMMAND('zzz')
    }

    def 'test handle - lastsave'() {
        given:
        def lGroup = new LGroup(null, null, null)
        lGroup.from(BaseCommand.mockAGroup())

        expect:
        lGroup.execute('lastsave') instanceof IntegerReply

        when:
        // bug 82.3: redis replies a unix timestamp in seconds, not in milliseconds
        BGroup.lastBgSaveMillis.set(1_700_000_000_123L)
        def replyWithSave = lGroup.execute('lastsave')
        then:
        replyWithSave instanceof IntegerReply
        ((IntegerReply) replyWithSave).getInteger() == 1_700_000_000

        cleanup:
        BGroup.lastBgSaveMillis.set(0)
    }

    def 'test lindex'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def lGroup = new LGroup(null, null, null)
        lGroup.byPassGetSet = inMemoryGetSet
        lGroup.from(BaseCommand.mockAGroup())

        when:
        inMemoryGetSet.remove(slot, 'a')
        def reply = lGroup.execute('lindex a 0')
        then:
        reply == NilReply.INSTANCE

        when:
        def cv = Mock.prepareCompressedValueList(1)[0]
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_LIST
        def rl = new RedisList()
        rl.addFirst('a'.bytes)
        cv.compressedData = rl.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = lGroup.execute('lindex a 0')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString() == 'a'

        when:
        reply = lGroup.execute('lindex a 1')
        then:
        reply == NilReply.INSTANCE

        when:
        reply = lGroup.execute('lindex a -1')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString() == 'a'

        when:
        reply = lGroup.execute('lindex a -2')
        then:
        reply == NilReply.INSTANCE

        when:
        // the list size limit stays a protocol error, 32767 is the boundary
        reply = lGroup.execute('lindex a 65536')
        then:
        reply == ErrorReply.LIST_SIZE_TO_LONG

        when:
        reply = lGroup.execute('lindex a 32767')
        then:
        reply == ErrorReply.LIST_SIZE_TO_LONG

        when:
        reply = lGroup.execute('lindex a 32766')
        then:
        reply == NilReply.INSTANCE

        when:
        reply = lGroup.execute('lindex a a')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        reply = lGroup.execute('lindex >key 1')
        then:
        reply == ErrorReply.KEY_TOO_LONG

        when: 'lindex reads the key only once for both existing and missing keys'
        def lindexReads = new AtomicInteger()
        def countingStore = new InMemoryGetSet() {
            @Override
            OneSlot.BufOrCompressedValue getBuf(short s, String key, int bucketIndex, long keyHash) {
                if (key == 'single-lindex' || key == 'missing-lindex') {
                    lindexReads.incrementAndGet()
                }
                return super.getBuf(s, key, bucketIndex, keyHash)
            }
        }
        def countingGroup = new LGroup(null, null, null)
        countingGroup.byPassGetSet = countingStore
        countingGroup.from(BaseCommand.mockAGroup())
        countingStore.put(slot, 'single-lindex', 0, cv)
        def existingReply = countingGroup.execute('lindex single-lindex 0')
        int existingReads = lindexReads.get()
        lindexReads.set(0)
        def missingReply = countingGroup.execute('lindex missing-lindex 0')
        int missingReads = lindexReads.get()
        then:
        existingReply instanceof BulkReply
        (existingReply as BulkReply).asString() == 'a'
        existingReads == 1
        missingReply == NilReply.INSTANCE
        missingReads == 1

        when: 'lindex on wrong type key returns WRONGTYPE'
        def wrongCv = new CompressedValue()
        wrongCv.dictSeqOrSpType = CompressedValue.SP_TYPE_SHORT_STRING
        wrongCv.compressedData = 'notalist'.bytes
        inMemoryGetSet.put(slot, 'wrong-lindex', 0, wrongCv)
        reply = lGroup.execute('lindex wrong-lindex 0')
        then:
        reply == ErrorReply.WRONG_TYPE
    }

    def 'test linsert'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def lGroup = new LGroup(null, null, null)
        lGroup.byPassGetSet = inMemoryGetSet
        lGroup.from(BaseCommand.mockAGroup())

        when:
        inMemoryGetSet.remove(slot, 'a')
        def reply = lGroup.execute('linsert a after b c')
        then:
        reply == IntegerReply.REPLY_0

        when:
        def cv = Mock.prepareCompressedValueList(1)[0]
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_LIST
        def rl = new RedisList()
        rl.addFirst('b'.bytes)
        cv.compressedData = rl.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = lGroup.execute('linsert a after b c')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 2

        when:
        rl = new RedisList()
        rl.addFirst('b'.bytes)
        cv.compressedData = rl.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = lGroup.execute('linsert a before b c')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 2

        when:
        rl.removeFirst()
        cv.compressedData = rl.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = lGroup.execute('linsert a before b c')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == -1

        when:
        reply = lGroup.execute('linsert a xxx b c')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = lGroup.execute('linsert >key before b c')
        then:
        reply == ErrorReply.KEY_TOO_LONG

        when:
        reply = lGroup.execute('linsert a before >value c')
        then:
        reply == ErrorReply.VALUE_TOO_LONG

        when:
        reply = lGroup.execute('linsert a before b >value')
        then:
        reply == ErrorReply.VALUE_TOO_LONG

        when:
        rl = new RedisList()
        rl.addFirst('x'.bytes)
        rl.addLast('y'.bytes)
        cv.compressedData = rl.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = lGroup.execute('linsert a before missing z')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == -1

        when:
        def rlCheck = LGroup.getRedisList(lGroup.slotWithKeyHashListParsed.getFirst(), lGroup)
        then:
        rlCheck != null
        rlCheck.size() == 2

        when:
        rl = new RedisList()
        rl.addFirst('x'.bytes)
        rl.addLast('y'.bytes)
        cv.compressedData = rl.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = lGroup.execute('linsert a after missing z')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == -1
    }

    def 'test llen'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def lGroup = new LGroup(null, null, null)
        lGroup.byPassGetSet = inMemoryGetSet
        lGroup.from(BaseCommand.mockAGroup())

        when:
        inMemoryGetSet.remove(slot, 'a')
        def reply = lGroup.execute('llen a')
        then:
        reply == IntegerReply.REPLY_0

        when:
        def cv = Mock.prepareCompressedValueList(1)[0]
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_LIST
        def rl = new RedisList()
        rl.addFirst('a'.bytes)
        cv.compressedData = rl.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = lGroup.execute('llen a')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1

        when:
        reply = lGroup.execute('llen >key')
        then:
        reply == ErrorReply.KEY_TOO_LONG
    }

    def 'test lmove'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def lGroup = new LGroup(null, null, null)
        lGroup.byPassGetSet = inMemoryGetSet
        lGroup.from(BaseCommand.mockAGroup())

        when:
        inMemoryGetSet.remove(slot, 'a')
        inMemoryGetSet.remove(slot, 'b')
        def reply = lGroup.execute('lmove a b left left')
        then:
        reply == NilReply.INSTANCE

        when:
        def cvList = Mock.prepareCompressedValueList(2)
        def cv = cvList[0]
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_LIST
        def rl = new RedisList()
        rl.addFirst('a'.bytes)
        cv.compressedData = rl.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        def cv1 = cvList[1]
        cv1.dictSeqOrSpType = CompressedValue.SP_TYPE_LIST
        def rl1 = new RedisList()
        rl1.addFirst('b'.bytes)
        cv1.compressedData = rl1.encode()
        inMemoryGetSet.put(slot, 'b', 0, cv1)
        reply = lGroup.execute('lmove a b left left')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString() == 'a'

        when:
        inMemoryGetSet.put(slot, 'a', 0, cv)
        inMemoryGetSet.put(slot, 'b', 0, cv1)
        reply = lGroup.execute('lmove a b left right')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString() == 'a'

        when:
        inMemoryGetSet.put(slot, 'a', 0, cv)
        inMemoryGetSet.put(slot, 'b', 0, cv1)
        reply = lGroup.execute('lmove a b right left')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString() == 'a'

        when:
        inMemoryGetSet.put(slot, 'a', 0, cv)
        inMemoryGetSet.put(slot, 'b', 0, cv1)
        reply = lGroup.execute('lmove a b right right')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString() == 'a'

        when:
        reply = lGroup.execute('lmove a b xxx right')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = lGroup.execute('lmove a b left xxx')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = lGroup.execute('lmove >key b left left')
        then:
        reply == ErrorReply.KEY_TOO_LONG

        when:
        reply = lGroup.execute('lmove a >key left left')
        then:
        reply == ErrorReply.KEY_TOO_LONG

        when:
        reply = lGroup.lmove(true)
        then:
        reply == ErrorReply.FORMAT

        when:
        inMemoryGetSet.remove(slot, 'a')
        lGroup.execute('lmove a b left left 0')
        reply = lGroup.lmove(true)
        then:
        // timeout 0 = block indefinitely
        reply instanceof AsyncReply
        !(reply as AsyncReply).isDone()

        when:
        lGroup.data[5] = 'a'.bytes
        reply = lGroup.lmove(true)
        then:
        reply == new ErrorReply('timeout is not a float or out of range')

        when:
        // negative timeout should be rejected
        lGroup.data[5] = '-1'.bytes
        reply = lGroup.lmove(true)
        then:
        reply == new ErrorReply('timeout is negative')

        when:
        // NaN should be rejected
        lGroup.data[5] = 'NaN'.bytes
        reply = lGroup.lmove(true)
        then:
        reply instanceof ErrorReply

        when:
        lGroup.data[5] = '3601'.bytes
        def eventloopCurrent = Eventloop.builder()
                .withCurrentThread()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        def localPersist = LocalPersist.instance
        LocalPersistTest.prepareLocalPersist()
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        reply = lGroup.lmove(true)
        eventloopCurrent.breakEventloop()
        then:
        // no MAX_TIMEOUT_SECONDS cap, should block
        reply instanceof AsyncReply

        cleanup:
        // the blocking list registry is static, drop the waiter this test left pending
        // so a later test method is not affected by it
        BlockingList.clearBlockingListPromisesForAllKeys()
        localPersist.cleanUp()
    }

    def 'test lpop'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()
        def socket = SocketInspectorTest.mockTcpSocket()

        def lGroup = new LGroup(null, null, socket)
        def rGroup = new RGroup(null, null, socket)
        lGroup.byPassGetSet = inMemoryGetSet
        lGroup.from(BaseCommand.mockAGroup())
        rGroup.from(lGroup)

        when:
        inMemoryGetSet.remove(slot, 'a')
        def reply = lGroup.execute('lpop a')
        then:
        reply == NilReply.INSTANCE

        when:
        def cv = Mock.prepareCompressedValueList(1)[0]
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_LIST
        def rl = new RedisList()
        rl.addFirst('a'.bytes)
        cv.compressedData = rl.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = lGroup.execute('lpop a')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString() == 'a'

        when:
        reply = lGroup.execute('lpop a')
        then:
        reply == NilReply.INSTANCE

        when:
        rl.removeFirst()
        100.times {
            rl.addFirst(('aaaaabbbbbccccc' * 5).bytes)
        }
        cv.compressedData = rl.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = rGroup.execute('rpop a 2')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 2
        (reply as MultiBulkReply).replies[0] instanceof BulkReply
        ((reply as MultiBulkReply).replies[0] as BulkReply).asString() == ('aaaaabbbbbccccc' * 5)

        when:
        // clear all
        resetRedisList(rl, 0)
        cv.compressedData = rl.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = rGroup.execute('rpop a 2')
        then:
        reply == NullArrayReply.INSTANCE

        when:
        reply = lGroup.execute('lpop a')
        then:
        reply == NilReply.INSTANCE

        when:
        inMemoryGetSet.remove(slot, 'a')
        reply = rGroup.execute('rpop a 2')
        then:
        reply == NullArrayReply.INSTANCE

        when:
        SocketInspector.setResp3(socket, true)
        reply = rGroup.execute('rpop a 2')
        then:
        reply == NilReply.INSTANCE

        when:
        reply = lGroup.execute('lpop a')
        then:
        reply == NilReply.INSTANCE

        when:
        reply = lGroup.execute('lpop a -1')
        then:
        reply == ErrorReply.RANGE_OUT_OF_INDEX

        when:
        rl.addFirst('a'.bytes)
        cv.compressedData = rl.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = lGroup.execute('lpop a 0')
        then:
        reply == MultiBulkReply.EMPTY

        when:
        reply = lGroup.execute('lpop a a')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        reply = lGroup.execute('lpop >key 0')
        then:
        reply == ErrorReply.KEY_TOO_LONG
    }

    def 'test lpos'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def lGroup = new LGroup(null, null, null)
        lGroup.byPassGetSet = inMemoryGetSet
        lGroup.from(BaseCommand.mockAGroup())

        when:
        inMemoryGetSet.remove(slot, 'a')
        def reply = lGroup.execute('lpos a a')
        then:
        reply == NilReply.INSTANCE

        when:
        def cv = Mock.prepareCompressedValueList(1)[0]
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_LIST
        def rl = new RedisList()
        rl.addFirst('a'.bytes)
        cv.compressedData = rl.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = lGroup.execute('lpos a a')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 0

        when:
        reply = lGroup.execute('lpos a b')
        then:
        reply == NilReply.INSTANCE

        when:
        reply = lGroup.execute('lpos a a rank -1 count 1 maxlen 0')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 1
        ((IntegerReply) (reply as MultiBulkReply).replies[0]).integer == 0

        when:
        rl.removeFirst()
        10.times {
            rl.addLast(it.toString().bytes)
        }
        10.times {
            rl.addLast(it.toString().bytes)
        }
        cv.compressedData = rl.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = lGroup.execute('lpos a 5 rank -1 count 1 maxlen 0')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 1
        ((IntegerReply) (reply as MultiBulkReply).replies[0]).integer == 15

        when:
        reply = lGroup.execute('lpos a 5 rank 2 count 1 maxlen 0')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 1
        ((IntegerReply) (reply as MultiBulkReply).replies[0]).integer == 15

        when:
        // maxlen
        reply = lGroup.execute('lpos a 5 rank 2 count 1 maxlen 10')
        then:
        reply == MultiBulkReply.EMPTY

        when:
        reply = lGroup.execute('lpos a 5 rank 2 count 2 maxlen 10')
        then:
        reply == MultiBulkReply.EMPTY

        when:
        reply = lGroup.execute('lpos a 5 rank 1 count 2 maxlen 0')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 2
        (reply as MultiBulkReply).replies[0] instanceof IntegerReply
        ((IntegerReply) (reply as MultiBulkReply).replies[0]).integer == 5
        (reply as MultiBulkReply).replies[1] instanceof IntegerReply
        ((IntegerReply) (reply as MultiBulkReply).replies[1]).integer == 15

        when:
        reply = lGroup.execute('lpos a 5 rank -1 count 2 maxlen 0')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 2
        (reply as MultiBulkReply).replies[0] instanceof IntegerReply
        ((IntegerReply) (reply as MultiBulkReply).replies[0]).integer == 15
        (reply as MultiBulkReply).replies[1] instanceof IntegerReply
        ((IntegerReply) (reply as MultiBulkReply).replies[1]).integer == 5

        when:
        reply = lGroup.execute('lpos a 5 rank -1 count 0 maxlen 0')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 2

        when:
        reply = lGroup.execute('lpos a 5 rank')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = lGroup.execute('lpos a 5 count')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = lGroup.execute('lpos a 5 maxlen')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = lGroup.execute('lpos a a rank a')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        // bug 82.4: redis rejects rank 0, it is not a valid rank
        reply = lGroup.execute('lpos a a rank 0')
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message.contains("RANK can't be zero")

        when:
        // bug 82.5: redis rejects an unknown option name
        reply = lGroup.execute('lpos a a foo 1')
        then:
        reply == ErrorReply.SYNTAX

        when:
        // bug 82.5: redis also rejects a trailing argument that is not an option
        reply = lGroup.execute('lpos a a rank 1 2')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = lGroup.execute('lpos a a count a')
        then:
        reply == new ErrorReply("COUNT can't be negative")

        when:
        reply = lGroup.execute('lpos a a maxlen a')
        then:
        reply == new ErrorReply("MAXLEN can't be negative")

        when:
        reply = lGroup.execute('lpos a a maxlen -1')
        then:
        reply == new ErrorReply("MAXLEN can't be negative")

        when:
        reply = lGroup.execute('lpos a a count -1')
        then:
        reply == new ErrorReply("COUNT can't be negative")

        when:
        reply = lGroup.execute('lpos >key a count -1')
        then:
        reply == ErrorReply.KEY_TOO_LONG

        when:
        reply = lGroup.execute('lpos a >value count -1')
        then:
        reply == ErrorReply.VALUE_TOO_LONG

        when:
        // bug 2 regression: explicit COUNT 1 on non-empty list, value not found -> empty array
        rl = new RedisList()
        rl.addFirst('x'.bytes)
        rl.addLast('y'.bytes)
        cv.compressedData = rl.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = lGroup.execute('lpos a missing COUNT 1')
        then:
        reply == MultiBulkReply.EMPTY

        when:
        // without COUNT, value not found -> nil
        reply = lGroup.execute('lpos a missing')
        then:
        reply == NilReply.INSTANCE

        when:
        // bug 2 regression: non-existent key with COUNT 1 -> empty array
        inMemoryGetSet.remove(slot, 'missing')
        reply = lGroup.execute('lpos missing value COUNT 1')
        then:
        reply == MultiBulkReply.EMPTY

        when:
        // non-existent key without COUNT -> nil
        inMemoryGetSet.remove(slot, 'missing')
        reply = lGroup.execute('lpos missing value')
        then:
        reply == NilReply.INSTANCE
    }

    def 'test lpush'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def lGroup = new LGroup(null, null, null)
        def rGroup = new RGroup(null, null, null)
        lGroup.byPassGetSet = inMemoryGetSet
        lGroup.from(BaseCommand.mockAGroup())
        rGroup.from(lGroup)

        when:
        inMemoryGetSet.remove(slot, 'a')
        def reply = lGroup.execute('lpushx a a')
        then:
        reply == IntegerReply.REPLY_0

        when:
        reply = lGroup.execute('lpush a a')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1

        when:
        reply = rGroup.execute('rpush a a')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 2

        when:
        BlockingList.clearBlockingListPromisesForAllKeys()
        AsyncReply finalReply = new AsyncReply()
        BlockingList.addBlockingListPromiseByKey('a', finalReply, null, true)
        reply = lGroup.execute('lpush a a')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 3
        finalReply.isDone()

        when:
        BlockingList.clearBlockingListPromisesForAllKeys()
        AsyncReply finalReply2 = new AsyncReply()
        BlockingList.addBlockingListPromiseByKey('a', finalReply2, null, true)
        reply = rGroup.execute('rpush a a')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 3
        finalReply2.isDone()

        when:
        BlockingList.clearBlockingListPromisesForAllKeys()
        AsyncReply finalReply3 = new AsyncReply()
        BlockingList.addBlockingListPromiseByKey('a', finalReply3, null, true)
        inMemoryGetSet.remove(slot, 'a')
        reply = lGroup.execute('lpush a a')
        then:
        reply == IntegerReply.REPLY_1
        finalReply3.isDone()

        when: 'a blocking client waits on a key that does not exist, lpushx must not create it'
        BlockingList.clearBlockingListPromisesForAllKeys()
        AsyncReply lpushxReply = new AsyncReply()
        BlockingList.addBlockingListPromiseByKey('missingKey', lpushxReply, null, true)
        inMemoryGetSet.remove(slot, 'missingKey')
        reply = lGroup.execute('lpushx missingKey a')
        then:
        reply == IntegerReply.REPLY_0
        // the key must not be created and the waiting client must not be woken
        inMemoryGetSet.getBuf(slot, 'missingKey', 0, 0L) == null
        !lpushxReply.isDone()

        when: 'the same for rpushx'
        BlockingList.clearBlockingListPromisesForAllKeys()
        AsyncReply rpushxReply = new AsyncReply()
        BlockingList.addBlockingListPromiseByKey('missingKey2', rpushxReply, null, true)
        inMemoryGetSet.remove(slot, 'missingKey2')
        reply = rGroup.execute('rpushx missingKey2 a')
        then:
        reply == IntegerReply.REPLY_0
        // the key must not be created and the waiting client must not be woken
        inMemoryGetSet.getBuf(slot, 'missingKey2', 0, 0L) == null
        !rpushxReply.isDone()

        when: 'the key does exist, lpushx pushes and wakes the waiting client'
        BlockingList.clearBlockingListPromisesForAllKeys()
        AsyncReply lpushxExistingReply = new AsyncReply()
        BlockingList.addBlockingListPromiseByKey('existingKey', lpushxExistingReply, null, true)
        def existingCv = Mock.prepareCompressedValueList(1)[0]
        existingCv.dictSeqOrSpType = CompressedValue.SP_TYPE_LIST
        def existingRl = new RedisList()
        existingRl.addFirst('a'.bytes)
        existingCv.compressedData = existingRl.encode()
        inMemoryGetSet.put(slot, 'existingKey', 0, existingCv)
        reply = lGroup.execute('lpushx existingKey a')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 2
        lpushxExistingReply.isDone()

        when:
        BlockingList.clearBlockingListPromisesForAllKeys()
        AsyncReply finalReply4 = new AsyncReply()
        BlockingList.addBlockingListPromiseByKey('a', finalReply4, null, false)
        reply = lGroup.execute('lpush a a b c')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 3
        finalReply4.isDone()
        finalReply4.future.getNow(null) instanceof MultiBulkReply
        ((finalReply4.future.getNow(null) as MultiBulkReply).replies[1] as BulkReply).asString() == 'a'

        when:
        BlockingList.clearBlockingListPromisesForAllKeys()
        AsyncReply finalReply5 = new AsyncReply()
        BlockingList.addBlockingListPromiseByKey('a', finalReply5, null, true)
        reply = rGroup.execute('rpush a a b c')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 3 - 1 + 3
        finalReply5.isDone()
        finalReply5.future.getNow(null) instanceof MultiBulkReply
        ((finalReply5.future.getNow(null) as MultiBulkReply).replies[1] as BulkReply).asString() == 'a'

        when:
        def cv = Mock.prepareCompressedValueList(1)[0]
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_LIST
        def rl = new RedisList()
        RedisList.LIST_MAX_SIZE.times {
            rl.addLast(it.toString().bytes)
        }
        cv.compressedData = rl.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = lGroup.execute('lpush a a')
        then:
        reply == ErrorReply.LIST_SIZE_TO_LONG

        when:
        reply = lGroup.execute('lpush >key a b c')
        then:
        reply == ErrorReply.KEY_TOO_LONG

        when:
        reply = lGroup.execute('lpush a >value b c')
        then:
        reply == ErrorReply.VALUE_TOO_LONG

        when: 'lpushx reads an existing list only once without or with partial blocking delivery'
        BlockingList.clearBlockingListPromisesForAllKeys()
        def lpushxReads = new AtomicInteger()
        def lpushxStore = new InMemoryGetSet() {
            @Override
            OneSlot.BufOrCompressedValue getBuf(short s, String key, int bucketIndex, long keyHash) {
                if (key == 'single-lpushx') {
                    lpushxReads.incrementAndGet()
                }
                return super.getBuf(s, key, bucketIndex, keyHash)
            }
        }
        def lpushxGroup = new LGroup(null, null, null)
        lpushxGroup.byPassGetSet = lpushxStore
        lpushxGroup.from(BaseCommand.mockAGroup())
        def lpushxCv = Mock.prepareCompressedValueList(1)[0]
        lpushxCv.dictSeqOrSpType = CompressedValue.SP_TYPE_LIST
        def lpushxRl = new RedisList()
        lpushxRl.addLast('init'.bytes)
        lpushxCv.compressedData = lpushxRl.encode()
        lpushxStore.put(slot, 'single-lpushx', 0, lpushxCv)
        def replyNoWaiter = lpushxGroup.execute('lpushx single-lpushx v1')
        int readsNoWaiter = lpushxReads.get()
        lpushxReads.set(0)
        def partialReply = new AsyncReply()
        BlockingList.addBlockingListPromiseByKey('single-lpushx', partialReply, null, false)
        def replyWithWaiter = lpushxGroup.execute('lpushx single-lpushx v2 v3')
        int readsWithWaiter = lpushxReads.get()
        then:
        replyNoWaiter instanceof IntegerReply
        (replyNoWaiter as IntegerReply).integer == 2
        readsNoWaiter == 1
        partialReply.isDone()
        replyWithWaiter instanceof IntegerReply
        (replyWithWaiter as IntegerReply).integer == 4
        readsWithWaiter == 1
    }

    def 'test lrange'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def lGroup = new LGroup(null, null, null)
        lGroup.byPassGetSet = inMemoryGetSet
        lGroup.from(BaseCommand.mockAGroup())

        when:
        inMemoryGetSet.remove(slot, 'a')
        def reply = lGroup.execute('lrange a 0 2')
        then:
        reply == MultiBulkReply.EMPTY

        when:
        def cv = Mock.prepareCompressedValueList(1)[0]
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_LIST
        def rl = new RedisList()
        10.times {
            rl.addLast(it.toString().bytes)
        }
        cv.compressedData = rl.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = lGroup.execute('lrange a 0 2')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 3

        when:
        reply = lGroup.execute('lrange a 2 1')
        then:
        reply == MultiBulkReply.EMPTY

        when:
        reply = lGroup.execute('lrange a a 1')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        reply = lGroup.execute('lrange >key a 1')
        then:
        reply == ErrorReply.KEY_TOO_LONG
    }

    def 'test lrem'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def lGroup = new LGroup(null, null, null)
        lGroup.byPassGetSet = inMemoryGetSet
        lGroup.from(BaseCommand.mockAGroup())

        when:
        inMemoryGetSet.remove(slot, 'a')
        def reply = lGroup.execute('lrem a 1 0')
        then:
        reply == IntegerReply.REPLY_0

        when:
        def cv = Mock.prepareCompressedValueList(1)[0]
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_LIST
        def rl = new RedisList()
        10.times {
            rl.addLast(it.toString().bytes)
        }
        10.times {
            rl.addLast(it.toString().bytes)
        }
        cv.compressedData = rl.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = lGroup.execute('lrem a 1 0')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1

        when:
        reply = lGroup.execute('lrem a -1 0')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1

        when:
        reply = lGroup.execute('lrem a -1 0')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 0

        when:
        reply = lGroup.execute('lrem a 0 1')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 2

        when:
        reply = lGroup.execute('lrem a 3 2')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 2

        when:
        reply = lGroup.execute('lrem a a 2')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        reply = lGroup.execute('lrem >key 3 2')
        then:
        reply == ErrorReply.KEY_TOO_LONG

        when:
        reply = lGroup.execute('lrem a 3 >value')
        then:
        reply == ErrorReply.VALUE_TOO_LONG
    }

    def 'test lset'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def lGroup = new LGroup(null, null, null)
        lGroup.byPassGetSet = inMemoryGetSet
        lGroup.from(BaseCommand.mockAGroup())

        when:
        inMemoryGetSet.remove(slot, 'a')
        def reply = lGroup.execute('lset a 1 a')
        then:
        reply == ErrorReply.NO_SUCH_KEY

        when:
        def cv = Mock.prepareCompressedValueList(1)[0]
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_LIST
        def rl = new RedisList()
        10.times {
            rl.addLast(it.toString().bytes)
        }
        cv.compressedData = rl.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = lGroup.execute('lset a 1 a')
        then:
        reply == OKReply.INSTANCE

        when:
        // set again, not change
        reply = lGroup.execute('lset a 1 a')
        then:
        reply == OKReply.INSTANCE

        when:
        reply = lGroup.execute('lset a -1 a')
        then:
        reply == OKReply.INSTANCE

        when:
        reply = lGroup.execute('lset a -11 a')
        then:
        reply == ErrorReply.INDEX_OUT_OF_RANGE

        when:
        reply = lGroup.execute('lset a 10 a')
        then:
        reply == ErrorReply.INDEX_OUT_OF_RANGE

        when:
        reply = lGroup.execute('lset a 65536 a')
        then:
        reply == ErrorReply.LIST_SIZE_TO_LONG

        when:
        reply = lGroup.execute('lset a a a')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        reply = lGroup.execute('lset >key 1 a')
        then:
        reply == ErrorReply.KEY_TOO_LONG

        when:
        reply = lGroup.execute('lset a 1 >value')
        then:
        reply == ErrorReply.VALUE_TOO_LONG
    }

    private static void resetRedisList(RedisList rl, int n) {
        while (rl.size() != 0) {
            rl.removeFirst()
        }
        n.times {
            rl.addLast(it.toString().bytes)
        }
    }

    private List<String> readList(InMemoryGetSet inMemoryGetSet, String key) {
        var buf = inMemoryGetSet.getBuf(slot, key, 0, 0L)
        if (buf == null) {
            return null
        }
        var rl = RedisList.decode(buf.cv().compressedData)
        return rl.getList().collect { new String(it) }
    }

    def 'test ltrim'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def lGroup = new LGroup(null, null, null)
        lGroup.byPassGetSet = inMemoryGetSet
        lGroup.from(BaseCommand.mockAGroup())

        when:
        inMemoryGetSet.remove(slot, 'a')
        def reply = lGroup.execute('ltrim a 0 9')
        then:
        reply == OKReply.INSTANCE

        when:
        def cv = Mock.prepareCompressedValueList(1)[0]
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_LIST
        def rl = new RedisList()
        resetRedisList(rl, 10)
        cv.compressedData = rl.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = lGroup.execute('ltrim a 0 9')
        then:
        reply == OKReply.INSTANCE

        when:
        resetRedisList(rl, 10)
        reply = lGroup.execute('ltrim a 1 2')
        then:
        reply == OKReply.INSTANCE

        when:
        resetRedisList(rl, 10)
        cv.compressedData = rl.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = lGroup.execute('ltrim a 2 1')
        then:
        reply == OKReply.INSTANCE

        when:
        resetRedisList(rl, 10)
        cv.compressedData = rl.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = lGroup.execute('ltrim a 100 200')
        then:
        reply == OKReply.INSTANCE

        when:
        resetRedisList(rl, 10)
        cv.compressedData = rl.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = lGroup.execute('ltrim a -100 -90')
        then:
        // bug 82.2: an empty range empties the list, redis replies OK and drops the key
        reply == OKReply.INSTANCE
        inMemoryGetSet.getBuf(slot, 'a', 0, 0L) == null

        when:
        // bug 82.2: a start index at the end of the list is an empty range too
        resetRedisList(rl, 3)
        cv.compressedData = rl.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = lGroup.execute('ltrim a 3 3')
        then:
        reply == OKReply.INSTANCE
        inMemoryGetSet.getBuf(slot, 'a', 0, 0L) == null

        when:
        reply = lGroup.execute('ltrim a a 9')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        reply = lGroup.execute('ltrim >key 0 9')
        then:
        reply == ErrorReply.KEY_TOO_LONG

        when:
        // bug 82.1: a negative end index is relative to the list length,
        // redis keeps the range instead of deleting the list
        resetRedisList(rl, 3)
        cv.compressedData = rl.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = lGroup.execute('ltrim a 0 -1')
        then:
        reply == OKReply.INSTANCE
        readList(inMemoryGetSet, 'a') == ['0', '1', '2']

        when:
        // bug 82.1: trim from index 1 to the end of the list
        resetRedisList(rl, 3)
        cv.compressedData = rl.encode()
        inMemoryGetSet.put(slot, 'b', 0, cv)
        reply = lGroup.execute('ltrim b 1 -1')
        then:
        reply == OKReply.INSTANCE
        readList(inMemoryGetSet, 'b') == ['1', '2']
    }

    def 'test load rdb'() {
        given: 'bug 97.1: two slot workers and the list key hashes to the slot owned by the other worker'
        ConfForGlobal.isOnDynTrainDictForCompression = false

        LocalPersistTest.prepareLocalPersist((byte) 2, (short) 2)
        def handOffLocalPersist = LocalPersist.instance
        def previousReactor = Reactor.getCurrentReactorOrNull()
        // in production the loading worker is a reactor thread and the reply completes on it; an earlier test
        // in this class may have left a stopped loop as the current reactor, so give this thread its own loop
        def callerLoop = Eventloop.builder().withCurrentThread().build()
        def foreignSlotLoop = Eventloop.builder().withIdleInterval(Duration.ofMillis(10)).build()
        foreignSlotLoop.keepAlive(true)
        def foreignSlotThread = new Thread({ foreignSlotLoop.run() }, 'test-load-rdb-slot1')
        foreignSlotThread.start()
        // the loading worker is the current thread and owns slot 0; the eventloop thread owns slot 1
        def slot1Tid = new CompletableFuture<Long>()
        def windowGate = new CountDownLatch(1)
        foreignSlotLoop.execute { slot1Tid.complete(Thread.currentThread().threadId()) }
        // as in production every slot has its worker's loop: slot 0's is this thread's loop, pumped by the test
        handOffLocalPersist.initSlotRuntimeBindings([callerLoop, foreignSlotLoop] as Eventloop[], null,
                [ShardOwner.forTestThreadId(0, Thread.currentThread().threadId()),
                 ShardOwner.forTestThreadId(1, slot1Tid.get(5, TimeUnit.SECONDS))] as ShardOwner[])

        def handOffLGroup = new LGroup(null, null, null)
        handOffLGroup.from(BaseCommand.mockAGroup((byte) 0, (byte) 2, (short) 2))
        String foreignListKey = (0..100).collect { "load-rdb-list-${it}" }.find { BaseCommand.slot(it, 2).slot() == (short) 1 }
        def listRdb = File.createTempFile('velo-load-rdb-list-', '.rdb')
        listRdb.bytes = buildListRdb(foreignListKey, ['a', 'b', 'c'], 0L)

        when: 'load-rdb runs on the worker that does not own the list key slot'
        def handOffReply = handOffLGroup.execute('load-rdb ' + listRdb.absolutePath)
        then: 'the reply is async and completes only after the list write ran on the slot owner'
        handOffReply instanceof AsyncReply
        (resolveLoadRdb(handOffReply, callerLoop) as IntegerReply).integer == 1
        // no barrier here: the completed reply already guarantees that the owner finished the write
        def rangeDone = new CompletableFuture<Reply>()
        foreignSlotLoop.execute {
            rangeDone.complete(handOffLGroup.execute('lrange ' + foreignListKey + ' 0 -1') as Reply)
        }
        def foreignReply = rangeDone.get(5, TimeUnit.SECONDS)
        foreignReply instanceof MultiBulkReply
        (foreignReply as MultiBulkReply).replies.length == 3
        ((foreignReply as MultiBulkReply).replies[0] as BulkReply).asString() == 'a'
        ((foreignReply as MultiBulkReply).replies[1] as BulkReply).asString() == 'b'
        ((foreignReply as MultiBulkReply).replies[2] as BulkReply).asString() == 'c'

        when: 'a list key in the rdb carries an expiry'
        def tGroup = new TGroup(null, null, null)
        tGroup.from(BaseCommand.mockAGroup((byte) 0, (byte) 2, (short) 2))
        String foreignTtlKey = (0..100).collect { "load-rdb-ttl-${it}" }.findAll { BaseCommand.slot(it, 2).slot() == (short) 1 }[0]
        def ttlRdb = File.createTempFile('velo-load-rdb-ttl-', '.rdb')
        ttlRdb.bytes = buildListRdb(foreignTtlKey, ['x', 'y'], System.currentTimeMillis() + 600_000L)
        def ttlReply = handOffLGroup.execute('load-rdb ' + ttlRdb.absolutePath)
        then: 'the expiry is restored together with the list'
        (resolveLoadRdb(ttlReply, callerLoop) as IntegerReply).integer == 1
        def ttlDone = new CompletableFuture<Reply>()
        foreignSlotLoop.execute {
            ttlDone.complete(tGroup.execute('ttl ' + foreignTtlKey) as Reply)
        }
        def restoredTtl = (ttlDone.get(5, TimeUnit.SECONDS) as IntegerReply).integer
        restoredTtl >= 590 && restoredTtl <= 600
        ttlRdb.delete()

        when: 'a list of 25 000 elements is loaded'
        String foreignBigListKey = (0..100).collect { "load-rdb-big-${it}" }.findAll { BaseCommand.slot(it, 2).slot() == (short) 1 }[0]
        def bigListRdb = File.createTempFile('velo-load-rdb-big-', '.rdb')
        bigListRdb.bytes = buildListRdb(foreignBigListKey, (0..24_999).collect { "e${it}" }, 0L)
        def bigReply = handOffLGroup.execute('load-rdb ' + bigListRdb.absolutePath)
        then: 'all elements across the batches are kept, not only the last batch, and the key is counted once'
        (resolveLoadRdb(bigReply, callerLoop) as IntegerReply).integer == 1
        def lenDone = new CompletableFuture<Reply>()
        def bigRangeDone = new CompletableFuture<Reply>()
        foreignSlotLoop.execute {
            lenDone.complete(handOffLGroup.execute('llen ' + foreignBigListKey) as Reply)
            bigRangeDone.complete(handOffLGroup.execute('lrange ' + foreignBigListKey + ' 0 -1') as Reply)
        }
        (lenDone.get(5, TimeUnit.SECONDS) as IntegerReply).integer == 25_000
        def bigRange = bigRangeDone.get(5, TimeUnit.SECONDS) as MultiBulkReply
        (bigRange.replies[0] as BulkReply).asString() == 'e0'
        (bigRange.replies[9_999] as BulkReply).asString() == 'e9999'
        (bigRange.replies[10_000] as BulkReply).asString() == 'e10000'
        (bigRange.replies[19_999] as BulkReply).asString() == 'e19999'
        (bigRange.replies[24_999] as BulkReply).asString() == 'e24999'
        bigListRdb.delete()

        when: 'the rdb holds no key'
        def emptyRdb = File.createTempFile('velo-load-rdb-empty-', '.rdb')
        emptyRdb.bytes = buildEmptyRdb()
        def emptyReply = handOffLGroup.execute('load-rdb ' + emptyRdb.absolutePath)
        then: 'the reply is a completed count of 0'
        (resolveLoadRdb(emptyReply, callerLoop) as IntegerReply).integer == 0
        emptyRdb.delete()

        when: 'a hash with a per field ttl is delivered to the listener directly, no fixture rdb carries this type'
        def ttlHashListener = new MyRDBVisitorEventListener(handOffLGroup)
        def ttlHashHGroup = new HGroup(null, null, null)
        ttlHashHGroup.from(BaseCommand.mockAGroup((byte) 0, (byte) 2, (short) 2))
        String ttlHashKey = (0..100).collect { "load-rdb-ttlhash-${it}" }.find { BaseCommand.slot(it, 2).slot() == (short) 0 }
        String splitTtlHashKey = (0..100).collect { "h_not_hh_load-rdb-${it}" }.find { BaseCommand.slot(it, 2).slot() == (short) 0 }
        def ttlHashEvents = [ttlHashKey, splitTtlHashKey].collect { key ->
            def ttlHash = new BatchedKeyStringValueTTLHash()
            ttlHash.key = key.bytes
            def ttlHashValue = new TTLByteArrayMap()
            ttlHashValue.put('f1'.bytes, new TTLValue(System.currentTimeMillis() + 600_000L, 'v1'.bytes))
            ttlHash.value = ttlHashValue
            ttlHash.batch = 0
            ttlHash.last = true
            ttlHash
        }
        ttlHashEvents.each { event -> ttlHashListener.onEvent(null, event) }
        then: 'the member together hash is one handed-off write, the split hash is one per field plus the hash keys'
        ttlHashListener.awaitPendingWrites() == null
        ttlHashListener.submittedWriteCount() == 3
        ttlHashListener.updateKeyCount == 2
        (ttlHashHGroup.execute('hget ' + ttlHashKey + ' f1') as BulkReply).asString() == 'v1'
        (ttlHashHGroup.execute('hget ' + splitTtlHashKey + ' f1') as BulkReply).asString() == 'v1'

        when: 'the slot owning the list key is readonly'
        def readonlyDone = new CompletableFuture<Void>()
        foreignSlotLoop.execute {
            handOffLocalPersist.oneSlot((short) 1).setReadonly(true)
            readonlyDone.complete(null)
        }
        readonlyDone.get(5, TimeUnit.SECONDS)
        def readonlyRdb = File.createTempFile('velo-load-rdb-readonly-', '.rdb')
        // two keys, so two writes of one window fail: the first failure is the one reported
        def readonlyKeys = (0..100).collect { "load-rdb-readonly-${it}" }.findAll { BaseCommand.slot(it, 2).slot() == (short) 1 }.take(2)
        readonlyRdb.bytes = buildStringRdb(readonlyKeys)
        def readonlyReply = handOffLGroup.execute('load-rdb ' + readonlyRdb.absolutePath)
        then: 'the write failure on the owner is reported instead of swallowed'
        readonlyReply instanceof AsyncReply
        resolveLoadRdb(readonlyReply, callerLoop) == ErrorReply.READONLY
        readonlyRdb.delete()

        expect: 'a failed write maps to READONLY for a readonly owner (also when wrapped) and is reported for anything else'
        LGroup.writeFailedReply(new ReadonlyException()) == ErrorReply.READONLY
        LGroup.writeFailedReply(new RuntimeException(new ReadonlyException())) == ErrorReply.READONLY
        (LGroup.writeFailedReply(new RuntimeException('boom')) as ErrorReply).message.contains('boom')
        (LGroup.writeFailedReply(new NullPointerException()) as ErrorReply).message.contains('NullPointerException')

        when: 'the rdb holds three windows of keys for a slot whose owner is busy'
        def writableAgain = new CompletableFuture<Void>()
        foreignSlotLoop.execute {
            handOffLocalPersist.oneSlot((short) 1).setReadonly(false)
            writableAgain.complete(null)
        }
        writableAgain.get(5, TimeUnit.SECONDS)
        int window = 1_000
        def windowKeys = (0..(window * 8)).collect { "load-rdb-window-${it}" }
                .findAll { BaseCommand.slot(it, 2).slot() == (short) 1 }.take(window * 3)
        assert windowKeys.size() == window * 3
        def windowRdb = File.createTempFile('velo-load-rdb-window-', '.rdb')
        windowRdb.bytes = buildStringRdb(windowKeys)
        // the owner of slot 1 cannot run any write until the gate opens
        foreignSlotLoop.execute { windowGate.await() }
        long handoffsBefore = SlotHub.handoffCount()
        def windowReply = handOffLGroup.execute('load-rdb ' + windowRdb.absolutePath)
        MultiWorkerTestHarness.awaitTrue({ SlotHub.handoffCount() - handoffsBefore >= window }, 10)

        then: 'the parse waits once one window of writes is in flight, instead of queueing the whole file'
        SlotHub.handoffCount() - handoffsBefore == window
        (windowReply as AsyncReply).future.isDone() == false

        when: 'a second load is started while the first one still waits for its window'
        def queuedKeys = (0..(window * 8)).collect { "load-rdb-queued-${it}" }
                .findAll { BaseCommand.slot(it, 2).slot() == (short) 1 }.take(window)
        assert queuedKeys.size() == window
        def queuedRdb = File.createTempFile('velo-load-rdb-queued-', '.rdb')
        queuedRdb.bytes = buildStringRdb(queuedKeys)
        def queuedReply = handOffLGroup.execute('load-rdb ' + queuedRdb.absolutePath)
        Thread.sleep(300)

        then: 'the loads run one after another, so the second one has not handed off anything yet'
        SlotHub.handoffCount() - handoffsBefore == window
        (queuedReply as AsyncReply).future.isDone() == false

        when: 'the owner is free again'
        windowGate.countDown()
        def windowDone = resolveLoadRdb(windowReply, callerLoop)
        def queuedDone = resolveLoadRdb(queuedReply, callerLoop)

        then: 'every key is loaded and counted, by each load'
        (windowDone as IntegerReply).integer == window * 3
        (queuedDone as IntegerReply).integer == window
        windowRdb.delete()
        queuedRdb.delete()

        when: 'the rdb is corrupt while slot workers are bound, so the parse runs on its own thread'
        def threadedCorruptRdb = File.createTempFile('velo-corrupt-threaded-', '.rdb')
        threadedCorruptRdb.bytes = 'NOT_A_VALID_RDB_FILE'.bytes
        def threadedCorruptReply = resolveLoadRdb(handOffLGroup.execute('load-rdb ' + threadedCorruptRdb.absolutePath), callerLoop)
        int leakedThreadedFds = 0
        def threadedFdDir = new File('/proc/self/fd')
        if (threadedFdDir.isDirectory()) {
            def threadedTarget = threadedCorruptRdb.canonicalPath
            threadedFdDir.listFiles()?.each { fdFile ->
                try {
                    if (Files.readSymbolicLink(fdFile.toPath()).toString() == threadedTarget) {
                        leakedThreadedFds++
                    }
                } catch (Exception ignored) {
                }
            }
        }
        then: 'the failure of the parse thread is reported and the file handle is closed'
        threadedCorruptReply instanceof ErrorReply
        leakedThreadedFds == 0
        threadedCorruptRdb.delete()

        when: 'the load runs for a client request with the binlog on, so a later WAIT of that client covers both slots'
        def binlogOnSlot1 = new CompletableFuture<Void>()
        foreignSlotLoop.execute {
            handOffLocalPersist.oneSlot((short) 1).dynConfig.setBinlogOn(true)
            binlogOnSlot1.complete(null)
        }
        binlogOnSlot1.get(5, TimeUnit.SECONDS)
        handOffLocalPersist.oneSlot((short) 0).dynConfig.setBinlogOn(true)
        def lsnKeys = [(0..100).collect { "load-rdb-lsn0-${it}" }.find { BaseCommand.slot(it, 2).slot() == (short) 0 },
                       (0..100).collect { "load-rdb-lsn1-${it}" }.find { BaseCommand.slot(it, 2).slot() == (short) 1 }]
        def lsnRdb = File.createTempFile('velo-load-rdb-lsn-', '.rdb')
        lsnRdb.bytes = buildStringRdb(lsnKeys)
        // the request rides on the command the way RequestHandler.attach(es) it; execute(String) has no request
        def lsnRequest = new Request(['load-rdb'.bytes, lsnRdb.absolutePath.bytes] as byte[][], false, false)
        handOffLGroup.resetContext('load-rdb', lsnRequest.data, null, lsnRequest)
        def lsnReply = resolveLoadRdb(handOffLGroup.handle(), callerLoop)
        def headLsn1 = new CompletableFuture<Long>()
        foreignSlotLoop.execute { headLsn1.complete(handOffLocalPersist.oneSlot((short) 1).seqBinlog.headLsn()) }

        then: 'both loaded slots are attributed on the request, the carrier the net worker reads for WAIT'
        (lsnReply as IntegerReply).integer == 2
        def attributed = [:]
        if (lsnRequest.writeLsn() > 0L) {
            attributed[lsnRequest.writeSlot()] = lsnRequest.writeLsn()
        }
        lsnRequest.extraWrites()?.each { attributed[it.slot()] = it.lsn() }
        attributed.keySet() == [0, 1] as Set
        attributed[(short) 0] == handOffLocalPersist.oneSlot((short) 0).seqBinlog.headLsn()
        attributed[(short) 1] == headLsn1.get(5, TimeUnit.SECONDS)
        attributed.values().every { it > 0L }
        handOffLGroup.attachRequestForTest(null)
        lsnRdb.delete()

        when: 'a key of the rdb hashes to a slot that is not initialized, so the listener fails on the parse thread'
        handOffLocalPersist.clearOneSlotsForTest()
        handOffLocalPersist.addOneSlotForTest2((short) 0)
        String uninitListKey = (0..100).collect { "load-rdb-uninit-${it}" }.find { BaseCommand.slot(it, 2).slot() == (short) 1 }
        def uninitRdb = File.createTempFile('velo-load-rdb-uninit-', '.rdb')
        uninitRdb.bytes = buildListRdb(uninitListKey, ['u1'], 0L)
        def uninitReply = resolveLoadRdb(handOffLGroup.execute('load-rdb ' + uninitRdb.absolutePath), callerLoop)
        then: 'the parse failure is reported instead of a short count'
        uninitReply instanceof ErrorReply
        (uninitReply as ErrorReply).message.contains('slot=1')
        uninitRdb.delete()

        when: 'a dump from a real redis-server is bulk loaded into a fresh single slot instance'
        foreignSlotLoop.execute { foreignSlotLoop.breakEventloop() }
        foreignSlotThread.join(5000)
        Reactor.setCurrentReactor(previousReactor)
        listRdb.delete()
        handOffLocalPersist.cleanUp()
        handOffLocalPersist.resetForTest()
        Consts.persistDir.deleteDir()

        // check redis-server bin file and generate rdb file
        final String redisServerBin = '/usr/local/bin/redis-server'
        final String rdbFilePath = '/tmp/dump.rdb'

        Process process

        int mockDataNum = 100
        int tmpPort = 16999
        final boolean canBulkLoad = new File(rdbFilePath).exists() || new File(redisServerBin).exists()
        if (canBulkLoad && !new File(rdbFilePath).exists()) {
            new File('/tmp/redis_tmp.conf').text = """
cluster-enabled no
dir /tmp
daemonize no
save ""
appendonly no
port ${tmpPort}
"""

            process = (redisServerBin + ' /tmp/redis_tmp.conf').execute()
            process.consumeProcessOutput(System.out, System.err)
            Thread.sleep(5000)
            Thread.start {
                def jedis = new Jedis('localhost', tmpPort)
                mockDataNum.times { i ->
                    jedis.set('key:' + i, UUID.randomUUID().toString())
                }
                println "generate ${mockDataNum} string keys / values"

                mockDataNum.times { i ->
                    10.times { j ->
                        jedis.lpush('list:' + i, 'element:' + j)
                    }
                }
                println "generate ${mockDataNum} list keys / values"

                mockDataNum.times { i ->
                    10.times { j ->
                        jedis.hset('hash:' + i, 'field:' + j, UUID.randomUUID().toString())
                    }
                }
                println "generate ${mockDataNum} hash keys / values"

                mockDataNum.times { i ->
                    10.times { j ->
                        jedis.sadd('set:' + i, 'member:' + j)
                    }
                }
                println "generate ${mockDataNum} set keys / values"

                mockDataNum.times { i ->
                    10.times { j ->
                        jedis.zadd('zset:' + i, j, 'element:' + j)
                    }
                }
                println "generate ${mockDataNum} zset keys / values"

                jedis.save()
                println 'save rdb done'
                jedis.close()
                process.destroy()
                println 'destroy redis-server process after mock data'
            }
            process.waitFor()
            process = null
            println 'generate rdb file done'
        } else if (canBulkLoad) {
            println 'use exist rdb file to test load rdb: ' + rdbFilePath
        } else {
            println 'skip the dump based load rdb as neither the dump file nor redis-server exists: ' + redisServerBin
        }

        and:
        def inMemoryGetSet = new InMemoryGetSet()

        def lGroup = new LGroup(null, null, null)
        lGroup.byPassGetSet = inMemoryGetSet
        lGroup.from(BaseCommand.mockAGroup())

        and:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())

        def reply = lGroup.execute('load-rdb ' + rdbFilePath)
        then:
        canBulkLoad || reply == ErrorReply.NO_SUCH_FILE
        !canBulkLoad || (resolveLoadRdb(reply, callerLoop) as IntegerReply).integer == mockDataNum * 5

        when: 'P1 regression: load-rdb closes RedisRdbReplicator file handle even on corrupt RDB failure'
        def corruptRdb = File.createTempFile('velo-corrupt-', '.rdb')
        corruptRdb.bytes = 'NOT_A_VALID_RDB_FILE'.bytes
        def corruptReply = lGroup.execute('load-rdb ' + corruptRdb.absolutePath)
        int leakedFds = 0
        def procFdDir = new File('/proc/self/fd')
        if (procFdDir.isDirectory()) {
            def targetPath = corruptRdb.canonicalPath
            procFdDir.listFiles()?.each { fdFile ->
                try {
                    if (Files.readSymbolicLink(fdFile.toPath()).toString() == targetPath) {
                        leakedFds++
                    }
                } catch (Exception ignored) {
                }
            }
        }
        then:
        corruptReply instanceof ErrorReply
        leakedFds == 0

        when: 'the same dump is loaded again with hash members stored separately from the hash key'
        localPersist.setHashSaveMemberTogether(false)
        def splitReply = lGroup.execute('load-rdb ' + rdbFilePath)
        then: 'every field write is handed off to the owner and awaited'
        canBulkLoad || splitReply == ErrorReply.NO_SUCH_FILE
        !canBulkLoad || (resolveLoadRdb(splitReply, callerLoop) as IntegerReply).integer == mockDataNum * 5

        when: 'the file path is invalid or the file is missing'
        localPersist.setHashSaveMemberTogether(true)
        def invalidReply = lGroup.execute('load-rdb dump.rdb')
        def missingReply = lGroup.execute('load-rdb /tmp/velo-not-exist-' + UUID.randomUUID() + '.rdb')
        then:
        invalidReply == ErrorReply.INVALID_FILE
        missingReply == ErrorReply.NO_SUCH_FILE

        when: 'bug 98.1: the rdb holds a split hash (the h_not_hh_ prefix) with two fields'
        def hGroup = new HGroup(null, null, null)
        hGroup.byPassGetSet = inMemoryGetSet
        hGroup.from(BaseCommand.mockAGroup())
        def splitTGroup = new TGroup(null, null, null)
        splitTGroup.byPassGetSet = inMemoryGetSet
        splitTGroup.from(BaseCommand.mockAGroup())
        def sGroup = new SGroup(null, null, null)
        sGroup.byPassGetSet = inMemoryGetSet
        sGroup.from(BaseCommand.mockAGroup())
        def zGroup = new ZGroup(null, null, null)
        zGroup.byPassGetSet = inMemoryGetSet
        zGroup.from(BaseCommand.mockAGroup())
        String splitHashKey = 'h_not_hh_load-rdb-split'
        def splitHashRdb = File.createTempFile('velo-load-rdb-split-hash-', '.rdb')
        splitHashRdb.bytes = buildHashRdb(splitHashKey, [f1: 'v1', f2: 'v2'])
        def splitHashReply = resolveLoadRdb(lGroup.execute('load-rdb ' + splitHashRdb.absolutePath), callerLoop)
        then: 'the key is counted and the field index h_k_{key} is written'
        (splitHashReply as IntegerReply).integer == 1
        inMemoryGetSet.getBuf(slot, RedisHashKeys.keysKey(splitHashKey), 0, 0L) != null

        when: 'the commands that resolve the fields through the index run against the loaded split hash'
        then: 'they answer as redis does, the direct field reads stay unchanged'
        RedisHashKeys.decode(inMemoryGetSet.getBuf(slot, RedisHashKeys.keysKey(splitHashKey), 0, 0L).cv().compressedData).size() == 2
        replyText(hGroup.execute("hgetall $splitHashKey")) == '[f1 v1 f2 v2]'
        replyText(hGroup.execute("hkeys $splitHashKey")) == '[f1 f2]'
        replyText(hGroup.execute("hlen $splitHashKey")) == '2'
        replyText(hGroup.execute("hvals $splitHashKey")) == '[v1 v2]'
        replyText(hGroup.execute("hrandfield $splitHashKey")) in ['f1', 'f2']
        replyText(hGroup.execute("hscan $splitHashKey 0 novalues")) == '[0 [f1 f2]]'
        replyText(hGroup.execute("httl $splitHashKey FIELDS 2 f1 f2")) == '[-1 -1]'
        replyText(hGroup.execute("hget $splitHashKey f1")) == 'v1'
        replyText(hGroup.execute("hexists $splitHashKey f2")) == '1'
        replyText(splitTGroup.execute("type $splitHashKey")) == 'hash'
        replyText(splitTGroup.execute("ttl $splitHashKey")) == '-1'
        sGroup.execute("sscan $splitHashKey 0") == ErrorReply.WRONG_TYPE

        when: 'hdel and hsetnx run against the loaded split hash'
        def hdelReply = hGroup.execute("hdel $splitHashKey f2")
        def hsetnxReply = hGroup.execute("hsetnx $splitHashKey f1 other")
        then: 'the field and its value are removed, the existing field is kept'
        replyText(hdelReply) == '1'
        replyText(hsetnxReply) == '0'
        inMemoryGetSet.getBuf(slot, RedisHashKeys.fieldKey(splitHashKey, 'f2'), 0, 0L) == null
        replyText(hGroup.execute("hget $splitHashKey f1")) == 'v1'

        when: 'restore without replace targets the loaded split hash'
        def rGroup = new RGroup(null, null, null)
        rGroup.byPassGetSet = inMemoryGetSet
        rGroup.from(BaseCommand.mockAGroup())
        def restoreRhh = new RedisHH()
        restoreRhh.put('f9', 'v9'.bytes)
        def busyKeyReply = rGroup.execute("restore $splitHashKey 0 bbb") { data -> data[3] = RDBParser.dumpHash(restoreRhh) }
        then: 'the busy key check finds the index'
        busyKeyReply == ErrorReply.BUSYKEY

        when: 'the rdb is loaded again over the split hash, which holds another field meanwhile'
        hGroup.execute("hset $splitHashKey f3 v3")
        def reloadHashReply = resolveLoadRdb(lGroup.execute('load-rdb ' + splitHashRdb.absolutePath), callerLoop)
        then: 'the index is not lost, it holds the fields of the rdb again'
        (reloadHashReply as IntegerReply).integer == 1
        inMemoryGetSet.getBuf(slot, RedisHashKeys.keysKey(splitHashKey), 0, 0L) != null
        replyText(hGroup.execute("hgetall $splitHashKey")) == '[f1 v1 f2 v2]'

        when: 'bug 98.2: a split hash is delivered to the listener as two consecutive batches'
        def batchListener = new MyRDBVisitorEventListener(lGroup)
        String batchedHashKey = 'h_not_hh_load-rdb-batched'
        def batchedFields = [[b1: 'w1', b2: 'w2'], [b3: 'w3']]
        batchedFields.eachWithIndex { fields, batch ->
            def event = new BatchedKeyStringValueHash()
            event.key = batchedHashKey.bytes
            def batchValue = new HashMap<byte[], byte[]>()
            fields.each { field, value -> batchValue.put(field.bytes, value.bytes) }
            event.value = batchValue
            event.batch = batch
            event.last = batch == batchedFields.size() - 1
            batchListener.onEvent(null, event)
        }
        def batchFailure = batchListener.awaitPendingWrites()
        then: 'the index holds the fields of both batches, is written once and the key is counted once'
        batchFailure == null
        RedisHashKeys.decode(inMemoryGetSet.getBuf(slot, RedisHashKeys.keysKey(batchedHashKey), 0, 0L).cv().compressedData).size() == 3
        replyText(hGroup.execute("hgetall $batchedHashKey")) == '[b1 w1 b2 w2 b3 w3]'
        // one write per field plus the single index write
        batchListener.submittedWriteCount() == 4
        batchListener.updateKeyCount == 1

        when: 'a split hash with per field ttls is delivered as two consecutive batches'
        def ttlBatchListener = new MyRDBVisitorEventListener(lGroup)
        String ttlBatchedHashKey = 'h_not_hh_load-rdb-ttl-batched'
        def ttlBatchedFields = [['g1', 'x1'], ['g2', 'x2']]
        def ttlBatchExpires = System.currentTimeMillis() + 600_000L
        ttlBatchedFields.eachWithIndex { fieldAndValue, batch ->
            def event = new BatchedKeyStringValueTTLHash()
            event.key = ttlBatchedHashKey.bytes
            def batchValue = new TTLByteArrayMap()
            batchValue.put(fieldAndValue[0].bytes, new TTLValue(ttlBatchExpires, fieldAndValue[1].bytes))
            event.value = batchValue
            event.batch = batch
            event.last = batch == ttlBatchedFields.size() - 1
            ttlBatchListener.onEvent(null, event)
        }
        then: 'the index holds the fields of both batches, is written once and the key is counted once'
        ttlBatchListener.awaitPendingWrites() == null
        ttlBatchListener.submittedWriteCount() == 3
        ttlBatchListener.updateKeyCount == 1
        RedisHashKeys.decode(inMemoryGetSet.getBuf(slot, RedisHashKeys.keysKey(ttlBatchedHashKey), 0, 0L).cv().compressedData).size() == 2
        replyText(hGroup.execute("hgetall $ttlBatchedHashKey")) == '[g1 x1 g2 x2]'

        when: 'a split hash of 10 001 fields is loaded, one batch more than the library batch size'
        String bigSplitHashKey = 'h_not_hh_load-rdb-big'
        def bigSplitHashFields = new LinkedHashMap<String, String>()
        (0..10_000).each { bigSplitHashFields.put("f${it}".toString(), "v${it}".toString()) }
        def bigSplitHashRdb = File.createTempFile('velo-load-rdb-big-split-hash-', '.rdb')
        bigSplitHashRdb.bytes = buildHashRdb(bigSplitHashKey, bigSplitHashFields)
        def bigSplitHashReply = resolveLoadRdb(lGroup.execute('load-rdb ' + bigSplitHashRdb.absolutePath), callerLoop)
        then: 'the index holds the fields of both batches and the key is counted once'
        (bigSplitHashReply as IntegerReply).integer == 1
        RedisHashKeys.decode(inMemoryGetSet.getBuf(slot, RedisHashKeys.keysKey(bigSplitHashKey), 0, 0L).cv().compressedData).size() == 10_001
        replyText(hGroup.execute("hlen $bigSplitHashKey")) == '10001'
        replyText(hGroup.execute("hget $bigSplitHashKey f0")) == 'v0'
        replyText(hGroup.execute("hget $bigSplitHashKey f10000")) == 'v10000'

        when: 'bug 98.3: a split hash with per field ttls holds one expired field and one live field'
        def fieldTtlListener = new MyRDBVisitorEventListener(lGroup)
        String fieldTtlHashKey = 'h_not_hh_load-rdb-field-ttl'
        def fieldTtlEvent = new BatchedKeyStringValueTTLHash()
        fieldTtlEvent.key = fieldTtlHashKey.bytes
        def fieldTtlValue = new TTLByteArrayMap()
        fieldTtlValue.put('f_expired'.bytes, new TTLValue(System.currentTimeMillis() - 60_000L, 'v_expired'.bytes))
        fieldTtlValue.put('f_live'.bytes, new TTLValue(System.currentTimeMillis() + 600_000L, 'v_live'.bytes))
        fieldTtlEvent.value = fieldTtlValue
        fieldTtlEvent.batch = 0
        fieldTtlEvent.last = true
        fieldTtlListener.onEvent(null, fieldTtlEvent)
        then: 'the index carries the field ttls, so the expired field is not listed'
        fieldTtlListener.awaitPendingWrites() == null
        def fieldTtlIndex = RedisHashKeys.decode(inMemoryGetSet.getBuf(slot, RedisHashKeys.keysKey(fieldTtlHashKey), 0, 0L).cv().compressedData)
        fieldTtlIndex.getCachedExpireAt('f_live') > System.currentTimeMillis()
        fieldTtlIndex.getCachedExpireAt('f_expired') != CompressedValue.NO_EXPIRE
        fieldTtlIndex.getCachedExpireAt('f_expired') < System.currentTimeMillis()
        replyText(hGroup.execute("hgetall $fieldTtlHashKey")) == '[f_live v_live]'
        replyText(hGroup.execute("hkeys $fieldTtlHashKey")) == '[f_live]'
        replyText(hGroup.execute("hlen $fieldTtlHashKey")) == '1'
        replyText(hGroup.execute("hscan $fieldTtlHashKey 0 novalues")) == '[0 [f_live]]'
        replyText(hGroup.execute("httl $fieldTtlHashKey FIELDS 1 f_live")) ==~ /\[\d+\]/
        replyText(hGroup.execute("httl $fieldTtlHashKey FIELDS 1 f_expired")) == '[-2]'

        when: 'bug 98.3: a split hash, a member together hash, a set and a zset of the rdb carry an expiry'
        long keyExpireAt = System.currentTimeMillis() + 600_000L
        String splitKeyTtlHashKey = 'h_not_hh_load-rdb-key-ttl'
        def keyTtlRdb = File.createTempFile('velo-load-rdb-key-ttl-', '.rdb')
        keyTtlRdb.bytes = buildRdb([
                [key: splitKeyTtlHashKey, type: 'hash', fields: [f1: 'v1'], expireAt: keyExpireAt],
                [key: 'hash_load-rdb-key-ttl', type: 'hash', fields: [f1: 'v1'], expireAt: keyExpireAt],
                [key: 'set_load-rdb-key-ttl', type: 'set', members: ['m1'], expireAt: keyExpireAt],
                [key: 'zset_load-rdb-key-ttl', type: 'zset', members: ['z1'], expireAt: keyExpireAt],
        ])
        def keyTtlReply = resolveLoadRdb(lGroup.execute('load-rdb ' + keyTtlRdb.absolutePath), callerLoop)
        then: 'the split hash index cv and every other container cv carry the key expiry'
        (keyTtlReply as IntegerReply).integer == 4
        Math.abs(inMemoryGetSet.getBuf(slot, RedisHashKeys.keysKey(splitKeyTtlHashKey), 0, 0L).cv().expireAt - keyExpireAt) <= 1000L
        Math.abs(inMemoryGetSet.getBuf(slot, RedisHashKeys.fieldKey(splitKeyTtlHashKey, 'f1'), 0, 0L).cv().expireAt - keyExpireAt) <= 1000L
        ((splitTGroup.execute('ttl hash_load-rdb-key-ttl') as IntegerReply).integer in 590L..600L)
        ((splitTGroup.execute('ttl set_load-rdb-key-ttl') as IntegerReply).integer in 590L..600L)
        ((splitTGroup.execute('ttl zset_load-rdb-key-ttl') as IntegerReply).integer in 590L..600L)
        replyText(hGroup.execute("hget $splitKeyTtlHashKey f1")) == 'v1'

        when: 'a member together hash with per field ttls carries a key expiry too'
        def togetherTtlListener = new MyRDBVisitorEventListener(lGroup)
        def togetherTtlEvent = new BatchedKeyStringValueTTLHash()
        togetherTtlEvent.key = 'hash_load-rdb-field-ttl'.bytes
        def togetherTtlValue = new TTLByteArrayMap()
        togetherTtlValue.put('f_live'.bytes, new TTLValue(System.currentTimeMillis() + 600_000L, 'v_live'.bytes))
        togetherTtlEvent.value = togetherTtlValue
        togetherTtlEvent.expiredType = ExpiredType.MS
        togetherTtlEvent.expiredValue = (Long) keyExpireAt
        togetherTtlEvent.batch = 0
        togetherTtlEvent.last = true
        togetherTtlListener.onEvent(null, togetherTtlEvent)
        then: 'the hash cv carries the key expiry and the field keeps its own ttl'
        togetherTtlListener.awaitPendingWrites() == null
        Math.abs(inMemoryGetSet.getBuf(slot, 'hash_load-rdb-field-ttl', 0, 0L).cv().expireAt - keyExpireAt) <= 1000L
        RedisHH.decode(inMemoryGetSet.getBuf(slot, 'hash_load-rdb-field-ttl', 0, 0L).cv().compressedData).getExpireAt('f_live') > System.currentTimeMillis()

        when: 'a split hash with per field ttls carries a key expiry too: one field without a ttl, one expiring before the key, one after it'
        String boundedHashKey = 'h_not_hh_load-rdb-bounded'
        def boundedListener = new MyRDBVisitorEventListener(lGroup)
        def boundedEvent = new BatchedKeyStringValueTTLHash()
        boundedEvent.key = boundedHashKey.bytes
        long ownEarlier = System.currentTimeMillis() + 300_000L
        long ownLater = System.currentTimeMillis() + 900_000L
        def boundedValue = new TTLByteArrayMap()
        // a field without a ttl arrives with a null expire, the replicator builds every such field of a 7.4+ rdb this way
        boundedValue.put('f_none'.bytes, new TTLValue((Long) null, 'a'.bytes))
        boundedValue.put('f_earlier'.bytes, new TTLValue(ownEarlier, 'b'.bytes))
        boundedValue.put('f_later'.bytes, new TTLValue(ownLater, 'c'.bytes))
        boundedEvent.value = boundedValue
        boundedEvent.expiredType = ExpiredType.MS
        boundedEvent.expiredValue = (Long) keyExpireAt
        boundedEvent.batch = 0
        boundedEvent.last = true
        boundedListener.onEvent(null, boundedEvent)
        then: 'no field outlives the key, a field keeps an earlier own ttl, the index cache keeps the own ttls'
        boundedListener.awaitPendingWrites() == null
        Math.abs(inMemoryGetSet.getBuf(slot, RedisHashKeys.fieldKey(boundedHashKey, 'f_none'), 0, 0L).cv().expireAt - keyExpireAt) <= 1000L
        inMemoryGetSet.getBuf(slot, RedisHashKeys.fieldKey(boundedHashKey, 'f_earlier'), 0, 0L).cv().expireAt == ownEarlier
        Math.abs(inMemoryGetSet.getBuf(slot, RedisHashKeys.fieldKey(boundedHashKey, 'f_later'), 0, 0L).cv().expireAt - keyExpireAt) <= 1000L
        def boundedIndex = RedisHashKeys.decode(inMemoryGetSet.getBuf(slot, RedisHashKeys.keysKey(boundedHashKey), 0, 0L).cv().compressedData)
        boundedIndex.getCachedExpireAt('f_none') == CompressedValue.NO_EXPIRE
        boundedIndex.getCachedExpireAt('f_earlier') == ownEarlier
        boundedIndex.getCachedExpireAt('f_later') == ownLater
        // the index is sorted by field name
        replyText(hGroup.execute("hgetall $boundedHashKey")) == '[f_earlier b f_later c f_none a]'

        when: 'the key expiry of an rdb entry is already past, loaded into the slot store itself'
        // the in memory bypass answers exists() for an expired value, so the direct reads after an expiry need the real store
        def slotLGroup = new LGroup(null, null, null)
        slotLGroup.from(BaseCommand.mockAGroup())
        def slotHGroup = new HGroup(null, null, null)
        slotHGroup.from(BaseCommand.mockAGroup())
        def slotTGroup = new TGroup(null, null, null)
        slotTGroup.from(BaseCommand.mockAGroup())
        String pastTtlHashKey = 'h_not_hh_load-rdb-past-ttl'
        def pastTtlRdb = File.createTempFile('velo-load-rdb-past-ttl-', '.rdb')
        pastTtlRdb.bytes = buildRdb([[key: pastTtlHashKey, type: 'hash', fields: [f1: 'v1'], expireAt: System.currentTimeMillis() - 60_000L]])
        resolveLoadRdb(slotLGroup.execute('load-rdb ' + pastTtlRdb.absolutePath), callerLoop)
        then: 'nothing of the expired hash is readable and hsetnx creates the field again'
        replyText(slotHGroup.execute("hget $pastTtlHashKey f1")) == 'nil'
        replyText(slotHGroup.execute("hmget $pastTtlHashKey f1")) == '[nil]'
        replyText(slotHGroup.execute("hexists $pastTtlHashKey f1")) == '0'
        replyText(slotHGroup.execute("hgetall $pastTtlHashKey")) == '(empty array)'
        replyText(slotTGroup.execute("type $pastTtlHashKey")) == 'none'
        replyText(slotHGroup.execute("hsetnx $pastTtlHashKey f1 new")) == '1'
        replyText(slotHGroup.execute("hget $pastTtlHashKey f1")) == 'new'

        when: 'bug 98.4: a member together hash is delivered as two consecutive batches'
        def togetherBatchListener = new MyRDBVisitorEventListener(lGroup)
        def togetherBatchedFields = [[c1: 'w1', c2: 'w2'], [c3: 'w3']]
        togetherBatchedFields.eachWithIndex { fields, batch ->
            def event = new BatchedKeyStringValueHash()
            event.key = 'hh_load-rdb-batched'.bytes
            def batchValue = new HashMap<byte[], byte[]>()
            fields.each { field, value -> batchValue.put(field.bytes, value.bytes) }
            event.value = batchValue
            event.batch = batch
            event.last = batch == togetherBatchedFields.size() - 1
            togetherBatchListener.onEvent(null, event)
        }
        then: 'the hash holds the fields of both batches, is written once and the key is counted once'
        togetherBatchListener.awaitPendingWrites() == null
        togetherBatchListener.submittedWriteCount() == 1
        togetherBatchListener.updateKeyCount == 1
        replyText(hGroup.execute('hlen hh_load-rdb-batched')) == '3'
        replyText(hGroup.execute('hget hh_load-rdb-batched c1')) == 'w1'
        replyText(hGroup.execute('hget hh_load-rdb-batched c3')) == 'w3'

        when: 'a member together hash with per field ttls is delivered as two consecutive batches'
        def togetherTtlBatchListener = new MyRDBVisitorEventListener(lGroup)
        def togetherTtlBatchedFields = [[d1: 'x1'], [d2: 'x2']]
        togetherTtlBatchedFields.eachWithIndex { fields, batch ->
            def event = new BatchedKeyStringValueTTLHash()
            event.key = 'hh_load-rdb-ttl-batched'.bytes
            def batchValue = new TTLByteArrayMap()
            fields.each { field, value ->
                batchValue.put(field.bytes, new TTLValue(System.currentTimeMillis() + 600_000L, value.bytes))
            }
            event.value = batchValue
            event.batch = batch
            event.last = batch == togetherTtlBatchedFields.size() - 1
            togetherTtlBatchListener.onEvent(null, event)
        }
        then: 'the hash holds the fields of both batches, is written once and the key is counted once'
        togetherTtlBatchListener.awaitPendingWrites() == null
        togetherTtlBatchListener.submittedWriteCount() == 1
        togetherTtlBatchListener.updateKeyCount == 1
        replyText(hGroup.execute('hlen hh_load-rdb-ttl-batched')) == '2'
        replyText(hGroup.execute('hget hh_load-rdb-ttl-batched d1')) == 'x1'
        replyText(hGroup.execute('hget hh_load-rdb-ttl-batched d2')) == 'x2'

        when: 'a member together hash of 10 001 fields is loaded, one batch more than the library batch size'
        String bigTogetherHashKey = 'hh_load-rdb-big'
        def bigTogetherHashFields = new LinkedHashMap<String, String>()
        (0..10_000).each { bigTogetherHashFields.put("f${it}".toString(), "v${it}".toString()) }
        def bigTogetherHashRdb = File.createTempFile('velo-load-rdb-big-together-hash-', '.rdb')
        bigTogetherHashRdb.bytes = buildHashRdb(bigTogetherHashKey, bigTogetherHashFields)
        def bigTogetherHashReply = resolveLoadRdb(lGroup.execute('load-rdb ' + bigTogetherHashRdb.absolutePath), callerLoop)
        then: 'the hash holds the fields of both batches and the key is counted once'
        (bigTogetherHashReply as IntegerReply).integer == 1
        replyText(hGroup.execute("hlen $bigTogetherHashKey")) == '10001'
        replyText(hGroup.execute("hget $bigTogetherHashKey f0")) == 'v0'
        replyText(hGroup.execute("hget $bigTogetherHashKey f10000")) == 'v10000'

        when: 'bug 98.5: a set and a zset are delivered as two consecutive batches'
        def setBatchListener = new MyRDBVisitorEventListener(lGroup)
        def zsetBatchListener = new MyRDBVisitorEventListener(lGroup)
        [[[s1: 1.0d, s2: 2.0d], false], [[s3: 3.0d], true]].eachWithIndex { batchEntries, batch ->
            def setEvent = new BatchedKeyStringValueSet()
            setEvent.key = 'set_load-rdb-batched'.bytes
            setEvent.value = batchEntries[0].keySet().collect { it.bytes } as Set
            setEvent.batch = batch
            setEvent.last = batchEntries[1]
            setBatchListener.onEvent(null, setEvent)

            def zsetEvent = new BatchedKeyStringValueZSet()
            zsetEvent.key = 'zset_load-rdb-batched'.bytes
            zsetEvent.value = batchEntries[0].collect { member, score -> new ZSetEntry(member.bytes, (double) score) } as Set
            zsetEvent.batch = batch
            zsetEvent.last = batchEntries[1]
            zsetBatchListener.onEvent(null, zsetEvent)
        }
        then: 'both hold the members of both batches, are written once and the key is counted once'
        setBatchListener.awaitPendingWrites() == null
        setBatchListener.submittedWriteCount() == 1
        setBatchListener.updateKeyCount == 1
        replyText(sGroup.execute('smembers set_load-rdb-batched')) == '[s1 s2 s3]'
        zsetBatchListener.awaitPendingWrites() == null
        zsetBatchListener.submittedWriteCount() == 1
        zsetBatchListener.updateKeyCount == 1
        replyText(zGroup.execute('zrange zset_load-rdb-batched 0 -1')) == '[s1 s2 s3]'

        when: 'a set and a zset of 10 001 members are loaded, one batch more than the library batch size'
        def bigMembers = (0..10_000).collect { "m${it}".toString() }
        def bigSetZSetRdb = File.createTempFile('velo-load-rdb-big-set-zset-', '.rdb')
        bigSetZSetRdb.bytes = buildRdb([
                [key: 'set_load-rdb-big', type: 'set', members: bigMembers],
                [key: 'zset_load-rdb-big', type: 'zset', members: bigMembers],
        ])
        def bigSetZSetReply = resolveLoadRdb(lGroup.execute('load-rdb ' + bigSetZSetRdb.absolutePath), callerLoop)
        then: 'both hold the members of both batches and every key is counted once'
        (bigSetZSetReply as IntegerReply).integer == 2
        replyText(sGroup.execute('scard set_load-rdb-big')) == '10001'
        replyText(sGroup.execute('sismember set_load-rdb-big m0')) == '1'
        replyText(sGroup.execute('sismember set_load-rdb-big m10000')) == '1'
        replyText(zGroup.execute('zcard zset_load-rdb-big')) == '10001'
        replyText(zGroup.execute('zrange zset_load-rdb-big 0 0')) == '[m0]'
        replyText(zGroup.execute('zrange zset_load-rdb-big 10000 10000')) == '[m10000]'

        cleanup:
        windowGate?.countDown()
        corruptRdb?.delete()
        splitHashRdb?.delete()
        bigSplitHashRdb?.delete()
        keyTtlRdb?.delete()
        pastTtlRdb?.delete()
        bigTogetherHashRdb?.delete()
        bigSetZSetRdb?.delete()
        listRdb?.delete()
        ttlRdb?.delete()
        bigListRdb?.delete()
        emptyRdb?.delete()
        readonlyRdb?.delete()
        // the hand-off harness is normally torn down in the method body, this covers an earlier failure
        if (foreignSlotLoop != null) {
            foreignSlotLoop.execute { foreignSlotLoop.breakEventloop() }
            foreignSlotThread?.join(5000)
        }
        if (process != null) {
            process.destroy()
        }
        (localPersist ?: handOffLocalPersist)?.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test lmpop'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()
        def lGroup = new LGroup(null, null, null)
        lGroup.byPassGetSet = inMemoryGetSet
        lGroup.from(BaseCommand.mockAGroup())

        when: 'format error - too few args'
        def reply = lGroup.execute('lmpop')
        then:
        reply == ErrorReply.FORMAT

        when: 'format error - missing direction'
        reply = lGroup.execute('lmpop 1 mylist')
        then:
        reply == ErrorReply.FORMAT

        when: 'numkeys not integer'
        reply = lGroup.execute('lmpop abc mylist LEFT')
        then:
        reply == new ErrorReply('numkeys should be greater than 0')

        when: 'numkeys zero'
        reply = lGroup.execute('lmpop 0 mylist LEFT')
        then:
        reply == new ErrorReply('numkeys should be greater than 0')

        when: 'wrong direction'
        reply = lGroup.execute('lmpop 1 mylist UP')
        then:
        reply == ErrorReply.SYNTAX

        when: 'count not integer'
        reply = lGroup.execute('lmpop 1 mylist LEFT COUNT abc')
        then:
        reply == new ErrorReply('count should be greater than 0')

        when: 'count zero rejected'
        reply = lGroup.execute('lmpop 1 mylist LEFT COUNT 0')
        then:
        reply == new ErrorReply('count should be greater than 0')

        when: 'count negative'
        reply = lGroup.execute('lmpop 1 mylist LEFT COUNT -1')
        then:
        reply == new ErrorReply('count should be greater than 0')

        when: 'syntax error - extra args'
        reply = lGroup.execute('lmpop 1 mylist LEFT COUNT 1 extra')
        then:
        reply == ErrorReply.SYNTAX

        when: 'key too long'
        reply = lGroup.execute('lmpop 1 >key LEFT')
        then:
        reply == ErrorReply.KEY_TOO_LONG

        when: 'all keys missing'
        inMemoryGetSet.remove(slot, 'a')
        inMemoryGetSet.remove(slot, 'b')
        reply = lGroup.execute('lmpop 2 a b LEFT')
        then:
        reply == NilReply.INSTANCE

        when: 'single key, pop left, default count 1'
        inMemoryGetSet.remove(slot, 'mylist')
        def cv = Mock.prepareCompressedValueList(1)[0]
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_LIST
        def rl = new RedisList()
        rl.addLast('one'.bytes)
        rl.addLast('two'.bytes)
        rl.addLast('three'.bytes)
        cv.compressedData = rl.encode()
        inMemoryGetSet.put(slot, 'mylist', 0, cv)
        reply = lGroup.execute('lmpop 1 mylist LEFT')
        def mb = reply as MultiBulkReply
        then:
        reply instanceof MultiBulkReply
        mb.replies.length == 2
        (mb.replies[0] as BulkReply).asString() == 'mylist'
        (mb.replies[1] as MultiBulkReply).replies.length == 1
        ((mb.replies[1] as MultiBulkReply).replies[0] as BulkReply).asString() == 'one'

        when: 'single key, pop right'
        reply = lGroup.execute('lmpop 1 mylist RIGHT')
        mb = reply as MultiBulkReply
        then:
        reply instanceof MultiBulkReply
        (mb.replies[1] as MultiBulkReply).replies.length == 1
        ((mb.replies[1] as MultiBulkReply).replies[0] as BulkReply).asString() == 'three'

        when: 'single key, COUNT 2 (only 1 element left)'
        reply = lGroup.execute('lmpop 1 mylist LEFT COUNT 2')
        mb = reply as MultiBulkReply
        then:
        reply instanceof MultiBulkReply
        (mb.replies[1] as MultiBulkReply).replies.length == 1
        ((mb.replies[1] as MultiBulkReply).replies[0] as BulkReply).asString() == 'two'

        when: 'list now empty, key removed'
        reply = lGroup.execute('lmpop 1 mylist LEFT')
        then:
        reply == NilReply.INSTANCE

        when: 'first key empty, second key has data'
        inMemoryGetSet.remove(slot, 'a')
        inMemoryGetSet.remove(slot, 'b')
        def cvB = Mock.prepareCompressedValueList(1)[0]
        cvB.dictSeqOrSpType = CompressedValue.SP_TYPE_LIST
        def rlB = new RedisList()
        rlB.addLast('x'.bytes)
        rlB.addLast('y'.bytes)
        cvB.compressedData = rlB.encode()
        inMemoryGetSet.put(slot, 'b', 0, cvB)
        reply = lGroup.execute('lmpop 2 a b LEFT COUNT 3')
        mb = reply as MultiBulkReply
        then:
        reply instanceof MultiBulkReply
        (mb.replies[0] as BulkReply).asString() == 'b'
        (mb.replies[1] as MultiBulkReply).replies.length == 2
        ((mb.replies[1] as MultiBulkReply).replies[0] as BulkReply).asString() == 'x'
        ((mb.replies[1] as MultiBulkReply).replies[1] as BulkReply).asString() == 'y'

        when: 'count larger than list size'
        inMemoryGetSet.remove(slot, 'small')
        def cvSmall = Mock.prepareCompressedValueList(1)[0]
        cvSmall.dictSeqOrSpType = CompressedValue.SP_TYPE_LIST
        def rlSmall = new RedisList()
        rlSmall.addLast('v'.bytes)
        cvSmall.compressedData = rlSmall.encode()
        inMemoryGetSet.put(slot, 'small', 0, cvSmall)
        reply = lGroup.execute('lmpop 1 small LEFT COUNT 100')
        mb = reply as MultiBulkReply
        then:
        reply instanceof MultiBulkReply
        (mb.replies[1] as MultiBulkReply).replies.length == 1
        ((mb.replies[1] as MultiBulkReply).replies[0] as BulkReply).asString() == 'v'
        // list deleted after popping last element
        lGroup.getCv(lGroup.slotWithKeyHashListParsed.getFirst()) == null

        when: 'wrong type key returns WRONGTYPE'
        inMemoryGetSet.remove(slot, 'notlist')
        def cvWrong = new CompressedValue()
        cvWrong.dictSeqOrSpType = CompressedValue.SP_TYPE_SHORT_STRING
        cvWrong.compressedData = 'hello'.bytes
        inMemoryGetSet.put(slot, 'notlist', 0, cvWrong)
        reply = lGroup.execute('lmpop 1 notlist LEFT')
        then:
        reply == ErrorReply.WRONG_TYPE

        when: 'lmpop reads a non-empty list key only once'
        def lmpopReads = new AtomicInteger()
        def lmpopStore = new InMemoryGetSet() {
            @Override
            OneSlot.BufOrCompressedValue getBuf(short s, String key, int bucketIndex, long keyHash) {
                if (key == 'single-lmpop') {
                    lmpopReads.incrementAndGet()
                }
                return super.getBuf(s, key, bucketIndex, keyHash)
            }
        }
        def lmpopGroup = new LGroup(null, null, null)
        lmpopGroup.byPassGetSet = lmpopStore
        lmpopGroup.from(BaseCommand.mockAGroup())
        def singleCv = Mock.prepareCompressedValueList(1)[0]
        singleCv.dictSeqOrSpType = CompressedValue.SP_TYPE_LIST
        def singleRl = new RedisList()
        singleRl.addLast('v1'.bytes)
        singleRl.addLast('v2'.bytes)
        singleCv.compressedData = singleRl.encode()
        lmpopStore.put(slot, 'single-lmpop', 0, singleCv)
        reply = lmpopGroup.execute('lmpop 1 single-lmpop LEFT COUNT 1')
        then:
        reply instanceof MultiBulkReply
        ((reply as MultiBulkReply).replies[0] as BulkReply).asString() == 'single-lmpop'
        (((reply as MultiBulkReply).replies[1] as MultiBulkReply).replies[0] as BulkReply).asString() == 'v1'
        lmpopReads.get() == 1

        when: 'an encoded empty list key is skipped by lmpop'
        def emptyListCv = Mock.prepareCompressedValueList(1)[0]
        emptyListCv.dictSeqOrSpType = CompressedValue.SP_TYPE_LIST
        emptyListCv.compressedData = new RedisList().encode()
        inMemoryGetSet.put(slot, 'empty-list', 0, emptyListCv)
        reply = lGroup.execute('lmpop 1 empty-list LEFT')
        then:
        reply == NilReply.INSTANCE

        when: 'P1 regression: cross-worker lmpop routes remote slot reads and pops onto owning slot eventloop'
        LocalPersistTest.prepareLocalPersist((byte) 1, (short) 2)
        def lp = LocalPersist.instance
        def loop0 = Eventloop.builder().withCurrentThread().build()
        def loop1 = Eventloop.builder().withIdleInterval(Duration.ofMillis(10)).build()
        loop1.keepAlive(true)
        def t1 = new Thread({ loop1.run() }, 'test-lmpop-slot1')
        t1.start()
        def oneSlot0 = lp.oneSlot((short) 0)
        def oneSlot1 = lp.oneSlot((short) 1)
        lp.fixSlotThreadId((short) 0, Thread.currentThread().threadId())
        oneSlot0.slotWorkerEventloop = loop0
        oneSlot1.slotWorkerEventloop = loop1
        def slot1Tid = new CompletableFuture<Long>()
        loop1.execute {
            lp.fixSlotThreadId((short) 1, Thread.currentThread().threadId())
            slot1Tid.complete(Thread.currentThread().threadId())
        }
        slot1Tid.get(5, TimeUnit.SECONDS)

        // Find keys hashing to slot 0 and slot 1
        String keySlot0 = (0..100).collect { "lmpop-s0-${it}" }.find { BaseCommand.slot(it, 2).slot() == (short) 0 }
        String keySlot1 = (0..100).collect { "lmpop-s1-${it}" }.find { BaseCommand.slot(it, 2).slot() == (short) 1 }
        def s0 = BaseCommand.slot(keySlot0, 2)
        def s1 = BaseCommand.slot(keySlot1, 2)

        def seedDone = new CompletableFuture<Void>()
        loop1.execute {
            def rlCross = new RedisList()
            rlCross.addLast('x1'.bytes)
            rlCross.addLast('x2'.bytes)
            def cvCross = new CompressedValue()
            cvCross.seq = oneSlot1.snowFlake.nextId()
            cvCross.keyHash = s1.keyHash()
            cvCross.dictSeqOrSpType = CompressedValue.SP_TYPE_LIST
            cvCross.compressedData = rlCross.encode()
            oneSlot1.put(keySlot1, s1.bucketIndex(), cvCross)
            seedDone.complete(null)
        }
        seedDone.get(5, TimeUnit.SECONDS)

        def crossData = ['lmpop'.bytes, '2'.bytes, keySlot0.bytes, keySlot1.bytes, 'LEFT'.bytes, 'COUNT'.bytes, '1'.bytes] as byte[][]
        def crossReq = new Request(crossData, false, false)
        crossReq.slotNumber = (short) 2
        crossReq.slotWithKeyHashList = new ArrayList<>([s0, s1])
        crossReq.crossRequestWorker = true

        def crossLGroup = new LGroup('lmpop', crossData, null)
        crossLGroup.from(BaseCommand.mockAGroup())
        crossLGroup.resetContext('lmpop', crossData, null, crossReq)
        crossLGroup.byPassGetSet = null

        CommandResult crossResult
        Reply poppedReply
        Reply emptyCrossReply
        Reply wrongTypeCrossReply
        try {
            crossResult = crossLGroup.handle()
            if (crossResult instanceof AsyncReply) {
                while (!crossResult.future.isDone()) {
                    loop0.run()
                }
                poppedReply = crossResult.future.get(5, TimeUnit.SECONDS)
            } else {
                poppedReply = crossResult as Reply
            }

            // Pop remaining element -> list becomes empty, then next lmpop returns NilReply
            def r2 = crossLGroup.handle()
            if (r2 instanceof AsyncReply) {
                while (!r2.future.isDone()) {
                    loop0.run()
                }
                r2.future.get(5, TimeUnit.SECONDS)
            }
            def r3 = crossLGroup.handle()
            if (r3 instanceof AsyncReply) {
                while (!r3.future.isDone()) {
                    loop0.run()
                }
                emptyCrossReply = r3.future.get(5, TimeUnit.SECONDS)
            } else {
                emptyCrossReply = r3 as Reply
            }

            // Wrong-type key on remote slot 1 returns WRONGTYPE
            def seedStrDone = new CompletableFuture<Void>()
            loop1.execute {
                def strCv = new CompressedValue()
                strCv.seq = oneSlot1.snowFlake.nextId()
                strCv.keyHash = s1.keyHash()
                strCv.compressedData = 'not-a-list'.bytes
                oneSlot1.put(keySlot1, s1.bucketIndex(), strCv)
                seedStrDone.complete(null)
            }
            seedStrDone.get(5, TimeUnit.SECONDS)
            def r4 = crossLGroup.handle()
            if (r4 instanceof AsyncReply) {
                while (!r4.future.isDone()) {
                    loop0.run()
                }
                wrongTypeCrossReply = r4.future.get(5, TimeUnit.SECONDS)
            } else {
                wrongTypeCrossReply = r4 as Reply
            }
        } finally {
            loop1.execute { loop1.breakEventloop() }
            t1.join(5000)
            loop0.breakEventloop()
            lp.cleanUp()
            Consts.persistDir.deleteDir()
        }
        then:
        crossResult instanceof AsyncReply
        poppedReply instanceof MultiBulkReply
        ((poppedReply as MultiBulkReply).replies[0] as BulkReply).asString() == keySlot1
        (((poppedReply as MultiBulkReply).replies[1] as MultiBulkReply).replies[0] as BulkReply).asString() == 'x1'
        emptyCrossReply == NilReply.INSTANCE
        wrongTypeCrossReply == ErrorReply.WRONG_TYPE
    }

    /**
     * Builds a minimal RDB (version 11) that holds one list key encoded as RDB_TYPE_LIST_ZIPLIST.
     * The trailing CRC64 is not verified by redis-replicator.
     *
     * @param key            the list key
     * @param elements       the list elements in order, each one must be shorter than 64 bytes
     * @param expireAtMillis the absolute expire time in millis, 0 for no expire
     * @return the RDB file bytes
     */
    private static byte[] buildListRdb(String key, List<String> elements, long expireAtMillis) {
        def out = new ByteArrayOutputStream()
        out.write('REDIS0011'.bytes)
        out.write(0xFE) // OP_SELECTDB
        writeRdbLen(out, 0)

        if (expireAtMillis > 0) {
            out.write(0xFC) // OP_EXPIRETIME_MS, 8 bytes little endian
            for (int i = 0; i < 8; i++) {
                out.write((int) ((expireAtMillis >> (i * 8)) & 0xff))
            }
        }
        out.write(0x0A) // RDB_TYPE_LIST_ZIPLIST
        writeRdbString(out, key.bytes)

        def entries = new ByteArrayOutputStream()
        int prevEntryLen = 0
        for (element in elements) {
            def e = element.bytes
            entries.write(prevEntryLen)
            entries.write(e.length) // string encoding 00xxxxxx
            entries.write(e)
            prevEntryLen = 1 + 1 + e.length
        }
        entries.write(0xFF) // zlend
        def entryBytes = entries.toByteArray()

        // | zlbytes(4) | zltail(4) | zllen(2) | entries | zlend |
        def ziplist = new ByteArrayOutputStream()
        writeIntLE(ziplist, 10 + entryBytes.length)
        writeIntLE(ziplist, 10 + entryBytes.length - 1 - prevEntryLen)
        ziplist.write(elements.size() & 0xff)
        ziplist.write((elements.size() >> 8) & 0xff)
        ziplist.write(entryBytes)
        writeRdbString(out, ziplist.toByteArray())

        out.write(0xFF) // OP_EOF
        out.write(new byte[8]) // checksum
        return out.toByteArray()
    }

    private static byte[] buildStringRdb(List<String> keys) {
        def out = new ByteArrayOutputStream()
        out.write('REDIS0011'.bytes)
        out.write(0xFE) // OP_SELECTDB
        writeRdbLen(out, 0)
        keys.each { key ->
            out.write(0x00) // RDB_TYPE_STRING
            writeRdbString(out, key.bytes)
            writeRdbString(out, ('v-' + key).bytes)
        }
        out.write(0xFF) // OP_EOF
        out.write(new byte[8]) // checksum
        return out.toByteArray()
    }

    private static byte[] buildEmptyRdb() {
        def out = new ByteArrayOutputStream()
        out.write('REDIS0011'.bytes)
        out.write(0xFE) // OP_SELECTDB
        writeRdbLen(out, 0)
        out.write(0xFF) // OP_EOF
        out.write(new byte[8]) // checksum
        return out.toByteArray()
    }

    /**
     * Builds a minimal RDB (version 11) that holds one hash key encoded as RDB_TYPE_HASH.
     *
     * @param key    the hash key
     * @param fields the fields and values in order
     * @return the RDB file bytes
     */
    private static byte[] buildHashRdb(String key, Map<String, String> fields) {
        return buildRdb([[key: key, type: 'hash', fields: fields]])
    }

    /**
     * Builds a minimal RDB (version 11) from the given entries, the trailing CRC64 is not verified by redis-replicator.
     * An entry is a map with {@code key}, {@code type} ({@code hash}, {@code set} or {@code zset}), {@code fields} or
     * {@code members}, and an optional {@code expireAt} (the absolute expire time in millis).
     *
     * @param entries the keys of the rdb in order
     * @return the RDB file bytes
     */
    private static byte[] buildRdb(List<Map> entries) {
        def out = new ByteArrayOutputStream()
        out.write('REDIS0011'.bytes)
        out.write(0xFE) // OP_SELECTDB
        writeRdbLen(out, 0)

        entries.each { entry ->
            long expireAt = (entry.expireAt ?: 0L) as long
            if (expireAt > 0) {
                out.write(0xFC) // OP_EXPIRETIME_MS, 8 bytes little endian
                for (int i = 0; i < 8; i++) {
                    out.write((int) ((expireAt >> (i * 8)) & 0xff))
                }
            }
            if (entry.type == 'hash') {
                out.write(0x04) // RDB_TYPE_HASH
                writeRdbString(out, entry.key.bytes)
                writeRdbLen(out, entry.fields.size())
                entry.fields.each { field, value ->
                    writeRdbString(out, field.bytes)
                    writeRdbString(out, value.bytes)
                }
            } else if (entry.type == 'set') {
                out.write(0x02) // RDB_TYPE_SET
                writeRdbString(out, entry.key.bytes)
                writeRdbLen(out, entry.members.size())
                entry.members.each { member ->
                    writeRdbString(out, member.bytes)
                }
            } else if (entry.type == 'zset') {
                out.write(0x05) // RDB_TYPE_ZSET_2
                writeRdbString(out, entry.key.bytes)
                writeRdbLen(out, entry.members.size())
                entry.members.eachWithIndex { member, i ->
                    writeRdbString(out, member.bytes)
                    // the score is a binary double, 8 bytes little endian
                    def scoreBits = Double.doubleToLongBits((double) (i + 1))
                    for (int j = 0; j < 8; j++) {
                        out.write((int) ((scoreBits >>> (j * 8)) & 0xff))
                    }
                }
            } else {
                throw new IllegalArgumentException('unsupported type ' + entry.type)
            }
        }

        out.write(0xFF) // OP_EOF
        out.write(new byte[8]) // checksum
        return out.toByteArray()
    }

    /**
     * Flattens a reply for comparison, e.g. {@code [f1 v1 f2 v2]}, {@code 2}, {@code nil}.
     * The shared singletons such as IntegerReply.REPLY_0 are not IntegerReply instances, they only dump themselves.
     *
     * @param reply the reply of a command
     * @return the flattened reply
     */
    private static String replyText(CommandResult reply) {
        if (reply instanceof ErrorReply) {
            return "Error(${(reply as ErrorReply).message})"
        }
        if (reply instanceof BulkReply) {
            return (reply as BulkReply).asString()
        }
        if (reply instanceof MultiBulkReply) {
            return '[' + (reply as MultiBulkReply).replies.collect { replyText(it) }.join(' ') + ']'
        }
        if (reply instanceof NilReply) {
            return 'nil'
        }
        if (reply instanceof OKReply) {
            return 'OK'
        }
        def sb = new StringBuilder()
        reply.dumpForTest(sb, 0)
        return sb.toString().trim()
    }

    /**
     * load-rdb replies with an AsyncReply that completes once every slot owner finished its writes.
     * The completion is posted to the calling reactor, so the loop of the calling thread is pumped while waiting.
     */
    private static Reply resolveLoadRdb(CommandResult result, Eventloop callerLoop) {
        if (result instanceof AsyncReply) {
            def future = (result as AsyncReply).future
            long deadline = System.currentTimeMillis() + 5000
            while (!future.isDone() && System.currentTimeMillis() < deadline) {
                callerLoop.run()
            }
            return future.get(5, TimeUnit.SECONDS) as Reply
        }
        return result as Reply
    }

    private static void writeRdbString(ByteArrayOutputStream out, byte[] bytes) {
        writeRdbLen(out, bytes.length)
        out.write(bytes)
    }

    private static void writeRdbLen(ByteArrayOutputStream out, int len) {
        if (len < 64) {
            out.write(len)
        } else if (len < 16_384) {
            out.write(0x40 | (len >> 8))
            out.write(len & 0xff)
        } else {
            out.write(0x80) // 32 bit big endian length
            out.write((len >> 24) & 0xff)
            out.write((len >> 16) & 0xff)
            out.write((len >> 8) & 0xff)
            out.write(len & 0xff)
        }
    }

    private static void writeIntLE(ByteArrayOutputStream out, int v) {
        for (int i = 0; i < 4; i++) {
            out.write((v >> (i * 8)) & 0xff)
        }
    }

    def 'test l group runs on two bound workers'() {
        given: 'a fresh 2-worker harness'
        def harness = new MultiWorkerTestHarness(2, (short) 4)
        def localPersist = LocalPersist.instance
        harness.assertEverySlotBound()
        def lGroup = new LGroup(null, null, null)
        lGroup.from(BaseCommand.mockAGroup((byte) 0, (byte) 2, (short) 4))

        when: 'lmpop walks the keys in order, so the worker-1 key needs a real hand-off'
        def k0 = harness.keyForWorker(0, 'lmpop')
        def k1 = harness.keyForWorker(1, 'lmpop')
        harness.runOnKeyOwner(k1) { lGroup.execute("lpush ${k1} a") }
        lGroup.crossRequestWorker = true
        def before = MultiWorkerTestHarness.handoffCount()
        def reply = MultiWorkerTestHarness.awaitReply(
                harness.runOnWorker(0) { lGroup.execute("lmpop 2 ${k0} ${k1} left count 1") })

        then: 'the reply type and value are exact'
        reply instanceof MultiBulkReply
        def outer = (reply as MultiBulkReply).replies
        (outer[0] as BulkReply).asString() == k1
        ((outer[1] as MultiBulkReply).replies[0] as BulkReply).asString() == 'a'

        and: 'a cross-slot SlotHub hand-off really was dispatched'
        MultiWorkerTestHarness.handoffCount() > before

        and: 'the two slot owners are on pairwise distinct threads'
        harness.owners.collect { it.ownerThreadId() }.toSet().size() == 2

        cleanup:
        harness.stop()
    }
}
