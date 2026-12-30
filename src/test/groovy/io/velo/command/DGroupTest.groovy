package io.velo.command

import java.nio.ByteBuffer
import java.time.Duration
import java.util.concurrent.TimeUnit

import io.activej.eventloop.Eventloop
import spock.lang.Specification

import io.velo.BaseCommand
import io.velo.CompressedValue
import io.velo.Dict
import io.velo.MultiWorkerTestHarness
import io.velo.mock.InMemoryGetSet
import io.velo.persist.LocalPersist
import io.velo.persist.Mock
import io.velo.reply.AsyncReply
import io.velo.reply.BoolReply
import io.velo.reply.BulkReply
import io.velo.reply.DoubleReply
import io.velo.reply.ErrorReply
import io.velo.reply.IntegerReply
import io.velo.reply.NilReply
import io.velo.reply.OKReply
import io.velo.reply.Reply
import io.velo.type.RedisHH
import io.velo.type.RedisHashKeys
import io.velo.type.RedisList
import io.velo.type.RedisZSet

class DGroupTest extends Specification {
    final short slot = 0
    def _DGroup = new DGroup(null, null, null)

    def 'test parse slot - single key'() {
        given:
        int slotNumber = 128
        def data2 = new byte[2][]
        data2[1] = 'a'.bytes

        expect:
        _DGroup.parseSlots(cmd, data2, slotNumber).size() == expectedSize

        where:
        cmd            | expectedSize
        'decr'         | 1
        'del'          | 1
        'dump'         | 1
        'decrby'       | 0
        'decrbyfloat'  | 0
    }

    def 'test parse slot - multi key and edge cases'() {
        given:
        int slotNumber = 128
        def data1 = new byte[1][]
        def data3 = new byte[3][]
        data3[1] = 'a'.bytes
        data3[2] = 'b'.bytes
        def data3debug = new byte[3][]
        data3debug[1] = 'object'.bytes
        data3debug[2] = 'x'.bytes

        expect:
        _DGroup.parseSlots('del', data3, slotNumber).size() == 2
        _DGroup.parseSlots('decrby', data3, slotNumber).size() == 1
        _DGroup.parseSlots('debug', data3debug, slotNumber).size() == 1
        _DGroup.parseSlots('debug', data1, slotNumber).size() == 0
        _DGroup.parseSlots('decr', data1, slotNumber).size() == 0
        _DGroup.parseSlots('del', data1, slotNumber).size() == 0
        _DGroup.parseSlots('dump', data1, slotNumber).size() == 0
    }

    def 'test handle - format errors'() {
        given:
        def dGroup = new DGroup(null, null, null)
        dGroup.from(BaseCommand.mockAGroup())

        expect:
        dGroup.execute(input) == expected

        where:
        input          | expected
        'debug'        | ErrorReply.FORMAT
        'debug object' | ErrorReply.FORMAT
        'debug log'    | ErrorReply.FORMAT
        'del'          | ErrorReply.FORMAT
        'dump'         | ErrorReply.FORMAT
        'decr'         | ErrorReply.FORMAT
        'decrby'       | ErrorReply.FORMAT
        'decrbyfloat'  | ErrorReply.FORMAT
        'dbsize a'     | ErrorReply.FORMAT
        'zzz'          | ErrorReply.UNKNOWN_COMMAND('zzz')
    }

    def 'test handle - decr decrby decrbyfloat'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()
        def dGroup = new DGroup(null, null, null)
        dGroup.byPassGetSet = inMemoryGetSet
        dGroup.from(BaseCommand.mockAGroup())

        when: 'decr'
        def data2 = new byte[2][]
        data2[1] = 'a'.bytes
        dGroup.data = data2
        dGroup.cmd = 'decr'
        dGroup.slotWithKeyHashListParsed = _DGroup.parseSlots('decr', data2, dGroup.slotNumber)
        def reply = dGroup.handle()
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == -1

        when: 'decrby not integer'
        def data3 = new byte[3][]
        data3[1] = 'a'.bytes
        data3[2] = 'b'.bytes
        dGroup.data = data3
        dGroup.cmd = 'decrby'
        dGroup.slotWithKeyHashListParsed = _DGroup.parseSlots('decrby', data3, dGroup.slotNumber)
        reply = dGroup.handle()
        then:
        reply == ErrorReply.INVALID_INTEGER

        when: 'decrby'
        data3[1] = 'n'.bytes
        data3[2] = '1'.bytes
        dGroup.setNumber(0, dGroup.slotWithKeyHashListParsed.getFirst())
        reply = dGroup.handle()
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == -1

        when: 'decrbyfloat not float'
        data3[1] = 'a'.bytes
        data3[2] = 'b'.bytes
        dGroup.data = data3
        dGroup.cmd = 'decrbyfloat'
        dGroup.slotWithKeyHashListParsed = _DGroup.parseSlots('decrbyfloat', data3, dGroup.slotNumber)
        reply = dGroup.handle()
        then:
        reply == ErrorReply.INVALID_FLOAT

        when: 'decrbyfloat'
        data3[1] = 'n'.bytes
        data3[2] = '1'.bytes
        dGroup.setNumber(0, dGroup.slotWithKeyHashListParsed.getFirst())
        reply = dGroup.handle()
        then:
        reply instanceof DoubleReply
        (reply as DoubleReply).doubleValue() == -1
    }

    def 'test debug'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def dGroup = new DGroup(null, null, null)
        dGroup.byPassGetSet = inMemoryGetSet
        dGroup.from(BaseCommand.mockAGroup())

        when:
        def reply = dGroup.execute('debug object key')
        then: 'the key does not exist'
        reply == ErrorReply.NO_SUCH_KEY

        when:
        def cv = new CompressedValue()
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_NUM_BYTE
        cv.compressedData = new byte[1]
        inMemoryGetSet.put(slot, 'key', 0, cv)
        reply = dGroup.execute('debug object key')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString().contains(':int')

        when:
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_NUM_DOUBLE
        cv.compressedData = new byte[8]
        reply = dGroup.execute('debug object key')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString().contains(':embstr')

        when:
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_HASH
        reply = dGroup.execute('debug object key')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString().contains(':hashtable')

        when:
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_LIST
        reply = dGroup.execute('debug object key')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString().contains(':quicklist')

        when:
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_SET
        reply = dGroup.execute('debug object key')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString().contains(':hashtable')

        when:
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_ZSET
        reply = dGroup.execute('debug object key')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString().contains(':ziplist')

        when:
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_STREAM
        reply = dGroup.execute('debug object key')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString().contains(':stream')

        when:
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_SHORT_STRING
        reply = dGroup.execute('debug object key')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString().contains(':embstr')

        when:
        cv.dictSeqOrSpType = -200
        reply = dGroup.execute('debug object key')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString().contains(':unknown')

        when:
        reply = dGroup.execute('debug log test_xxx')
        then:
        reply == OKReply.INSTANCE

        when:
        reply = dGroup.execute('debug _ test_xxx')
        then: 'the sub command is not supported'
        reply == ErrorReply.DEBUG_SUB_COMMAND_NOT_SUPPORT
    }

    def 'test debug protocol'() {
        given:
        def dGroup = new DGroup(null, null, null)
        dGroup.from(BaseCommand.mockAGroup())

        def dataProtocol = new byte[3][]
        dataProtocol[0] = 'debug'.bytes
        dataProtocol[1] = 'protocol'.bytes
        dataProtocol[2] = 'true'.bytes

        expect: 'no key, so no slot is parsed'
        _DGroup.parseSlots('debug', dataProtocol, 128).size() == 0

        when: 'true, resp2 is an integer reply like redis addReplyBool'
        def reply = dGroup.execute('debug protocol true')
        then:
        reply instanceof BoolReply
        (reply as Reply).buffer().asArray() == ':1\r\n'.bytes
        (reply as Reply).bufferAsResp3().asArray() == '#t\r\n'.bytes

        when: 'false'
        reply = dGroup.execute('debug protocol false')
        then:
        reply instanceof BoolReply
        (reply as Reply).buffer().asArray() == ':0\r\n'.bytes
        (reply as Reply).bufferAsResp3().asArray() == '#f\r\n'.bytes

        when: 'map, 3 entries of an integer key and a bool value, only the second value is true'
        reply = dGroup.execute('debug protocol map')
        then:
        (reply as Reply).buffer().asArray() == '*6\r\n:0\r\n:0\r\n:1\r\n:1\r\n:2\r\n:0\r\n'.bytes
        (reply as Reply).bufferAsResp3().asArray() == '%3\r\n:0\r\n#f\r\n:1\r\n#t\r\n:2\r\n#f\r\n'.bytes

        when: 'the type name is case insensitive'
        reply = dGroup.execute('debug protocol TRUE')
        then:
        (reply as Reply).bufferAsResp3().asArray() == '#t\r\n'.bytes

        when: 'an unsupported type name'
        reply = dGroup.execute('debug protocol string')
        then:
        reply == new ErrorReply('Wrong protocol type name. Please use one of the following: string|integer|double|bignum|null|array|set|map|attrib|push|verbatim|true|false')

        when: 'wrong number of arguments'
        reply = dGroup.execute('debug protocol')
        then:
        reply == new ErrorReply("unknown subcommand or wrong number of arguments for 'protocol'. Try DEBUG HELP.")

        when: 'too many arguments'
        reply = dGroup.execute('debug protocol true false')
        then:
        reply == new ErrorReply("unknown subcommand or wrong number of arguments for 'protocol'. Try DEBUG HELP.")
    }

    def 'test del'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def dGroup = new DGroup(null, null, null)
        dGroup.byPassGetSet = inMemoryGetSet
        dGroup.from(BaseCommand.mockAGroup())

        when:
        def reply = dGroup.execute('del')
        then:
        reply == ErrorReply.FORMAT

        when:
        reply = dGroup.execute('del >key')
        then:
        reply == ErrorReply.KEY_TOO_LONG

        when:
        def cv = Mock.prepareCompressedValueList(1)[0]
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = dGroup.execute('del a')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1

        when:
        reply = dGroup.execute('del a')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 0

        when: 'del with a too long key after a normal key'
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = dGroup.execute('del a >key')
        then: 'the key length is checked before any remove'
        reply == ErrorReply.KEY_TOO_LONG
        and: 'the normal key is not removed'
        inMemoryGetSet.getBuf(slot, 'a', 0, 0L) != null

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
        dGroup.crossRequestWorker = true
        inMemoryGetSet.remove(slot, 'a')
        inMemoryGetSet.put(slot, 'b', 0, cv)
        reply = dGroup.execute('del a b')
        eventloopCurrent.run()
        then:
        reply instanceof AsyncReply
        def delResult = (reply as AsyncReply).future.get(5, TimeUnit.SECONDS)
        delResult instanceof IntegerReply
        (delResult as IntegerReply).integer == 1

        when: 'del with a too long key in the cross worker mode'
        reply = dGroup.execute('del >key')
        then:
        reply == ErrorReply.KEY_TOO_LONG

        cleanup:
        eventloop.breakEventloop()
    }

    def 'test dbsize'() {
        given:
        def dGroup = new DGroup(null, null, null)
        dGroup.from(BaseCommand.mockAGroup())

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
        def reply = dGroup.execute('dbsize')
        eventloopCurrent.run()
        then:
        reply instanceof AsyncReply
        def dbsizeResult = (reply as AsyncReply).future.get(5, TimeUnit.SECONDS)
        dbsizeResult instanceof IntegerReply
        (dbsizeResult as IntegerReply).integer == 0

        cleanup:
        eventloop.breakEventloop()
    }

    def 'test decr'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def dGroup = new DGroup(null, null, null)
        dGroup.byPassGetSet = inMemoryGetSet
        dGroup.from(BaseCommand.mockAGroup())

        when: 'decr a key with a ttl keeps the ttl'
        def expireAt = System.currentTimeMillis() + 60_000
        def cv = new CompressedValue()
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_NUM_INT
        cv.compressedData = ByteBuffer.allocate(4).putInt(100).array()
        cv.setExpireAt(expireAt)
        inMemoryGetSet.put(slot, 'a', 0, cv)
        def reply = dGroup.execute('decr a')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 99
        and: 'the ttl of the key is preserved'
        inMemoryGetSet.getBuf(slot, 'a', 0, 0L).cv().getExpireAt() == expireAt

        when: 'decr a key without a ttl'
        inMemoryGetSet.remove(slot, 'a')
        cv.setExpireAt(CompressedValue.NO_EXPIRE)
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = dGroup.execute('decr a')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 99
        and:
        inMemoryGetSet.getBuf(slot, 'a', 0, 0L).cv().getExpireAt() == CompressedValue.NO_EXPIRE

        when: 'decr a key with a double value'
        def doubleCv = new CompressedValue()
        doubleCv.dictSeqOrSpType = CompressedValue.SP_TYPE_NUM_DOUBLE
        doubleCv.compressedData = ByteBuffer.allocate(8).putDouble(1.5).array()
        inMemoryGetSet.put(slot, 'a', 0, doubleCv)
        reply = dGroup.execute('decr a')
        then: 'a double value is not an integer'
        reply == ErrorReply.INVALID_INTEGER
        and: 'the value is not changed'
        inMemoryGetSet.getBuf(slot, 'a', 0, 0L).cv().dictSeqOrSpType == CompressedValue.SP_TYPE_NUM_DOUBLE
        inMemoryGetSet.getBuf(slot, 'a', 0, 0L).cv().numberValue().doubleValue() == 1.5d

        when: 'decr a key with an infinity value'
        doubleCv.compressedData = ByteBuffer.allocate(8).putDouble(Double.POSITIVE_INFINITY).array()
        inMemoryGetSet.put(slot, 'a', 0, doubleCv)
        reply = dGroup.execute('decr a')
        then:
        reply == ErrorReply.INVALID_INTEGER
        and: 'the value is not changed'
        inMemoryGetSet.getBuf(slot, 'a', 0, 0L).cv().numberValue().doubleValue() == Double.POSITIVE_INFINITY

        when: 'decr a key with the min long value'
        def longCv = new CompressedValue()
        longCv.dictSeqOrSpType = CompressedValue.SP_TYPE_NUM_LONG
        longCv.compressedData = ByteBuffer.allocate(8).putLong(Long.MIN_VALUE).array()
        inMemoryGetSet.put(slot, 'a', 0, longCv)
        reply = dGroup.execute('decr a')
        then: 'the overflow is reported, the value is not wrapped'
        reply == ErrorReply.INCR_DECR_OVERFLOW
        and: 'the value is not changed'
        inMemoryGetSet.getBuf(slot, 'a', 0, 0L).cv().numberValue().longValue() == Long.MIN_VALUE
    }

    def 'test decrbyfloat'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def dGroup = new DGroup(null, null, null)
        dGroup.byPassGetSet = inMemoryGetSet
        dGroup.from(BaseCommand.mockAGroup())

        when: 'decrbyfloat with a zero delta'
        def cv = new CompressedValue()
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_NUM_DOUBLE
        cv.compressedData = ByteBuffer.allocate(8).putDouble(10.5d).array()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        def reply = dGroup.execute('decrbyfloat a 0')
        then: 'the float path is used, the value is not truncated'
        reply instanceof DoubleReply
        (reply as DoubleReply).doubleValue() == 10.5d
        and: 'the value is still a double'
        inMemoryGetSet.getBuf(slot, 'a', 0, 0L).cv().dictSeqOrSpType == CompressedValue.SP_TYPE_NUM_DOUBLE
        inMemoryGetSet.getBuf(slot, 'a', 0, 0L).cv().numberValue().doubleValue() == 10.5d

        when: 'decrbyfloat with a not zero delta'
        reply = dGroup.execute('decrbyfloat a 0.1')
        then:
        reply instanceof DoubleReply
        (reply as DoubleReply).doubleValue() == 10.4d

        when: 'decrbyfloat with a not finite delta'
        reply = dGroup.execute('decrbyfloat a 1e400')
        then:
        reply == ErrorReply.INVALID_FLOAT

        when:
        reply = dGroup.execute('decrbyfloat a NaN')
        then:
        reply == ErrorReply.INVALID_FLOAT

        when:
        reply = dGroup.execute('decrbyfloat a Infinity')
        then:
        reply == ErrorReply.INVALID_FLOAT

        when: 'decrbyfloat a key with a not finite value'
        cv.compressedData = ByteBuffer.allocate(8).putDouble(Double.POSITIVE_INFINITY).array()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = dGroup.execute('decrbyfloat a 1')
        then:
        reply == ErrorReply.INVALID_FLOAT
        and: 'the value is not changed'
        inMemoryGetSet.getBuf(slot, 'a', 0, 0L).cv().numberValue().doubleValue() == Double.POSITIVE_INFINITY
    }

    def 'test decrby'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def dGroup = new DGroup(null, null, null)
        dGroup.byPassGetSet = inMemoryGetSet
        dGroup.from(BaseCommand.mockAGroup())

        when: 'decrby with an int64 delta'
        def cv = new CompressedValue()
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_NUM_LONG
        cv.compressedData = ByteBuffer.allocate(8).putLong(10L).array()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        def reply = dGroup.execute('decrby a 3000000000')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == -2999999990L

        when: 'decrby with a not integer delta'
        reply = dGroup.execute('decrby a abc')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when: 'decrby with a negative delta on the max long value'
        cv.compressedData = ByteBuffer.allocate(8).putLong(Long.MAX_VALUE).array()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = dGroup.execute('decrby a -1')
        then: 'the overflow is reported, the value is not wrapped'
        reply == ErrorReply.INCR_DECR_OVERFLOW
        and: 'the value is not changed'
        inMemoryGetSet.getBuf(slot, 'a', 0, 0L).cv().numberValue().longValue() == Long.MAX_VALUE
    }

    def 'test decr by'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def dGroup = new DGroup(null, null, null)
        dGroup.byPassGetSet = inMemoryGetSet
        dGroup.from(BaseCommand.mockAGroup())

        when:
        def cv = new CompressedValue()
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_NUM_BYTE
        // 0
        cv.compressedData = new byte[1]
        inMemoryGetSet.put(slot, 'a', 0, cv)
        def reply = dGroup.execute('decrby a 1')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == -1

        when:
        reply = dGroup.execute('decrby >key 1')
        then:
        reply == ErrorReply.KEY_TOO_LONG

        when:
        inMemoryGetSet.remove(slot, 'a')
        reply = dGroup.execute('decrby a 1')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == -1

        when:
        cv.dictSeqOrSpType = Dict.SELF_ZSTD_DICT_SEQ
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = dGroup.execute('decrby a 1')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_SHORT_STRING
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = dGroup.execute('decrby a 1')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        cv.compressedData = '1234'.bytes
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = dGroup.execute('decrby a 1')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1233

        when:
        // float
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_NUM_DOUBLE
        def doubleBytes = new byte[8]
        ByteBuffer.wrap(doubleBytes).putDouble(1.1)
        cv.compressedData = doubleBytes
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = dGroup.execute('decrbyfloat a 1')
        then:
        reply instanceof DoubleReply
        (reply as DoubleReply).doubleValue() == 0.1d

        when:
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_SHORT_STRING
        cv.compressedData = '1.1'.bytes
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = dGroup.execute('decrbyfloat a 1')
        then:
        reply instanceof DoubleReply
        (reply as DoubleReply).doubleValue() == 0.1d
    }

    def 'test dump'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def dGroup = new DGroup(null, null, null)
        dGroup.byPassGetSet = inMemoryGetSet
        dGroup.from(BaseCommand.mockAGroup())

        when:
        def reply = dGroup.execute('dump a')
        then:
        reply == NilReply.INSTANCE

        when:
        def cv = new CompressedValue()
        cv.compressedData = 'abc'.bytes
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = dGroup.execute('dump a')
        then:
        reply instanceof BulkReply

        when:
        // set
        def rhk = new RedisHashKeys()
        rhk.add('member0')
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_SET
        cv.compressedData = rhk.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = dGroup.execute('dump a')
        then:
        reply instanceof BulkReply

        when:
        // empty set
        rhk.remove('member0')
        cv.compressedData = rhk.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = dGroup.execute('dump a')
        then:
        reply == NilReply.INSTANCE

        when:
        // hash
        LocalPersist.instance.hashSaveMemberTogether = true
        def rhh = new RedisHH()
        rhh.put('field0', 'value0'.bytes)
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_HH
        cv.compressedData = rhh.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = dGroup.execute('dump a')
        then:
        reply instanceof BulkReply

        when:
        // empty hash
        rhh.remove('field0')
        cv.compressedData = rhh.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = dGroup.execute('dump a')
        then:
        reply == NilReply.INSTANCE

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        var rhk1 = new RedisHashKeys()
        rhk1.add('field0')
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_HASH
        cv.compressedData = rhk1.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        def cv1 = new CompressedValue()
        cv1.compressedData = 'abc'.bytes
        inMemoryGetSet.put(slot, RedisHashKeys.fieldKey('a', 'field0'), 0, cv1)
        reply = dGroup.execute('dump a')
        then:
        reply instanceof BulkReply

        when:
        // empty hash
        rhk1.remove('field0')
        cv.compressedData = rhk1.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = dGroup.execute('dump a')
        then:
        reply == NilReply.INSTANCE

        when:
        // list
        def rl = new RedisList()
        rl.addLast('value0'.bytes)
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_LIST
        cv.compressedData = rl.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = dGroup.execute('dump a')
        then:
        reply instanceof BulkReply

        when:
        // empty list
        rl.removeFirst()
        cv.compressedData = rl.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = dGroup.execute('dump a')
        then:
        reply == NilReply.INSTANCE

        when:
        // zset
        def rz = new RedisZSet()
        rz.add(0.1, 'member0')
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_ZSET
        cv.compressedData = rz.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = dGroup.execute('dump a')
        then:
        reply instanceof BulkReply

        when:
        // empty zset
        rz.remove('member0')
        cv.compressedData = rz.encode()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = dGroup.execute('dump a')
        then:
        reply == NilReply.INSTANCE

        when:
        // stream
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_STREAM
        cv.compressedData = new byte[0]
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = dGroup.execute('dump a')
        then:
        reply == ErrorReply.DUMP_TYPE_NOT_SUPPORT

        when:
        reply = dGroup.execute('dump >key')
        then:
        reply == ErrorReply.KEY_TOO_LONG

        when: 'dump a string that is not a canonical integer'
        // the expected bytes are the same as redis 7.2.11 dump output
        def stringCv = new CompressedValue()
        stringCv.dictSeqOrSpType = CompressedValue.SP_TYPE_SHORT_STRING
        stringCv.compressedData = '0123'.bytes
        inMemoryGetSet.put(slot, 'a', 0, stringCv)
        reply = dGroup.execute('dump a')
        then: 'the string is dumped as a raw string, not as an integer'
        reply instanceof BulkReply
        (reply as BulkReply).asString() == new String('0004303132330b00633bb1e163a48dab'.decodeHex())

        when:
        stringCv.compressedData = '007'.bytes
        inMemoryGetSet.put(slot, 'a', 0, stringCv)
        reply = dGroup.execute('dump a')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString() == new String('00033030370b001b875f08b1f65350'.decodeHex())

        when:
        stringCv.compressedData = '+123'.bytes
        inMemoryGetSet.put(slot, 'a', 0, stringCv)
        reply = dGroup.execute('dump a')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString() == new String('00042b3132330b004c29d361e52083db'.decodeHex())

        when:
        stringCv.compressedData = '-0'.bytes
        inMemoryGetSet.put(slot, 'a', 0, stringCv)
        reply = dGroup.execute('dump a')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString() == new String('00022d300b00bc9ea2aa2b4fb945'.decodeHex())

        when: 'dump a string that is a canonical integer'
        stringCv.compressedData = '-5'.bytes
        inMemoryGetSet.put(slot, 'a', 0, stringCv)
        reply = dGroup.execute('dump a')
        then: 'the integer encoding is used'
        reply instanceof BulkReply
        (reply as BulkReply).asString() == new String('00c0fb0b00201b7b872ab9d6e1'.decodeHex())

        when:
        stringCv.compressedData = '0'.bytes
        inMemoryGetSet.put(slot, 'a', 0, stringCv)
        reply = dGroup.execute('dump a')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString() == new String('00c0000b00f19f1a0b05cfea81'.decodeHex())

        when:
        stringCv.compressedData = new byte[0]
        inMemoryGetSet.put(slot, 'a', 0, stringCv)
        reply = dGroup.execute('dump a')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString() == new String('00000b003444e133f2e04b53'.decodeHex())

        when:
        stringCv.compressedData = '-'.bytes
        inMemoryGetSet.put(slot, 'a', 0, stringCv)
        reply = dGroup.execute('dump a')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString() == new String('00012d0b00c7118ce794402b1d'.decodeHex())

        when:
        stringCv.compressedData = '1a'.bytes
        inMemoryGetSet.put(slot, 'a', 0, stringCv)
        reply = dGroup.execute('dump a')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString() == new String('000231610b0074404f6b25f34fbc'.decodeHex())

        when: 'dump an integer that does not fit in one byte'
        stringCv.compressedData = '300'.bytes
        inMemoryGetSet.put(slot, 'a', 0, stringCv)
        reply = dGroup.execute('dump a')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString() == new String('00c12c010b00fc9ddc81981db599'.decodeHex())

        when: 'dump an integer that does not fit in two bytes'
        stringCv.compressedData = '70000'.bytes
        inMemoryGetSet.put(slot, 'a', 0, stringCv)
        reply = dGroup.execute('dump a')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString() == new String('00c2701101000b00687bb58d68af7c2c'.decodeHex())
    }

    def 'test d group runs on two bound workers'() {
        given: 'a fresh 2-worker harness'
        def harness = new MultiWorkerTestHarness(2, (short) 4)
        def localPersist = LocalPersist.instance
        harness.assertEverySlotBound()
        def k0 = harness.keyForWorker(0, 'ddel')
        def k1 = harness.keyForWorker(1, 'ddel')
        harness.seedString(k0, 'v0')
        harness.seedString(k1, 'v1')
        def dGroup = new DGroup(null, null, null)
        dGroup.from(BaseCommand.mockAGroup((byte) 0, (byte) 2, (short) 4))

        when: 'del removes one key owned by each worker, so one removal crosses a worker'
        dGroup.crossRequestWorker = true
        def before = MultiWorkerTestHarness.handoffCount()
        def reply = MultiWorkerTestHarness.awaitReply(
                harness.runOnWorker(0) { dGroup.execute("del ${k0} ${k1}") })

        then: 'the reply type and value are exact'
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 2L

        and: 'a cross-slot SlotHub hand-off really was dispatched'
        MultiWorkerTestHarness.handoffCount() > before

        and: 'both keys are gone on their own owners'
        harness.readStringOnOwner(k0) == null
        harness.readStringOnOwner(k1) == null

        and: 'the two slot owners are on pairwise distinct threads'
        harness.owners.collect { it.ownerThreadId() }.toSet().size() == 2

        cleanup:
        harness.stop()
    }
}
