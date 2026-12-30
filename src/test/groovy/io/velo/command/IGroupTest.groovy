package io.velo.command

import java.util.concurrent.CompletionException

import com.fasterxml.jackson.databind.ObjectMapper
import org.rocksdb.Options
import org.rocksdb.RocksDB
import org.rocksdb.WriteBatch
import org.rocksdb.WriteOptions
import spock.lang.Specification

import io.velo.BaseCommand
import io.velo.CompressedValue
import io.velo.DictMap
import io.velo.MultiWorkerServer
import io.velo.MultiWorkerTestHarness
import io.velo.ShardOwner
import io.velo.SocketInspector
import io.velo.Utils
import io.velo.dyn.CachedGroovyClassLoader
import io.velo.mock.InMemoryGetSet
import io.velo.persist.Consts
import io.velo.persist.LocalPersist
import io.velo.persist.LocalPersistTest
import io.velo.rdb.RDBParser
import io.velo.reply.AsyncReply
import io.velo.reply.BulkReply
import io.velo.reply.CommandResult
import io.velo.reply.DoubleReply
import io.velo.reply.ErrorReply
import io.velo.reply.IntegerReply
import io.velo.reply.MultiBulkReply
import io.velo.type.RedisHashKeys

class IGroupTest extends Specification {
    final short slot = 0
    def _IGroup = new IGroup(null, null, null)

    def 'test parse slot'() {
        given:
        def data2 = new byte[2][]
        data2[1] = 'a'.bytes
        int slotNumber = 128

        expect:
        _IGroup.parseSlots(cmd, data2, slotNumber).size() == expectedSize

        where:
        cmd            | expectedSize
        'incr'         | 1
        'incrby'       | 1
        'incrbyfloat'  | 1
        'ixxx'         | 0
    }

    def 'test parse slot - insufficient data'() {
        given:
        def data1 = new byte[1][]
        int slotNumber = 128

        expect:
        _IGroup.parseSlots('incrby', data1, slotNumber).size() == 0
    }

    def 'test handle - format errors'() {
        given:
        def iGroup = new IGroup(null, null, null)
        iGroup.from(BaseCommand.mockAGroup())

        expect:
        iGroup.execute(input) == expected

        where:
        input         | expected
        'incr'        | ErrorReply.FORMAT
        'incrby'      | ErrorReply.FORMAT
        'incrbyfloat' | ErrorReply.FORMAT
        'ingest'      | ErrorReply.FORMAT
        'ingest_sst'  | ErrorReply.FORMAT
        'zzz'         | ErrorReply.UNKNOWN_COMMAND('zzz')
    }

    def 'test handle - incrby incrbyfloat info'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()
        def iGroup = new IGroup(null, null, null)
        iGroup.byPassGetSet = inMemoryGetSet
        iGroup.from(BaseCommand.mockAGroup())

        def loader = CachedGroovyClassLoader.instance
        def classpath = Utils.projectPath('/dyn/src')
        loader.init(GroovyClassLoader.getClass().classLoader, classpath, null)

        when:
        def data33 = new byte[3][]
        data33[1] = 'a'.bytes
        data33[2] = '1'.bytes
        iGroup.cmd = 'incrby'
        iGroup.data = data33
        iGroup.slotWithKeyHashListParsed = _IGroup.parseSlots('incrby', data33, iGroup.slotNumber)
        def reply = iGroup.handle()
        then:
        reply instanceof IntegerReply

        when:
        iGroup.cmd = 'incrbyfloat'
        reply = iGroup.handle()
        then:
        reply instanceof DoubleReply

        when:
        def data3 = new byte[3][]
        iGroup.cmd = 'info'
        iGroup.data = data3
        reply = iGroup.handle()
        then:
        reply instanceof BulkReply
    }

    def 'test handle2'() {
        given:
        def data2 = new byte[2][]
        data2[1] = 'a'.bytes

        def inMemoryGetSet = new InMemoryGetSet()

        def iGroup = new IGroup('incr', data2, null)
        iGroup.byPassGetSet = inMemoryGetSet
        iGroup.from(BaseCommand.mockAGroup())

        when:
        iGroup.slotWithKeyHashListParsed = _IGroup.parseSlots('incr', data2, iGroup.slotNumber)
        inMemoryGetSet.remove(slot, RedisHashKeys.keysKey('a'))
        def reply = iGroup.handle()
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1

        when:
        def data3 = new byte[3][]
        data3[1] = 'a'.bytes
        data3[2] = '1'.bytes
        iGroup.data = data3
        iGroup.cmd = 'incrby'
        reply = iGroup.handle()
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 2

        when:
        data3[2] = 'a'.bytes
        reply = iGroup.handle()
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        iGroup.cmd = 'incrbyfloat'
        reply = iGroup.handle()
        then:
        reply == ErrorReply.INVALID_FLOAT
    }

    def 'test incr'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()
        def iGroup = new IGroup(null, null, null)
        iGroup.byPassGetSet = inMemoryGetSet
        iGroup.from(BaseCommand.mockAGroup())

        when: 'incr a key with the max long value'
        def cv = new CompressedValue()
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_NUM_LONG
        cv.compressedData = java.nio.ByteBuffer.allocate(8).putLong(Long.MAX_VALUE).array()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        def reply = iGroup.execute('incr a')
        then: 'the overflow is reported, the value is not wrapped'
        reply == ErrorReply.INCR_DECR_OVERFLOW
        and: 'the value is not changed'
        inMemoryGetSet.getBuf(slot, 'a', 0, 0L).cv().numberValue().longValue() == Long.MAX_VALUE
    }

    def 'test incrby'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()
        def iGroup = new IGroup(null, null, null)
        iGroup.byPassGetSet = inMemoryGetSet
        iGroup.from(BaseCommand.mockAGroup())

        when: 'incrby with an int64 delta'
        def cv = new CompressedValue()
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_NUM_LONG
        cv.compressedData = java.nio.ByteBuffer.allocate(8).putLong(10L).array()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        def reply = iGroup.execute('incrby a 3000000000')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 3000000010L

        when: 'incrby with a not integer delta'
        reply = iGroup.execute('incrby a abc')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when: 'incrby on a double value key'
        def cvDouble = new CompressedValue()
        cvDouble.dictSeqOrSpType = CompressedValue.SP_TYPE_NUM_DOUBLE
        cvDouble.compressedData = java.nio.ByteBuffer.allocate(8).putDouble(1.5d).array()
        inMemoryGetSet.put(slot, 'dbl', 0, cvDouble)
        reply = iGroup.execute('incrby dbl 1')
        then:
        reply == ErrorReply.INVALID_INTEGER
        and: 'the double value is not changed'
        inMemoryGetSet.getBuf(slot, 'dbl', 0, 0L).cv().numberValue().doubleValue() == 1.5d

        when: 'incrby with a zero delta'
        reply = iGroup.execute('incrby a 0')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 3000000010L

        when: 'incrby with the Long.MIN_VALUE delta on zero, the negation in the old path wrapped'
        def cvZero = new CompressedValue()
        cvZero.dictSeqOrSpType = CompressedValue.SP_TYPE_NUM_LONG
        cvZero.compressedData = java.nio.ByteBuffer.allocate(8).putLong(0L).array()
        inMemoryGetSet.put(slot, 'lm', 0, cvZero)
        reply = iGroup.execute('incrby lm -9223372036854775808')
        then: 'redis replies the representable result, no false overflow'
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == Long.MIN_VALUE
        inMemoryGetSet.getBuf(slot, 'lm', 0, 0L).cv().numberValue().longValue() == Long.MIN_VALUE

        when: 'incrby with the Long.MIN_VALUE delta on a negative value'
        def cvNeg = new CompressedValue()
        cvNeg.dictSeqOrSpType = CompressedValue.SP_TYPE_NUM_LONG
        cvNeg.compressedData = java.nio.ByteBuffer.allocate(8).putLong(-5L).array()
        inMemoryGetSet.put(slot, 'lneg', 0, cvNeg)
        reply = iGroup.execute('incrby lneg -9223372036854775808')
        then: 'overflow is reported like redis, the stored value is not wrapped'
        reply == ErrorReply.INCR_DECR_OVERFLOW
        inMemoryGetSet.getBuf(slot, 'lneg', 0, 0L).cv().numberValue().longValue() == -5L

        when: 'control, a negative delta that underflows is still rejected'
        reply = iGroup.execute('incrby lneg -9223372036854775807')
        then:
        reply == ErrorReply.INCR_DECR_OVERFLOW
        inMemoryGetSet.getBuf(slot, 'lneg', 0, 0L).cv().numberValue().longValue() == -5L

        when: 'java-only integer literals are rejected like redis string2ll'
        reply = iGroup.execute('incrby s1 +5')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        reply = iGroup.execute('incrby s1 05')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        reply = iGroup.execute('incrby s1 -0')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        reply = iGroup.execute('incrby s1 1.0')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when: 'redis canonical integers still work'
        reply = iGroup.execute('incrby s1 0')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 0L

        when:
        reply = iGroup.execute('incrby s1 -5')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == -5L
    }

    def 'test incrbyfloat'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()
        def iGroup = new IGroup(null, null, null)
        iGroup.byPassGetSet = inMemoryGetSet
        iGroup.from(BaseCommand.mockAGroup())

        when: 'incrbyfloat with a zero delta'
        def cv = new CompressedValue()
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_NUM_DOUBLE
        cv.compressedData = java.nio.ByteBuffer.allocate(8).putDouble(10.5d).array()
        inMemoryGetSet.put(slot, 'a', 0, cv)
        def reply = iGroup.execute('incrbyfloat a 0')
        then: 'the float path is used, the value is not truncated'
        reply instanceof DoubleReply
        (reply as DoubleReply).doubleValue() == 10.5d
        and: 'the value is still a double'
        inMemoryGetSet.getBuf(slot, 'a', 0, 0L).cv().dictSeqOrSpType == CompressedValue.SP_TYPE_NUM_DOUBLE
        inMemoryGetSet.getBuf(slot, 'a', 0, 0L).cv().numberValue().doubleValue() == 10.5d

        when: 'incrbyfloat on an empty key with a sub-cent delta, three times'
        def smallReply = iGroup.execute('incrbyfloat b 0.001')
        then: 'the reply is not quantized to a fixed decimal scale, like redis 0.001'
        smallReply instanceof DoubleReply
        new String((smallReply as DoubleReply).buffer().asArray()) == "\$5\r\n0.001\r\n"

        when:
        smallReply = iGroup.execute('incrbyfloat b 0.001')
        then:
        new String((smallReply as DoubleReply).buffer().asArray()) == "\$5\r\n0.002\r\n"

        when:
        smallReply = iGroup.execute('incrbyfloat b 0.001')
        then:
        new String((smallReply as DoubleReply).buffer().asArray()) == "\$5\r\n0.003\r\n"
        and: 'the stored value keeps the precision, the increment is not lost'
        inMemoryGetSet.getBuf(slot, 'b', 0, 0L).cv().numberValue().doubleValue() == 0.003d

        when: 'incrbyfloat strips trailing zeros like redis does'
        reply = iGroup.execute('incrbyfloat a 0.1')
        then:
        reply instanceof DoubleReply
        new String((reply as DoubleReply).buffer().asArray()) == "\$4\r\n10.6\r\n"

        when: 'incrbyfloat with an exponent literal, the reply is plain'
        smallReply = iGroup.execute('incrbyfloat c 1e3')
        then:
        smallReply instanceof DoubleReply
        new String((smallReply as DoubleReply).buffer().asArray()) == "\$4\r\n1000\r\n"

        when: 'java-only float literals are rejected like redis string2ld'
        reply = iGroup.execute('incrbyfloat d1 1.5d')
        then:
        reply == ErrorReply.INVALID_FLOAT

        when:
        def dataSpace = new byte[3][]
        dataSpace[1] = 'd2'.bytes
        dataSpace[2] = ' 1.5 '.bytes
        iGroup.cmd = 'incrbyfloat'
        iGroup.data = dataSpace
        iGroup.slotWithKeyHashListParsed = _IGroup.parseSlots('incrbyfloat', dataSpace, iGroup.slotNumber)
        reply = iGroup.handle()
        then:
        reply == ErrorReply.INVALID_FLOAT

        when: 'strtold-shaped literals redis accepts must stay accepted'
        dataSpace[2] = '+1.5'.bytes
        iGroup.slotWithKeyHashListParsed = _IGroup.parseSlots('incrbyfloat', dataSpace, iGroup.slotNumber)
        reply = iGroup.handle()
        then:
        reply instanceof DoubleReply

        when:
        dataSpace[2] = '.5'.bytes
        iGroup.slotWithKeyHashListParsed = _IGroup.parseSlots('incrbyfloat', dataSpace, iGroup.slotNumber)
        reply = iGroup.handle()
        then:
        reply instanceof DoubleReply

        when:
        dataSpace[2] = '05'.bytes
        iGroup.slotWithKeyHashListParsed = _IGroup.parseSlots('incrbyfloat', dataSpace, iGroup.slotNumber)
        reply = iGroup.handle()
        then:
        reply instanceof DoubleReply

        when:
        dataSpace[2] = '-0'.bytes
        iGroup.slotWithKeyHashListParsed = _IGroup.parseSlots('incrbyfloat', dataSpace, iGroup.slotNumber)
        reply = iGroup.handle()
        then:
        reply instanceof DoubleReply
    }

    private static List<String> infoHeaders(CommandResult reply) {
        if (reply instanceof AsyncReply) {
            reply = (reply as AsyncReply).future.join()
        }
        if (reply instanceof BulkReply) {
            return (reply as BulkReply).asString().readLines().findAll { it.startsWith('#') }
        }
        return []
    }

    private static Throwable asyncException(AsyncReply reply) {
        try {
            reply.future.join()
            return null
        } catch (CompletionException e) {
            return e.cause
        }
    }

    def 'test info'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()
        def iGroup = new IGroup(null, null, null)
        iGroup.byPassGetSet = inMemoryGetSet
        iGroup.from(BaseCommand.mockAGroup())

        def loader = CachedGroovyClassLoader.instance
        def classpath = Utils.projectPath('/dyn/src')
        loader.init(GroovyClassLoader.getClass().classLoader, classpath, null)

        and:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        MultiWorkerServer.STATIC_GLOBAL_V.socketInspector = new SocketInspector()

        when: 'a lowercase section name'
        def reply = iGroup.execute('info server')
        then:
        reply instanceof BulkReply
        infoHeaders(reply) == ['# Server']

        when: 'redis matches section names case-insensitively'
        reply = iGroup.execute('info SERVER')
        then:
        reply instanceof BulkReply
        infoHeaders(reply) == ['# Server']

        when:
        reply = iGroup.execute('info MEMORY')
        then:
        infoHeaders(reply) == ['# Memory']

        when: 'the keyspace section is matched case-insensitively too'
        reply = iGroup.execute('info KEYSPACE')
        then:
        infoHeaders(reply) == ['# Keyspace']

        when: 'multi-argument sections are matched case-insensitively'
        reply = iGroup.execute('info SERVER KEYSPACE')
        then:
        infoHeaders(reply) == ['# Server', '# Keyspace']

        when: 'no argument returns all sections including keyspace'
        reply = iGroup.execute('info')
        then:
        infoHeaders(reply) == ['# Server', '# Clients', '# Memory', '# Replication', '# CPU', '# Cluster', '# Keyspace']

        when: 'an unknown section returns an empty reply like redis 7.2'
        reply = iGroup.execute('info foo')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString() == ''

        when: 'all returns every section including keyspace'
        reply = iGroup.execute('info all')
        then:
        infoHeaders(reply) == ['# Server', '# Clients', '# Memory', '# Replication', '# CPU', '# Cluster', '# Keyspace']

        when: 'everything matches all'
        reply = iGroup.execute('info everything')
        then:
        infoHeaders(reply) == ['# Server', '# Clients', '# Memory', '# Replication', '# CPU', '# Cluster', '# Keyspace']

        when: 'default returns the default set'
        reply = iGroup.execute('info default')
        then:
        infoHeaders(reply) == ['# Server', '# Clients', '# Memory', '# Replication', '# CPU', '# Cluster', '# Keyspace']

        when: 'an unknown name in a multi-section request is ignored like redis'
        reply = iGroup.execute('info server foo')
        then:
        infoHeaders(reply) == ['# Server']

        when: 'only unknown names produce an empty reply'
        reply = iGroup.execute('info foo bar')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString() == ''

        when: 'all in a multi-section request expands to every section'
        reply = iGroup.execute('info cpu all')
        then:
        infoHeaders(reply) == ['# Server', '# Clients', '# Memory', '# Replication', '# CPU', '# Cluster', '# Keyspace']
    }

    def 'test redis literal helpers'() {
        expect: 'the integer rule is redis string2ll'
        _IGroup.isRedisFloatString('1.5'.bytes)
        !_IGroup.isRedisFloatString('1.5d'.bytes)
        !_IGroup.isRedisFloatString(' 1.5 '.bytes)
        _IGroup.isRedisFloatString('+1.5'.bytes)
        _IGroup.isRedisFloatString('.5'.bytes)
        _IGroup.isRedisFloatString('05'.bytes)
        _IGroup.isRedisFloatString('-0'.bytes)
        _IGroup.isRedisFloatString('1e3'.bytes)
        _IGroup.isRedisFloatString('1.5e-2'.bytes)
        !_IGroup.isRedisFloatString('0x10'.bytes)
        !_IGroup.isRedisFloatString(''.bytes)

        RDBParser.isRedisIntegerString('123'.bytes)
        RDBParser.isRedisIntegerString('-123'.bytes)
        RDBParser.isRedisIntegerString('0'.bytes)
        !RDBParser.isRedisIntegerString('+5'.bytes)
        !RDBParser.isRedisIntegerString('05'.bytes)
        !RDBParser.isRedisIntegerString('-0'.bytes)
        !RDBParser.isRedisIntegerString('1.0'.bytes)
        !RDBParser.isRedisIntegerString(''.bytes)
    }

    def 'test ingest'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def iGroup = new IGroup('ingest', null, null)
        iGroup.byPassGetSet = inMemoryGetSet
        iGroup.from(BaseCommand.mockAGroup())

        and:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())

        and:
        def dir = new File(Consts.persistDir, 'ingest')
        dir.mkdirs()

        when:
        new File(dir, 'test.csv').withPrintWriter { w ->
            100.times {
                w.println("$it,aaa,bbb")
            }
        }
        def reply = iGroup.execute('ingest dir=/tmp/velo-data/test-persist/ingest file_pattern=test.csv file_format=csv ' +
                'key_field_index=0 key_prefix=test_ value_fields_indexes=0,1,2')
        then:
        reply instanceof AsyncReply
        (reply as AsyncReply).future.join() instanceof MultiBulkReply
        (((reply as AsyncReply).future.join() as MultiBulkReply).replies[0] as BulkReply).asString() == "slot: 0 put: 100 skip: 0"

        when:
        // not all fields
        reply = iGroup.execute('ingest dir=/tmp/velo-data/test-persist/ingest file_pattern=test.csv file_format=csv ' +
                'key_field_index=0 key_prefix=test_ value_fields_indexes=0,1')
        then:
        reply instanceof AsyncReply
        (reply as AsyncReply).future.join() instanceof MultiBulkReply
        (((reply as AsyncReply).future.join() as MultiBulkReply).replies[0] as BulkReply).asString() == "slot: 0 put: 100 skip: 0"

        when:
        // key index over size
        reply = iGroup.execute('ingest dir=/tmp/velo-data/test-persist/ingest file_pattern=test.csv file_format=csv ' +
                'key_field_index=3 key_prefix=test_ value_fields_indexes=0,1')
        then:
        reply instanceof AsyncReply
        (reply as AsyncReply).future.isCompletedExceptionally()

        when:
        // json format
        new File(dir, 'test.json').withPrintWriter { w ->
            def objectMapper = new ObjectMapper()
            100.times {
                def map = [:]
                map.name = 'name' + it
                map.age = 20
                map.address = 'address' + it

                w.println(objectMapper.writeValueAsString(map))
            }
        }
        reply = iGroup.execute('ingest dir=/tmp/velo-data/test-persist/ingest file_pattern=test.json file_format=json ' +
                'key_field=name key_prefix=test_ value_fields=name,age,address')
        then:
        reply instanceof AsyncReply
        (reply as AsyncReply).future.join() instanceof MultiBulkReply
        (((reply as AsyncReply).future.join() as MultiBulkReply).replies[0] as BulkReply).asString() == "slot: 0 put: 100 skip: 0"

        when:
        // not all fields
        reply = iGroup.execute('ingest dir=/tmp/velo-data/test-persist/ingest file_pattern=test.json file_format=json ' +
                'key_field=name key_prefix=test_ value_fields=name,age')
        then:
        reply instanceof AsyncReply
        (reply as AsyncReply).future.join() instanceof MultiBulkReply
        (((reply as AsyncReply).future.join() as MultiBulkReply).replies[0] as BulkReply).asString() == "slot: 0 put: 100 skip: 0"

        when:
        // json value_fields=* is the documented form and means all fields
        reply = iGroup.execute('ingest dir=/tmp/velo-data/test-persist/ingest file_pattern=test.json file_format=json ' +
                'key_field=name key_prefix=star_ value_fields=*')
        then:
        reply instanceof AsyncReply
        (((reply as AsyncReply).future.join() as MultiBulkReply).replies[0] as BulkReply).asString() == "slot: 0 put: 100 skip: 0"
        def starCv = inMemoryGetSet.getBuf(slot, 'star_name0', 0, 0).cv()
        new String(starCv.getCompressedData()) == '{"name":"name0","age":20,"address":"address0"}'

        when:
        // json count-equal but name-mismatched fields must project, not store the raw line
        reply = iGroup.execute('ingest dir=/tmp/velo-data/test-persist/ingest file_pattern=test.json file_format=json ' +
                'key_field=name key_prefix=cnt_ value_fields=x,y,z')
        then:
        reply instanceof AsyncReply
        (((reply as AsyncReply).future.join() as MultiBulkReply).replies[0] as BulkReply).asString() == "slot: 0 put: 100 skip: 0"
        def cntCv = inMemoryGetSet.getBuf(slot, 'cnt_name0', 0, 0).cv()
        new ObjectMapper().readValue(new String(cntCv.getCompressedData()), HashMap) == [x: null, y: null, z: null]

        when:
        // csv count-equal indexes in a different order must project in the requested order
        reply = iGroup.execute('ingest dir=/tmp/velo-data/test-persist/ingest file_pattern=test.csv file_format=csv ' +
                'key_field_index=0 key_prefix=ord_ value_fields_indexes=2,1,0')
        then:
        reply instanceof AsyncReply
        (((reply as AsyncReply).future.join() as MultiBulkReply).replies[0] as BulkReply).asString() == "slot: 0 put: 100 skip: 0"
        def ordCv = inMemoryGetSet.getBuf(slot, 'ord_0', 0, 0).cv()
        new String(ordCv.getCompressedData()) == 'bbb,aaa,0'

        when:
        // a negative value index is rejected before any write
        new File(dir, 'neg.csv').withPrintWriter { w ->
            w.println('1,aaa,bbb')
            w.println('2,ccc,ddd')
        }
        reply = iGroup.execute('ingest dir=/tmp/velo-data/test-persist/ingest file_pattern=neg.csv file_format=csv ' +
                'key_field_index=0 key_prefix=nv_ value_fields_indexes=-1,1')
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message.contains('value_fields_indexes')
        and: 'nothing was written'
        inMemoryGetSet.getBuf(slot, 'nv_1', 0, 0) == null

        when:
        // a negative key index is rejected before any write
        reply = iGroup.execute('ingest dir=/tmp/velo-data/test-persist/ingest file_pattern=neg.csv file_format=csv ' +
                'key_field_index=-1 key_prefix=nk_ value_fields_indexes=0,1')
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message.contains('key_field_index')
        inMemoryGetSet.getBuf(slot, 'nk_1', 0, 0) == null

        when:
        // an out-of-range value index is a descriptive per-line error, not a raw array index exception
        reply = iGroup.execute('ingest dir=/tmp/velo-data/test-persist/ingest file_pattern=neg.csv file_format=csv ' +
                'key_field_index=0 key_prefix=oo_ value_fields_indexes=0,1,5')
        then:
        reply instanceof AsyncReply
        def oobEx = asyncException(reply as AsyncReply)
        oobEx instanceof IllegalArgumentException
        oobEx.message.contains('value_fields_indexes')
        and: 'no row of the failing file was written'
        inMemoryGetSet.getBuf(slot, 'oo_1', 0, 0) == null

        when:
        // the documented glob form matches files like a shell glob
        new File(dir, 'globtest1.json').withPrintWriter { w ->
            w.println('{"name":"g1","age":1}')
        }
        reply = iGroup.execute('ingest dir=/tmp/velo-data/test-persist/ingest file_pattern=globtest*.json file_format=json ' +
                'key_field=name key_prefix=gg_ value_fields=*')
        then:
        reply instanceof AsyncReply
        (((reply as AsyncReply).future.join() as MultiBulkReply).replies[0] as BulkReply).asString() == "slot: 0 put: 1 skip: 0"
        new String(inMemoryGetSet.getBuf(slot, 'gg_g1', 0, 0).cv().getCompressedData()) == '{"name":"g1","age":1}'

        when:
        // an invalid pattern is a descriptive error, not a raw java exception leak
        reply = iGroup.execute('ingest dir=/tmp/velo-data/test-persist/ingest file_pattern=glob[.json file_format=json ' +
                'key_field=name key_prefix=xx_ value_fields=*')
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message.contains('file_pattern')

        when:
        // a pattern that matches nothing reports the pattern
        reply = iGroup.execute('ingest dir=/tmp/velo-data/test-persist/ingest file_pattern=zzz*.json file_format=json ' +
                'key_field=name key_prefix=xx_ value_fields=*')
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message.contains('not match any file')

        when:
        // one ingest over multiple files re-arms bulk load per file, all rows land
        reply = iGroup.execute('ingest dir=/tmp/velo-data/test-persist/ingest file_pattern=*.csv file_format=csv ' +
                'key_field_index=0 key_prefix=multi_ value_fields_indexes=0,1,2')
        then:
        reply instanceof AsyncReply
        (((reply as AsyncReply).future.join() as MultiBulkReply).replies[0] as BulkReply).asString() == "slot: 0 put: 102 skip: 0"
        inMemoryGetSet.getBuf(slot, 'multi_0', 0, 0) != null
        inMemoryGetSet.getBuf(slot, 'multi_1', 0, 0) != null

        when:
        // key field not exists
        reply = iGroup.execute('ingest dir=/tmp/velo-data/test-persist/ingest file_pattern=test.json file_format=json ' +
                'key_field=name1 key_prefix=test_ value_fields=name,age')
        then:
        reply instanceof AsyncReply
        (reply as AsyncReply).future.isCompletedExceptionally()

        when:
        def dictMap = DictMap.instance
        dictMap.initDictMap(Consts.testDir)
        ShardOwner.bindOnWorkerThread(new ShardOwner(0, null))
        // parquet format
        new File(dir, 'test.parquet').bytes = new File('src/test/groovy/sample.parquet').bytes
        new File(dir, 'test.schema').bytes = new File('src/test/groovy/sample.schema').bytes
        reply = iGroup.execute('ingest dir=/tmp/velo-data/test-persist/ingest file_pattern=test.parquet file_format=parquet ' +
                'key_field=id key_prefix=test_ value_fields=id,name,score,des schema_file=test.schema')
        then:
        reply instanceof AsyncReply
        (reply as AsyncReply).future.join() instanceof MultiBulkReply
        (((reply as AsyncReply).future.join() as MultiBulkReply).replies[0] as BulkReply).asString() == "slot: 0 put: 300 skip: 0"

        when:
        reply = iGroup.execute('ingest dir=/tmp/velo-data/test-persist/ingest file_pattern=test.parquet file_format=parquet ' +
                'key_field=id key_prefix=test_ value_fields=id,name,score schema_file=test.schema')
        then:
        reply instanceof AsyncReply
        (reply as AsyncReply).future.join() instanceof MultiBulkReply
        (((reply as AsyncReply).future.join() as MultiBulkReply).replies[0] as BulkReply).asString() == "slot: 0 put: 300 skip: 0"

        when:
        // dir not exists
        reply = iGroup.execute('ingest dir=/tmp/velo-data/test-persist/ingest2 file_pattern=test.json file_format=json ' +
                'key_field=name key_prefix=test_ value_fields=name,age')
        then:
        reply instanceof ErrorReply

        when:
        // file not exists
        reply = iGroup.execute('ingest dir=/tmp/velo-data/test-persist/ingest file_pattern=test2.json file_format=json ' +
                'key_field=name key_prefix=test_ value_fields=name,age')
        then:
        reply instanceof ErrorReply

        when:
        // schema file not exists
        reply = iGroup.execute('ingest dir=/tmp/velo-data/test-persist/ingest file_pattern=test.parquet file_format=parquet ' +
                'key_field=name key_prefix=test_ value_fields=name,age schema_file=test2.schema')
        then:
        reply instanceof ErrorReply

        when:
        // key field not exists
        reply = iGroup.execute('ingest dir=/tmp/velo-data/test-persist/ingest file_pattern=test.parquet file_format=parquet ' +
                'key_field=name1 key_prefix=test_ value_fields=name,age schema_file=test.schema')
        then:
        reply instanceof AsyncReply
        (reply as AsyncReply).future.isCompletedExceptionally()

        when:
        reply = iGroup.execute('ingest dir=/tmp/velo-data/test-persist/ingest file_pattern=test.csv file_format=csv ' +
                'key_field_index=a key_prefix=test_ value_fields_indexes=0,1,2')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        reply = iGroup.execute('ingest dir=/tmp/velo-data/test-persist/ingest file_pattern=test.csv file_format=csv ' +
                'key_field_index=0 key_prefix=test_ value_fields_indexes=0,1,a')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        // data length not match
        reply = iGroup.execute('ingest dir=/tmp/velo-data/test-persist/ingest file_pattern=test.parquet file_format=parquet ' +
                'key_field=name1 key_prefix=test_ value_fields=name,age')
        then:
        reply == ErrorReply.FORMAT

        when:
        reply = iGroup.execute('ingest dir=/tmp/velo-data/test-persist/ingest file_pattern=test.json file_format=json')
        then:
        reply == ErrorReply.FORMAT

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test ingest_sst'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def iGroup = new IGroup('ingest_sst', null, null)
        iGroup.byPassGetSet = inMemoryGetSet
        iGroup.from(BaseCommand.mockAGroup())

        and:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())

        and:
        def dir = new File(Consts.persistDir, 'ingest_sst')
        dir.mkdirs()

        and:
        // create sst files using rocks db jni
        def db = RocksDB.open(new Options().setCreateIfMissing(true), dir.absolutePath)
        def count = 10000
        println 'prepare sst key value data, count: ' + count
        def writeBatch = new WriteBatch()
        for (int i = 0; i < count; i++) {
            // value is uuid
            def value = UUID.randomUUID().toString()
            writeBatch.put(('key:' + i).bytes, value.bytes)
        }
        db.write(new WriteOptions(), writeBatch)
        db.close()
        println 'prepare sst key value data done'

        when:
        def reply = iGroup.execute('ingest_sst dir=' + dir.absolutePath)
        then:
        reply instanceof AsyncReply
        (reply as AsyncReply).future.join() instanceof MultiBulkReply
        (((reply as AsyncReply).future.join() as MultiBulkReply).replies[0] as BulkReply).asString() == "slot: 0 put: ${count} skip: 0"

        when:
        // dir not exists
        reply = iGroup.execute('ingest_sst dir=/tmp/xxx_x')
        then:
        reply instanceof ErrorReply

        when:
        // file not exists
        new File('/tmp/xxx_x').mkdirs()
        reply = iGroup.execute('ingest_sst dir=/tmp/xxx_x')
        then:
        reply instanceof ErrorReply

        when:
        // invalid rocks db file
        new File('/tmp/xxx_x/test.text').text = 'xxx'
        reply = iGroup.execute('ingest_sst dir=/tmp/xxx_x')
        then:
        reply instanceof ErrorReply

        when: 'a failing slot worker must not leak the rocks db handle'
        iGroup.byPassGetSet = new InMemoryGetSet() {
            @Override
            void put(short slot, String key, int bucketIndex, CompressedValue cv) {
                throw new RuntimeException('boom')
            }
        }
        reply = iGroup.execute('ingest_sst dir=' + dir.absolutePath)
        then:
        reply instanceof AsyncReply
        (reply as AsyncReply).future.isCompletedExceptionally()
        and: 'the dir can be reopened, the handle was closed on the failure path'
        def reopenedDb = RocksDB.open(new Options(), dir.absolutePath)
        reopenedDb != null

        cleanup:
        if (reopenedDb != null) {
            reopenedDb.close()
        }
        iGroup.byPassGetSet = inMemoryGetSet
        new File('/tmp/xxx_x').deleteDir()
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test i group runs on two bound workers'() {
        given: 'a fresh 2-worker harness'
        def harness = new MultiWorkerTestHarness(2, (short) 4)
        def localPersist = LocalPersist.instance
        harness.assertEverySlotBound()
        def iGroup = new IGroup(null, null, null)
        iGroup.from(BaseCommand.mockAGroup((byte) 0, (byte) 2, (short) 4))

        and: 'a csv whose two rows hash to slots owned by two different workers'
        def keyPrefix = 'ig'
        def k0 = harness.keyForWorker(0, keyPrefix)
        def k1 = harness.keyForWorker(1, keyPrefix)
        def s0 = BaseCommand.slot(k0, (short) 4).slot()
        def s1 = BaseCommand.slot(k1, (short) 4).slot()
        def dir = new File(Consts.persistDir, 'ingest-two-workers')
        dir.mkdirs()
        new File(dir, 'test.csv').withPrintWriter { w ->
            w.println("${k0.substring(keyPrefix.length())},v0")
            w.println("${k1.substring(keyPrefix.length())},v1")
        }

        when: 'ingest fans out over every initialized slot from worker 0 (IGroup ingest -> SlotHub.invokeAll)'
        def before = MultiWorkerTestHarness.handoffCount()
        def reply = MultiWorkerTestHarness.awaitReply(harness.runOnWorker(0) {
            iGroup.execute("ingest dir=${dir.absolutePath} file_pattern=test.csv file_format=csv " +
                    "key_field_index=0 key_prefix=${keyPrefix} value_fields_indexes=1")
        })

        then: 'the reply type and every per-slot put / skip count are exact'
        reply instanceof MultiBulkReply
        def replies = (reply as MultiBulkReply).getReplies()
        replies.length == 4
        (0..<4).every { int i ->
            int put = (i == s0 ? 1 : 0) + (i == s1 ? 1 : 0)
            (replies[i] as BulkReply).asString() == "slot: ${i} put: ${put} skip: ${2 - put}"
        }

        and: 'a cross-slot SlotHub hand-off really was dispatched'
        MultiWorkerTestHarness.handoffCount() > before

        and: 'both rows really landed on the worker that owns their key'
        harness.readStringOnOwner(k0) == 'v0'
        harness.readStringOnOwner(k1) == 'v1'

        and: 'the two slot owners are on pairwise distinct threads'
        harness.owners.collect { it.ownerThreadId() }.toSet().size() == 2

        cleanup:
        dir.deleteDir()
        harness.stop()
    }

    def 'test i group ingest sst runs on two bound workers'() {
        given: 'a fresh 2-worker harness'
        def harness = new MultiWorkerTestHarness(2, (short) 4)
        def localPersist = LocalPersist.instance
        harness.assertEverySlotBound()
        def iGroup = new IGroup(null, null, null)
        iGroup.from(BaseCommand.mockAGroup((byte) 0, (byte) 2, (short) 4))

        and: 'a rocks db sst directory whose two keys hash to slots owned by two different workers'
        def k0 = harness.keyForWorker(0, 'sst')
        def k1 = harness.keyForWorker(1, 'sst')
        def s0 = BaseCommand.slot(k0, (short) 4).slot()
        def s1 = BaseCommand.slot(k1, (short) 4).slot()
        def dir = new File(Consts.persistDir, 'ingest-sst-two-workers')
        dir.mkdirs()
        def db = RocksDB.open(new Options().setCreateIfMissing(true), dir.absolutePath)
        def writeBatch = new WriteBatch()
        writeBatch.put(k0.bytes, 'v0'.bytes)
        writeBatch.put(k1.bytes, 'v1'.bytes)
        db.write(new WriteOptions(), writeBatch)
        writeBatch.close()
        db.close()

        when: 'ingest_sst fans out over every initialized slot from worker 0 (IGroup ingest_sst -> SlotHub.invokeAll)'
        def before = MultiWorkerTestHarness.handoffCount()
        def reply = MultiWorkerTestHarness.awaitReply(harness.runOnWorker(0) {
            iGroup.execute("ingest_sst dir=${dir.absolutePath}")
        })

        then: 'the reply type and every per-slot put / skip count are exact'
        reply instanceof MultiBulkReply
        def replies = (reply as MultiBulkReply).getReplies()
        replies.length == 4
        (0..<4).every { int i ->
            int put = (i == s0 ? 1 : 0) + (i == s1 ? 1 : 0)
            (replies[i] as BulkReply).asString() == "slot: ${i} put: ${put} skip: ${2 - put}"
        }

        and: 'a cross-slot SlotHub hand-off really was dispatched'
        MultiWorkerTestHarness.handoffCount() > before

        and: 'both sst rows really landed on the worker that owns their key'
        harness.readStringOnOwner(k0) == 'v0'
        harness.readStringOnOwner(k1) == 'v1'

        and: 'the two slot owners are on pairwise distinct threads'
        harness.owners.collect { it.ownerThreadId() }.toSet().size() == 2

        cleanup:
        dir.deleteDir()
        harness.stop()
    }
}
