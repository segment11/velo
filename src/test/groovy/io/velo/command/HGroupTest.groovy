package io.velo.command

import java.util.concurrent.atomic.AtomicInteger

import spock.lang.Specification

import io.velo.BaseCommand
import io.velo.CompressedValue
import io.velo.Dict
import io.velo.MultiWorkerTestHarness
import io.velo.SocketInspectorTest
import io.velo.acl.AclUsers
import io.velo.acl.U
import io.velo.mock.InMemoryGetSet
import io.velo.persist.Consts
import io.velo.persist.LocalPersist
import io.velo.persist.LocalPersistTest
import io.velo.persist.Mock
import io.velo.persist.OneSlot
import io.velo.reply.BulkReply
import io.velo.reply.ErrorReply
import io.velo.reply.IntegerReply
import io.velo.reply.MultiBulkReply
import io.velo.reply.NilReply
import io.velo.reply.OKReply
import io.velo.type.RedisHH
import io.velo.type.RedisHashKeys

class HGroupTest extends Specification {
    def _HGroup = new HGroup(null, null, null)

    static List<String> cmdLines = '''
hdel
hexists
hget
hgetall
hgetdel
hgetex
hsetex
hincrby
hincrbyfloat
hkeys
hlen
hmget
hmset
hscan
hrandfield
hset
hsetnx
hstrlen
hvals
hexpire
hexpireat
hexpiretime
hpersist
hpexpire
hpexpireat
hpexpiretime
hpttl
httl
'''.readLines().collect { it.trim() }.findAll { it }

    /**
     * Puts a string value at the given key, so the hash commands see a key of another type.
     */
    private static void putStringKey(InMemoryGetSet inMemoryGetSet, short slot, String key) {
        def cv = Mock.prepareCompressedValueList(1)[0]
        cv.compressedData = 'hello'.bytes
        inMemoryGetSet.put(slot, key, 0, cv)
    }

    def 'test parse slot'() {
        given:
        def data2 = new byte[2][]
        int slotNumber = 128

        and:
        data2[1] = 'a'.bytes

        expect:
        cmdLines.every {
            def sList = _HGroup.parseSlots(it, data2, slotNumber)
            sList.size() == 1
        }

        when:
        def sList = _HGroup.parseSlots('hxxx', data2, slotNumber)
        then:
        sList.size() == 0

        when:
        def data1 = new byte[1][]
        then:
        cmdLines.every {
            def sList1 = _HGroup.parseSlots(it, data1, slotNumber)
            sList1.size() == 0
        }
    }

    def 'test handle - format errors'() {
        given:
        def hGroup = new HGroup(null, null, null)
        hGroup.from(BaseCommand.mockAGroup())

        expect:
        hGroup.execute(cmd) == ErrorReply.FORMAT

        where:
        cmd << cmdLines
    }

    def 'test handle - hello and zzz'() {
        given:
        def hGroup = new HGroup(null, null, null)
        hGroup.from(BaseCommand.mockAGroup())

        expect:
        hGroup.execute('hello 4') instanceof ErrorReply
        hGroup.execute('zzz') == ErrorReply.UNKNOWN_COMMAND('zzz')
    }

    final short slot = 0

    def 'test prefer use hh'() {
        given:
        def data3 = new byte[3][]
        data3[1] = 'a'.bytes
        data3[2] = 'field'.bytes

        def hGroup = new HGroup('hdel', data3, null)
        hGroup.from(BaseCommand.mockAGroup())

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        def keyBytes = 'a'.bytes
        then:
        !hGroup.isUseHH(keyBytes)

        when:
        LocalPersist.instance.hashSaveMemberTogether = true
        then:
        hGroup.isUseHH(keyBytes)

        when:
        keyBytes = (new String(RedisHH.PREFER_MEMBER_NOT_TOGETHER_KEY_PREFIX) + 'xxx').bytes
        then:
        !hGroup.isUseHH(keyBytes)

        when:
        keyBytes = '11111111111111'.bytes
        then:
        hGroup.isUseHH(keyBytes)
    }

    def 'test hdel'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def hGroup = new HGroup(null, null, null)
        hGroup.byPassGetSet = inMemoryGetSet
        hGroup.from(BaseCommand.mockAGroup())

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        inMemoryGetSet.remove(slot, RedisHashKeys.keysKey('a'))
        def reply = hGroup.execute('hdel a field')
        then:
        reply == IntegerReply.REPLY_0

        when:
        LocalPersist.instance.hashSaveMemberTogether = true
        inMemoryGetSet.remove(slot, 'a')
        reply = hGroup.execute('hdel a field')
        then:
        reply == IntegerReply.REPLY_0

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        def cvKeys = Mock.prepareCompressedValueList(1)[0]
        cvKeys.dictSeqOrSpType = CompressedValue.SP_TYPE_HASH
        def rhk = new RedisHashKeys()
        rhk.add('field')
        cvKeys.compressedData = rhk.encode()
        inMemoryGetSet.put(slot, RedisHashKeys.keysKey('a'), 0, cvKeys)
        reply = hGroup.execute('hdel a field')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1

        when:
        LocalPersist.instance.hashSaveMemberTogether = true
        def cvRhh = Mock.prepareCompressedValueList(1)[0]
        cvRhh.dictSeqOrSpType = CompressedValue.SP_TYPE_HH
        def rhh = new RedisHH()
        rhh.put('field', ' '.bytes)
        cvRhh.compressedData = rhh.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvRhh)
        reply = hGroup.execute('hdel a field')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        reply = hGroup.execute('hdel a field')
        then:
        reply == IntegerReply.REPLY_0

        when:
        LocalPersist.instance.hashSaveMemberTogether = true
        reply = hGroup.execute('hdel a field')
        then:
        reply == IntegerReply.REPLY_0

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        rhk.remove('field')
        100.times {
            rhk.add('field' + it)
        }
        cvKeys.compressedData = rhk.encode()
        inMemoryGetSet.put(slot, RedisHashKeys.keysKey('a'), 0, cvKeys)
        reply = hGroup.execute('hdel a field')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 0

        when:
        LocalPersist.instance.hashSaveMemberTogether = true
        rhh.remove('field')
        100.times {
            rhh.put('field' + it, ' '.bytes)
        }
        cvRhh.compressedData = rhh.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvRhh)
        reply = hGroup.execute('hdel a field')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 0

        when:
        reply = hGroup.execute('hdel >key field')
        then:
        reply == ErrorReply.KEY_TOO_LONG

        when:
        reply = hGroup.execute('hdel a >key')
        then:
        reply == ErrorReply.KEY_TOO_LONG
        // bug 78.8: the split layout stores the hash out of line, the type of the
        // main key must be checked, redis answers WRONGTYPE for another type
        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        putStringKey(inMemoryGetSet, slot, 'wrongTypeKey')
        reply = hGroup.execute('hdel wrongTypeKey field')
        then:
        reply == ErrorReply.WRONG_TYPE
    }

    def 'test hello'() {
        given:
        def socket = SocketInspectorTest.mockTcpSocket()

        def hGroup = new HGroup('hello', null, socket)

        and:
        def localPersist = LocalPersist.instance
        LocalPersistTest.prepareLocalPersist()
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())

        when:
        def reply = hGroup.execute('hello 2')
        then:
        reply instanceof MultiBulkReply

        when:
        reply = hGroup.execute('hello 3')
        then:
        reply instanceof MultiBulkReply

        when:
        reply = hGroup.execute('hello 4')
        then:
        reply == ErrorReply.NOPROTO
        (reply as ErrorReply).message == 'NOPROTO unsupported protocol version'
        reply.buffer().asArray() == '-NOPROTO unsupported protocol version\r\n'.bytes

        when:
        reply = hGroup.execute('hello 2 setname test')
        then:
        reply instanceof MultiBulkReply

        when:
        reply = hGroup.execute('hello 2 setname')
        then:
        reply == ErrorReply.SYNTAX

        when:
        def aclUsers = AclUsers.instance
        aclUsers.initForTest()
        reply = hGroup.execute('hello 2 auth user0 pass0')
        then:
        reply == ErrorReply.AUTH_FAILED

        when:
        aclUsers.upInsert('user0') { u ->
            u.on = false
            u.password = U.Password.NO_PASSWORD
        }
        reply = hGroup.execute('hello 2 auth user0 pass0')
        then:
        reply == ErrorReply.AUTH_FAILED

        when:
        aclUsers.upInsert('user0') { u ->
            u.on = true
            u.password = U.Password.plain('pass000')
        }
        reply = hGroup.execute('hello 2 auth user0 pass0')
        then:
        reply == ErrorReply.AUTH_FAILED

        when:
        aclUsers.upInsert('user0') { u ->
            u.on = true
            u.password = U.Password.plain('pass0')
        }
        reply = hGroup.execute('hello 2 auth user0 pass0')
        then:
        reply instanceof MultiBulkReply

        when:
        reply = hGroup.execute('hello 2 auth')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = hGroup.execute('hello')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 14

        cleanup:
        localPersist.cleanUp()
    }

    def 'test hexists'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def hGroup = new HGroup(null, null, null)
        hGroup.byPassGetSet = inMemoryGetSet
        hGroup.from(BaseCommand.mockAGroup())

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        inMemoryGetSet.remove(slot, RedisHashKeys.fieldKey('a', 'field'))
        def reply = hGroup.execute('hexists a field')
        then:
        reply == IntegerReply.REPLY_0

        when:
        LocalPersist.instance.hashSaveMemberTogether = true
        inMemoryGetSet.remove(slot, 'a')
        reply = hGroup.execute('hexists a field')
        then:
        reply == IntegerReply.REPLY_0

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        def cvField = Mock.prepareCompressedValueList(1)[0]
        inMemoryGetSet.put(slot, RedisHashKeys.fieldKey('a', 'field'), 0, cvField)
        reply = hGroup.execute('hexists a field')
        then:
        reply == IntegerReply.REPLY_1

        when:
        LocalPersist.instance.hashSaveMemberTogether = true
        def cvRhh = Mock.prepareCompressedValueList(1)[0]
        cvRhh.dictSeqOrSpType = CompressedValue.SP_TYPE_HH
        def rhh = new RedisHH()
        rhh.put('field', ' '.bytes)
        cvRhh.compressedData = rhh.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvRhh)
        reply = hGroup.execute('hexists a field')
        then:
        reply == IntegerReply.REPLY_1

        when:
        reply = hGroup.execute('hexists a field1')
        then:
        reply == IntegerReply.REPLY_0

        when:
        reply = hGroup.execute('hexists >key field')
        then:
        reply == ErrorReply.KEY_TOO_LONG

        when:
        reply = hGroup.execute('hexists a >key')
        then:
        reply == ErrorReply.KEY_TOO_LONG
        // bug 78.8: the split layout stores the hash out of line, the type of the
        // main key must be checked, redis answers WRONGTYPE for another type
        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        putStringKey(inMemoryGetSet, slot, 'wrongTypeKey')
        reply = hGroup.execute('hexists wrongTypeKey field')
        then:
        reply == ErrorReply.WRONG_TYPE
    }

    def 'test hget'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def hGroup = new HGroup(null, null, null)
        hGroup.byPassGetSet = inMemoryGetSet
        hGroup.from(BaseCommand.mockAGroup())

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        inMemoryGetSet.remove(slot, RedisHashKeys.fieldKey('a', 'field'))
        def reply = hGroup.execute('hstrlen a field')
        then:
        reply == IntegerReply.REPLY_0

        when:
        LocalPersist.instance.hashSaveMemberTogether = true
        inMemoryGetSet.remove(slot, 'a')
        reply = hGroup.execute('hstrlen a field')
        then:
        reply == IntegerReply.REPLY_0

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        reply = hGroup.execute('hget a field')
        then:
        reply == NilReply.INSTANCE

        when:
        LocalPersist.instance.hashSaveMemberTogether = true
        reply = hGroup.execute('hget a field')
        then:
        reply == NilReply.INSTANCE

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        def cvField = Mock.prepareCompressedValueList(1)[0]
        inMemoryGetSet.put(slot, RedisHashKeys.fieldKey('a', 'field'), 0, cvField)
        reply = hGroup.execute('hstrlen a field')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == cvField.compressedData.length

        when:
        LocalPersist.instance.hashSaveMemberTogether = true
        def cvRhh = Mock.prepareCompressedValueList(1)[0]
        cvRhh.dictSeqOrSpType = CompressedValue.SP_TYPE_HH
        def rhh = new RedisHH()
        rhh.put('field', ' '.bytes)
        cvRhh.compressedData = rhh.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvRhh)
        reply = hGroup.execute('hstrlen a field')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        reply = hGroup.execute('hget a field')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString() == new String(cvField.compressedData)

        when:
        LocalPersist.instance.hashSaveMemberTogether = true
        reply = hGroup.execute('hget a field')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString() == ' '

        when:
        reply = hGroup.execute('hstrlen a field1')
        then:
        reply == IntegerReply.REPLY_0

        when:
        reply = hGroup.execute('hget a field1')
        then:
        reply == NilReply.INSTANCE

        when:
        reply = hGroup.execute('hstrlen >key field')
        then:
        reply == ErrorReply.KEY_TOO_LONG

        when:
        reply = hGroup.execute('hstrlen a >key')
        then:
        reply == ErrorReply.KEY_TOO_LONG
        // bug 78.8: the split layout stores the hash out of line, the type of the
        // main key must be checked, redis answers WRONGTYPE for another type
        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        putStringKey(inMemoryGetSet, slot, 'wrongTypeKey')
        reply = hGroup.execute('hget wrongTypeKey field')
        then:
        reply == ErrorReply.WRONG_TYPE
    }

    def 'test hgetall'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def hGroup = new HGroup(null, null, null)
        hGroup.byPassGetSet = inMemoryGetSet
        hGroup.from(BaseCommand.mockAGroup())

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        inMemoryGetSet.remove(slot, RedisHashKeys.keysKey('a'))
        def reply = hGroup.execute('hgetall a')
        then:
        reply == MultiBulkReply.EMPTY

        when:
        LocalPersist.instance.hashSaveMemberTogether = true
        inMemoryGetSet.remove(slot, 'a')
        reply = hGroup.execute('hgetall a')
        then:
        reply == MultiBulkReply.EMPTY

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        def cvList = Mock.prepareCompressedValueList(2)
        def cvKeys = cvList[0]
        cvKeys.dictSeqOrSpType = CompressedValue.SP_TYPE_HASH
        def rhk = new RedisHashKeys()
        rhk.add('field')
        cvKeys.compressedData = rhk.encode()
        def cvField = cvList[1]
        inMemoryGetSet.put(slot, RedisHashKeys.keysKey('a'), 0, cvKeys)
        inMemoryGetSet.put(slot, RedisHashKeys.fieldKey('a', 'field'), 0, cvField)
        reply = hGroup.execute('hgetall a')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 2
        (reply as MultiBulkReply).replies[0] instanceof BulkReply
        ((reply as MultiBulkReply).replies[0] as BulkReply).asString() == 'field'
        (reply as MultiBulkReply).replies[1] instanceof BulkReply
        ((reply as MultiBulkReply).replies[1] as BulkReply).asString() == new String(cvField.compressedData)

        when:
        LocalPersist.instance.hashSaveMemberTogether = true
        def cvRhh = Mock.prepareCompressedValueList(1)[0]
        cvRhh.dictSeqOrSpType = CompressedValue.SP_TYPE_HH
        def rhh = new RedisHH()
        rhh.put('field', ' '.bytes)
        cvRhh.compressedData = rhh.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvRhh)
        reply = hGroup.execute('hgetall a')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 2
        (reply as MultiBulkReply).replies[0] instanceof BulkReply
        ((reply as MultiBulkReply).replies[0] as BulkReply).asString() == 'field'
        (reply as MultiBulkReply).replies[1] instanceof BulkReply
        ((reply as MultiBulkReply).replies[1] as BulkReply).asString() == ' '

        when:
        rhh.remove('field')
        cvRhh.compressedData = rhh.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvRhh)
        reply = hGroup.execute('hgetall a')
        then:
        reply == MultiBulkReply.EMPTY

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        inMemoryGetSet.remove(slot, RedisHashKeys.fieldKey('a', 'field'))
        reply = hGroup.execute('hgetall a')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 2
        (reply as MultiBulkReply).replies[0] instanceof BulkReply
        ((reply as MultiBulkReply).replies[0] as BulkReply).asString() == 'field'
        (reply as MultiBulkReply).replies[1] instanceof NilReply

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        rhk.remove('field')
        cvKeys.compressedData = rhk.encode()
        inMemoryGetSet.put(slot, RedisHashKeys.keysKey('a'), 0, cvKeys)
        reply = hGroup.execute('hgetall a')
        then:
        reply == MultiBulkReply.EMPTY

        when:
        reply = hGroup.execute('hgetall >key')
        then:
        reply == ErrorReply.KEY_TOO_LONG
        // bug 78.8: the split layout stores the hash out of line, the type of the
        // main key must be checked, redis answers WRONGTYPE for another type
        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        putStringKey(inMemoryGetSet, slot, 'wrongTypeKey')
        reply = hGroup.execute('hgetall wrongTypeKey')
        then:
        reply == ErrorReply.WRONG_TYPE
    }

    def 'test hincrby'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def hGroup = new HGroup(null, null, null)
        hGroup.byPassGetSet = inMemoryGetSet
        hGroup.from(BaseCommand.mockAGroup())

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        inMemoryGetSet.remove(slot, RedisHashKeys.fieldKey('a', 'field'))
        def reply = hGroup.execute('hincrby a field 1')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1

        when:
        LocalPersist.instance.hashSaveMemberTogether = true
        inMemoryGetSet.remove(slot, 'a')
        reply = hGroup.execute('hincrby a field 1')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        reply = hGroup.execute('hincrbyfloat a field 1')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString() == '2'

        when:
        LocalPersist.instance.hashSaveMemberTogether = true
        reply = hGroup.execute('hincrbyfloat a field 1')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString() == '2'

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        reply = hGroup.execute('hincrby a field a')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        reply = hGroup.execute('hincrbyfloat a field a')
        then:
        reply == ErrorReply.INVALID_FLOAT

        when:
        reply = hGroup.execute('hincrby >key field 1')
        then:
        reply == ErrorReply.KEY_TOO_LONG

        when:
        reply = hGroup.execute('hincrby a >key 1')
        then:
        reply == ErrorReply.KEY_TOO_LONG

        when:
        LocalPersist.instance.hashSaveMemberTogether = true
        def cvRhh = Mock.prepareCompressedValueList(1)[0]
        cvRhh.dictSeqOrSpType = CompressedValue.SP_TYPE_HH
        def rhh = new RedisHH()
        rhh.put('field', '0'.bytes)
        cvRhh.compressedData = rhh.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvRhh)
        reply = hGroup.execute('hincrby a field 1')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1

        when:
        rhh.put('field', '1.1'.bytes)
        cvRhh.compressedData = rhh.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvRhh)
        reply = hGroup.execute('hincrbyfloat a field 1')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString() == '2.1'

        when:
        rhh.remove('field')
        cvRhh.compressedData = rhh.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvRhh)
        reply = hGroup.execute('hincrbyfloat a field 1')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString() == '1'

        when:
        rhh.put('field', 'a'.bytes)
        cvRhh.compressedData = rhh.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvRhh)
        reply = hGroup.execute('hincrbyfloat a field 1')
        then:
        reply == ErrorReply.INVALID_FLOAT

        // bug 78.1: split mode must create the hash field index, otherwise the
        // written field is invisible to every aggregate command
        when: 'split mode, the hash key does not exist yet'
        LocalPersist.instance.hashSaveMemberTogether = false
        inMemoryGetSet.remove(slot, RedisHashKeys.keysKey('hashNew'))
        inMemoryGetSet.remove(slot, RedisHashKeys.fieldKey('hashNew', 'field'))
        reply = hGroup.execute('hincrby hashNew field 1')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1
        // the field index is created
        def newKeysCv = inMemoryGetSet.getBuf(slot, RedisHashKeys.keysKey('hashNew'), 0, 0)
        newKeysCv != null
        RedisHashKeys.decode(newKeysCv.cv().getCompressedData(), false).contains('field')
        // and all the aggregate commands see the field
        (hGroup.execute('hlen hashNew') as IntegerReply).integer == 1
        (hGroup.execute('hgetall hashNew') as MultiBulkReply).replies.length == 2
        // and the field can be removed again
        (hGroup.execute('hdel hashNew field') as IntegerReply).integer == 1

        // bug 78.2: the increment must support the whole int64 range
        when: 'split mode, an int64 delta'
        LocalPersist.instance.hashSaveMemberTogether = false
        inMemoryGetSet.remove(slot, RedisHashKeys.keysKey('hashInt64'))
        inMemoryGetSet.remove(slot, RedisHashKeys.fieldKey('hashInt64', 'field'))
        reply = hGroup.execute('hincrby hashInt64 field 2147483648')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 2147483648L

        when: 'split mode, the minimum int64 delta'
        inMemoryGetSet.remove(slot, RedisHashKeys.keysKey('hashInt64Min'))
        inMemoryGetSet.remove(slot, RedisHashKeys.fieldKey('hashInt64Min', 'field'))
        reply = hGroup.execute('hincrby hashInt64Min field -2147483648')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == -2147483648L

        when: 'HH mode, an int64 delta'
        LocalPersist.instance.hashSaveMemberTogether = true
        inMemoryGetSet.remove(slot, 'hashInt64HH')
        reply = hGroup.execute('hincrby hashInt64HH field 2147483648')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 2147483648L

        when: 'HH mode, the minimum int64 delta'
        inMemoryGetSet.remove(slot, 'hashInt64HHMin')
        reply = hGroup.execute('hincrby hashInt64HHMin field -2147483648')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == -2147483648L

        when: 'a delta out of the int64 range'
        reply = hGroup.execute('hincrby hashInt64 field 99999999999999999999')
        then:
        reply == ErrorReply.INVALID_INTEGER

        // bug 78.3: a non finite value must not escape as a raw exception
        when: 'HH mode, a delta that overflows to infinity'
        LocalPersist.instance.hashSaveMemberTogether = true
        inMemoryGetSet.remove(slot, 'hashNonFinite')
        reply = hGroup.execute('hincrbyfloat hashNonFinite field 1e400')
        then:
        reply == ErrorReply.NAN_OR_INFINITY

        when: 'HH mode, an infinite delta'
        reply = hGroup.execute('hincrbyfloat hashNonFinite field Infinity')
        then:
        reply == ErrorReply.NAN_OR_INFINITY

        when: 'HH mode, a NaN delta'
        reply = hGroup.execute('hincrbyfloat hashNonFinite field NaN')
        then:
        reply == ErrorReply.NAN_OR_INFINITY

        when: 'HH mode, the stored value is not finite'
        inMemoryGetSet.remove(slot, 'hashNonFinite')
        hGroup.execute('hset hashNonFinite field Infinity')
        reply = hGroup.execute('hincrbyfloat hashNonFinite field 1')
        then:
        reply == ErrorReply.INVALID_FLOAT

        when: 'split mode, a delta that overflows to infinity'
        LocalPersist.instance.hashSaveMemberTogether = false
        inMemoryGetSet.remove(slot, RedisHashKeys.keysKey('hashNonFinite'))
        inMemoryGetSet.remove(slot, RedisHashKeys.fieldKey('hashNonFinite', 'field'))
        reply = hGroup.execute('hincrbyfloat hashNonFinite field 1e400')
        then:
        reply == ErrorReply.NAN_OR_INFINITY

        when: 'split mode, the stored value is not finite'
        inMemoryGetSet.remove(slot, RedisHashKeys.fieldKey('hashNonFinite', 'field'))
        hGroup.execute('hset hashNonFinite field Infinity')
        reply = hGroup.execute('hincrbyfloat hashNonFinite field 1')
        then:
        reply == ErrorReply.INVALID_FLOAT

        // bug 78.4: the HH layout must not silently wrap on overflow
        when: 'HH mode, the value overflows'
        LocalPersist.instance.hashSaveMemberTogether = true
        inMemoryGetSet.remove(slot, 'hashOverflow')
        hGroup.execute('hset hashOverflow field 9223372036854775807')
        reply = hGroup.execute('hincrby hashOverflow field 1')
        then:
        reply == ErrorReply.INCR_DECR_OVERFLOW

        when: 'HH mode, the value underflows'
        inMemoryGetSet.remove(slot, 'hashOverflow')
        hGroup.execute('hset hashOverflow field -9223372036854775808')
        reply = hGroup.execute('hincrby hashOverflow field -1')
        then:
        reply == ErrorReply.INCR_DECR_OVERFLOW

        when: 'split mode, the value overflows'
        LocalPersist.instance.hashSaveMemberTogether = false
        inMemoryGetSet.remove(slot, RedisHashKeys.keysKey('hashOverflow'))
        inMemoryGetSet.remove(slot, RedisHashKeys.fieldKey('hashOverflow', 'field'))
        hGroup.execute('hset hashOverflow field 9223372036854775807')
        reply = hGroup.execute('hincrby hashOverflow field 1')
        then:
        reply == ErrorReply.INCR_DECR_OVERFLOW

        when: 'HH mode, a negative delta that does not overflow'
        LocalPersist.instance.hashSaveMemberTogether = true
        inMemoryGetSet.remove(slot, 'hashOverflow')
        hGroup.execute('hset hashOverflow field 10')
        reply = hGroup.execute('hincrby hashOverflow field -1')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 9L

        when: 'HH mode, a zero delta'
        reply = hGroup.execute('hincrby hashOverflow field 0')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 9L
        // bug 78.8: the split layout stores the hash out of line, the type of the
        // main key must be checked, redis answers WRONGTYPE for another type
        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        putStringKey(inMemoryGetSet, slot, 'wrongTypeKey')
        reply = hGroup.execute('hincrby wrongTypeKey field 1')
        then:
        reply == ErrorReply.WRONG_TYPE
    

        // bug 78.10: the float increment must keep the full precision, the global
        // double scale is a display setting and must not be used for the arithmetic
        when: 'HH mode, a small increment'
        LocalPersist.instance.hashSaveMemberTogether = true
        inMemoryGetSet.remove(slot, 'hashFloat')
        reply = hGroup.execute('hincrbyfloat hashFloat field 0.001')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString() == '0.001'
        (hGroup.execute('hget hashFloat field') as BulkReply).asString() == '0.001'

        when: 'HH mode, the small increment is repeated'
        reply = hGroup.execute('hincrbyfloat hashFloat field 0.001')
        then:
        (reply as BulkReply).asString() == '0.002'

        when: 'HH mode, a value with trailing zeros'
        inMemoryGetSet.remove(slot, 'hashFloat2')
        reply = hGroup.execute('hincrbyfloat hashFloat2 field 10.50')
        then:
        (reply as BulkReply).asString() == '10.5'

        when: 'HH mode, the increment is added'
        reply = hGroup.execute('hincrbyfloat hashFloat2 field 0.1')
        then:
        (reply as BulkReply).asString() == '10.6'
        (hGroup.execute('hget hashFloat2 field') as BulkReply).asString() == '10.6'

        when: 'split mode, a small increment'
        LocalPersist.instance.hashSaveMemberTogether = false
        inMemoryGetSet.remove(slot, RedisHashKeys.keysKey('hashFloat'))
        inMemoryGetSet.remove(slot, RedisHashKeys.fieldKey('hashFloat', 'field'))
        reply = hGroup.execute('hincrbyfloat hashFloat field 0.001')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString() == '0.001'
        (hGroup.execute('hget hashFloat field') as BulkReply).asString() == '0.001'

        when: 'split mode, the small increment is repeated'
        reply = hGroup.execute('hincrbyfloat hashFloat field 0.001')
        then:
        (reply as BulkReply).asString() == '0.002'

        when: 'split mode, a value with trailing zeros'
        inMemoryGetSet.remove(slot, RedisHashKeys.keysKey('hashFloat2'))
        inMemoryGetSet.remove(slot, RedisHashKeys.fieldKey('hashFloat2', 'field'))
        reply = hGroup.execute('hincrbyfloat hashFloat2 field 10.50')
        then:
        (reply as BulkReply).asString() == '10.5'

        when: 'split mode, the increment is added'
        reply = hGroup.execute('hincrbyfloat hashFloat2 field 0.1')
        then:
        (reply as BulkReply).asString() == '10.6'
        (hGroup.execute('hget hashFloat2 field') as BulkReply).asString() == '10.6'

        when: 'split mode, the value is a string'
        inMemoryGetSet.remove(slot, RedisHashKeys.keysKey('hashFloat3'))
        inMemoryGetSet.remove(slot, RedisHashKeys.fieldKey('hashFloat3', 'field'))
        def cvString = Mock.prepareCompressedValueList(1)[0]
        cvString.compressedData = '10.5'.bytes
        inMemoryGetSet.put(slot, RedisHashKeys.fieldKey('hashFloat3', 'field'), 0, cvString)
        reply = hGroup.execute('hincrbyfloat hashFloat3 field 0.1')
        then:
        (reply as BulkReply).asString() == '10.6'

        when: 'split mode, the value is not a number'
        cvString.compressedData = 'abc'.bytes
        inMemoryGetSet.put(slot, RedisHashKeys.fieldKey('hashFloat3', 'field'), 0, cvString)
        reply = hGroup.execute('hincrbyfloat hashFloat3 field 0.1')
        then:
        reply == ErrorReply.INVALID_FLOAT

        when: 'split mode, the value is compressed'
        cvString.dictSeqOrSpType = Dict.SELF_ZSTD_DICT_SEQ
        inMemoryGetSet.put(slot, RedisHashKeys.fieldKey('hashFloat3', 'field'), 0, cvString)
        reply = hGroup.execute('hincrbyfloat hashFloat3 field 0.1')
        then:
        reply == ErrorReply.INVALID_FLOAT

        when: 'the value is a round number'
        LocalPersist.instance.hashSaveMemberTogether = true
        inMemoryGetSet.remove(slot, 'hashFloat4')
        reply = hGroup.execute('hincrbyfloat hashFloat4 field 1e3')
        then:
        (reply as BulkReply).asString() == '1000'
    }
    def 'test hkeys'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def hGroup = new HGroup(null, null, null)
        hGroup.byPassGetSet = inMemoryGetSet
        hGroup.from(BaseCommand.mockAGroup())

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        inMemoryGetSet.remove(slot, RedisHashKeys.keysKey('a'))
        def reply = hGroup.execute('hkeys a')
        then:
        reply == MultiBulkReply.EMPTY

        when:
        LocalPersist.instance.hashSaveMemberTogether = true
        inMemoryGetSet.remove(slot, 'a')
        reply = hGroup.execute('hkeys a')
        then:
        reply == MultiBulkReply.EMPTY

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        reply = hGroup.execute('hlen a')
        then:
        reply == IntegerReply.REPLY_0

        when:
        LocalPersist.instance.hashSaveMemberTogether = true
        reply = hGroup.execute('hlen a')
        then:
        reply == IntegerReply.REPLY_0

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        def cvKeys = Mock.prepareCompressedValueList(1)[0]
        cvKeys.dictSeqOrSpType = CompressedValue.SP_TYPE_HASH
        def rhk = new RedisHashKeys()
        rhk.add('field')
        cvKeys.compressedData = rhk.encode()
        inMemoryGetSet.put(slot, RedisHashKeys.keysKey('a'), 0, cvKeys)
        reply = hGroup.execute('hkeys a')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 1
        (reply as MultiBulkReply).replies[0] instanceof BulkReply
        ((reply as MultiBulkReply).replies[0] as BulkReply).asString() == 'field'

        when:
        LocalPersist.instance.hashSaveMemberTogether = true
        def cvRhh = Mock.prepareCompressedValueList(1)[0]
        cvRhh.dictSeqOrSpType = CompressedValue.SP_TYPE_HH
        def rhh = new RedisHH()
        rhh.put('field', ' '.bytes)
        cvRhh.compressedData = rhh.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvRhh)
        reply = hGroup.execute('hkeys a')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 1
        (reply as MultiBulkReply).replies[0] instanceof BulkReply
        ((reply as MultiBulkReply).replies[0] as BulkReply).asString() == 'field'

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        reply = hGroup.execute('hlen a')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1

        when:
        LocalPersist.instance.hashSaveMemberTogether = true
        reply = hGroup.execute('hlen a')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        rhk.remove('field')
        cvKeys.compressedData = rhk.encode()
        inMemoryGetSet.put(slot, RedisHashKeys.keysKey('a'), 0, cvKeys)
        reply = hGroup.execute('hkeys a')
        then:
        reply == MultiBulkReply.EMPTY

        when:
        LocalPersist.instance.hashSaveMemberTogether = true
        rhh.remove('field')
        cvRhh.compressedData = rhh.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvRhh)
        reply = hGroup.execute('hkeys a')
        then:
        reply == MultiBulkReply.EMPTY

        when:
        reply = hGroup.execute('hlen a')
        then:
        reply == IntegerReply.REPLY_0

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        reply = hGroup.execute('hkeys >key')
        then:
        reply == ErrorReply.KEY_TOO_LONG
        // bug 78.8: the split layout stores the hash out of line, the type of the
        // main key must be checked, redis answers WRONGTYPE for another type
        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        putStringKey(inMemoryGetSet, slot, 'wrongTypeKey')
        reply = hGroup.execute('hkeys wrongTypeKey')
        then:
        reply == ErrorReply.WRONG_TYPE
    }

    def 'test hmget'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def hGroup = new HGroup(null, null, null)
        hGroup.byPassGetSet = inMemoryGetSet
        hGroup.from(BaseCommand.mockAGroup())

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        inMemoryGetSet.remove(slot, RedisHashKeys.keysKey('a'))
        def reply = hGroup.execute('hmget a field field1')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 2
        (reply as MultiBulkReply).replies[0] == NilReply.INSTANCE
        (reply as MultiBulkReply).replies[1] == NilReply.INSTANCE

        when:
        LocalPersist.instance.hashSaveMemberTogether = true
        inMemoryGetSet.remove(slot, 'a')
        reply = hGroup.execute('hmget a field field1')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 2
        (reply as MultiBulkReply).replies[0] == NilReply.INSTANCE
        (reply as MultiBulkReply).replies[1] == NilReply.INSTANCE

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        def cvList = Mock.prepareCompressedValueList(2)
        def cvField = cvList[0]
        inMemoryGetSet.put(slot, RedisHashKeys.fieldKey('a', 'field'), 0, cvField)
        def cvField1 = cvList[1]
        inMemoryGetSet.put(slot, RedisHashKeys.fieldKey('a', 'field1'), 0, cvField1)
        reply = hGroup.execute('hmget a field field1')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 2
        (reply as MultiBulkReply).replies[0] instanceof BulkReply
        ((reply as MultiBulkReply).replies[0] as BulkReply).asString() == new String(cvField.compressedData)
        (reply as MultiBulkReply).replies[1] instanceof BulkReply
        ((reply as MultiBulkReply).replies[1] as BulkReply).asString() == new String(cvField1.compressedData)

        when:
        LocalPersist.instance.hashSaveMemberTogether = true
        def cvRhh = Mock.prepareCompressedValueList(1)[0]
        cvRhh.dictSeqOrSpType = CompressedValue.SP_TYPE_HH
        def rhh = new RedisHH()
        rhh.put('field', ' '.bytes)
        rhh.put('field1', ' '.bytes)
        cvRhh.compressedData = rhh.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvRhh)
        reply = hGroup.execute('hmget a field field1')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 2
        (reply as MultiBulkReply).replies[0] instanceof BulkReply
        ((reply as MultiBulkReply).replies[0] as BulkReply).asString() == ' '
        (reply as MultiBulkReply).replies[1] instanceof BulkReply
        ((reply as MultiBulkReply).replies[1] as BulkReply).asString() == ' '

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        reply = hGroup.execute('hmget >key field field1')
        then:
        reply == ErrorReply.KEY_TOO_LONG

        when:
        reply = hGroup.execute('hmget a >key field1')
        then:
        reply == ErrorReply.KEY_TOO_LONG
        // bug 78.8: the split layout stores the hash out of line, the type of the
        // main key must be checked, redis answers WRONGTYPE for another type
        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        putStringKey(inMemoryGetSet, slot, 'wrongTypeKey')
        reply = hGroup.execute('hmget wrongTypeKey field')
        then:
        reply == ErrorReply.WRONG_TYPE
    }

    def 'test hmset'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def hGroup = new HGroup(null, null, null)
        hGroup.byPassGetSet = inMemoryGetSet
        hGroup.from(BaseCommand.mockAGroup())

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        inMemoryGetSet.remove(slot, RedisHashKeys.keysKey('a'))
        def reply = hGroup.execute('hmset a field value')
        then:
        reply == OKReply.INSTANCE

        when:
        LocalPersist.instance.hashSaveMemberTogether = true
        inMemoryGetSet.remove(slot, 'a')
        reply = hGroup.execute('hmset a field value')
        then:
        reply == OKReply.INSTANCE

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        def cvKeys = Mock.prepareCompressedValueList(1)[0]
        cvKeys.dictSeqOrSpType = CompressedValue.SP_TYPE_HASH
        def rhk = new RedisHashKeys()
        RedisHashKeys.HASH_MAX_SIZE.times {
            rhk.add('field' + it)
        }
        cvKeys.compressedData = rhk.encode()
        inMemoryGetSet.put(slot, RedisHashKeys.keysKey('a'), 0, cvKeys)
        reply = hGroup.execute('hmset a field value')
        then:
        reply == ErrorReply.HASH_SIZE_TO_LONG

        when:
        LocalPersist.instance.hashSaveMemberTogether = true
        def cvRhh = Mock.prepareCompressedValueList(1)[0]
        cvRhh.dictSeqOrSpType = CompressedValue.SP_TYPE_HH
        def rhh = new RedisHH()
        RedisHashKeys.HASH_MAX_SIZE.times {
            rhh.put('field' + it, ' '.bytes)
        }
        cvRhh.compressedData = rhh.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvRhh)
        reply = hGroup.execute('hmset a field value')
        then:
        reply == ErrorReply.HASH_SIZE_TO_LONG

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        rhk.remove('field0')
        cvKeys.compressedData = rhk.encode()
        inMemoryGetSet.put(slot, RedisHashKeys.keysKey('a'), 0, cvKeys)
        reply = hGroup.execute('hmset a field value field0 value0')
        then:
        reply == ErrorReply.HASH_SIZE_TO_LONG

        when:
        LocalPersist.instance.hashSaveMemberTogether = true
        rhh.remove('field0')
        cvRhh.compressedData = rhh.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvRhh)
        reply = hGroup.execute('hmset a field value field0 value0')
        then:
        reply == ErrorReply.HASH_SIZE_TO_LONG

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        10.times {
            rhk.remove('field' + it)
        }
        cvKeys.compressedData = rhk.encode()
        inMemoryGetSet.put(slot, RedisHashKeys.keysKey('a'), 0, cvKeys)
        reply = hGroup.execute('hmset a field value field0 value0')
        then:
        reply == OKReply.INSTANCE

        when:
        reply = hGroup.execute('hset a field value field0 value0')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 0

        when:
        LocalPersist.instance.hashSaveMemberTogether = true
        10.times {
            rhh.remove('field' + it)
        }
        cvRhh.compressedData = rhh.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvRhh)
        reply = hGroup.execute('hmset a field value field0 value0')
        then:
        reply == OKReply.INSTANCE

        when:
        reply = hGroup.execute('hset a field value field0 value0')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 0

        // get and compare
        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        reply = hGroup.execute('hmget a field field0')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 2
        (reply as MultiBulkReply).replies[0] instanceof BulkReply
        ((reply as MultiBulkReply).replies[0] as BulkReply).asString() == 'value'
        (reply as MultiBulkReply).replies[1] instanceof BulkReply
        ((reply as MultiBulkReply).replies[1] as BulkReply).asString() == 'value0'

        when:
        LocalPersist.instance.hashSaveMemberTogether = true
        reply = hGroup.execute('hmget a field field0')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 2
        (reply as MultiBulkReply).replies[0] instanceof BulkReply
        ((reply as MultiBulkReply).replies[0] as BulkReply).asString() == 'value'
        (reply as MultiBulkReply).replies[1] instanceof BulkReply
        ((reply as MultiBulkReply).replies[1] as BulkReply).asString() == 'value0'

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        reply = hGroup.execute('hmset >key field value')
        then:
        reply == ErrorReply.KEY_TOO_LONG

        when:
        reply = hGroup.execute('hmset a >key value')
        then:
        reply == ErrorReply.KEY_TOO_LONG

        when:
        reply = hGroup.execute('hmset a field >value')
        then:
        reply == ErrorReply.VALUE_TOO_LONG

        // bug 78.13: an empty field name and an empty value are valid, redis
        // accepts them
        when: 'split mode, an empty field name'
        LocalPersist.instance.hashSaveMemberTogether = false
        inMemoryGetSet.remove(slot, RedisHashKeys.keysKey('hashEmpty'))
        reply = hGroup.execute('hset hashEmpty _0 value')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1
        (hGroup.execute('hget hashEmpty _0') as BulkReply).asString() == 'value'
        (hGroup.execute('hlen hashEmpty') as IntegerReply).integer == 1

        when: 'split mode, an empty value'
        reply = hGroup.execute('hset hashEmpty field _0')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1
        (hGroup.execute('hget hashEmpty field') as BulkReply).asString() == ''

        when: 'HH mode, an empty field name and an empty value'
        LocalPersist.instance.hashSaveMemberTogether = true
        inMemoryGetSet.remove(slot, 'hashEmptyHH')
        reply = hGroup.execute('hset hashEmptyHH _0 value')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1
        (hGroup.execute('hget hashEmptyHH _0') as BulkReply).asString() == 'value'
        (hGroup.execute('hlen hashEmptyHH') as IntegerReply).integer == 1

        when:
        reply = hGroup.execute('hset hashEmptyHH field _0')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1
        (hGroup.execute('hget hashEmptyHH field') as BulkReply).asString() == ''

        // bug 78.5: overwriting the value clears the field ttl, like redis does
        when: 'HH mode, the field has a ttl and the value is overwritten'
        LocalPersist.instance.hashSaveMemberTogether = true
        inMemoryGetSet.remove(slot, 'hashTtl')
        hGroup.execute('hset hashTtl field v1')
        hGroup.execute('hexpire hashTtl 60 fields 1 field')
        def ttlBefore = (hGroup.execute('httl hashTtl fields 1 field') as MultiBulkReply).replies[0]
        hGroup.execute('hset hashTtl field v2')
        def ttlAfter = (hGroup.execute('httl hashTtl fields 1 field') as MultiBulkReply).replies[0]
        then:
        (ttlBefore as IntegerReply).integer > 0
        (ttlAfter as IntegerReply).integer == -1

        when: 'HH mode, hmset overwrites the value of a field with a ttl'
        inMemoryGetSet.remove(slot, 'hashTtl')
        hGroup.execute('hset hashTtl field v1')
        hGroup.execute('hexpire hashTtl 60 fields 1 field')
        hGroup.execute('hmset hashTtl field v2')
        def ttlAfterHmset = (hGroup.execute('httl hashTtl fields 1 field') as MultiBulkReply).replies[0]
        then:
        (ttlAfterHmset as IntegerReply).integer == -1

        when: 'split mode, the field has a ttl and the value is overwritten'
        LocalPersist.instance.hashSaveMemberTogether = false
        inMemoryGetSet.remove(slot, RedisHashKeys.keysKey('hashTtl'))
        inMemoryGetSet.remove(slot, RedisHashKeys.fieldKey('hashTtl', 'field'))
        hGroup.execute('hset hashTtl field v1')
        hGroup.execute('hexpire hashTtl 60 fields 1 field')
        hGroup.execute('hset hashTtl field v2')
        def splitTtlAfter = (hGroup.execute('httl hashTtl fields 1 field') as MultiBulkReply).replies[0]
        then:
        (splitTtlAfter as IntegerReply).integer == -1
        // bug 78.8: the split layout stores the hash out of line, the type of the
        // main key must be checked, redis answers WRONGTYPE for another type
        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        putStringKey(inMemoryGetSet, slot, 'wrongTypeKey')
        reply = hGroup.execute('hmset wrongTypeKey field value')
        then:
        reply == ErrorReply.WRONG_TYPE
    }

    def 'test hset returns newly added field count'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()
        def reply

        def hGroup = new HGroup(null, null, null)
        hGroup.byPassGetSet = inMemoryGetSet
        hGroup.from(BaseCommand.mockAGroup())

        LocalPersist.instance.hashSaveMemberTogether = false

        when:
        def cvKeys = Mock.prepareCompressedValueList(1)[0]
        cvKeys.dictSeqOrSpType = CompressedValue.SP_TYPE_HASH
        def rhk = new RedisHashKeys()
        cvKeys.compressedData = rhk.encode()
        inMemoryGetSet.put(slot, RedisHashKeys.keysKey('hashA'), 0, cvKeys)
        reply = hGroup.execute('hset hashA field1 val1')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1

        when:
        reply = hGroup.execute('hset hashA field1 val2')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 0

        when:
        reply = hGroup.execute('hset hashA field1 val3 field2 val4')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1

        when:
        reply = hGroup.execute('hset hashA field1 val5 field2 val6 field3 val7')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1

        when:
        reply = hGroup.execute('hset hashA field1 val8 field2 val9 field3 val10 field4 val11')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1
    }

    def 'test hrandfield'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def hGroup = new HGroup(null, null, null)
        hGroup.byPassGetSet = inMemoryGetSet
        hGroup.from(BaseCommand.mockAGroup())

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        inMemoryGetSet.remove(slot, RedisHashKeys.keysKey('a'))
        def reply = hGroup.execute('hrandfield a 1 1')
        then:
        reply == ErrorReply.SYNTAX

        when:
        LocalPersist.instance.hashSaveMemberTogether = true
        inMemoryGetSet.remove(slot, 'a')
        reply = hGroup.execute('hrandfield a 1 1')
        then:
        reply == ErrorReply.SYNTAX

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        reply = hGroup.execute('hrandfield a 1 withvalues')
        then:
        reply == MultiBulkReply.EMPTY

        when:
        LocalPersist.instance.hashSaveMemberTogether = true
        reply = hGroup.execute('hrandfield a 1 withvalues')
        then:
        reply == MultiBulkReply.EMPTY

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        def cvKeys = Mock.prepareCompressedValueList(1)[0]
        cvKeys.dictSeqOrSpType = CompressedValue.SP_TYPE_HASH
        def rhk = new RedisHashKeys()
        cvKeys.compressedData = rhk.encode()
        inMemoryGetSet.put(slot, RedisHashKeys.keysKey('a'), 0, cvKeys)
        reply = hGroup.execute('hrandfield a 1 1')
        then:
        reply == ErrorReply.SYNTAX

        when:
        LocalPersist.instance.hashSaveMemberTogether = true
        def cvRhh = Mock.prepareCompressedValueList(1)[0]
        cvRhh.dictSeqOrSpType = CompressedValue.SP_TYPE_HH
        def rhh = new RedisHH()
        cvRhh.compressedData = rhh.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvRhh)
        reply = hGroup.execute('hrandfield a 1 1')
        then:
        reply == ErrorReply.SYNTAX

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        reply = hGroup.execute('hrandfield a 1 withvalues')
        then:
        reply == MultiBulkReply.EMPTY

        when:
        LocalPersist.instance.hashSaveMemberTogether = true
        reply = hGroup.execute('hrandfield a 1 withvalues')
        then:
        reply == MultiBulkReply.EMPTY

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        10.times {
            rhk.add('field' + it)
        }
        cvKeys.compressedData = rhk.encode()
        inMemoryGetSet.put(slot, RedisHashKeys.keysKey('a'), 0, cvKeys)
        reply = hGroup.execute('hrandfield a 1 1')
        then:
        reply == ErrorReply.SYNTAX

        when:
        LocalPersist.instance.hashSaveMemberTogether = true
        10.times {
            rhh.put('field' + it, ' '.bytes)
        }
        cvRhh.compressedData = rhh.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvRhh)
        reply = hGroup.execute('hrandfield a 1 1')
        then:
        reply == ErrorReply.SYNTAX

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        // > rhk size
        reply = hGroup.execute('hrandfield a ' + (rhk.size() + 1))
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == rhk.size()

        when:
        LocalPersist.instance.hashSaveMemberTogether = true
        reply = hGroup.execute('hrandfield a ' + (rhk.size() + 1))
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == rhh.size()

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        reply = hGroup.execute('hrandfield a 1 withvalues')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 2
        (reply as MultiBulkReply).replies[0] instanceof BulkReply
        (reply as MultiBulkReply).replies[1] == NilReply.INSTANCE

        when:
        LocalPersist.instance.hashSaveMemberTogether = true
        reply = hGroup.execute('hrandfield a 1 withvalues')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 2
        (reply as MultiBulkReply).replies[0] instanceof BulkReply
        (reply as MultiBulkReply).replies[1] instanceof BulkReply

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        def cvList = Mock.prepareCompressedValueList(rhk.size())
        rhk.size().times {
            inMemoryGetSet.put(slot, RedisHashKeys.fieldKey('a', 'field' + it), 0, cvList[it])
        }
        reply = hGroup.execute('hrandfield a 1 withvalues')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 2
        (reply as MultiBulkReply).replies[0] instanceof BulkReply
        (reply as MultiBulkReply).replies[1] instanceof BulkReply

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        reply = hGroup.execute('hrandfield a -1 withvalues')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 2
        (reply as MultiBulkReply).replies[0] instanceof BulkReply
        (reply as MultiBulkReply).replies[1] instanceof BulkReply

        when:
        LocalPersist.instance.hashSaveMemberTogether = true
        reply = hGroup.execute('hrandfield a -1 withvalues')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 2
        (reply as MultiBulkReply).replies[0] instanceof BulkReply
        (reply as MultiBulkReply).replies[1] instanceof BulkReply

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        reply = hGroup.execute('hrandfield a 5')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 5

        when:
        reply = hGroup.execute('hrandfield a -5')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 5

        when:
        reply = hGroup.execute('hrandfield >key -5')
        then:
        reply == ErrorReply.KEY_TOO_LONG

        when:
        reply = hGroup.execute('hrandfield a a -5')
        then:
        reply == ErrorReply.INVALID_INTEGER
        // bug 78.14: the count is the second argument and withvalues is the third
        // one, like redis does
        when: 'withvalues without a count'
        reply = hGroup.execute('hrandfield a withvalues')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when: 'too many arguments'
        reply = hGroup.execute('hrandfield a 2 withvalues 3')
        then:
        reply == ErrorReply.SYNTAX

        when: 'a missing key with a count replies with an empty array, split mode'
        LocalPersist.instance.hashSaveMemberTogether = false
        inMemoryGetSet.remove(slot, RedisHashKeys.keysKey('missingRand'))
        reply = hGroup.execute('hrandfield missingRand 3')
        then:
        reply == MultiBulkReply.EMPTY

        when: 'a missing key with a count replies with an empty array, HH mode'
        LocalPersist.instance.hashSaveMemberTogether = true
        inMemoryGetSet.remove(slot, 'missingRand')
        reply = hGroup.execute('hrandfield missingRand 3')
        then:
        reply == MultiBulkReply.EMPTY

        when: 'a missing key without a count replies with nil'
        LocalPersist.instance.hashSaveMemberTogether = false
        inMemoryGetSet.remove(slot, RedisHashKeys.keysKey('missingRand'))
        reply = hGroup.execute('hrandfield missingRand')
        then:
        reply == NilReply.INSTANCE

        when: 'without a count the reply is the field itself'
        reply = hGroup.execute('hrandfield a')
        then:
        reply instanceof BulkReply

        // bug 78.8: the split layout stores the hash out of line, the type of the
        // main key must be checked, redis answers WRONGTYPE for another type
        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        putStringKey(inMemoryGetSet, slot, 'wrongTypeKey')
        reply = hGroup.execute('hrandfield wrongTypeKey')
        then:
        reply == ErrorReply.WRONG_TYPE

        when: 'negative count larger than hash size preserves all duplicates without null replies (split mode)'
        LocalPersist.instance.hashSaveMemberTogether = false
        reply = hGroup.execute('hrandfield a -20')
        def replyWithVals = hGroup.execute('hrandfield a -20 withvalues')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 20
        (reply as MultiBulkReply).replies.every { it instanceof BulkReply }
        (reply as MultiBulkReply).buffer() != null
        replyWithVals instanceof MultiBulkReply
        (replyWithVals as MultiBulkReply).replies.length == 40
        (replyWithVals as MultiBulkReply).replies.every { it != null }
        (replyWithVals as MultiBulkReply).buffer() != null

        when: 'negative count larger than hash size preserves all duplicates without null replies (HH mode)'
        LocalPersist.instance.hashSaveMemberTogether = true
        reply = hGroup.execute('hrandfield a -20')
        replyWithVals = hGroup.execute('hrandfield a -20 withvalues')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 20
        (reply as MultiBulkReply).replies.every { it instanceof BulkReply }
        (reply as MultiBulkReply).buffer() != null
        replyWithVals instanceof MultiBulkReply
        (replyWithVals as MultiBulkReply).replies.length == 40
        (replyWithVals as MultiBulkReply).replies.every { it != null }
        (replyWithVals as MultiBulkReply).buffer() != null

        when: 'count is zero or Integer.MIN_VALUE and single field in HH mode'
        def rSingleHh = hGroup.execute('hrandfield a')
        def rZeroHh = hGroup.execute('hrandfield a 0')
        LocalPersist.instance.hashSaveMemberTogether = false
        def rZeroSplit = hGroup.execute('hrandfield a 0')
        def rMinInt = hGroup.execute("hrandfield a ${Integer.MIN_VALUE}")
        then:
        rSingleHh instanceof BulkReply
        rZeroHh == MultiBulkReply.EMPTY
        rZeroSplit == MultiBulkReply.EMPTY
        rMinInt == ErrorReply.INVALID_INTEGER

        when: 'positive count near size returns distinct indices'
        def highDensity = HGroup.getRandIndex(8, 10, 8)
        def lowDensity = HGroup.getRandIndex(2, 10, 2)
        def zeroDensity = HGroup.getRandIndex(0, 10, 0)
        then:
        highDensity.size() == 8
        highDensity.toSet().size() == 8
        highDensity.every { it >= 0 && it < 10 }
        lowDensity.size() == 2
        lowDensity.toSet().size() == 2
        lowDensity.every { it >= 0 && it < 10 }
        zeroDensity.isEmpty()
    }

    def 'test hscan'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def hGroup = new HGroup(null, null, null)
        hGroup.byPassGetSet = inMemoryGetSet
        hGroup.from(BaseCommand.mockAGroup())

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        inMemoryGetSet.remove(slot, RedisHashKeys.keysKey('a'))
        def reply = hGroup.execute('hscan a 0 match field* count 5 novalues')
        then:
        reply == MultiBulkReply.SCAN_EMPTY

        when:
        LocalPersist.instance.hashSaveMemberTogether = true
        inMemoryGetSet.remove(slot, 'a')
        reply = hGroup.execute('hscan a 0 match field* count 5 novalues')
        then:
        reply == MultiBulkReply.SCAN_EMPTY

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        def cvKeys = Mock.prepareCompressedValueList(1)[0]
        cvKeys.dictSeqOrSpType = CompressedValue.SP_TYPE_HASH
        def rhk = new RedisHashKeys()
        cvKeys.compressedData = rhk.encode()
        inMemoryGetSet.put(slot, RedisHashKeys.keysKey('a'), 0, cvKeys)
        reply = hGroup.execute('hscan a 0 match field* count 5 novalues')
        then:
        reply == MultiBulkReply.SCAN_EMPTY

        when:
        LocalPersist.instance.hashSaveMemberTogether = true
        def cvRhh = Mock.prepareCompressedValueList(1)[0]
        cvRhh.dictSeqOrSpType = CompressedValue.SP_TYPE_HH
        def rhh = new RedisHH()
        cvRhh.compressedData = rhh.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvRhh)
        reply = hGroup.execute('hscan a 0 match field* count 5 novalues')
        then:
        reply == MultiBulkReply.SCAN_EMPTY

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        10.times {
            if (it == 5) {
                rhk.add('xxx')
            } else {
                rhk.add('field' + it)
            }
        }
        cvKeys.compressedData = rhk.encode()
        inMemoryGetSet.put(slot, RedisHashKeys.keysKey('a'), 0, cvKeys)
        reply = hGroup.execute('hscan a 0 match field* count 5 novalues')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 2
        (reply as MultiBulkReply).replies[1] instanceof MultiBulkReply
        ((MultiBulkReply) (reply as MultiBulkReply).replies[1]).replies.length == 5

        when:
        reply = hGroup.execute('hscan a 0 match zzz count 5 novalues')
        then:
        reply == MultiBulkReply.SCAN_EMPTY

        when:
        reply = hGroup.execute('hscan a 0 match zzz count 5')
        then:
        reply == ErrorReply.NOT_SUPPORT

        when:
        LocalPersist.instance.hashSaveMemberTogether = true
        10.times {
            if (it == 5) {
                rhh.put('xxx', ' '.bytes)
            } else {
                rhh.put('field' + it, ' '.bytes)
            }
        }
        cvRhh.compressedData = rhh.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvRhh)
        reply = hGroup.execute('hscan a 0 match field* count 5 novalues')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 2
        (reply as MultiBulkReply).replies[1] instanceof MultiBulkReply
        ((MultiBulkReply) (reply as MultiBulkReply).replies[1]).replies.length == 5

        when:
        reply = hGroup.execute('hscan a 0 match field* count 5')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 2
        (reply as MultiBulkReply).replies[1] instanceof MultiBulkReply
        ((MultiBulkReply) (reply as MultiBulkReply).replies[1]).replies.length == 10

        when:
        reply = hGroup.execute('hscan a 0 match zzz count 5')
        then:
        reply == MultiBulkReply.SCAN_EMPTY

        when:
        // invalid integer
        reply = hGroup.execute('hscan a 0 match zzz count a')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        reply = hGroup.execute('hscan a 0 match zzz count -1')
        then:
        reply == ErrorReply.SYNTAX

        when:
        // Redis rejects COUNT 0, accepting it silently acted as COUNT 1 and corrupted the client cursor
        reply = hGroup.execute('hscan a 0 count 0')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = hGroup.execute('hscan a 0 count 0 novalues')
        then:
        reply == ErrorReply.SYNTAX

        when:
        // WITHVALUES is not a Redis HSCAN option, the default form already returns field/value pairs
        reply = hGroup.execute('hscan a 0 withvalues')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = hGroup.execute('hscan a 0 match zzz xxx 10')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = hGroup.execute('hscan >key 0 match zzz count 10')
        then:
        reply == ErrorReply.KEY_TOO_LONG

        when:
        reply = hGroup.execute('hscan a 0 match field count')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = hGroup.execute('hscan a 0 match field match')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = hGroup.execute('hscan a badcursor match field count 10')
        then:
        reply == new ErrorReply('invalid cursor')

        when:
        // A key holding another type must answer WRONGTYPE, not an empty scan.
        // Split mode never reads the main key, so it needs an explicit type check.
        def cvWrongType = Mock.prepareCompressedValueList(1)[0]
        cvWrongType.dictSeqOrSpType = CompressedValue.SP_TYPE_SET
        cvWrongType.compressedData = new RedisHashKeys().encode()
        inMemoryGetSet.put(slot, 'a', 0, cvWrongType)
        LocalPersist.instance.hashSaveMemberTogether = false
        reply = hGroup.execute('hscan a 0 count 10 novalues')
        then:
        reply == ErrorReply.WRONG_TYPE

        when:
        LocalPersist.instance.hashSaveMemberTogether = true
        reply = hGroup.execute('hscan a 0 count 10 novalues')
        then:
        reply == ErrorReply.WRONG_TYPE

        when:
        // A string key is a wrong type for HSCAN in both storage modes
        def cvString = Mock.prepareCompressedValueList(1)[0]
        cvString.dictSeqOrSpType = CompressedValue.SP_TYPE_SHORT_STRING
        cvString.compressedData = 'v'.bytes
        inMemoryGetSet.put(slot, 'a', 0, cvString)
        LocalPersist.instance.hashSaveMemberTogether = false
        reply = hGroup.execute('hscan a 0 count 10 novalues')
        then:
        reply == ErrorReply.WRONG_TYPE

        when:
        LocalPersist.instance.hashSaveMemberTogether = true
        reply = hGroup.execute('hscan a 0 count 10 novalues')
        then:
        reply == ErrorReply.WRONG_TYPE

        when:
        // A missing key still answers an empty scan, like Redis
        inMemoryGetSet.remove(slot, 'a')
        reply = hGroup.execute('hscan a 0 count 10 novalues')
        then:
        reply == MultiBulkReply.SCAN_EMPTY

        when: 'hscan reads the main key only once in HH mode and split mode'
        def mainKeyReads = new AtomicInteger()
        def splitKeysKeyReads = new AtomicInteger()
        def countingStore = new InMemoryGetSet() {
            @Override
            OneSlot.BufOrCompressedValue getBuf(short s, String key, int bucketIndex, long keyHash) {
                if (key == 'single-hh' || key == 'missing-hh' || key == 'single-split' || key == 'wrong-hscan') {
                    mainKeyReads.incrementAndGet()
                } else if (key == RedisHashKeys.keysKey('single-split')) {
                    splitKeysKeyReads.incrementAndGet()
                }
                return super.getBuf(s, key, bucketIndex, keyHash)
            }
        }
        def countingGroup = new HGroup(null, null, null)
        countingGroup.byPassGetSet = countingStore
        countingGroup.from(BaseCommand.mockAGroup())

        LocalPersist.instance.hashSaveMemberTogether = true
        def singleHhCv = Mock.prepareCompressedValueList(1)[0]
        singleHhCv.dictSeqOrSpType = CompressedValue.SP_TYPE_HH
        def singleHh = new RedisHH()
        singleHh.put('f1', 'v1'.bytes)
        singleHhCv.compressedData = singleHh.encode()
        countingStore.put(slot, 'single-hh', 0, singleHhCv)
        def hhExistingReply = countingGroup.execute('hscan single-hh 0 count 10')
        int hhExistingReads = mainKeyReads.get()

        mainKeyReads.set(0)
        def hhMissingReply = countingGroup.execute('hscan missing-hh 0 count 10')
        int hhMissingReads = mainKeyReads.get()

        LocalPersist.instance.hashSaveMemberTogether = false
        mainKeyReads.set(0)
        splitKeysKeyReads.set(0)
        def singleSplitCv = Mock.prepareCompressedValueList(1)[0]
        singleSplitCv.dictSeqOrSpType = CompressedValue.SP_TYPE_HASH
        def singleSplitRhk = new RedisHashKeys()
        singleSplitRhk.add('f1')
        singleSplitCv.compressedData = singleSplitRhk.encode()
        countingStore.put(slot, RedisHashKeys.keysKey('single-split'), 0, singleSplitCv)
        def splitReply = countingGroup.execute('hscan single-split 0 count 10 novalues')
        int splitMainReads = mainKeyReads.get()
        int splitIdxReads = splitKeysKeyReads.get()

        mainKeyReads.set(0)
        countingStore.put(slot, 'wrong-hscan', 0, cvString)
        def wrongOptReply = countingGroup.execute('hscan wrong-hscan 0 badopt')
        int wrongOptReads = mainKeyReads.get()
        then:
        hhExistingReply instanceof MultiBulkReply
        (((hhExistingReply as MultiBulkReply).replies[1] as MultiBulkReply).replies[0] as BulkReply).asString() == 'f1'
        hhExistingReads == 1
        hhMissingReply == MultiBulkReply.SCAN_EMPTY
        hhMissingReads == 1
        splitReply instanceof MultiBulkReply
        (((splitReply as MultiBulkReply).replies[1] as MultiBulkReply).replies[0] as BulkReply).asString() == 'f1'
        splitMainReads == 1
        splitIdxReads == 1
        wrongOptReply == ErrorReply.WRONG_TYPE
        wrongOptReads == 1

        when: 'HH-mode hscan rejects a 1 MiB big string or invalid options on a big-string hash without loading big-string body bytes'
        def localPersist = LocalPersist.instance
        LocalPersistTest.prepareLocalPersist()
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)
        LocalPersist.instance.hashSaveMemberTogether = true
        def realGroup = new HGroup(null, null, null)
        realGroup.from(BaseCommand.mockAGroup())

        def bigStrKey = 'kerry-test-big-string-hscan-str'
        def sBigStr = BaseCommand.slot(bigStrKey, 1)
        oneSlot.bigStringFiles.writeBigStringBytes(9201L, sBigStr.bucketIndex(), sBigStr.keyHash(), new byte[1024 * 1024])
        def cvBigStr = Mock.prepareCompressedValueList(1)[0]
        cvBigStr.keyHash = sBigStr.keyHash()
        cvBigStr.dictSeqOrSpType = CompressedValue.SP_TYPE_BIG_STRING
        cvBigStr.setCompressedDataAsBigString(9201L, CompressedValue.NULL_DICT_SEQ)
        oneSlot.put(bigStrKey, sBigStr.bucketIndex(), cvBigStr)

        def bigHhKey = 'kerry-test-big-string-hscan-hh'
        def sBigHh = BaseCommand.slot(bigHhKey, 1)
        def bigRhh = new RedisHH()
        bigRhh.put('big-field', 'big-val'.bytes)
        oneSlot.bigStringFiles.writeBigStringBytes(9202L, sBigHh.bucketIndex(), sBigHh.keyHash(), bigRhh.encode())
        def cvBigHh = Mock.prepareCompressedValueList(1)[0]
        cvBigHh.keyHash = sBigHh.keyHash()
        cvBigHh.dictSeqOrSpType = CompressedValue.SP_TYPE_BIG_STRING
        cvBigHh.setCompressedDataAsBigString(9202L, CompressedValue.SP_TYPE_HH)
        oneSlot.put(bigHhKey, sBigHh.bucketIndex(), cvBigHh)
        oneSlot.bigStringFiles.clearLRUCache()

        def bigStrWrongReply = realGroup.execute("hscan ${bigStrKey} 0")
        long readsAfterWrong = oneSlot.bigStringFiles.readFileCountTotal
        long bytesAfterWrong = oneSlot.bigStringFiles.readByteLengthTotal

        def bigHhBadOptReply = realGroup.execute("hscan ${bigHhKey} 0 badopt")
        long readsAfterBadOpt = oneSlot.bigStringFiles.readFileCountTotal
        long bytesAfterBadOpt = oneSlot.bigStringFiles.readByteLengthTotal

        def bigHhValidReply = realGroup.execute("hscan ${bigHhKey} 0 count 10")
        long readsAfterValid = oneSlot.bigStringFiles.readFileCountTotal
        then:
        bigStrWrongReply == ErrorReply.WRONG_TYPE
        readsAfterWrong == 0
        bytesAfterWrong == 0
        bigHhBadOptReply == ErrorReply.SYNTAX
        readsAfterBadOpt == 0
        bytesAfterBadOpt == 0
        bigHhValidReply instanceof MultiBulkReply
        (((bigHhValidReply as MultiBulkReply).replies[1] as MultiBulkReply).replies[0] as BulkReply).asString() == 'big-field'
        readsAfterValid == 1

        cleanup:
        LocalPersist.instance.hashSaveMemberTogether = false
        localPersist?.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test hgetdel'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()
        def hGroup = new HGroup(null, null, null)
        hGroup.byPassGetSet = inMemoryGetSet
        hGroup.from(BaseCommand.mockAGroup())
        LocalPersist.instance.hashSaveMemberTogether = false

        when:
        def reply = hGroup.execute('hgetdel hashA FIELDS -1')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        reply = hGroup.execute('hgetdel hashA FIELDS abc field1')
        then:
        reply == ErrorReply.INVALID_INTEGER

        // bug 78.12: the number of fields must be greater than 0
        when:
        reply = hGroup.execute('hgetdel hashA FIELDS 0')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        reply = hGroup.execute('hgetdel hashA FIELDS 1 field extra')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = hGroup.execute('hgetdel >key FIELDS 1 field1')
        then:
        reply == ErrorReply.KEY_TOO_LONG

        when:
        reply = hGroup.execute('hgetdel hashA')
        then:
        reply == ErrorReply.FORMAT

        when:
        reply = hGroup.execute('hgetdel hashA notfields 1 field1')
        then:
        reply == ErrorReply.SYNTAX

        when:
        def tooLongField = new byte[CompressedValue.KEY_MAX_LENGTH + 1]
        Arrays.fill(tooLongField, (byte) 'a')
        reply = hGroup.execute('hgetdel hashA FIELDS 1 ' + new String(tooLongField))
        then:
        reply == ErrorReply.KEY_TOO_LONG

        when:
        reply = hGroup.execute('hgetdel hashA FIELDS 2 field1 field2')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 2
        (reply as MultiBulkReply).replies[0] == NilReply.INSTANCE
        (reply as MultiBulkReply).replies[1] == NilReply.INSTANCE

        when:
        def cvKeys = Mock.prepareCompressedValueList(1)[0]
        def rhk = new RedisHashKeys()
        rhk.add('field1')
        rhk.add('field2')
        rhk.add('field3')
        cvKeys.dictSeqOrSpType = CompressedValue.SP_TYPE_HASH
        cvKeys.compressedData = rhk.encode()
        inMemoryGetSet.put(slot, RedisHashKeys.keysKey('hashA'), 0, cvKeys)

        def cvField1 = Mock.prepareCompressedValueList(1)[0]
        cvField1.compressedData = 'value1'.bytes
        inMemoryGetSet.put(slot, RedisHashKeys.fieldKey('hashA', 'field1'), 0, cvField1)

        def cvField2 = Mock.prepareCompressedValueList(1)[0]
        cvField2.compressedData = 'value2'.bytes
        inMemoryGetSet.put(slot, RedisHashKeys.fieldKey('hashA', 'field2'), 0, cvField2)

        reply = hGroup.execute('hgetdel hashA FIELDS 2 field1 field2')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 2
        ((reply as MultiBulkReply).replies[0] as BulkReply).asString() == 'value1'
        ((reply as MultiBulkReply).replies[1] as BulkReply).asString() == 'value2'

        and:
        def keysCv = inMemoryGetSet.getBuf(slot, RedisHashKeys.keysKey('hashA'), 0, 0)
        def savedRHK = RedisHashKeys.decode(keysCv.cv().getCompressedData(), false)
        !savedRHK.contains('field1')
        !savedRHK.contains('field2')
        savedRHK.contains('field3')

        when:
        cvKeys = Mock.prepareCompressedValueList(1)[0]
        rhk = new RedisHashKeys()
        rhk.add('field1')
        rhk.add('field2')
        rhk.add('field3')
        cvKeys.dictSeqOrSpType = CompressedValue.SP_TYPE_HASH
        cvKeys.compressedData = rhk.encode()
        inMemoryGetSet.put(slot, RedisHashKeys.keysKey('hashA'), 0, cvKeys)

        cvField1 = Mock.prepareCompressedValueList(1)[0]
        cvField1.compressedData = 'value1'.bytes
        inMemoryGetSet.put(slot, RedisHashKeys.fieldKey('hashA', 'field1'), 0, cvField1)

        cvField2 = Mock.prepareCompressedValueList(1)[0]
        cvField2.compressedData = 'value2'.bytes
        inMemoryGetSet.put(slot, RedisHashKeys.fieldKey('hashA', 'field2'), 0, cvField2)

        reply = hGroup.execute('hgetdel hashA FIELDS 2 field1 nonexistent')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 2
        ((reply as MultiBulkReply).replies[0] as BulkReply).asString() == 'value1'
        (reply as MultiBulkReply).replies[1] == NilReply.INSTANCE

        when:
        LocalPersist.instance.hashSaveMemberTogether = true
        inMemoryGetSet.remove(slot, 'hashA')
        def cvRhh = Mock.prepareCompressedValueList(1)[0]
        cvRhh.dictSeqOrSpType = CompressedValue.SP_TYPE_HH
        def rhh = new RedisHH()
        rhh.put('field1', 'value1'.bytes)
        rhh.put('field2', 'value2'.bytes)
        rhh.put('field3', 'value3'.bytes)
        cvRhh.compressedData = rhh.encode()
        inMemoryGetSet.put(slot, 'hashA', 0, cvRhh)

        reply = hGroup.execute('hgetdel hashA FIELDS 2 field1 field2')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 2
        ((reply as MultiBulkReply).replies[0] as BulkReply).asString() == 'value1'
        ((reply as MultiBulkReply).replies[1] as BulkReply).asString() == 'value2'

        and:
        def rhhCv = inMemoryGetSet.getBuf(slot, 'hashA', 0, 0)
        def savedRhh = RedisHH.decode(rhhCv.cv().getCompressedData())
        savedRhh.get('field1') == null
        savedRhh.get('field2') == null
        savedRhh.get('field3') != null

        when: 'test HH mode rhh is null (key does not exist)'
        inMemoryGetSet.remove(slot, 'hashA')
        reply = hGroup.execute('hgetdel hashA FIELDS 1 field1')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 1
        (reply as MultiBulkReply).replies[0] == NilReply.INSTANCE

        // bug 78.8: the split layout stores the hash out of line, the type of the
        // main key must be checked, redis answers WRONGTYPE for another type
        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        putStringKey(inMemoryGetSet, slot, 'wrongTypeKey')
        reply = hGroup.execute('hgetdel wrongTypeKey fields 1 field')
        then:
        reply == ErrorReply.WRONG_TYPE
        cleanup:
        LocalPersist.instance.hashSaveMemberTogether = false
    }

    def 'test hgetex'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()
        def hGroup = new HGroup(null, null, null)
        hGroup.byPassGetSet = inMemoryGetSet
        hGroup.from(BaseCommand.mockAGroup())
        LocalPersist.instance.hashSaveMemberTogether = false

        when: 'test numFields negative'
        def reply = hGroup.execute('hgetex hashA FIELDS -1')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when: 'test extra args after fields'
        reply = hGroup.execute('hgetex hashA FIELDS 1 field extra')
        then:
        reply == ErrorReply.SYNTAX

        when: 'test format error - not enough args'
        reply = hGroup.execute('hgetex hashA')
        then:
        reply == ErrorReply.FORMAT

        when: 'test numFields invalid integer'
        reply = hGroup.execute('hgetex hashA FIELDS abc')
        then:
        reply == ErrorReply.INVALID_INTEGER

        // bug 78.12: the number of fields must be greater than 0
        when:
        reply = hGroup.execute('hgetex hashA FIELDS 0')
        then:
        reply == ErrorReply.INVALID_INTEGER

        // bug 78.11: the expire time must be validated
        when:
        reply = hGroup.execute('hgetex hashA EX -5 FIELDS 1 field1')
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message.contains('invalid expire time')

        when:
        reply = hGroup.execute('hgetex hashA PX -5 FIELDS 1 field1')
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message.contains('invalid expire time')

        when: 'test key too long'
        reply = hGroup.execute('hgetex >key FIELDS 1 field1')
        then:
        reply == ErrorReply.KEY_TOO_LONG

        when: 'test format error - fields count mismatch'
        reply = hGroup.execute('hgetex hashA FIELDS 2 field1')
        then:
        reply == ErrorReply.SYNTAX

        when: 'test rhk is null (key does not exist)'
        reply = hGroup.execute('hgetex nonexistent FIELDS 1 field1')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 1
        (reply as MultiBulkReply).replies[0] == NilReply.INSTANCE

        when: 'setup hash data for non-HH mode'
        def cvKeys = Mock.prepareCompressedValueList(1)[0]
        def rhk = new RedisHashKeys()
        rhk.add('field1')
        rhk.add('field2')
        cvKeys.dictSeqOrSpType = CompressedValue.SP_TYPE_HASH
        cvKeys.compressedData = rhk.encode()
        inMemoryGetSet.put(slot, RedisHashKeys.keysKey('hashA'), 0, cvKeys)

        def cvField1 = Mock.prepareCompressedValueList(1)[0]
        cvField1.compressedData = 'value1'.bytes
        inMemoryGetSet.put(slot, RedisHashKeys.fieldKey('hashA', 'field1'), 0, cvField1)

        def cvField2 = Mock.prepareCompressedValueList(1)[0]
        cvField2.compressedData = 'value2'.bytes
        inMemoryGetSet.put(slot, RedisHashKeys.fieldKey('hashA', 'field2'), 0, cvField2)

        reply = hGroup.execute('hgetex hashA FIELDS 2 field1 field2')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 2
        ((reply as MultiBulkReply).replies[0] as BulkReply).asString() == 'value1'
        ((reply as MultiBulkReply).replies[1] as BulkReply).asString() == 'value2'

        when: 'test EX option'
        reply = hGroup.execute('hgetex hashA EX 3600 FIELDS 1 field1')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 1
        ((reply as MultiBulkReply).replies[0] as BulkReply).asString() == 'value1'
        def keysCv = inMemoryGetSet.getBuf(slot, RedisHashKeys.keysKey('hashA'), 0, 0)
        def savedRHK = RedisHashKeys.decode(keysCv.cv().getCompressedData(), false)
        savedRHK.getCachedExpireAt('field1') > System.currentTimeMillis()

        when: 'test nonexistent field'
        reply = hGroup.execute('hgetex hashA FIELDS 2 field1 nonexistent')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 2
        ((reply as MultiBulkReply).replies[0] as BulkReply).asString() == 'value1'
        (reply as MultiBulkReply).replies[1] == NilReply.INSTANCE

        when: 'test EX with nonexistent field'
        reply = hGroup.execute('hgetex hashA EX 3600 FIELDS 2 field1 nonexistent')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 2
        ((reply as MultiBulkReply).replies[0] as BulkReply).asString() == 'value1'
        (reply as MultiBulkReply).replies[1] == NilReply.INSTANCE
        def keysCv2 = inMemoryGetSet.getBuf(slot, RedisHashKeys.keysKey('hashA'), 0, 0)
        def savedRHK2 = RedisHashKeys.decode(keysCv2.cv().getCompressedData(), false)
        savedRHK2.getCachedExpireAt('field1') > System.currentTimeMillis()

        when: 'test invalid EX value (non-integer)'
        reply = hGroup.execute('hgetex hashA EX abc FIELDS 1 field1')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when: 'test invalid PX value (non-integer)'
        reply = hGroup.execute('hgetex hashA PX abc FIELDS 1 field1')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when: 'test invalid EXAT value (non-integer)'
        reply = hGroup.execute('hgetex hashA EXAT abc FIELDS 1 field1')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when: 'test invalid PXAT value (non-integer)'
        reply = hGroup.execute('hgetex hashA PXAT abc FIELDS 1 field1')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when: 'test invalid expire option'
        reply = hGroup.execute('hgetex hashA XX 3600 FIELDS 1 field1')
        then:
        reply == ErrorReply.SYNTAX

        when: 'test missing FIELDS keyword after expire option'
        reply = hGroup.execute('hgetex hashA EX 3600 1 field1')
        then:
        reply == ErrorReply.SYNTAX

        when: 'test switch to HH mode'
        LocalPersist.instance.hashSaveMemberTogether = true
        inMemoryGetSet.remove(slot, 'hashA')
        def cvRhh = Mock.prepareCompressedValueList(1)[0]
        cvRhh.dictSeqOrSpType = CompressedValue.SP_TYPE_HH
        def rhh = new RedisHH()
        rhh.put('field1', 'value1'.bytes)
        rhh.put('field2', 'value2'.bytes)
        cvRhh.compressedData = rhh.encode()
        inMemoryGetSet.put(slot, 'hashA', 0, cvRhh)

        reply = hGroup.execute('hgetex hashA FIELDS 2 field1 field2')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 2
        ((reply as MultiBulkReply).replies[0] as BulkReply).asString() == 'value1'
        ((reply as MultiBulkReply).replies[1] as BulkReply).asString() == 'value2'

        when: 'test HH mode EX option'
        reply = hGroup.execute('hgetex hashA EX 3600 FIELDS 1 field1')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 1
        def rhhCv = inMemoryGetSet.getBuf(slot, 'hashA', 0, 0)
        def savedRhh = RedisHH.decode(rhhCv.cv().getCompressedData())
        savedRhh.getExpireAt('field1') > System.currentTimeMillis()

        when: 'test HH mode PX option'
        reply = hGroup.execute('hgetex hashA PX 3600000 FIELDS 1 field1')
        then:
        reply instanceof MultiBulkReply
        def rhhCvPx = inMemoryGetSet.getBuf(slot, 'hashA', 0, 0)
        def savedRhhPx = RedisHH.decode(rhhCvPx.cv().getCompressedData())
        savedRhhPx.getExpireAt('field1') > System.currentTimeMillis() + 3600000 - 10000

        when: 'test HH mode PXAT option'
        def pxatTime = System.currentTimeMillis() + 3600000
        reply = hGroup.execute('hgetex hashA PXAT ' + pxatTime + ' FIELDS 1 field1')
        then:
        reply instanceof MultiBulkReply
        def rhhCvPxat = inMemoryGetSet.getBuf(slot, 'hashA', 0, 0)
        def savedRhhPxat = RedisHH.decode(rhhCvPxat.cv().getCompressedData())
        savedRhhPxat.getExpireAt('field1') == pxatTime

        when: 'test HH mode EXAT option'
        def exatTime = ((System.currentTimeMillis() / 1000) as long) + 3600
        reply = hGroup.execute('hgetex hashA EXAT ' + exatTime + ' FIELDS 1 field1')
        then:
        reply instanceof MultiBulkReply
        def rhhCvExat = inMemoryGetSet.getBuf(slot, 'hashA', 0, 0)
        def savedRhhExat = RedisHH.decode(rhhCvExat.cv().getCompressedData())
        savedRhhExat.getExpireAt('field1') == exatTime * 1000

        when: 'test HH mode PERSIST option'
        reply = hGroup.execute('hgetex hashA PERSIST FIELDS 1 field1')
        then:
        reply instanceof MultiBulkReply
        def rhhCvPersist = inMemoryGetSet.getBuf(slot, 'hashA', 0, 0)
        def savedRhhPersist = RedisHH.decode(rhhCvPersist.cv().getCompressedData())
        savedRhhPersist.getExpireAt('field1') == 0

        when: 'test HH mode with null rhh (key does not exist)'
        inMemoryGetSet.remove(slot, 'hashA')
        reply = hGroup.execute('hgetex hashA EX 3600 FIELDS 1 field1')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 1
        (reply as MultiBulkReply).replies[0] == NilReply.INSTANCE

        // bug 78.8: the split layout stores the hash out of line, the type of the
        // main key must be checked, redis answers WRONGTYPE for another type
        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        putStringKey(inMemoryGetSet, slot, 'wrongTypeKey')
        reply = hGroup.execute('hgetex wrongTypeKey fields 1 field')
        then:
        reply == ErrorReply.WRONG_TYPE
        cleanup:
        LocalPersist.instance.hashSaveMemberTogether = false
    }

    def 'test hsetex'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()
        def hGroup = new HGroup(null, null, null)
        hGroup.byPassGetSet = inMemoryGetSet
        hGroup.from(BaseCommand.mockAGroup())
        LocalPersist.instance.hashSaveMemberTogether = false

        when:
        def reply = hGroup.execute('hsetex hashA FIELDS 2 field1 value1 field2 value2')
        then:
        reply == IntegerReply.REPLY_1

        // Verify fields were set
        def keysCv = inMemoryGetSet.getBuf(slot, RedisHashKeys.keysKey('hashA'), 0, 0)
        def savedRHK = RedisHashKeys.decode(keysCv.cv().getCompressedData(), false)
        savedRHK.contains('field1')
        savedRHK.contains('field2')

        def field1Cv = inMemoryGetSet.getBuf(slot, RedisHashKeys.fieldKey('hashA', 'field1'), 0, 0)
        new String(field1Cv.cv().getCompressedData()) == 'value1'

        when:
        LocalPersist.instance.hashSaveMemberTogether = true
        inMemoryGetSet.remove(slot, 'hashA')
        reply = hGroup.execute('hsetex hashA FIELDS 2 field1 value1 field2 value2')
        then:
        reply == IntegerReply.REPLY_1

        and:
        def rhhCv = inMemoryGetSet.getBuf(slot, 'hashA', 0, 0)
        def savedRhh = RedisHH.decode(rhhCv.cv().getCompressedData())
        savedRhh.get('field1') != null
        savedRhh.get('field2') != null

        when: 'test format error - not enough args'
        reply = hGroup.execute('hsetex hashA')
        then:
        reply == ErrorReply.FORMAT

        when: 'test key too long'
        reply = hGroup.execute('hsetex >key FIELDS 2 field1 value1 field2 value2')
        then:
        reply == ErrorReply.KEY_TOO_LONG

        // bug 78.12: the number of fields must be greater than 0
        when:
        reply = hGroup.execute('hsetex hashA FIELDS 0')
        then:
        reply == ErrorReply.FORMAT

        // bug 78.11: the expire time must be validated
        when:
        reply = hGroup.execute('hsetex hashA EX -5 FIELDS 1 field1 value1')
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message.contains('invalid expire time')

        when:
        reply = hGroup.execute('hsetex hashA EXAT -5 FIELDS 1 field1 value1')
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message.contains('invalid expire time')

        when: 'test fnx option - field does not exist so should set'
        reply = hGroup.execute('hsetex hashA fnx FIELDS 1 newfield newvalue')
        then:
        reply == IntegerReply.REPLY_1

        when: 'test fxx option - field exists so should set'
        reply = hGroup.execute('hsetex hashA fxx FIELDS 1 field1 newvalue')
        then:
        reply == IntegerReply.REPLY_1

        // bug 78.9: an expired field does not exist, redis answers 1 for fnx and
        // 0 for fxx
        when: 'split mode, the field exists and is live, fnx does not set it'
        LocalPersist.instance.hashSaveMemberTogether = false
        inMemoryGetSet.remove(slot, RedisHashKeys.keysKey('hashFnx'))
        inMemoryGetSet.remove(slot, RedisHashKeys.fieldKey('hashFnx', 'field'))
        hGroup.execute('hset hashFnx field value')
        reply = hGroup.execute('hsetex hashFnx fnx FIELDS 1 field value2')
        then:
        reply == IntegerReply.REPLY_0
        (hGroup.execute('hget hashFnx field') as BulkReply).asString() == 'value'

        when: 'split mode, the field exists and is live, fxx sets it'
        LocalPersist.instance.hashSaveMemberTogether = false
        inMemoryGetSet.remove(slot, RedisHashKeys.keysKey('hashFxx'))
        inMemoryGetSet.remove(slot, RedisHashKeys.fieldKey('hashFxx', 'field'))
        hGroup.execute('hset hashFxx field value')
        reply = hGroup.execute('hsetex hashFxx fxx FIELDS 1 field value2')
        then:
        reply == IntegerReply.REPLY_1
        (hGroup.execute('hget hashFxx field') as BulkReply).asString() == 'value2'

        when: 'split mode, the field is expired and fnx is used'
        LocalPersist.instance.hashSaveMemberTogether = false
        inMemoryGetSet.remove(slot, RedisHashKeys.keysKey('hashExpired'))
        inMemoryGetSet.remove(slot, RedisHashKeys.fieldKey('hashExpired', 'field'))
        hGroup.execute('hset hashExpired field value')
        hGroup.execute("hpexpireat hashExpired ${System.currentTimeMillis() - 60000} fields 1 field")
        reply = hGroup.execute('hsetex hashExpired fnx FIELDS 1 field value2')
        then:
        reply == IntegerReply.REPLY_1
        (hGroup.execute('hget hashExpired field') as BulkReply).asString() == 'value2'
        (hGroup.execute('hlen hashExpired') as IntegerReply).integer == 1

        when: 'split mode, the field is expired and fxx is used'
        inMemoryGetSet.remove(slot, RedisHashKeys.keysKey('hashExpired'))
        inMemoryGetSet.remove(slot, RedisHashKeys.fieldKey('hashExpired', 'field'))
        hGroup.execute('hset hashExpired field value')
        hGroup.execute("hpexpireat hashExpired ${System.currentTimeMillis() - 60000} fields 1 field")
        reply = hGroup.execute('hsetex hashExpired fxx FIELDS 1 field value2')
        then:
        reply == IntegerReply.REPLY_0
        hGroup.execute('hget hashExpired field') == NilReply.INSTANCE

        // bug 78.7: fnx and fxx are hash level conditions, all the fields are set
        // or none of them is set
        when: 'split mode, fnx with one existing field sets nothing'
        LocalPersist.instance.hashSaveMemberTogether = false
        inMemoryGetSet.remove(slot, RedisHashKeys.keysKey('hashFnxAll'))
        inMemoryGetSet.remove(slot, RedisHashKeys.fieldKey('hashFnxAll', 'a'))
        inMemoryGetSet.remove(slot, RedisHashKeys.fieldKey('hashFnxAll', 'b'))
        hGroup.execute('hset hashFnxAll a 1')
        reply = hGroup.execute('hsetex hashFnxAll fnx FIELDS 2 a 9 b 8')
        then:
        reply == IntegerReply.REPLY_0
        (hGroup.execute('hget hashFnxAll a') as BulkReply).asString() == '1'
        hGroup.execute('hget hashFnxAll b') == NilReply.INSTANCE

        when: 'split mode, fxx with one missing field sets nothing'
        inMemoryGetSet.remove(slot, RedisHashKeys.keysKey('hashFxxAll'))
        inMemoryGetSet.remove(slot, RedisHashKeys.fieldKey('hashFxxAll', 'a'))
        inMemoryGetSet.remove(slot, RedisHashKeys.fieldKey('hashFxxAll', 'b'))
        hGroup.execute('hset hashFxxAll a 1')
        reply = hGroup.execute('hsetex hashFxxAll fxx FIELDS 2 a 9 b 8')
        then:
        reply == IntegerReply.REPLY_0
        (hGroup.execute('hget hashFxxAll a') as BulkReply).asString() == '1'
        hGroup.execute('hget hashFxxAll b') == NilReply.INSTANCE

        when: 'HH mode, fnx with one existing field sets nothing'
        LocalPersist.instance.hashSaveMemberTogether = true
        inMemoryGetSet.remove(slot, 'hashFnxAllHH')
        hGroup.execute('hset hashFnxAllHH a 1')
        reply = hGroup.execute('hsetex hashFnxAllHH fnx FIELDS 2 a 9 b 8')
        then:
        reply == IntegerReply.REPLY_0
        (hGroup.execute('hget hashFnxAllHH a') as BulkReply).asString() == '1'
        hGroup.execute('hget hashFnxAllHH b') == NilReply.INSTANCE

        when: 'HH mode, fxx with one missing field sets nothing'
        inMemoryGetSet.remove(slot, 'hashFxxAllHH')
        hGroup.execute('hset hashFxxAllHH a 1')
        reply = hGroup.execute('hsetex hashFxxAllHH fxx FIELDS 2 a 9 b 8')
        then:
        reply == IntegerReply.REPLY_0
        (hGroup.execute('hget hashFxxAllHH a') as BulkReply).asString() == '1'
        hGroup.execute('hget hashFxxAllHH b') == NilReply.INSTANCE

        when: 'split mode, fxx on a key that does not exist sets nothing'
        LocalPersist.instance.hashSaveMemberTogether = false
        inMemoryGetSet.remove(slot, RedisHashKeys.keysKey('hashFxxNone'))
        reply = hGroup.execute('hsetex hashFxxNone fxx FIELDS 1 field value')
        then:
        reply == IntegerReply.REPLY_0
        hGroup.execute('hget hashFxxNone field') == NilReply.INSTANCE

        when: 'HH mode, fxx on a key that does not exist sets nothing'
        LocalPersist.instance.hashSaveMemberTogether = true
        inMemoryGetSet.remove(slot, 'hashFxxNoneHH')
        reply = hGroup.execute('hsetex hashFxxNoneHH fxx FIELDS 1 field value')
        then:
        reply == IntegerReply.REPLY_0
        hGroup.execute('hget hashFxxNoneHH field') == NilReply.INSTANCE

        when: 'test EX option invalid integer'
        reply = hGroup.execute('hsetex hashA EX abc FIELDS 1 field1 value1')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when: 'test PX option invalid integer'
        reply = hGroup.execute('hsetex hashA PX abc FIELDS 1 field1 value1')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when: 'test EXAT option invalid integer'
        reply = hGroup.execute('hsetex hashA EXAT abc FIELDS 1 field1 value1')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when: 'test PXAT option invalid integer'
        reply = hGroup.execute('hsetex hashA PXAT abc FIELDS 1 field1 value1')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when: 'test syntax error - missing fields keyword'
        reply = hGroup.execute('hsetex hashA EX 3600 1 field1 value1')
        then:
        reply == ErrorReply.SYNTAX

        when: 'test syntax error - numFields not integer'
        reply = hGroup.execute('hsetex hashA FIELDS abc field1 value1')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when: 'test syntax error - numFields negative'
        reply = hGroup.execute('hsetex hashA FIELDS -1 field1 value1')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when: 'test syntax error - field count mismatch'
        reply = hGroup.execute('hsetex hashA FIELDS 2 field1')
        then:
        reply == ErrorReply.SYNTAX

        when: 'test field too long'
        def tooLongField = new byte[CompressedValue.KEY_MAX_LENGTH + 1]
        Arrays.fill(tooLongField, (byte) 'a')
        reply = hGroup.execute('hsetex hashA FIELDS 1 ' + new String(tooLongField) + ' value1')
        then:
        reply == ErrorReply.KEY_TOO_LONG

        when: 'test keepttl option'
        reply = hGroup.execute('hsetex hashA keepttl FIELDS 1 field1 newvalue')
        then:
        reply == IntegerReply.REPLY_1

        when: 'test normal mode with EX option'
        reply = hGroup.execute('hsetex hashA EX 3600 FIELDS 1 field1 newvalue')
        then:
        reply == IntegerReply.REPLY_1

        when: 'test normal mode with PX option'
        reply = hGroup.execute('hsetex hashA PX 3600000 FIELDS 1 field1 newvalue')
        then:
        reply == IntegerReply.REPLY_1

        when: 'test normal mode with PXAT option'
        def pxatTime = System.currentTimeMillis() + 3600000
        reply = hGroup.execute('hsetex hashA PXAT ' + pxatTime + ' FIELDS 1 field1 newvalue')
        then:
        reply == IntegerReply.REPLY_1

        when: 'test normal mode with EXAT option'
        def exatTime = ((System.currentTimeMillis() / 1000) as long) + 3600
        reply = hGroup.execute('hsetex hashA EXAT ' + exatTime + ' FIELDS 1 field1 newvalue')
        then:
        reply == IntegerReply.REPLY_1

        when: 'test HH mode with EX option'
        reply = hGroup.execute('hsetex hashA EX 3600 FIELDS 1 field1 newvalue')
        then:
        reply == IntegerReply.REPLY_1

        when: 'test HH mode with PX option'
        reply = hGroup.execute('hsetex hashA PX 3600000 FIELDS 1 field1 newvalue')
        then:
        reply == IntegerReply.REPLY_1

        when: 'test HH mode with PXAT option'
        pxatTime = System.currentTimeMillis() + 3600000
        reply = hGroup.execute('hsetex hashA PXAT ' + pxatTime + ' FIELDS 1 field1 newvalue')
        then:
        reply == IntegerReply.REPLY_1

        when: 'test HH mode with EXAT option'
        exatTime = ((System.currentTimeMillis() / 1000) as long) + 3600
        reply = hGroup.execute('hsetex hashA EXAT ' + exatTime + ' FIELDS 1 field1 newvalue')
        then:
        reply == IntegerReply.REPLY_1

        when: 'test HH mode with keepttl option'
        reply = hGroup.execute('hsetex hashA keepttl FIELDS 1 field1 newvalue')
        then:
        reply == IntegerReply.REPLY_1

        // bug 78.6: keepttl retains the ttl of the field, like redis does
        when: 'split mode, keepttl keeps the field ttl'
        LocalPersist.instance.hashSaveMemberTogether = false
        inMemoryGetSet.remove(slot, RedisHashKeys.keysKey('hashKeep'))
        inMemoryGetSet.remove(slot, RedisHashKeys.fieldKey('hashKeep', 'field'))
        hGroup.execute('hsetex hashKeep EX 60 FIELDS 1 field v1')
        def keepTtlBefore = (hGroup.execute('httl hashKeep fields 1 field') as MultiBulkReply).replies[0]
        hGroup.execute('hsetex hashKeep keepttl FIELDS 1 field v2')
        def keepTtlAfter = (hGroup.execute('httl hashKeep fields 1 field') as MultiBulkReply).replies[0]
        then:
        (keepTtlBefore as IntegerReply).integer > 0
        (keepTtlAfter as IntegerReply).integer > 0
        (keepTtlAfter as IntegerReply).integer <= (keepTtlBefore as IntegerReply).integer
        (hGroup.execute('hget hashKeep field') as BulkReply).asString() == 'v2'

        when: 'split mode, the cached ttl is over but the field is alive'
        LocalPersist.instance.hashSaveMemberTogether = false
        inMemoryGetSet.remove(slot, RedisHashKeys.keysKey('hashKeepStale'))
        inMemoryGetSet.remove(slot, RedisHashKeys.fieldKey('hashKeepStale', 'field'))
        // the index caches a ttl that is already over
        def cvKeysStale = Mock.prepareCompressedValueList(1)[0]
        cvKeysStale.dictSeqOrSpType = CompressedValue.SP_TYPE_HASH
        def rhkStale = new RedisHashKeys()
        rhkStale.add('field')
        rhkStale.putCachedExpireAt('field', System.currentTimeMillis() - 60000)
        cvKeysStale.compressedData = rhkStale.encode()
        inMemoryGetSet.put(slot, RedisHashKeys.keysKey('hashKeepStale'), 0, cvKeysStale)
        // the field cv is alive
        def cvFieldStale = Mock.prepareCompressedValueList(1)[0]
        cvFieldStale.compressedData = 'v1'.bytes
        inMemoryGetSet.put(slot, RedisHashKeys.fieldKey('hashKeepStale', 'field'), 0, cvFieldStale)
        reply = hGroup.execute('hsetex hashKeepStale keepttl FIELDS 1 field v2')
        then:
        reply == IntegerReply.REPLY_1
        (hGroup.execute('hget hashKeepStale field') as BulkReply).asString() == 'v2'
        def keepStaleTtl = (hGroup.execute('httl hashKeepStale fields 1 field') as MultiBulkReply).replies[0]
        (keepStaleTtl as IntegerReply).integer == -1

        when: 'HH mode, keepttl keeps the field ttl'
        LocalPersist.instance.hashSaveMemberTogether = true
        inMemoryGetSet.remove(slot, 'hashKeepHH')
        hGroup.execute('hsetex hashKeepHH EX 60 FIELDS 1 field v1')
        def keepTtlBeforeHH = (hGroup.execute('httl hashKeepHH fields 1 field') as MultiBulkReply).replies[0]
        hGroup.execute('hsetex hashKeepHH keepttl FIELDS 1 field v2')
        def keepTtlAfterHH = (hGroup.execute('httl hashKeepHH fields 1 field') as MultiBulkReply).replies[0]
        then:
        (keepTtlBeforeHH as IntegerReply).integer > 0
        (keepTtlAfterHH as IntegerReply).integer > 0
        (keepTtlAfterHH as IntegerReply).integer <= (keepTtlBeforeHH as IntegerReply).integer
        (hGroup.execute('hget hashKeepHH field') as BulkReply).asString() == 'v2'

        when: 'split mode, keepttl on a field without a ttl keeps it without a ttl'
        LocalPersist.instance.hashSaveMemberTogether = false
        inMemoryGetSet.remove(slot, RedisHashKeys.keysKey('hashKeepNoTtl'))
        inMemoryGetSet.remove(slot, RedisHashKeys.fieldKey('hashKeepNoTtl', 'field'))
        hGroup.execute('hset hashKeepNoTtl field v1')
        hGroup.execute('hsetex hashKeepNoTtl keepttl FIELDS 1 field v2')
        def keepNoTtl = (hGroup.execute('httl hashKeepNoTtl fields 1 field') as MultiBulkReply).replies[0]
        then:
        (keepNoTtl as IntegerReply).integer == -1
        (hGroup.execute('hget hashKeepNoTtl field') as BulkReply).asString() == 'v2'

        when: 'split mode, keepttl on an expired field sets the value without a ttl'
        LocalPersist.instance.hashSaveMemberTogether = false
        inMemoryGetSet.remove(slot, RedisHashKeys.keysKey('hashKeepExpired'))
        inMemoryGetSet.remove(slot, RedisHashKeys.fieldKey('hashKeepExpired', 'field'))
        hGroup.execute('hsetex hashKeepExpired EX 60 FIELDS 1 field v1')
        hGroup.execute("hpexpireat hashKeepExpired ${System.currentTimeMillis() - 60000} fields 1 field")
        hGroup.execute('hsetex hashKeepExpired keepttl FIELDS 1 field v2')
        def keepExpiredTtl = (hGroup.execute('httl hashKeepExpired fields 1 field') as MultiBulkReply).replies[0]
        then:
        (keepExpiredTtl as IntegerReply).integer == -1
        (hGroup.execute('hget hashKeepExpired field') as BulkReply).asString() == 'v2'

        // bug 78.8: the split layout stores the hash out of line, the type of the
        // main key must be checked, redis answers WRONGTYPE for another type
        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        putStringKey(inMemoryGetSet, slot, 'wrongTypeKey')
        reply = hGroup.execute('hsetex wrongTypeKey fields 1 field value')
        then:
        reply == ErrorReply.WRONG_TYPE
        cleanup:
        LocalPersist.instance.hashSaveMemberTogether = false
    }

    def 'test hsetnx'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def hGroup = new HGroup(null, null, null)
        hGroup.byPassGetSet = inMemoryGetSet
        hGroup.from(BaseCommand.mockAGroup())

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        inMemoryGetSet.remove(slot, RedisHashKeys.keysKey('a'))
        def reply = hGroup.execute('hsetnx a field value')
        then:
        reply == IntegerReply.REPLY_1

        when:
        LocalPersist.instance.hashSaveMemberTogether = true
        inMemoryGetSet.remove(slot, 'a')
        reply = hGroup.execute('hsetnx a field value')
        then:
        reply == IntegerReply.REPLY_1

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        reply = hGroup.execute('hsetnx a field value')
        then:
        reply == IntegerReply.REPLY_0

        when:
        LocalPersist.instance.hashSaveMemberTogether = true
        reply = hGroup.execute('hsetnx a field value')
        then:
        reply == IntegerReply.REPLY_0

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        reply = hGroup.execute('hsetnx >key field value')
        then:
        reply == ErrorReply.KEY_TOO_LONG

        when:
        reply = hGroup.execute('hsetnx a >key value')
        then:
        reply == ErrorReply.KEY_TOO_LONG

        when:
        reply = hGroup.execute('hsetnx a field >value')
        then:
        reply == ErrorReply.VALUE_TOO_LONG

        // bug 78.13: an empty field name and an empty value are valid
        when: 'split mode, an empty value'
        LocalPersist.instance.hashSaveMemberTogether = false
        inMemoryGetSet.remove(slot, RedisHashKeys.keysKey('hashNxEmpty'))
        reply = hGroup.execute('hsetnx hashNxEmpty field _0')
        then:
        reply == IntegerReply.REPLY_1
        (hGroup.execute('hget hashNxEmpty field') as BulkReply).asString() == ''

        when: 'HH mode, an empty value'
        LocalPersist.instance.hashSaveMemberTogether = true
        inMemoryGetSet.remove(slot, 'hashNxEmptyHH')
        reply = hGroup.execute('hsetnx hashNxEmptyHH field _0')
        then:
        reply == IntegerReply.REPLY_1
        (hGroup.execute('hget hashNxEmptyHH field') as BulkReply).asString() == ''

        // bug 78.9: an expired field does not exist, redis creates it again
        when: 'split mode, the field is expired'
        LocalPersist.instance.hashSaveMemberTogether = false
        inMemoryGetSet.remove(slot, RedisHashKeys.keysKey('hashExpired'))
        inMemoryGetSet.remove(slot, RedisHashKeys.fieldKey('hashExpired', 'field'))
        hGroup.execute('hset hashExpired field value')
        hGroup.execute("hpexpireat hashExpired ${System.currentTimeMillis() - 60000} fields 1 field")
        reply = hGroup.execute('hsetnx hashExpired field value2')
        then:
        reply == IntegerReply.REPLY_1
        (hGroup.execute('hget hashExpired field') as BulkReply).asString() == 'value2'
        // the field is live again, the stale cached ttl must not hide it
        (hGroup.execute('hlen hashExpired') as IntegerReply).integer == 1

        // bug 78.8: the split layout stores the hash out of line, the type of the
        // main key must be checked, redis answers WRONGTYPE for another type
        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        putStringKey(inMemoryGetSet, slot, 'wrongTypeKey')
        reply = hGroup.execute('hsetnx wrongTypeKey field value')
        then:
        reply == ErrorReply.WRONG_TYPE
    }

    def 'test hvals'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def hGroup = new HGroup(null, null, null)
        hGroup.byPassGetSet = inMemoryGetSet
        hGroup.from(BaseCommand.mockAGroup())

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        inMemoryGetSet.remove(slot, RedisHashKeys.keysKey('a'))
        def reply = hGroup.execute('hvals a')
        then:
        reply == MultiBulkReply.EMPTY

        when:
        LocalPersist.instance.hashSaveMemberTogether = true
        inMemoryGetSet.remove(slot, 'a')
        reply = hGroup.execute('hvals a')
        then:
        reply == MultiBulkReply.EMPTY

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        def cvKeys = Mock.prepareCompressedValueList(1)[0]
        cvKeys.dictSeqOrSpType = CompressedValue.SP_TYPE_HASH
        def rhk = new RedisHashKeys()
        cvKeys.compressedData = rhk.encode()
        inMemoryGetSet.put(slot, RedisHashKeys.keysKey('a'), 0, cvKeys)
        reply = hGroup.execute('hvals a')
        then:
        reply == MultiBulkReply.EMPTY

        when:
        LocalPersist.instance.hashSaveMemberTogether = true
        def cvRhh = Mock.prepareCompressedValueList(1)[0]
        cvRhh.dictSeqOrSpType = CompressedValue.SP_TYPE_HH
        def rhh = new RedisHH()
        cvRhh.compressedData = rhh.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvRhh)
        reply = hGroup.execute('hvals a')
        then:
        reply == MultiBulkReply.EMPTY

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        rhk.add('field')
        cvKeys.compressedData = rhk.encode()
        inMemoryGetSet.put(slot, RedisHashKeys.keysKey('a'), 0, cvKeys)
        reply = hGroup.execute('hvals a')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 1
        (reply as MultiBulkReply).replies[0] == NilReply.INSTANCE

        when:
        LocalPersist.instance.hashSaveMemberTogether = true
        rhh.put('field', ' '.bytes)
        cvRhh.compressedData = rhh.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvRhh)
        reply = hGroup.execute('hvals a')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 1
        (reply as MultiBulkReply).replies[0] instanceof BulkReply
        ((reply as MultiBulkReply).replies[0] as BulkReply).asString() == ' '

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        def cvField = Mock.prepareCompressedValueList(1)[0]
        inMemoryGetSet.put(slot, RedisHashKeys.fieldKey('a', 'field'), 0, cvField)
        reply = hGroup.execute('hvals a')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 1
        (reply as MultiBulkReply).replies[0] instanceof BulkReply
        ((reply as MultiBulkReply).replies[0] as BulkReply).asString() == new String(cvField.compressedData)

        when:
        reply = hGroup.execute('hvals >key')
        then:
        reply == ErrorReply.KEY_TOO_LONG
        // bug 78.8: the split layout stores the hash out of line, the type of the
        // main key must be checked, redis answers WRONGTYPE for another type
        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        putStringKey(inMemoryGetSet, slot, 'wrongTypeKey')
        reply = hGroup.execute('hvals wrongTypeKey')
        then:
        reply == ErrorReply.WRONG_TYPE
    }

    def 'test httl'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def hGroup = new HGroup(null, null, null)
        hGroup.byPassGetSet = inMemoryGetSet
        hGroup.from(BaseCommand.mockAGroup())

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        def reply = hGroup.execute('httl a fields 3 field0 field1 field2')
        then:
        reply instanceof MultiBulkReply

        when:
        def cvKeys = Mock.prepareCompressedValueList(1)[0]
        cvKeys.dictSeqOrSpType = CompressedValue.SP_TYPE_HASH
        def rhk = new RedisHashKeys()
        rhk.add('field0')
        rhk.add('field1')
        cvKeys.compressedData = rhk.encode()
        inMemoryGetSet.put(slot, RedisHashKeys.keysKey('a'), 0, cvKeys)
        reply = hGroup.execute('httl a fields 3 field0 field1 field2')
        then:
        reply instanceof MultiBulkReply

        when:
        def cvField0 = Mock.prepareCompressedValueList(1)[0]
        inMemoryGetSet.put(slot, RedisHashKeys.fieldKey('a', 'field0'), 0, cvField0)
        def cvField1 = Mock.prepareCompressedValueList(1)[0]
        inMemoryGetSet.put(slot, RedisHashKeys.fieldKey('a', 'field1'), 0, cvField1)
        reply = hGroup.execute('httl a fields 3 field0 field1 field2')
        reply = hGroup.execute('hpttl a fields 3 field0 field1 field2')
        then:
        reply instanceof MultiBulkReply

        when:
        reply = hGroup.execute('hexpiretime a fields 3 field0 field1 field2')
        then:
        reply instanceof MultiBulkReply

        when:
        reply = hGroup.execute('hpexpiretime a fields 3 field0 field1 field2')
        then:
        reply instanceof MultiBulkReply

        when:
        reply = hGroup.execute('hpersist a fields 3 field0 field1 field2')
        then:
        reply instanceof MultiBulkReply

        when:
        cvField0.expireAt = System.currentTimeMillis() + 1000 * 10
        cvField1.expireAt = System.currentTimeMillis() + 1000 * 10
        inMemoryGetSet.put(slot, RedisHashKeys.fieldKey('a', 'field0'), 0, cvField0)
        inMemoryGetSet.put(slot, RedisHashKeys.fieldKey('a', 'field1'), 0, cvField1)
        reply = hGroup.execute('hpersist a fields 3 field0 field1 field2')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies[0] == IntegerReply.REPLY_1
        (reply as MultiBulkReply).replies[1] == IntegerReply.REPLY_1
        (reply as MultiBulkReply).replies[2] == HGroup.FIELD_NOT_FOUND

        when:
        cvField0.expireAt = System.currentTimeMillis() + 1000 * 10
        inMemoryGetSet.put(slot, RedisHashKeys.fieldKey('a', 'field0'), 0, cvField0)
        reply = hGroup.execute('httl a fields 1 field0')
        reply = hGroup.execute('hpttl a fields 1 field0')
        reply = hGroup.execute('hexpiretime a fields 1 field0')
        reply = hGroup.execute('hpexpiretime a fields 1 field0')
        then:
        reply instanceof MultiBulkReply

        when:
        LocalPersist.instance.hashSaveMemberTogether = true
        reply = hGroup.execute('httl a fields 3 field0 field1 field2')
        then:
        reply instanceof MultiBulkReply

        when:
        def cvRhh = Mock.prepareCompressedValueList(1)[0]
        cvRhh.dictSeqOrSpType = CompressedValue.SP_TYPE_HH
        def rhh = new RedisHH()
        cvRhh.compressedData = rhh.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvRhh)
        reply = hGroup.execute('httl a fields 3 field0 field1 field2')
        then:
        reply instanceof MultiBulkReply

        when:
        rhh.put('field0', ' '.bytes)
        rhh.put('field1', ' '.bytes, System.currentTimeMillis() + 1000 * 10)
        cvRhh.compressedData = rhh.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvRhh)
        reply = hGroup.execute('httl a fields 3 field0 field1 field2')
        reply = hGroup.execute('hpttl a fields 3 field0 field1 field2')
        then:
        reply instanceof MultiBulkReply

        when:
        reply = hGroup.execute('hexpiretime a fields 3 field0 field1 field2')
        then:
        reply instanceof MultiBulkReply

        when:
        reply = hGroup.execute('hpexpiretime a fields 3 field0 field1 field2')
        then:
        reply instanceof MultiBulkReply

        when:
        reply = hGroup.execute('hpersist a fields 3 field0 field1 field2')
        then:
        reply instanceof MultiBulkReply

        when:
        reply = hGroup.execute('httl a fields 3 field0 field1')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = hGroup.execute('httl a fields 3x field0 field1 field2')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        reply = hGroup.execute('httl a fieldsx 3 field0 field1 field2')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = hGroup.execute('httl a fields 3')
        then:
        reply == ErrorReply.FORMAT

        // bug 78.12: the numfields argument must not overflow and the field count
        // must match the number of arguments
        when:
        reply = hGroup.execute('httl a fields 2147483645 field0')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = hGroup.execute('httl a fields 3 field0 field1 field2 extra')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = hGroup.execute('httl >key fields 1 field0')
        then:
        reply == ErrorReply.KEY_TOO_LONG

        when:
        reply = hGroup.execute('httl a fields 1 >key')
        then:
        reply == ErrorReply.KEY_TOO_LONG
        // bug 78.8: the split layout stores the hash out of line, the type of the
        // main key must be checked, redis answers WRONGTYPE for another type
        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        putStringKey(inMemoryGetSet, slot, 'wrongTypeKey')
        reply = hGroup.execute('httl wrongTypeKey fields 1 field')
        then:
        reply == ErrorReply.WRONG_TYPE
    }

    def 'test hexpire'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def hGroup = new HGroup(null, null, null)
        hGroup.byPassGetSet = inMemoryGetSet
        hGroup.from(BaseCommand.mockAGroup())

        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        def reply = hGroup.execute('hexpire a 10 fields 3 field0 field1 field2')
        then:
        reply instanceof MultiBulkReply

        when:
        def cvKeys = Mock.prepareCompressedValueList(1)[0]
        cvKeys.dictSeqOrSpType = CompressedValue.SP_TYPE_HASH
        def rhk = new RedisHashKeys()
        rhk.add('field0')
        rhk.add('field1')
        cvKeys.compressedData = rhk.encode()
        inMemoryGetSet.put(slot, RedisHashKeys.keysKey('a'), 0, cvKeys)
        reply = hGroup.execute('hexpire a 10 fields 3 field0 field1 field2')
        then:
        reply instanceof MultiBulkReply

        when:
        def cvField0 = Mock.prepareCompressedValueList(1)[0]
        inMemoryGetSet.put(slot, RedisHashKeys.fieldKey('a', 'field0'), 0, cvField0)
        def cvField1 = Mock.prepareCompressedValueList(1)[0]
        inMemoryGetSet.put(slot, RedisHashKeys.fieldKey('a', 'field1'), 0, cvField1)
        reply = hGroup.execute('hexpire a 10 fields 3 field0 field1 field2')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 3
        (reply as MultiBulkReply).replies[0] == IntegerReply.REPLY_1
        (reply as MultiBulkReply).replies[1] == IntegerReply.REPLY_1
        (reply as MultiBulkReply).replies[2] == HGroup.FIELD_NOT_FOUND

        when:
        reply = hGroup.execute('hexpireat a ' + (System.currentTimeMillis() / 1000 + 10).intValue() + ' fields 3 field0 field1 field2')
        then:
        reply instanceof MultiBulkReply

        when:
        reply = hGroup.execute('hpexpire a 10000 fields 3 field0 field1 field2')
        then:
        reply instanceof MultiBulkReply

        when:
        reply = hGroup.execute('hpexpireat a ' + (System.currentTimeMillis() + 10000) + ' fields 3 field0 field1 field2')
        then:
        reply instanceof MultiBulkReply

        when:
        LocalPersist.instance.hashSaveMemberTogether = true
        reply = hGroup.execute('hexpire a 10 fields 3 field0 field1 field2')
        then:
        reply instanceof MultiBulkReply

        when:
        def cvRhh = Mock.prepareCompressedValueList(1)[0]
        cvRhh.dictSeqOrSpType = CompressedValue.SP_TYPE_HH
        def rhh = new RedisHH()
        cvRhh.compressedData = rhh.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvRhh)
        reply = hGroup.execute('hexpire a 10 fields 3 field0 field1 field2')
        then:
        reply instanceof MultiBulkReply

        when:
        rhh.put('field0', ' '.bytes)
        rhh.put('field1', ' '.bytes)
        cvRhh.compressedData = rhh.encode()
        inMemoryGetSet.put(slot, 'a', 0, cvRhh)
        reply = hGroup.execute('hexpire a 10 fields 3 field0 field1 field2')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 3
        (reply as MultiBulkReply).replies[0] == IntegerReply.REPLY_1
        (reply as MultiBulkReply).replies[1] == IntegerReply.REPLY_1
        (reply as MultiBulkReply).replies[2] == HGroup.FIELD_NOT_FOUND

        when:
        reply = hGroup.execute('hexpireat a ' + (System.currentTimeMillis() / 1000 + 10).intValue() + ' fields 3 field0 field1 field2')
        then:
        reply instanceof MultiBulkReply

        when:
        reply = hGroup.execute('hpexpire a 10000 fields 3 field0 field1 field2')
        then:
        reply instanceof MultiBulkReply

        when:
        reply = hGroup.execute('hpexpireat a ' + (System.currentTimeMillis() + 10000) + ' fields 3 field0 field1 field2')
        then:
        reply instanceof MultiBulkReply

        // Test NX option
        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        cvField0.expireAt = System.currentTimeMillis() + 1000 * 10
        cvField1.expireAt = CompressedValue.NO_EXPIRE
        inMemoryGetSet.put(slot, RedisHashKeys.fieldKey('a', 'field0'), 0, cvField0)
        inMemoryGetSet.put(slot, RedisHashKeys.fieldKey('a', 'field1'), 0, cvField1)
        reply = hGroup.execute('hexpire a 20 nx fields 3 field0 field1 field2')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 3
        (reply as MultiBulkReply).replies[0] == IntegerReply.REPLY_0
        (reply as MultiBulkReply).replies[1] == IntegerReply.REPLY_1
        (reply as MultiBulkReply).replies[2] == HGroup.FIELD_NOT_FOUND

        // Test XX option
        when:
        cvField0.expireAt = CompressedValue.NO_EXPIRE
        inMemoryGetSet.put(slot, RedisHashKeys.fieldKey('a', 'field0'), 0, cvField0)
        reply = hGroup.execute('hexpire a 20 xx fields 1 field0')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 1
        (reply as MultiBulkReply).replies[0] == IntegerReply.REPLY_0  // field0 has no expire

        // Test GT option
        when:
        cvField0.expireAt = System.currentTimeMillis() + 1000 * 5  // 5 seconds
        inMemoryGetSet.put(slot, RedisHashKeys.fieldKey('a', 'field0'), 0, cvField0)
        reply = hGroup.execute('hexpire a 3 gt fields 1 field0')  // 3 seconds < 5 seconds
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 1
        (reply as MultiBulkReply).replies[0] == IntegerReply.REPLY_0  // 3 < 5, so no update

        when:
        reply = hGroup.execute('hexpire a 10 gt fields 1 field0')  // 10 seconds > 5 seconds
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 1
        (reply as MultiBulkReply).replies[0] == IntegerReply.REPLY_1  // 10 > 5, so update

        // Test LT option
        when:
        cvField0.expireAt = System.currentTimeMillis() + 1000 * 20  // 20 seconds
        inMemoryGetSet.put(slot, RedisHashKeys.fieldKey('a', 'field0'), 0, cvField0)
        reply = hGroup.execute('hexpire a 25 lt fields 1 field0')  // 25 seconds > 20 seconds
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 1
        (reply as MultiBulkReply).replies[0] == IntegerReply.REPLY_0  // 25 > 20, so no update

        when:
        reply = hGroup.execute('hexpire a 10 lt fields 1 field0')  // 10 seconds < 20 seconds
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 1
        (reply as MultiBulkReply).replies[0] == IntegerReply.REPLY_1  // 10 < 20, so update

        // Test error cases
        when:
        reply = hGroup.execute('hexpire a 10x fields 3 field0 field1 field2')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        reply = hGroup.execute('hexpire a 10 fieldx 3 field0 field1 field2')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = hGroup.execute('hexpire a 10 fields 3x field0 field1 field2')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        reply = hGroup.execute('hexpire a 10 fields 3 field0 field1')
        then:
        reply == ErrorReply.SYNTAX

        // bug 78.12: the numfields argument must not overflow and the field count
        // must match the number of arguments
        when:
        reply = hGroup.execute('hexpire a 10 fields 2147483647 field0')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = hGroup.execute('hexpire a 10 fields 1 field0 extra')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = hGroup.execute('hexpire >key 10 fields 1 field0')
        then:
        reply == ErrorReply.KEY_TOO_LONG

        when:
        reply = hGroup.execute('hexpire a 10 fields 1 >key')
        then:
        reply == ErrorReply.KEY_TOO_LONG
        // bug 78.8: the split layout stores the hash out of line, the type of the
        // main key must be checked, redis answers WRONGTYPE for another type
        when:
        LocalPersist.instance.hashSaveMemberTogether = false
        putStringKey(inMemoryGetSet, slot, 'wrongTypeKey')
        reply = hGroup.execute('hexpire wrongTypeKey 10 fields 1 field')
        then:
        reply == ErrorReply.WRONG_TYPE

        // bug 78.11: the time must be validated and a time in the past deletes
        // the field and answers 2, like redis does
        when: 'a negative relative time'
        reply = hGroup.execute('hexpire b -5 fields 1 field0')
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message.contains('invalid expire time')

        when: 'a time that overflows'
        reply = hGroup.execute('hexpire b 9999999999999999 fields 1 field0')
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message.contains('invalid expire time')

        when: 'a negative absolute time'
        reply = hGroup.execute('hexpireat b -1 fields 1 field0')
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message.contains('invalid expire time')

        when: 'a millisecond time that overflows'
        reply = hGroup.execute('hpexpire b 9223372036854775807 fields 1 field0')
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message.contains('invalid expire time')

        when: 'an absolute time that overflows'
        reply = hGroup.execute('hexpireat b 9223372036854775807 fields 1 field0')
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message.contains('invalid expire time')

        when: 'a time in the past deletes the field and answers 2, split mode'
        LocalPersist.instance.hashSaveMemberTogether = false
        def cvKeysB = Mock.prepareCompressedValueList(1)[0]
        cvKeysB.dictSeqOrSpType = CompressedValue.SP_TYPE_HASH
        def rhkB = new RedisHashKeys()
        rhkB.add('field0')
        cvKeysB.compressedData = rhkB.encode()
        inMemoryGetSet.put(slot, RedisHashKeys.keysKey('b'), 0, cvKeysB)
        def cvFieldB = Mock.prepareCompressedValueList(1)[0]
        inMemoryGetSet.put(slot, RedisHashKeys.fieldKey('b', 'field0'), 0, cvFieldB)
        reply = hGroup.execute('hexpireat b 1 fields 1 field0')
        then:
        reply instanceof MultiBulkReply
        ((reply as MultiBulkReply).replies[0] as IntegerReply).integer == 2
        hGroup.execute('hget b field0') == NilReply.INSTANCE
        hGroup.execute('hlen b') == IntegerReply.REPLY_0

        when: 'a time in the past deletes the field and answers 2, HH mode'
        LocalPersist.instance.hashSaveMemberTogether = true
        def cvRhhB = Mock.prepareCompressedValueList(1)[0]
        cvRhhB.dictSeqOrSpType = CompressedValue.SP_TYPE_HH
        def rhhB = new RedisHH()
        rhhB.put('field0', ' '.bytes)
        cvRhhB.compressedData = rhhB.encode()
        inMemoryGetSet.put(slot, 'b', 0, cvRhhB)
        reply = hGroup.execute('hexpireat b 1 fields 1 field0')
        then:
        reply instanceof MultiBulkReply
        ((reply as MultiBulkReply).replies[0] as IntegerReply).integer == 2
        hGroup.execute('hget b field0') == NilReply.INSTANCE
        hGroup.execute('hlen b') == IntegerReply.REPLY_0

        when: 'HH mode, the condition is not met'
        LocalPersist.instance.hashSaveMemberTogether = true
        def cvRhhC = Mock.prepareCompressedValueList(1)[0]
        cvRhhC.dictSeqOrSpType = CompressedValue.SP_TYPE_HH
        def rhhC = new RedisHH()
        rhhC.put('field0', ' '.bytes, System.currentTimeMillis() + 10000)
        cvRhhC.compressedData = rhhC.encode()
        inMemoryGetSet.put(slot, 'c', 0, cvRhhC)
        reply = hGroup.execute('hexpire c 20 nx fields 1 field0')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies[0] == IntegerReply.REPLY_0

        cleanup:
        LocalPersist.instance.hashSaveMemberTogether = false
    }

    def 'test hexpire writes cache and persists to cv storage'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()
        def hGroup = new HGroup(null, null, null)
        hGroup.byPassGetSet = inMemoryGetSet
        hGroup.from(BaseCommand.mockAGroup())

        // Set up hash with 2 fields
        def cvKeys = Mock.prepareCompressedValueList(1)[0]
        def rhk = new RedisHashKeys()
        rhk.add('field0')
        rhk.add('field1')
        cvKeys.dictSeqOrSpType = CompressedValue.SP_TYPE_HASH
        def encoded = rhk.encodeButDoNotCompress()
        cvKeys.compressedData = encoded
        inMemoryGetSet.put(slot, RedisHashKeys.keysKey('hashA'), 0, cvKeys)

        def cvField0 = Mock.prepareCompressedValueList(1)[0]
        cvField0.compressedData = 'val0'.bytes
        cvField0.setExpireAt(CompressedValue.NO_EXPIRE)
        inMemoryGetSet.put(slot, RedisHashKeys.fieldKey('hashA', 'field0'), 0, cvField0)

        def cvField1 = Mock.prepareCompressedValueList(1)[0]
        cvField1.compressedData = 'val1'.bytes
        cvField1.setExpireAt(CompressedValue.NO_EXPIRE)
        inMemoryGetSet.put(slot, RedisHashKeys.fieldKey('hashA', 'field1'), 0, cvField1)

        when:
        def reply = hGroup.execute('hexpire hashA 100 fields 1 field0')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies[0] == IntegerReply.REPLY_1

        // Verify CV storage was updated
        def savedCvField0 = inMemoryGetSet.getBuf(slot, RedisHashKeys.fieldKey('hashA', 'field0'), 0, 0)
        savedCvField0.cv().getExpireAt() > System.currentTimeMillis()

        // Verify cache was updated
        def keysCv = inMemoryGetSet.getBuf(slot, RedisHashKeys.keysKey('hashA'), 0, 0)
        def savedRHK = RedisHashKeys.decode(keysCv.cv().getCompressedData(), false)
        savedRHK.getCachedExpireAt('field0') > System.currentTimeMillis()
        savedRHK.getCachedExpireAt('field1') == CompressedValue.NO_EXPIRE
    }

    def 'test hpersist clears cache and cv storage'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()
        def hGroup = new HGroup(null, null, null)
        hGroup.byPassGetSet = inMemoryGetSet
        hGroup.from(BaseCommand.mockAGroup())

        // Set up hash with 2 fields, field0 has TTL
        def cvKeys = Mock.prepareCompressedValueList(1)[0]
        def rhk = new RedisHashKeys()
        rhk.add('field0')
        rhk.add('field1')
        cvKeys.dictSeqOrSpType = CompressedValue.SP_TYPE_HASH
        def encoded = rhk.encodeButDoNotCompress()
        cvKeys.compressedData = encoded
        inMemoryGetSet.put(slot, RedisHashKeys.keysKey('hashA'), 0, cvKeys)

        def futureExpireAt = System.currentTimeMillis() + 3600000
        def cvField0 = Mock.prepareCompressedValueList(1)[0]
        cvField0.compressedData = 'val0'.bytes
        cvField0.setExpireAt(futureExpireAt)
        inMemoryGetSet.put(slot, RedisHashKeys.fieldKey('hashA', 'field0'), 0, cvField0)

        def cvField1 = Mock.prepareCompressedValueList(1)[0]
        cvField1.compressedData = 'val1'.bytes
        cvField1.setExpireAt(CompressedValue.NO_EXPIRE)
        inMemoryGetSet.put(slot, RedisHashKeys.fieldKey('hashA', 'field1'), 0, cvField1)

        when:
        def reply = hGroup.execute('hpersist hashA fields 1 field0')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies[0] == IntegerReply.REPLY_1

        // Verify CV storage was updated
        def savedCvField0 = inMemoryGetSet.getBuf(slot, RedisHashKeys.fieldKey('hashA', 'field0'), 0, 0)
        savedCvField0.cv().getExpireAt() == CompressedValue.NO_EXPIRE

        // Verify cache was updated
        def keysCv = inMemoryGetSet.getBuf(slot, RedisHashKeys.keysKey('hashA'), 0, 0)
        def savedRHK = RedisHashKeys.decode(keysCv.cv().getCompressedData(), false)
        savedRHK.getCachedExpireAt('field0') == CompressedValue.NO_EXPIRE
        savedRHK.getCachedExpireAt('field1') == CompressedValue.NO_EXPIRE
    }

    def 'test hdel removes field and its cached ttl'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()
        def hGroup = new HGroup(null, null, null)
        hGroup.byPassGetSet = inMemoryGetSet
        hGroup.from(BaseCommand.mockAGroup())

        // Set up hash with 2 fields
        def cvKeys = Mock.prepareCompressedValueList(1)[0]
        def rhk = new RedisHashKeys()
        rhk.add('field0')
        rhk.add('field1')
        cvKeys.dictSeqOrSpType = CompressedValue.SP_TYPE_HASH
        def encoded = rhk.encodeButDoNotCompress()
        cvKeys.compressedData = encoded
        inMemoryGetSet.put(slot, RedisHashKeys.keysKey('hashA'), 0, cvKeys)

        def cvField0 = Mock.prepareCompressedValueList(1)[0]
        cvField0.compressedData = 'val0'.bytes
        cvField0.setExpireAt(System.currentTimeMillis() + 3600000)
        inMemoryGetSet.put(slot, RedisHashKeys.fieldKey('hashA', 'field0'), 0, cvField0)

        def cvField1 = Mock.prepareCompressedValueList(1)[0]
        cvField1.compressedData = 'val1'.bytes
        cvField1.setExpireAt(CompressedValue.NO_EXPIRE)
        inMemoryGetSet.put(slot, RedisHashKeys.fieldKey('hashA', 'field1'), 0, cvField1)

        when:
        def reply = hGroup.execute('hdel hashA field0')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1

        // Verify field was deleted from cache
        def keysCv = inMemoryGetSet.getBuf(slot, RedisHashKeys.keysKey('hashA'), 0, 0)
        def savedRHK = RedisHashKeys.decode(keysCv.cv().getCompressedData(), false)
        savedRHK.getCachedExpireAt('field0') == CompressedValue.NO_EXPIRE // removed from cache
        savedRHK.getCachedExpireAt('field1') == CompressedValue.NO_EXPIRE
    }

    def 'test hset clears cached ttl for the field'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()
        def hGroup = new HGroup(null, null, null)
        hGroup.byPassGetSet = inMemoryGetSet
        hGroup.from(BaseCommand.mockAGroup())

        // Set up hash with 1 field that has TTL
        def cvKeys = Mock.prepareCompressedValueList(1)[0]
        def rhk = new RedisHashKeys()
        rhk.add('field0')
        cvKeys.dictSeqOrSpType = CompressedValue.SP_TYPE_HASH
        def encoded = rhk.encodeButDoNotCompress()
        cvKeys.compressedData = encoded
        inMemoryGetSet.put(slot, RedisHashKeys.keysKey('hashA'), 0, cvKeys)

        def futureExpireAt = System.currentTimeMillis() + 3600000
        def cvField0 = Mock.prepareCompressedValueList(1)[0]
        cvField0.compressedData = 'val0'.bytes
        cvField0.setExpireAt(futureExpireAt)
        inMemoryGetSet.put(slot, RedisHashKeys.fieldKey('hashA', 'field0'), 0, cvField0)

        when:
        def reply = hGroup.execute('hset hashA field0 newval')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 0 // field existed, not newly added

        // Verify cached TTL was cleared
        def keysCv = inMemoryGetSet.getBuf(slot, RedisHashKeys.keysKey('hashA'), 0, 0)
        def savedRHK = RedisHashKeys.decode(keysCv.cv().getCompressedData(), false)
        savedRHK.getCachedExpireAt('field0') == CompressedValue.NO_EXPIRE
    }

    def 'test hincrby keeps the cached ttl in sync with the field cv ttl'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()
        def hGroup = new HGroup(null, null, null)
        hGroup.byPassGetSet = inMemoryGetSet
        hGroup.from(BaseCommand.mockAGroup())
        LocalPersist.instance.hashSaveMemberTogether = false

        // Set up hash with 1 field that has cached TTL
        def cvKeys = Mock.prepareCompressedValueList(1)[0]
        def rhk = new RedisHashKeys()
        rhk.add('field0')
        rhk.putCachedExpireAt('field0', System.currentTimeMillis() + 3600000)
        cvKeys.dictSeqOrSpType = CompressedValue.SP_TYPE_HASH
        def encoded = rhk.encodeButDoNotCompress()
        cvKeys.compressedData = encoded
        inMemoryGetSet.put(slot, RedisHashKeys.keysKey('hashA'), 0, cvKeys)

        // Set up numeric field CV
        def cvField0 = Mock.prepareCompressedValueList(1)[0]
        cvField0.compressedData = '5'.bytes
        cvField0.setExpireAt(System.currentTimeMillis() + 3600000)
        inMemoryGetSet.put(slot, RedisHashKeys.fieldKey('hashA', 'field0'), 0, cvField0)

        when:
        def reply = hGroup.execute('hincrby hashA field0 3')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 8

        // Redis keeps the field ttl on hincrby, so the cached ttl must be kept too
        def keysCv = inMemoryGetSet.getBuf(slot, RedisHashKeys.keysKey('hashA'), 0, 0)
        def savedRHK = RedisHashKeys.decode(keysCv.cv().getCompressedData(), false)
        savedRHK.getCachedExpireAt('field0') > System.currentTimeMillis()

        // and the field cv ttl is not changed either
        def fieldCv = inMemoryGetSet.getBuf(slot, RedisHashKeys.fieldKey('hashA', 'field0'), 0, 0)
        fieldCv.cv().getExpireAt() > System.currentTimeMillis()
    }

    def 'test hincrby clears the stale cached ttl of an expired field'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()
        def hGroup = new HGroup(null, null, null)
        hGroup.byPassGetSet = inMemoryGetSet
        hGroup.from(BaseCommand.mockAGroup())
        LocalPersist.instance.hashSaveMemberTogether = false

        // a field with an expired ttl, the field cv is gone but the index still
        // caches the ttl
        inMemoryGetSet.remove(slot, RedisHashKeys.keysKey('hashExpired'))
        inMemoryGetSet.remove(slot, RedisHashKeys.fieldKey('hashExpired', 'field'))
        hGroup.execute('hset hashExpired field 5')
        hGroup.execute("hpexpireat hashExpired ${System.currentTimeMillis() - 60000} fields 1 field")

        when:
        def reply = hGroup.execute('hincrby hashExpired field 3')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 3

        // the increment recreates the field without a ttl, so the stale cached ttl
        // must be cleared, otherwise the field is hidden from the aggregates
        def keysCv = inMemoryGetSet.getBuf(slot, RedisHashKeys.keysKey('hashExpired'), 0, 0)
        def savedRHK = RedisHashKeys.decode(keysCv.cv().getCompressedData(), false)
        savedRHK.getCachedExpireAt('field') == CompressedValue.NO_EXPIRE
        (hGroup.execute('hlen hashExpired') as IntegerReply).integer == 1
        (hGroup.execute('hget hashExpired field') as BulkReply).asString() == '3'
    }

    def 'test hincrby on non-numeric value does not clear cached ttl'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()
        def hGroup = new HGroup(null, null, null)
        hGroup.byPassGetSet = inMemoryGetSet
        hGroup.from(BaseCommand.mockAGroup())

        // Set up hash with 1 field that has cached TTL
        def cvKeys = Mock.prepareCompressedValueList(1)[0]
        def rhk = new RedisHashKeys()
        rhk.add('field0')
        rhk.putCachedExpireAt('field0', System.currentTimeMillis() + 3600000)
        cvKeys.dictSeqOrSpType = CompressedValue.SP_TYPE_HASH
        def encoded = rhk.encodeButDoNotCompress()
        cvKeys.compressedData = encoded
        inMemoryGetSet.put(slot, RedisHashKeys.keysKey('hashA'), 0, cvKeys)

        // Set up non-numeric field CV
        def cvField0 = Mock.prepareCompressedValueList(1)[0]
        cvField0.compressedData = 'notanumber'.bytes
        cvField0.setExpireAt(System.currentTimeMillis() + 3600000)
        inMemoryGetSet.put(slot, RedisHashKeys.fieldKey('hashA', 'field0'), 0, cvField0)

        when:
        def reply = hGroup.execute('hincrby hashA field0 3')
        then:
        reply == ErrorReply.INVALID_INTEGER

        // Verify cached TTL was NOT cleared (operation failed)
        def keysCv = inMemoryGetSet.getBuf(slot, RedisHashKeys.keysKey('hashA'), 0, 0)
        def savedRHK = RedisHashKeys.decode(keysCv.cv().getCompressedData(), false)
        savedRHK.getCachedExpireAt('field0') > System.currentTimeMillis()
    }


    /**
     * DOCUMENTED EXCEPTION — this spec is one of the 24 two-worker specs but is the ONLY one that cannot
     * assert {@code SlotHub.handoffCount()} grew, and it deliberately does not.
     * <p>
     * {@code io.velo.command.HGroup} has <b>zero</b> {@code SlotHub} sites: every hash command it implements
     * ({@code hset} / {@code hget} / {@code hdel} / {@code hscan} / ...) resolves to a single slot, so there is
     * no migrated cross-shard hand-off to drive. Verified by {@code grep -c SlotHub
     * src/main/java/io/velo/command/HGroup.java} returning 0 both at HEAD and before Phase 2, and by the R2
     * ratchet reporting 0 call sites for {@code command/HGroup.java}. The spec still runs on two bound workers
     * so the owner-thread invariant is exercised; it just has no hand-off to count.
     */
    def 'test h group runs on two bound workers'() {
        given: 'a fresh 2-worker harness'
        def harness = new MultiWorkerTestHarness(2, (short) 4)
        def localPersist = LocalPersist.instance
        harness.assertEverySlotBound()
        def hGroup = new HGroup(null, null, null)
        hGroup.from(BaseCommand.mockAGroup((byte) 0, (byte) 2, (short) 4))
        def handoffBefore = MultiWorkerTestHarness.handoffCount()

        when: 'hset writes on the worker that owns the key'
        def key = harness.keyForWorker(1, 'hset')
        def reply = MultiWorkerTestHarness.awaitReply(
                harness.runOnKeyOwner(key) { hGroup.execute("hset ${key} f v") })

        then: 'the reply type and value are exact'
        MultiWorkerTestHarness.integerOf(reply) == 1L

        and: 'the field is readable on the worker that owns the key'
        def readBack = MultiWorkerTestHarness.awaitReply(
                harness.runOnKeyOwner(key) { hGroup.execute("hget ${key} f") })
        readBack instanceof BulkReply
        (readBack as BulkReply).asString() == 'v'

        and: 'no hand-off was dispatched — HGroup has no SlotHub site at all (see the Javadoc above)'
        MultiWorkerTestHarness.handoffCount() == handoffBefore

        and: 'the two slot owners are on pairwise distinct threads'
        harness.owners.collect { it.ownerThreadId() }.toSet().size() == 2

        cleanup:
        harness.stop()
    }
}
