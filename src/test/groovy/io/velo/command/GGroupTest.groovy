package io.velo.command

import java.time.Duration
import java.util.concurrent.TimeUnit

import io.activej.eventloop.Eventloop
import spock.lang.Specification

import io.velo.BaseCommand
import io.velo.CompressedValue
import io.velo.MultiWorkerTestHarness
import io.velo.TypeMismatchException
import io.velo.mock.InMemoryGetSet
import io.velo.persist.LocalPersist
import io.velo.persist.Mock
import io.velo.reply.AsyncReply
import io.velo.reply.BulkReply
import io.velo.reply.ErrorReply
import io.velo.reply.IntegerReply
import io.velo.reply.MultiBulkReply
import io.velo.reply.NilReply
import io.velo.type.RedisGeo

class GGroupTest extends Specification {
    def _GGroup = new GGroup(null, null, null)
    final short slot = 0

    def 'test parse slot - single key'() {
        given:
        int slotNumber = 128
        def data2 = new byte[2][]
        data2[1] = 'a'.bytes

        expect:
        _GGroup.parseSlots(cmd, data2, slotNumber).size() == expectedSize

        where:
        cmd              | expectedSize
        'get'            | 1
        'getbit'         | 1
        'getdel'         | 1
        'getex'          | 1
        'getrange'       | 1
        'getset'         | 1
        'geoadd'         | 1
        'geosearchstore' | 0
        'gxxx'           | 0
    }

    def 'test parse slot - multi key and edge cases'() {
        given:
        int slotNumber = 128
        def data1 = new byte[1][]
        def data4 = new byte[4][]
        data4[1] = 'a'.bytes
        data4[2] = 'b'.bytes

        expect:
        _GGroup.parseSlots('geosearchstore', data4, slotNumber).size() == 2
        _GGroup.parseSlots('get', data1, slotNumber).size() == 0
        _GGroup.parseSlots('geoadd', data1, slotNumber).size() == 0
    }

    def 'test handle - format errors'() {
        given:
        def gGroup = new GGroup(null, null, null)
        gGroup.from(BaseCommand.mockAGroup())

        expect:
        gGroup.execute(input) == expected

        where:
        input      | expected
        'getbit'   | ErrorReply.FORMAT
        'getdel'   | ErrorReply.FORMAT
        'getex'    | ErrorReply.FORMAT
        'getrange' | ErrorReply.FORMAT
        'getset'   | ErrorReply.FORMAT
        'geoadd'   | ErrorReply.FORMAT
        'zzz'      | ErrorReply.UNKNOWN_COMMAND('zzz')
    }

    def 'test handle - georadius not support'() {
        given:
        def gGroup = new GGroup(null, null, null)
        gGroup.from(BaseCommand.mockAGroup())

        expect:
        gGroup.execute(input) == ErrorReply.NOT_SUPPORT

        where:
        input << ['georadius a', 'georadius_ro a', 'georadiusbymember a', 'georadiusbymember_ro a']
    }

    def 'test getbit'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def gGroup = new GGroup(null, null, null)
        gGroup.byPassGetSet = inMemoryGetSet
        gGroup.from(BaseCommand.mockAGroup())

        when:
        inMemoryGetSet.remove(slot, 'a')
        def reply = gGroup.execute('getbit a 0')
        then:
        reply == IntegerReply.REPLY_0

        when:
        def cv = Mock.prepareCompressedValueList(1)[0]
        cv.compressedData = 'foobar'.bytes
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = gGroup.execute('getbit a 0')
        then:
        reply == IntegerReply.REPLY_0

        when:
        reply = gGroup.execute('getbit a 1')
        then:
        reply == IntegerReply.REPLY_1

        when:
        reply = gGroup.execute('getbit a 48')
        then:
        reply == IntegerReply.REPLY_0

        when:
        reply = gGroup.execute('getbit a ' + 1024 * 1024)
        then:
        reply == new ErrorReply('bit offset is not an integer or out of range')

        when:
        reply = gGroup.execute('getbit a -1')
        then:
        reply == new ErrorReply('bit offset is not an integer or out of range')

        when:
        reply = gGroup.execute('getbit a _')
        then:
        reply == new ErrorReply('bit offset is not an integer or out of range')

        when:
        reply = gGroup.execute('getbit >key 0')
        then:
        reply == ErrorReply.KEY_TOO_LONG

        when:
        reply = gGroup.execute('getbit a 0 1')
        then:
        reply == ErrorReply.FORMAT

        when: 'key holds a list type value'
        def listCv = Mock.prepareCompressedValueList(1)[0]
        listCv.dictSeqOrSpType = CompressedValue.SP_TYPE_LIST
        listCv.compressedData = 'LIST-ENCODED'.bytes
        inMemoryGetSet.put(slot, 'wrongtype', 0, listCv)
        gGroup.execute('getbit wrongtype 0')
        then:
        thrown(TypeMismatchException)
    }

    def 'test getdel'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def gGroup = new GGroup(null, null, null)
        gGroup.byPassGetSet = inMemoryGetSet
        gGroup.from(BaseCommand.mockAGroup())

        when:
        def reply = gGroup.execute('getdel a')
        then:
        reply == NilReply.INSTANCE

        when:
        def cv = Mock.prepareCompressedValueList(1)[0]
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = gGroup.execute('getdel a')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString() == new String(cv.compressedData)

        when: 'key holds a list type value'
        def listCv = Mock.prepareCompressedValueList(1)[0]
        listCv.dictSeqOrSpType = CompressedValue.SP_TYPE_LIST
        listCv.compressedData = 'LIST-ENCODED'.bytes
        inMemoryGetSet.put(slot, 'l', 0, listCv)
        gGroup.execute('getdel l')
        then:
        thrown(TypeMismatchException)
        // the container key must not be deleted when the type check fails
        inMemoryGetSet.getBuf(slot, 'l', 0, listCv.keyHash) != null
    }

    def 'test getex'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def gGroup = new GGroup(null, null, null)
        gGroup.byPassGetSet = inMemoryGetSet
        gGroup.from(BaseCommand.mockAGroup())

        when:
        def reply = gGroup.execute('getex a')
        then:
        reply == NilReply.INSTANCE

        when:
        def cv = Mock.prepareCompressedValueList(1)[0]
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = gGroup.execute('getex a')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString() == new String(cv.compressedData)

        when:
        reply = gGroup.execute('getex >key')
        then:
        reply == ErrorReply.KEY_TOO_LONG

        when:
        cv.expireAt = System.currentTimeMillis() + 1000 * 60
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = gGroup.execute('getex a persist')
        def bufOrCv = inMemoryGetSet.getBuf(slot, 'a', 0, cv.keyHash)
        then:
        bufOrCv.cv().expireAt == CompressedValue.NO_EXPIRE

        when:
        reply = gGroup.execute('getex a persist_')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = gGroup.execute('getex a ex 60')
        bufOrCv = inMemoryGetSet.getBuf(slot, 'a', 0, cv.keyHash)
        then:
        bufOrCv.cv().expireAt > System.currentTimeMillis()

        when:
        reply = gGroup.execute('getex a ex a')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        reply = gGroup.execute('getex a ex -1')
        then:
        reply == new ErrorReply("invalid expire time in 'getex' command")

        when:
        reply = gGroup.execute('getex a px 60000')
        bufOrCv = inMemoryGetSet.getBuf(slot, 'a', 0, cv.keyHash)
        then:
        bufOrCv.cv().expireAt > System.currentTimeMillis()

        when:
        def pxatStr = (System.currentTimeMillis() + 1000 * 60).toString()
        reply = gGroup.execute('getex a pxat ' + pxatStr)
        bufOrCv = inMemoryGetSet.getBuf(slot, 'a', 0, cv.keyHash)
        then:
        bufOrCv.cv().expireAt.toString().bytes == pxatStr.bytes

        when:
        def exatStr = ((System.currentTimeMillis() / 1000).intValue() + 60).toString()
        reply = gGroup.execute('getex a exat ' + exatStr)
        bufOrCv = inMemoryGetSet.getBuf(slot, 'a', 0, cv.keyHash)
        then:
        bufOrCv.cv().expireAt > System.currentTimeMillis()

        when:
        reply = gGroup.execute('getex a xx 60000')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = gGroup.execute('getex a ex 60 xx')
        then:
        // redis-aligned: xx is not a getex option, it is a syntax error, not the FORMAT marker
        reply == ErrorReply.SYNTAX

        when: 'expire seconds overflow'
        reply = gGroup.execute('getex a ex 9223372036854775807')
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message == "invalid expire time in 'getex' command"

        when: 'expire milliseconds overflow'
        reply = gGroup.execute('getex a px 9223372036854775807')
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message == "invalid expire time in 'getex' command"

        when: 'expire at seconds overflow'
        reply = gGroup.execute('getex a exat 9223372036854775807')
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message == "invalid expire time in 'getex' command"

        when: 'expire seconds passes the multiply check but overflows the add'
        reply = gGroup.execute('getex a ex ' + (Long.MAX_VALUE.intdiv(1000)).toString())
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message == "invalid expire time in 'getex' command"

        when: 'expire at milliseconds does not overflow, value is used as is'
        reply = gGroup.execute('getex a pxat 9223372036854775807')
        then:
        reply instanceof BulkReply

        when: 'a zero ttl is rejected like redis does, the key is left untouched'
        def zeroCv = Mock.prepareCompressedValueList(1)[0]
        zeroCv.expireAt = System.currentTimeMillis() + 1000 * 60
        inMemoryGetSet.put(slot, 'z', 0, zeroCv)
        reply = gGroup.execute('getex z ex 0')
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message == "invalid expire time in 'getex' command"

        when: 'a zero millisecond ttl is rejected too'
        reply = gGroup.execute('getex z px 0')
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message == "invalid expire time in 'getex' command"

        when: 'a zero absolute ttl is rejected'
        reply = gGroup.execute('getex z exat 0')
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message == "invalid expire time in 'getex' command"

        when: 'a zero absolute millisecond ttl is rejected'
        reply = gGroup.execute('getex z pxat 0')
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message == "invalid expire time in 'getex' command"

        and: 'the rejected commands did not change the key, its ttl is still the original one'
        def zeroStoredCv = inMemoryGetSet.getBuf(slot, 'z', 0, zeroCv.keyHash).cv()
        zeroStoredCv.expireAt == zeroCv.expireAt
        !zeroStoredCv.isExpired()

        when: 'key holds a list type value'
        def listCv = Mock.prepareCompressedValueList(1)[0]
        listCv.dictSeqOrSpType = CompressedValue.SP_TYPE_LIST
        listCv.compressedData = 'LIST-ENCODED'.bytes
        inMemoryGetSet.put(slot, 'l', 0, listCv)
        gGroup.execute('getex l ex 60')
        then:
        thrown(TypeMismatchException)
        // the container value and its type marker must stay untouched
        def storedCv = inMemoryGetSet.getBuf(slot, 'l', 0, listCv.keyHash).cv()
        storedCv.dictSeqOrSpType == CompressedValue.SP_TYPE_LIST
        storedCv.expireAt == listCv.expireAt
    }

    def 'test getrange'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def gGroup = new GGroup('getrange', null, null)
        gGroup.byPassGetSet = inMemoryGetSet
        gGroup.from(BaseCommand.mockAGroup())

        when:
        def reply = gGroup.execute('getrange a 0 1')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString() == ''

        when:
        def cv = Mock.prepareCompressedValueList(1)[0]
        cv.compressedData = 'abc'.bytes
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = gGroup.execute('getrange a 0 1')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString() == 'ab'

        when:
        reply = gGroup.execute('getrange a 0 a')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        // Bug 77.10: 64 bit offsets are accepted like redis and clamped
        reply = gGroup.execute('getrange a 99999999999 -1')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString() == ''

        when:
        reply = gGroup.execute('getrange a -99999999999 2')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString() == 'abc'

        when:
        reply = gGroup.execute('getrange a 9223372036854775806 9223372036854775807')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString() == ''

        when:
        reply = gGroup.execute('getrange a 2 1')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString() == ''

        when: 'key holds a list type value'
        def listCv = Mock.prepareCompressedValueList(1)[0]
        listCv.dictSeqOrSpType = CompressedValue.SP_TYPE_LIST
        listCv.compressedData = 'LIST-ENCODED'.bytes
        inMemoryGetSet.put(slot, 'l', 0, listCv)
        gGroup.execute('getrange l 0 3')
        then:
        thrown(TypeMismatchException)
    }

    def 'test getset'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def gGroup = new GGroup('getset', null, null)
        gGroup.byPassGetSet = inMemoryGetSet
        gGroup.from(BaseCommand.mockAGroup())

        when:
        def reply = gGroup.execute('getset >key v')
        then:
        reply == ErrorReply.KEY_TOO_LONG

        when:
        reply = gGroup.execute('getset k >value')
        then:
        reply == ErrorReply.VALUE_TOO_LONG

        when:
        reply = gGroup.execute('getset a value')
        then:
        reply == NilReply.INSTANCE
        inMemoryGetSet.getBuf(slot, 'a', 0, 0L).cv().compressedData == 'value'.bytes

        when:
        def cv = Mock.prepareCompressedValueList(1)[0]
        cv.compressedData = 'abc'.bytes
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = gGroup.execute('getset a value2')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString() == 'abc'

        when:
        def bufOrCv = inMemoryGetSet.getBuf(slot, 'a', 0, 0L)
        then:
        bufOrCv.cv().compressedData == 'value2'.bytes

        when: 'key holds a list type value'
        def listCv = Mock.prepareCompressedValueList(1)[0]
        listCv.dictSeqOrSpType = CompressedValue.SP_TYPE_LIST
        listCv.compressedData = 'LIST-ENCODED'.bytes
        inMemoryGetSet.put(slot, 'l', 0, listCv)
        gGroup.execute('getset l plainvalue')
        then:
        thrown(TypeMismatchException)
        // the container value and its type marker must not be overwritten
        def storedCv = inMemoryGetSet.getBuf(slot, 'l', 0, listCv.keyHash).cv()
        storedCv.dictSeqOrSpType == CompressedValue.SP_TYPE_LIST
        storedCv.compressedData == 'LIST-ENCODED'.bytes
    }

    def 'test geoadd'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def gGroup = new GGroup('geoadd', null, null)
        gGroup.byPassGetSet = inMemoryGetSet
        gGroup.from(BaseCommand.mockAGroup())

        when:
        def reply = gGroup.execute('geoadd a nx xx ch 1.0 2.0 m0 2.0 3.0 m1')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = gGroup.execute('geoadd a nx 1.0 2.0 m0')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1

        when:
        reply = gGroup.execute('geoadd a nx 1.0 2.0 m0')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 0

        when:
        reply = gGroup.execute('geoadd a xx 1.0 2.0 m2')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 0

        when:
        reply = gGroup.execute('geoadd a 1.0 2.0 m0')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 0

        when:
        reply = gGroup.execute('geoadd a ch 10.0 20.0 m0')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1

        when:
        reply = gGroup.execute('geoadd a ch 10.0 30.0 m0')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1

        when:
        reply = gGroup.execute('geoadd a ch 20.0 30.0 m0')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1

        when:
        reply = gGroup.execute('geoadd a nx 1.a 2.0 m0')
        then:
        reply == ErrorReply.INVALID_FLOAT

        when:
        // invalid longitude > 180
        reply = gGroup.execute('geoadd a 181.0 38.115556 m0')
        then:
        reply == new ErrorReply(String.format('invalid longitude,latitude pair %f,%f', 181.0d, 38.115556d))

        when:
        // invalid latitude > 85.05112877980659
        reply = gGroup.execute('geoadd a 15.0 90.0 m0')
        then:
        reply == new ErrorReply(String.format('invalid longitude,latitude pair %f,%f', 15.0d, 90.0d))

        when:
        // NaN passes every < > comparison, must be rejected explicitly
        reply = gGroup.execute('geoadd b NaN 37.5 m0')
        then:
        reply == ErrorReply.INVALID_FLOAT

        when:
        reply = gGroup.execute('geoadd c 13.36 NaN m0')
        then:
        reply == ErrorReply.INVALID_FLOAT

        when:
        // NaN together with a valid triple is still rejected
        reply = gGroup.execute('geoadd d 13.36 38.1 ok NaN 37.5 bad')
        then:
        reply == ErrorReply.INVALID_FLOAT

        when:
        // invalid longitude < -180
        reply = gGroup.execute('geoadd e -181.0 38.1 m0')
        then:
        reply == new ErrorReply(String.format('invalid longitude,latitude pair %f,%f', -181.0d, 38.1d))

        when:
        // invalid latitude < -85.05112877980659
        reply = gGroup.execute('geoadd f 13.36 -86.0 m0')
        then:
        reply == new ErrorReply(String.format('invalid longitude,latitude pair %f,%f', 13.36d, -86.0d))

        when:
        reply = gGroup.execute('geoadd a nx 1.0 2.0')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = gGroup.execute('geoadd a nx xx ch')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = gGroup.execute('geoadd a')
        then:
        reply == ErrorReply.FORMAT
    }

    def 'test geodist'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def gGroup = new GGroup('geodist', null, null)
        gGroup.byPassGetSet = inMemoryGetSet
        gGroup.from(BaseCommand.mockAGroup())

        when:
        def reply = gGroup.execute('geodist xxx m0 m1')
        then:
        reply == NilReply.INSTANCE

        when:
        gGroup.execute('geoadd xxx 13.361389 38.115556 m00 15.087269 37.502669 m11')
        reply = gGroup.execute('geodist xxx m0 m1')
        then:
        reply == NilReply.INSTANCE

        when:
        gGroup.execute('geoadd xxx 13.361389 38.115556 m0')
        reply = gGroup.execute('geodist xxx m0 m1')
        then:
        reply == NilReply.INSTANCE

        when:
        reply = gGroup.execute('geodist xxx m1 m0')
        then:
        reply == NilReply.INSTANCE

        when:
        gGroup.execute('geoadd xxx 15.087269 37.502669 m1')
        reply = gGroup.execute('geodist xxx m0 m1')
        then:
        reply instanceof BulkReply
        // distance in meters should be ~166274
        def distM = (reply as BulkReply).asString().toDouble()
        distM > 166000 && distM < 167000

        when:
        reply = gGroup.execute('geodist xxx m0 m1 KM')
        then:
        reply instanceof BulkReply
        // distance in km should be ~166.27 (166274 / 1000)
        def distKm = (reply as BulkReply).asString().toDouble()
        distKm > 166 && distKm < 167

        when:
        reply = gGroup.execute('geodist xxx m0 m1 MI')
        then:
        reply instanceof BulkReply
        // distance in miles should be ~103.3 (166274 / 1609.34)
        def distMi = (reply as BulkReply).asString().toDouble()
        distMi > 103 && distMi < 104

        when:
        reply = gGroup.execute('geodist xxx m0 m1 FT')
        then:
        reply instanceof BulkReply
        // distance in feet should be ~545523 (166274 / 0.3048)
        def distFt = (reply as BulkReply).asString().toDouble()
        distFt > 545000 && distFt < 546000

        when:
        reply = gGroup.execute('geodist xxx m0 m1 M')
        then:
        reply instanceof BulkReply

        when:
        reply = gGroup.execute('geodist xxx m0 m1 XX')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = gGroup.execute('geodist xxx m0 m1 XX XX')
        then:
        reply == ErrorReply.FORMAT

        when:
        // Bug 77.5: same member distance uses fixed 4 decimals like redis
        reply = gGroup.execute('geodist xxx m0 m0')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString() == '0.0000'

        when:
        // Bug 77.5: km distance keeps 4 fixed decimals
        reply = gGroup.execute('geodist xxx m0 m1 km')
        then:
        (reply as BulkReply).asString() == '166.2743'

        when:
        // Bug 77.5: a large distance in meters never uses scientific notation
        gGroup.execute('geoadd faraway 0 85 fa 0 -85 fb')
        reply = gGroup.execute('geodist faraway fa fb m')
        then:
        def farStr = (reply as BulkReply).asString()
        farStr ==~ /\d+\.\d{4}/
        farStr.toDouble() > 18800000 && farStr.toDouble() < 19000000
    }

    def 'test geohash and geopos'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def gGroup = new GGroup('geohash', null, null)
        gGroup.byPassGetSet = inMemoryGetSet
        gGroup.from(BaseCommand.mockAGroup())

        when:
        def reply = gGroup.execute('geohash xxx m0 m1')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.every {
            it == NilReply.INSTANCE
        }

        when:
        gGroup.execute('geoadd xxx 13.361389 38.115556 m0 15.087269 37.502669 m1')
        reply = gGroup.execute('geohash xxx m0 m1')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.every {
            it instanceof BulkReply
        }

        when:
        reply = gGroup.execute('geohash xxx m0 m1 m2')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies[2] == NilReply.INSTANCE

        when:
        reply = gGroup.execute('geopos xxx m0 m1')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.every {
            it instanceof MultiBulkReply
        }

        when:
        reply = gGroup.execute('geohash xxx')
        then:
        reply == ErrorReply.FORMAT

        when:
        // Bug 77.5: geopos never uses scientific notation and keeps the shortest plain form
        gGroup.execute('geoadd small 0.0001 15.0 s0')
        reply = gGroup.execute('geopos small s0')
        then:
        reply instanceof MultiBulkReply
        def pos = (reply as MultiBulkReply).replies[0] as MultiBulkReply
        (pos.replies[0] as BulkReply).asString() == '0.0001'
        (pos.replies[1] as BulkReply).asString() == '15'
    }

    def 'test geosearch and geosearchstore'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def gGroup = new GGroup('geosearch', null, null)
        gGroup.byPassGetSet = inMemoryGetSet
        gGroup.from(BaseCommand.mockAGroup())

        when:
        def reply = gGroup.execute('geosearch xxx fromlonlat 15 13 frommember mmm bybox 400 400 km asc desc withdist withhash withcoord count 2')
        then:
        reply == ErrorReply.SYNTAX

        when:
        gGroup.execute('geoadd xxx 13.361389 38.115556 m0 15.087269 37.502669 m1 20 40 out_one 15 37 mmm')
        reply = gGroup.execute('geosearch xxx fromlonlat 15 37 frommember mmm! bybox 400 400 km asc desc withdist withhash withcoord count 2')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = gGroup.execute('geosearch xxx fromlonlat 15 37 frommember mmm bybox 400 400 km asc withdist withhash withcoord count 2')
        then:
        reply == ErrorReply.SYNTAX

        when:
        // only return member
        reply = gGroup.execute('geosearch xxx frommember mmm bybox 100 100 m asc count 1')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 1

        when:
        reply = gGroup.execute('geosearchstore yyy xxx fromlonlat 15 37 bybox 400 400 km desc count 2')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 2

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
        gGroup.crossRequestWorker = true
        reply = gGroup.execute('geosearchstore yyy xxx fromlonlat 15 37 bybox 400 400 km desc count 2')
        eventloopCurrent.run()
        then:
        reply instanceof AsyncReply
        def geoStoreResult = (reply as AsyncReply).future.get(5, TimeUnit.SECONDS)
        geoStoreResult instanceof IntegerReply
        (geoStoreResult as IntegerReply).integer == 2

        when:
        reply = gGroup.execute('geosearch xxx fromlonlat')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = gGroup.execute('geosearch xxx fromlonlat a b')
        then:
        reply == ErrorReply.INVALID_FLOAT

        when:
        reply = gGroup.execute('geosearch xxx fromlonlat 15 37')
        then:
        // need byradius or bybox
        reply == ErrorReply.SYNTAX

        when:
        reply = gGroup.execute('geosearch xxx frommember')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = gGroup.execute('geosearch xxx byradius')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = gGroup.execute('geosearch xxx byradius a')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = gGroup.execute('geosearch xxx byradius a km')
        then:
        reply == new ErrorReply('need numeric radius')

        when:
        reply = gGroup.execute('geosearch xxx byradius 100 km bybox')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = gGroup.execute('geosearch xxx byradius 100 km bybox a b')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = gGroup.execute('geosearch xxx byradius 100 km bybox 1 1 km')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = gGroup.execute('geosearch xxx count')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = gGroup.execute('geosearch xxx count -1')
        then:
        reply == new ErrorReply('COUNT must be > 0')

        when:
        reply = gGroup.execute('geosearch xxx count a')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        reply = gGroup.execute('geosearch xxx 333')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = gGroup.execute('geosearchstore xxx')
        then:
        reply == ErrorReply.FORMAT

        when:
        reply = gGroup.execute('geosearch_store yyy xxx')
        then:
        reply == ErrorReply.SYNTAX

        when:
        def dstRg = new RedisGeo()
        // removed
        def sss = gGroup.slot('yyy')
        gGroup.saveRedisGeo(dstRg, sss)
        then:
        inMemoryGetSet.getBuf(slot, 'yyy', sss.bucketIndex(), sss.keyHash()) == null

        when:
        // Bug 1: STOREDIST should be accepted in store mode
        gGroup.crossRequestWorker = false
        reply = gGroup.execute('geosearchstore zzz xxx fromlonlat 15 37 bybox 400 400 km STOREDIST')
        then:
        reply instanceof IntegerReply

        when:
        // Bug 1: STOREDIST should be rejected in read mode (GEOSEARCH)
        reply = gGroup.execute('geosearch xxx fromlonlat 15 37 bybox 400 400 km STOREDIST')
        then:
        reply == ErrorReply.SYNTAX

        when:
        // Bug 1: WITHDIST should be rejected in store mode
        reply = gGroup.execute('geosearchstore zzz xxx fromlonlat 15 37 bybox 400 400 km WITHDIST')
        then:
        reply == ErrorReply.SYNTAX

        when:
        // Bug 1: WITHHASH should be rejected in store mode
        reply = gGroup.execute('geosearchstore zzz xxx fromlonlat 15 37 bybox 400 400 km WITHHASH')
        then:
        reply == ErrorReply.SYNTAX

        when:
        // Bug 1: WITHCOORD should be rejected in store mode
        reply = gGroup.execute('geosearchstore zzz xxx fromlonlat 15 37 bybox 400 400 km WITHCOORD')
        then:
        reply == ErrorReply.SYNTAX

        when:
        // Bug 2: BYRADIUS without unit should be syntax error
        reply = gGroup.execute('geosearch xxx fromlonlat 15 37 byradius 100')
        then:
        reply == ErrorReply.SYNTAX

        when:
        // Bug 2: BYBOX without unit should be syntax error
        reply = gGroup.execute('geosearch xxx fromlonlat 15 37 bybox 10 10')
        then:
        reply == ErrorReply.SYNTAX

        when:
        // Bug 2: BYRADIUS with unknown unit should be syntax error
        reply = gGroup.execute('geosearch xxx fromlonlat 15 37 byradius 100 xyz')
        then:
        reply == ErrorReply.SYNTAX

        when:
        // Bug 2: BYBOX with unknown unit should be syntax error
        reply = gGroup.execute('geosearch xxx fromlonlat 15 37 bybox 10 10 xyz')
        then:
        reply == ErrorReply.SYNTAX

        when:
        // Bug 3: COUNT n ANY should be accepted
        reply = gGroup.execute('geosearch xxx fromlonlat 15 37 byradius 100 km count 2 any')
        then:
        reply instanceof MultiBulkReply

        when:
        // Bug 3: COUNT n ANY should be accepted in store mode
        reply = gGroup.execute('geosearchstore zzz xxx fromlonlat 15 37 byradius 100 km count 2 any')
        then:
        reply instanceof IntegerReply

        when:
        // Bug 4: duplicate ASC DESC should be rejected
        reply = gGroup.execute('geosearch xxx fromlonlat 15 37 byradius 100 km asc desc')
        then:
        reply == ErrorReply.SYNTAX

        when:
        // Bug 4: duplicate ASC ASC should be rejected
        reply = gGroup.execute('geosearch xxx fromlonlat 15 37 byradius 100 km asc asc')
        then:
        reply == ErrorReply.SYNTAX

        when:
        // Bug 5: FROMLONLAT invalid longitude should be rejected
        reply = gGroup.execute('geosearch xxx fromlonlat 181 37 byradius 100 km')
        then:
        reply == ErrorReply.INVALID_FLOAT

        when:
        // Bug 5: FROMLONLAT invalid latitude should be rejected
        reply = gGroup.execute('geosearch xxx fromlonlat 15 90 byradius 100 km')
        then:
        reply == ErrorReply.INVALID_FLOAT

        when:
        // Bug 5: FROMLONLAT NaN longitude should be rejected
        reply = gGroup.execute('geosearch xxx fromlonlat NaN 37 byradius 100 km')
        then:
        reply == ErrorReply.INVALID_FLOAT

        when:
        // Bug 5: FROMLONLAT NaN latitude should be rejected
        reply = gGroup.execute('geosearch xxx fromlonlat 15 NaN byradius 100 km')
        then:
        reply == ErrorReply.INVALID_FLOAT

        when:
        // Bug 5: BYRADIUS zero should be rejected
        reply = gGroup.execute('geosearch xxx fromlonlat 15 37 byradius 0 km')
        then:
        reply == new ErrorReply('radius cannot be negative')

        when:
        // Bug 5: BYRADIUS negative should be rejected
        reply = gGroup.execute('geosearch xxx fromlonlat 15 37 byradius -1 km')
        then:
        reply == new ErrorReply('radius cannot be negative')

        when:
        // Bug 5: BYBOX zero width should be rejected
        reply = gGroup.execute('geosearch xxx fromlonlat 15 37 bybox 0 10 km')
        then:
        reply == new ErrorReply('height or width cannot be negative')

        when:
        // Bug 5: BYBOX negative height should be rejected
        reply = gGroup.execute('geosearch xxx fromlonlat 15 37 bybox 10 -1 km')
        then:
        reply == new ErrorReply('height or width cannot be negative')

        when:
        // read mode with a missing source key replies an empty array
        reply = gGroup.execute('geosearch nosuchsrc frommember mmm byradius 100 km')
        then:
        reply == MultiBulkReply.EMPTY

        when:
        // Bug 77.5: withdist uses fixed 4 decimals, withcoord never uses scientific notation
        reply = gGroup.execute('geosearch xxx frommember m0 byradius 0.0001 m withdist withcoord')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 1
        def row = (reply as MultiBulkReply).replies[0] as MultiBulkReply
        (row.replies[1] as BulkReply).asString() == '0.0000'
        def coordRow = row.replies[2] as MultiBulkReply
        (coordRow.replies[0] as BulkReply).asString() == '13.361389'
        (coordRow.replies[1] as BulkReply).asString() == '38.115556'

        when:
        // Bug 77.9: existing source key with a missing frommember member is an error like redis
        reply = gGroup.execute('geosearch xxx frommember nosuchmember byradius 100 km')
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message == 'could not decode requested zset member'

        when:
        // Bug 77.9: store mode errors too and does not create the destination key
        reply = gGroup.execute('geosearchstore dst77c xxx frommember nosuchmember byradius 100 km')
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message == 'could not decode requested zset member'
        inMemoryGetSet.getBuf(slot, 'dst77c', 0, 0L) == null

        when:
        // Bug 77.6: withhash replies the geohash score as an integer reply like redis
        reply = gGroup.execute('geosearch xxx frommember m0 byradius 0.0001 m withhash')
        then:
        reply instanceof MultiBulkReply
        def hashRow = (reply as MultiBulkReply).replies[0] as MultiBulkReply
        hashRow.replies[1] instanceof IntegerReply
        (hashRow.replies[1] as IntegerReply).integer == RedisGeo.hashAsStore(new RedisGeo.P(13.361389, 38.115556))

        when:
        // read mode with an empty result replies an empty array
        reply = gGroup.execute('geosearch xxx fromlonlat 0 0 byradius 1 m')
        then:
        reply == MultiBulkReply.EMPTY

        when:
        // Bug 77.7: create the destination key first
        reply = gGroup.execute('geosearchstore dst77 xxx frommember mmm byradius 400 km')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 3
        inMemoryGetSet.getBuf(slot, 'dst77', 0, 0L) != null

        when:
        // Bug 77.7: an empty result must delete the stale destination key like redis
        reply = gGroup.execute('geosearchstore dst77 xxx fromlonlat 0 0 byradius 1 m')
        then:
        reply == IntegerReply.REPLY_0
        inMemoryGetSet.getBuf(slot, 'dst77', 0, 0L) == null

        when:
        // Bug 77.7: a missing source key with a stale destination deletes it too
        reply = gGroup.execute('geosearchstore dst77b xxx frommember mmm byradius 400 km')
        then:
        (reply as IntegerReply).integer == 3

        when:
        reply = gGroup.execute('geosearchstore dst77b nosuchsrc frommember mmm byradius 400 km')
        then:
        reply == IntegerReply.REPLY_0
        inMemoryGetSet.getBuf(slot, 'dst77b', 0, 0L) == null

        when:
        // Bug 77.7: cross worker empty store deletes the destination asynchronously
        gGroup.crossRequestWorker = false
        reply = gGroup.execute('geosearchstore dst77 xxx frommember mmm byradius 400 km')
        then:
        (reply as IntegerReply).integer == 3

        when:
        gGroup.crossRequestWorker = true
        reply = gGroup.execute('geosearchstore dst77 xxx fromlonlat 0 0 byradius 1 m')
        eventloopCurrent.run()
        then:
        reply instanceof AsyncReply
        (reply as AsyncReply).future.get(5, TimeUnit.SECONDS) == IntegerReply.REPLY_0
        inMemoryGetSet.getBuf(slot, 'dst77', 0, 0L) == null

        cleanup:
        eventloop.breakEventloop()
    }

    def 'test g group runs on two bound workers'() {
        given: 'a fresh 2-worker harness'
        def harness = new MultiWorkerTestHarness(2, (short) 4)
        def localPersist = LocalPersist.instance
        harness.assertEverySlotBound()
        def srcKey = harness.keyForWorker(0, 'gsrc')
        def dstKey = harness.keyForWorker(1, 'gdst')
        def srcOwner = 0
        def gGroup = new GGroup(null, null, null)
        gGroup.from(BaseCommand.mockAGroup((byte) 0, (byte) 2, (short) 4))
        harness.runOnKeyOwner(srcKey) { gGroup.execute("geoadd ${srcKey} 1 2 m") }

        when: 'geosearchstore reads the source on its owner and stores the result on the dst owner'
        gGroup.crossRequestWorker = true
        def before = MultiWorkerTestHarness.handoffCount()
        def reply = MultiWorkerTestHarness.awaitReply(
                harness.runOnWorker(srcOwner) {
                    gGroup.execute("geosearchstore ${dstKey} ${srcKey} FROMMEMBER m BYRADIUS 100 km ASC")
                })

        then: 'the reply type and value are exact'
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1L

        and: 'a cross-slot SlotHub hand-off really was dispatched'
        MultiWorkerTestHarness.handoffCount() > before

        and: 'geosearchstore is a WRITE: the dst key really exists on the worker that owns it'
        def readBack = MultiWorkerTestHarness.awaitReply(
                harness.runOnKeyOwner(dstKey) { gGroup.execute("geopos ${dstKey} m") })
        readBack instanceof MultiBulkReply
        (readBack as MultiBulkReply).getReplies().length == 1
        (readBack as MultiBulkReply).getReplies()[0] instanceof MultiBulkReply

        and: 'the two slot owners are on pairwise distinct threads'
        harness.owners.collect { it.ownerThreadId() }.toSet().size() == 2

        cleanup:
        harness.stop()
    }
}
