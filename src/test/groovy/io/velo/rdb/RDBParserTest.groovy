package io.velo.rdb

import io.netty.buffer.Unpooled
import spock.lang.Specification

import io.velo.command.RDBCallback
import io.velo.type.RedisHH
import io.velo.type.RedisHashKeys
import io.velo.type.RedisList
import io.velo.type.RedisZSet

class RDBParserTest extends Specification {
    class RDBCallbackImpl implements RDBCallback {
        Object result

        @Override
        void onString(byte[] valueBytes) {
            println "String: ${new String(valueBytes)}"
            result = valueBytes
        }

        @Override
        void onList(RedisList rl) {
            def str = rl.list.collect { new String(it) }.join(',')
            println "List: " + str
            result = rl
        }

        @Override
        void onSet(RedisHashKeys rhk) {
            def str = rhk.set.join(',')
            println "Set: " + str
            result = rhk
        }

        @Override
        void onZSet(RedisZSet rz) {
            def str = rz.set.collect {
                "${new String(it.member())}:${it.score()}".toString()
            }.join(',')
            println "ZSet: " + str
            result = rz
        }

        @Override
        void onHash(RedisHH rhh) {
            def str = rhh.map.collect {
                "${it.key}:${new String(it.value)}".toString()
            }.join(',')
            println "Hash: " + str
            result = rhh
        }
    }

    def 'test read entry'() {
        given:
        def parser = new RDBParser()
        def callback = new RDBCallbackImpl()

        when:
        def aBytes = new byte[]{
                (byte) 0x00, (byte) 0xC2, (byte) 0xA0, (byte) 0x86,
                (byte) 0x01, (byte) 0x00, (byte) 0x0B, (byte) 0x00,
                (byte) 0x98, (byte) 0xFB, (byte) 0xBE, '#',
                (byte) 0x92, (byte) 0xB0, 'O', (byte) 0xFD
        }
        parser.readEntry(Unpooled.wrappedBuffer(aBytes), callback)
        then:
        1 == 1

        when:
        def bBytes = new byte[]{
                (byte) 0x00, (byte) 0xC1, ',',
                (byte) 0x01, (byte) 0x0B, (byte) 0x00,
                (byte) 0xFC, (byte) 0x9D, (byte) 0xDC,
                (byte) 0x81, (byte) 0x98, (byte) 0x1D,
                (byte) 0xB5, (byte) 0x99
        }
        parser.readEntry(Unpooled.wrappedBuffer(bBytes), callback)
        then:
        1 == 1

        when:
        def cBytes = new byte[]{
                (byte) 0x00, (byte) 0xC2, (byte) 0xA0, (byte) 0x86,
                (byte) 0x01, (byte) 0x00, (byte) 0x0B, (byte) 0x00,
                (byte) 0x98, (byte) 0xFB, (byte) 0xBE, '#',
                (byte) 0x92, (byte) 0xB0, 'O', (byte) 0xFD
        }
        parser.readEntry(Unpooled.wrappedBuffer(cBytes), callback)
        then:
        1 == 1

        when:
        def dBytes = new byte[]{
                (byte) 0x00,
                '\n',
                '9', '9', '9', '9', '9', '9', '9', '9', '9', '9',
                (byte) 0x0B, (byte) 0x00,
                (byte) 0xBB, (byte) 0xB5, (byte) 0x7F, (byte) 0xEA,
                '"',
                (byte) 0xCC, (byte) 0x06,
                '['
        }
        parser.readEntry(Unpooled.wrappedBuffer(dBytes), callback)
        then:
        1 == 1

        when:
        def lzfBytes = new byte[]{
                0, -61, 29, 64, -112, 10, 49, 50, 51, 52, 53, 54, 55, 56, 57, 48, 49, -32,
                40, 9, 6, 97, 98, 99, 100, 101, 102, 103, -32, 66, 6, 1, 102, 103, 11, 0, 92,
                -50, -102, -30, -48, 48, -109, 59
        }
        parser.readEntry(Unpooled.wrappedBuffer(lzfBytes), callback)
        then:
        1 == 1

        when:
        def quickListBytes = new byte[]{
                18, 1, 2, 13, 13, 0, 0, 0, 3, 0, 3, 1, 2, 1, 1, 1, -1, 11, 0, -41, 54, 8, 47, -114, -101, -61, 115
        }
        parser.readEntry(Unpooled.wrappedBuffer(quickListBytes), callback)
        then:
        callback.result instanceof RedisList
        (callback.result as RedisList).size() == 3

        when:
        def quickListBytes2 = new byte[]{
                18, 1, 2, -61, 27, 58, 7, 58, 0, 0, 0, 3, 0, -86, 120, -32, 10, 0, 0, 121, -32, 12, 0, 8, 43, 123,
                1, -125, 97, 98, 99, 4, -1, 11, 0, -97, -87, -115, -24, 84, 76, 89, -41
        }
        parser.readEntry(Unpooled.wrappedBuffer(quickListBytes2), callback)
        then:
        callback.result instanceof RedisList
        (callback.result as RedisList).size() == 3

        when:
        def intSetBytes = new byte[]{
                11, 16, 2, 0, 0, 0, 4, 0, 0, 0, 1, 0, 2, 0, 3, 0, 57, 48, 11, 0, 35, 37, -93, -95, 90, -94, 52, -1
        }
        parser.readEntry(Unpooled.wrappedBuffer(intSetBytes), callback)
        then:
        callback.result instanceof RedisHashKeys
        (callback.result as RedisHashKeys).set.size() == 4

        when:
        def listPackSetBytes = new byte[]{
                20, 14, 14, 0, 0, 0, 2, 0, -125, 97, 98, 99, 4, 123, 1, -1, 11, 0, -88, 69, 96, -99, 43, -117, 76,
                105
        }
        parser.readEntry(Unpooled.wrappedBuffer(listPackSetBytes), callback)
        then:
        callback.result instanceof RedisHashKeys
        (callback.result as RedisHashKeys).set.size() == 2

        when:
        def listPackHashBytes = new byte[]{
                16, 22, 22, 0, 0, 0, 4, 0, -125, 97, 98, 99, 4, 123, 1, -125, 120, 121, 122, 4, -63, -56, 2, -1, 11,
                0, -45, -126, 97, -43, 63, 50, 75, -103
        }
        parser.readEntry(Unpooled.wrappedBuffer(listPackHashBytes), callback)
        then:
        callback.result instanceof RedisHH
        (callback.result as RedisHH).map.size() == 2

        when:
        def listPackZSetBytes = new byte[]{
                17, 21, 21, 0, 0, 0, 4, 0, -125, 97, 97, 97, 4, 1, 1, -125, 98, 98, 98, 4, 2, 1, -1, 11, 0, 68, 51,
                25, 105, 59, 101, 71, -54
        }
        parser.readEntry(Unpooled.wrappedBuffer(listPackZSetBytes), callback)
        then:
        callback.result instanceof RedisZSet
        (callback.result as RedisZSet).set.size() == 2
    }

    def 'test dump string'() {
        given:
        def parser = new RDBParser()
        def callback = new RDBCallbackImpl()

        when:
        def bytesByte = RDBParser.dumpString('12'.bytes)
        parser.readEntry(Unpooled.wrappedBuffer(bytesByte), callback)
        then:
        callback.result as byte[] == '12'.bytes

        when:
        def bytesShort = RDBParser.dumpString('123'.bytes)
        parser.readEntry(Unpooled.wrappedBuffer(bytesShort), callback)
        then:
        callback.result as byte[] == '123'.bytes

        when:
        def bytesInt = RDBParser.dumpString('1234'.bytes)
        parser.readEntry(Unpooled.wrappedBuffer(bytesInt), callback)
        then:
        callback.result as byte[] == '1234'.bytes

        when:
        def bytesLong = RDBParser.dumpString('1234567890'.bytes)
        parser.readEntry(Unpooled.wrappedBuffer(bytesLong), callback)
        then:
        callback.result as byte[] == '1234567890'.bytes

        when:
        def bytes = RDBParser.dumpString('hello world'.bytes)
        parser.readEntry(Unpooled.wrappedBuffer(bytes), callback)
        then:
        callback.result as byte[] == 'hello world'.bytes
    }

    def 'test is redis integer string'() {
        when: 'canonical integers are accepted'
        def valid = RDBParser.isRedisIntegerString('123'.bytes)
        then:
        valid

        when:
        valid = RDBParser.isRedisIntegerString('-123'.bytes)
        then:
        valid

        when: 'zero is the only accepted form starting with 0'
        valid = RDBParser.isRedisIntegerString('0'.bytes)
        then:
        valid

        when: 'the long range boundaries are canonical forms, the range check belongs to the caller'
        valid = RDBParser.isRedisIntegerString('9223372036854775807'.bytes)
        then:
        valid

        when:
        valid = RDBParser.isRedisIntegerString('-9223372036854775808'.bytes)
        then:
        valid

        when: 'a beyond-range literal is still a canonical form, parseLong rejects the range'
        valid = RDBParser.isRedisIntegerString('9223372036854775808'.bytes)
        then:
        valid

        when: 'a leading plus is a java-only literal'
        def invalid = RDBParser.isRedisIntegerString('+5'.bytes)
        then:
        !invalid

        when: 'leading zeros are not canonical'
        invalid = RDBParser.isRedisIntegerString('05'.bytes)
        then:
        !invalid

        when: 'negative zero is not canonical'
        invalid = RDBParser.isRedisIntegerString('-0'.bytes)
        then:
        !invalid

        when: 'zero followed by more chars is not canonical'
        invalid = RDBParser.isRedisIntegerString('0x10'.bytes)
        then:
        !invalid

        when: 'a lone minus sign is not an integer'
        invalid = RDBParser.isRedisIntegerString('-'.bytes)
        then:
        !invalid

        when: 'a double minus is not an integer'
        invalid = RDBParser.isRedisIntegerString('--5'.bytes)
        then:
        !invalid

        when: 'a float literal is not an integer'
        invalid = RDBParser.isRedisIntegerString('1.0'.bytes)
        then:
        !invalid

        when: 'an exponent literal is not an integer'
        invalid = RDBParser.isRedisIntegerString('1e5'.bytes)
        then:
        !invalid

        when: 'a hex literal is not an integer'
        invalid = RDBParser.isRedisIntegerString('0x10'.bytes)
        then:
        !invalid

        when: 'trailing garbage is not an integer'
        invalid = RDBParser.isRedisIntegerString('12a'.bytes)
        then:
        !invalid

        when: 'surrounding whitespace is not an integer'
        invalid = RDBParser.isRedisIntegerString(' 1'.bytes)
        then:
        !invalid

        when:
        invalid = RDBParser.isRedisIntegerString('1 '.bytes)
        then:
        !invalid

        when: 'an empty string is not an integer'
        invalid = RDBParser.isRedisIntegerString(''.bytes)
        then:
        !invalid

        when: 'letters are not an integer'
        invalid = RDBParser.isRedisIntegerString('abc'.bytes)
        then:
        !invalid
    }

    def 'test dump types'() {
        given:
        def parser = new RDBParser()
        def callback = new RDBCallbackImpl()

        when:
        // set
        def rhk = new RedisHashKeys()
        rhk.add('member0')
        rhk.add('member1')
        def bytesSet = RDBParser.dumpSet(rhk)
        parser.readEntry(Unpooled.wrappedBuffer(bytesSet), callback)
        then:
        callback.result instanceof RedisHashKeys
        (callback.result as RedisHashKeys).set.size() == 2

        when:
        // hash
        def rhh = new RedisHH()
        rhh.put('field0', 'value0'.bytes)
        rhh.put('field1', 'value1'.bytes)
        def bytesHash = RDBParser.dumpHash(rhh)
        parser.readEntry(Unpooled.wrappedBuffer(bytesHash), callback)
        then:
        callback.result instanceof RedisHH
        (callback.result as RedisHH).map.size() == 2

        when:
        // list
        def rl = new RedisList()
        rl.addLast('value0'.bytes)
        rl.addLast('value1'.bytes)
        def bytesList = RDBParser.dumpList(rl)
        parser.readEntry(Unpooled.wrappedBuffer(bytesList), callback)
        then:
        callback.result instanceof RedisList
        (callback.result as RedisList).size() == 2

        when:
        // zset
        def rz = new RedisZSet()
        rz.add(0.1, 'member0')
        rz.add(0.2, 'member1')
        def bytesZSet = RDBParser.dumpZSet(rz)
        parser.readEntry(Unpooled.wrappedBuffer(bytesZSet), callback)
        then:
        callback.result instanceof RedisZSet
        (callback.result as RedisZSet).set.size() == 2
    }

    def 'test readEntry rejects truncated or negative RDB lengths and parses zipmap with free byte'() {
        given:
        def parser = new RDBParser()
        def callback = new RDBCallbackImpl()

        when: 'plain string declares length 50 with only 3 bytes remaining'
        parser.readEntry(Unpooled.wrappedBuffer([0, 50, (byte) 'a', (byte) 'b', (byte) 'c'] as byte[]), callback)
        then:
        thrown(IllegalArgumentException)

        when: '32-bit length with MSB set (0x80 FF FF FF FF) must not become negative array size'
        parser.readEntry(Unpooled.wrappedBuffer([0, (byte) 0x80, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF] as byte[]), callback)
        then:
        thrown(IllegalArgumentException)

        when: 'valid Redis zipmap hash with free padding byte between entries'
        // zipmap payload:
        // zmlen=2,
        // entry 1: keyLen=2 "k1", valLen=2, free=1, "v1", 0x00(pad),
        // entry 2: keyLen=2 "k2", valLen=3, free=0, "val",
        // end=0xFF
        def zipmapPayload = [
                2,
                2, (byte) 'k', (byte) '1', 2, 1, (byte) 'v', (byte) '1', 0,
                2, (byte) 'k', (byte) '2', 3, 0, (byte) 'v', (byte) 'a', (byte) 'l',
                (byte) 0xFF
        ] as byte[]
        def rdbZipMap = new byte[2 + zipmapPayload.length]
        rdbZipMap[0] = 9 // RDB_TYPE_HASH_ZIP_MAP
        rdbZipMap[1] = (byte) zipmapPayload.length
        System.arraycopy(zipmapPayload, 0, rdbZipMap, 2, zipmapPayload.length)
        parser.readEntry(Unpooled.wrappedBuffer(rdbZipMap), callback)

        then:
        callback.result instanceof RedisHH
        def hh = callback.result as RedisHH
        hh.map.size() == 2
        new String(hh.get('k1')) == 'v1'
        new String(hh.get('k2')) == 'val'

        when: 'zipmap with zmlen=254 (unknown count, scan to 0xFF) and 0xFE 4-byte value length'
        def bigVal = ('x' * 260).bytes
        def baos = new ByteArrayOutputStream()
        baos.write(254) // unknown zmlen -> scan to 0xFF
        baos.write(1)
        baos.write((byte) 'f')
        baos.write(0xFE) // 4-byte LE value length
        baos.write(bigVal.length & 0xFF)
        baos.write((bigVal.length >> 8) & 0xFF)
        baos.write((bigVal.length >> 16) & 0xFF)
        baos.write((bigVal.length >> 24) & 0xFF)
        baos.write(0) // free=0
        baos.write(bigVal)
        baos.write(0xFF) // end marker
        def zmBytes = baos.toByteArray()
        def rdbZm2 = new byte[1 + 2 + zmBytes.length]
        rdbZm2[0] = 9 // RDB_TYPE_HASH_ZIP_MAP
        rdbZm2[1] = (byte) (0x40 | ((zmBytes.length >> 8) & 0x3F))
        rdbZm2[2] = (byte) (zmBytes.length & 0xFF)
        System.arraycopy(zmBytes, 0, rdbZm2, 3, zmBytes.length)
        parser.readEntry(Unpooled.wrappedBuffer(rdbZm2), callback)
        then:
        callback.result instanceof RedisHH
        (callback.result as RedisHH).get('f') == bigVal
    }
}
