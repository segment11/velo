package io.velo.type

import java.nio.ByteBuffer

import spock.lang.Specification

class RedisListTest extends Specification {

    def 'list'() {
        given:
        def rl = new RedisList()

        when:
        rl.addFirst('a'.bytes)
        rl.addFirst('b'.bytes)
        rl.addFirst('c'.bytes)
        then:
        rl.size() == 3
        rl.get(0) == 'c'.bytes
        rl.get(1) == 'b'.bytes
        rl.get(2) == 'a'.bytes

        when:
        rl.addLast('d'.bytes)
        then:
        rl.size() == 4
        rl.getList().size() == 4
        rl.get(3) == 'd'.bytes

        when:
        // c e b a d
        rl.addAt(1, 'e'.bytes)
        then:
        rl.size() == 5
        rl.get(1) == 'e'.bytes

        when:
        // c f b a d
        rl.setAt(1, 'f'.bytes)
        then:
        rl.size() == 5
        rl.get(1) == 'f'.bytes
        rl.indexOf('f'.bytes) == 1
        rl.indexOf('g'.bytes) == -1

        when:
        // f b a d
        rl.removeFirst()
        // f b a
        rl.removeLast()
        then:
        rl.size() == 3
        rl.get(0) == 'f'.bytes
        rl.get(2) == 'a'.bytes
    }

    def 'encode'() {
        given:
        def rl = new RedisList()

        when:
        rl.addFirst('a'.bytes)
        rl.addFirst('b'.bytes)
        rl.addFirst('c'.bytes)
        def encoded = rl.encode()
        encoded = rl.encodeButDoNotCompress()
        def rl2 = RedisList.decode(encoded)
        then:
        rl2.size() == 3
        RedisList.getSizeWithoutDecode(encoded) == 3
        rl2.get(0) == 'c'.bytes
        rl2.get(1) == 'b'.bytes
        rl2.get(2) == 'a'.bytes
    }

    def 'decode crc32 not match'() {
        given:
        def rl = new RedisList()

        when:
        rl.addFirst('a'.bytes)
        rl.addFirst('b'.bytes)
        rl.addFirst('c'.bytes)
        def encoded = rl.encode()
        encoded[RedisList.HEADER_LENGTH - 4] = 0
        boolean exception = false
        try {
            RedisList.decode(encoded)
        } catch (IllegalStateException e) {
            println e.message
            exception = true
        }
        then:
        exception
    }

    def 'encode size 0'() {
        given:
        def rl = new RedisList()

        when:
        def encoded = rl.encode()
        def rl2 = RedisList.decode(encoded, false)
        then:
        rl2.size() == 0

        when:
        rl.addFirst('a'.bytes)
        def encoded2 = rl.encode()
        def rl3 = RedisList.decode(encoded2, false)
        then:
        rl3.size() == 1
    }

    def 'iterate'() {
        given:
        def rl = new RedisList()

        when:
        rl.addFirst('a'.bytes)
        rl.addLast('b'.bytes)
        def encoded = rl.encode()
        List<String> list = []
        RedisList.iterate(encoded, false) { bytes, i ->
            list << new String(bytes)
            return false
        }
        then:
        list == ['a', 'b']

        when:
        list.clear()
        RedisList.iterate(encoded, true) { bytes, i ->
            list << new String(bytes)
            if ('a' == new String(bytes)) {
                return true
            }
            return false
        }
        then:
        list == ['a']
    }

    def 'test compress'() {
        given:
        def rl = new RedisList()
        def longStringBytes = ('aaaaabbbbbccccc' * 10).bytes

        when:
        RedisHH.PREFER_COMPRESS_RATIO = 0.9
        10.times {
            rl.addFirst(longStringBytes)
        }
        def encoded = rl.encode()
        def rl2 = RedisList.decode(encoded)
        then:
        rl2.size() == 10
        rl.list == rl2.list

        when:
        // compress ratio too big, ignore
        RedisHH.PREFER_COMPRESS_RATIO = 0.1
        def rl4 = new RedisList()
        5.times {
            rl4.addFirst(UUID.randomUUID().toString().bytes)
        }
        def encoded4 = rl4.encode()
        then:
        // uuid length is 36
        encoded4.length == RedisList.HEADER_LENGTH + 5 * (2 + 36)
    }

    def 'test encode throws when size exceeds short MAX_VALUE'() {
        given:
        def rl = new RedisList()
        int sizeToTest = ((int) Short.MAX_VALUE) + 1

        when:
        sizeToTest.times { i ->
            rl.addLast(("item" + i).bytes)
        }

        then:
        rl.size() == sizeToTest

        when:
        rl.encode()

        then:
        def e = thrown(IllegalStateException)
        e.message.contains('exceeds')
    }

    def 'test iterate throws when entry length is invalid'() {
        when:
        def malformed = ByteBuffer.allocate(RedisList.HEADER_LENGTH + 2 + 4)
        malformed.putShort((short) 1)
        malformed.putInt(0)
        malformed.putInt(2 + 4)
        malformed.putInt(0)
        malformed.putShort((short) -1)
        malformed.putInt(123456)

        then:
        malformed.array().length == RedisList.HEADER_LENGTH + 2 + 4

        when:
        RedisList.iterate(malformed.array(), false) { bytes, i -> false }

        then:
        def e = thrown(IllegalStateException)
        e.message.contains('length')
    }

    def 'test decode throws on oversized positive entry length'() {
        given:
        def rl = new RedisList()
        rl.addFirst('a'.bytes)
        def encoded = rl.encode()
        def buffer = ByteBuffer.wrap(encoded)
        buffer.putShort(RedisList.HEADER_LENGTH, (short) 10000)

        when:
        RedisList.decode(encoded, false)

        then:
        def e = thrown(IllegalStateException)
        e.message.contains('exceeds remaining buffer')
    }

    def 'test iterate throws on oversized positive entry length'() {
        given:
        def rl = new RedisList()
        rl.addFirst('a'.bytes)
        def encoded = rl.encode()
        def buffer = ByteBuffer.wrap(encoded)
        buffer.putShort(RedisList.HEADER_LENGTH, (short) 10000)

        when:
        RedisList.iterate(encoded, false) { bytes, i -> false }

        then:
        def e = thrown(IllegalStateException)
        e.message.contains('exceeds remaining buffer')
    }

    def 'is empty'() {
        given:
        def rl = new RedisList()

        when:
        def emptyAtFirst = rl.isEmpty()
        then:
        emptyAtFirst

        when:
        rl.addFirst('a'.bytes)
        def notEmptyAfterAdd = rl.isEmpty()
        then:
        !notEmptyAfterAdd

        when:
        rl.removeFirst()
        def emptyAfterRemove = rl.isEmpty()
        then:
        emptyAfterRemove
        rl.size() == 0
    }

    def 'test encode rejects element length exceeding short max'() {
        given:
        def rl = new RedisList()
        rl.addLast(new byte[Short.MAX_VALUE + 1])

        when:
        rl.encode()

        then:
        def e = thrown(IllegalStateException)
        e.message.contains('exceeds Short.MAX_VALUE')
    }
}
