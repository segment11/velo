package io.velo.type

import spock.lang.Specification

import java.nio.ByteBuffer

class RedisZSetTest extends Specification {
    def 'zset'() {
        given:
        def rz = new RedisZSet()

        when:
        rz.add(1, 'a')
        rz.add(2, 'b')
        rz.add(3, 'c')
        def memberA = rz.get('a')
        memberA.score(1)
        then:
        !rz.isEmpty()
        rz.size() == 3
        rz.getMemberMap().size() == 3
        rz.contains('a')
        memberA.initRank == 0
        !rz.remove('d')
        !rz.add(0.9, 'a', false, false)
        rz.add(1.8, 'b', true, true)
        rz.between(1, true, 2, true).collect { it.member() }.join(',') == 'a,b'
        rz.betweenByMember('a', true, 'b', true).collect { it.value.score() }.join(',') == '1.0,1.8'
        rz.betweenByMember('-', true, '+', true).collect { it.value.score() }.join(',') == '1.0,1.8,3.0'
        rz.between(Double.NEGATIVE_INFINITY, false, Double.POSITIVE_INFINITY, false).collect { it.member() }.join(',') == 'a,b,c'
        rz.between(0.9, true, 1.8, true).collect { it.member() }.join(',') == 'a,b'
        rz.between(1.0, false, 3.0, false).collect { it.member() }.join(',') == 'b'

        when:
        def rz2 = new RedisZSet()
        then:
        rz2.betweenByMember('-', true, '+', true).isEmpty()

        when:
        def isDeletedA = rz.remove('a')
        then:
        isDeletedA
        rz.size() == 2
        !rz.contains('a')

        when:
        rz.add(4, 'd')
        rz.add(5, 'e')
        rz.print()
        println rz.toString()
        then:
        rz.size() == 4
        rz.getSet().size() == 4
        rz.contains('d')
        rz.contains('e')
        rz.pollFirst().member() == 'b'
        rz.pollLast().member() == 'e'
        rz.pollLast().member() == 'd'
        rz.pollLast().member() == 'c'
        rz.pollFirst() == null
        rz.pollLast() == null

        when:
        rz.clear()
        then:
        rz.size() == 0
    }

    def 'between exact score range boundaries'() {
        given:
        def rz = new RedisZSet()
        rz.add(1.0, 'a')
        rz.add(1024.0, 'b')
        rz.add(2000.0, 'c')

        expect:
        // an inclusive max must include the member whose score equals max, at any magnitude
        rz.between(Double.NEGATIVE_INFINITY, true, 1024.0, true).collect { it.member() } == ['a', 'b']
        rz.between(1000.0, true, 2000.0, true).collect { it.member() } == ['b', 'c']
        rz.between(1000.0, false, 2000.0, true).collect { it.member() } == ['b', 'c']
        rz.between(1000.0, true, 2000.0, false).collect { it.member() } == ['b']

        and:
        // ms-timestamp magnitude
        def ts = new RedisZSet()
        ts.add(1700000000000.0, 'epoch')
        ts.between(Double.NEGATIVE_INFINITY, true, 1700000000000.0, true).collect { it.member() } == ['epoch']
        ts.between(1700000000000.0, true, Double.POSITIVE_INFINITY, true).collect { it.member() } == ['epoch']
        ts.between(1700000000000.0, false, Double.POSITIVE_INFINITY, true).isEmpty()

        and:
        // an exclusive min must not leak the member scored one ulp below it
        // (the old epsilon widened window admitted it); the member above stays in range
        def leakers = new RedisZSet()
        leakers.add(299.99999999999994, 'below') // 300 - 1 ulp
        leakers.add(300.00000000000006, 'above') // 300 + 1 ulp
        leakers.between(300.0, false, Double.POSITIVE_INFINITY, true).collect { it.member() } == ['above']
        leakers.between(Double.NEGATIVE_INFINITY, true, 300.0, false).collect { it.member() } == ['below']
        leakers.between(300.0, true, 300.0, true).isEmpty()

        and:
        // controls below the old epsilon-absorption threshold keep working
        def small = new RedisZSet()
        small.add(1.0, 'a')
        small.add(1023.5, 'b')
        small.between(Double.NEGATIVE_INFINITY, true, 1023.5, true).collect { it.member() } == ['a', 'b']
        small.between(1.0, true, 1023.5, false).collect { it.member() } == ['a']

        and:
        // a corrupt NaN score (only reachable from bad persisted bytes, decode skips the crc)
        // sorts last and belongs to no range
        def nanRz = new RedisZSet()
        nanRz.add(1.0, 'a')
        nanRz.add(2.0, 'b')
        def nanEncoded = nanRz.encodeButDoNotCompress()
        // entry layout: short memberLen + double score + member bytes; entry 0 is 'a' (1 byte)
        def nanBuffer = ByteBuffer.wrap(nanEncoded)
        nanBuffer.putDouble(RedisZSet.HEADER_LENGTH + 2 + 8 + 1 + 2, Double.NaN)
        def nanDecoded = RedisZSet.decode(nanEncoded, false)
        nanDecoded.size() == 2
        nanDecoded.between(Double.NEGATIVE_INFINITY, true, 5.0, true).collect { it.member() } == ['a']
    }

    def 'encode'() {
        given:
        def rz = new RedisZSet()

        when:
        rz.add(1, 'a')
        rz.add(2, 'b')
        rz.add(3, 'c')
        def encoded = rz.encode()
        encoded = rz.encodeButDoNotCompress()
        def rz2 = RedisZSet.decode(encoded, false)
        def rz3 = RedisZSet.decode(encoded)
        then:
        rz2.size() == 3
        rz3.size() == 3
        RedisZSet.getSizeWithoutDecode(encoded) == 3
        rz2.contains('a')
        rz2.contains('b')
        rz2.contains('c')
        rz2.get('a').score() == 1
        rz2.get('b').score() == 2
        rz2.get('c').score() == 3
    }

    def 'decode crc32 not match'() {
        given:
        def rz = new RedisZSet()

        when:
        rz.add(1, 'a')
        rz.add(2, 'b')
        rz.add(3, 'c')
        def encoded = rz.encode()
        encoded[RedisZSet.HEADER_LENGTH - 4] = Byte.MAX_VALUE
        boolean exception = false
        try {
            RedisZSet.decode(encoded, true)
        } catch (IllegalStateException e) {
            println e.message
            exception = true
        }
        then:
        exception
    }

    def 'iterate'() {
        given:
        def rz = new RedisZSet()

        when:
        rz.add(1, 'a')
        rz.add(2, 'b')
        rz.add(3, 'c')
        def encoded = rz.encode()
        List<String> list = []
        RedisZSet.iterate(encoded, false) { memberBytes, score, rank ->
            list << (new String(memberBytes) + ':' + score + ':' + rank)
            return false
        }
        then:
        list == ['a:1.0:0', 'b:2.0:1', 'c:3.0:2']

        when:
        list.clear()
        RedisZSet.iterate(encoded, true) { memberBytes, score, rank ->
            list << (new String(memberBytes) + ':' + score + ':' + rank)
            if ('a'.bytes == memberBytes) {
                return true
            }
            return false
        }
        then:
        list == ['a:1.0:0']
    }

    def 'max score member'() {
        given:
        def rz = new RedisZSet()

        when:
        rz.add(1, 'a')
        rz.add(2, 'b')
        rz.add(2, 'zz')
        rz.add(3, 'c')
        rz.add(3, 'zz')
        then:
        rz.pollLast().member() == 'zz'
    }

    def 'encode size 0'() {
        given:
        def rz = new RedisZSet()

        when:
        def encoded = rz.encode()
        def rz2 = RedisZSet.decode(encoded, false)
        then:
        rz2.size() == 0
    }

    def 'test compress'() {
        given:
        def rz = new RedisZSet()
        def longString = 'aaaaabbbbbccccc' * 10

        when:
        RedisHH.PREFER_COMPRESS_RATIO = 0.9
        10.times {
            rz.add(it, longString + it)
        }
        def encoded = rz.encode()
        def rz2 = RedisZSet.decode(encoded)
        then:
        rz2.size() == 10
        rz.set == rz2.set

        when:
        // compress ratio too big, ignore
        RedisHH.PREFER_COMPRESS_RATIO = 0.1
        def rz4 = new RedisZSet()
        5.times {
            rz4.add(it, UUID.randomUUID().toString())
        }
        def encoded4 = rz4.encode()
        then:
        // uuid length is 36
        encoded4.length == RedisZSet.HEADER_LENGTH + 5 * (2 + 8 + 36)
    }

    def 'test encode throws when size exceeds Short.MAX_VALUE'() {
        given:
        def rz = new RedisZSet()
        int sizeToTest = ((int) Short.MAX_VALUE) + 1

        when:
        sizeToTest.times { i ->
            rz.add((double) i, "member" + i)
        }

        then:
        rz.size() == sizeToTest

        when:
        rz.encode()

        then:
        def e = thrown(IllegalStateException)
        e.message.contains('exceeds')
    }

    def 'test encode normal size works'() {
        given:
        def rz = new RedisZSet()
        100.times {
            rz.add(it, 'member_' + it)
        }

        expect:
        rz.size() == 100

        when:
        def encoded = rz.encode()

        then:
        noExceptionThrown()
        def decodedSize = RedisZSet.getSizeWithoutDecode(encoded)
        decodedSize == 100
    }

    def 'test decode throws on invalid member length'() {
        given:
        def rz = new RedisZSet()
        rz.add(1.0, 'a')
        def encoded = rz.encode()
        def buffer = ByteBuffer.wrap(encoded)
        buffer.putShort(RedisZSet.HEADER_LENGTH, (short) -1)

        when:
        RedisZSet.decode(encoded, false)

        then:
        def e = thrown(IllegalStateException)
        e.message.contains('Invalid zset member length')
    }

    def 'test iterate throws on invalid member length'() {
        given:
        def rz = new RedisZSet()
        rz.add(1.0, 'a')
        def encoded = rz.encode()
        def buffer = ByteBuffer.wrap(encoded)
        buffer.putShort(RedisZSet.HEADER_LENGTH, (short) -1)

        when:
        RedisZSet.iterate(encoded, false) { bytes, score, rank -> false }

        then:
        def e = thrown(IllegalStateException)
        e.message.contains('Invalid zset member length')
    }

    def 'test decode throws on oversized member length'() {
        given:
        def rz = new RedisZSet()
        rz.add(1.0, 'a')
        def encoded = rz.encode()
        def buffer = ByteBuffer.wrap(encoded)
        buffer.putShort(RedisZSet.HEADER_LENGTH, (short) 10000)

        when:
        RedisZSet.decode(encoded, false)

        then:
        def e = thrown(IllegalStateException)
        e.message.contains('exceeds remaining buffer')
    }

    def 'test iterate throws on oversized member length'() {
        given:
        def rz = new RedisZSet()
        rz.add(1.0, 'a')
        def encoded = rz.encode()
        def buffer = ByteBuffer.wrap(encoded)
        buffer.putShort(RedisZSet.HEADER_LENGTH, (short) 10000)

        when:
        RedisZSet.iterate(encoded, false) { bytes, score, rank -> false }

        then:
        def e = thrown(IllegalStateException)
        e.message.contains('exceeds remaining buffer')
    }
}
