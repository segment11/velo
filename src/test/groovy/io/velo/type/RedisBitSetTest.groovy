package io.velo.type

import spock.lang.Specification

class RedisBitSetTest extends Specification {
    def 'test set materialises exact byte length'() {
        expect:
        // a new key grows to exactly offset/8+1 bytes, the length redis persists
        def fresh7 = new RedisBitSet(null)
        fresh7.set(7, true)
        fresh7.valueBytes.length == 1

        def fresh30 = new RedisBitSet(null)
        fresh30.set(30, false)
        fresh30.valueBytes.length == 4

        def fresh100 = new RedisBitSet(null)
        fresh100.set(100, true)
        fresh100.valueBytes.length == 13

        and:
        // an existing string is only grown, never padded or shrunk
        def three = new RedisBitSet('abc'.bytes)
        three.set(9, true)
        three.valueBytes.length == 3

        def grown = new RedisBitSet('abc'.bytes)
        grown.set(30, true)
        grown.valueBytes.length == 4

        and:
        // set(0, false) on a new key still persists a 1-byte zero string (redis marks it dirty)
        def zero = new RedisBitSet(null)
        def zeroResult = zero.set(0, false)
        zeroResult.isExpanded()
        !zeroResult.isChanged()
        zero.valueBytes.length == 1
    }

    def 'test get and set'() {
        given:
        def values = new byte[16]
        byte[] nullValues = null

        def bs = new RedisBitSet(values)
        def bs1 = new RedisBitSet(nullValues)

        expect:
        bs.valueBytes == new byte[16]
        bs1.valueBytes == new byte[0]
        !bs.get(0)
        !bs1.get(0)
        !bs.get(200)

        when:
        def result = bs.set(0, true)
        def result1 = bs1.set(0, true)
        println result
        println result1
        then:
        !result.isExpanded()
        result.isChanged()
        !result.oldBit1
        result1.isExpanded()
        result1.isChanged()
        !result1.oldBit1

        when:
        result = bs.set(0, true)
        then:
        !result.isChanged()
        bs.get(0)

        when:
        bs.set(0, false)
        result = bs.set(0, false)
        then:
        !result.isChanged()
        !bs.get(0)

        when:
        // 16 * 8 = 128 < 200
        result = bs.set(200, true)
        then:
        result.isExpanded()
        result.isChanged()
        !result.oldBit1

        when:
        result = bs.set(200, false)
        then:
        result.oldBit1
    }
}
