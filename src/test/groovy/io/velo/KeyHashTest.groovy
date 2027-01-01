package io.velo


import spock.lang.Specification

class KeyHashTest extends Specification {
    def 'test hash'() {
        given:
        def keyList = (0..<10).collect {
            UUID.randomUUID().toString()
        }

        when:
        Set<Integer> hash32Set = []
        Set<Long> hash64Set = []
        keyList.each {
            hash32Set.add(KeyHash.hash32(it.bytes))
            hash64Set.add(KeyHash.hash(it.bytes))
        }
        then:
        hash32Set.size() == keyList.size()
        hash64Set.size() == keyList.size()

        when:
        def h0 = KeyHash.hashOffset(keyList[0].bytes, 0, keyList[0].length() - 10)
        def h00 = KeyHash.hash32Offset(keyList[0].bytes, 0, keyList[0].length() - 10)
        then:
        h0 != h00
    }

    def 'test split index'() {
        expect:
        KeyHash.splitIndex(0L, (byte) 1, 0) == 0
        KeyHash.splitIndex(1L, (byte) 3, 0) < 3
        KeyHash.splitIndex(10L, (byte) 3, 0) == 0
        KeyHash.splitIndex(11L, (byte) 3, 0) == 1
        KeyHash.splitIndex(12L, (byte) 3, 0) == 2

        KeyHash.splitIndex(13L, (byte) 3, 0) < 3
    }

    def 'test bucket index'() {
        given:
        def keyList = (0..<10).collect {
            UUID.randomUUID().toString()
        }

        for (key in keyList) {
            println 'key: ' + key + ', bucket index: ' + KeyHash.bucketIndex(KeyHash.hash(key.bytes))
        }

        expect:
        1 == 1

        when:
        def key = 'x'
        def keyHash = KeyHash.hash(key.bytes)
        then:
        keyHash != 0

        when:
        key = 'xxxx'
        keyHash = KeyHash.hash(key.bytes)
        then:
        keyHash != 0

        when:
        key = 'xhxx'
        keyHash = KeyHash.hash(key.bytes)
        then:
        keyHash != 0

        when:
        def xhNoUnderscore = 'xh!foo'
        def xhNonNumeric = 'xh!abc_bar'
        def xhPinned = 'xh!0_key:000000000001'
        then:
        KeyHash.hash(xhNoUnderscore.bytes) == KeyHash.hashOffset(xhNoUnderscore.bytes, 0, xhNoUnderscore.bytes.length)
        KeyHash.hash(xhNonNumeric.bytes) == KeyHash.hashOffset(xhNonNumeric.bytes, 0, xhNonNumeric.bytes.length)
        KeyHash.hash(xhPinned.bytes) == KeyHash.hashOffset(xhPinned.bytes, 0, xhPinned.bytes.length)

        when:
        def xhPrefixedKeys = (0..<20).collect {
            'xh!0_key:' + it.toString().padLeft(12, '0')
        }
        then:
        xhPrefixedKeys.collect {
            KeyHash.bucketIndex(KeyHash.hash(it.bytes))
        }.unique().size() > 1
    }

    def 'test seed is a config parameter with legacy default and hex parsing'() {
        given:
        def key = 'seed-param-key'.bytes
        def defaultHash = KeyHash.hash(key)

        expect:
        KeyHash.parseSeed('9747b28c') == 0x9747b28cL
        KeyHash.parseSeed('0x9747b28c') == 0x9747b28cL
        KeyHash.parseSeed('0X9747B28C') == 0x9747b28cL
        // unsigned 64-bit max parses as -1 in two's complement
        KeyHash.parseSeed('ffffffffffffffff') == -1L
        KeyHash.parseSeed('  abc  ') == 0xabcL

        when:
        KeyHash.initSeed('0x11111111')
        def customHash = KeyHash.hash(key)
        then:
        customHash != defaultHash
        KeyHash.hash(key) == customHash

        when:
        // restore the default seed for the rest of the JVM
        KeyHash.initSeed('9747b28c')
        then:
        KeyHash.hash(key) == defaultHash

        when:
        KeyHash.initSeed(0x22222222L)
        def longSeedHash = KeyHash.hash(key)
        KeyHash.initSeed(0x22222222L)
        then:
        KeyHash.hash(key) == longSeedHash
        longSeedHash != defaultHash

        cleanup:
        KeyHash.initSeed('9747b28c')
    }
}
