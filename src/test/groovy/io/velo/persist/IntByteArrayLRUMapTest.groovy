package io.velo.persist

import spock.lang.Specification

class IntByteArrayLRUMapTest extends Specification {
    def 'test invalid max size throws'() {
        when:
        new IntByteArrayLRUMap(0)

        then:
        thrown(IllegalArgumentException)

        when:
        new IntByteArrayLRUMap(-5)

        then:
        thrown(IllegalArgumentException)
    }

    def 'test put get overwrite eviction and remove'() {
        given:
        def map = new IntByteArrayLRUMap(3)

        expect:
        map.isEmpty()
        map.size() == 0
        map.get(1) == null
        !map.containsKey(1)
        map.remove(1) == null

        when:
        map.put(1, [1] as byte[])
        map.put(2, [2] as byte[])
        map.put(3, [3] as byte[])

        then:
        map.size() == 3
        !map.isEmpty()
        map.containsKey(1)
        map.containsKey(2)
        map.containsKey(3)
        map.estimateBytes() > 0

        when: 'touch key 1 so key 2 becomes LRU'
        def v1 = map.get(1)
        map.put(4, [4] as byte[])

        then:
        v1 == [1] as byte[]
        map.size() == 3
        !map.containsKey(2)
        map.containsKey(1)
        map.containsKey(3)
        map.containsKey(4)

        when: 'overwrite existing key 3 moves it to MRU'
        map.put(3, [30] as byte[])
        map.put(5, [5] as byte[])

        then:
        map.get(3) == [30] as byte[]
        !map.containsKey(1)
        map.containsKey(4)
        map.containsKey(5)

        when: 'remove head, middle, tail and missing key'
        def rMissing = map.remove(999)
        def rHead = map.remove(3)
        def rMid = map.remove(4)
        def rTail = map.remove(5)

        then:
        rMissing == null
        rHead == [30] as byte[]
        rMid == [4] as byte[]
        rTail == [5] as byte[]
        map.isEmpty()
        map.size() == 0

        when: 're-insert reuses freed slots'
        map.put(10, [10] as byte[])
        map.put(11, [11] as byte[])
        map.put(12, [12] as byte[])
        map.put(13, [13] as byte[])

        then:
        map.size() == 3
        !map.containsKey(10)
        map.get(13) == [13] as byte[]

        when: 'clear resets state'
        map.clear()

        then:
        map.isEmpty()
        map.size() == 0
        map.get(13) == null

        when: 'populate again with collisions'
        for (int i = 0; i < 100; i++) {
            map.put(i, [i as byte] as byte[])
        }

        then:
        map.size() == 3
        map.containsKey(97)
        map.containsKey(98)
        map.containsKey(99)
        !map.containsKey(96)
    }

    def 'test single capacity map edge cases'() {
        given:
        def map = new IntByteArrayLRUMap(1)

        when:
        map.put(1, [1] as byte[])
        map.put(2, [2] as byte[])

        then:
        map.size() == 1
        map.get(1) == null
        map.get(2) == [2] as byte[]

        when:
        map.remove(2)

        then:
        map.isEmpty()
        map.get(2) == null
    }
}
