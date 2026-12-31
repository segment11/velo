package io.velo.monitor

import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference

import spock.lang.Specification

class BigKeyTopKTest extends Specification {
    def 'test top k'() {
        given:
        def topK = new BigKeyTopK(3)

        def one = new BigKeyTopK.BigKey('xxx', 1)
        def two = new BigKeyTopK.BigKey('yyy', 1)
        println one
        println two

        expect:
        one.equals(one)
        !one.equals(two)

        when:
        for (i in 0..<10) {
            topK.add('key:' + i, i)
        }
        println topK.queue.first()
        println topK.queue.last()
        then:
        topK.size() == 3
        topK.queue.first().key() == 'key:7'
        topK.sizeIfBiggerThan(8) == 2

        when:
        // already contains
        for (i in 0..<10) {
            topK.add('key:' + i, i)
        }
        then:
        topK.sizeIfBiggerThan(8) == 2
    }

    def 'big key equals and hash code contract equal objects must have same hash code'() {
        given:
        def a = new BigKeyTopK.BigKey('foo', 10)
        def b = new BigKeyTopK.BigKey('foo', 20)

        expect:
        a.equals(b)
        a.hashCode() == b.hashCode()
    }

    def 'big key works correctly in hash set'() {
        given:
        def set = new HashSet<BigKeyTopK.BigKey>()
        def a = new BigKeyTopK.BigKey('foo', 10)
        def b = new BigKeyTopK.BigKey('foo', 20)

        when:
        set.add(a)
        def contained = set.contains(b)

        then:
        contained
        set.size() == 1
    }

    def 'remove evicts a tracked key'() {
        given:
        def topK = new BigKeyTopK(5)
        topK.add('a', 3000)
        topK.add('b', 4000)
        topK.add('c', 5000)

        expect:
        topK.size() == 3

        when:
        topK.remove('b')

        then:
        topK.size() == 2
        topK.queue.stream().noneMatch { it.key() == 'b' }

        when:
        topK.remove('nonexistent')

        then:
        topK.size() == 2
    }

    def 'snapshot descending returns keys sorted largest first'() {
        given:
        def topK = new BigKeyTopK(5)
        topK.add('a', 3000)
        topK.add('b', 5000)
        topK.add('c', 4000)

        when:
        def snapshot = topK.snapshotDescending()

        then:
        snapshot.size() == 3
        snapshot[0].key() == 'b'
        snapshot[1].key() == 'c'
        snapshot[2].key() == 'a'
    }

    def 'concurrent add remove and monitoring reads never throw or corrupt state'() {
        given:
        def topK = new BigKeyTopK(16)
        def stop = new AtomicBoolean(false)
        def failure = new AtomicReference<Throwable>()
        def ready = new CountDownLatch(3)

        def writer = Thread.start {
            ready.countDown()
            try {
                for (int i = 0; i < 20_000 && failure.get() == null; i++) {
                    String k = 'k:' + (i % 64)
                    topK.add(k, 1000 + (i % 5000))
                    if ((i & 3) == 0) {
                        topK.remove('k:' + ((i + 7) % 64))
                    }
                }
            } catch (Throwable t) {
                failure.compareAndSet(null, t)
            } finally {
                stop.set(true)
            }
        }

        def reader1 = Thread.start {
            ready.countDown()
            try {
                while (!stop.get() && failure.get() == null) {
                    int count = topK.sizeIfBiggerThan(2000)
                    assert count >= 0 && count <= topK.k
                    def snap = topK.snapshotDescending()
                    assert snap.size() <= topK.k
                }
            } catch (Throwable t) {
                failure.compareAndSet(null, t)
            }
        }

        def reader2 = Thread.start {
            ready.countDown()
            try {
                while (!stop.get() && failure.get() == null) {
                    for (var entry : topK.queue) {
                        assert entry != null && entry.key() != null
                    }
                }
            } catch (Throwable t) {
                failure.compareAndSet(null, t)
            }
        }

        when:
        ready.await(5, TimeUnit.SECONDS)
        writer.join(10_000)
        stop.set(true)
        reader1.join(5_000)
        reader2.join(5_000)

        then:
        failure.get() == null
        topK.size() <= 16
    }
}
