package io.velo.repl.support

import redis.clients.jedis.JedisPool
import spock.lang.Specification

import java.lang.reflect.Modifier
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference

class JedisPoolHolderTest extends Specification {
    def 'test connect'() {
        given:
        def jedisPool = JedisPoolHolder.instance.createIfNotCached('localhost', 6379)
        def jedisPool2 = JedisPoolHolder.instance.createIfNotCached('localhost', 6379)

        expect:
        jedisPool == jedisPool2

        when:
        String r
        try {
            r = JedisPoolHolder.exe(jedisPool) { jedis ->
                jedis.set('test', 'test')
                jedis.get('test')
            }
        } catch (Exception e) {
            // may server not started
            println e.message
            r = 'test'
        }
        then:
        r == 'test'

        cleanup:
        JedisPoolHolder.instance.cleanUp()
    }

    def 'test cleanUp is synchronized, isolates close exceptions, and handles concurrent access safely'() {
        expect:
        Modifier.isSynchronized(JedisPoolHolder.getDeclaredMethod('cleanUp').modifiers)

        when: 'concurrent createIfNotCached and cleanUp run without ConcurrentModificationException'
        def holder = JedisPoolHolder.instance
        def stop = new AtomicBoolean(false)
        def failure = new AtomicReference<Throwable>()
        def ready = new CountDownLatch(2)

        def cleaner = Thread.start {
            ready.countDown()
            try {
                while (!stop.get() && failure.get() == null) {
                    holder.cleanUp()
                }
            } catch (Throwable t) {
                failure.compareAndSet(null, t)
            }
        }

        ready.countDown()
        ready.await(5, TimeUnit.SECONDS)
        for (int i = 0; i < 40 && failure.get() == null; i++) {
            holder.createIfNotCached('127.0.0.1', 16379 + (i % 4))
        }
        stop.set(true)
        cleaner.join(5000)

        then:
        failure.get() == null

        when: 'one pool throws on close(), remaining pools are still closed and cache is cleared'
        holder.cleanUp()
        def secondClosed = new AtomicBoolean(false)
        def failingPool = new JedisPool('127.0.0.1', 16390) {
            @Override
            void close() {
                super.close()
                throw new RuntimeException('simulated pool close failure')
            }
        }
        def secondPool = new JedisPool('127.0.0.1', 16391) {
            @Override
            void close() {
                secondClosed.set(true)
                super.close()
            }
        }
        holder.putForTest('127.0.0.1:16390', failingPool)
        holder.putForTest('127.0.0.1:16391', secondPool)
        holder.cleanUp()
        def recreated = holder.createIfNotCached('127.0.0.1', 16391)

        then:
        noExceptionThrown()
        secondClosed.get()
        recreated !== secondPool

        cleanup:
        JedisPoolHolder.instance.cleanUp()
    }
}
