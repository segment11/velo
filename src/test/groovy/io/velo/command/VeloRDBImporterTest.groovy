package io.velo.command

import io.netty.buffer.Unpooled
import spock.lang.Specification

import io.velo.type.RedisHH
import io.velo.type.RedisHashKeys
import io.velo.type.RedisList
import io.velo.type.RedisZSet

class VeloRDBImporterTest extends Specification {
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

    def 'test restore'() {
        given:
        def v = new VeloRDBImporter()
        def callback = new RDBCallbackImpl()

        when:
        def aBytes = new byte[]{
                (byte) 0x00, (byte) 0xC2, (byte) 0xA0, (byte) 0x86,
                (byte) 0x01, (byte) 0x00, (byte) 0x0B, (byte) 0x00,
                (byte) 0x98, (byte) 0xFB, (byte) 0xBE, '#',
                (byte) 0x92, (byte) 0xB0, 'O', (byte) 0xFD
        }
        v.restore(Unpooled.wrappedBuffer(aBytes), callback)
        then:
        callback.result != null

        when: 'buffer is sliced with non-zero arrayOffset and non-zero readerIndex'
        def padded = new byte[4 + aBytes.length + 3]
        System.arraycopy(aBytes, 0, padded, 4, aBytes.length)
        def sliced = Unpooled.wrappedBuffer(padded, 4, aBytes.length)
        def cbSliced = new RDBCallbackImpl()
        v.restore(sliced, cbSliced)

        and: 'buffer has non-zero readerIndex on a heap buffer'
        def shifted = Unpooled.buffer(4 + aBytes.length)
        shifted.writeBytes(new byte[4])
        shifted.writeBytes(aBytes)
        shifted.skipBytes(4)
        def cbShifted = new RDBCallbackImpl()
        v.restore(shifted, cbShifted)

        and: 'buffer is a direct (off-heap) ByteBuf without a backing array'
        def direct = Unpooled.directBuffer(aBytes.length)
        direct.writeBytes(aBytes)
        def cbDirect = new RDBCallbackImpl()
        try {
            v.restore(direct, cbDirect)
        } finally {
            direct.release()
        }

        then:
        cbSliced.result == callback.result
        cbShifted.result == callback.result
        cbDirect.result == callback.result
    }
}
