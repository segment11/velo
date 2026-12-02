package io.velo.type.encode

import io.netty.buffer.Unpooled
import spock.lang.Specification

import java.nio.ByteBuffer
import java.nio.ByteOrder

class ZipListTest extends Specification {

    def 'test ZIP_STR_32B decode reads big-endian length'() {
        given:
        def payloadBytes = ('Y' * 65536).getBytes()

        def ziplistSize = 10 + 5 + 1 + 4 + payloadBytes.length + 1
        def buf = ByteBuffer.allocate(ziplistSize).order(ByteOrder.LITTLE_ENDIAN)

        buf.putInt(ziplistSize)
        buf.putInt(0)
        buf.putShort((short) 1)

        buf.put((byte) 0)
        buf.put((byte) 0x80)
        buf.put((byte) ((payloadBytes.length >> 24) & 0xFF))
        buf.put((byte) ((payloadBytes.length >> 16) & 0xFF))
        buf.put((byte) ((payloadBytes.length >> 8) & 0xFF))
        buf.put((byte) (payloadBytes.length & 0xFF))
        buf.put(payloadBytes)

        buf.put((byte) 0xFF)

        def nettyBuf = Unpooled.wrappedBuffer(buf.array())

        when:
        List<byte[]> results = []
        List<Integer> indices = []
        ZipList.decode(nettyBuf, { valueBytes, index ->
            results << valueBytes
            indices << index
        })

        then:
        results.size() == 1
        results[0] == payloadBytes
        indices[0] == 0
    }

    def 'test ZIP_STR_06B decode still works'() {
        given:
        def payload = 'hello'
        def payloadBytes = payload.getBytes()

        def ziplistSize = 10 + 5 + 1 + payloadBytes.length + 1
        def buf = ByteBuffer.allocate(ziplistSize).order(ByteOrder.LITTLE_ENDIAN)

        buf.putInt(ziplistSize)
        buf.putInt(0)
        buf.putShort((short) 1)

        buf.put((byte) 0)
        buf.put((byte) (0 | payloadBytes.length))
        buf.put(payloadBytes)

        buf.put((byte) 0xFF)

        def nettyBuf = Unpooled.wrappedBuffer(buf.array())

        when:
        List<byte[]> results = []
        ZipList.decode(nettyBuf, { valueBytes, index ->
            results << valueBytes
        })

        then:
        results.size() == 1
        new String(results[0]) == 'hello'
    }

    def 'test ZIP_STR_14B decode still works'() {
        given:
        def payloadBytes = ('X' * 300).getBytes()

        def ziplistSize = 10 + 5 + 1 + 1 + payloadBytes.length + 1
        def buf = ByteBuffer.allocate(ziplistSize).order(ByteOrder.LITTLE_ENDIAN)

        buf.putInt(ziplistSize)
        buf.putInt(0)
        buf.putShort((short) 1)

        buf.put((byte) 0)
        buf.put((byte) (0x40 | (payloadBytes.length >> 8)))
        buf.put((byte) (payloadBytes.length & 0xFF))
        buf.put(payloadBytes)

        buf.put((byte) 0xFF)

        def nettyBuf = Unpooled.wrappedBuffer(buf.array())

        when:
        List<byte[]> results = []
        ZipList.decode(nettyBuf, { valueBytes, index ->
            results << valueBytes
        })

        then:
        results.size() == 1
        results[0] == payloadBytes
    }

    def 'test ZIP_STR_32B with smaller length above 14-bit range'() {
        given:
        def payloadBytes = ('Z' * 70000).getBytes()

        def ziplistSize = 10 + 5 + 1 + 4 + payloadBytes.length + 1
        def buf = ByteBuffer.allocate(ziplistSize).order(ByteOrder.LITTLE_ENDIAN)

        buf.putInt(ziplistSize)
        buf.putInt(0)
        buf.putShort((short) 1)

        buf.put((byte) 0)
        buf.put((byte) 0x80)
        buf.put((byte) ((payloadBytes.length >> 24) & 0xFF))
        buf.put((byte) ((payloadBytes.length >> 16) & 0xFF))
        buf.put((byte) ((payloadBytes.length >> 8) & 0xFF))
        buf.put((byte) (payloadBytes.length & 0xFF))
        buf.put(payloadBytes)

        buf.put((byte) 0xFF)

        def nettyBuf = Unpooled.wrappedBuffer(buf.array())

        when:
        List<byte[]> results = []
        ZipList.decode(nettyBuf, { valueBytes, index ->
            results << valueBytes
        })

        then:
        results.size() == 1
        results[0] == payloadBytes
    }

    def 'test decode rejects truncated ziplist header'() {
        when:
        ZipList.decode(Unpooled.wrappedBuffer(new byte[5]), { b, i -> })

        then:
        thrown(IllegalArgumentException)
    }

    static byte[] buildZipListWithCount(int headerCount, int entryCount) {
        // minimal entries: prevlen 0x00 + encoding 0x00 (6-bit string, length 0) = 2 bytes each
        def ziplistSize = 10 + entryCount * 2 + 1
        def buf = ByteBuffer.allocate(ziplistSize).order(ByteOrder.LITTLE_ENDIAN)
        buf.putInt(ziplistSize)
        buf.putInt(0)
        buf.putShort((short) headerCount)
        entryCount.times {
            buf.put((byte) 0x00)
            buf.put((byte) 0x00)
        }
        buf.put((byte) 0xFF)
        return buf.array()
    }

    def 'test 0xFFFF entry count scans to the end marker'() {
        given:
        // 0xFFFF means "count unknown, scan to the 0xFF end marker" (UINT16_MAX sentinel)
        def zipListBytes = buildZipListWithCount(0xFFFF, 65536)
        def nettyBuf = Unpooled.wrappedBuffer(zipListBytes)

        when:
        int decoded = 0
        ZipList.decode(nettyBuf, { valueBytes, index -> decoded++ })

        then:
        decoded == 65536
    }

    def 'test 32-bit string negative length throws controlled error'() {
        given:
        def ziplistSize = 10 + 1 + 1 + 4 + 1
        def buf = ByteBuffer.allocate(ziplistSize).order(ByteOrder.LITTLE_ENDIAN)
        buf.putInt(ziplistSize)
        buf.putInt(0)
        buf.putShort((short) 1)
        buf.put((byte) 0)
        buf.put((byte) 0x80)
        // 32-bit string length is big-endian
        buf.put((byte) 0xFF)
        buf.put((byte) 0xFF)
        buf.put((byte) 0xFF)
        buf.put((byte) 0xFF)
        buf.put((byte) 0xFF)
        def nettyBuf = Unpooled.wrappedBuffer(buf.array())

        when:
        ZipList.decode(nettyBuf, { valueBytes, index -> })

        then:
        def e = thrown(IllegalArgumentException)
        e.message.contains('Invalid ziplist entry length')
    }

    def 'test 6-bit string length beyond buffer throws controlled error'() {
        given:
        // claims a 63-byte payload but nothing follows
        def ziplistSize = 10 + 1 + 1
        def buf = ByteBuffer.allocate(ziplistSize).order(ByteOrder.LITTLE_ENDIAN)
        buf.putInt(ziplistSize)
        buf.putInt(0)
        buf.putShort((short) 1)
        buf.put((byte) 0)
        buf.put((byte) 0x3F)
        def nettyBuf = Unpooled.wrappedBuffer(buf.array())

        when:
        ZipList.decode(nettyBuf, { valueBytes, index -> })

        then:
        def e = thrown(IllegalArgumentException)
        e.message.contains('Invalid ziplist entry length')
    }

    def 'test count beyond available entries stops at exhausted buffer'() {
        given:
        // header claims 3 entries, only 2 exist and there is no end marker
        def ziplistSize = 10 + 2 * 2
        def buf = ByteBuffer.allocate(ziplistSize).order(ByteOrder.LITTLE_ENDIAN)
        buf.putInt(ziplistSize)
        buf.putInt(0)
        buf.putShort((short) 3)
        2.times {
            buf.put((byte) 0x00)
            buf.put((byte) 0x00)
        }
        def nettyBuf = Unpooled.wrappedBuffer(buf.array())

        when:
        int decoded = 0
        ZipList.decode(nettyBuf, { valueBytes, index -> decoded++ })

        then:
        decoded == 2
    }
}
