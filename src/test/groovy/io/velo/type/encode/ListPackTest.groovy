package io.velo.type.encode

import io.netty.buffer.Unpooled
import spock.lang.Specification

import java.nio.ByteBuffer
import java.nio.ByteOrder

class ListPackTest extends Specification {

    static byte[] encodeBackLenBytes(int len) {
        if (len <= 127) {
            return [(byte) len]
        } else if (len < 16383) {
            return [(byte) ((len >> 7) | 128), (byte) (len & 127)]
        } else if (len < 2097151) {
            return [(byte) ((len >> 14) | 128), (byte) (((len >> 7) & 127) | 128), (byte) (len & 127)]
        } else if (len < 268435455) {
            return [(byte) ((len >> 21) | 128), (byte) (((len >> 14) & 127) | 128), (byte) (((len >> 7) & 127) | 128), (byte) (len & 127)]
        } else {
            return [(byte) ((len >> 28) | 128), (byte) (((len >> 21) & 127) | 128), (byte) (((len >> 14) & 127) | 128), (byte) (((len >> 7) & 127) | 128), (byte) (len & 127)]
        }
    }

    static byte[] buildListPackWith12BitString(byte[] payloadBytes) {
        def elemHeaderSize = 2
        def elemTotalSize = elemHeaderSize + payloadBytes.length
        def backLenBytes = encodeBackLenBytes(elemTotalSize)

        def totalBytes = 4 + 2 + elemHeaderSize + payloadBytes.length + backLenBytes.length + 1
        def buf = ByteBuffer.allocate(totalBytes).order(ByteOrder.LITTLE_ENDIAN)
        buf.putInt(totalBytes)
        buf.putShort((short) 1)
        buf.put((byte) (0xE0 | (payloadBytes.length >> 8)))
        buf.put((byte) (payloadBytes.length & 0xFF))
        buf.put(payloadBytes)
        buf.put(backLenBytes)
        buf.put((byte) 0xFF)
        return buf.array()
    }

    def 'test 12-bit string decode with length 300'() {
        given:
        def payload = 'A' * 300
        def listPackBytes = buildListPackWith12BitString(payload.getBytes())
        def nettyBuf = Unpooled.wrappedBuffer(listPackBytes)

        when:
        List<byte[]> results = []
        List<Integer> indices = []
        ListPack.decode(nettyBuf, { valueBytes, index ->
            results << valueBytes
            indices << index
        })

        then:
        results.size() == 1
        new String(results[0]) == payload
        indices[0] == 0
    }

    def 'test 12-bit string decode with length 64 (minimum for 12-bit)'() {
        given:
        def payloadBytes = new byte[64]
        Arrays.fill(payloadBytes, (byte) 'X')
        def listPackBytes = buildListPackWith12BitString(payloadBytes)
        def nettyBuf = Unpooled.wrappedBuffer(listPackBytes)

        when:
        List<byte[]> results = []
        ListPack.decode(nettyBuf, { valueBytes, index ->
            results << valueBytes
        })

        then:
        results.size() == 1
        results[0].length == 64
        results[0] == payloadBytes
    }

    def 'test 12-bit string decode with length 4095 (maximum)'() {
        given:
        def payloadBytes = new byte[4095]
        Arrays.fill(payloadBytes, (byte) 'Z')
        def listPackBytes = buildListPackWith12BitString(payloadBytes)
        def nettyBuf = Unpooled.wrappedBuffer(listPackBytes)

        when:
        List<byte[]> results = []
        ListPack.decode(nettyBuf, { valueBytes, index ->
            results << valueBytes
        })

        then:
        results.size() == 1
        results[0].length == 4095
        results[0] == payloadBytes
    }

    def 'test 6-bit string decode still works'() {
        given:
        def payload = 'hello'
        def payloadBytes = payload.getBytes()

        def elemHeaderSize = 1
        def elemTotalSize = elemHeaderSize + payloadBytes.length
        def backLenBytes = encodeBackLenBytes(elemTotalSize)
        def totalBytes = 4 + 2 + elemHeaderSize + payloadBytes.length + backLenBytes.length + 1

        def buf = ByteBuffer.allocate(totalBytes).order(ByteOrder.LITTLE_ENDIAN)
        buf.putInt(totalBytes)
        buf.putShort((short) 1)
        buf.put((byte) (0x80 | payloadBytes.length))
        buf.put(payloadBytes)
        buf.put(backLenBytes)
        buf.put((byte) 0xFF)

        def nettyBuf = Unpooled.wrappedBuffer(buf.array())

        when:
        List<byte[]> results = []
        ListPack.decode(nettyBuf, { valueBytes, index ->
            results << valueBytes
        })

        then:
        results.size() == 1
        new String(results[0]) == 'hello'
    }

    def 'test 12-bit string with multiple entries'() {
        given:
        def payload1 = 'B' * 100
        def payload2 = 'C' * 200
        def entries = [payload1.getBytes(), payload2.getBytes()]

        def elemDataList = []
        for (def payloadBytes : entries) {
            def elemHeaderSize = 2
            def elemTotalSize = elemHeaderSize + payloadBytes.length
            def backLenBytes = encodeBackLenBytes(elemTotalSize)
            def elemBytes = new byte[elemHeaderSize + payloadBytes.length + backLenBytes.length]
            elemBytes[0] = (byte) (0xE0 | (payloadBytes.length >> 8))
            elemBytes[1] = (byte) (payloadBytes.length & 0xFF)
            System.arraycopy(payloadBytes, 0, elemBytes, 2, payloadBytes.length)
            System.arraycopy(backLenBytes, 0, elemBytes, 2 + payloadBytes.length, backLenBytes.length)
            elemDataList << elemBytes
        }

        def totalBytes = 4 + 2
        for (def e : elemDataList) totalBytes += e.length
        totalBytes += 1

        def buf = ByteBuffer.allocate(totalBytes).order(ByteOrder.LITTLE_ENDIAN)
        buf.putInt(totalBytes)
        buf.putShort((short) entries.size())
        for (def e : elemDataList) buf.put(e)
        buf.put((byte) 0xFF)

        def nettyBuf = Unpooled.wrappedBuffer(buf.array())

        when:
        List<byte[]> results = []
        List<Integer> indices = []
        ListPack.decode(nettyBuf, { valueBytes, index ->
            results << valueBytes
            indices << index
        })

        then:
        results.size() == 2
        new String(results[0]) == payload1
        new String(results[1]) == payload2
        indices == [0, 1]
    }

    static byte[] buildListPackWithCount(int headerCount, int entryCount) {
        // entries are 7-bit uint value 1: encoding byte 0x01 + backlen byte 0x02 (2 bytes each)
        def totalBytes = 4 + 2 + entryCount * 2 + 1
        def buf = ByteBuffer.allocate(totalBytes).order(ByteOrder.LITTLE_ENDIAN)
        buf.putInt(totalBytes)
        buf.putShort((short) headerCount)
        entryCount.times {
            buf.put((byte) 0x01)
            buf.put((byte) 0x02)
        }
        buf.put((byte) 0xFF)
        return buf.array()
    }

    def 'test header count is read unsigned'() {
        given:
        // 40000 = 0x9C40 >= 0x8000 — a signed short read makes the loop never run
        def listPackBytes = buildListPackWithCount(40000, 100)
        def nettyBuf = Unpooled.wrappedBuffer(listPackBytes)

        when:
        List<byte[]> results = []
        ListPack.decode(nettyBuf, { valueBytes, index -> results << valueBytes })

        then:
        results.size() == 100
    }

    def 'test 0xFFFF count scans to the end marker'() {
        given:
        // 0xFFFF means "count unknown, scan to the 0xFF end marker" (LP_HDR_NUMELE_UNKNOWN)
        def listPackBytes = buildListPackWithCount(0xFFFF, 65536)
        def nettyBuf = Unpooled.wrappedBuffer(listPackBytes)

        when:
        int decoded = 0
        ListPack.decode(nettyBuf, { valueBytes, index -> decoded++ })

        then:
        decoded == 65536
    }

    def 'test 32-bit string negative length throws controlled error'() {
        given:
        def totalBytes = 4 + 2 + 1 + 4 + 1
        def buf = ByteBuffer.allocate(totalBytes).order(ByteOrder.LITTLE_ENDIAN)
        buf.putInt(totalBytes)
        buf.putShort((short) 1)
        buf.put((byte) 0xF0)
        buf.putInt(-1)
        buf.put((byte) 0xFF)
        def nettyBuf = Unpooled.wrappedBuffer(buf.array())

        when:
        ListPack.decode(nettyBuf, { valueBytes, index -> })

        then:
        def e = thrown(IllegalArgumentException)
        e.message.contains('Invalid listpack entry length')
    }

    def 'test 32-bit string length beyond buffer throws before allocating'() {
        given:
        def totalBytes = 4 + 2 + 1 + 4 + 1
        def buf = ByteBuffer.allocate(totalBytes).order(ByteOrder.LITTLE_ENDIAN)
        buf.putInt(totalBytes)
        buf.putShort((short) 1)
        buf.put((byte) 0xF0)
        buf.putInt(0x08000000)
        buf.put((byte) 0xFF)
        def nettyBuf = Unpooled.wrappedBuffer(buf.array())

        when:
        ListPack.decode(nettyBuf, { valueBytes, index -> })

        then:
        def e = thrown(IllegalArgumentException)
        e.message.contains('Invalid listpack entry length')
    }

    def 'test 12-bit string length beyond buffer throws controlled error'() {
        given:
        // claims a 4095-byte payload but only the end marker follows
        def totalBytes = 4 + 2 + 2 + 1
        def buf = ByteBuffer.allocate(totalBytes).order(ByteOrder.LITTLE_ENDIAN)
        buf.putInt(totalBytes)
        buf.putShort((short) 1)
        buf.put((byte) 0xEF)
        buf.put((byte) 0xFF)
        buf.put((byte) 0xFF)
        def nettyBuf = Unpooled.wrappedBuffer(buf.array())

        when:
        ListPack.decode(nettyBuf, { valueBytes, index -> })

        then:
        def e = thrown(IllegalArgumentException)
        e.message.contains('Invalid listpack entry length')
    }

    def 'test 6-bit string length beyond buffer throws controlled error'() {
        given:
        // claims a 63-byte payload but only the end marker follows
        def totalBytes = 4 + 2 + 1 + 1
        def buf = ByteBuffer.allocate(totalBytes).order(ByteOrder.LITTLE_ENDIAN)
        buf.putInt(totalBytes)
        buf.putShort((short) 1)
        buf.put((byte) 0xBF)
        buf.put((byte) 0xFF)
        def nettyBuf = Unpooled.wrappedBuffer(buf.array())

        when:
        ListPack.decode(nettyBuf, { valueBytes, index -> })

        then:
        def e = thrown(IllegalArgumentException)
        e.message.contains('Invalid listpack entry length')
    }

    def 'test 32-bit string valid decode'() {
        given:
        def payload = 'D' * 100
        def payloadBytes = payload.getBytes()
        def backLenBytes = encodeBackLenBytes(1 + 4 + payloadBytes.length)
        def totalBytes = 4 + 2 + 1 + 4 + payloadBytes.length + backLenBytes.length + 1
        def buf = ByteBuffer.allocate(totalBytes).order(ByteOrder.LITTLE_ENDIAN)
        buf.putInt(totalBytes)
        buf.putShort((short) 1)
        buf.put((byte) 0xF0)
        buf.putInt(payloadBytes.length)
        buf.put(payloadBytes)
        buf.put(backLenBytes)
        buf.put((byte) 0xFF)
        def nettyBuf = Unpooled.wrappedBuffer(buf.array())

        when:
        List<byte[]> results = []
        ListPack.decode(nettyBuf, { valueBytes, index -> results << valueBytes })

        then:
        results.size() == 1
        new String(results[0]) == payload
    }

    def 'test count beyond available entries stops at exhausted buffer'() {
        given:
        // header claims 3 entries, only 2 exist and there is no end marker
        def totalBytes = 4 + 2 + 2 * 2
        def buf = ByteBuffer.allocate(totalBytes).order(ByteOrder.LITTLE_ENDIAN)
        buf.putInt(totalBytes)
        buf.putShort((short) 3)
        2.times {
            buf.put((byte) 0x01)
            buf.put((byte) 0x02)
        }
        def nettyBuf = Unpooled.wrappedBuffer(buf.array())

        when:
        int decoded = 0
        ListPack.decode(nettyBuf, { valueBytes, index -> decoded++ })

        then:
        decoded == 2
    }

    def 'test invalid encoding byte throws controlled error'() {
        given:
        // 0xF5 matches no listpack encoding
        def totalBytes = 4 + 2 + 1
        def buf = ByteBuffer.allocate(totalBytes).order(ByteOrder.LITTLE_ENDIAN)
        buf.putInt(totalBytes)
        buf.putShort((short) 1)
        buf.put((byte) 0xF5)
        def nettyBuf = Unpooled.wrappedBuffer(buf.array())

        when:
        ListPack.decode(nettyBuf, { valueBytes, index -> })

        then:
        def e = thrown(IllegalArgumentException)
        e.message.contains('Invalid listpack entry')
    }
}
