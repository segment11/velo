package io.velo.repl.v2

import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.nio.charset.StandardCharsets
import java.util.zip.CRC32

import spock.lang.Specification
import spock.lang.Unroll

class SeqBinlogRecordTest extends Specification {

    @Unroll
    def 'test round trip encode and decode for type type'() {
        given:
        def record = new SeqBinlogRecord(type, payload)

        when:
        def encoded = record.encode()

        then:
        encoded.length == SeqBinlogRecord.encodedLength(payload.length)
        encoded.length == record.encodedLength()
        encoded.length == SeqBinlogRecord.HEADER_LENGTH + payload.length + SeqBinlogRecord.CRC_LENGTH

        and: 'binary layout is [4B payloadLen][1B typeCode][payload][4B crc32]'
        def rawBuf = ByteBuffer.wrap(encoded)
        rawBuf.getInt() == payload.length
        rawBuf.get() == type.code
        def rawPayload = new byte[payload.length]
        rawBuf.get(rawPayload)
        rawPayload == payload
        def crc = new CRC32()
        crc.update(encoded, 0, SeqBinlogRecord.HEADER_LENGTH + payload.length)
        rawBuf.getInt() == (int) crc.getValue()
        !rawBuf.hasRemaining()

        when:
        def decodeBuf = ByteBuffer.wrap(encoded)
        def decoded = SeqBinlogRecord.decode(decodeBuf)

        then:
        decoded.type() == type
        decoded.payload() == payload
        !decodeBuf.hasRemaining()

        where:
        type                             | payload
        SeqBinlogRecord.Type.WAL_PUT     | 'wal-put-data'.getBytes(StandardCharsets.UTF_8)
        SeqBinlogRecord.Type.BIG_STRING_REF | [1, 2, 3, 4, 5, 6, 7, 8] as byte[]
        SeqBinlogRecord.Type.DICT        | 'dict-bytes'.getBytes(StandardCharsets.UTF_8)
        SeqBinlogRecord.Type.DYN_CONFIG  | 'k=v'.getBytes(StandardCharsets.UTF_8)
        SeqBinlogRecord.Type.ACL_UPDATE  | 'acl-rule'.getBytes(StandardCharsets.UTF_8)
        SeqBinlogRecord.Type.FLUSH       | new byte[0]
        SeqBinlogRecord.Type.UPDATE_SEQ  | [0, 0, 0, 0, 0, 0, 0, 42] as byte[]
    }

    def 'test type codes match specification and from code rejects unknown codes'() {
        expect:
        SeqBinlogRecord.Type.WAL_PUT.code == (byte) 1
        SeqBinlogRecord.Type.BIG_STRING_REF.code == (byte) 2
        SeqBinlogRecord.Type.DICT.code == (byte) 3
        SeqBinlogRecord.Type.DYN_CONFIG.code == (byte) 4
        SeqBinlogRecord.Type.ACL_UPDATE.code == (byte) 5
        SeqBinlogRecord.Type.FLUSH.code == (byte) 6
        SeqBinlogRecord.Type.UPDATE_SEQ.code == (byte) 7
        SeqBinlogRecord.Type.values().every { SeqBinlogRecord.Type.fromCode(it.code) == it }

        when:
        SeqBinlogRecord.Type.fromCode((byte) 0)

        then:
        thrown(SeqBinlogRecord.CorruptRecordException)

        when:
        SeqBinlogRecord.Type.fromCode((byte) 99)

        then:
        thrown(SeqBinlogRecord.CorruptRecordException)
    }

    def 'test truncated header returns null without advancing position and decode throws'() {
        given:
        def encoded = new SeqBinlogRecord(SeqBinlogRecord.Type.WAL_PUT, 'hello'.getBytes(StandardCharsets.UTF_8)).encode()

        expect:
        [0, 1, 4].every { int len ->
            def prefixed = new byte[3 + len]
            System.arraycopy(encoded, 0, prefixed, 3, len)
            def buf = ByteBuffer.wrap(prefixed)
            buf.position(3)
            def r = SeqBinlogRecord.tryDecode(buf)
            r == null && buf.position() == 3
        }

        when:
        def shortBuf = ByteBuffer.wrap(encoded, 0, 4)
        SeqBinlogRecord.decode(shortBuf)

        then:
        thrown(SeqBinlogRecord.CorruptRecordException)
        shortBuf.position() == 0
    }

    def 'test truncated payload or crc returns null without advancing position and decode throws'() {
        given:
        def encoded = new SeqBinlogRecord(SeqBinlogRecord.Type.DICT, 'payload-bytes'.getBytes(StandardCharsets.UTF_8)).encode()

        expect:
        [SeqBinlogRecord.HEADER_LENGTH, encoded.length - SeqBinlogRecord.CRC_LENGTH, encoded.length - 1].every { int len ->
            def prefixed = new byte[2 + len]
            System.arraycopy(encoded, 0, prefixed, 2, len)
            def buf = ByteBuffer.wrap(prefixed)
            buf.position(2)
            def r = SeqBinlogRecord.tryDecode(buf)
            r == null && buf.position() == 2
        }

        when:
        def truncatedBuf = ByteBuffer.wrap(encoded, 0, encoded.length - 1)
        SeqBinlogRecord.decode(truncatedBuf)

        then:
        thrown(SeqBinlogRecord.CorruptRecordException)
        truncatedBuf.position() == 0
    }

    def 'test flipped payload byte or crc byte or type byte throws corrupt record exception'() {
        given:
        def encoded = new SeqBinlogRecord(SeqBinlogRecord.Type.WAL_PUT, 'integrity-check'.getBytes(StandardCharsets.UTF_8)).encode()

        when: 'a payload byte is flipped'
        def badPayload = encoded.clone()
        badPayload[SeqBinlogRecord.HEADER_LENGTH] = (byte) (badPayload[SeqBinlogRecord.HEADER_LENGTH] ^ 0x01)
        SeqBinlogRecord.tryDecode(ByteBuffer.wrap(badPayload))

        then:
        thrown(SeqBinlogRecord.CorruptRecordException)

        when: 'a crc32 byte is flipped'
        def badCrc = encoded.clone()
        badCrc[badCrc.length - 1] = (byte) (badCrc[badCrc.length - 1] ^ 0x80)
        SeqBinlogRecord.tryDecode(ByteBuffer.wrap(badCrc))

        then:
        thrown(SeqBinlogRecord.CorruptRecordException)

        when: 'the record type byte is changed to another valid type without updating crc'
        def badType = encoded.clone()
        badType[4] = SeqBinlogRecord.Type.DICT.code
        SeqBinlogRecord.tryDecode(ByteBuffer.wrap(badType))

        then:
        thrown(SeqBinlogRecord.CorruptRecordException)
    }

    def 'test corrupt header fields throw corrupt record exception from try decode'() {
        when: 'negative payload length'
        def negBuf = ByteBuffer.allocate(SeqBinlogRecord.HEADER_LENGTH)
        negBuf.putInt(-1)
        negBuf.put(SeqBinlogRecord.Type.WAL_PUT.code)
        negBuf.flip()
        SeqBinlogRecord.tryDecode(negBuf)

        then:
        thrown(SeqBinlogRecord.CorruptRecordException)
        negBuf.position() == 0

        when: 'oversized payload length exceeding MAX_PAYLOAD_LENGTH'
        def overBuf = ByteBuffer.allocate(SeqBinlogRecord.HEADER_LENGTH)
        overBuf.putInt(SeqBinlogRecord.MAX_PAYLOAD_LENGTH + 1)
        overBuf.put(SeqBinlogRecord.Type.WAL_PUT.code)
        overBuf.flip()
        SeqBinlogRecord.tryDecode(overBuf)

        then:
        thrown(SeqBinlogRecord.CorruptRecordException)
        overBuf.position() == 0

        when: 'unknown type code'
        def unknownTypeBuf = ByteBuffer.allocate(SeqBinlogRecord.HEADER_LENGTH + SeqBinlogRecord.CRC_LENGTH)
        unknownTypeBuf.putInt(0)
        unknownTypeBuf.put((byte) 42)
        unknownTypeBuf.putInt(0)
        unknownTypeBuf.flip()
        SeqBinlogRecord.tryDecode(unknownTypeBuf)

        then:
        thrown(SeqBinlogRecord.CorruptRecordException)
        unknownTypeBuf.position() == 0
    }

    def 'test sequential decoding of concatenated records and trailing partial record'() {
        given:
        def r1 = new SeqBinlogRecord(SeqBinlogRecord.Type.WAL_PUT, 'first'.getBytes(StandardCharsets.UTF_8))
        def r2 = new SeqBinlogRecord(SeqBinlogRecord.Type.FLUSH, new byte[0])
        def r3 = new SeqBinlogRecord(SeqBinlogRecord.Type.UPDATE_SEQ, [1, 2, 3, 4] as byte[])
        def b1 = r1.encode()
        def b2 = r2.encode()
        def b3 = r3.encode()
        def partialTailLen = b3.length - 2
        def combined = ByteBuffer.allocate(b1.length + b2.length + b3.length + partialTailLen)
        combined.put(b1)
        combined.put(b2)
        combined.put(b3)
        combined.put(b3, 0, partialTailLen)
        combined.flip()

        when:
        def d1 = SeqBinlogRecord.tryDecode(combined)
        def d2 = SeqBinlogRecord.tryDecode(combined)
        def d3 = SeqBinlogRecord.tryDecode(combined)
        def posBeforeTail = combined.position()
        def d4 = SeqBinlogRecord.tryDecode(combined)

        then:
        d1.type() == r1.type()
        d1.payload() == r1.payload()
        d2.type() == r2.type()
        d2.payload() == r2.payload()
        d3.type() == r3.type()
        d3.payload() == r3.payload()
        d4 == null
        combined.position() == posBeforeTail
        combined.remaining() == partialTailLen
    }

    def 'test direct buffer and little endian byte order decode identically'() {
        given:
        def record = new SeqBinlogRecord(SeqBinlogRecord.Type.ACL_UPDATE, 'user-rule'.getBytes(StandardCharsets.UTF_8))
        def encoded = record.encode()
        def direct = ByteBuffer.allocateDirect(encoded.length).order(ByteOrder.LITTLE_ENDIAN)
        direct.put(encoded)
        direct.flip()

        when:
        def decoded = SeqBinlogRecord.decode(direct)

        then:
        decoded.type() == record.type()
        decoded.payload() == record.payload()
        !direct.hasRemaining()
    }

    def 'test invalid constructor arguments throw illegal argument exception'() {
        when:
        new SeqBinlogRecord(null, new byte[0])

        then:
        thrown(IllegalArgumentException)

        when:
        new SeqBinlogRecord(SeqBinlogRecord.Type.WAL_PUT, null)

        then:
        thrown(IllegalArgumentException)

        when:
        new SeqBinlogRecord(SeqBinlogRecord.Type.WAL_PUT, new byte[SeqBinlogRecord.MAX_PAYLOAD_LENGTH + 1])

        then:
        thrown(IllegalArgumentException)
    }
}
