package io.velo

import java.nio.ByteBuffer

import io.activej.bytebuf.ByteBuf
import io.activej.bytebuf.ByteBuf
import spock.lang.Specification

class CompressedValueTest extends Specification {

    def 'test only read sp type and expire at from byte buf'() {
        given:
        def cv = new CompressedValue()
        cv.seq = 100
        cv.keyHash = 100
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_HASH
        cv.compressedData = new byte[10]

        when:
        // normal encoded form, the first byte is the seq msb >= 0
        def encoded = cv.encode()
        def buf = ByteBuf.wrapForReading(encoded)
        then:
        CompressedValue.onlyReadSpType(buf) == CompressedValue.SP_TYPE_HASH
        CompressedValue.onlyReadExpireAt(buf) == CompressedValue.NO_EXPIRE
        // agrees with the byte array overload
        CompressedValue.onlyReadSpType(encoded) == CompressedValue.onlyReadSpType(buf)
        CompressedValue.onlyReadExpireAt(encoded) == CompressedValue.onlyReadExpireAt(buf)

        when:
        cv.expireAt = System.currentTimeMillis() + 10_000
        encoded = cv.encode()
        then:
        CompressedValue.onlyReadSpType(ByteBuf.wrapForReading(encoded)) == CompressedValue.SP_TYPE_HASH
        CompressedValue.onlyReadExpireAt(ByteBuf.wrapForReading(encoded)) == cv.expireAt

        when:
        // short string encoded form, the first byte is the sp type marker < 0
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_SHORT_STRING
        cv.compressedData = 'abc'.bytes
        def shortEncoded = cv.encodeAsShortString()
        then:
        CompressedValue.onlyReadSpType(ByteBuf.wrapForReading(shortEncoded)) == CompressedValue.SP_TYPE_SHORT_STRING
        CompressedValue.onlyReadExpireAt(ByteBuf.wrapForReading(shortEncoded)) == cv.expireAt
        CompressedValue.onlyReadSpType(shortEncoded) == CompressedValue.onlyReadSpType(ByteBuf.wrapForReading(shortEncoded))
    }

    def 'test type'() {
        given:
        def cv = new CompressedValue()
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_NUM_BYTE
        cv.compressedData = new byte[0]
        println cv
        println cv.getExpireAt()
        println cv.compressedLength
        println cv.uncompressedLength

        expect:
        CompressedValue.isTypeNumber(CompressedValue.SP_TYPE_NUM_BYTE)
        CompressedValue.isTypeNumber(CompressedValue.SP_TYPE_NUM_SHORT)
        CompressedValue.isTypeNumber(CompressedValue.SP_TYPE_NUM_INT)
        CompressedValue.isTypeNumber(CompressedValue.SP_TYPE_NUM_LONG)
        CompressedValue.isTypeNumber(CompressedValue.SP_TYPE_NUM_DOUBLE)
        CompressedValue.isTypeDouble(CompressedValue.SP_TYPE_NUM_DOUBLE)
        !CompressedValue.isTypeDouble(CompressedValue.SP_TYPE_NUM_LONG)
        // gap values between valid numeric type markers must not be accepted
        [-3, -5, -6, -7, -9, -10, -11, -12, -13, -14, -15].each {
            !CompressedValue.isTypeNumber(it)
        }
        !CompressedValue.isTypeNumber(CompressedValue.SP_TYPE_SHORT_STRING)
        !CompressedValue.isTypeNumber(CompressedValue.NULL_DICT_SEQ)
        !CompressedValue.isTypeString(CompressedValue.SP_TYPE_HASH)

        CompressedValue.isTypeString(cv.dictSeqOrSpType)
        CompressedValue.isHash(CompressedValue.SP_TYPE_HH)
        CompressedValue.isHash(CompressedValue.SP_TYPE_HASH)
        !CompressedValue.isHash(CompressedValue.SP_TYPE_LIST)
        CompressedValue.isList(CompressedValue.SP_TYPE_LIST)
        !CompressedValue.isList(CompressedValue.SP_TYPE_SET)
        CompressedValue.isSet(CompressedValue.SP_TYPE_SET)
        !CompressedValue.isSet(CompressedValue.SP_TYPE_ZSET)
        CompressedValue.isZSet(CompressedValue.SP_TYPE_ZSET)
        !CompressedValue.isZSet(CompressedValue.SP_TYPE_GEO)
        CompressedValue.isGeo(CompressedValue.SP_TYPE_GEO)
        !CompressedValue.isGeo(CompressedValue.SP_TYPE_STREAM)
        CompressedValue.isStream(CompressedValue.SP_TYPE_STREAM)
        !CompressedValue.isStream(CompressedValue.SP_TYPE_BLOOM_BITMAP)
        CompressedValue.isBloomFilter(CompressedValue.SP_TYPE_BLOOM_BITMAP)
        !CompressedValue.isBloomFilter(CompressedValue.SP_TYPE_HLL)
        CompressedValue.isHll(CompressedValue.SP_TYPE_HLL)
        !CompressedValue.isHll(CompressedValue.SP_TYPE_HH)
        CompressedValue.isDeleted(new byte[]{CompressedValue.SP_FLAG_DELETE_TMP})
        !CompressedValue.isDeleted(new byte[2])
        !CompressedValue.isDeleted(new byte[]{0})

        cv.isTypeNumber()
        !cv.isTypeDouble()
        cv.isTypeString()
        cv.isShortString()

        when:
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_SHORT_STRING
        then:
        cv.isTypeString()
        !cv.isTypeDouble()
        !cv.isTypeNumber()
        !cv.isBigString()
        !cv.isHash()
        !cv.isList()
        !cv.isSet()
        !cv.isZSet()
        !cv.isGeo()
        !cv.isStream()
        !cv.isUseDict()

        when:
        cv.dictSeqOrSpType = CompressedValue.NULL_DICT_SEQ
        then:
        !cv.isTypeNumber()

        when:
        cv.compressedData = new byte[CompressedValue.SP_TYPE_SHORT_STRING_MIN_LEN]
        then:
        cv.isShortString()

        when:
        cv.compressedData = new byte[CompressedValue.SP_TYPE_SHORT_STRING_MIN_LEN + 1]
        then:
        !cv.isShortString()

        when:
        cv.compressedData = null
        then:
        !cv.isShortString()

        when:
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_HASH
        then:
        cv.isHash()
        !cv.isTypeString()
        !cv.isShortString()
        !cv.isList()

        when:
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_HH
        then:
        cv.isHash()
        !cv.isCompressed()

        when:
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_LIST
        then:
        cv.isList()
        !cv.isSet()

        when:
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_SET
        then:
        cv.isSet()
        !cv.isZSet()

        when:
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_ZSET
        then:
        cv.isZSet()
        !cv.isGeo()

        when:
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_GEO
        then:
        cv.isGeo()
        !cv.isStream()

        when:
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_STREAM
        then:
        cv.isStream()
        !cv.isBloomFilter()

        when:
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_BLOOM_BITMAP
        then:
        cv.isBloomFilter()
        !cv.isHll()

        when:
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_HLL
        then:
        cv.isHll()
        !cv.isHash()

        when:
        cv.dictSeqOrSpType = Dict.SELF_ZSTD_DICT_SEQ
        then:
        cv.isCompressed()
        cv.getRealDictSeqOrSpType() == Dict.SELF_ZSTD_DICT_SEQ

        when:
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_BIG_STRING
        cv.setCompressedDataAsBigString(999L, CompressedValue.SP_TYPE_SET)
        then:
        cv.isBigString()
        cv.getRealDictSeqOrSpType() == CompressedValue.SP_TYPE_SET
    }

    def 'test expire'() {
        given:
        def cv = new CompressedValue()

        expect:
        cv.noExpire()
        !cv.isExpired()

        when:
        cv.expireAt = System.currentTimeMillis() - 1000
        then:
        cv.isExpired()
        !cv.noExpire()

        when:
        cv.expireAt = System.currentTimeMillis() + 1000
        then:
        !cv.isExpired()

        when:
        cv.expireAt = CompressedValue.EXPIRE_NOW
        then:
        cv.isExpired()
    }

    def 'test encode'() {
        given:
        def cv = new CompressedValue()
        cv.seq = 123L
        cv.dictSeqOrSpType = CompressedValue.NULL_DICT_SEQ
        cv.keyHash = 123L
        cv.compressedData = new byte[10]

        def cv2 = new CompressedValue()
        cv2.seq = 123L
        cv2.seq = 123L
        cv2.dictSeqOrSpType = CompressedValue.NULL_DICT_SEQ
        cv2.keyHash = 123L
        cv2.compressedData = null

        when:
        def encoded = cv.encode()
        def encoded2 = cv2.encode()
        def cvDecode = CompressedValue.decode(encoded, null, 0L)
        def buf = ByteBuf.wrapForWriting(new byte[cv.encodedLength()])
        def buf2 = ByteBuf.wrapForWriting(new byte[cv2.encodedLength()])
        cv.encodeTo(buf)
        cv2.encodeTo(buf2)
        then:
        CompressedValue.onlyReadSpType(encoded) == cv.dictSeqOrSpType
        CompressedValue.onlyReadExpireAt(encoded) == cv.expireAt
        cvDecode.seq == cv.seq
        cvDecode.dictSeqOrSpType == cv.dictSeqOrSpType
        cvDecode.keyHash == cv.keyHash
        cvDecode.compressedLength == cv.compressedLength
        Arrays.equals(cvDecode.compressedData, cv.compressedData)
        encoded.length == cv.encodedLength()
        buf.tail() == cv.encodedLength()
        encoded2.length == CompressedValue.VALUE_HEADER_LENGTH
        buf2.tail() == CompressedValue.VALUE_HEADER_LENGTH

        when:
        cv2.compressedData = new byte[0]
        encoded2 = cv2.encode()
        buf2.tail(0)
        cv2.encodeTo(buf2)
        then:
        encoded2.length == CompressedValue.VALUE_HEADER_LENGTH
        buf2.tail() == CompressedValue.VALUE_HEADER_LENGTH

        when:
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_NUM_BYTE
        cv.compressedData[0] = Byte.MAX_VALUE
        def encodedNumber = cv.encodeAsNumber()
        def encodedBufferNumber = ByteBuffer.wrap(encodedNumber)
        def cvDecodeNumber = CompressedValue.decode(encodedNumber, null, 0L)
        then:
        CompressedValue.onlyReadSpType(encodedNumber) == cv.dictSeqOrSpType
        CompressedValue.onlyReadExpireAt(encodedNumber) == cv.expireAt
        encodedNumber.length == 18
        encodedBufferNumber.getLong(1) == cv.seq
        encodedBufferNumber.get(17) == Byte.MAX_VALUE
        cvDecodeNumber.numberValue() == Byte.MAX_VALUE

        when:
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_NUM_SHORT
        def shortBytes = new byte[2]
        ByteBuffer.wrap(shortBytes).putShort(Short.MAX_VALUE)
        cv.compressedData = shortBytes
        encodedNumber = cv.encodeAsNumber()
        cvDecodeNumber = CompressedValue.decode(encodedNumber, null, 0L)
        then:
        encodedNumber.length == 19
        cvDecodeNumber.numberValue() == Short.MAX_VALUE
        CompressedValue.onlyReadSpType(encodedNumber) == cv.dictSeqOrSpType

        when:
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_NUM_INT
        def intBytes = new byte[4]
        ByteBuffer.wrap(intBytes).putInt(Integer.MAX_VALUE)
        cv.compressedData = intBytes
        encodedNumber = cv.encodeAsNumber()
        cvDecodeNumber = CompressedValue.decode(encodedNumber, null, 0L)
        then:
        encodedNumber.length == 21
        cvDecodeNumber.numberValue() == Integer.MAX_VALUE
        CompressedValue.onlyReadSpType(encodedNumber) == cv.dictSeqOrSpType

        when:
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_NUM_LONG
        def longBytes = new byte[8]
        ByteBuffer.wrap(longBytes).putLong(Long.MAX_VALUE)
        cv.compressedData = longBytes
        encodedNumber = cv.encodeAsNumber()
        cvDecodeNumber = CompressedValue.decode(encodedNumber, null, 0L)
        then:
        encodedNumber.length == 25
        cvDecodeNumber.numberValue() == Long.MAX_VALUE
        CompressedValue.onlyReadSpType(encodedNumber) == cv.dictSeqOrSpType

        when:
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_NUM_DOUBLE
        def doubleBytes = new byte[8]
        ByteBuffer.wrap(doubleBytes).putDouble(Double.MAX_VALUE)
        cv.compressedData = doubleBytes
        encodedNumber = cv.encodeAsNumber()
        cvDecodeNumber = CompressedValue.decode(encodedNumber, null, 0L)
        then:
        encodedNumber.length == 25
        cvDecodeNumber.numberValue() == Double.MAX_VALUE
        CompressedValue.onlyReadSpType(encodedNumber) == cv.dictSeqOrSpType

        when:
        boolean exception = false
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_SHORT_STRING
        cv.compressedData = new byte[10]
        try {
            cv.encodeAsNumber()
        } catch (IllegalStateException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        exception = false
        try {
            cv.numberValue()
        } catch (IllegalStateException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_SHORT_STRING
        def encodedShortString = cv.encodeAsShortString()
        def encodedBufferShortString = ByteBuffer.wrap(encodedShortString)
        then:
        // 1 + 8 seq long + 8 expired at long + 10 compressed data
        encodedShortString.length == 27
        encodedBufferShortString.getLong(1) == cv.seq
        encodedBufferShortString.getLong(9) == cv.expireAt
        encodedBufferShortString.slice(17, 10) == ByteBuffer.wrap(cv.compressedData)
        CompressedValue.encodeAsShortString(1L, 0L, new byte[10]).length == 27
        CompressedValue.getSeqFromNumberOrShortStringEncodedBytes(new byte[10]) == 0

        when:
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_BIG_STRING
        cv.setCompressedDataAsBigString(890L, Dict.SELF_ZSTD_DICT_SEQ)
        def encodedBigString = cv.encode()
        def cvDecoded = CompressedValue.decode(encodedBigString, null, 0L)
        def bufferBigStringMeta = ByteBuffer.wrap(cvDecoded.compressedData)
        then:
        cv.getBigStringMetaUuid() == 890L
        CompressedValue.getBigStringMetaUuid(encodedBigString) == 890L
        cvDecoded.isBigString()
        bufferBigStringMeta.getLong() == 890L
        // dict seq
        bufferBigStringMeta.getInt() == Dict.SELF_ZSTD_DICT_SEQ
        CompressedValue.onlyReadSpType(encodedBigString) == CompressedValue.SP_TYPE_BIG_STRING
    }

    def 'test encode corner case'() {
        given:
        def keyBytes = 'abc'.bytes

        def cv = new CompressedValue()
        cv.seq = 123L
        cv.dictSeqOrSpType = CompressedValue.NULL_DICT_SEQ
        cv.keyHash = KeyHash.hash(keyBytes)
        cv.compressedData = new byte[10]

        when:
        def encoded = cv.encode()
        def cvDecode = CompressedValue.decode(encoded, keyBytes, cv.keyHash)
        then:
        cvDecode.seq == cv.seq

        when:
        boolean exception = false
        def keyBytesNotMatch = 'abcd'.bytes
        try {
            CompressedValue.decode(encoded, keyBytesNotMatch, 0L)
        } catch (IllegalStateException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        cv.compressedData = null
        encoded = cv.encode()
        cvDecode = CompressedValue.decode(encoded, keyBytes, cv.keyHash)
        then:
        cvDecode.seq == cv.seq

        when:
        exception = false
        try {
            CompressedValue.decode(encoded, keyBytesNotMatch, 0L)
        } catch (IllegalStateException e) {
            println e.message
            exception = true
        }
        then:
        exception
    }

    def 'test compress'() {
        given:
        def rawBytes = ('111112222233333' * 10).bytes

        when:
        def cr1 = CompressedValue.compress(rawBytes, null)
        def cr2 = CompressedValue.compress(rawBytes, Dict.SELF_ZSTD_DICT)
        then:
        cr1.isCompressed()
        cr2.isCompressed()

        when:
        def cv1 = new CompressedValue()
        cv1.dictSeqOrSpType = Dict.SELF_ZSTD_DICT_SEQ
        cv1.compressedData = cr1.data()
        def rawBytesDecompressed2 = cv1.decompress(null)
        then:
        cv1.uncompressedLength == rawBytes.length
        rawBytes == rawBytesDecompressed2

        when:
        def rawBytesDecompressed3 = cv1.decompress(Dict.SELF_ZSTD_DICT)
        then:
        rawBytes == rawBytesDecompressed3

        when:
        def snowFlake = new SnowFlake(1, 1)
        def job = new TrainSampleJob((byte) 0)
        job.dictSize = 512
        job.trainSampleMinBodyLength = 1024
        TrainSampleJob.keyPrefixOrSuffixGroupList = ['key:']
        List<TrainSampleJob.TrainSampleKV> sampleToTrainList = []
        11.times {
            sampleToTrainList << new TrainSampleJob.TrainSampleKV("key:$it", null, snowFlake.nextId(), rawBytes)
        }
        job.resetSampleToTrainList(sampleToTrainList)
        def result = job.train()
        def dict = result.cacheDict().get('key:')
        dict.initCtx()
        ShardOwner.bindOnWorkerThread(new ShardOwner(0, null))
        def cr4 = CompressedValue.compress(rawBytes, dict)
        then:
        cr4.data().length < rawBytes.length

        when:
        def cv4 = new CompressedValue()
        cv4.dictSeqOrSpType = dict.seq
        cv4.compressedData = cr4.data()
        def rawBytesDecompressed = cv4.decompress(dict)
        then:
        rawBytes == rawBytesDecompressed

        cleanup:
        dict.closeCtx()
    }

    def 'test decompress and uncompressed length on corrupted frame'() {
        given: 'a CompressedValue whose frame bytes are not a valid zstd frame'
        def cv = new CompressedValue()
        cv.dictSeqOrSpType = Dict.SELF_ZSTD_DICT_SEQ
        cv.compressedData = new byte[100]  // all zeros — no valid zstd magic

        when: 'decompress is called'
        cv.decompress(null)

        then: 'IllegalStateException is thrown, not NegativeArraySizeException'
        // The fix must validate Zstd.getFrameContentSize before allocating,
        // so a corrupted frame surfaces as a descriptive error instead of
        // an opaque NegativeArraySizeException from the JVM.
        IllegalStateException ex = thrown()
        ex.message != null && ex.message.contains('frame content size')

        when: 'getUncompressedLength is called on the same corrupted frame'
        cv.getUncompressedLength()

        then: 'same descriptive error'
        IllegalStateException ex2 = thrown()
        ex2.message != null && ex2.message.contains('frame content size')
    }

    def 'test zstd frame content size pure java parser matches jni'() {
        given:
        def sizes = [64, 255, 256, 300, 1024, 70_000]

        expect:
        sizes.each { int n ->
            def raw = ('a' * n).bytes
            def compressed = com.github.luben.zstd.Zstd.compress(raw)
            assert CompressedValue.zstdFrameContentSize(compressed) == n
            assert CompressedValue.zstdFrameContentSize(compressed) == com.github.luben.zstd.Zstd.getFrameContentSize(compressed)
        }
        CompressedValue.zstdFrameContentSize(new byte[3]) == com.github.luben.zstd.Zstd.getFrameContentSize(new byte[3])
        CompressedValue.zstdFrameContentSize(new byte[]{0x28, (byte) 0xB5, 0x2F, (byte) 0xFD, 0x08, 0x00}) < 0
    }

    def 'test short form decode preserves caller provided key hash'() {
        given:
        def keyBytes = 'my-key'.bytes
        def keyHash = KeyHash.hash(keyBytes)

        when: 'encode as short string (firstByte < 0), decode with caller keyHash'
        def encodedShort = CompressedValue.encodeAsShortString(100L, 0L, 'hello'.bytes)
        def cvShort = CompressedValue.decode(encodedShort, keyBytes, keyHash)
        then:
        cvShort.seq == 100L
        cvShort.keyHash == keyHash

        when: 'encode as number, decode with caller keyHash'
        def cvNumSrc = new CompressedValue()
        cvNumSrc.seq = 200L
        cvNumSrc.dictSeqOrSpType = CompressedValue.SP_TYPE_NUM_INT
        cvNumSrc.compressedData = ByteBuffer.allocate(4).putInt(42).array()
        def encodedNum = cvNumSrc.encodeAsNumber()
        def cvNum = CompressedValue.decode(encodedNum, keyBytes, keyHash)
        then:
        cvNum.numberValue() == 42
        cvNum.keyHash == keyHash

        when: 'decode with keyHash=0 and null keyBytes — keyHash stays 0'
        def cvNoHash = CompressedValue.decode(encodedShort, null, 0L)
        then:
        cvNoHash.keyHash == 0L

        when: 'decode with keyHash=0 but keyBytes provided — short form does NOT recompute, stays 0 (asymmetry with long form)'
        def cvZeroHash = CompressedValue.decode(encodedShort, keyBytes, 0L)
        then:
        cvZeroHash.keyHash == 0L
    }
}
