package io.velo.repl.v2

import io.activej.bytebuf.ByteBuf
import spock.lang.Specification
import spock.lang.Unroll

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets

class ReplPayloadsTest extends Specification {

    @Unroll
    def 'test ReplMessageType code and direction for #type'() {
        expect:
        type.code == expectedCode
        type.isMasterToSlaveResponse == expectedResponse
        ReplMessageType.fromCode(expectedCode) == type

        where:
        type                          | expectedCode | expectedResponse
        ReplMessageType.HELLO         | (byte) 1     | false
        ReplMessageType.HI            | (byte) 2     | true
        ReplMessageType.SNAPSHOT_NEXT | (byte) 3     | false
        ReplMessageType.SNAPSHOT_DATA | (byte) 4     | true
        ReplMessageType.FETCH         | (byte) 5     | false
        ReplMessageType.FETCH_BATCH   | (byte) 6     | true
        ReplMessageType.BYE           | (byte) 7     | false
        ReplMessageType.BYE_ACK       | (byte) 8     | true
        ReplMessageType.ERROR         | (byte) 9     | true
    }

    def 'test ReplMessageType rejects unknown codes'() {
        when:
        ReplMessageType.fromCode(badCode)

        then:
        thrown(IllegalArgumentException)

        where:
        badCode << [(byte) 0, (byte) -1, (byte) 10, (byte) 127]
    }

    @Unroll
    def 'test ReplErrorCode code and lookup for #errorCode'() {
        expect:
        errorCode.code == expectedCode
        ReplErrorCode.fromCode(expectedCode) == errorCode

        where:
        errorCode                     | expectedCode
        ReplErrorCode.INCOMPATIBLE    | (byte) 1
        ReplErrorCode.LSN_EXPIRED     | (byte) 2
        ReplErrorCode.REPLID_MISMATCH | (byte) 3
        ReplErrorCode.NOT_SERVING     | (byte) 4
        ReplErrorCode.INTERNAL        | (byte) 5
        ReplErrorCode.RETRYABLE       | (byte) 6
    }

    def 'test ReplErrorCode rejects unknown codes'() {
        when:
        ReplErrorCode.fromCode(badCode)

        then:
        thrown(IllegalArgumentException)

        where:
        badCode << [(byte) 0, (byte) -1, (byte) 7, (byte) 99]
    }

    def 'test HiMode lookup and unknown code rejection'() {
        expect:
        ReplPayloads.HiMode.INCREMENTAL.code == (byte) 1
        ReplPayloads.HiMode.FULL_SNAPSHOT.code == (byte) 2
        ReplPayloads.HiMode.fromCode((byte) 1) == ReplPayloads.HiMode.INCREMENTAL
        ReplPayloads.HiMode.fromCode((byte) 2) == ReplPayloads.HiMode.FULL_SNAPSHOT

        when:
        ReplPayloads.HiMode.fromCode((byte) 3)

        then:
        thrown(IllegalArgumentException)
    }

    def 'test HelloPayload round-trip including utf8 and ReplContent encoding'() {
        given:
        // Covers ASCII, 2-byte UTF-8, 3-byte UTF-8, 4-byte surrogate pair, unpaired high surrogate mid-string, and trailing lone surrogate
        def addr = '10.0.0.1:7379-\u00e9-\u4e2d-\uD83D\uDE80-\uD800x-\uD800'
        def payload = new ReplPayloads.HelloPayload((short) 4, 4096, addr, 123456789L, 9876543210L)

        when:
        def encoded = payload.encode()
        def directBuf = ByteBuf.wrapForWriting(new byte[payload.encodeLength()])
        payload.encodeTo(directBuf)
        def decoded = ReplPayloads.HelloPayload.decode(encoded)

        then:
        encoded.length == payload.encodeLength()
        directBuf.asArray() == encoded
        decoded.slotNumber() == (short) 4
        decoded.bucketsPerSlot() == 4096
        // Lone surrogate encodes to replacement byte '?' under standard UTF-8
        decoded.announceAddr() == new String(addr.getBytes(StandardCharsets.UTF_8), StandardCharsets.UTF_8)
        decoded.savedReplId() == 123456789L
        decoded.savedLsn() == 9876543210L

        when: 'empty announceAddr and zero savedReplId / savedLsn'
        def emptyHello = new ReplPayloads.HelloPayload((short) 1, 16, '', 0L, 0L)
        def decodedEmpty = ReplPayloads.HelloPayload.decode(emptyHello.encode())

        then:
        decodedEmpty == emptyHello
    }

    def 'test HelloPayload validation and corrupt decode rejection'() {
        when:
        new ReplPayloads.HelloPayload((short) 0, 16, '127.0.0.1:7379', 1L, 0L)
        then:
        thrown(IllegalArgumentException)

        when:
        new ReplPayloads.HelloPayload((short) 1, 0, '127.0.0.1:7379', 1L, 0L)
        then:
        thrown(IllegalArgumentException)

        when:
        new ReplPayloads.HelloPayload((short) 1, 16, null, 1L, 0L)
        then:
        thrown(IllegalArgumentException)

        when:
        new ReplPayloads.HelloPayload((short) 1, 16, '127.0.0.1:7379', 1L, -1L)
        then:
        thrown(IllegalArgumentException)

        when:
        ReplPayloads.HelloPayload.decode(null)
        then:
        thrown(IllegalArgumentException)

        when: 'truncated bytes at various offsets'
        def valid = new ReplPayloads.HelloPayload((short) 2, 128, 'host:7379', 7L, 8L).encode()
        [0, 1, 5, 9, 12, valid.length - 1].each { int len ->
            try {
                ReplPayloads.HelloPayload.decode(Arrays.copyOf(valid, len))
                assert false : "Expected IllegalArgumentException for truncated length $len"
            } catch (IllegalArgumentException ignored) {
                // expected
            }
        }
        then:
        noExceptionThrown()

        when: 'trailing byte appended'
        def withTrailing = Arrays.copyOf(valid, valid.length + 1)
        ReplPayloads.HelloPayload.decode(withTrailing)
        then:
        thrown(IllegalArgumentException)

        when: 'negative string length in wire bytes'
        def badLen = ByteBuffer.allocate(26)
        badLen.putShort((short) 1)
        badLen.putInt(16)
        badLen.putInt(-5)
        badLen.putLong(0L)
        badLen.putLong(0L)
        ReplPayloads.HelloPayload.decode(badLen.array())
        then:
        thrown(IllegalArgumentException)
    }

    @Unroll
    def 'test HiPayload round-trip for mode=#mode readonly=#readonly serve=#serve'() {
        given:
        def payload = new ReplPayloads.HiPayload(mode, -42L, 100L, 500L, readonly, serve)

        when:
        def encoded = payload.encode()
        def decoded = ReplPayloads.HiPayload.decode(encoded)

        then:
        encoded.length == payload.encodeLength()
        decoded == payload

        where:
        mode                              | readonly | serve
        ReplPayloads.HiMode.INCREMENTAL   | false    | true
        ReplPayloads.HiMode.FULL_SNAPSHOT | true     | false
    }

    def 'test HiPayload validation and corrupt decode rejection'() {
        when:
        new ReplPayloads.HiPayload(null, 1L, 0L, 0L, false, true)
        then:
        thrown(IllegalArgumentException)

        when:
        new ReplPayloads.HiPayload(ReplPayloads.HiMode.INCREMENTAL, 1L, -1L, 0L, false, true)
        then:
        thrown(IllegalArgumentException)

        when:
        new ReplPayloads.HiPayload(ReplPayloads.HiMode.INCREMENTAL, 1L, 0L, -1L, false, true)
        then:
        thrown(IllegalArgumentException)

        when:
        ReplPayloads.HiPayload.decode(null)
        then:
        thrown(IllegalArgumentException)

        when: 'truncated'
        def valid = new ReplPayloads.HiPayload(ReplPayloads.HiMode.INCREMENTAL, 1L, 2L, 3L, true, true).encode()
        ReplPayloads.HiPayload.decode(Arrays.copyOf(valid, valid.length - 1))
        then:
        thrown(IllegalArgumentException)

        when: 'trailing byte'
        ReplPayloads.HiPayload.decode(Arrays.copyOf(valid, valid.length + 1))
        then:
        thrown(IllegalArgumentException)

        when: 'invalid boolean byte for masterReadonly'
        def badBool1 = valid.clone()
        badBool1[valid.length - 2] = (byte) 2
        ReplPayloads.HiPayload.decode(badBool1)
        then:
        thrown(IllegalArgumentException)

        when: 'invalid boolean byte for serveSlot'
        def badBool2 = valid.clone()
        badBool2[valid.length - 1] = (byte) -1
        ReplPayloads.HiPayload.decode(badBool2)
        then:
        thrown(IllegalArgumentException)

        when: 'unknown HiMode byte'
        def badMode = valid.clone()
        badMode[0] = (byte) 9
        ReplPayloads.HiPayload.decode(badMode)
        then:
        thrown(IllegalArgumentException)
    }

    def 'test SnapshotNextPayload round-trip and validation'() {
        given:
        def payload = new ReplPayloads.SnapshotNextPayload(4 * 1024 * 1024)

        when:
        def encoded = payload.encode()
        def decoded = ReplPayloads.SnapshotNextPayload.decode(encoded)

        then:
        encoded.length == 4
        encoded.length == payload.encodeLength()
        decoded == payload

        when:
        new ReplPayloads.SnapshotNextPayload(0)
        then:
        thrown(IllegalArgumentException)

        when:
        new ReplPayloads.SnapshotNextPayload(-10)
        then:
        thrown(IllegalArgumentException)

        when:
        ReplPayloads.SnapshotNextPayload.decode(null)
        then:
        thrown(IllegalArgumentException)

        when:
        ReplPayloads.SnapshotNextPayload.decode(new byte[3])
        then:
        thrown(IllegalArgumentException)

        when:
        ReplPayloads.SnapshotNextPayload.decode(new byte[5])
        then:
        thrown(IllegalArgumentException)
    }

    def 'test SnapshotDataPayload round-trip with SnapshotBatch bytes and validation'() {
        given:
        def batch = new SnapshotItem.SnapshotBatch(true, [
                new SnapshotItem.DictItem('user:', 7, [1, 2, 3] as byte[]),
                new SnapshotItem.KvEntryItem(10L, 1, 999L, -1L, 0, 'k1', [4, 5] as byte[])
        ])
        def batchBytes = batch.encode()
        def payload = new ReplPayloads.SnapshotDataPayload(true, batchBytes)

        when:
        def encoded = payload.encode()
        def decoded = ReplPayloads.SnapshotDataPayload.decode(encoded)

        then:
        encoded.length == payload.encodeLength()
        decoded.done()
        decoded.batchBytes() == batchBytes
        SnapshotItem.SnapshotBatch.decode(decoded.batchBytes()).items().size() == 2

        when: 'empty non-done payload'
        def empty = new ReplPayloads.SnapshotDataPayload(false, new byte[0])
        def decodedEmpty = ReplPayloads.SnapshotDataPayload.decode(empty.encode())

        then:
        !decodedEmpty.done()
        decodedEmpty.batchBytes().length == 0

        when:
        new ReplPayloads.SnapshotDataPayload(false, null)
        then:
        thrown(IllegalArgumentException)

        when:
        ReplPayloads.SnapshotDataPayload.decode(null)
        then:
        thrown(IllegalArgumentException)

        when: 'truncated'
        ReplPayloads.SnapshotDataPayload.decode(Arrays.copyOf(encoded, encoded.length - 1))
        then:
        thrown(IllegalArgumentException)

        when: 'trailing byte'
        ReplPayloads.SnapshotDataPayload.decode(Arrays.copyOf(encoded, encoded.length + 1))
        then:
        thrown(IllegalArgumentException)

        when: 'invalid done byte'
        def badDone = encoded.clone()
        badDone[0] = (byte) 5
        ReplPayloads.SnapshotDataPayload.decode(badDone)
        then:
        thrown(IllegalArgumentException)
    }

    def 'test FetchPayload round-trip and validation'() {
        given:
        def payload = new ReplPayloads.FetchPayload(4096L, 2 * 1024 * 1024, 5000)

        when:
        def encoded = payload.encode()
        def decoded = ReplPayloads.FetchPayload.decode(encoded)

        then:
        encoded.length == 16
        encoded.length == payload.encodeLength()
        decoded == payload

        when: 'zero fromLsn and zero waitMs'
        def zeroWait = new ReplPayloads.FetchPayload(0L, 1, 0)
        then:
        ReplPayloads.FetchPayload.decode(zeroWait.encode()) == zeroWait

        when:
        new ReplPayloads.FetchPayload(-1L, 1024, 0)
        then:
        thrown(IllegalArgumentException)

        when:
        new ReplPayloads.FetchPayload(0L, 0, 0)
        then:
        thrown(IllegalArgumentException)

        when:
        new ReplPayloads.FetchPayload(0L, 1024, -1)
        then:
        thrown(IllegalArgumentException)

        when:
        ReplPayloads.FetchPayload.decode(null)
        then:
        thrown(IllegalArgumentException)

        when:
        ReplPayloads.FetchPayload.decode(new byte[15])
        then:
        thrown(IllegalArgumentException)

        when:
        ReplPayloads.FetchPayload.decode(new byte[17])
        then:
        thrown(IllegalArgumentException)
    }

    def 'test FetchBatchPayload round-trip and validation'() {
        given:
        def recordBytes = [10, 20, 30, 40] as byte[]
        def payload = new ReplPayloads.FetchBatchPayload(777L, 1000L, 800L, true, false, recordBytes)

        when:
        def encoded = payload.encode()
        def decoded = ReplPayloads.FetchBatchPayload.decode(encoded)

        then:
        encoded.length == payload.encodeLength()
        decoded.replId() == 777L
        decoded.headLsn() == 1000L
        decoded.nextLsn() == 800L
        decoded.masterReadonly()
        !decoded.serveSlot()
        decoded.recordBytes() == recordBytes

        when: 'empty idle batch'
        def idle = new ReplPayloads.FetchBatchPayload(777L, 1000L, 1000L, false, true, new byte[0])
        def decodedIdle = ReplPayloads.FetchBatchPayload.decode(idle.encode())

        then:
        !decodedIdle.masterReadonly()
        decodedIdle.serveSlot()
        decodedIdle.recordBytes().length == 0

        when:
        new ReplPayloads.FetchBatchPayload(1L, -1L, 0L, false, true, new byte[0])
        then:
        thrown(IllegalArgumentException)

        when:
        new ReplPayloads.FetchBatchPayload(1L, 0L, -1L, false, true, new byte[0])
        then:
        thrown(IllegalArgumentException)

        when:
        new ReplPayloads.FetchBatchPayload(1L, 0L, 0L, false, true, null)
        then:
        thrown(IllegalArgumentException)

        when:
        ReplPayloads.FetchBatchPayload.decode(null)
        then:
        thrown(IllegalArgumentException)

        when: 'truncated'
        ReplPayloads.FetchBatchPayload.decode(Arrays.copyOf(encoded, encoded.length - 1))
        then:
        thrown(IllegalArgumentException)

        when: 'trailing bytes'
        ReplPayloads.FetchBatchPayload.decode(Arrays.copyOf(encoded, encoded.length + 2))
        then:
        thrown(IllegalArgumentException)

        when: 'invalid boolean byte'
        def badBool = encoded.clone()
        badBool[24] = (byte) 7
        ReplPayloads.FetchBatchPayload.decode(badBool)
        then:
        thrown(IllegalArgumentException)
    }

    def 'test ByePayload and ByeAckPayload round-trip and validation'() {
        given:
        def bye = ReplPayloads.ByePayload.INSTANCE
        def byeAck = ReplPayloads.ByeAckPayload.INSTANCE

        when:
        def byeBuf = ByteBuf.wrapForWriting(new byte[0])
        bye.encodeTo(byeBuf)
        def ackBuf = ByteBuf.wrapForWriting(new byte[0])
        byeAck.encodeTo(ackBuf)

        then:
        bye.encodeLength() == 0
        bye.encode().length == 0
        ReplPayloads.ByePayload.decode(new byte[0]) == bye
        byeAck.encodeLength() == 0
        byeAck.encode().length == 0
        ReplPayloads.ByeAckPayload.decode(new byte[0]) == byeAck

        when:
        ReplPayloads.ByePayload.decode(null)
        then:
        thrown(IllegalArgumentException)

        when:
        ReplPayloads.ByePayload.decode(new byte[1])
        then:
        thrown(IllegalArgumentException)

        when:
        ReplPayloads.ByeAckPayload.decode(null)
        then:
        thrown(IllegalArgumentException)

        when:
        ReplPayloads.ByeAckPayload.decode(new byte[1])
        then:
        thrown(IllegalArgumentException)
    }

    @Unroll
    def 'test ErrorPayload round-trip for code=#code'() {
        given:
        def payload = new ReplPayloads.ErrorPayload(code, message)

        when:
        def encoded = payload.encode()
        def decoded = ReplPayloads.ErrorPayload.decode(encoded)

        then:
        encoded.length == payload.encodeLength()
        decoded == payload

        where:
        code                          | message
        ReplErrorCode.INCOMPATIBLE    | 'slotNumber mismatch: 4 != 2'
        ReplErrorCode.LSN_EXPIRED     | 'requested lsn 10 < earliest 100'
        ReplErrorCode.REPLID_MISMATCH | ''
        ReplErrorCode.NOT_SERVING     | 'slot not serving \u4e2d\u6587'
        ReplErrorCode.INTERNAL        | 'io failure'
    }

    def 'test ErrorPayload validation and corrupt decode rejection'() {
        when:
        new ReplPayloads.ErrorPayload(null, 'err')
        then:
        thrown(IllegalArgumentException)

        when:
        new ReplPayloads.ErrorPayload(ReplErrorCode.INTERNAL, null)
        then:
        thrown(IllegalArgumentException)

        when:
        ReplPayloads.ErrorPayload.decode(null)
        then:
        thrown(IllegalArgumentException)

        when:
        ReplPayloads.ErrorPayload.decode(new byte[0])
        then:
        thrown(IllegalArgumentException)

        when: 'unknown error code byte'
        def valid = new ReplPayloads.ErrorPayload(ReplErrorCode.INTERNAL, 'boom').encode()
        def badCode = valid.clone()
        badCode[0] = (byte) 42
        ReplPayloads.ErrorPayload.decode(badCode)
        then:
        thrown(IllegalArgumentException)

        when: 'truncated'
        ReplPayloads.ErrorPayload.decode(Arrays.copyOf(valid, valid.length - 1))
        then:
        thrown(IllegalArgumentException)

        when: 'trailing bytes'
        ReplPayloads.ErrorPayload.decode(Arrays.copyOf(valid, valid.length + 1))
        then:
        thrown(IllegalArgumentException)
    }

    def 'test BinlogPayloadCodec on-disk payloads round-trip and toRecord framing'() {
        given:
        def walPut = new BinlogPayloadCodec.WalPutPayload(101L, 3, -555L, 1700000000000L, 42, 'key:\u4e2d', [1, 2, 3] as byte[], false)
        def walDel = new BinlogPayloadCodec.WalPutPayload(102L, 3, -555L, -1L, 0, 'key:\u4e2d', new byte[0], true)
        def bigRef = new BinlogPayloadCodec.BigStringRefPayload(9999L, 103L, 5, 8888L, 0L, 1, 'big:key', [7, 8, 9, 10] as byte[])
        def dict = new BinlogPayloadCodec.DictPayload('prefix:', 12, [11, 22, 33] as byte[])
        def dynConfig = new BinlogPayloadCodec.DynConfigPayload('max_memory', '4g')
        def aclSingle = new BinlogPayloadCodec.AclUpdatePayload('acl setuser alice on >pass +@all')
        def aclMulti = new BinlogPayloadCodec.AclUpdatePayload(['acl deluser bob', 'acl setuser alice on +get'])
        def flush = BinlogPayloadCodec.FlushPayload.INSTANCE
        def updateSeq = new BinlogPayloadCodec.UpdateSeqPayload(50000L, 1700000012345L)

        when:
        def walPutRec = walPut.toRecord()
        def walPutDec = BinlogPayloadCodec.WalPutPayload.decode(SeqBinlogRecord.decode(ByteBuffer.wrap(walPutRec.encode())).payload())

        def walDelDec = BinlogPayloadCodec.WalPutPayload.decode(walDel.encode())

        def bigRefRec = bigRef.toRecord()
        def bigRefDec = BinlogPayloadCodec.BigStringRefPayload.decode(SeqBinlogRecord.decode(ByteBuffer.wrap(bigRefRec.encode())).payload())

        def dictRec = dict.toRecord()
        def dictDec = BinlogPayloadCodec.DictPayload.decode(SeqBinlogRecord.decode(ByteBuffer.wrap(dictRec.encode())).payload())

        def dynRec = dynConfig.toRecord()
        def dynDec = BinlogPayloadCodec.DynConfigPayload.decode(SeqBinlogRecord.decode(ByteBuffer.wrap(dynRec.encode())).payload())

        def aclSingleRec = aclSingle.toRecord()
        def aclSingleDec = BinlogPayloadCodec.AclUpdatePayload.decode(SeqBinlogRecord.decode(ByteBuffer.wrap(aclSingleRec.encode())).payload())
        def aclMultiDec = BinlogPayloadCodec.AclUpdatePayload.decode(aclMulti.encode())

        def flushRec = flush.toRecord()
        def flushDec = BinlogPayloadCodec.FlushPayload.decode(SeqBinlogRecord.decode(ByteBuffer.wrap(flushRec.encode())).payload())

        def seqRec = updateSeq.toRecord()
        def seqDec = BinlogPayloadCodec.UpdateSeqPayload.decode(SeqBinlogRecord.decode(ByteBuffer.wrap(seqRec.encode())).payload())

        then:
        walPutRec.type() == SeqBinlogRecord.Type.WAL_PUT
        walPutDec.seq() == walPut.seq()
        walPutDec.bucketIndex() == walPut.bucketIndex()
        walPutDec.keyHash() == walPut.keyHash()
        walPutDec.expireAt() == walPut.expireAt()
        walPutDec.spType() == walPut.spType()
        walPutDec.key() == walPut.key()
        walPutDec.cvEncoded() == walPut.cvEncoded()
        !walPutDec.isRemove()

        walDelDec.isRemove()
        walDelDec.cvEncoded().length == 0

        bigRefRec.type() == SeqBinlogRecord.Type.BIG_STRING_REF
        bigRefDec.uuid() == bigRef.uuid()
        bigRefDec.seq() == bigRef.seq()
        bigRefDec.bucketIndex() == bigRef.bucketIndex()
        bigRefDec.keyHash() == bigRef.keyHash()
        bigRefDec.expireAt() == bigRef.expireAt()
        bigRefDec.spType() == bigRef.spType()
        bigRefDec.key() == bigRef.key()
        bigRefDec.cvEncoded() == bigRef.cvEncoded()

        dictRec.type() == SeqBinlogRecord.Type.DICT
        dictDec.keyPrefixOrSuffix() == dict.keyPrefixOrSuffix()
        dictDec.seq() == dict.seq()
        dictDec.dictBytes() == dict.dictBytes()

        dynRec.type() == SeqBinlogRecord.Type.DYN_CONFIG
        dynDec == dynConfig

        aclSingleRec.type() == SeqBinlogRecord.Type.ACL_UPDATE
        aclSingleDec == aclSingle
        aclSingleDec.lines() == ['acl setuser alice on >pass +@all']
        aclMultiDec == aclMulti
        aclMultiDec.lines().size() == 2

        flushRec.type() == SeqBinlogRecord.Type.FLUSH
        flushRec.payload().length == 0
        flush.encode().length == 0
        flushDec == BinlogPayloadCodec.FlushPayload.INSTANCE

        seqRec.type() == SeqBinlogRecord.Type.UPDATE_SEQ
        seqDec == updateSeq
    }

    def 'test BinlogPayloadCodec on-disk constructor validation and corrupt decode rejection'() {
        when: 'WalPutPayload invalid args'
        new BinlogPayloadCodec.WalPutPayload(1L, -1, 0L, 0L, 0, 'k', new byte[0], false)
        then:
        thrown(IllegalArgumentException)

        when:
        new BinlogPayloadCodec.WalPutPayload(1L, 0, 0L, 0L, 0, null, new byte[0], false)
        then:
        thrown(IllegalArgumentException)

        when:
        new BinlogPayloadCodec.WalPutPayload(1L, 0, 0L, 0L, 0, 'k', null, false)
        then:
        thrown(IllegalArgumentException)

        when: 'BigStringRefPayload invalid args'
        new BinlogPayloadCodec.BigStringRefPayload(1L, 1L, -1, 0L, 0L, 0, 'k', new byte[0])
        then:
        thrown(IllegalArgumentException)

        when:
        new BinlogPayloadCodec.BigStringRefPayload(1L, 1L, 0, 0L, 0L, 0, null, new byte[0])
        then:
        thrown(IllegalArgumentException)

        when:
        new BinlogPayloadCodec.BigStringRefPayload(1L, 1L, 0, 0L, 0L, 0, 'k', null)
        then:
        thrown(IllegalArgumentException)

        when: 'DictPayload invalid args'
        new BinlogPayloadCodec.DictPayload(null, 1, new byte[0])
        then:
        thrown(IllegalArgumentException)

        when:
        new BinlogPayloadCodec.DictPayload('p:', 1, null)
        then:
        thrown(IllegalArgumentException)

        when: 'DynConfigPayload invalid args'
        new BinlogPayloadCodec.DynConfigPayload(null, 'v')
        then:
        thrown(IllegalArgumentException)

        when:
        new BinlogPayloadCodec.DynConfigPayload('k', null)
        then:
        thrown(IllegalArgumentException)

        when: 'AclUpdatePayload invalid args'
        new BinlogPayloadCodec.AclUpdatePayload((String) null)
        then:
        thrown(IllegalArgumentException)

        when:
        new BinlogPayloadCodec.AclUpdatePayload((List<String>) null)
        then:
        thrown(IllegalArgumentException)

        when:
        new BinlogPayloadCodec.AclUpdatePayload([])
        then:
        thrown(IllegalArgumentException)

        when:
        new BinlogPayloadCodec.AclUpdatePayload(['ok', null])
        then:
        thrown(IllegalArgumentException)

        when: 'AclUpdatePayload encoded size exceeds SeqBinlogRecord.MAX_PAYLOAD_LENGTH'
        def bigAclLine = 'a' * 1024
        new BinlogPayloadCodec.AclUpdatePayload(Collections.nCopies(70_000, bigAclLine)).encode()
        then:
        thrown(IllegalArgumentException)

        when: 'UpdateSeqPayload invalid args'
        new BinlogPayloadCodec.UpdateSeqPayload(-1L, 0L)
        then:
        thrown(IllegalArgumentException)

        when:
        new BinlogPayloadCodec.UpdateSeqPayload(0L, -1L)
        then:
        thrown(IllegalArgumentException)

        when: 'null / truncated / trailing / invalid boolean decodes for every on-disk payload'
        def walBytes = new BinlogPayloadCodec.WalPutPayload(1L, 0, 2L, 3L, 4, 'k', [9] as byte[], true).encode()
        def bigRefBytes = new BinlogPayloadCodec.BigStringRefPayload(1L, 2L, 0, 3L, 4L, 5, 'k', [9] as byte[]).encode()
        def dictBytes = new BinlogPayloadCodec.DictPayload('p', 1, [9] as byte[]).encode()
        def dynBytes = new BinlogPayloadCodec.DynConfigPayload('k', 'v').encode()
        def aclBytes = new BinlogPayloadCodec.AclUpdatePayload('acl save').encode()
        def seqBytes = new BinlogPayloadCodec.UpdateSeqPayload(1L, 2L).encode()

        def badWalBool = walBytes.clone()
        badWalBool[32] = (byte) 3
        def badAclZeroCount = ByteBuffer.allocate(4).putInt(0).array()

        def decoders = [
                { byte[] b -> BinlogPayloadCodec.WalPutPayload.decode(b) },
                { byte[] b -> BinlogPayloadCodec.BigStringRefPayload.decode(b) },
                { byte[] b -> BinlogPayloadCodec.DictPayload.decode(b) },
                { byte[] b -> BinlogPayloadCodec.DynConfigPayload.decode(b) },
                { byte[] b -> BinlogPayloadCodec.AclUpdatePayload.decode(b) },
                { byte[] b -> BinlogPayloadCodec.UpdateSeqPayload.decode(b) }
        ]
        def samples = [walBytes, bigRefBytes, dictBytes, dynBytes, aclBytes, seqBytes]
        decoders.eachWithIndex { Closure<Object> fn, int idx ->
            byte[] sample = samples[idx] as byte[]
            [null, new byte[0], Arrays.copyOf(sample, sample.length - 1), Arrays.copyOf(sample, sample.length + 1)].each { byte[] bad ->
                try {
                    fn.call(bad)
                    assert false : "Expected IllegalArgumentException for decoder $idx"
                } catch (IllegalArgumentException ignored) {
                    // expected
                }
            }
        }
        try {
            BinlogPayloadCodec.WalPutPayload.decode(badWalBool)
            assert false
        } catch (IllegalArgumentException ignored) {
        }
        try {
            BinlogPayloadCodec.AclUpdatePayload.decode(badAclZeroCount)
            assert false
        } catch (IllegalArgumentException ignored) {
        }
        try {
            BinlogPayloadCodec.FlushPayload.decode(null)
            assert false
        } catch (IllegalArgumentException ignored) {
        }
        try {
            BinlogPayloadCodec.FlushPayload.decode(new byte[1])
            assert false
        } catch (IllegalArgumentException ignored) {
        }

        then:
        noExceptionThrown()
    }

    def 'test wire stream encodes and decodes mixed records and inline big chunks'() {
        given:
        def walRec = new BinlogPayloadCodec.WalPutPayload(1L, 0, 11L, 0L, 0, 'k1', [1, 2] as byte[], false).toRecord()
        def chunk1 = new BinlogPayloadCodec.WireBigChunkItem(500L, 2, 22L, 6, 0, [10, 20, 30] as byte[])
        def chunk2 = new BinlogPayloadCodec.WireBigChunkItem(500L, 2, 22L, 6, 3, [40, 50, 60] as byte[])
        def emptyChunk = new BinlogPayloadCodec.WireBigChunkItem(501L, 2, 23L, 0, 0, new byte[0])
        def bigRefRec = new BinlogPayloadCodec.BigStringRefPayload(500L, 2L, 2, 22L, 0L, 0, 'big1', [9] as byte[]).toRecord()
        def dictRec = new BinlogPayloadCodec.DictPayload('p:', 3, [7, 8] as byte[]).toRecord()
        def dynRec = new BinlogPayloadCodec.DynConfigPayload('k', 'v').toRecord()
        def aclRec = new BinlogPayloadCodec.AclUpdatePayload('acl save').toRecord()
        def flushRec = BinlogPayloadCodec.FlushPayload.INSTANCE.toRecord()
        def seqRec = new BinlogPayloadCodec.UpdateSeqPayload(99L, 1000L).toRecord()

        def items = [
                BinlogPayloadCodec.WireRecordItem.fromRecord(walRec),
                chunk1,
                chunk2,
                emptyChunk,
                BinlogPayloadCodec.WireRecordItem.fromRecord(bigRefRec),
                BinlogPayloadCodec.WireRecordItem.fromRecord(dictRec),
                BinlogPayloadCodec.WireRecordItem.fromRecord(dynRec),
                BinlogPayloadCodec.WireRecordItem.fromRecord(aclRec),
                BinlogPayloadCodec.WireRecordItem.fromRecord(flushRec),
                BinlogPayloadCodec.WireRecordItem.fromRecord(seqRec)
        ]

        when:
        def streamBytes = BinlogPayloadCodec.encodeWireItems(items)
        def decoded = BinlogPayloadCodec.decodeWireItems(streamBytes)

        then:
        streamBytes.length == items.collect { BinlogPayloadCodec.wireItemEncodedLength(it) }.sum()
        decoded.size() == items.size()

        (decoded[0] as BinlogPayloadCodec.WireRecordItem).toRecord().type() == SeqBinlogRecord.Type.WAL_PUT
        (decoded[0] as BinlogPayloadCodec.WireRecordItem).payload() == walRec.payload()

        def dChunk1 = decoded[1] as BinlogPayloadCodec.WireBigChunkItem
        dChunk1.uuid() == 500L
        dChunk1.bucketIndex() == 2
        dChunk1.keyHash() == 22L
        dChunk1.totalLen() == 6
        dChunk1.offset() == 0
        dChunk1.bytes() == [10, 20, 30] as byte[]

        def dChunk2 = decoded[2] as BinlogPayloadCodec.WireBigChunkItem
        dChunk2.offset() == 3
        dChunk2.bytes() == [40, 50, 60] as byte[]

        def dEmptyChunk = decoded[3] as BinlogPayloadCodec.WireBigChunkItem
        dEmptyChunk.totalLen() == 0
        dEmptyChunk.bytes().length == 0

        (decoded[4] as BinlogPayloadCodec.WireRecordItem).type() == SeqBinlogRecord.Type.BIG_STRING_REF
        (decoded[5] as BinlogPayloadCodec.WireRecordItem).type() == SeqBinlogRecord.Type.DICT
        (decoded[6] as BinlogPayloadCodec.WireRecordItem).type() == SeqBinlogRecord.Type.DYN_CONFIG
        (decoded[7] as BinlogPayloadCodec.WireRecordItem).type() == SeqBinlogRecord.Type.ACL_UPDATE
        (decoded[8] as BinlogPayloadCodec.WireRecordItem).type() == SeqBinlogRecord.Type.FLUSH
        (decoded[9] as BinlogPayloadCodec.WireRecordItem).type() == SeqBinlogRecord.Type.UPDATE_SEQ

        and: 'single item encode matches wireItemEncodedLength'
        def singleChunkBytes = BinlogPayloadCodec.encodeWireItem(chunk1)
        singleChunkBytes.length == BinlogPayloadCodec.wireItemEncodedLength(chunk1)
        BinlogPayloadCodec.decodeWireItems(singleChunkBytes).size() == 1
        BinlogPayloadCodec.WireBigChunkItem.decode(chunk1.encode()).bytes() == chunk1.bytes()

        and: 'empty wire stream round-trips cleanly'
        BinlogPayloadCodec.encodeWireItems([]).length == 0
        BinlogPayloadCodec.decodeWireItems(new byte[0]).isEmpty()

        and: 'FetchBatchPayload wraps wire stream cleanly'
        def batch = new ReplPayloads.FetchBatchPayload(123L, 500L, 400L, false, true, streamBytes)
        def decodedBatch = ReplPayloads.FetchBatchPayload.decode(batch.encode())
        BinlogPayloadCodec.decodeWireItems(decodedBatch.recordBytes()).size() == items.size()
    }

    def 'test wire stream validation and malformed input rejection'() {
        when: 'WireRecordItem invalid args'
        new BinlogPayloadCodec.WireRecordItem(null, new byte[0])
        then:
        thrown(IllegalArgumentException)

        when:
        new BinlogPayloadCodec.WireRecordItem(SeqBinlogRecord.Type.FLUSH, null)
        then:
        thrown(IllegalArgumentException)

        when:
        new BinlogPayloadCodec.WireRecordItem(SeqBinlogRecord.Type.WAL_PUT, new byte[SeqBinlogRecord.MAX_PAYLOAD_LENGTH + 1])
        then:
        thrown(IllegalArgumentException)

        when: 'total wire stream size exceeds Integer.MAX_VALUE (reusing one 64 MiB array)'
        def maxPayloadItem = new BinlogPayloadCodec.WireRecordItem(SeqBinlogRecord.Type.WAL_PUT, new byte[SeqBinlogRecord.MAX_PAYLOAD_LENGTH])
        BinlogPayloadCodec.encodeWireItems(Collections.nCopies(34, maxPayloadItem))
        then:
        thrown(IllegalArgumentException)

        when:
        BinlogPayloadCodec.WireRecordItem.fromRecord(null)
        then:
        thrown(IllegalArgumentException)

        when: 'WireBigChunkItem invalid args'
        new BinlogPayloadCodec.WireBigChunkItem(1L, -1, 0L, 10, 0, new byte[1])
        then:
        thrown(IllegalArgumentException)

        when:
        new BinlogPayloadCodec.WireBigChunkItem(1L, 0, 0L, -1, 0, new byte[0])
        then:
        thrown(IllegalArgumentException)

        when:
        new BinlogPayloadCodec.WireBigChunkItem(1L, 0, 0L, 10, -1, new byte[1])
        then:
        thrown(IllegalArgumentException)

        when:
        new BinlogPayloadCodec.WireBigChunkItem(1L, 0, 0L, 10, 0, null)
        then:
        thrown(IllegalArgumentException)

        when: 'offset + bytes.length > totalLen'
        new BinlogPayloadCodec.WireBigChunkItem(1L, 0, 0L, 5, 3, new byte[3])
        then:
        thrown(IllegalArgumentException)

        when: 'WireBigChunkItem bytes exceed MAX_CHUNK_BYTES'
        def overMaxChunkLen = BinlogPayloadCodec.WireBigChunkItem.MAX_CHUNK_BYTES + 1
        new BinlogPayloadCodec.WireBigChunkItem(1L, 0, 0L, overMaxChunkLen, 0, new byte[overMaxChunkLen])
        then:
        thrown(IllegalArgumentException)

        when: 'encodeWireItem / encodeWireItems null validation'
        BinlogPayloadCodec.encodeWireItem(null)
        then:
        thrown(IllegalArgumentException)

        when:
        BinlogPayloadCodec.encodeWireItems(null)
        then:
        thrown(IllegalArgumentException)

        when:
        BinlogPayloadCodec.encodeWireItems([null])
        then:
        thrown(IllegalArgumentException)

        when:
        BinlogPayloadCodec.wireItemEncodedLength(null)
        then:
        thrown(IllegalArgumentException)

        when: 'decodeWireItems null'
        BinlogPayloadCodec.decodeWireItems(null)
        then:
        thrown(IllegalArgumentException)

        when: 'truncated header (< 5 bytes)'
        BinlogPayloadCodec.decodeWireItems(new byte[4])
        then:
        thrown(IllegalArgumentException)

        when: 'negative payload length in wire item'
        def negLen = ByteBuffer.allocate(5).putInt(-1).put(SeqBinlogRecord.Type.FLUSH.code).array()
        BinlogPayloadCodec.decodeWireItems(negLen)
        then:
        thrown(IllegalArgumentException)

        when: 'payload length exceeds remaining bytes'
        def overLen = ByteBuffer.allocate(6).putInt(10).put(SeqBinlogRecord.Type.WAL_PUT.code).put((byte) 1).array()
        BinlogPayloadCodec.decodeWireItems(overLen)
        then:
        thrown(IllegalArgumentException)

        when: 'payload length exceeds MAX_PAYLOAD_LENGTH'
        def hugeLen = ByteBuffer.allocate(5).putInt(SeqBinlogRecord.MAX_PAYLOAD_LENGTH + 1).put(SeqBinlogRecord.Type.WAL_PUT.code).array()
        BinlogPayloadCodec.decodeWireItems(hugeLen)
        then:
        thrown(IllegalArgumentException)

        when: 'unknown wire tag'
        def badTag = ByteBuffer.allocate(5).putInt(0).put((byte) 9).array()
        BinlogPayloadCodec.decodeWireItems(badTag)
        then:
        thrown(IllegalArgumentException)

        when: 'valid item followed by truncated second item'
        def validOne = BinlogPayloadCodec.encodeWireItem(new BinlogPayloadCodec.WireRecordItem(SeqBinlogRecord.Type.FLUSH, new byte[0]))
        def withTruncatedTail = Arrays.copyOf(validOne, validOne.length + 3)
        BinlogPayloadCodec.decodeWireItems(withTruncatedTail)
        then:
        thrown(IllegalArgumentException)

        when: 'corrupt WireBigChunkItem inner payload (null / truncated / trailing / negative chunkLen)'
        def validChunk = new BinlogPayloadCodec.WireBigChunkItem(1L, 0, 2L, 4, 0, [1, 2] as byte[]).encode()
        def negChunkLen = validChunk.clone()
        ByteBuffer.wrap(negChunkLen).position(28).putInt(-1)
        [null, new byte[0], Arrays.copyOf(validChunk, validChunk.length - 1), Arrays.copyOf(validChunk, validChunk.length + 1), negChunkLen].each { byte[] bad ->
            try {
                BinlogPayloadCodec.WireBigChunkItem.decode(bad)
                assert false
            } catch (IllegalArgumentException ignored) {
                // expected
            }
        }
        then:
        noExceptionThrown()
    }
}
