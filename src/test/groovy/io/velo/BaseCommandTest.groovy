package io.velo

import java.nio.ByteBuffer
import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLong

import com.github.luben.zstd.Zstd
import io.activej.config.Config
import io.activej.eventloop.Eventloop
import io.activej.net.socket.tcp.ITcpSocket
import org.apache.commons.io.FileUtils
import redis.clients.jedis.util.JedisClusterCRC16
import spock.lang.Specification

import io.velo.acl.AclUsers
import io.velo.acl.U
import io.velo.command.AGroup
import io.velo.decode.BigStringNoMemoryCopy
import io.velo.decode.Request
import io.velo.mock.InMemoryGetSet
import io.velo.persist.BigStringFileMissingException
import io.velo.persist.CannotReadException
import io.velo.persist.Consts
import io.velo.persist.KeyLoader
import io.velo.persist.LocalPersist
import io.velo.persist.LocalPersistTest
import io.velo.persist.Mock
import io.velo.persist.ReadonlyException
import io.velo.repl.cluster.MultiShard
import io.velo.reply.Reply
import io.velo.type.RedisList

class BaseCommandTest extends Specification {
    static class SubCommand extends BaseCommand {
        SubCommand(String cmd, byte[][] data, ITcpSocket socket) {
            super(cmd, data, socket)
        }

        @Override
        ArrayList<SlotWithKeyHash> parseSlots(String cmd, byte[][] data, int slotNumber) {
            ArrayList<SlotWithKeyHash> list = []
            list
        }

        @Override
        Reply handle() {
            return null
        }
    }

    final short slot = 0
    final int slotNumber = 1

    def 'test static methods'() {
        given:
        ConfForSlot.global = ConfForSlot.from(1_000_000)

        def k1 = 'key1'
        def s1 = BaseCommand.slot(k1, 1)
        println s1

        def k11 = 'key11'
        def s11 = BaseCommand.slot(k11, 2)

        def k2 = 'key2{x'
        def s2 = BaseCommand.slot(k2, 1)

        def k22 = 'key2}x'
        def s22 = BaseCommand.slot(k22, 1)

        def k3 = 'key3{x}'
        def s3 = BaseCommand.slot(k3, 1)

        def k33 = 'key3{x}'
        def s33 = BaseCommand.slot(k33, 2)

        def k4 = 'key4{x}'
        def s4 = BaseCommand.slot(k4.bytes, 1)

        def k5 = 'key5{xyz}'
        def s5 = BaseCommand.slot(k5.bytes, 1)

        def slot5 = BaseCommand.calcSlotByKeyHash(KeyHash.hash(k5.bytes), 1)
        def slot55 = BaseCommand.calcSlotByKeyHash(KeyHash.hash(k5.bytes), 2)

        expect:
        s1.slot() == 0
        s1.bucketIndex() < 65536
        s1.keyHash() != 0
        s3.slot() == s4.slot()

        when:
        ConfForGlobal.clusterEnabled = true
        ConfForGlobal.slotNumber = 16384
        then:
        BaseCommand.slot(k11.bytes, 16384).slot() == JedisClusterCRC16.getSlot(k11.bytes)

        when:
        def socket = SocketInspectorTest.mockTcpSocket()
        then:
        BaseCommand.getAuthU(socket).user == U.INIT_DEFAULT_U.user
        BaseCommand.getAuthU(socket).isOn() == U.INIT_DEFAULT_U.isOn()
        BaseCommand.getAuthU(socket).firstPassword.isNoPass() == U.INIT_DEFAULT_U.firstPassword.isNoPass()

        when:
        def veloUserData = new VeloUserDataInSocket()
        socket.userData = veloUserData
        veloUserData.authUser = 'test-user'
        AclUsers.instance.initForTest()
        then:
        BaseCommand.getAuthU(socket) == null

        when:
        def aGroup = new AGroup(null, null, socket)
        then:
        aGroup.getAuthU() == null

        cleanup:
        ConfForGlobal.clusterEnabled = false
        ConfForGlobal.slotNumber = 1
    }

    def 'test get auth U returns registry default user not static singleton'() {
        given:
        def aclUsers = AclUsers.instance
        aclUsers.initForTest()
        def socket = SocketInspectorTest.mockTcpSocket()

        when:
        def newUser = new U(U.DEFAULT_USER)
        newUser.on = true
        newUser.password = U.Password.plain('configured-password')
        aclUsers.replaceUsers([newUser])
        def u = BaseCommand.getAuthU(socket)

        then:
        u != U.INIT_DEFAULT_U
        u.checkPassword('configured-password')
    }

    def 'test get auth U returns null when the default user is missing instead of a fully privileged fallback'() {
        given:
        def aclUsers = AclUsers.instance
        aclUsers.initForTest()
        def socket = SocketInspectorTest.mockTcpSocket()

        when:
        // the default user is removed from the registry
        aclUsers.delete(U.DEFAULT_USER)
        aclUsers.get(U.DEFAULT_USER) == null
        def u = BaseCommand.getAuthU(socket)

        then: 'no silent fully privileged fallback'
        u == null

        cleanup:
        aclUsers.initForTest()
    }

    def 'test slot from raw key bytes keeps original bytes for hash'() {
        given:
        ConfForSlot.global = ConfForSlot.from(1_000_000)
        byte[] keyBytes = [(byte) 0xe4, (byte) 0xb8, (byte) 0xad, (byte) 0x00, (byte) 0xff] as byte[]

        when:
        def slotWithKeyHash = BaseCommand.slot(keyBytes, 16)

        then:
        slotWithKeyHash.keyHash() == KeyHash.hash(keyBytes)
    }

    def 'test key index'() {
        expect:
        BaseCommand.KeyIndexBegin1.isKeyBytes(1)
        BaseCommand.KeyIndexBegin1.isKeyBytes(2)

        BaseCommand.KeyIndexBegin1Step2.isKeyBytes(1)
        !BaseCommand.KeyIndexBegin1Step2.isKeyBytes(2)
        BaseCommand.KeyIndexBegin1Step2.isKeyBytes(3)
        !BaseCommand.KeyIndexBegin1Step2.isKeyBytes(4)

        BaseCommand.KeyIndexBegin2.isKeyBytes(2)
        BaseCommand.KeyIndexBegin2.isKeyBytes(3)
        !BaseCommand.KeyIndexBegin2.isKeyBytes(1)

        when:
        def data3 = new byte[3][0]
        data3[0] = 'get'.bytes
        data3[1] = 'key'.bytes
        data3[2] = 'key2'.bytes
        ArrayList<BaseCommand.SlotWithKeyHash> slotWithKeyHashList = []
        BaseCommand.addToSlotWithKeyHashList(slotWithKeyHashList, data3, slotNumber, BaseCommand.KeyIndexBegin1)
        then:
        slotWithKeyHashList.size() == 2
    }

    def 'test init'() {
        given:
        def data2 = new byte[2][0]
        data2[0] = 'get'.bytes
        data2[1] = 'key'.bytes
        def c = new SubCommand('get', data2, null)
        c.requestHandler = null
        c.crossRequestWorker = false
        c.slotWithKeyHashListParsed = null
        c.cmd = 'get'
        c.data = data2
        c.socket = null
        c.resetContext('get', data2, null, new Request(data2, false, false))

        expect:
        c.cmd == 'get'
        c.data == data2
        c.socket == null
        c.dataToLine() == 'get key'
        c.execute('test test') == null
        c.execute('set >key >value') == null
        c.execute('test test') { data ->
            data[0] = 'test'.bytes
        } == null

        when:
        def requestHandler = new RequestHandler((byte) 0, (byte) 1, (short) 1, null, Config.create())
        c.init(requestHandler, new Request(data2, false, false))
        // overwrite
        def aGroup = BaseCommand.mockAGroup()
        def aGroup2 = BaseCommand.mockAGroup()
        aGroup2.byPassGetSet = new InMemoryGetSet()
        c.from(aGroup)
        c.from(aGroup2)
        c.byPassGetSet = null
        c.snowFlake = null
        then:
        c.workerId == 0
        c.slotWorkers == 1
        c.slotNumber == 1
        c.slot('key3{x}').slot() == BaseCommand.slot('key3{x}', 1).slot()

        c.compressStats != null
        c.trainSampleListMaxSize == 100
        c.snowFlake == null
        c.trainSampleJob != null
        c.sampleToTrainList.size() == 0

        c.slotWithKeyHashListParsed.size() == 0
        !c.isCrossRequestWorker

        c.handle() == null
    }

    def 'test slot'() {
        given:
        ConfForGlobal.clusterEnabled = true
        ConfForGlobal.slotNumber = 1024

        println new BaseCommand.SlotWithKeyHash((short) 0, (short) 0, 0, 0L, 'key1')
        println new BaseCommand.SlotWithKeyHash((short) 0, 0, 0L, 'key1')
        println new BaseCommand.SlotWithKeyHash((short) 0, 0, 0L)

        expect:
        (0..<100).every {
            def keyBytes = ('key:' + it).bytes
            def slotWithKeyHash = BaseCommand.slot(keyBytes, ConfForGlobal.slotNumber)
            slotWithKeyHash.slot() == MultiShard.asInnerSlotByToClientSlot(JedisClusterCRC16.getSlot(keyBytes))
        }

        cleanup:
        ConfForGlobal.clusterEnabled = false
        ConfForGlobal.slotNumber = 1
    }

    def 'test get'() {
        given:
        def data2 = new byte[2][0]
        data2[0] = 'get'.bytes
        data2[1] = 'key'.bytes

        def c = new SubCommand('get', data2, null)
        def inMemoryGetSet = new InMemoryGetSet()

        def requestHandler = new RequestHandler((byte) 0, (byte) 1, (short) 1, null, Config.create())
        c.init(requestHandler, new Request(data2, false, false))

        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        when:
        def key = 'key'
        def sKey = BaseCommand.slot(key, slotNumber)
        c.byPassGetSet = inMemoryGetSet
        then:
        c.getExpireAt(sKey) == null
        c.getCv(sKey) == null

        when:
        def cv = Mock.prepareCompressedValueList(1)[0]
        cv.keyHash = sKey.keyHash()
        inMemoryGetSet.put(slot, 'key', sKey.bucketIndex(), cv)
        then:
        c.getExpireAt(sKey) == CompressedValue.NO_EXPIRE

        when:
        c.byPassGetSet = null
        then:
        c.getExpireAt(sKey) == null
        c.getCv(sKey) == null

        when:
        oneSlot.put(key, sKey.bucketIndex(), cv)
        then:
        c.getCv(sKey) != null
        c.getExpireAt(sKey) == CompressedValue.NO_EXPIRE

        when:
        oneSlot.canRead = false
        c.getCv(sKey)
        then:
        thrown(CannotReadException)

        when:
        oneSlot.canRead = true
        cv.expireAt = System.currentTimeMillis() - 1000
        oneSlot.put(key, sKey.bucketIndex(), cv)
        then:
        c.getCv(sKey) == null

        when:
        // reset no expire
        cv.expireAt = CompressedValue.NO_EXPIRE
        // begin test big string
        def bigStringKey = 'kerry-test-big-string-key'
        def sBigString = BaseCommand.slot(bigStringKey, slotNumber)
        def cvBigString = Mock.prepareCompressedValueList(1)[0]
        cvBigString.keyHash = sBigString.keyHash()
        cvBigString.dictSeqOrSpType = CompressedValue.SP_TYPE_BIG_STRING
        cvBigString.setCompressedDataAsBigString(1234L, CompressedValue.NULL_DICT_SEQ)
        oneSlot.put(bigStringKey, sBigString.bucketIndex(), cvBigString)
        c.getCv(sBigString)
        then:
        // big-string metadata in WAL but file not written yet
        thrown(BigStringFileMissingException)

        when:
        def bigStringBytes = ('aaaaabbbbbccccc' * 10).bytes
        oneSlot.bigStringFiles.writeBigStringBytes(1234L, sBigString.bucketIndex(), sBigString.keyHash(), bigStringBytes)
        then:
        c.getCv(sBigString).compressedData == bigStringBytes

        when: 'getCv(s, false) defers big-string file loading until getValueBytesByCv is called'
        oneSlot.bigStringFiles.clearLRUCache()
        def readCountBefore = oneSlot.bigStringFiles.readFileCountTotal
        def readBytesBefore = oneSlot.bigStringFiles.readByteLengthTotal
        def deferredCv = c.getCv(sBigString, false)
        def readCountAfterHeader = oneSlot.bigStringFiles.readFileCountTotal
        def readBytesAfterHeader = oneSlot.bigStringFiles.readByteLengthTotal
        def deferredValueBytes = c.getValueBytesByCv(deferredCv, sBigString)
        def readCountAfterBody = oneSlot.bigStringFiles.readFileCountTotal
        def readBytesAfterBody = oneSlot.bigStringFiles.readByteLengthTotal
        // loadBigStringBody is a no-op once hydrated
        c.loadBigStringBody(deferredCv, sBigString)
        then:
        deferredCv != null
        deferredValueBytes == bigStringBytes
        readCountAfterHeader == readCountBefore
        readBytesAfterHeader == readBytesBefore
        readCountAfterBody == readCountBefore + 1
        readBytesAfterBody == readBytesBefore + bigStringBytes.length
        oneSlot.bigStringFiles.readFileCountTotal == readCountAfterBody

        when:
        // simulate external file deletion - data corruption scenario
        def bigStringFile = new File(oneSlot.bigStringFiles.bigStringDir,
                sBigString.bucketIndex() + "/" + 1234L + "_" + sBigString.keyHash())
        bigStringFile.delete()
        oneSlot.bigStringFiles.clearLRUCache()
        c.getCv(sBigString)
        then:
        thrown(BigStringFileMissingException)

        when:
        def cvNumber = new CompressedValue()
        cvNumber.dictSeqOrSpType = CompressedValue.SP_TYPE_NUM_INT
        def intBytes = new byte[4]
        ByteBuffer.wrap(intBytes).putInt(1234)
        cvNumber.compressedData = intBytes
        cvNumber.keyHash = sKey.keyHash()
        def valueBytes = c.getValueBytesByCv(cvNumber)
        then:
        valueBytes == '1234'.bytes

        when:
        def cvString = new CompressedValue()
        cvString.dictSeqOrSpType = CompressedValue.SP_TYPE_SHORT_STRING
        cvString.compressedData = 'hello'.bytes
        valueBytes = c.getValueBytesByCv(cvString)
        then:
        valueBytes == 'hello'.bytes

        when:
        def longStringBytes = ('aaaaabbbbbccccc' * 10).bytes
        def cr = CompressedValue.compress(longStringBytes, Dict.SELF_ZSTD_DICT)
        def cvCompressed = new CompressedValue()
        cvCompressed.keyHash = sKey.keyHash()
        cvCompressed.dictSeqOrSpType = Dict.SELF_ZSTD_DICT_SEQ
        cvCompressed.compressedData = cr.data()
        valueBytes = c.getValueBytesByCv(cvCompressed)
        then:
        valueBytes.length == longStringBytes.length

        when:
        c.byPassGetSet = inMemoryGetSet
        inMemoryGetSet.put(slot, 'key', sKey.bucketIndex(), cv)
        valueBytes = c.get(sKey)
        then:
        valueBytes.length == cv.compressedLength

        when:
        valueBytes = c.get(sKey)
        then:
        valueBytes.length == cv.compressedLength
        c.get(BaseCommand.slot('not-exist-key', slotNumber)) == null

        when:
        c.byPassGetSet = inMemoryGetSet
        def keyForTypeList = 'key-list'
        def sKeyForTypeList = BaseCommand.slot(keyForTypeList, slotNumber)
        def cvForTypeList = new CompressedValue()
        cvForTypeList.dictSeqOrSpType = CompressedValue.SP_TYPE_LIST
        cvForTypeList.compressedData = new RedisList().encode()
        cvForTypeList.keyHash = sKeyForTypeList.keyHash()
        inMemoryGetSet.put(slot, keyForTypeList, sKeyForTypeList.bucketIndex(), cvForTypeList)
        boolean exception = false
        try {
            c.get(sKeyForTypeList, true)
        } catch (TypeMismatchException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        cvForTypeList.dictSeqOrSpType = 0
        inMemoryGetSet.put(slot, keyForTypeList, sKeyForTypeList.bucketIndex(), cvForTypeList)
        then:
        c.get(sKeyForTypeList, true) != null
        c.get(sKeyForTypeList, true, 0) != null

        when:
        exception = false
        try {
            c.get(sKeyForTypeList, true, CompressedValue.SP_TYPE_HASH, CompressedValue.SP_TYPE_SET)
        } catch (TypeMismatchException e) {
            println e.message
            exception = true
        }
        then:
        exception

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test get cv sp type only'() {
        given:
        def data2 = new byte[2][0]
        data2[0] = 'get'.bytes
        data2[1] = 'key'.bytes

        def c = new SubCommand('get', data2, null)
        def inMemoryGetSet = new InMemoryGetSet()

        def requestHandler = new RequestHandler((byte) 0, (byte) 1, (short) 1, null, Config.create())
        c.init(requestHandler, new Request(data2, false, false))

        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        when:
        def key = 'key'
        def sKey = BaseCommand.slot(key, slotNumber)
        c.byPassGetSet = inMemoryGetSet
        then:
        // missing key
        c.getCvSpTypeOnly(sKey) == null

        when:
        def cv = Mock.prepareCompressedValueList(1)[0]
        cv.keyHash = sKey.keyHash()
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_HASH
        inMemoryGetSet.put(slot, key, sKey.bucketIndex(), cv)
        then:
        // the decoded cv branch
        c.getCvSpTypeOnly(sKey) == CompressedValue.SP_TYPE_HASH

        when:
        cv.expireAt = System.currentTimeMillis() - 1000
        inMemoryGetSet.put(slot, key, sKey.bucketIndex(), cv)
        then:
        // an expired cv answers null
        c.getCvSpTypeOnly(sKey) == null

        when:
        c.byPassGetSet = null
        cv.expireAt = CompressedValue.NO_EXPIRE
        oneSlot.put(key, sKey.bucketIndex(), cv)
        then:
        // the production branch reads the marker from the wal encoded bytes, no payload copy
        c.getCvSpTypeOnly(sKey) == CompressedValue.SP_TYPE_HASH

        when:
        oneSlot.canRead = false
        c.getCvSpTypeOnly(sKey)
        then:
        thrown(CannotReadException)

        when:
        oneSlot.canRead = true
        then:
        c.getCvSpTypeOnly(sKey) == CompressedValue.SP_TYPE_HASH

        when:
        // begin test big string
        def bigStringKey = 'kerry-test-big-string-key-type-only'
        def sBigString = BaseCommand.slot(bigStringKey, slotNumber)
        def cvBigString = Mock.prepareCompressedValueList(1)[0]
        cvBigString.keyHash = sBigString.keyHash()
        cvBigString.dictSeqOrSpType = CompressedValue.SP_TYPE_BIG_STRING
        cvBigString.setCompressedDataAsBigString(1235L, CompressedValue.NULL_DICT_SEQ)
        oneSlot.put(bigStringKey, sBigString.bucketIndex(), cvBigString)
        then:
        // the marker is answered without loading the big string file, getCv would throw here
        c.getCvSpTypeOnly(sBigString) == CompressedValue.SP_TYPE_BIG_STRING

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test set'() {
        given:
        def snowFlake = new SnowFlake(1, 1)

        def data3 = new byte[3][0]
        data3[0] = 'set'.bytes
        data3[1] = 'key'.bytes
        data3[2] = 'value'.bytes

        def c = new SubCommand('set', data3, null)
        def inMemoryGetSet = new InMemoryGetSet()

        def requestHandler = new RequestHandler((byte) 0, (byte) 1, (short) 1, snowFlake, Config.create())
        c.init(requestHandler, new Request(data3, false, false))

        when:
        def key = 'key'
        def sKey = BaseCommand.slot(key, slotNumber)
        c.byPassGetSet = inMemoryGetSet
        c.setNumber((short) 1, sKey)
        then:
        c.get(sKey).length == 1

        when:
        c.setNumber(Byte.valueOf((byte) 127), sKey, CompressedValue.NO_EXPIRE)
        then:
        c.get(sKey).length == 3

        when:
        c.setNumber((short) 200, sKey, CompressedValue.NO_EXPIRE)
        then:
        c.get(sKey).length == 3

        when:
        c.setNumber((short) -200, sKey, CompressedValue.NO_EXPIRE)
        then:
        c.get(sKey).length == 4

        when:
        c.setNumber((int) 1, sKey, CompressedValue.NO_EXPIRE)
        then:
        c.get(sKey).length == 1

        when:
        c.setNumber((int) -200, sKey, CompressedValue.NO_EXPIRE)
        then:
        c.get(sKey).length == 4

        when:
        c.setNumber((int) 65536, sKey, CompressedValue.NO_EXPIRE)
        then:
        c.get(sKey).length == 5

        when:
        c.setNumber((int) -65537, sKey, CompressedValue.NO_EXPIRE)
        then:
        c.get(sKey).length == 6

        when:
        c.setNumber((long) 1, sKey, CompressedValue.NO_EXPIRE)
        then:
        c.get(sKey).length == 1

        when:
        c.setNumber((long) -200, sKey, CompressedValue.NO_EXPIRE)
        then:
        c.get(sKey).length == 4

        when:
        c.setNumber((long) 65536, sKey, CompressedValue.NO_EXPIRE)
        then:
        c.get(sKey).length == 5

        when:
        c.setNumber((long) -65537, sKey, CompressedValue.NO_EXPIRE)
        then:
        c.get(sKey).length == 6

        when:
        c.setNumber((long) (1L + Integer.MAX_VALUE), sKey, CompressedValue.NO_EXPIRE)
        then:
        c.get(sKey).length == 10

        when:
        c.setNumber((long) (-1L + Integer.MIN_VALUE), sKey, CompressedValue.NO_EXPIRE)
        then:
        c.get(sKey).length == 11

        when:
        c.setNumber((double) 0.99, sKey, CompressedValue.NO_EXPIRE)
        then:
        c.get(sKey).length == 4

        when:
        boolean exception = false
        try {
            c.setNumber((float) 0.99, sKey, CompressedValue.NO_EXPIRE)
        } catch (IllegalArgumentException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)
        def value = 'value'
        c.set(key, value.bytes)
        then:
        c.get(sKey).length == 5

        when:
        c.byPassGetSet = null
        c.set(key, value.bytes)
        then:
        c.get(sKey).length == 5

        when:
        c.byPassGetSet = inMemoryGetSet
        c.set(value.bytes, sKey)
        then:
        c.get(sKey).length == 5

        when:
        c.byPassGetSet = null
        c.set(value.bytes, sKey)
        then:
        c.get(sKey).length == 5

        when:
        c.byPassGetSet = inMemoryGetSet
        c.set(value.bytes, sKey, CompressedValue.SP_TYPE_SHORT_STRING)
        then:
        c.get(sKey).length == 5

        when:
        c.byPassGetSet = null
        c.set(value.bytes, sKey, CompressedValue.SP_TYPE_SHORT_STRING)
        then:
        c.get(sKey).length == 5

        when:
        c.byPassGetSet = inMemoryGetSet
        def cv = new CompressedValue()
        cv.compressedData = value.bytes
        cv.keyHash = sKey.keyHash()
        cv.expireAt = CompressedValue.NO_EXPIRE
        c.setCv(cv, sKey)
        then:
        // cv seq is new after set
        inMemoryGetSet.getBuf(slot, key, sKey.bucketIndex(), sKey.keyHash()).cv().encodedLength() == cv.encodedLength()

        when:
        c.byPassGetSet = null
        c.setCv(cv, sKey)
        then:
        inMemoryGetSet.getBuf(slot, key, sKey.bucketIndex(), sKey.keyHash()).cv().encodedLength() == cv.encodedLength()

        when:
        def longValueBytes = ('aaaaabbbbbccccc' * 20).bytes
        c.byPassGetSet = inMemoryGetSet
        cv.dictSeqOrSpType = Dict.SELF_ZSTD_DICT_SEQ
        cv.compressedData = Zstd.compress(longValueBytes, 3)
        c.setCv(cv, sKey)
        then:
        inMemoryGetSet.getBuf(slot, key, sKey.bucketIndex(), sKey.keyHash()).cv().compressedLength == cv.compressedLength

        when:
        c.byPassGetSet = null
        c.setCv(cv, sKey)
        then:
        inMemoryGetSet.getBuf(slot, key, sKey.bucketIndex(), sKey.keyHash()).cv().compressedLength == cv.compressedLength

        when:
        c.byPassGetSet = inMemoryGetSet
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_NUM_INT
        def intBytes = new byte[4]
        ByteBuffer.wrap(intBytes).putInt(1)
        cv.compressedData = intBytes
        c.setCv(cv, sKey)
        then:
        inMemoryGetSet.getBuf(slot, key, sKey.bucketIndex(), sKey.keyHash()).cv().numberValue() == 1

        when:
        c.byPassGetSet = null
        c.setCv(cv, sKey)
        then:
        inMemoryGetSet.getBuf(slot, key, sKey.bucketIndex(), sKey.keyHash()).cv().numberValue() == 1

        when:
        c.byPassGetSet = inMemoryGetSet
        c.set('1234'.bytes, sKey, 0, CompressedValue.NO_EXPIRE)
        then:
        inMemoryGetSet.getBuf(slot, key, sKey.bucketIndex(), sKey.keyHash()).cv().numberValue() == 1234

        when:
        c.byPassGetSet = null
        c.set('1234'.bytes, sKey, 0, CompressedValue.NO_EXPIRE)
        then:
        inMemoryGetSet.getBuf(slot, key, sKey.bucketIndex(), sKey.keyHash()).cv().numberValue() == 1234

        when:
        c.byPassGetSet = inMemoryGetSet
        c.set('0.99'.bytes, sKey, 0, CompressedValue.NO_EXPIRE)
        then:
        inMemoryGetSet.getBuf(slot, key, sKey.bucketIndex(), sKey.keyHash()).cv().numberValue() == 0.99

        when:
        c.byPassGetSet = null
        c.set('0.99'.bytes, sKey, 0, CompressedValue.NO_EXPIRE)
        then:
        inMemoryGetSet.getBuf(slot, key, sKey.bucketIndex(), sKey.keyHash()).cv().numberValue() == 0.99

        when:
        c.byPassGetSet = inMemoryGetSet
        c.set(intBytes, sKey, CompressedValue.SP_TYPE_NUM_INT, CompressedValue.NO_EXPIRE)
        then:
        inMemoryGetSet.getBuf(slot, key, sKey.bucketIndex(), sKey.keyHash()).cv().numberValue() == 1

        when:
        c.byPassGetSet = null
        c.set(intBytes, sKey, CompressedValue.SP_TYPE_NUM_INT, CompressedValue.NO_EXPIRE)
        then:
        inMemoryGetSet.getBuf(slot, key, sKey.bucketIndex(), sKey.keyHash()).cv().numberValue() == 1

        when:
        ConfForGlobal.isValueSetUseCompression = false
        c.byPassGetSet = inMemoryGetSet
        c.set(longValueBytes, sKey, 0, CompressedValue.NO_EXPIRE)
        then:
        inMemoryGetSet.getBuf(slot, key, sKey.bucketIndex(), sKey.keyHash()).cv().compressedLength == longValueBytes.length

        when:
        c.byPassGetSet = null
        c.set(longValueBytes, sKey, 0, CompressedValue.NO_EXPIRE)
        then:
        inMemoryGetSet.getBuf(slot, key, sKey.bucketIndex(), sKey.keyHash()).cv().compressedLength == longValueBytes.length

        when:
        ConfForGlobal.isValueSetUseCompression = true
        c.byPassGetSet = inMemoryGetSet
        c.set(longValueBytes, sKey, 0, CompressedValue.NO_EXPIRE)
        then:
        inMemoryGetSet.getBuf(slot, key, sKey.bucketIndex(), sKey.keyHash()).cv().compressedLength < longValueBytes.length
        c.remove(sKey)

        when:
        c.byPassGetSet = null
        c.set(longValueBytes, sKey, 0, CompressedValue.NO_EXPIRE)
        then:
        c.getCv(sKey).compressedLength < longValueBytes.length
        c.remove(sKey)

        when:
        c.byPassGetSet = inMemoryGetSet
        c.set('1234'.bytes, sKey, 0, CompressedValue.NO_EXPIRE)
        then:
        c.exists(sKey)
        !c.exists(c.slot('no-exist-key', slotNumber))

        when:
        c.removeDelay(sKey)
        then:
        inMemoryGetSet.getBuf(slot, key, sKey.bucketIndex(), sKey.keyHash()) == null

        when:
        c.byPassGetSet = null
        c.set('1234'.bytes, sKey, 0, CompressedValue.NO_EXPIRE)
        then:
        c.exists(sKey)

        when:
        oneSlot.canRead = false
        c.exists(sKey)
        then:
        thrown(CannotReadException)

        when:
        oneSlot.canRead = true
        c.removeDelay(sKey)
        then:
        c.getCv(sKey) == null
        !c.exists(sKey)

        when:
        oneSlot.readonly = true
        c.remove(sKey)
        then:
        thrown(ReadonlyException)

        when:
        c.removeDelay(sKey)
        then:
        thrown(ReadonlyException)

        when:
        c.putToOneSlot(slot, sKey, cv)
        then:
        thrown(ReadonlyException)

        when:
        oneSlot.setReadonly(false)
        LocalPersist.instance.roleTransitionWriteFenced = true
        c.putToOneSlot(slot, sKey, cv)
        then:
        thrown(ReadonlyException)

        when: 'replication apply bypasses the node transition fence'
        c.putToOneSlot(slot, sKey, cv, true)
        then:
        noExceptionThrown()

        when:
        LocalPersist.instance.roleTransitionWriteFenced = false
        // big string
        c.bigStringNoMemoryCopy = new BigStringNoMemoryCopy()
        c.bigStringNoMemoryCopy.offset = 1000
        c.bigStringNoMemoryCopy.length = 1000
        def bigValueBytes = ('x' * 10000).bytes
        c.set(bigValueBytes, sKey, 0, System.currentTimeMillis() + 1000)
        then:
        def fileIdList = oneSlot.bigStringFiles.getBigStringFileIdList(sKey.bucketIndex())
        fileIdList.size() > 0
        fileIdList.first().uuid() != sKey.keyHash()

        when:
        ConfForGlobal.bigStringNoCompressMinSize = 500
        c.set(bigValueBytes, sKey, 0, System.currentTimeMillis() + 1000)
        then:
        oneSlot.bigStringFiles.getBigStringFileIdList(sKey.bucketIndex()).size() > 0

        cleanup:
        ConfForGlobal.bigStringNoCompressMinSize = 1024 * 256
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test compress stats total input length and raw count tracked for big string non compression'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)
        oneSlot.setReadonly(false)

        // Force non-compression path: bigStringNoMemoryCopy.length > bigStringNoCompressMinSize
        ConfForGlobal.bigStringNoCompressMinSize = 10

        def snowFlake = new SnowFlake(1, 1)
        def data3 = new byte[3][0]
        data3[0] = 'set'.bytes
        data3[1] = 'key-bs-nc'.bytes
        data3[2] = ('x' * 100).bytes

        def c = new SubCommand('set', data3, null)
        def requestHandler = new RequestHandler((byte) 0, (byte) 1, (short) 1, snowFlake, Config.create())
        c.init(requestHandler, new Request(data3, false, false))
        c.byPassGetSet = null

        def key = 'key-bs-nc'
        def sKey = BaseCommand.slot(key, slotNumber)

        when:
        c.bigStringNoMemoryCopy = new BigStringNoMemoryCopy()
        c.bigStringNoMemoryCopy.offset = 0
        c.bigStringNoMemoryCopy.length = 100
        def bigValueBytes = ('x' * 100).bytes
        c.set(bigValueBytes, sKey, 0, CompressedValue.NO_EXPIRE)

        then:
        // Bug 6: totalInputLength and rawCount should be tracked
        c.compressStats.totalInputLength() == 100
        c.compressStats.rawCount() == 1

        cleanup:
        ConfForGlobal.bigStringNoCompressMinSize = 1024 * 256
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test compress stats total input length not double counted for numeric set'() {
        given:
        def snowFlake = new SnowFlake(1, 1)

        def data3 = new byte[3][0]
        data3[0] = 'set'.bytes
        data3[1] = 'key-num'.bytes
        data3[2] = '12345'.bytes

        def c = new SubCommand('set', data3, null)
        def inMemoryGetSet = new InMemoryGetSet()
        def requestHandler = new RequestHandler((byte) 0, (byte) 1, (short) 1, snowFlake, Config.create())
        c.init(requestHandler, new Request(data3, false, false))
        c.byPassGetSet = inMemoryGetSet

        def key = 'key-num'
        def sKey = BaseCommand.slot(key, slotNumber)

        when:
        def beforeTotalInputLength = c.compressStats.totalInputLength()
        // 12345 as long → fits in short (SP_TYPE_NUM_SHORT, 2 bytes)
        c.set('12345'.bytes, sKey, 0, CompressedValue.NO_EXPIRE)
        def afterTotalInputLength = c.compressStats.totalInputLength()

        then:
        // Bug 5: totalInputLength should increment exactly once for the stored form.
        // '12345' stores as SP_TYPE_NUM_SHORT (2 bytes), not the original 5-byte string.
        afterTotalInputLength - beforeTotalInputLength == 2
    }

    def 'test compress stats total input length not double counted for non numeric set'() {
        given:
        def snowFlake = new SnowFlake(1, 1)

        def data3 = new byte[3][0]
        data3[0] = 'set'.bytes
        data3[1] = 'key-str'.bytes
        data3[2] = 'hello'.bytes

        def c = new SubCommand('set', data3, null)
        def inMemoryGetSet = new InMemoryGetSet()
        def requestHandler = new RequestHandler((byte) 0, (byte) 1, (short) 1, snowFlake, Config.create())
        c.init(requestHandler, new Request(data3, false, false))
        c.byPassGetSet = inMemoryGetSet

        def key = 'key-str'
        def sKey = BaseCommand.slot(key, slotNumber)

        when:
        def beforeTotalInputLength = c.compressStats.totalInputLength()
        c.set('hello'.bytes, sKey, 0, CompressedValue.NO_EXPIRE)
        def afterTotalInputLength = c.compressStats.totalInputLength()

        then:
        // Non-numeric value: totalInputLength should increment by the value length (5).
        afterTotalInputLength - beforeTotalInputLength == 5
    }

    def 'test compress stats raw count incremented when training is disabled'() {
        given:
        // Bug 3: stats should not be gated behind training flag
        ConfForGlobal.isOnDynTrainDictForCompression = false

        def snowFlake = new SnowFlake(1, 1)
        def data3 = new byte[3][0]
        data3[0] = 'set'.bytes
        data3[1] = 'key-dt'.bytes
        data3[2] = 'hello'.bytes

        def c = new SubCommand('set', data3, null)
        def inMemoryGetSet = new InMemoryGetSet()
        def requestHandler = new RequestHandler((byte) 0, (byte) 1, (short) 1, snowFlake, Config.create())
        c.init(requestHandler, new Request(data3, false, false))
        c.byPassGetSet = inMemoryGetSet

        def key = 'key-dt'
        def sKey = BaseCommand.slot(key, slotNumber)

        when:
        c.set('hello'.bytes, sKey, 0, CompressedValue.NO_EXPIRE)

        then:
        // With training disabled, rawCount should still increment.
        c.compressStats.rawCount() == 1

        cleanup:
        ConfForGlobal.isOnDynTrainDictForCompression = true
    }

    def 'test compress stats compressed total length not polluted by uncompressed values'() {
        given:
        def snowFlake = new SnowFlake(1, 1)
        def data3 = new byte[3][0]
        data3[0] = 'set'.bytes
        data3[1] = 'key-ct'.bytes
        data3[2] = 'short'.bytes

        def c = new SubCommand('set', data3, null)
        def inMemoryGetSet = new InMemoryGetSet()
        def requestHandler = new RequestHandler((byte) 0, (byte) 1, (short) 1, snowFlake, Config.create())
        c.init(requestHandler, new Request(data3, false, false))
        c.byPassGetSet = inMemoryGetSet

        def key = 'key-ct'
        def sKey = BaseCommand.slot(key, slotNumber)

        when:
        def before = c.compressStats.compressedTotalLength()
        // 'short' (5 bytes < TO_COMPRESS_MIN_DATA_LENGTH=64) — no compression
        c.set('short'.bytes, sKey, 0, CompressedValue.NO_EXPIRE)
        def after = c.compressStats.compressedTotalLength()

        then:
        // Bug 1: compressedTotalLength should NOT include uncompressed data.
        after == before
    }

    def 'test compress stats raw count not incremented for compressed values'() {
        given:
        def snowFlake = new SnowFlake(1, 1)
        // Must be >= TO_COMPRESS_USE_SELF_DICT_MIN_DATA_LENGTH (256) to use SELF_ZSTD_DICT
        def compressibleValue = ('a' * 300).bytes

        def data3 = new byte[3][0]
        data3[0] = 'set'.bytes
        data3[1] = 'key-cc'.bytes
        data3[2] = compressibleValue

        def c = new SubCommand('set', data3, null)
        def inMemoryGetSet = new InMemoryGetSet()
        def requestHandler = new RequestHandler((byte) 0, (byte) 1, (short) 1, snowFlake, Config.create())
        c.init(requestHandler, new Request(data3, false, false))
        c.byPassGetSet = inMemoryGetSet

        def key = 'key-cc'
        def sKey = BaseCommand.slot(key, slotNumber)

        when:
        c.set(compressibleValue, sKey, 0, CompressedValue.NO_EXPIRE)

        then:
        // rawCount tracks non-compressed values only; should stay 0 for compressed values.
        c.compressStats.rawCount() == 0
        c.compressStats.compressedCount() == 1
    }

    def 'test regular dict without init ctx fails with NPE'() {
        given:
        // A regular Dict that never had initCtx() called — should fail loudly.
        // The owner is bound first so the failure is the missing ctx arrays, not the ownership check.
        ShardOwner.bindOnWorkerThread(new ShardOwner(0, null))
        def dict = new Dict()
        dict.dictBytes = new byte[128]
        def data = ('a' * 100).bytes
        def compressed = new byte[(int) com.github.luben.zstd.Zstd.compressBound(data.length)]

        when:
        dict.compressByteArray(compressed, 0, data, 0, data.length)

        then:
        thrown(NullPointerException)

        cleanup:
        ShardOwner.unbindForTest()
    }

    def 'test SELF_ZSTD_DICT compress byte array safe to call directly'() {
        given:
        // Bug 4: SELF_ZSTD_DICT has a 1-byte dummy dict; direct compress calls could fail.
        // After fix, direct calls should use plain Zstd (no dict).
        def data = ('a' * 100).bytes
        def compressed = new byte[(int) com.github.luben.zstd.Zstd.compressBound(data.length)]

        when:
        // Direct compressByteArray on SELF_ZSTD_DICT
        int n = Dict.SELF_ZSTD_DICT.compressByteArray(compressed, 0, data, 0, data.length)

        then:
        n > 0
    }

    def 'test train dict'() {
        given:
        def snowFlake = new SnowFlake(1, 1)

        def data3 = new byte[3][0]
        data3[0] = 'set'.bytes
        data3[1] = 'key'.bytes
        data3[2] = 'value'.bytes

        def c = new SubCommand('set', data3, null)
        def inMemoryGetSet = new InMemoryGetSet()

        def requestHandler = new RequestHandler((byte) 0, (byte) 1, (short) 1, snowFlake, Config.create())
        c.init(requestHandler, new Request(data3, false, false))

        and:
        FileUtils.forceMkdir(Consts.testDir)
        ShardOwner.bindOnWorkerThread(new ShardOwner(0, null))
        def dictMap = DictMap.instance
        dictMap.initDictMap(Consts.testDir)
        if (dictMap.dictSize() != 0) {
            dictMap.clearAll()
        }

        expect:
        c.handleTrainSampleResult(null) == null

        when:
        def trainSampleResult = new TrainSampleJob.TrainSampleResult(new HashMap<String, Dict>(), new ArrayList<Long>())
        c.handleTrainSampleResult(trainSampleResult)
        then:
        dictMap.dictSize() == 0

        when:
        ConfForGlobal.isOnDynTrainDictForCompression = true
        c.byPassGetSet = inMemoryGetSet
        def longValueBytes = ('aaaaabbbbbccccc' * 10).bytes
        List<String> keyList = []
        1001.times {
            def key = 'key:' + it.toString().padLeft(12, '0')
            keyList << key
            c.set(key, longValueBytes)
        }
        then:
        dictMap.dictSize() == 1
        dictMap.getDict('key:') != null

        when:
        def firstKey = keyList[0]
        def sFirstKey = BaseCommand.slot(firstKey.bytes, slotNumber)
        // use trained dict
        c.set(longValueBytes, sFirstKey)
        def cvGet = inMemoryGetSet.getBuf(slot, firstKey, sFirstKey.bucketIndex(), sFirstKey.keyHash()).cv()
        then:
        c.getValueBytesByCv(cvGet).length == longValueBytes.length

        when:
        def trainedDict = dictMap.getDict('key:')
        dictMap.clearAll()
        boolean exception = false
        try {
            c.getValueBytesByCv(cvGet)
        } catch (DictMissingException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        c.set(firstKey, longValueBytes)
        cvGet = inMemoryGetSet.getBuf(slot, firstKey, sFirstKey.bucketIndex(), sFirstKey.keyHash()).cv()
        then:
        cvGet.dictSeqOrSpType == CompressedValue.NULL_DICT_SEQ
        c.getValueBytesByCv(cvGet).length == longValueBytes.length

        cleanup:
        dictMap.cleanUp()
        Consts.testDir.deleteDir()
    }

    def 'test key analysis'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.startIndexHandlerPool()
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())

        and:
        def sKey = BaseCommand.slot('a'.bytes, (short) 1)
        def c = new SubCommand('set', null, null)
        c.from(BaseCommand.mockAGroup())

        when:
        c.set('a'.bytes, sKey)
        // use a real compressed frame so getUncompressedLength succeeds —
        // the key-analysis path is only invoked for compressed values, but
        // a corrupt frame would now correctly throw IllegalStateException
        // instead of silently feeding a negative length into the handler
        def rawBytes = ('key-analysis-value-' * 10).bytes
        def cr = CompressedValue.compress(rawBytes, null)
        // repetitive ASCII is highly compressible, but assert explicitly so
        // a future change to the test data that breaks compressibility fails
        // here instead of silently feeding raw bytes (not a zstd frame) into
        // the key-analysis path
        assert cr.isCompressed()
        def cv = Mock.prepareCompressedValueList(1)[0]
        cv.compressedData = cr.data()
        cv.dictSeqOrSpType = Dict.SELF_ZSTD_DICT_SEQ
        c.setCv(cv, sKey)
        c.remove(sKey)
        c.removeDelay(sKey)
        Thread.sleep(1000)
        then:
        1 == 1

        cleanup:
        localPersist.cleanUp()
    }

    def 'test data to line quotes spaces and special chars'() {
        given:
        def data = new byte[4][0]
        data[0] = 'acl'.bytes
        data[1] = 'setuser'.bytes
        data[2] = 'test'.bytes
        data[3] = '>my secret'.bytes
        def c = new SubCommand('acl', data, null)
        c.requestHandler = null

        when:
        def line = c.dataToLine()
        then:
        line == 'acl setuser test ">my secret"'

        when:
        data = new byte[4][0]
        data[0] = 'acl'.bytes
        data[1] = 'setuser'.bytes
        data[2] = 'test'.bytes
        data[3] = '>my"pass'.bytes
        c.data = data
        line = c.dataToLine()
        then:
        line == 'acl setuser test ">my\\"pass"'

        when:
        data = new byte[4][0]
        data[0] = 'acl'.bytes
        data[1] = 'setuser'.bytes
        data[2] = 'test'.bytes
        data[3] = '>my\\pass'.bytes
        c.data = data
        line = c.dataToLine()
        then:
        line == 'acl setuser test ">my\\\\pass"'
    }

    def 'test execute handles quoted strings via parse line'() {
        given:
        def data = new byte[2][0]
        data[0] = 'get'.bytes
        data[1] = 'key'.bytes
        def c = new SubCommand('get', data, null)
        c.requestHandler = null
        c.crossRequestWorker = false
        c.slotWithKeyHashListParsed = null
        c.socket = null

        when:
        def reply = c.execute('acl setuser test ">my secret"')
        then:
        reply == null

        when:
        reply = c.execute('acl setuser test ">my\\"pass"')
        then:
        reply == null

        when:
        reply = c.execute('acl "setuser" test >nospace')
        then:
        reply == null
    }

    def 'test get short type'() {
        given:
        def data2 = new byte[2][0]
        data2[0] = 'get'.bytes
        data2[1] = 'key'.bytes

        def c = new SubCommand('get', data2, null)
        def inMemoryGetSet = new InMemoryGetSet()

        def requestHandler = new RequestHandler((byte) 0, (byte) 1, (short) 1, null, Config.create())
        c.init(requestHandler, new Request(data2, false, false))

        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        def key = 'short-type-key'
        def sKey = BaseCommand.slot(key, slotNumber)
        c.byPassGetSet = inMemoryGetSet

        when: 'the key does not exist'
        then:
        c.getShortType(sKey) == -1

        when: 'the key holds a value'
        def cv = Mock.prepareCompressedValueList(1)[0]
        cv.keyHash = sKey.keyHash()
        inMemoryGetSet.put(slot, key, sKey.bucketIndex(), cv)
        then:
        c.getShortType(sKey) == KeyLoader.typeAsByteString

        when: 'the key is read from the slot'
        c.byPassGetSet = null
        oneSlot.put(key, sKey.bucketIndex(), cv)
        then:
        c.getShortType(sKey) == KeyLoader.typeAsByteString

        cleanup:
        localPersist.cleanUp()
    }

    def 'test run on socket reactor inline same reactor and cross reactor'() {
        given:
        def inlineCmd = new SubCommand('ping', null, null)
        def callerThreadId = Thread.currentThread().threadId()

        when: 'inline when socket is null'
        def inlineThreadId = new AtomicLong(-1L)
        inlineCmd.runOnSocketReactor {
            inlineThreadId.set(Thread.currentThread().threadId())
        }
        then:
        inlineThreadId.get() == callerThreadId

        when: 'cross-reactor marshalling executes on socket eventloop thread'
        def loop = Eventloop.builder().withIdleInterval(Duration.ofMillis(20)).build()
        loop.keepAlive(true)
        def started = new CountDownLatch(1)
        def loopThread = Thread.start {
            started.countDown()
            loop.run()
        }
        assert started.await(2, TimeUnit.SECONDS)
        def ready = new CountDownLatch(1)
        loop.execute { ready.countDown() }
        assert ready.await(2, TimeUnit.SECONDS)
        def socket = SocketInspectorTest.mockTcpSocket(loop, 46500)
        def crossCmd = new SubCommand('ping', null, socket)

        def ranThreadId = new AtomicLong(-1L)
        def runLatch = new CountDownLatch(1)
        crossCmd.runOnSocketReactor {
            ranThreadId.set(Thread.currentThread().threadId())
            runLatch.countDown()
        }
        assert runLatch.await(2, TimeUnit.SECONDS)

        def sameReactorRanInline = new AtomicLong(-1L)
        def sameReactorOrder = []
        def sameReactorLatch = new CountDownLatch(1)
        loop.execute {
            crossCmd.runOnSocketReactor {
                sameReactorRanInline.set(Thread.currentThread().threadId())
                sameReactorOrder << 'inline'
            }
            sameReactorOrder << 'after'
            sameReactorLatch.countDown()
        }
        assert sameReactorLatch.await(2, TimeUnit.SECONDS)

        then:
        ranThreadId.get() == loop.eventloopThread.threadId()
        sameReactorRanInline.get() == loop.eventloopThread.threadId()
        sameReactorOrder == ['inline', 'after']

        cleanup:
        loop?.keepAlive(false)
        loop?.breakEventloop()
        loopThread?.join(2_000)
    }

    def 'test target slot worker services isolation'() {
        given:
        def localPersist = LocalPersist.instance
        LocalPersistTest.prepareLocalPersist((byte) 2, (short) 2)
        def currentThreadId = Thread.currentThread().threadId()
        localPersist.fixSlotThreadId((short) 0, currentThreadId)
        localPersist.fixSlotThreadId((short) 1, currentThreadId)

        def snowFlake0 = new SnowFlake(0, 0)
        def snowFlake1 = new SnowFlake(0, 1)
        def handler0 = new RequestHandler((byte) 0, (byte) 2, (short) 2, snowFlake0, Config.create())
        def handler1 = new RequestHandler((byte) 1, (byte) 2, (short) 2, snowFlake1, Config.create())

        def oneSlot0 = localPersist.oneSlot((short) 0)
        def oneSlot1 = localPersist.oneSlot((short) 1)
        oneSlot0.setRequestHandler(handler0)
        oneSlot1.setRequestHandler(handler1)

        def c = new SubCommand('set', null, null)
        c.init(handler0)

        // pick a key hashing to slot 1
        String keyInSlot1 = null
        BaseCommand.SlotWithKeyHash sSlot1 = null
        for (int i = 0; i < 100; i++) {
            def candidate = 'slot1_key_' + i
            def s = BaseCommand.slot(candidate.bytes, 2)
            if (s.slot() == (short) 1) {
                keyInSlot1 = candidate
                sSlot1 = s
                break
            }
        }
        assert keyInSlot1 != null

        // value large enough to trigger self-zstd compression
        def compressibleBytes = ('velo_compressible_payload_' * 30).bytes
        def oldCompress = ConfForGlobal.isValueSetUseCompression
        ConfForGlobal.isValueSetUseCompression = true

        when: 'a command initialized on worker 0 writes and reads a key on slot 1'
        c.set(compressibleBytes, sSlot1)
        def cvRead = c.getCv(sSlot1)
        def bytesRead = c.getValueBytesByCv(cvRead, sSlot1)
        then: 'slot 1 worker services are used, worker 0 services stay untouched'
        bytesRead == compressibleBytes
        snowFlake1.lastNextId > 0
        snowFlake0.lastNextId == 0
        handler1.compressStats.totalInputLength() >= compressibleBytes.length
        handler1.compressStats.compressedCount() == 1
        handler1.compressStats.decompressedCount() == 1
        handler0.compressStats.totalInputLength() == 0
        handler0.compressStats.compressedCount() == 0
        handler0.compressStats.decompressedCount() == 0

        when: 'setCv writes an already-compressed value to slot 1'
        def prevSeq1 = snowFlake1.lastNextId
        c.setCv(cvRead, sSlot1)
        then: 'slot 1 snowFlake advances while worker 0 snowFlake stays untouched'
        snowFlake1.lastNextId > prevSeq1
        snowFlake0.lastNextId == 0

        when: 'byPassGetSet is active (mock test mode)'
        c.byPassGetSet = new InMemoryGetSet()
        c.set(compressibleBytes, sSlot1)
        then: 'falls back to origin command snowFlake and compressStats'
        snowFlake0.lastNextId > 0
        handler0.compressStats.totalInputLength() >= compressibleBytes.length

        cleanup:
        ConfForGlobal.isValueSetUseCompression = oldCompress
        handler0.stop()
        handler1.stop()
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

}
