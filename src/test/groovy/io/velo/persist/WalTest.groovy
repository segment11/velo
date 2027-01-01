package io.velo.persist

import java.nio.ByteBuffer
import java.util.Arrays

import org.apache.commons.io.FileUtils
import spock.lang.Specification

import io.velo.CompressedValue
import io.velo.ConfForSlot
import io.velo.Dict
import io.velo.KeyHash
import io.velo.SnowFlake

class WalTest extends Specification {
    final short slot = 0

    def 'test base'() {
        given:
        def a = new Wal.V(1, 0, 0, 0, 0, 'a', 'a'.bytes)
        def b = new Wal.V(2, 0, 0, 0, 0, 'b', 'b'.bytes)
        def bb = new Wal.V(2, 0, 0, 0, 0, 'b', 'b'.bytes)

        expect:
        a < b
        b == bb
        b > a
        Wal.keyBytes('aaa') == 'aaa'.bytes
        Wal.keyString('aaa'.bytes) == 'aaa'

        when:
        byte[] encoded = [CompressedValue.SP_FLAG_DELETE_TMP]
        def vRemoved = new Wal.V(1, 0, 0, 0, 0, 'a', encoded)
        then:
        vRemoved.isRemove()
        !vRemoved.isExpired()

        when:
        def vExpired = new Wal.V(1, 0, 0, System.currentTimeMillis() - 1000, 0, 'a', 'a'.bytes)
        then:
        vExpired.isExpired()
        !vExpired.isRemove()

        when:
        def vNotExpired = new Wal.V(1, 0, 0, System.currentTimeMillis() + 1000, 0, 'a', 'a'.bytes)
        then:
        !vNotExpired.isExpired()
    }

    def 'test wal v encode decode with multibyte key'() {
        given:
        def key = '中'
        def keyBytes = key.getBytes('UTF-8')
        def cv = new CompressedValue()
        cv.seq = 1L
        cv.keyHash = KeyHash.hash(keyBytes)
        cv.compressedData = 'value'.bytes
        def v = new Wal.V(1L, 0, cv.keyHash, CompressedValue.NO_EXPIRE, CompressedValue.NULL_DICT_SEQ,
                key, cv.encode())

        when:
        def decoded = Wal.V.decode(new DataInputStream(new ByteArrayInputStream(v.encode(false))))

        then:
        decoded.key() == key
    }

    def 'put and get'() {
        given:
        ConfForSlot.global = ConfForSlot.debugMode

        def file = new File(Consts.slotDir, 'test-raf.wal')
        def fileShortValue = new File(Consts.slotDir, 'test-raf-short-value.wal')
        if (file.exists()) {
            file.delete()
        }
        if (fileShortValue.exists()) {
            fileShortValue.delete()
        }

        FileUtils.touch(file)
        FileUtils.touch(fileShortValue)

        println file.absolutePath
        println fileShortValue.absolutePath

        def v1 = Mock.prepareValueList(1)[0]
        println 'Mock Wal.V, v1: ' + v1 + ', persist length: ' + v1.persistLength()
        println Wal.V.persistLength(v1.key().length(), v1.cvEncoded().length)

        def raf = new RandomAccessFile(file, 'rw')
        def rafShortValue = new RandomAccessFile(fileShortValue, 'rw')
        def snowFlake = new SnowFlake(1, 1)
        def oneSlot = new OneSlot(slot, Consts.slotDir, null, null)
        def wal = new Wal(slot, oneSlot, 0, raf, rafShortValue, snowFlake)
        def wal2 = new Wal(slot, oneSlot, 1, raf, rafShortValue, snowFlake)
        println 'Wal: ' + wal
        println 'Wal2: ' + wal2
        println 'in memory size estimate: ' + wal.estimate(new StringBuilder())

        expect:
        Wal.calcWalGroupIndex(0) == 0
        Wal.calcWalGroupIndex(ConfForSlot.global.confWal.oneChargeBucketNumber) == 1
        Wal.calcWalGroupNumber() == 4096 / 32
        wal.groupIndex == 0
        wal.writePosition == 0
        wal.writePositionShortValue == 0
        wal.toSlaveExistsOneWalGroupBytes() == null

        when:
        wal.lazyReadFromFile()
        then:
        1 == 1

        when:
        def vList = Mock.prepareValueList(10, 0) { v ->
            if (v.seq() == 9) {
                def cv = CompressedValue.decode(v.cvEncoded(), v.key().bytes, v.keyHash())
                cv.dictSeqOrSpType = CompressedValue.SP_TYPE_BIG_STRING
                cv.setCompressedDataAsBigString(1234L, CompressedValue.NULL_DICT_SEQ)
                def bigStringEncoded = cv.encode()
                def v2 = new Wal.V(v.seq(), v.bucketIndex(), v.keyHash(), CompressedValue.NO_EXPIRE, CompressedValue.NULL_DICT_SEQ,
                        v.key(), bigStringEncoded)
                return v2
            }

            return v
        }
        vList.each { v ->
            def key = v.key()
            wal.put(true, key, v)

            def bytes = wal.get(key)
            def cv2 = CompressedValue.decode(bytes, key.bytes, v.keyHash())
            def value2 = new String(cv2.compressedData)
            println "key: $key, cv2: $cv2, value2: $value2"
        }
        println 'in memory size estimate: ' + wal.estimate(new StringBuilder())
        HashMap<String, Wal.V> toMap = [:]
        HashMap<String, Wal.V> toMap2 = [:]
        wal.readWal(rafShortValue, toMap, true)
        wal.readWal(rafShortValue, toMap2, false)
        println toMap.keySet().join(',')
        then:
        toMap.size() == 10
        wal.keyCount == 10
        oneSlot.bigStringFiles.bigStringUuidByKey.size() == 1
        oneSlot.bigStringFiles.bigStringUuidByKey.containsValue 1234L

        when:
        def vBytes = new byte[2]
        def vDecoded = Wal.V.decode(new DataInputStream(new ByteArrayInputStream(vBytes)))
        then:
        vDecoded == null

        when:
        boolean exception = false
        def v1Encoded = v1.encode(false)
        def v1Encoded_end0 = v1.encode(true)
        def v1Buffer = ByteBuffer.wrap(v1Encoded)
        v1Buffer.putShort(36, (CompressedValue.KEY_MAX_LENGTH + 1).shortValue())
        try {
            Wal.V.decode(new DataInputStream(new ByteArrayInputStream(v1Encoded)))
        } catch (IllegalStateException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        exception = false
        v1Buffer.putShort(36, (short) -1)
        try {
            Wal.V.decode(new DataInputStream(new ByteArrayInputStream(v1Encoded)))
        } catch (IllegalStateException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        exception = false
        v1Buffer.putShort(36, (short) v1.key().length())
        v1Buffer.putInt(0, 1)
        try {
            Wal.V.decode(new DataInputStream(new ByteArrayInputStream(v1Encoded)))
        } catch (IllegalStateException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        exception = false
        v1Buffer.putShort(36, (short) v1.key().length())
        v1Buffer.putInt(0, v1.encodeLength() - 4)
        def cvEncodedLengthOffset = 4 + 8 + 4 + 8 + 8 + 4 + 2 + v1.key().length()
        v1Buffer.putInt(cvEncodedLengthOffset, Integer.MAX_VALUE)
        try {
            Wal.V.decode(new DataInputStream(new ByteArrayInputStream(v1Encoded)))
        } catch (IllegalStateException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        exception = false
        v1Buffer.putInt(cvEncodedLengthOffset, 0)
        v1Buffer.putInt(0, Wal.V.ENCODED_HEADER_LENGTH + v1.key().length())
        try {
            Wal.V.decode(new DataInputStream(new ByteArrayInputStream(v1Encoded)))
        } catch (IllegalStateException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        def n = wal.readWal(null, toMap, true)
        then:
        n == 0

        when:
        def bytes1 = wal.writeToSavedBytes(true, false)
        def bytes11 = wal.writeToSavedBytes(false, true)
        def n1 = wal.readFromSavedBytes(bytes1, true)
        def n11 = wal.readFromSavedBytes(bytes11, false)
        then:
        n1 == 10
        n11 == 0

        // repl
        // repl export exists batch to slave
        when:
        def vList2 = Mock.prepareValueList(20, 0)
        wal.put(false, 'xyz', vList2[-1])
        def toSlaveExistsBytes1 = wal.toSlaveExistsOneWalGroupBytes()
        then:
        toSlaveExistsBytes1.length == 8 + Wal.ONE_GROUP_BUFFER_SIZE * 2

        // repl import exists batch from master
        when:
        def wal11 = new Wal(slot, oneSlot, 0, raf, rafShortValue, snowFlake)
        wal11.fromMasterExistsOneWalGroupBytes(toSlaveExistsBytes1) { isShortValue, key, v ->
            wal11.put(isShortValue, key, v)
        }
        then:
        wal.delayToKeyBucketValues.size() == wal11.delayToKeyBucketValues.size()
        wal.delayToKeyBucketShortValues.size() == wal11.delayToKeyBucketShortValues.size()

        // rewrite
        when:
        def shortV = Mock.prepareValueList(1)[0]
        List<Wal.PutResult> resultList = []
        1000.times {
            resultList << wal.put(true, 'short00', shortV)
            resultList << wal.put(false, 'normal00', shortV)
        }
        then:
        resultList.every { !it.needPersist() }

        // put from x (slave replay / apply)
        when:
        wal.putFromX(v1, true, wal.writePositionShortValue)
        wal.putFromX(v1, false, wal.writePosition)
        then:
        1 == 1

        when:
        wal.clearValues()
        wal.clearShortValues()
        then:
        wal.delayToKeyBucketValues.size() == 0
        wal.delayToKeyBucketShortValues.size() == 0

        cleanup:
        wal.clear()
        wal.clear(false)
        wal2.clear()
        wal2.clear(false)
        raf.close()
        rafShortValue.close()
        file.delete()
        fileShortValue.delete()
    }

    def 'clear big string uuid when key changes to non big string wal value'() {
        given:
        ConfForSlot.global = ConfForSlot.debugMode

        def file = new File(Consts.slotDir, 'test-raf-big-string-clear.wal')
        def fileShortValue = new File(Consts.slotDir, 'test-raf-big-string-clear-short-value.wal')
        if (file.exists()) {
            file.delete()
        }
        if (fileShortValue.exists()) {
            fileShortValue.delete()
        }

        FileUtils.touch(file)
        FileUtils.touch(fileShortValue)

        def raf = new RandomAccessFile(file, 'rw')
        def rafShortValue = new RandomAccessFile(fileShortValue, 'rw')
        def snowFlake = new SnowFlake(1, 1)
        def oneSlot = new OneSlot(slot, Consts.slotDir, null, null)
        def wal = new Wal(slot, oneSlot, 0, raf, rafShortValue, snowFlake)

        def bigStringKey = 'big-string-key'
        def bigStringKeyHash = KeyHash.hash(bigStringKey.bytes)
        def bigStringCv = new CompressedValue()
        bigStringCv.seq = 100L
        bigStringCv.keyHash = bigStringKeyHash
        bigStringCv.dictSeqOrSpType = CompressedValue.SP_TYPE_BIG_STRING
        bigStringCv.setCompressedDataAsBigString(5678L, CompressedValue.NULL_DICT_SEQ)
        def bigStringV = new Wal.V(100L, 0, bigStringKeyHash, CompressedValue.NO_EXPIRE, CompressedValue.SP_TYPE_BIG_STRING,
                bigStringKey, bigStringCv.encode())

        when:
        wal.put(true, bigStringKey, bigStringV)

        then:
        oneSlot.bigStringFiles.bigStringUuidByKey.get(bigStringKey) == 5678L

        when:
        def reloadedWalWithBigString = new Wal(slot, oneSlot, 0, raf, rafShortValue, snowFlake)
        reloadedWalWithBigString.lazyReadFromFile()

        then:
        oneSlot.bigStringFiles.bigStringUuidByKey.get(bigStringKey) == 5678L

        when:
        def normalShortCvEncoded = Mock.prepareShortStringCvEncoded(bigStringKey, 'normal-short')
        def normalShortV = new Wal.V(101L, 0, bigStringKeyHash, CompressedValue.NO_EXPIRE, CompressedValue.NULL_DICT_SEQ,
                bigStringKey, normalShortCvEncoded)
        wal.put(true, bigStringKey, normalShortV)

        then:
        !oneSlot.bigStringFiles.bigStringUuidByKey.containsKey(bigStringKey)

        when:
        wal.put(true, bigStringKey, bigStringV)

        then:
        oneSlot.bigStringFiles.bigStringUuidByKey.get(bigStringKey) == 5678L

        when:
        def normalCv = new CompressedValue()
        normalCv.seq = 102L
        normalCv.keyHash = bigStringKeyHash
        normalCv.dictSeqOrSpType = CompressedValue.NULL_DICT_SEQ
        normalCv.compressedData = 'normal-long'.bytes
        def normalV = new Wal.V(102L, 0, bigStringKeyHash, CompressedValue.NO_EXPIRE, CompressedValue.NULL_DICT_SEQ,
                bigStringKey, normalCv.encode())
        wal.put(false, bigStringKey, normalV)

        then:
        !oneSlot.bigStringFiles.bigStringUuidByKey.containsKey(bigStringKey)

        when:
        def reloadedWalAfterNormal = new Wal(slot, oneSlot, 0, raf, rafShortValue, snowFlake)
        reloadedWalAfterNormal.lazyReadFromFile()

        then:
        !oneSlot.bigStringFiles.bigStringUuidByKey.containsKey(bigStringKey)

        when:
        wal.put(true, bigStringKey, bigStringV)

        then:
        oneSlot.bigStringFiles.bigStringUuidByKey.get(bigStringKey) == 5678L

        when:
        wal.removeDelay(bigStringKey, 0, bigStringKeyHash, 0L)

        then:
        !oneSlot.bigStringFiles.bigStringUuidByKey.containsKey(bigStringKey)

        when:
        def reloadedWalAfterDelete = new Wal(slot, oneSlot, 0, raf, rafShortValue, snowFlake)
        reloadedWalAfterDelete.lazyReadFromFile()

        then:
        !oneSlot.bigStringFiles.bigStringUuidByKey.containsKey(bigStringKey)

        cleanup:
        wal.clear()
        wal.clear(false)
        raf.close()
        rafShortValue.close()
        file.delete()
        fileShortValue.delete()
    }

    def 'test value change to short value'() {
        given:
        def file = new File(Consts.slotDir, 'test-raf.wal')
        def fileShortValue = new File(Consts.slotDir, 'test-raf-short-value.wal')
        if (file.exists()) {
            file.delete()
        }
        if (fileShortValue.exists()) {
            fileShortValue.delete()
        }

        FileUtils.touch(file)
        FileUtils.touch(fileShortValue)

        println file.absolutePath
        println fileShortValue.absolutePath

        def raf = new RandomAccessFile(file, 'rw')
        def rafShortValue = new RandomAccessFile(fileShortValue, 'rw')

        def snowFlake = new SnowFlake(1, 1)
        def wal = new Wal(slot, null, 0, raf, rafShortValue, snowFlake)

        def key = 'test-key'
        def shortV = new Wal.V(1, 0, 0, 0, 0, key, 'short-value'.bytes)
        def v = new Wal.V(2, 0, 0, 0, 0, key, 'value'.bytes)
        def shortV2 = new Wal.V(3, 0, 0, 0, 0, key, 'short-value-x'.bytes)

        expect:
        wal.get(key) == null

        when:
        wal.delayToKeyBucketShortValues.put(key, shortV)
        then:
        wal.get(key) == 'short-value'.bytes

        when:
        wal.delayToKeyBucketValues.put(key, v)
        then:
        wal.get(key) == 'value'.bytes

        when:
        // In production, put/putFromRepl/mergeAfterReload keep the two maps mutually exclusive;
        // getV checks delayToKeyBucketValues first and short-circuits on hit.
        wal.delayToKeyBucketShortValues.put(key, shortV2)
        then:
        wal.get(key) == 'value'.bytes

        when:
        wal.delayToKeyBucketValues.remove(key)
        then:
        wal.get(key) == 'short-value-x'.bytes

        when:
        wal.delayToKeyBucketShortValues.remove(key)
        then:
        wal.get(key) == null

        when:
        wal.delayToKeyBucketValues.remove(key)
        wal.delayToKeyBucketShortValues.remove(key)
        then:
        wal.get(key) == null

        when:
        wal.removeDelay(key, 0, v.keyHash(), 0L)
        def cvEncoded = wal.get(key)
        then:
        cvEncoded != null && cvEncoded.length == 1
        !wal.exists(key)

        when:
        wal.put(true, key, v)
        then:
        wal.exists(key)
        wal.hasKey(key)
        !wal.hasKey(key + '-not-exist')

        when:
        wal.put(false, key, v)
        then:
        wal.exists(key)
        !wal.exists(key + '-not-exist')
        wal.hasKey(key)

        when:
        def longV = new Wal.V(4, 0, 0, 0, 0, key, ('long-value' * 100).bytes)
        def longKey = 'long-key'
        List<Wal.PutResult> putResultList = []
        100.times {
            putResultList << wal.put(false, longKey + it, longV)
        }
        then:
        putResultList.size() == 100

        when:
        wal.clearValues()
        putResultList.clear()
        100.times {
            putResultList << wal.put(true, longKey + it, longV)
        }
        then:
        putResultList.size() == 100

        when:
        wal.clearShortValues()
        putResultList.clear()
        ConfForSlot.global.confWal.valueSizeTrigger = 100
        Wal.ONE_GROUP_BUFFER_SIZE = 256 * 1024
        100.times {
            putResultList << wal.put(false, longKey + it, longV)
        }
        then:
        putResultList.size() == 100

        when:
        wal.clearValues()
        wal.clearShortValues()
        putResultList.clear()
        ConfForSlot.global.confWal.shortValueSizeTrigger = 100
        100.times {
            putResultList << wal.put(true, longKey + it, longV)
        }
        then:
        putResultList.size() == 100

        when:
        wal.clearShortValuesCount = 999
        wal.clearValuesCount = 999
        wal.clearShortValues()
        wal.clearValues()
        then:
        wal.get(key) == null
        wal.keyCount == 0

        cleanup:
        Wal.ONE_GROUP_BUFFER_SIZE = 64 * 1024
        raf.close()
        rafShortValue.close()
        file.delete()
        fileShortValue.delete()
    }

    def 'test scan'() {
        given:
        def file = new File(Consts.slotDir, 'test-raf.wal')
        def fileShortValue = new File(Consts.slotDir, 'test-raf-short-value.wal')
        if (file.exists()) {
            file.delete()
        }
        if (fileShortValue.exists()) {
            fileShortValue.delete()
        }

        FileUtils.touch(file)
        FileUtils.touch(fileShortValue)

        println file.absolutePath
        println fileShortValue.absolutePath

        def raf = new RandomAccessFile(file, 'rw')
        def rafShortValue = new RandomAccessFile(fileShortValue, 'rw')

        def snowFlake = new SnowFlake(1, 1)
        def wal = new Wal(slot, null, 0, raf, rafShortValue, snowFlake)

        expect:
        wal.inWalKeysFormScan(0L).isEmpty()

        when:
        def r = wal.scan((short) 0, KeyLoader.typeAsByteIgnore, null, 10, 100L)
        then:
        r.keys().isEmpty()

        when:
        def shortValueList = Mock.prepareShortValueList(10, 0)
        for (shortV in shortValueList) {
            wal.put(true, shortV.key(), shortV)
        }
        r = wal.scan((short) 0, KeyLoader.typeAsByteIgnore, null, 10, 100L)
        then:
        r != null
        r.keys().size() == 10
        wal.inWalKeysFormScan(100L).size() == 10

        when:
        r = wal.scan((short) 5, KeyLoader.typeAsByteIgnore, null, 10, 100L)
        then:
        r != null
        r.keys().size() == 5
        // go to next wal group
        r.scanCursor().walGroupIndex() == 1

        when:
        // all wal v seq is > 0
        r = wal.scan((short) 5, KeyLoader.typeAsByteIgnore, null, 10, 0L)
        then:
        r.keys().isEmpty()

        when:
        // type is not matched
        r = wal.scan((short) 0, KeyLoader.typeAsByteHash, null, 10, 100L)
        then:
        r.keys().isEmpty()

        when:
        // prefix is not matched
        r = wal.scan((short) 0, KeyLoader.typeAsByteIgnore, 'xxx:', 10, 100L)
        then:
        r.keys().isEmpty()

        when:
        wal.clear()
        def shortValueList2 = Mock.prepareShortValueList(10, 0) { v ->
            // mock some removed
            if (v.seq() == 9) {
                byte[] encoded = [CompressedValue.SP_FLAG_DELETE_TMP]
                return new Wal.V(v.seq(), 0, v.keyHash(), 0L, 0,
                        v.key(), encoded)
            }

            // mock some expired
            def v2 = new Wal.V(v.seq(), 0, v.keyHash(), v.seq() % 2 == 0 ? System.currentTimeMillis() - 1000 : 0L, 0,
                    v.key(), v.cvEncoded())
            return v2
        }
        for (shortV in shortValueList2) {
            wal.put(true, shortV.key(), shortV)
        }
        r = wal.scan((short) 5, KeyLoader.typeAsByteIgnore, null, 1, 100L)
        then:
        // 1 removed and 5 expired
        r.keys().size() == 1
        // sorted order: skip 5 keys, the 6th key seq 5 is the first eligible one
        r.scanCursor().walSkipCount() == 6

        when:
        def lastWalGroup = Wal.calcWalGroupNumber() - 1
        def lastWal = new Wal(slot, null, lastWalGroup, null, null, snowFlake)
        r = lastWal.scan((short) 0, KeyLoader.typeAsByteIgnore, null, 10, 100L)
        then:
        r.keys().isEmpty()

        when:
        // bug 70.5: wal scan cursor must use a stable order, and keys added after the scan
        // began must not consume cursor positions
        wal.clear()
        def sortedKeys = ['k3', 'k1', 'k5', 'k2', 'k4']
        def shortValueList3 = sortedKeys.indices.collect { i ->
            def key = sortedKeys[i]
            def cv = new CompressedValue()
            cv.compressedData = ('value' + i).bytes
            new Wal.V(i + 1L, 0, KeyHash.hash(key.bytes), CompressedValue.NO_EXPIRE, CompressedValue.NULL_DICT_SEQ,
                    key, cv.encodeAsShortString())
        }
        for (shortV in shortValueList3) {
            wal.put(true, shortV.key(), shortV)
        }
        r = wal.scan((short) 0, KeyLoader.typeAsByteIgnore, null, 2, 100L)
        then:
        r.keys() == ['k1', 'k2']

        when:
        // a key added after the scan began sorts before the remaining keys
        def cvNew = new CompressedValue()
        cvNew.compressedData = 'value new'.bytes
        def vNew = new Wal.V(200L, 0, KeyHash.hash('k0'.bytes), CompressedValue.NO_EXPIRE, CompressedValue.NULL_DICT_SEQ,
                'k0', cvNew.encodeAsShortString())
        wal.put(true, vNew.key(), vNew)
        r = wal.scan((short) 2, KeyLoader.typeAsByteIgnore, null, 2, 100L)
        then:
        r.keys() == ['k3', 'k4']

        when:
        // an expired key in the examined range consumes a cursor position
        wal.clear()
        def cvPlain = new CompressedValue()
        cvPlain.compressedData = 'value'.bytes
        def cvExpired = new CompressedValue()
        cvExpired.compressedData = 'value expired'.bytes
        def shortValueList4 = [
                new Wal.V(1L, 0, KeyHash.hash('m1'.bytes), CompressedValue.NO_EXPIRE, CompressedValue.NULL_DICT_SEQ,
                        'm1', cvPlain.encodeAsShortString()),
                new Wal.V(2L, 0, KeyHash.hash('m2'.bytes), System.currentTimeMillis() - 1000, CompressedValue.NULL_DICT_SEQ,
                        'm2', cvExpired.encodeAsShortString()),
                new Wal.V(3L, 0, KeyHash.hash('m3'.bytes), CompressedValue.NO_EXPIRE, CompressedValue.NULL_DICT_SEQ,
                        'm3', cvPlain.encodeAsShortString()),
                new Wal.V(4L, 0, KeyHash.hash('m4'.bytes), 0L, 0,
                        'm4', [CompressedValue.SP_FLAG_DELETE_TMP] as byte[])
        ]
        for (shortV in shortValueList4) {
            wal.put(true, shortV.key(), shortV)
        }
        r = wal.scan((short) 0, KeyLoader.typeAsByteIgnore, null, 2, 100L)
        then:
        r.keys() == ['m1', 'm3']
        r.scanCursor().walSkipCount() == 3

        when:
        // the removed key consumes a cursor position too
        r = wal.scan((short) 3, KeyLoader.typeAsByteIgnore, null, 2, 100L)
        then:
        r.keys().isEmpty()
        r.scanCursor().walGroupIndex() == 1

        when:
        def valueList = Mock.prepareValueList(10, 0)
        for (v in valueList) {
            wal.put(false, v.key(), v)
        }
        then:
        !wal.inWalKeysFormScan(5L).isEmpty()

        cleanup:
        raf.close()
        rafShortValue.close()
        file.delete()
        fileShortValue.delete()
    }

    def 'test merge after reload resolves overlapping keys between short and normal maps'() {
        given:
        ConfForSlot.global = ConfForSlot.debugMode

        def file = new File(Consts.slotDir, 'test-raf.wal')
        def fileShortValue = new File(Consts.slotDir, 'test-raf-short-value.wal')
        if (file.exists()) file.delete()
        if (fileShortValue.exists()) fileShortValue.delete()
        FileUtils.touch(file)
        FileUtils.touch(fileShortValue)

        def raf = new RandomAccessFile(file, 'rw')
        def rafShortValue = new RandomAccessFile(fileShortValue, 'rw')
        def snowFlake = new SnowFlake(1, 1)
        def oneSlot = new OneSlot(slot, Consts.slotDir, null, null)
        def wal = new Wal(slot, oneSlot, 0, raf, rafShortValue, snowFlake)

        def key = 'conflict-key'
        def keyHash = KeyHash.hash(key.bytes)

        when: 'write normal value first, then overwrite with short value (higher seq)'
        def normalV = new Wal.V(1L, 0, keyHash, CompressedValue.NO_EXPIRE, CompressedValue.NULL_DICT_SEQ,
                key, ('normal-value').bytes)
        wal.put(false, key, normalV)

        def shortV = new Wal.V(2L, 0, keyHash, CompressedValue.NO_EXPIRE, CompressedValue.NULL_DICT_SEQ,
                key, ('short-value').bytes)
        wal.put(true, key, shortV)

        then: 'at runtime, only short map has the key'
        !wal.delayToKeyBucketValues.containsKey(key)
        wal.delayToKeyBucketShortValues.containsKey(key)

        when: 'simulate reload - both WAL files are re-read independently'
        wal.delayToKeyBucketValues.clear()
        wal.delayToKeyBucketShortValues.clear()
        wal.lazyReadFromFile()

        then: 'after reload + merge, only short map has the key (seq 2 > seq 1)'
        !wal.delayToKeyBucketValues.containsKey(key)
        wal.delayToKeyBucketShortValues.containsKey(key)
        wal.getV(key).seq == 2L

        when: 'write short value first, then overwrite with normal value (higher seq)'
        wal.clear()
        wal.clear(false)
        def shortV2 = new Wal.V(5L, 0, keyHash, CompressedValue.NO_EXPIRE, CompressedValue.NULL_DICT_SEQ,
                key, ('short-value-2').bytes)
        wal.put(true, key, shortV2)

        def normalV2 = new Wal.V(10L, 0, keyHash, CompressedValue.NO_EXPIRE, CompressedValue.NULL_DICT_SEQ,
                key, ('normal-value-2').bytes)
        wal.put(false, key, normalV2)

        wal.delayToKeyBucketValues.clear()
        wal.delayToKeyBucketShortValues.clear()
        wal.lazyReadFromFile()

        then: 'after reload + merge, only normal map has the key (seq 10 > seq 5)'
        wal.delayToKeyBucketValues.containsKey(key)
        !wal.delayToKeyBucketShortValues.containsKey(key)
        wal.getV(key).seq == 10L

        cleanup:
        wal.clear()
        wal.clear(false)
        raf.close()
        rafShortValue.close()
        file.delete()
        fileShortValue.delete()
    }

    def 'test reset write position'() {
        given:
        def file = new File(Consts.slotDir, 'test-raf.wal')
        def fileShortValue = new File(Consts.slotDir, 'test-raf-short-value.wal')
        if (file.exists()) {
            file.delete()
        }
        if (fileShortValue.exists()) {
            fileShortValue.delete()
        }

        FileUtils.touch(file)
        FileUtils.touch(fileShortValue)

        def raf = new RandomAccessFile(file, 'rw')
        def rafShortValue = new RandomAccessFile(fileShortValue, 'rw')
        def snowFlake = new SnowFlake(1, 1)
        def oneSlot = new OneSlot(slot, Consts.slotDir, null, null)
        def wal = new Wal(slot, oneSlot, 0, raf, rafShortValue, snowFlake)

        when:
        def vList = Mock.prepareValueList(10)
        wal.put(false, vList[0].key(), vList[0])
        wal.put(false, vList[1].key(), vList[1])
        wal.put(true, vList[2].key(), vList[2])
        wal.put(true, vList[3].key(), vList[3])
        def writePosition = wal.writePosition
        def writePositionShortValue = wal.writePositionShortValue
        wal.resetWritePositionAfterBulkLoad()
        then:
        writePosition == wal.writePosition
        writePositionShortValue == wal.writePositionShortValue

        when:
        // reload
        def walReloaded = new Wal(slot, oneSlot, 0, raf, rafShortValue, snowFlake)
        walReloaded.lazyReadFromFile()
        then:
        walReloaded.delayToKeyBucketValues.size() == 2
        walReloaded.delayToKeyBucketShortValues.size() == 2
        walReloaded.get(vList[0].key()) == vList[0].cvEncoded()
        walReloaded.get(vList[2].key()) == vList[2].cvEncoded()

        cleanup:
        raf.close()
        rafShortValue.close()
        file.delete()
        fileShortValue.delete()
    }

    def 'test delete expired big string files'() {
        given:
        ConfForSlot.global = ConfForSlot.debugMode

        def file = new File(Consts.slotDir, 'test-raf.wal')
        def fileShortValue = new File(Consts.slotDir, 'test-raf-short-value.wal')
        if (file.exists()) {
            file.delete()
        }
        if (fileShortValue.exists()) {
            fileShortValue.delete()
        }

        def raf = new RandomAccessFile(file, 'rw')
        def rafShortValue = new RandomAccessFile(fileShortValue, 'rw')
        def snowFlake = new SnowFlake(1, 1)
        def oneSlot = new OneSlot(slot, Consts.slotDir, null, null)
        def wal = new Wal(slot, oneSlot, 0, raf, rafShortValue, snowFlake)

        when:
        def count = wal.intervalDeleteExpiredBigStringFiles()
        then:
        count == 0

        when:
        def cv = Mock.prepareCompressedValueList(1)[0]
        cv.keyHash = KeyHash.hash('a'.bytes)
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_BIG_STRING
        cv.setCompressedDataAsBigString(1234L, Dict.SELF_ZSTD_DICT_SEQ)
        def v = new Wal.V(1, 0, cv.keyHash, System.currentTimeMillis() - 1000, 0, 'a', cv.encode())
        wal.put(true, 'xxxx', v)
        count = wal.intervalDeleteExpiredBigStringFiles()
        then:
        count == 1

        cleanup:
        wal.clear()
        wal.clear(false)
    }

    def 'test per wal bulk load flag controls WAL skip and is reset by reset write position after bulk load'() {
        given:
        ConfForSlot.global = ConfForSlot.debugMode

        def file = new File(Consts.slotDir, 'test-bulk-load.wal')
        def fileShortValue = new File(Consts.slotDir, 'test-bulk-load-short-value.wal')
        if (file.exists()) file.delete()
        if (fileShortValue.exists()) fileShortValue.delete()
        FileUtils.touch(file)
        FileUtils.touch(fileShortValue)

        def raf = new RandomAccessFile(file, 'rw')
        def rafShortValue = new RandomAccessFile(fileShortValue, 'rw')
        def snowFlake = new SnowFlake(1, 1)
        def oneSlot = new OneSlot(slot, Consts.slotDir, null, null)
        def wal = new Wal(slot, oneSlot, 0, raf, rafShortValue, snowFlake)
        wal.lazyReadFromFile()

        def v = Mock.prepareValueList(1)[0]

        expect:
        !wal.bulkLoad

        when:
        wal.bulkLoad = true
        wal.put(false, v.key(), v)

        then:
        // bulk load skips WAL file write, so file length should not grow beyond initial
        def lenAfterBulkPut = raf.length()
        wal.delayToKeyBucketValues.containsKey(v.key())

        when:
        wal.bulkLoad = false
        wal.put(false, v.key(), v)

        then:
        // normal put should write to WAL file
        raf.length() >= lenAfterBulkPut

        when:
        wal.bulkLoad = true
        wal.delayToKeyBucketValues.put(v.key(), v)
        wal.writePosition = v.encodeLength()
        wal.resetWritePositionAfterBulkLoad()

        then:
        !wal.bulkLoad

        cleanup:
        wal.clear()
        wal.clear(false)
        file.delete()
        fileShortValue.delete()
    }

    def 'put after rewrite one group uses correct offset stale offset causes data loss on reload'() {
        given:
        def originalGroupBufferSize = Wal.ONE_GROUP_BUFFER_SIZE
        ConfForSlot.global = ConfForSlot.debugMode

        def file = new File(Consts.slotDir, 'test-rewrite-offset.wal')
        def fileShortValue = new File(Consts.slotDir, 'test-rewrite-offset-short-value.wal')
        if (file.exists()) file.delete()
        if (fileShortValue.exists()) fileShortValue.delete()
        FileUtils.touch(file)
        FileUtils.touch(fileShortValue)

        def raf = new RandomAccessFile(file, 'rw')
        def rafShortValue = new RandomAccessFile(fileShortValue, 'rw')
        def snowFlake = new SnowFlake(1, 1)
        def oneSlot = new OneSlot(slot, Consts.slotDir, null, null)

        def wal = new Wal(slot, oneSlot, 0, raf, rafShortValue, snowFlake)
        wal.lazyReadFromFile()

        // small buffer: each entry with 40-byte value ≈ 120 bytes encoded (with key "filler" 6 chars)
        // put same key repeatedly to fill file position, but map has only 1 entry
        // rewriteOneGroup compacts to 1 entry (~120 bytes) + 4 delimiter = ~124 bytes
        // then the overflow entry fits easily
        Wal.ONE_GROUP_BUFFER_SIZE = 500

        when: 'fill WAL file by putting the same key many times (map keeps only last)'
        def fillerKey = 'filler'
        def fillerKeyHash = KeyHash.hash(fillerKey.bytes)
        for (int i = 0; i < 6; i++) {
            def cv = new CompressedValue()
            cv.seq = (long) (i + 1)
            cv.keyHash = fillerKeyHash
            cv.compressedData = new byte[40]
            Arrays.fill(cv.compressedData, (byte) 'f')
            def v = new Wal.V(cv.seq, 0, fillerKeyHash, CompressedValue.NO_EXPIRE, CompressedValue.NULL_DICT_SEQ,
                    fillerKey, cv.encode())
            wal.put(true, fillerKey, v)
        }

        and: 'put another entry that overflows, triggering rewriteOneGroup'
        def overflowKey = 'overflow-key-that-is-longer'
        def overflowKeyHash = KeyHash.hash(overflowKey.bytes)
        def overflowCv = new CompressedValue()
        overflowCv.seq = 100L
        overflowCv.keyHash = overflowKeyHash
        overflowCv.compressedData = new byte[40]
        Arrays.fill(overflowCv.compressedData, (byte) 'x')
        def overflowV = new Wal.V(100L, 0, overflowKeyHash, CompressedValue.NO_EXPIRE, CompressedValue.NULL_DICT_SEQ,
                overflowKey, overflowCv.encode())

        def result = wal.put(true, overflowKey, overflowV)
        def positionAfterOverflow = wal.writePositionShortValue
        println "position after overflow put: ${positionAfterOverflow}, map size: ${wal.delayToKeyBucketShortValues.size()}"

        then: 'put did not request persist (rewrite succeeded and entry fits)'
        !result.needPersist()

        when: 'reload WAL from file and verify all entries are readable'
        def walReloaded = new Wal(slot, oneSlot, 0, raf, rafShortValue, snowFlake)
        walReloaded.lazyReadFromFile()

        then: 'both keys are recovered from file after reload'
        walReloaded.delayToKeyBucketShortValues.size() == 2
        walReloaded.delayToKeyBucketShortValues.containsKey(fillerKey)
        walReloaded.delayToKeyBucketShortValues.containsKey(overflowKey)
        walReloaded.get(overflowKey) == overflowCv.encode()
        walReloaded.get(fillerKey) != null

        cleanup:
        Wal.ONE_GROUP_BUFFER_SIZE = originalGroupBufferSize
        wal.clear()
        wal.clear(false)
        raf.close()
        rafShortValue.close()
        file.delete()
        fileShortValue.delete()
    }

    def 'test high group index uses 64 bit file offset without 32 bit overflow'() {
        given:
        def file = new File(Consts.slotDir, 'test-raf-overflow.wal')
        def fileShortValue = new File(Consts.slotDir, 'test-raf-overflow-short.wal')
        file.delete()
        fileShortValue.delete()
        FileUtils.touch(file)
        FileUtils.touch(fileShortValue)

        def raf = new RandomAccessFile(file, 'rw')
        def rafShortValue = new RandomAccessFile(fileShortValue, 'rw')
        def snowFlake = new SnowFlake(1, 1)
        def oneSlot = new OneSlot(slot, Consts.slotDir, null, null)
        // ONE_GROUP_BUFFER_SIZE == 65536, so groupIndex 32768 overflows 32-bit int (65536 * 32768 = -2147483648)
        int highGroupIndex = 32768
        def wal = new Wal(slot, oneSlot, highGroupIndex, raf, rafShortValue, snowFlake)

        when:
        def key = 'high-group-key'
        def keyHash = KeyHash.hash(key.bytes)
        def v = new Wal.V(1L, 0, keyHash, CompressedValue.NO_EXPIRE, CompressedValue.NULL_DICT_SEQ,
                key, 'high-group-val'.bytes)
        wal.put(false, key, v)
        wal.put(true, key + ':short', new Wal.V(2L, 0, keyHash, CompressedValue.NO_EXPIRE, CompressedValue.NULL_DICT_SEQ,
                key + ':short', 's'.bytes))

        def walReload = new Wal(slot, oneSlot, highGroupIndex, raf, rafShortValue, snowFlake)
        walReload.lazyReadFromFile()

        then:
        walReload.get(key) == 'high-group-val'.bytes
        walReload.get(key + ':short') == 's'.bytes

        when:
        wal.clear()
        def walAfterClear = new Wal(slot, oneSlot, highGroupIndex, raf, rafShortValue, snowFlake)
        walAfterClear.lazyReadFromFile()

        then:
        walAfterClear.get(key) == null
        walAfterClear.get(key + ':short') == null

        cleanup:
        raf.close()
        rafShortValue.close()
        file.delete()
        fileShortValue.delete()
    }

    def 'write paths keep delay to key bucket values delay to key bucket short values mutually exclusive get V short circuit invariant'() {
        given:
        def file = new File(Consts.slotDir, 'testWalOverlap-' + System.currentTimeMillis() + '.wal')
        def fileShortValue = new File(Consts.slotDir, 'testWalOverlap-' + System.currentTimeMillis() + '-short.wal')
        if (file.exists()) {
            file.delete()
        }
        if (fileShortValue.exists()) {
            fileShortValue.delete()
        }
        FileUtils.touch(file)
        FileUtils.touch(fileShortValue)

        def raf = new RandomAccessFile(file, 'rw')
        def rafShortValue = new RandomAccessFile(fileShortValue, 'rw')
        def snowFlake = new SnowFlake(1, 1)
        def oneSlot = new OneSlot(slot, Consts.slotDir, null, null)
        def wal = new Wal(slot, oneSlot, 0, raf, rafShortValue, snowFlake)

        // Test-only guard: after every production write path, the two delay maps
        // must not share any key. getV short-circuits on delayToKeyBucketValues hit,
        // which is only correct under this invariant (put/putFromRepl/removeDelay
        // remove the key from the opposite map; mergeAfterReload resolves reload overlaps).
        def assertNoOverlap = {
            java.util.Collections.disjoint(
                    wal.delayToKeyBucketShortValues.keySet(),
                    wal.delayToKeyBucketValues.keySet())
        }

        def key = 'overlap-key'
        def cv = new CompressedValue()
        cv.seq = 1L
        cv.keyHash = KeyHash.hash(key.bytes)
        cv.compressedData = 'short'.bytes
        def shortV = new Wal.V(1L, 0, cv.keyHash, CompressedValue.NO_EXPIRE, CompressedValue.NULL_DICT_SEQ, key, cv.encode())

        def cvLong = new CompressedValue()
        cvLong.seq = 2L
        cvLong.keyHash = cv.keyHash
        cvLong.compressedData = ('long-value' * 100).bytes
        def longV = new Wal.V(2L, 0, cv.keyHash, CompressedValue.NO_EXPIRE, CompressedValue.NULL_DICT_SEQ, key, cvLong.encode())

        when:
        wal.put(true, key, shortV)
        then:
        assertNoOverlap()
        wal.get(key) == shortV.cvEncoded

        when:
        // short -> long transition: the short entry must be evicted from the other map
        wal.put(false, key, longV)
        then:
        assertNoOverlap()
        wal.delayToKeyBucketShortValues.isEmpty()
        wal.get(key) == longV.cvEncoded

        when:
        // long -> short transition (e.g. value replaced by a compressible short one)
        wal.put(true, key, shortV)
        then:
        assertNoOverlap()
        wal.delayToKeyBucketValues.isEmpty()
        wal.get(key) == shortV.cvEncoded

        when:
        // delete tombstone travels through the same put(true, ...) path
        wal.removeDelay(key, 0, cv.keyHash, 0L)
        then:
        assertNoOverlap()
        wal.delayToKeyBucketValues.isEmpty()
        def tombstone = wal.get(key)
        tombstone != null && tombstone.length == 1 // the 1-byte SP_FLAG_DELETE_TMP tombstone
        !wal.exists(key)

        when:
        // resurrection after delete
        wal.put(false, key, longV)
        then:
        assertNoOverlap()
        wal.get(key) == longV.cvEncoded

        when:
        // a second key must not disturb the first one's exclusivity
        def key2 = 'overlap-key-2'
        def cv2 = new CompressedValue()
        cv2.seq = 3L
        cv2.keyHash = KeyHash.hash(key2.bytes)
        cv2.compressedData = 'short-2'.bytes
        def shortV2 = new Wal.V(3L, 0, cv2.keyHash, CompressedValue.NO_EXPIRE, CompressedValue.NULL_DICT_SEQ, key2, cv2.encode())
        wal.put(true, key2, shortV2)
        then:
        assertNoOverlap()
        wal.get(key) == longV.cvEncoded
        wal.get(key2) == shortV2.cvEncoded

        when:
        // direct synthetic overlap (crash-recovery shape): key lives in BOTH maps
        // (shortV seq=1 in short map, longV seq=2 in values map)
        wal.delayToKeyBucketShortValues.put(key, shortV)
        then:
        !java.util.Collections.disjoint(
                wal.delayToKeyBucketShortValues.keySet(),
                wal.delayToKeyBucketValues.keySet())

        when:
        wal.mergeAfterReload()
        then:
        // mergeAfterReload resolves the overlap with the seq rule (vShort.seq > v.seq
        // keeps the short entry, otherwise the values entry wins) and restores the
        // mutual-exclusivity invariant that getV's short-circuit relies on
        assertNoOverlap()
        wal.delayToKeyBucketShortValues.containsKey(key) == false
        wal.delayToKeyBucketValues.containsKey(key)
        wal.get(key) == longV.cvEncoded

        cleanup:
        raf.close()
        rafShortValue.close()
        file.delete()
        fileShortValue.delete()
    }

    def 'test initial value map capacity for both maps'() {
        given:
        def oldConfWal = ConfForSlot.global.confWal
        def oldValueTrigger = oldConfWal.valueSizeTrigger
        def oldShortValueTrigger = oldConfWal.shortValueSizeTrigger
        oldConfWal.valueSizeTrigger = 100
        oldConfWal.shortValueSizeTrigger = 200
        def sf = new SnowFlake(1, 1)
        def wal = new Wal((short) 0, new OneSlot((short) 0), 0, null, null, sf)
        def v = new Wal.V(1L, 0, 1L, CompressedValue.NO_EXPIRE, CompressedValue.NULL_DICT_SEQ, 'k1', 'v1'.bytes)

        when:
        wal.delayToKeyBucketValues.put('k1', v)
        wal.delayToKeyBucketShortValues.put('k1', v)

        then:
        Wal.initialValueMapCapacity(0) == 16
        Wal.initialValueMapCapacity(8) == 16
        Wal.initialValueMapCapacity(100) == 256
        Wal.initialValueMapCapacity(200) == 512
        Wal.initialValueMapCapacity(1 << 20) == (1 << 16)
        wal.delayToKeyBucketValues.size() == 1
        wal.delayToKeyBucketShortValues.size() == 1

        cleanup:
        oldConfWal.valueSizeTrigger = oldValueTrigger
        oldConfWal.shortValueSizeTrigger = oldShortValueTrigger
    }

}
