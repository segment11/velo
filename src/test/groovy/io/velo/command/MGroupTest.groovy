package io.velo.command

import java.time.Duration
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicReference

import io.activej.config.Config
import io.activej.eventloop.Eventloop
import redis.clients.jedis.Jedis
import spock.lang.Specification

import io.velo.BaseCommand
import io.velo.CompressedValue
import io.velo.MultiWorkerTestHarness
import io.velo.RequestHandler
import io.velo.SlotHub
import io.velo.SnowFlake
import io.velo.Utils
import io.velo.decode.Request
import io.velo.dyn.CachedGroovyClassLoader
import io.velo.mock.ByPassGetSet
import io.velo.mock.InMemoryGetSet
import io.velo.persist.LocalPersist
import io.velo.persist.Mock
import io.velo.persist.OneSlot
import io.velo.persist.ReadonlyException
import io.velo.reply.AsyncReply
import io.velo.reply.BulkReply
import io.velo.reply.CommandResult
import io.velo.reply.ErrorReply
import io.velo.reply.IntegerReply
import io.velo.reply.MultiBulkReply
import io.velo.reply.NilReply
import io.velo.reply.OKReply
import io.velo.test.tools.RedisServer
import io.velo.type.RedisHashKeys

class MGroupTest extends Specification {
    def _MGroup = new MGroup(null, null, null)
    final short slot = 0

    def 'test parse slot - mget mset'() {
        given:
        def data5 = new byte[5][]
        data5[1] = 'a'.bytes
        data5[2] = '0'.bytes
        data5[3] = '0'.bytes
        data5[4] = '0'.bytes
        int slotNumber = 128

        expect:
        _MGroup.parseSlots(cmd, data5, slotNumber).size() == expectedSize

        where:
        cmd    | expectedSize
        'mget' | 4
        'mset' | 2
        'mxxx' | 0
    }

    def 'test parse slot - edge cases'() {
        given:
        def data5 = new byte[5][]
        data5[1] = 'a'.bytes
        data5[2] = '0'.bytes
        data5[3] = '0'.bytes
        data5[4] = '0'.bytes
        def data1 = new byte[1][]
        def data4 = new byte[4][]
        int slotNumber = 128

        expect:
        _MGroup.parseSlots('mget', data1, slotNumber).size() == 0
        _MGroup.parseSlots('mset', data1, slotNumber).size() == 0
        _MGroup.parseSlots('mset', data4, slotNumber).size() == 0
        _MGroup.parseSlots('mset', data5, slotNumber).size() == 2

        when:
        def classpath = Utils.projectPath("/dyn/src")
        CachedGroovyClassLoader.instance.init(GroovyClassLoader.getClass().classLoader, classpath, null)
        data5[1] = 'slot'.bytes
        data5[2] = '0'.bytes
        data5[3] = 'view-persist-key-count'.bytes
        then:
        _MGroup.parseSlots('manage', data5, slotNumber).size() == 1
        _MGroup.parseSlots('manage', data1, slotNumber).size() == 0

        when:
        data5[1] = 'xxx'.bytes
        then:
        _MGroup.parseSlots('zzz', data5, slotNumber).size() == 0
    }

    def 'test handle - format errors'() {
        given:
        def mGroup = new MGroup(null, null, null)
        mGroup.from(BaseCommand.mockAGroup())

        expect:
        mGroup.execute(input) == expected

        where:
        input    | expected
        'mget'   | ErrorReply.FORMAT
        'mset'   | ErrorReply.FORMAT
        'msetnx' | ErrorReply.FORMAT
        'move'   | ErrorReply.NOT_SUPPORT
        'zzz'    | ErrorReply.UNKNOWN_COMMAND('zzz')
    }

    def 'test handle - manage'() {
        given:
        def mGroup = new MGroup(null, null, null)
        mGroup.from(BaseCommand.mockAGroup())
        def classpath = Utils.projectPath("/dyn/src")
        CachedGroovyClassLoader.instance.init(GroovyClassLoader.getClass().classLoader, classpath, null)

        expect:
        mGroup.execute('manage') == ErrorReply.FORMAT
    }

    def 'test mget'() {
        given:
        def data3 = new byte[3][]
        data3[1] = 'a'.bytes
        data3[2] = 'b'.bytes

        def inMemoryGetSet = new InMemoryGetSet()

        def mGroup = new MGroup('mget', data3, null)
        mGroup.byPassGetSet = inMemoryGetSet
        mGroup.from(BaseCommand.mockAGroup())

        when:
        mGroup.slotWithKeyHashListParsed = _MGroup.parseSlots('mget', data3, mGroup.slotNumber)
        inMemoryGetSet.remove(slot, 'a')
        inMemoryGetSet.remove(slot, 'b')
        def reply = mGroup.mget()
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 2
        (reply as MultiBulkReply).replies[0] == NilReply.INSTANCE
        (reply as MultiBulkReply).replies[1] == NilReply.INSTANCE

        when:
        def cv = Mock.prepareCompressedValueList(1)[0]
        inMemoryGetSet.put(slot, 'a', 0, cv)
        reply = mGroup.mget()
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 2
        (reply as MultiBulkReply).replies[0] instanceof BulkReply
        ((reply as MultiBulkReply).replies[0] as BulkReply).asString() == new String(cv.compressedData)
        (reply as MultiBulkReply).replies[1] == NilReply.INSTANCE

        when:
        def eventloop = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        eventloop.keepAlive(true)
        Thread.start {
            eventloop.run()
        }
        LocalPersist.instance.addOneSlot(slot, eventloop)
        def eventloopCurrent = Eventloop.builder()
                .withCurrentThread()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        mGroup.crossRequestWorker = true
        reply = mGroup.mget()
        eventloopCurrent.run()
        then:
        reply instanceof AsyncReply
        (reply as AsyncReply).future.get(10, TimeUnit.SECONDS) instanceof MultiBulkReply

        when: 'resetContext overwrites data before cross-slot mget whenComplete runs (bug 96.2)'
        def data4 = ['mget'.bytes, 'a'.bytes, 'b'.bytes, 'c'.bytes] as byte[][]
        def req4 = new Request(data4, false, false)
        req4.slotWithKeyHashList = _MGroup.parseSlots('mget', data4, mGroup.slotNumber)
        req4.crossRequestWorker = true
        mGroup.resetContext('mget', data4, null, req4)
        reply = mGroup.mget()
        // overwrite mGroup.data with a shorter request before draining eventloopCurrent
        def shortData = ['mget'.bytes, 'a'.bytes] as byte[][]
        def shortReq = new Request(shortData, false, false)
        shortReq.slotWithKeyHashList = _MGroup.parseSlots('mget', shortData, mGroup.slotNumber)
        mGroup.resetContext('mget', shortData, null, shortReq)
        eventloopCurrent.run()
        then:
        reply instanceof AsyncReply
        def mgetInterleaved = (reply as AsyncReply).future.get(5, TimeUnit.SECONDS)
        mgetInterleaved instanceof MultiBulkReply
        (mgetInterleaved as MultiBulkReply).replies.length == 3
        ((mgetInterleaved as MultiBulkReply).replies[0] as BulkReply).asString() == new String(cv.compressedData)
        (mgetInterleaved as MultiBulkReply).replies[1] == NilReply.INSTANCE
        (mgetInterleaved as MultiBulkReply).replies[2] == NilReply.INSTANCE

        cleanup:
        eventloop.breakEventloop()
    }

    def 'test mset'() {
        given:
        def data5 = new byte[5][]
        data5[1] = 'a'.bytes
        data5[2] = '1'.bytes
        data5[3] = 'b'.bytes
        data5[4] = '2'.bytes

        def inMemoryGetSet = new InMemoryGetSet()

        def mGroup = new MGroup('mset', data5, null)
        mGroup.byPassGetSet = inMemoryGetSet
        mGroup.from(BaseCommand.mockAGroup())

        when:
        mGroup.slotWithKeyHashListParsed = _MGroup.parseSlots('mset', data5, mGroup.slotNumber)
        inMemoryGetSet.remove(slot, 'a')
        inMemoryGetSet.remove(slot, 'b')
        def reply = mGroup.mset()
        then:
        reply == OKReply.INSTANCE

        when:
        def valA = mGroup.get(mGroup.slotWithKeyHashListParsed[0])
        def valB = mGroup.get(mGroup.slotWithKeyHashListParsed[1])
        then:
        valA == '1'.bytes
        valB == '2'.bytes

        when:
        data5[2] = '11'.bytes
        data5[4] = '22'.bytes
        def eventloop = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        eventloop.keepAlive(true)
        Thread.start {
            eventloop.run()
        }
        LocalPersist.instance.addOneSlot(slot, eventloop)
        def eventloopCurrent = Eventloop.builder()
                .withCurrentThread()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        mGroup.crossRequestWorker = true
        reply = mGroup.mset()
        eventloopCurrent.run()
        then:
        reply instanceof AsyncReply
        (reply as AsyncReply).future.get(10, TimeUnit.SECONDS) == OKReply.INSTANCE

        when:
        valA = mGroup.get(mGroup.slotWithKeyHashListParsed[0])
        valB = mGroup.get(mGroup.slotWithKeyHashListParsed[1])
        then:
        valA == '11'.bytes
        valB == '22'.bytes

        when:
        def data4 = new byte[4][]
        mGroup.data = data4
        reply = mGroup.mset()
        then:
        reply == ErrorReply.FORMAT

        when: 'a key that is too long is rejected'
        mGroup.crossRequestWorker = false
        def tooLongKeyReply = mGroup.execute('mset >key value1')
        then:
        tooLongKeyReply == ErrorReply.KEY_TOO_LONG

        when: 'a value that is too long is rejected'
        def tooLongValueReply = mGroup.execute('mset key1 >value')
        then:
        tooLongValueReply == ErrorReply.VALUE_TOO_LONG

        when: 'the key and the value length are checked in the cross worker path too'
        mGroup.crossRequestWorker = true
        def crossTooLongKeyReply = mGroup.execute('mset >key value1')
        then:
        crossTooLongKeyReply == ErrorReply.KEY_TOO_LONG

        when:
        def crossTooLongValueReply = mGroup.execute('mset key1 >value')
        then:
        crossTooLongValueReply == ErrorReply.VALUE_TOO_LONG

        cleanup:
        eventloop.breakEventloop()
    }

    def 'test msetnx'() {
        given:
        def data5 = new byte[5][]
        data5[1] = 'a'.bytes
        data5[2] = '1'.bytes
        data5[3] = 'b'.bytes
        data5[4] = '2'.bytes

        def inMemoryGetSet = new InMemoryGetSet()

        def mGroup = new MGroup('msetnx', data5, null)
        mGroup.byPassGetSet = inMemoryGetSet
        mGroup.from(BaseCommand.mockAGroup())

        when:
        mGroup.slotWithKeyHashListParsed = _MGroup.parseSlots('msetnx', data5, mGroup.slotNumber)
        inMemoryGetSet.remove(slot, 'a')
        inMemoryGetSet.remove(slot, 'b')
        def reply = mGroup.msetnx()
        then:
        reply == IntegerReply.REPLY_1

        when:
        def valA = mGroup.get(mGroup.slotWithKeyHashListParsed[0])
        def valB = mGroup.get(mGroup.slotWithKeyHashListParsed[1])
        then:
        valA == '1'.bytes
        valB == '2'.bytes

        when:
        reply = mGroup.msetnx()
        then:
        reply == IntegerReply.REPLY_0

        when:
        data5[1] = 'aa'.bytes
        data5[2] = '11'.bytes
        data5[3] = 'bb'.bytes
        data5[4] = '22'.bytes
        mGroup.slotWithKeyHashListParsed = _MGroup.parseSlots('msetnx', data5, mGroup.slotNumber)
        def eventloop = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        eventloop.keepAlive(true)
        Thread.start {
            eventloop.run()
        }
        LocalPersist.instance.addOneSlot(slot, eventloop)
        def eventloopCurrent = Eventloop.builder()
                .withCurrentThread()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        mGroup.crossRequestWorker = true
        reply = mGroup.msetnx()
        eventloopCurrent.run()
        then:
        reply instanceof AsyncReply
        (reply as AsyncReply).future.get(10, TimeUnit.SECONDS) == IntegerReply.REPLY_1

        when:
        valA = mGroup.get(mGroup.slotWithKeyHashListParsed[0])
        valB = mGroup.get(mGroup.slotWithKeyHashListParsed[1])
        then:
        valA == '11'.bytes
        valB == '22'.bytes

        when:
        // aa already exists
        data5[1] = 'aa'.bytes
        data5[2] = '11'.bytes
        data5[3] = 'cc'.bytes
        data5[4] = '33'.bytes
        mGroup.slotWithKeyHashListParsed = _MGroup.parseSlots('msetnx', data5, mGroup.slotNumber)
        mGroup.crossRequestWorker = true
        reply = mGroup.msetnx()
        eventloopCurrent.run()
        then:
        reply instanceof AsyncReply
        (reply as AsyncReply).future.get(10, TimeUnit.SECONDS) == IntegerReply.REPLY_0

        when:
        def data4 = new byte[4][]
        mGroup.data = data4
        reply = mGroup.msetnx()
        then:
        reply == ErrorReply.FORMAT

        when: 'a key that is created while the msetnx is running must not be overwritten'
        def raceData = new byte[3][]
        raceData[0] = 'msetnx'.bytes
        raceData[1] = 'race'.bytes
        raceData[2] = 'AAA'.bytes
        def concurrentStore = new ConcurrentWriteStore()
        concurrentStore.slotEventloop = eventloop
        concurrentStore.triggerKey = 'race'
        def concurrentCv = Mock.prepareCompressedValueList(1)[0]
        concurrentCv.dictSeqOrSpType = CompressedValue.SP_TYPE_SHORT_STRING
        concurrentCv.compressedData = 'BBB'.bytes
        concurrentStore.concurrentValue = concurrentCv
        def raceGroup = new MGroup('msetnx', null, null)
        raceGroup.setData(raceData)
        raceGroup.byPassGetSet = concurrentStore
        raceGroup.from(BaseCommand.mockAGroup())
        raceGroup.slotWithKeyHashListParsed = raceGroup.parseSlots('msetnx', raceData, raceGroup.slotNumber)
        raceGroup.crossRequestWorker = true
        def raceReply = null
        // the command runs on a reactor, like the server does, so the completion is bounced back to it
        eventloopCurrent.execute {
            raceReply = raceGroup.msetnx()
        }
        eventloopCurrent.run()
        def raceFuture = (raceReply as AsyncReply).future
        def raceDeadline = System.currentTimeMillis() + 10000
        while (!raceFuture.isDone() && System.currentTimeMillis() < raceDeadline) {
            eventloopCurrent.run()
            Thread.sleep(10)
        }
        then:
        raceFuture.get(5, TimeUnit.SECONDS) == IntegerReply.REPLY_0
        concurrentStore.map.get('race') == concurrentCv

        when: 'a key that is too long is rejected'
        mGroup.crossRequestWorker = false
        def tooLongKeyReply = mGroup.execute('msetnx >key value1')
        then:
        tooLongKeyReply == ErrorReply.KEY_TOO_LONG

        when: 'a value that is too long is rejected'
        def tooLongValueReply = mGroup.execute('msetnx key1 >value')
        then:
        tooLongValueReply == ErrorReply.VALUE_TOO_LONG

        when: 'the key and the value length are checked in the cross worker path too'
        mGroup.crossRequestWorker = true
        def crossTooLongKeyReply = mGroup.execute('msetnx >key value1')
        then:
        crossTooLongKeyReply == ErrorReply.KEY_TOO_LONG

        when:
        def crossTooLongValueReply = mGroup.execute('msetnx key1 >value')
        then:
        crossTooLongValueReply == ErrorReply.VALUE_TOO_LONG

        cleanup:
        eventloop.breakEventloop()
    }

    def 'test migrate'() {
        given:
        if (!RedisServer.isBinExists()) {
            println 'skip test migrate, because redis server binary not exists'
            return
        }

        def redisServer = new RedisServer('test-migrate').noSave().randomPort()
        def harness = null
        Thread.start {
            redisServer.run()
        }

        and:
        def inMemoryGetSet = new InMemoryGetSet()

        def mGroup = new MGroup(null, null, null)
        mGroup.byPassGetSet = inMemoryGetSet
        mGroup.from(BaseCommand.mockAGroup())

        when: 'the migrate command must register the migrated keys, so the request is routed to the slot owner'
        def migrateData = new byte[9][]
        migrateData[0] = 'migrate'.bytes
        migrateData[1] = '127.0.0.1'.bytes
        migrateData[2] = redisServer.port.toString().bytes
        migrateData[3] = ''.bytes
        migrateData[4] = '0'.bytes
        migrateData[5] = '1000'.bytes
        migrateData[6] = 'keys'.bytes
        migrateData[7] = 'a'.bytes
        migrateData[8] = 'b'.bytes
        def parsedSlots = mGroup.parseSlots('migrate', migrateData, mGroup.slotNumber)
        then:
        parsedSlots.size() == 2
        parsedSlots[0].rawKey == 'a'
        parsedSlots[1].rawKey == 'b'

        when: 'the request handler parses the slots of a migrate request'
        def request = new Request(migrateData, false, false)
        request.setSlotNumber(mGroup.slotNumber)
        def requestHandler = new RequestHandler((byte) 0, (byte) 1, (short) 1, new SnowFlake(1, 1), Config.create())
        requestHandler.parseSlots(request)
        then:
        request.getSlotWithKeyHashList().size() == 2
        request.getSlotWithKeyHashList().get(0).rawKey == 'a'
        request.getSlotWithKeyHashList().get(1).rawKey == 'b'

        when: 'a migrate command line with an unknown option has no slots'
        def badMigrateData = migrateData.clone()
        badMigrateData[6] = 'foo'.bytes
        then:
        mGroup.parseSlots('migrate', badMigrateData, mGroup.slotNumber).size() == 0

        when: 'the copy option before the keys option does not hide the migrated keys'
        def copyMigrateData = new byte[10][]
        copyMigrateData[0] = 'migrate'.bytes
        copyMigrateData[1] = '127.0.0.1'.bytes
        copyMigrateData[2] = redisServer.port.toString().bytes
        copyMigrateData[3] = ''.bytes
        copyMigrateData[4] = '0'.bytes
        copyMigrateData[5] = '1000'.bytes
        copyMigrateData[6] = 'copy'.bytes
        copyMigrateData[7] = 'keys'.bytes
        copyMigrateData[8] = 'a'.bytes
        copyMigrateData[9] = 'b'.bytes
        then:
        mGroup.parseSlots('migrate', copyMigrateData, mGroup.slotNumber).size() == 2

        when: 'the replace option before the keys option does not hide the migrated keys'
        def replaceMigrateData = copyMigrateData.clone()
        replaceMigrateData[6] = 'replace'.bytes
        then:
        mGroup.parseSlots('migrate', replaceMigrateData, mGroup.slotNumber).size() == 2

        when: 'a migrate command line without the keys option has no slots'
        def noKeysData = new byte[7][]
        noKeysData[0] = 'migrate'.bytes
        noKeysData[1] = '127.0.0.1'.bytes
        noKeysData[2] = redisServer.port.toString().bytes
        noKeysData[3] = ''.bytes
        noKeysData[4] = '0'.bytes
        noKeysData[5] = '1000'.bytes
        noKeysData[6] = 'copy'.bytes
        then:
        mGroup.parseSlots('migrate', noKeysData, mGroup.slotNumber).size() == 0

        when: 'a migrate command line with too few arguments has no slots'
        def shortMigrateData = new byte[5][]
        shortMigrateData[0] = 'migrate'.bytes
        shortMigrateData[1] = '127.0.0.1'.bytes
        shortMigrateData[2] = redisServer.port.toString().bytes
        shortMigrateData[3] = ''.bytes
        shortMigrateData[4] = '0'.bytes
        then:
        mGroup.parseSlots('migrate', shortMigrateData, mGroup.slotNumber).size() == 0

        when:
        def reply = mGroup.execute('migrate 127.0.0.1 ' + redisServer.port + ' "" 0 1000 KEYS a b')
        then:
        reply == MGroup.NOKEY_REPLY

        when:
        def cvList = Mock.prepareCompressedValueList(2)
        def cv0 = cvList[0]
        def cv1 = cvList[1]
        cv0.dictSeqOrSpType = CompressedValue.SP_TYPE_SHORT_STRING
        cv0.compressedData = 'value0'.bytes
        cv1.dictSeqOrSpType = CompressedValue.SP_TYPE_SHORT_STRING
        cv1.compressedData = 'value1'.bytes
        inMemoryGetSet.put('a', cv0)
        inMemoryGetSet.put('b', cv1)
        reply = mGroup.execute('migrate 127.0.0.1 ' + redisServer.port + ' "" 0 1000 KEYS a b')
        def jedis = redisServer.initJedis('127.0.0.1', redisServer.port)
        then:
        reply == OKReply.INSTANCE
        jedis.get('a') == 'value0'
        jedis.get('b') == 'value1'

        when:
        jedis.del('a')
        jedis.del('b')
        // the migrate without the copy option deleted the source keys, put them back
        inMemoryGetSet.put('a', cv0)
        inMemoryGetSet.put('b', cv1)
        def eventloop = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        eventloop.keepAlive(true)
        Thread.start {
            eventloop.run()
        }
        LocalPersist.instance.addOneSlot(slot, eventloop)
        def eventloopCurrent = Eventloop.builder()
                .withCurrentThread()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        mGroup.crossRequestWorker = true
        reply = mGroup.execute('migrate 127.0.0.1 ' + redisServer.port + ' "" 0 1000 KEYS a b')
        eventloopCurrent.run()
        then:
        reply instanceof AsyncReply
        (reply as AsyncReply).future.get(10, TimeUnit.SECONDS) == OKReply.INSTANCE
        jedis.get('a') == 'value0'
        jedis.get('b') == 'value1'

        when: 'a key with a type that can not be dumped is skipped in the local path'
        def hllCv = Mock.prepareCompressedValueList(1)[0]
        hllCv.dictSeqOrSpType = CompressedValue.SP_TYPE_HLL
        inMemoryGetSet.put('hll', hllCv)
        mGroup.crossRequestWorker = false
        def hllReply = mGroup.execute('migrate 127.0.0.1 ' + redisServer.port + ' "" 0 1000 KEYS hll')
        then:
        hllReply == MGroup.NOKEY_REPLY

        when: 'a key with a type that can not be dumped is skipped in the cross worker path'
        mGroup.crossRequestWorker = true
        def hllReply2 = mGroup.execute('migrate 127.0.0.1 ' + redisServer.port + ' "" 0 1000 KEYS hll')
        eventloopCurrent.run()
        then:
        hllReply2 instanceof AsyncReply
        (hllReply2 as AsyncReply).future.get(10, TimeUnit.SECONDS) == MGroup.NOKEY_REPLY

        when: 'a key with an empty collection is skipped in the local path'
        def emptySetCv = Mock.prepareCompressedValueList(1)[0]
        emptySetCv.dictSeqOrSpType = CompressedValue.SP_TYPE_SET
        emptySetCv.compressedData = new RedisHashKeys().encodeButDoNotCompress()
        inMemoryGetSet.put('emptyset', emptySetCv)
        mGroup.crossRequestWorker = false
        def emptySetReply = mGroup.execute('migrate 127.0.0.1 ' + redisServer.port + ' "" 0 1000 KEYS emptyset')
        then:
        emptySetReply == MGroup.NOKEY_REPLY

        when: 'a key with an empty collection is skipped in the cross worker path'
        mGroup.crossRequestWorker = true
        def emptySetReply2 = mGroup.execute('migrate 127.0.0.1 ' + redisServer.port + ' "" 0 1000 KEYS emptyset')
        eventloopCurrent.run()
        then:
        emptySetReply2 instanceof AsyncReply
        (emptySetReply2 as AsyncReply).future.get(10, TimeUnit.SECONDS) == MGroup.NOKEY_REPLY

        when: 'a key that does not exist is skipped in the cross worker path'
        mGroup.crossRequestWorker = true
        def missingKeyReply = mGroup.execute('migrate 127.0.0.1 ' + redisServer.port + ' "" 0 1000 KEYS nosuchkey')
        eventloopCurrent.run()
        then:
        missingKeyReply instanceof AsyncReply
        (missingKeyReply as AsyncReply).future.get(10, TimeUnit.SECONDS) == MGroup.NOKEY_REPLY

        when: 'migrate without the copy option must delete the source key'
        def cvC = Mock.prepareCompressedValueList(1)[0]
        cvC.dictSeqOrSpType = CompressedValue.SP_TYPE_SHORT_STRING
        cvC.compressedData = 'valuec'.bytes
        inMemoryGetSet.put('c', cvC)
        mGroup.crossRequestWorker = false
        def noCopyReply = mGroup.execute('migrate 127.0.0.1 ' + redisServer.port + ' "" 0 1000 KEYS c')
        then:
        noCopyReply == OKReply.INSTANCE
        inMemoryGetSet.getBuf(slot, 'c', 0, 0L) == null

        when: 'migrate with the copy option must keep the source key'
        def cvD = Mock.prepareCompressedValueList(1)[0]
        cvD.dictSeqOrSpType = CompressedValue.SP_TYPE_SHORT_STRING
        cvD.compressedData = 'valued'.bytes
        inMemoryGetSet.put('d', cvD)
        def copyReply = mGroup.execute('migrate 127.0.0.1 ' + redisServer.port + ' "" 0 1000 COPY KEYS d')
        then:
        copyReply == OKReply.INSTANCE
        inMemoryGetSet.getBuf(slot, 'd', 0, 0L) != null

        when: 'migrate with the copy and the replace options must keep the source key'
        def cvE = Mock.prepareCompressedValueList(1)[0]
        cvE.dictSeqOrSpType = CompressedValue.SP_TYPE_SHORT_STRING
        cvE.compressedData = 'valuee'.bytes
        inMemoryGetSet.put('e', cvE)
        def copyReplaceReply = mGroup.execute('migrate 127.0.0.1 ' + redisServer.port + ' "" 0 1000 COPY REPLACE KEYS e')
        then:
        copyReplaceReply == OKReply.INSTANCE
        inMemoryGetSet.getBuf(slot, 'e', 0, 0L) != null

        when: 'migrate without the copy option in the cross worker path must delete the source key'
        def cvF = Mock.prepareCompressedValueList(1)[0]
        cvF.dictSeqOrSpType = CompressedValue.SP_TYPE_SHORT_STRING
        cvF.compressedData = 'valuef'.bytes
        inMemoryGetSet.put('f', cvF)
        mGroup.crossRequestWorker = true
        def crossNoCopyReply = mGroup.execute('migrate 127.0.0.1 ' + redisServer.port + ' "" 0 1000 KEYS f')
        // the reply waits for the source removal on the owner, so this loop takes two continuations
        resolveOnLoop(crossNoCopyReply, eventloopCurrent)
        then:
        crossNoCopyReply instanceof AsyncReply
        (crossNoCopyReply as AsyncReply).future.get(10, TimeUnit.SECONDS) == OKReply.INSTANCE
        inMemoryGetSet.getBuf(slot, 'f', 0, 0L) == null

        when: 'migrate with the copy option in the cross worker path must keep the source key'
        def cvG = Mock.prepareCompressedValueList(1)[0]
        cvG.dictSeqOrSpType = CompressedValue.SP_TYPE_SHORT_STRING
        cvG.compressedData = 'valueg'.bytes
        inMemoryGetSet.put('g', cvG)
        def crossCopyReply = mGroup.execute('migrate 127.0.0.1 ' + redisServer.port + ' "" 0 1000 COPY REPLACE KEYS g')
        eventloopCurrent.run()
        then:
        crossCopyReply instanceof AsyncReply
        (crossCopyReply as AsyncReply).future.get(10, TimeUnit.SECONDS) == OKReply.INSTANCE

        inMemoryGetSet.getBuf(slot, 'g', 0, 0L) != null

        when: 'migrate with the auth option to a password protected destination'
        def authRedisServer = new RedisServer('test-migrate-auth').noSave().randomPort().args('--requirepass', 'secret')
        Thread.start {
            authRedisServer.run()
        }
        def authJedis = initAuthJedis('127.0.0.1', authRedisServer.port, 'secret')
        def cvH = Mock.prepareCompressedValueList(1)[0]
        cvH.dictSeqOrSpType = CompressedValue.SP_TYPE_SHORT_STRING
        cvH.compressedData = 'valueh'.bytes
        inMemoryGetSet.put('h', cvH)
        mGroup.crossRequestWorker = false
        def authReply = mGroup.execute('migrate 127.0.0.1 ' + authRedisServer.port + ' "" 0 1000 AUTH secret KEYS h')
        then:
        authReply == OKReply.INSTANCE
        authJedis.get('h') == 'valueh'

        when: 'migrate with the auth2 option to a password protected destination'
        def cvI = Mock.prepareCompressedValueList(1)[0]
        cvI.dictSeqOrSpType = CompressedValue.SP_TYPE_SHORT_STRING
        cvI.compressedData = 'valuei'.bytes
        inMemoryGetSet.put('i', cvI)
        def auth2Reply = mGroup.execute('migrate 127.0.0.1 ' + authRedisServer.port + ' "" 0 1000 AUTH2 default secret KEYS i')
        then:
        auth2Reply == OKReply.INSTANCE
        authJedis.get('i') == 'valuei'

        when: 'the auth option without a password is a syntax error'
        def authNoPasswordReply = mGroup.execute('migrate 127.0.0.1 ' + redisServer.port + ' "" 0 1000 AUTH')
        then:
        authNoPasswordReply == ErrorReply.SYNTAX

        when: 'the auth2 option without a password is a syntax error'
        def auth2NoPasswordReply = mGroup.execute('migrate 127.0.0.1 ' + redisServer.port + ' "" 0 1000 AUTH2 default')
        then:
        auth2NoPasswordReply == ErrorReply.SYNTAX

        when: 'migrate the single key form, the key argument is the key to migrate'
        def cvJ = Mock.prepareCompressedValueList(1)[0]
        cvJ.dictSeqOrSpType = CompressedValue.SP_TYPE_SHORT_STRING
        cvJ.compressedData = 'valuej'.bytes
        inMemoryGetSet.put('j', cvJ)
        mGroup.crossRequestWorker = false
        def singleKeyReply = mGroup.execute('migrate 127.0.0.1 ' + redisServer.port + ' j 0 1000')
        then:
        singleKeyReply == OKReply.INSTANCE
        jedis.get('j') == 'valuej'

        when: 'the single key form with an empty key argument is a syntax error'
        def emptyKeyReply = mGroup.execute('migrate 127.0.0.1 ' + redisServer.port + ' "" 0 1000')
        then:
        emptyKeyReply == ErrorReply.SYNTAX

        when: 'the key argument must be empty when the keys option is used'
        def notEmptyKeyReply = mGroup.execute('migrate 127.0.0.1 ' + redisServer.port + ' notempty 0 1000 KEYS a')
        then:
        notEmptyKeyReply instanceof ErrorReply
        notEmptyKeyReply.getMessage() == 'When using MIGRATE KEYS option, the key argument must be set to the empty string'

        when: 'the destination already has the key and the replace option is not used'
        jedis.set('busy', 'old')
        def cvBusy = Mock.prepareCompressedValueList(1)[0]
        cvBusy.dictSeqOrSpType = CompressedValue.SP_TYPE_SHORT_STRING
        cvBusy.compressedData = 'newvalue'.bytes
        inMemoryGetSet.put('busy', cvBusy)
        mGroup.crossRequestWorker = false
        def busyReply = mGroup.execute('migrate 127.0.0.1 ' + redisServer.port + ' "" 0 1000 KEYS busy')
        then:
        busyReply instanceof ErrorReply
        busyReply.getMessage() == 'Target instance replied with error: BUSYKEY Target key name already exists.'
        jedis.get('busy') == 'old'

        when: 'the destination error in the cross worker path must answer an error reply'
        mGroup.crossRequestWorker = true
        def busyReply2 = mGroup.execute('migrate 127.0.0.1 ' + redisServer.port + ' "" 0 1000 KEYS busy')
        eventloopCurrent.run()
        then:
        busyReply2 instanceof AsyncReply
        (busyReply2 as AsyncReply).future.get(10, TimeUnit.SECONDS) instanceof ErrorReply

        when: 'the timeout is not an integer'
        mGroup.crossRequestWorker = false
        def badTimeoutReply = mGroup.execute('migrate 127.0.0.1 ' + redisServer.port + ' "" 0 xyz KEYS a')
        then:
        badTimeoutReply instanceof ErrorReply
        badTimeoutReply.getMessage() == 'value is not an integer or out of range'

        when: 'the destination db is not an integer'
        def badDbReply = mGroup.execute('migrate 127.0.0.1 ' + redisServer.port + ' "" abc 1000 KEYS a')
        then:
        badDbReply instanceof ErrorReply
        badDbReply.getMessage() == 'value is not an integer or out of range'

        when: 'the port is not an integer'
        def badPortReply = mGroup.execute('migrate 127.0.0.1 abc "" 0 1000 KEYS a')
        then:
        badPortReply instanceof ErrorReply
        badPortReply.getMessage() == 'value is not an integer or out of range'

        when: 'a timeout that is not positive uses the default timeout of redis'
        def cvTimeout = Mock.prepareCompressedValueList(1)[0]
        cvTimeout.dictSeqOrSpType = CompressedValue.SP_TYPE_SHORT_STRING
        cvTimeout.compressedData = 'valuetimeout'.bytes
        inMemoryGetSet.put('timeoutkey', cvTimeout)
        def zeroTimeoutReply = mGroup.execute('migrate 127.0.0.1 ' + redisServer.port + ' "" 0 0 KEYS timeoutkey')
        then:
        zeroTimeoutReply == OKReply.INSTANCE

        when: 'a negative timeout uses the default timeout of redis'
        def cvNegativeTimeout = Mock.prepareCompressedValueList(1)[0]
        cvNegativeTimeout.dictSeqOrSpType = CompressedValue.SP_TYPE_SHORT_STRING
        cvNegativeTimeout.compressedData = 'valuenegativetimeout'.bytes
        inMemoryGetSet.put('negativetimeoutkey', cvNegativeTimeout)
        def negativeTimeoutReply = mGroup.execute('migrate 127.0.0.1 ' + redisServer.port + ' "" 0 -1 KEYS negativetimeoutkey')
        then:
        negativeTimeoutReply == OKReply.INSTANCE

        when: 'the auth option without the keys option is a syntax error'
        def authNoKeysReply = mGroup.execute('migrate 127.0.0.1 ' + redisServer.port + ' "" 0 1000 AUTH secret')
        then:
        authNoKeysReply == ErrorReply.SYNTAX

        when: 'the keys option without any key is a syntax error'
        def noKeysReply = mGroup.execute('migrate 127.0.0.1 ' + redisServer.port + ' "" 0 1000 KEYS')
        then:
        noKeysReply == ErrorReply.SYNTAX

        when: 'an unknown option is a syntax error'
        def unknownOptionReply = mGroup.execute('migrate 127.0.0.1 ' + redisServer.port + ' "" 0 1000 foo KEYS a')
        then:
        unknownOptionReply == ErrorReply.SYNTAX

        when: 'the destination is not reachable'
        def unreachableReply = mGroup.execute('migrate 127.0.0.1 1 "" 0 1000 KEYS a')
        then:
        unreachableReply instanceof ErrorReply

        when: 'P1 regression: failed AUTH or SELECT in migrate must close the Jedis connection'
        def authClientsBefore = authJedis.clientList().readLines().findAll { !it.isBlank() }.size()
        def authFailReplies = (1..5).collect {
            mGroup.execute('migrate 127.0.0.1 ' + authRedisServer.port + ' "" 0 1000 AUTH wrongpass KEYS a')
        }
        def selectClientsBefore = jedis.clientList().readLines().findAll { !it.isBlank() }.size()
        def selectFailReplies = (1..5).collect {
            mGroup.execute('migrate 127.0.0.1 ' + redisServer.port + ' "" 999999 1000 KEYS a')
        }
        int authClientsAfter = -1
        int selectClientsAfter = -1
        long waitDeadline = System.currentTimeMillis() + 3000L
        while (System.currentTimeMillis() < waitDeadline) {
            authClientsAfter = authJedis.clientList().readLines().findAll { !it.isBlank() }.size()
            selectClientsAfter = jedis.clientList().readLines().findAll { !it.isBlank() }.size()
            if (authClientsAfter == authClientsBefore && selectClientsAfter == selectClientsBefore) {
                break
            }
            Thread.sleep(20)
        }
        then:
        authFailReplies.every { it instanceof ErrorReply }
        selectFailReplies.every { it instanceof ErrorReply }
        authClientsAfter == authClientsBefore
        selectClientsAfter == selectClientsBefore

        when: 'a migrate without copy crosses workers and the owner of the source key is held right after the dump'
        harness = new MultiWorkerTestHarness(2, (short) 2)
        def localPersist = LocalPersist.instance
        String srcKey = harness.keyForWorker(1, 'migrate-src')
        def srcSlot = BaseCommand.slot(srcKey, 2 as short).slot()
        harness.seedString(srcKey, 'src-value')
        harness.runOnWorker(1) { localPersist.oneSlot(srcSlot).dynConfig.setBinlogOn(true) }
        def holdGate = new CountDownLatch(1)
        def holdRunning = new CountDownLatch(1)
        long handoffsBefore = SlotHub.handoffCount()
        harness.loops[1].execute {
            // once the migrate handed its dump to this worker, the hold queues up right behind that dump
            MultiWorkerTestHarness.awaitTrue({ SlotHub.handoffCount() > handoffsBefore }, 10)
            harness.loops[1].execute {
                holdRunning.countDown()
                holdGate.await()
            }
        }
        def crossGroup = new MGroup(null, null, null)
        crossGroup.from(BaseCommand.mockAGroup((byte) 0, (byte) 2, (short) 2))
        def crossData = ['migrate', '127.0.0.1', redisServer.port.toString(), '', '0', '1000', 'keys', srcKey]
                .collect { it.bytes } as byte[][]
        def crossRequest = new Request(crossData, false, false)
        crossRequest.setSlotNumber((short) 2)
        crossGroup.resetContext('migrate', crossData, null, crossRequest)
        crossGroup.crossRequestWorker = true
        def crossResult = new AtomicReference<CommandResult>()
        def crossDone = new CountDownLatch(1)
        harness.loops[0].execute {
            def result = crossGroup.handle()
            crossResult.set(result)
            if (result instanceof AsyncReply) {
                result.future.whenComplete { r, e -> crossDone.countDown() }
            } else {
                crossDone.countDown()
            }
        }
        assert holdRunning.await(10, TimeUnit.SECONDS)

        then: 'the reply waits for the source removal, which still waits for its held owner'
        crossDone.await(300, TimeUnit.MILLISECONDS) == false

        when: 'the owner is released'
        holdGate.countDown()

        then: 'the reply is OK, the source key is removed and its LSN is attributed on the request'
        MultiWorkerTestHarness.awaitReply(crossResult.get(), 10) == OKReply.INSTANCE
        harness.readStringOnOwner(srcKey) == null
        def attributedLsns = [:]
        if (crossRequest.writeLsn() > 0L) {
            attributedLsns[crossRequest.writeSlot()] = crossRequest.writeLsn()
        }
        if (crossRequest.extraWrites() != null) {
            crossRequest.extraWrites().each { attributedLsns[it.slot()] = it.lsn() }
        }
        def headLsn = new CompletableFuture<Long>()
        harness.loops[1].execute { headLsn.complete(localPersist.oneSlot(srcSlot).seqBinlog.headLsn()) }
        attributedLsns[srcSlot] == headLsn.get(5, TimeUnit.SECONDS)
        attributedLsns[srcSlot] > 0L


        when: 'the source slot is readonly, so the removal of a migrated key fails on its owner'
        String readonlyKey = harness.keyForWorker(1, 'migrate-readonly')
        def readonlySlot = BaseCommand.slot(readonlyKey, 2 as short).slot()
        harness.seedString(readonlyKey, 'readonly-value')
        harness.runOnWorker(1) { localPersist.oneSlot(readonlySlot).setReadonly(true) }
        def readonlyGroup = new MGroup(null, null, null)
        readonlyGroup.from(BaseCommand.mockAGroup((byte) 0, (byte) 2, (short) 2))
        readonlyGroup.crossRequestWorker = true
        def readonlyFailure = new AtomicReference<Throwable>()
        def readonlyDone = new CountDownLatch(1)
        harness.loops[0].execute {
            def result = readonlyGroup.execute('migrate 127.0.0.1 ' + redisServer.port + ' "" 0 1000 KEYS ' + readonlyKey)
            if (result instanceof AsyncReply) {
                result.future.whenComplete { r, e -> readonlyFailure.set(e); readonlyDone.countDown() }
            } else {
                readonlyFailure.set(new IllegalStateException('unexpected sync reply ' + result))
                readonlyDone.countDown()
            }
        }
        assert readonlyDone.await(10, TimeUnit.SECONDS)

        then: 'the failed removal is reported instead of an OK that leaves the key on the source'
        readonlyFailure.get() != null
        (readonlyFailure.get() instanceof ReadonlyException) ||
                (readonlyFailure.get()?.cause instanceof ReadonlyException)

        cleanup:
        harness?.stop()
        jedis.close()
        redisServer.stop()
        authJedis?.close()
        authRedisServer.stop()
    }

    /**
     * A mock store that writes a concurrent value into the store when the trigger key is read,
     * to simulate a client that creates the key while a command is running.
     */
    static class ConcurrentWriteStore implements ByPassGetSet {
        final Map<String, CompressedValue> map = new ConcurrentHashMap<String, CompressedValue>()
        Eventloop slotEventloop
        String triggerKey
        CompressedValue concurrentValue
        boolean armed = true

        @Override
        void put(short slot, String key, int bucketIndex, CompressedValue cv) {
            map.put(key, cv)
        }

        @Override
        boolean remove(short slot, String key) {
            return map.remove(key) != null
        }

        @Override
        OneSlot.BufOrCompressedValue getBuf(short slot, String key, int bucketIndex, long keyHash) {
            var cv = map.get(key)
            if (cv == null && armed && key == triggerKey) {
                armed = false
                // queue the concurrent write on the slot eventloop, it runs after the current task
                slotEventloop.execute {
                    map.put(triggerKey, concurrentValue)
                }
            }
            return cv == null ? null : new OneSlot.BufOrCompressedValue(null, cv)
        }
    }

    /**
     * Pumps the calling thread's loop until an async command result completed, so every continuation bounced
     * back to this thread runs, however many hops the command takes.
     */
    private static void resolveOnLoop(CommandResult result, Eventloop loop) {
        if (result instanceof AsyncReply) {
            def future = (result as AsyncReply).future
            long deadline = System.currentTimeMillis() + 10_000
            while (!future.isDone() && System.currentTimeMillis() < deadline) {
                loop.run()
                Thread.sleep(1)
            }
        }
    }

    private static Jedis initAuthJedis(String host, int port, String password) {
        for (int i = 0; i < 20; i++) {
            try {
                def jedis = new Jedis(host, port)
                jedis.auth(password)
                jedis.ping()
                return jedis
            } catch (Exception ignored) {
                Thread.sleep(500)
            }
        }
        throw new RuntimeException('redis server with password is not ready')
    }

    def 'test m group runs on two bound workers'() {
        given: 'a fresh 2-worker harness'
        def harness = new MultiWorkerTestHarness(2, (short) 4)
        def localPersist = LocalPersist.instance
        harness.assertEverySlotBound()
        def mGroup = new MGroup(null, null, null)
        mGroup.from(BaseCommand.mockAGroup((byte) 0, (byte) 2, (short) 4))

        when: 'mget fans out from worker 0 to a key owned by worker 1'
        def k0 = harness.keyForWorker(0, 'mget')
        def k1 = harness.keyForWorker(1, 'mget')
        harness.seedString(k0, 'v0')
        harness.seedString(k1, 'v1')
        mGroup.crossRequestWorker = true
        def before = MultiWorkerTestHarness.handoffCount()
        def reply = MultiWorkerTestHarness.awaitReply(
                harness.runOnWorker(0) { mGroup.execute("mget ${k0} ${k1}") })

        then: 'the reply type and value are exact'
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.collect { (it as BulkReply).asString() } == ['v0', 'v1']

        and: 'a cross-slot SlotHub hand-off really was dispatched'
        MultiWorkerTestHarness.handoffCount() > before

        and: 'the two slot owners are on pairwise distinct threads'
        harness.owners.collect { it.ownerThreadId() }.toSet().size() == 2

        cleanup:
        harness.stop()
    }
}
