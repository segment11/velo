package io.velo.command

import java.util.concurrent.TimeUnit

import io.activej.config.Config
import redis.clients.jedis.Jedis
import spock.lang.Specification

import io.velo.BaseCommand
import io.velo.ConfForGlobal
import io.velo.ConfForSlot
import io.velo.Dict
import io.velo.DictMap
import io.velo.MultiWorkerTestHarness
import io.velo.ShardOwner
import io.velo.SlotHub
import io.velo.SnowFlake
import io.velo.TrainSampleJob
import io.velo.persist.Consts
import io.velo.persist.LocalPersist
import io.velo.persist.LocalPersistTest
import io.velo.persist.Mock
import io.velo.persist.OneSlot
import io.velo.persist.Wal
import io.velo.repl.cluster.MultiShard
import io.velo.repl.cluster.Shard
import io.velo.reply.AsyncReply
import io.velo.reply.BulkReply
import io.velo.reply.ErrorReply
import io.velo.reply.IntegerReply
import io.velo.reply.MultiBulkReply
import io.velo.reply.NilReply
import io.velo.reply.OKReply

class ManageCommandTest extends Specification {
    def _ManageCommand = new ManageCommand()

    final short slot = 0

    def 'test parse slot'() {
        given:
        def data1 = new byte[1][]

        expect:
        _ManageCommand.parseSlots('manage', data1, 1).size() == 0

        when:
        def data5 = new byte[5][]
        data5[1] = 'slot'.bytes
        data5[2] = '0'.bytes
        data5[3] = 'sub_cmd'.bytes
        def sList = _ManageCommand.parseSlots('manage', data5, 1)
        then:
        sList.size() == 1

        when:
        data5[2] = '8192'.bytes
        data5[3] = 'migrate_from'.bytes
        sList = _ManageCommand.parseSlots('manage', data5, 1)
        then:
        sList.size() == 1
        sList[0].slot() == 0

        when:
        data5[2] = 'a'.bytes
        sList = _ManageCommand.parseSlots('manage', data5, 1)
        then:
        sList.size() == 0

        when:
        // 4-arg single-slot manage subcommands must route to the target slot worker
        def data4 = new byte[4][]
        data4[1] = 'slot'.bytes
        data4[2] = '0'.bytes
        data4[3] = 'view-metrics'.bytes
        sList = _ManageCommand.parseSlots('manage', data4, 2)
        then:
        sList.size() == 1
        sList[0].slot() == 0

        when:
        // out-of-range or negative slot indices must not route to invalid slot workers
        data4[2] = '-1'.bytes
        def negList = _ManageCommand.parseSlots('manage', data4, 2)
        data4[2] = '2'.bytes
        def oobList = _ManageCommand.parseSlots('manage', data4, 2)
        data4[2] = '16384'.bytes
        data4[3] = 'migrate_from'.bytes
        def oobMigrateList = _ManageCommand.parseSlots('manage', data4, 2)
        then:
        negList.size() == 0
        oobList.size() == 0
        oobMigrateList.size() == 0

        when:
        // migrate_from_abort is valid at 4 args
        data4[2] = '0'.bytes
        data4[3] = 'migrate_from_abort'.bytes
        sList = _ManageCommand.parseSlots('manage', data4, 1)
        then:
        sList.size() == 1

        when:
        data4[1] = 'xxx'.bytes
        sList = _ManageCommand.parseSlots('manage', data4, 1)
        then:
        sList.size() == 0
    }

    def 'test handle'() {
        given:
        def data1 = new byte[1][]

        def mGroup = new MGroup('manage', data1, null)
        mGroup.from(BaseCommand.mockAGroup())
        def manage = new ManageCommand(mGroup)

        when:
        def reply = manage.handle()
        then:
        reply == ErrorReply.FORMAT

        when:
        def data2 = new byte[2][]
        data2[1] = 'debug'.bytes
        manage.data = data2
        reply = manage.handle()
        then:
        reply == ErrorReply.FORMAT

        when:
        data2[1] = 'dyn-config'.bytes
        reply = manage.handle()
        then:
        reply == ErrorReply.FORMAT

        when:
        data2[1] = 'dict'.bytes
        reply = manage.handle()
        then:
        reply == ErrorReply.FORMAT

        when:
        data2[1] = 'index'.bytes
        reply = manage.handle()
        then:
        reply == ErrorReply.FORMAT

        when:
        data2[1] = 'slot'.bytes
        reply = manage.handle()
        then:
        reply == ErrorReply.FORMAT

        when:
        data2[1] = 'zzz'.bytes
        reply = manage.handle()
        then:
        reply == NilReply.INSTANCE
    }

    def 'test debug'() {
        given:
        def data4 = new byte[4][]

        def mGroup = new MGroup('manage', data4, null)
        mGroup.from(BaseCommand.mockAGroup())
        def manage = new ManageCommand(mGroup)
        manage.from(mGroup)

        when:
        data4[2] = 'calc-key-hash'.bytes
        data4[3] = 'key:0'.bytes
        def reply = manage.debug()
        println((reply as BulkReply).asString())
        then:
        reply instanceof BulkReply

        when:
        def data5 = new byte[5][]
        data5[2] = 'calc-key-hash'.bytes
        manage.data = data5
        reply = manage.debug()
        then:
        reply == ErrorReply.FORMAT

        when:
        data5[2] = 'log-switch'.bytes
        data5[3] = 'logCmd'.bytes
        data5[4] = 'true'.bytes
        manage.data = data5
        reply = manage.debug()
        then:
        reply == OKReply.INSTANCE

        when:
        data5[4] = '1'.bytes
        reply = manage.debug()
        then:
        reply == OKReply.INSTANCE

        when:
        data5[3] = 'logMerge'.bytes
        reply = manage.debug()
        then:
        reply == OKReply.INSTANCE

        when:
        data5[3] = 'logTrainDict'.bytes
        reply = manage.debug()
        then:
        reply == OKReply.INSTANCE

        when:
        data5[3] = 'logRestore'.bytes
        reply = manage.debug()
        then:
        reply == OKReply.INSTANCE

        when:
        data5[3] = 'xxx'.bytes
        reply = manage.debug()
        then:
        reply == OKReply.INSTANCE

        when:
        data5[2] = 'key-analysis'.bytes
        reply = manage.debug()
        then:
        reply == ErrorReply.FORMAT

        when:
        data4[2] = 'log-switch'.bytes
        manage.data = data4
        reply = manage.debug()
        then:
        reply == ErrorReply.FORMAT

        when:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.startIndexHandlerPool()
        data4[2] = 'key-analysis'.bytes
        reply = manage.debug()
        then:
        reply instanceof AsyncReply
        (reply as AsyncReply).future.get(5, TimeUnit.SECONDS) == MultiBulkReply.EMPTY

        when:
        localPersist.indexHandlerPool.keyAnalysisHandler.innerTask.addTopKPrefixCount('test:', 0)
        reply = manage.debug()
        then:
        reply instanceof AsyncReply
        def kaReply = (reply as AsyncReply).future.get(5, TimeUnit.SECONDS)
        kaReply instanceof MultiBulkReply
        (kaReply as MultiBulkReply).replies.length == 1

        when:
        data4[2] = 'xxx'.bytes
        reply = manage.debug()
        then:
        reply == ErrorReply.SYNTAX

        when:
        def data1 = new byte[1][]
        manage.data = data1
        reply = manage.debug()
        then:
        reply == ErrorReply.FORMAT

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test dyn-config'() {
        given:
        def data4 = new byte[4][]

        def mGroup = new MGroup('manage', data4, null)
        mGroup.from(BaseCommand.mockAGroup())
        def manage = new ManageCommand(mGroup)
        manage.from(mGroup)

        and:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        when:
        data4[1] = 'dyn-config'.bytes
        data4[2] = 'testKey'.bytes
        data4[3] = '1'.bytes
        def reply = manage.dynConfig()
        then:
        reply instanceof AsyncReply
        (reply as AsyncReply).future.get(5, TimeUnit.SECONDS) == OKReply.INSTANCE

        when:
        data4[2] = 'unknown_key'.bytes
        data4[3] = 'value'.bytes
        reply = manage.dynConfig()
        then:
        reply instanceof AsyncReply
        def errReply = (reply as AsyncReply).future.get(5, TimeUnit.SECONDS)
        errReply instanceof ErrorReply
        (errReply as ErrorReply).message.contains('unknown_key')
        oneSlot.dynConfig.get('unknown_key') == null

        when:
        def data1 = new byte[1][]
        manage.data = data1
        reply = manage.dynConfig()
        then:
        reply == ErrorReply.FORMAT

        cleanup:
        oneSlot.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test dict'() {
        given:
        def data4 = new byte[4][]

        def mGroup = new MGroup('manage', data4, null)
        mGroup.from(BaseCommand.mockAGroup())
        def manage = new ManageCommand(mGroup)
        manage.from(mGroup)

        and:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        and:
        def dictMap = DictMap.instance
        dictMap.initDictMap(Consts.testDir)

        def dict = new Dict()
        dict.dictBytes = 'test'.bytes
        dict.seq = 2
        dict.createdTime = System.currentTimeMillis()
        dictMap.putDict('key:', dict)

        when:
        data4[1] = 'dict'.bytes
        data4[2] = 'set-key-prefix-or-suffix-groups'.bytes
        data4[3] = 'key:,xxx:'.bytes
        def reply = manage.dict()
        then:
        reply == OKReply.INSTANCE
        TrainSampleJob.keyPrefixOrSuffixGroupList == ['key:', 'xxx:']

        when:
        data4[3] = ''.bytes
        reply = manage.dict()
        then:
        reply == ErrorReply.SYNTAX

        when:
        data4[2] = 'view-dict-summary'.bytes
        reply = manage.dict()
        then:
        reply == ErrorReply.FORMAT

        when:
        data4[2] = 'output-dict-bytes'.bytes
        // use dict seq
        data4[3] = '2'.bytes
        reply = manage.dict()
        then:
        reply == OKReply.INSTANCE

        when:
        data4[2] = 'output-dict-bytes'.bytes
        // use dict seq, but not exists
        data4[3] = '3'.bytes
        reply = manage.dict()
        then:
        reply instanceof ErrorReply

        when:
        def data3 = new byte[3][]
        data3[1] = 'dict'.bytes
        data3[2] = 'view-dict-summary'.bytes
        manage.data = data3
        reply = manage.dict()
        println((reply as BulkReply).asString())
        then:
        reply instanceof BulkReply

        when:
        ShardOwner.bindOnWorkerThread(new ShardOwner(0, null))
        // train new dict
        def data15 = new byte[15][]
        data15[1] = 'dict'.bytes
        data15[2] = 'train-new-dict'.bytes
        data15[3] = 'key:'.bytes
        11.times {
            data15[it + 4] = ('aaaaabbbbbccccc' * 5).bytes
        }
        manage.data = data15
        reply = manage.dict()
        then:
        reply instanceof BulkReply
        Double.parseDouble((reply as BulkReply).asString()) < 1

        when:
        def data14 = new byte[14][]
        data14[1] = 'dict'.bytes
        data14[2] = 'train-new-dict'.bytes
        manage.data = data14
        reply = manage.dict()
        then:
        reply instanceof ErrorReply

        when:
        def data16 = new byte[16][]
        data16[1] = 'dict'.bytes
        data16[2] = 'train-new-dict-by-keys-in-redis'.bytes
        manage.data = data16
        reply = manage.dict()
        then:
        reply instanceof ErrorReply

        when:
        boolean doThisCase = Consts.checkConnectAvailable('localhost', 6379)
        if (doThisCase) {
            def jedis = new Jedis('localhost', 6379)
            jedis.del('a', 'b', 'c', 'd', 'e')
            jedis.set('a', 'aaaaaaaaaabbbbbbbbbbccccccccccdddddddddd')
            jedis.hset('b', 'f1', 'aaaaaaaaaabbbbbbbbbbccccccccccdddddddddd')
            jedis.hset('b', 'f2', 'aaaaaaaaaabbbbbbbbbbccccccccccdddddddddd')
            jedis.hset('b', 'f3', 'aaaaaaaaaabbbbbbbbbbccccccccccdddddddddd')
            jedis.lpush('c', 'aaaaaaaaaabbbbbbbbbbccccccccccdddddddddd')
            jedis.lpush('c', 'aaaaaaaaaabbbbbbbbbbccccccccccdddddddddd')
            jedis.lpush('c', 'aaaaaaaaaabbbbbbbbbbccccccccccdddddddddd')
            jedis.sadd('d', 'aaaaaaaaaabbbbbbbbbbccccccccccdddddddddd0', 'aaaaaaaaaabbbbbbbbbbccccccccccdddddddddd1', 'aaaaaaaaaabbbbbbbbbbccccccccccdddddddddd2')
            Map<String, Double> scores = [:]
            scores.put('aaaaaaaaaabbbbbbbbbbccccccccccdddddddddd0', 1.0)
            scores.put('aaaaaaaaaabbbbbbbbbbccccccccccdddddddddd1', 2.0)
            scores.put('aaaaaaaaaabbbbbbbbbbccccccccccdddddddddd2', 3.0)
            jedis.zadd('e', scores)
            jedis.close()
            println 'redis test data for train-new-dict-by-keys-in-redis ready'
        }
        def data17 = new byte[17][]
        data17[1] = 'dict'.bytes
        data17[2] = 'train-new-dict-by-keys-in-redis'.bytes
        data17[3] = 'xxx:'.bytes
        data17[4] = '127.0.0.1'.bytes
        data17[5] = '6379'.bytes
        data17[6] = 'a'.bytes
        data17[7] = 'b'.bytes
        data17[8] = 'c'.bytes
        data17[9] = 'd'.bytes
        data17[10] = 'e'.bytes
        data17[11] = 'a'.bytes
        data17[12] = 'a'.bytes
        data17[13] = 'a'.bytes
        data17[14] = 'a'.bytes
        data17[15] = 'a'.bytes
        data17[16] = 'a'.bytes
        manage.data = data17
        reply = doThisCase ? manage.dict() : new BulkReply('skip'.bytes)
        then:
        reply instanceof BulkReply || reply instanceof ErrorReply

        when:
        data17[5] = 'a'.bytes
        reply = manage.dict()
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        data17[5] = '6379'.bytes
        data17[16] = 'xxx'.bytes
        reply = doThisCase ? manage.dict() : ErrorReply.SYNTAX
        then:
        // xxx not exists
        reply instanceof ErrorReply

        // ***
        when:
        def data8 = new byte[8][]
        data8[1] = 'dict'.bytes
        data8[2] = 'train-new-dict-by-parquet-file'.bytes
        // keyPrefixOrSuffix=t1: file=sample.parquet schema-file=schema.message n=1000 ingest-format=json
        data8[3] = 'keyPrefixOrSuffix=t1:'.bytes
        // relative to project root path
        data8[4] = 'file=src/test/groovy/sample.parquet'.bytes
        data8[5] = 'schema-file=src/test/groovy/sample.schema'.bytes
        data8[6] = 'n=1000'.bytes
        data8[7] = 'ingest-format=json'.bytes
        manage.data = data8
        reply = manage.dict()
        then:
        reply instanceof BulkReply

        when:
        data8[3] = 'keyPrefixOrSuffix=t2:'.bytes
        data8[7] = 'ingest-format=csv'.bytes
        reply = manage.dict()
        then:
        reply instanceof BulkReply

        when:
        data8[6] = 'n=xxx'.bytes
        reply = manage.dict()
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        data8[6] = 'n=99'.bytes
        reply = manage.dict()
        then:
        reply instanceof ErrorReply

        when:
        data8[6] = 'n=1001'.bytes
        reply = manage.dict()
        then:
        reply instanceof ErrorReply

        when:
        data8[6] = 'n=100'.bytes
        data8[4] = 'file0=sample.parquet'.bytes
        reply = manage.dict()
        then:
        reply instanceof ErrorReply

        when:
        // file not exists
        data8[4] = 'file=sample.parquet'.bytes
        reply = manage.dict()
        then:
        reply instanceof ErrorReply

        when:
        data8[4] = 'file=src/test/groovy/sample.parquet'.bytes
        data8[5] = 'schema-file0=sample.schema'.bytes
        reply = manage.dict()
        then:
        reply instanceof ErrorReply

        when:
        // schema file not exists
        data8[5] = 'schema-file=sample.schema'.bytes
        reply = manage.dict()
        then:
        reply instanceof ErrorReply

        when:
        // P0 security regression: path traversal outside project root must be rejected
        data8[3] = 'keyPrefixOrSuffix=t1:'.bytes
        data8[4] = 'file=../../../../../../etc/passwd'.bytes
        data8[5] = 'schema-file=src/test/groovy/sample.schema'.bytes
        data8[6] = 'n=100'.bytes
        data8[7] = 'ingest-format=json'.bytes
        reply = manage.dict()
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message.contains('Invalid file path')

        when:
        data8[4] = 'file=src/test/groovy/sample.parquet'.bytes
        data8[5] = 'schema-file=../../../../../../etc/passwd'.bytes
        reply = manage.dict()
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message.contains('Invalid schema file path')

        when:
        data8[3] = 'keyPrefixOrSuffix0=t1:'.bytes
        reply = manage.dict()
        then:
        reply instanceof ErrorReply

        when:
        data8[3] = 'keyPrefixOrSuffix0'.bytes
        reply = manage.dict()
        then:
        reply == ErrorReply.SYNTAX

        when:
        data4[2] = 'train-new-dict-by-parquet-file'.bytes
        manage.data = data4
        reply = manage.dict()
        then:
        reply == ErrorReply.FORMAT

        // ***
        when:
        data3[2] = 'output-dict-bytes'.bytes
        manage.data = data3
        reply = manage.dict()
        then:
        reply == ErrorReply.FORMAT

        when:
        data3[2] = 'set-key-prefix-or-suffix-groups'.bytes
        reply = manage.dict()
        then:
        reply == ErrorReply.FORMAT

        when:
        data3[2] = 'xxx'.bytes
        reply = manage.dict()
        then:
        reply == ErrorReply.SYNTAX

        when:
        def data1 = new byte[1][]
        manage.data = data1
        reply = manage.dict()
        then:
        reply == ErrorReply.FORMAT

        cleanup:
        oneSlot.cleanUp()
        Consts.persistDir.deleteDir()
        dictMap.clearAll()
        dictMap.cleanUp()
    }

    def 'test manage index'() {
        given:
        def mGroup = new MGroup('manage', null, null)
        mGroup.from(BaseCommand.mockAGroup())
        def manage = new ManageCommand(mGroup)
        manage.from(mGroup)

        and:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.startIndexHandlerPool()

        when:
        def reply = manage.execute('manage index xxx')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = manage.execute('manage index reload-key-analysis-task')
        then:
        reply instanceof ErrorReply

        when:
        reply = manage.execute('manage index reload-key-analysis-task aaa')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = manage.execute('manage index reload-key-analysis-task notBusyBeginTime=00:00:00.0 notBusyEndTime=23:59:59.0')
        then:
        reply == OKReply.INSTANCE

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test manage in on slot'() {
        given:
        def data5 = new byte[5][]

        def mGroup = new MGroup('manage', data5, null)
        mGroup.from(BaseCommand.mockAGroup())
        def manage = new ManageCommand(mGroup)
        manage.from(mGroup)

        and:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        when:
        oneSlot.monitorBigKeyByValueLength('test', 2048)
        data5[1] = 'slot'.bytes
        data5[2] = '0'.bytes
        data5[3] = 'view-metrics'.bytes
        def reply = manage.manageInOneSlot()
        then:
        reply instanceof BulkReply
        !(reply as BulkReply).asString().contains('",}')

        when:
        data5[3] = 'view-big-key-top-k'.bytes
        reply = manage.manageInOneSlot()
        then:
        reply instanceof BulkReply

        when:
        data5[3] = 'view-bucket-keys'.bytes
        data5[4] = ''.bytes
        reply = manage.manageInOneSlot()
        println((reply as BulkReply).asString())
        then:
        reply instanceof BulkReply

        when:
        data5[4] = 'iterate'.bytes
        reply = manage.manageInOneSlot()
        println((reply as BulkReply).asString())
        then:
        reply instanceof BulkReply

        when:
        // set key bucket key / values for iterate
        def shortValueList = Mock.prepareShortValueList(10, 0)
        oneSlot.keyLoader.persistShortValueListBatchInOneWalGroup(0, shortValueList)
        data5[4] = ''.bytes
        reply = manage.manageInOneSlot()
        println((reply as BulkReply).asString())
        then:
        reply instanceof BulkReply

        when:
        data5[4] = 'iterate'.bytes
        reply = manage.manageInOneSlot()
        println((reply as BulkReply).asString())
        then:
        reply instanceof BulkReply

        when:
        data5[3] = 'update-kv-lru-max-size'.bytes
        data5[4] = '10000'.bytes
        reply = manage.manageInOneSlot()
        then:
        reply == OKReply.INSTANCE

        when:
        data5[3] = 'bucket'.bytes
        data5[4] = '0'.bytes
        reply = manage.manageInOneSlot()
        then:
        reply == ErrorReply.FORMAT

        when:
        data5[4] = 'a'.bytes
        reply = manage.manageInOneSlot()
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        def data7 = new byte[7][]
        data7[1] = 'slot'.bytes
        data7[2] = '0'.bytes
        data7[3] = 'bucket'.bytes
        data7[4] = '0'.bytes
        data7[5] = 'view-bucket-key-count'.bytes
        data7[6] = ''.bytes
        manage.data = data7
        reply = manage.manageInOneSlot()
        then:
        reply instanceof IntegerReply

        when:
        data7[5] = 'view-bucket-key-count-skew'.bytes
        reply = manage.manageInOneSlot()
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString().contains('key_bucket_key_count_max=')

        when:
        data7[5] = 'view-bucket-keys'.bytes
        reply = manage.manageInOneSlot()
        then:
        reply instanceof BulkReply

        when:
        def data4 = new byte[4][]
        data4[1] = 'slot'.bytes
        data4[2] = '0'.bytes
        data4[3] = 'update-kv-lru-max-size'.bytes
        manage.data = data4
        reply = manage.manageInOneSlot()
        then:
        reply == ErrorReply.FORMAT

        when:
        data4[3] = 'persist-and-clear-wal'.bytes
        reply = manage.manageInOneSlot()
        then:
        reply instanceof IntegerReply

        when:
        data4[3] = 'view-in-memory-size-estimate'.bytes
        reply = manage.manageInOneSlot()
        then:
        reply instanceof MultiBulkReply

        when:
        data4[3] = 'set-readonly'.bytes
        reply = manage.manageInOneSlot()
        then:
        reply instanceof BulkReply

        when:
        data4[3] = 'set-not-readonly'.bytes
        reply = manage.manageInOneSlot()
        then:
        reply instanceof BulkReply

        when:
        data4[3] = 'set-can-read'.bytes
        reply = manage.manageInOneSlot()
        then:
        reply instanceof BulkReply

        when:
        data4[3] = 'set-not-can-read'.bytes
        reply = manage.manageInOneSlot()
        then:
        reply instanceof BulkReply

        when:
        data4[3] = 'key-buckets-warm-up'.bytes
        reply = manage.manageInOneSlot()
        then:
        reply instanceof AsyncReply
        (reply as AsyncReply).future.get(5, TimeUnit.SECONDS) instanceof IntegerReply

        when:
        data4[3] = 'xxx'.bytes
        reply = manage.manageInOneSlot()
        then:
        reply == ErrorReply.SYNTAX

        when:
        data4[2] = 'a'.bytes
        reply = manage.manageInOneSlot()
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        def data6 = new byte[6][]
        data6[1] = 'slot'.bytes
        data6[2] = '0'.bytes
        data6[3] = 'output-chunk-segment-flag-to-file'.bytes
        data6[4] = '0'.bytes
        data6[5] = '0'.bytes
        manage.data = data6
        reply = manage.manageInOneSlot()
        then:
        reply == OKReply.INSTANCE

        when:
        data6[5] = '1024'.bytes
        reply = manage.manageInOneSlot()
        then:
        reply == OKReply.INSTANCE

        when:
        data6[4] = ConfForSlot.global.confChunk.maxSegmentNumber().toString().bytes
        reply = manage.manageInOneSlot()
        then:
        reply instanceof ErrorReply

        when:
        data6[4] = '-1'.bytes
        reply = manage.manageInOneSlot()
        then:
        reply == ErrorReply.SYNTAX

        when:
        data6[4] = 'a'.bytes
        reply = manage.manageInOneSlot()
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        data6[4] = '0'.bytes
        data6[5] = 'a'.bytes
        reply = manage.manageInOneSlot()
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        def dataRebuild = new byte[6][]
        dataRebuild[1] = 'slot'.bytes
        dataRebuild[2] = '0'.bytes
        dataRebuild[3] = 'rebuild-from-chunk'.bytes
        dataRebuild[4] = '0'.bytes
        dataRebuild[5] = 'preview'.bytes
        manage.data = dataRebuild
        reply = manage.manageInOneSlot()
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString().contains('"mode":"preview"')

        when:
        dataRebuild[5] = 'apply'.bytes
        reply = manage.manageInOneSlot()
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString().contains('"applied":true')

        when:
        dataRebuild[5] = 'bad'.bytes
        reply = manage.manageInOneSlot()
        then:
        reply == ErrorReply.SYNTAX

        when:
        dataRebuild[4] = Wal.calcWalGroupNumber().toString().bytes
        dataRebuild[5] = 'preview'.bytes
        reply = manage.manageInOneSlot()
        then:
        reply instanceof ErrorReply

        when:
        dataRebuild[4] = 'a'.bytes
        reply = manage.manageInOneSlot()
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        data5[3] = 'output-chunk-segment-flag-to-file'.bytes
        manage.data = data5
        reply = manage.manageInOneSlot()
        then:
        reply == ErrorReply.FORMAT

        when:
        data5[3] = 'migrate_from'.bytes
        manage.data = data5
        reply = manage.manageInOneSlot()
        then:
        reply == ErrorReply.FORMAT

        when:
        data5[2] = '16384'.bytes
        reply = manage.manageInOneSlot()
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        data5[2] = '1'.bytes
        data5[3] = 'view-metrics'.bytes
        reply = manage.manageInOneSlot()
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        def data7_ = new byte[7][]
        data7_[1] = 'slot'.bytes
        data7_[2] = '0'.bytes
        data7_[3] = 'mock-data'.bytes
        data7_[4] = 'n=100000'.bytes
        data7_[5] = 'k=16'.bytes
        data7_[6] = 'd=16'.bytes
        manage.data = data7_
        reply = manage.manageInOneSlot()
        then:
        reply instanceof BulkReply

        when:
        ConfForSlot.global.confChunk.isSegmentUseCompression = false
        data7_[4] = 'nn=100000'.bytes
        reply = manage.manageInOneSlot()
        then:
        reply instanceof BulkReply

        when:
        data7_[5] = 'k=xx'.bytes
        reply = manage.manageInOneSlot()
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        data7_[5] = 'k=14'.bytes
        reply = manage.manageInOneSlot()
        then:
        reply instanceof ErrorReply

        when:
        data5[2] = '0'.bytes
        data5[3] = 'mock-data'.bytes
        manage.data = data5
        reply = manage.manageInOneSlot()
        then:
        reply == ErrorReply.FORMAT

        when:
        def data1 = new byte[1][]
        manage.data = data1
        reply = manage.manageInOneSlot()
        then:
        reply == ErrorReply.FORMAT

        cleanup:
        oneSlot.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test dyn-config on sparse local persist skips uninitialized slots'() {
        given:
        def data4 = new byte[4][]
        def mGroup = new MGroup('manage', data4, null)
        mGroup.from(BaseCommand.mockAGroup())
        def manage = new ManageCommand(mGroup)
        manage.from(mGroup)

        and:
        ConfForGlobal.clusterEnabled = true
        ConfForGlobal.slotNumber = (short) 4
        ConfForGlobal.netListenAddress = 'localhost:7379'
        def localPersist = LocalPersist.instance
        localPersist.resetForTest()
        Consts.persistDir.mkdirs()

        and:
        def multiShard = new MultiShard(Consts.persistDir)
        multiShard.mySelfShard().multiSlotRange.addSingle(8192, 12287) // only inner slot 2
        multiShard.updateClusterVersion(1)

        and:
        def snowFlakes = [new SnowFlake(1, 1)] as SnowFlake[]
        localPersist.initSlots((byte) 1, (short) 4, snowFlakes, Consts.persistDir, Config.create())
        localPersist.fixSlotThreadId((short) 2, Thread.currentThread().threadId())

        when: 'dyn-config iterates slots — must skip uninitialized slots 0/1/3 (no NPE)'
        data4[1] = 'dyn-config'.bytes
        data4[2] = 'testKey'.bytes
        data4[3] = '1'.bytes
        def reply = manage.dynConfig()

        then:
        reply instanceof AsyncReply
        (reply as AsyncReply).future.get(5, TimeUnit.SECONDS) == OKReply.INSTANCE

        cleanup:
        multiShard?.close()
        ConfForGlobal.clusterEnabled = false
        ConfForGlobal.slotNumber = (short) 1
        localPersist.cleanUp()
        localPersist.resetForTest()
        Consts.persistDir.deleteDir()
    }

    def 'test manage slot bucket with missing args returns FORMAT instead of AIOOBE'() {
        given:
        def data4 = ['manage'.bytes, 'slot'.bytes, '0'.bytes, 'bucket'.bytes] as byte[][]
        def mGroup = new MGroup('manage', data4, null)
        mGroup.from(BaseCommand.mockAGroup())
        def manage = new ManageCommand(mGroup)
        manage.from(mGroup)

        when:
        def reply = manage.manageInOneSlot()

        then:
        reply == ErrorReply.FORMAT
    }

    def 'test manage command runs on two bound workers'() {
        given: 'a fresh 2-worker harness'
        def harness = new MultiWorkerTestHarness(2, (short) 4)
        def localPersist = LocalPersist.instance
        harness.assertEverySlotBound()
        def manage = new ManageCommand()

        when: 'manage debug log-switch bulkLoad fans out to every slot owner'
        def lp = LocalPersist.instance
        def before = MultiWorkerTestHarness.handoffCount()
        def reply = harness.runOnWorker(0) { manage.execute('manage debug log-switch bulkLoad 1') }

        then: 'the reply type and value are exact'
        reply == OKReply.INSTANCE

        and: 'a cross-slot SlotHub hand-off really was dispatched'
        MultiWorkerTestHarness.awaitTrue { MultiWorkerTestHarness.handoffCount() > before }

        and: 'every slot owner really got the flag, so the hand-off had its effect there'
        MultiWorkerTestHarness.awaitTrue {
            lp.initializedOneSlots().every { OneSlot oneSlot ->
                (0..<oneSlot.getWalGroupNumber()).every { int g ->
                    Wal wal = oneSlot.getWalByGroupIndex(g)
                    wal.bulkLoad
                }
            }
        }

        and: 'the two slot owners are on pairwise distinct threads'
        harness.owners.collect { it.ownerThreadId() }.toSet().size() == 2

        cleanup:
        harness.stop()
    }

    def 'test migrate from sets the import flag through update migration and writes no nodes json'() {
        given: 'a harness with bound slot event loops'
        def harness = new MultiWorkerTestHarness(2, (short) 4)
        def localPersist = LocalPersist.instance
        def manage = new ManageCommand()
        ConfForGlobal.clusterEnabled = true
        ConfForGlobal.netListenAddress = 'localhost:7379'
        def multiShard = localPersist.multiShard
        multiShard.mySelfShard().multiSlotRange.addSingle(0, 16383)
        multiShard.syncSnapshotForTest()
        def service = multiShard.getTopologyService()
        def nodesFile = new File(Consts.persistDir, 'nodes.json')
        def bytesBefore = nodesFile.bytes
        def mtimeBefore = nodesFile.lastModified()

        when: 'migrate_from imports slot 0 from a source node, on the slot owner'
        def reply = MultiWorkerTestHarness.awaitReply(
                harness.runOnWorker(0) { manage.execute('manage slot 0 migrate_from localhost 7380') })

        then: 'the import repl pair was set up'
        reply == ClusterxCommand.OK

        and: 'the import flag landed on the published snapshot, not only on the live shard'
        MultiWorkerTestHarness.awaitTrue {
            service.current().migration().shardMigration(0).importMigratingSlot() == 0
        }

        and: 'nodes.json was not written — the migration flag is transient'
        nodesFile.bytes == bytesBefore
        nodesFile.lastModified() == mtimeBefore

        cleanup:
        ConfForGlobal.clusterEnabled = false
        harness.stop()
    }

    def 'test migrate from abort refuses a slot this node already owns'() {
        given: 'a harness with bound slot event loops and a cluster that already owns client slot 0'
        def harness = new MultiWorkerTestHarness(2, (short) 4)
        def localPersist = LocalPersist.instance
        def manage = new ManageCommand()
        ConfForGlobal.clusterEnabled = true
        ConfForGlobal.netListenAddress = 'localhost:7379'
        def multiShard = localPersist.multiShard
        multiShard.mySelfShard().multiSlotRange.addSingle(0, 16383)
        multiShard.syncSnapshotForTest()
        def service = multiShard.getTopologyService()

        and: 'the local shard still carries the import marker for slot 0 (the marker outlives the cutover)'
        service.updateMigration({ io.velo.repl.cluster.MigrationState state ->
            state.withShardMigration(new io.velo.repl.cluster.MigrationState.ShardMigration(0,
                    0, Shard.NO_MIGRATING_SLOT, null, 0))
        })

        and: 'a key in the slot that a destructive abort would flush away'
        def key = 'velo-abort-owned-slot-key'
        def s = BaseCommand.slot(key, (short) 4)
        def cv = Mock.prepareCompressedValueList(1)[0]
        cv.keyHash = s.keyHash()
        harness.runOnWorker(0) {
            localPersist.oneSlot((short) 0).put(key, s.bucketIndex(), cv)
        }

        when: 'the abort is issued for the slot this node already owns'
        def reply = MultiWorkerTestHarness.awaitReply(
                harness.runOnWorker(0) { manage.execute('manage slot 0 migrate_from_abort') })

        then: 'the abort is refused instead of running the destructive revert'
        reply instanceof ErrorReply

        and: 'the migrated data is still there'
        harness.runOnWorker(0) {
            localPersist.oneSlot((short) 0).get(key, s.bucketIndex(), s.keyHash()) != null
        }

        and: 'the import marker was not cleared either'
        service.current().migration().shardMigration(0).importMigratingSlot() == 0

        cleanup:
        ConfForGlobal.clusterEnabled = false
        harness.stop()
    }

    def 'test migrate from abort reverts an in flight import this node does not own'() {
        given: 'a harness with bound slot event loops and a cluster that does NOT own client slot 0'
        def harness = new MultiWorkerTestHarness(2, (short) 4)
        def localPersist = LocalPersist.instance
        def manage = new ManageCommand()
        ConfForGlobal.clusterEnabled = true
        ConfForGlobal.netListenAddress = 'localhost:7379'
        def multiShard = localPersist.multiShard
        multiShard.mySelfShard().multiSlotRange.addSingle(4096, 8191)
        multiShard.syncSnapshotForTest()
        def service = multiShard.getTopologyService()

        and: 'the local shard carries the import marker for slot 0'
        service.updateMigration({ io.velo.repl.cluster.MigrationState state ->
            state.withShardMigration(new io.velo.repl.cluster.MigrationState.ShardMigration(0,
                    0, Shard.NO_MIGRATING_SLOT, null, 0))
        })

        when: 'the abort is issued for the in-flight import'
        def reply = MultiWorkerTestHarness.awaitReply(
                harness.runOnWorker(0) { manage.execute('manage slot 0 migrate_from_abort') })

        then: 'the abort reverts the import'
        reply == ClusterxCommand.OK

        and: 'the import marker is cleared, so the shard can import again'
        service.current().migration().shardMigration(0).importMigratingSlot() == Shard.NO_MIGRATING_SLOT

        cleanup:
        ConfForGlobal.clusterEnabled = false
        harness.stop()
    }
}
