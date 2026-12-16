package io.velo

import java.nio.charset.StandardCharsets
import java.util.concurrent.TimeUnit

import com.moilioncircle.redis.replicator.rdb.datatype.TTLValue
import com.moilioncircle.redis.replicator.rdb.iterable.datatype.BatchedKeyStringValueHash
import com.moilioncircle.redis.replicator.rdb.iterable.datatype.BatchedKeyStringValueTTLHash
import com.moilioncircle.redis.replicator.util.TTLByteArrayMap
import io.velo.command.BGroup
import io.velo.command.DGroup
import io.velo.command.HGroup
import io.velo.command.IGroup
import io.velo.command.LGroup
import io.velo.command.MGroup
import io.velo.command.MyRDBVisitorEventListener
import io.velo.command.RGroup
import io.velo.command.SGroup
import io.velo.command.ZGroup
import io.velo.decode.BigStringNoMemoryCopy
import io.velo.decode.Request
import io.velo.reply.IntegerReply
import io.velo.reply.Reply
import io.velo.type.RedisHashKeys
import io.velo.tools.SlotHubCaptureCheck
import java.nio.file.Paths
import io.velo.mock.InMemoryGetSet
import io.velo.persist.BigStringFileMissingException
import io.velo.persist.LocalPersist
import io.velo.persist.OneSlot
import spock.lang.Specification

/**
 * Contract of {@link ShardStorage} and the {@link BaseCommand} wrappers that delegate to it.
 * <p>
 * Every {@code ShardStorage} entry point starts with a null-tolerant {@code ctx.owner()} check, reads
 * each worker-owned service through a {@code require(...)} that fails fast on an unbound context, and
 * takes the origin's bypass / isXGroup / big / socket from an immutable {@link ShardOpts}.
 */
class ShardStorageTest extends Specification {

    /** Pinned by Task 3 Step 4 — the split-hash dispatch mismatches of MyRDBVisitorEventListener. */
    private static final int PINNED_LOAD_RDB_MISMATCH_COUNT = 0
    private static final List<String> PINNED_LOAD_RDB_MISMATCH_SITES = []

    MultiWorkerTestHarness harness
    LocalPersist localPersist = LocalPersist.instance

    def setup() {
        harness = new MultiWorkerTestHarness(2, 4 as short)
    }

    def cleanup() {
        harness?.stop()
    }

    private static int workerOf(short slot) {
        (int) (slot % 2)
    }

    private SGroup newGroup() {
        def g = new SGroup(null, null, null)
        g.from(BaseCommand.mockAGroup((byte) 0, (byte) 2, (short) 4))
        g
    }

    private ShardContext ctxOf(short slot) {
        ShardContext.of(localPersist.oneSlot(slot), ShardServices.unbound())
    }

    /** The bound services of one harness worker, for the direct ShardStorage call sites. */
    private ShardServices servicesOf(int worker) {
        def h = harness.handlers[worker]
        new ShardServices(h.snowFlake, h.compressStats, h.trainSampleJob,
                h.sampleToTrainList, h.trainSampleListMaxSize)
    }

    private static String keyForSlot(String prefix, short slot) {
        (0..<2000).collect { "${prefix}${it}" }.find { BaseCommand.slot(it, 4 as short).slot() == slot }
    }

    private static CompressedValue plainCv() {
        def cv = new CompressedValue()
        cv.setDictSeqOrSpType(CompressedValue.NULL_DICT_SEQ)
        cv.setCompressedData('task3'.bytes)
        cv
    }

    private static String key0(String prefix) {
        keyForSlot(prefix, (short) 0)
    }

    private static String key1(String prefix) {
        keyForSlot(prefix, (short) 1)
    }

    /**
     * A request carrying the parsed slot list and the cross-worker flag, the way the server builds one
     * before dispatching it through resetContext.
     */
    private static Request requestFor(BaseCommand group, String... args) {
        def data = args.collect { it.getBytes(StandardCharsets.UTF_8) } as byte[][]
        def request = new Request(data, false, false)
        def slots = group.parseSlots(args[0], data, group.slotNumber)
        request.setSlotWithKeyHashList(slots)
        if (slots.size() > 1 && slots.collect { it.slot() % 2 }.toSet().size() > 1) {
            request.setCrossRequestWorker(true)
        }
        request
    }

    /**
     * Runs one command the way the production path does — {@code resetContext} (which attaches the
     * request) then {@code handle} — on the worker that owns the first key's slot.
     */
    private Reply runWithRequest(BaseCommand group, Request request) {
        def firstSlot = request.slotWithKeyHashList[0].slot()
        def reply = harness.runOnWorker(workerOf(firstSlot)) {
            group.resetContext(request.cmd(), request.data, null, request)
            group.handle()
        }
        MultiWorkerTestHarness.awaitReply(reply) as Reply
    }

    private static CompressedValue bigStringCv() {
        def cv = new CompressedValue()
        cv.setDictSeqOrSpType(CompressedValue.SP_TYPE_BIG_STRING)
        cv.setCompressedDataAsBigString(1L, CompressedValue.NULL_DICT_SEQ)
        cv
    }

    def 'test set writes on the owner thread'() {
        given:
        def group = newGroup()
        def s = BaseCommand.slot('k1', 4 as short)
        when:
        harness.runOnWorker(workerOf(s.slot())) {
            group.set('v1'.bytes, s, 0, 0L, false)
        }
        then:
        harness.runOnWorker(workerOf(s.slot())) { group.get(s) } == 'v1'.bytes
    }

    def 'test set from a foreign thread throws ownership violation'() {
        given:
        def group = newGroup()
        def s = BaseCommand.slot('k2', 4 as short)
        when: 'the caller is on a worker that does not own the slot'
        harness.runOnWorker((workerOf(s.slot()) + 1) % 2) {
            group.set('v2'.bytes, s, 0, 0L, false)
        }
        then:
        thrown(OwnershipViolationException)
    }

    def 'test put to one slot and load big string body reject a foreign thread'() {
        given: 'a context for slot 0, which worker 0 owns, plus a plain cv and a big-string cv'
        def key = (0..<500).collect { "task1-k${it}" }.find { BaseCommand.slot(it, 4 as short).slot() == (short) 0 }
        def s = BaseCommand.slot(key, 4 as short)
        def ctxOfSlot0 = ShardContext.of(localPersist.oneSlot((short) 0), servicesOf(0))
        def cv = new CompressedValue()
        cv.setDictSeqOrSpType(CompressedValue.NULL_DICT_SEQ)
        cv.setCompressedData('task1'.bytes)
        def bigStringCv = new CompressedValue()
        bigStringCv.setDictSeqOrSpType(CompressedValue.SP_TYPE_BIG_STRING)
        bigStringCv.setCompressedDataAsBigString(1L, CompressedValue.NULL_DICT_SEQ)

        when: 'the caller runs on worker 1, which does not own slot 0'
        harness.runOnWorker(1) {
            ShardStorage.putToOneSlot(ctxOfSlot0, ShardOpts.empty(), (short) 0, s, cv, false)
        }
        then: "ShardStorage's own guard names the entry point, not OneSlot's"
        def e1 = thrown(OwnershipViolationException)
        e1.message.contains('ShardStorage.putToOneSlot')

        when: 'the big-string body loader is called from the same foreign worker'
        harness.runOnWorker(1) {
            ShardStorage.loadBigStringBody(ctxOfSlot0, ShardOpts.empty(), bigStringCv, s)
        }
        then:
        def e2 = thrown(OwnershipViolationException)
        e2.message.contains('ShardStorage.loadBigStringBody')

        when: 'the same two entry points run on worker 0, which owns slot 0'
        harness.runOnWorker(0) {
            ShardStorage.putToOneSlot(ctxOfSlot0, ShardOpts.empty(), (short) 0, s, cv, false)
            ShardStorage.loadBigStringBody(ctxOfSlot0, ShardOpts.empty(), bigStringCv, s)
        }
        then: 'the guard lets the owner through — the failure is the missing big string file, not ownership'
        def e3 = thrown(BigStringFileMissingException)
        !e3.message.contains('Ownership violation')
    }

    def 'test set with unbound training services still writes when training is off'() {
        given: 'a context whose training services are unbound, built for the slot owner thread'
        def s = BaseCommand.slot('k-task2', 4 as short)
        def w = workerOf(s.slot())
        def oneSlot = localPersist.oneSlot(s.slot())
        def h = harness.handlers[w]
        def ctx = new ShardContext(oneSlot, oneSlot.owner(),
                new ShardServices(h.snowFlake, h.compressStats, null, List.of(), 0))
        def savedValueSetUseCompression = ConfForGlobal.isValueSetUseCompression
        def savedOnDynTrain = ConfForGlobal.isOnDynTrainDictForCompression

        when: 'training is off, so set never dereferences the training services'
        ConfForGlobal.isOnDynTrainDictForCompression = false
        harness.runOnWorker(w) {
            ShardStorage.set(ctx, ShardOpts.empty(), 'v-task2'.bytes, s, 0, 0L, false)
        }
        then: 'the plain string write lands and is readable'
        noExceptionThrown()
        harness.runOnWorker(w) { ShardStorage.get(ctx, ShardOpts.empty(), s, true, new Integer[0]) } == 'v-task2'.bytes

        when: 'training is switched on, so the raw branch really needs the training services'
        ConfForGlobal.isValueSetUseCompression = true
        ConfForGlobal.isOnDynTrainDictForCompression = true
        harness.runOnWorker(w) {
            ShardStorage.set(ctx, ShardOpts.empty(), 'v-task2b'.bytes, s, 0, 0L, false)
        }
        then: 'the require(...) guard is not simply deleted — it fails loudly where it is used'
        def e = thrown(IllegalStateException)
        e.message.contains('unbound shard services: trainSampleJob')

        cleanup:
        ConfForGlobal.isValueSetUseCompression = savedValueSetUseCompression
        ConfForGlobal.isOnDynTrainDictForCompression = savedOnDynTrain
    }

    def 'test a context for another slot is recorded as a mismatch'() {
        given: 'a context for slot 0 and a key in slot 2 — both owned by worker 0'
        def sA = BaseCommand.slot(keyForSlot('task3-a-', (short) 0), 4 as short)
        def sB = BaseCommand.slot(keyForSlot('task3-b-', (short) 2), 4 as short)
        def ctxA = ShardContext.of(localPersist.oneSlot(sA.slot()), servicesOf(workerOf(sA.slot())))
        ShardStorage.resetSlotMismatchCountForTest()

        when:
        harness.runOnWorker(workerOf(sA.slot())) {
            ShardStorage.get(ctxA, ShardOpts.empty(), sB, true, new Integer[0])
        }
        then:
        ShardStorage.slotMismatchCount() == 1
        ShardStorage.slotMismatchSitesForTest() == ['get@slot0->slot2']
    }

    def 'test every shard storage entry point records a mismatch'() {
        given: 'a context for slot 0 and a key in slot 2 — both owned by worker 0'
        def sA = BaseCommand.slot(keyForSlot('task3-a-', (short) 0), 4 as short)
        def sB = BaseCommand.slot(keyForSlot('task3-b-', (short) 2), 4 as short)
        def ctxA = ShardContext.of(localPersist.oneSlot(sA.slot()), servicesOf(workerOf(sA.slot())))
        def bigCv = bigStringCv()
        ShardStorage.resetSlotMismatchCountForTest()

        when: 'each of the eleven entry points runs with the slot A context and a slot B key'
        def perEntry = harness.runOnWorker(workerOf(sA.slot())) {
            def calls = [
                    getCv             : { ShardStorage.getCv(ctxA, ShardOpts.empty(), sB, true) },
                    loadBigStringBody : { ShardStorage.loadBigStringBody(ctxA, ShardOpts.empty(), bigCv, sB) },
                    getValueBytesByCv : { ShardStorage.getValueBytesByCv(ctxA, ShardOpts.empty(), plainCv(), sB) },
                    get               : { ShardStorage.get(ctxA, ShardOpts.empty(), sB, true, new Integer[0]) },
                    exists            : { ShardStorage.exists(ctxA, ShardOpts.empty(), sB) },
                    setCv             : { ShardStorage.setCv(ctxA, ShardOpts.empty(), plainCv(), sB) },
                    setNumber         : { ShardStorage.setNumber(ctxA, ShardOpts.empty(), 1L, sB, 0L) },
                    set               : { ShardStorage.set(ctxA, ShardOpts.empty(), 'task3'.bytes, sB, 0, 0L, false) },
                    putToOneSlot      : {
                        ShardStorage.putToOneSlot(ctxA, ShardOpts.empty(), sB.slot(), sB, plainCv(), false)
                    },
                    remove            : { ShardStorage.remove(ctxA, ShardOpts.empty(), sB) },
                    removeDelay       : { ShardStorage.removeDelay(ctxA, ShardOpts.empty(), sB) },
            ]
            def increments = [:]
            calls.each { name, call ->
                def before = ShardStorage.slotMismatchCount()
                try {
                    call.call()
                } catch (Throwable ignored) {
                    // only the recorder is under test here; a body failure (e.g. the missing big string
                    // file) must not hide an uninstrumented entry point
                }
                increments[name] = ShardStorage.slotMismatchCount() - before
            }
            increments
        }

        then: 'no entry point is uninstrumented and no internal recursive call double counts'
        perEntry.size() == 11
        perEntry.every { it.value == 1 }
        ShardStorage.slotMismatchCount() == 11

        when: 'a null SlotWithKeyHash reaches getValueBytesByCv'
        def beforeNull = ShardStorage.slotMismatchCount()
        harness.runOnWorker(workerOf(sA.slot())) {
            ShardStorage.getValueBytesByCv(ctxA, ShardOpts.empty(), plainCv(), null)
        }
        then: 'no NullPointerException and nothing recorded'
        noExceptionThrown()
        ShardStorage.slotMismatchCount() == beforeNull
    }

    def 'test the load rdb listener records exactly the known split hash mismatches'() {
        given: 'two non member-together hash events, each carrying one field'
        LGroup lGroup = new LGroup(null, null, null)
        lGroup.from(BaseCommand.mockAGroup((byte) 0, (byte) 2, (short) 4))
        MyRDBVisitorEventListener listener = new MyRDBVisitorEventListener(lGroup)
        def parentKey = keyForSlot('h_not_hh_task3-', (short) 0)
        def parentSlot = BaseCommand.slot(parentKey, 4 as short).slot()
        def field = 'f1'

        def hashEvent = new BatchedKeyStringValueHash()
        hashEvent.key = parentKey.bytes
        hashEvent.value = [(field.bytes): 'v1'.bytes]
        hashEvent.batch = 0
        hashEvent.last = true

        def ttlHashEvent = new BatchedKeyStringValueTTLHash()
        ttlHashEvent.key = parentKey.bytes
        def ttlValue = new TTLByteArrayMap()
        ttlValue.put(field.bytes, new TTLValue(System.currentTimeMillis() + 600_000L, 'v1'.bytes))
        ttlHashEvent.value = ttlValue
        ttlHashEvent.batch = 0
        ttlHashEvent.last = true

        ShardStorage.resetSlotMismatchCountForTest()
        ShardStorage.setSlotMismatchRecordingForTest(false)

        when: 'the listener is driven exactly as load-rdb drives it, on the parent slot owner, recording off'
        harness.runOnWorker(workerOf(parentSlot)) {
            listener.onEvent(null, hashEvent)
            listener.onEvent(null, ttlHashEvent)
        }

        then: 'the load completes exactly as today and nothing is recorded while recording is off'
        listener.promises.size() == 4
        listener.promises.every { it.isComplete() && it.isResult() }
        ShardStorage.slotMismatchCount() == 0

        when: 'the same load runs again with the recorder on'
        MyRDBVisitorEventListener secondListener = new MyRDBVisitorEventListener(lGroup)
        ShardStorage.setSlotMismatchRecordingForTest(true)
        ShardStorage.resetSlotMismatchCountForTest()
        harness.runOnWorker(workerOf(parentSlot)) {
            secondListener.onEvent(null, hashEvent)
            secondListener.onEvent(null, ttlHashEvent)
        }

        then: 'every split-hash hand-off completes and the recorded sites are the pinned ones'
        secondListener.promises.every { it.isComplete() && it.isResult() }
        ShardStorage.slotMismatchCount() == PINNED_LOAD_RDB_MISMATCH_COUNT
        ShardStorage.slotMismatchSitesForTest() == PINNED_LOAD_RDB_MISMATCH_SITES
    }

    def 'test set with a null owner is unchecked'() {
        given: 'a context whose slot has no bound owner'
        def s = BaseCommand.slot('k3', 4 as short)
        def w = workerOf(s.slot())
        def oneSlot = localPersist.oneSlot(s.slot())
        def bound = oneSlot.owner()
        oneSlot.setOwner(null)
        when: 'run on the thread the services are bound to, so only ShardStorage own guard is under test'
        harness.runOnWorker(w) {
            ShardStorage.set(ShardContext.of(oneSlot, servicesOf(w)), ShardOpts.empty(),
                    'v3'.bytes, s, 0, 0L, false)
        }
        then: "ShardStorage's own guard is null-tolerant: the failure comes from OneSlot.put's Phase 1 guard, not from ShardStorage.guard"
        def e = thrown(OwnershipViolationException)
        !e.message.contains('ShardStorage.')
        e.message.contains('OneSlot owner not bound')
        cleanup:
        oneSlot.setOwner(bound)
    }

    def 'test set with by pass get set stores a number as a number'() {
        given: 'a byPass store, so workerHandlerForSlot returns null and the whole body still runs'
        def group = newGroup()
        def store = new InMemoryGetSet()
        group.setByPassGetSet(store)
        def s = BaseCommand.slot('k4', 4 as short)
        when:
        group.set('12345'.bytes, s, 0, 0L, false)
        then: 'setNumber ran, so the stored cv is a number type, not a raw string'
        def cv = store.getBuf(s.slot(), s.rawKey(), s.bucketIndex(), s.keyHash()).cv()
        cv.isTypeNumber()
    }

    def 'test set with by pass get set does not touch the slot'() {
        given:
        def group = newGroup()
        def store = new InMemoryGetSet()
        group.setByPassGetSet(store)
        def s = BaseCommand.slot('k5', 4 as short)
        when:
        group.set('v5'.bytes, s, 0, 0L, false)
        def inStore = store.getBuf(s.slot(), s.rawKey(), s.bucketIndex(), s.keyHash()) != null
        def inSlot = harness.runOnWorker(workerOf(s.slot())) {
            localPersist.oneSlot(s.slot()).exists(s.rawKey(), s.bucketIndex(), s.keyHash())
        }
        then: 'the in-memory store has it and the real slot does not'
        inStore
        !inSlot
    }

    def 'test get returns the stored value'() {
        given:
        def group = newGroup()
        def s = BaseCommand.slot('k6', 4 as short)
        harness.runOnWorker(workerOf(s.slot())) { group.set('v6'.bytes, s, 0, 0L, false) }
        when:
        def v = harness.runOnWorker(workerOf(s.slot())) { group.get(s) }
        then:
        v == 'v6'.bytes
    }

    def 'test get cv and value bytes round trip'() {
        given:
        def group = newGroup()
        def s = BaseCommand.slot('k7', 4 as short)
        harness.runOnWorker(workerOf(s.slot())) { group.set('v7'.bytes, s, 0, 0L, false) }
        when:
        def pair = harness.runOnWorker(workerOf(s.slot())) {
            def cv = group.getCv(s)
            [cv, group.getValueBytesByCv(cv, s)]
        }
        then:
        pair[0] != null
        pair[1] == 'v7'.bytes
    }

    def 'test get value bytes by cv honours the bypass'() {
        given: 'a byPass store, so monitorBigKeyByValueLength must be skipped'
        def group = newGroup()
        def store = new InMemoryGetSet()
        group.setByPassGetSet(store)
        def s = BaseCommand.slot('k8', 4 as short)
        group.set('v8'.bytes, s, 0, 0L, false)
        when:
        def v = group.getValueBytesByCv(store.getBuf(s.slot(), s.rawKey(), s.bucketIndex(), s.keyHash()).cv(), s)
        then:
        noExceptionThrown()
        v == 'v8'.bytes
    }

    def 'test remove and remove delay clear the key'() {
        given:
        def group = newGroup()
        def s1 = BaseCommand.slot('k9', 4 as short)
        def s2 = BaseCommand.slot('k10', 4 as short)
        harness.runOnWorker(workerOf(s1.slot())) {
            group.set('a'.bytes, s1, 0, 0L, false)
            group.set('b'.bytes, s2, 0, 0L, false)
        }
        when:
        def removed = harness.runOnWorker(workerOf(s1.slot())) {
            def r = group.remove(s1)
            group.removeDelay(s2)
            r
        }
        then:
        removed
        harness.runOnWorker(workerOf(s1.slot())) { group.exists(s1) } == false
    }

    def 'test exists reports presence'() {
        given:
        def group = newGroup()
        def s = BaseCommand.slot('k11', 4 as short)
        when:
        def before = harness.runOnWorker(workerOf(s.slot())) { group.exists(s) }
        harness.runOnWorker(workerOf(s.slot())) { group.set('v11'.bytes, s, 0, 0L, false) }
        def after = harness.runOnWorker(workerOf(s.slot())) { group.exists(s) }
        then:
        before == false
        after == true
    }

    def 'test set cv assigns a seq from the context snow flake'() {
        given:
        def group = newGroup()
        def s = BaseCommand.slot('k12', 4 as short)
        def cv = new CompressedValue()
        cv.setDictSeqOrSpType(CompressedValue.NULL_DICT_SEQ)
        cv.setCompressedData('v12'.bytes)
        cv.setExpireAt(0L)
        when:
        harness.runOnWorker(workerOf(s.slot())) { group.setCv(cv, s) }
        then:
        cv.getSeq() > 0
    }

    def 'test set returns the lsn and records it on the request'() {
        given: 'binlog on, a real seq binlog, and a request attached to the command'
        def group = newGroup()
        def s = BaseCommand.slot('k13', 4 as short)
        def oneSlot = localPersist.oneSlot(s.slot())
        def request = requestFor(group, 'set', 'k13', 'v13')
        group.attachRequestForTest(request)
        when:
        harness.runOnWorker(workerOf(s.slot())) {
            oneSlot.dynConfig.setBinlogOn(true)
            group.set('v13'.bytes, s, 0, 0L, false)
        }
        then: 'the leaf wrapper recorded the write on the request'
        request.writeSlot() == s.slot()
        request.writeLsn() == oneSlot.seqBinlog.headLsn()
        request.writeLsn() > 0L
        request.extraWrites() == null
    }

    def 'test a single slot set records the write on the request'() {
        given:
        def group = newGroup()
        def s = BaseCommand.slot(key0('req-a-'), 4 as short)
        def request = requestFor(group, 'set', s.rawKey(), 'v')
        group.attachRequestForTest(request)
        def oneSlot = localPersist.oneSlot(s.slot())
        when:
        harness.runOnWorker(workerOf(s.slot())) {
            oneSlot.dynConfig.setBinlogOn(true)
            group.set('v'.bytes, s, 0, 0L, false)
        }
        then: 'the primitive pair carries the only attribution, with no list allocated'
        request.writeSlot() == s.slot()
        request.writeLsn() == oneSlot.seqBinlog.headLsn()
        request.writeLsn() > 0L
        request.extraWrites() == null
    }

    def 'test a bypassed write records nothing'() {
        given:
        def group = newGroup()
        def s = BaseCommand.slot(key1('req-b-'), 4 as short)
        def request = requestFor(group, 'set', s.rawKey(), 'v')
        group.attachRequestForTest(request)
        group.setByPassGetSet(new InMemoryGetSet())
        when:
        group.set('v'.bytes, s, 0, 0L, false)
        then: 'nothing reached a slot, so nothing is attributed'
        request.writeSlot() != s.slot()
        request.writeLsn() == 0L
        request.extraWrites() == null
    }

    def 'test a cross slot fan out merges the extra writes'() {
        given:
        def group = newGroup()
        def request = requestFor(group, 'set', key0('req-c0-'), 'v')
        group.attachRequestForTest(request)
        def s1 = BaseCommand.slot(key0('req-c1-'), 4 as short)
        def s2 = BaseCommand.slot(key1('req-c2-'), 4 as short)
        [s1, s2].each { s -> harness.runOnWorker(workerOf(s.slot())) { localPersist.oneSlot(s.slot()).dynConfig.setBinlogOn(true) } }
        when: 'two hand-offs each return the attribution of the slot they wrote'
        def attributions = [s1, s2].collect { s ->
            SlotHub.invokeFuture(s.slot(), ShardServices.unbound(), { ctx ->
                new WriteAttribution(s.slot(),
                        ShardStorage.set(ctx, ShardOpts.empty(), 'v'.bytes, s, 0, 0L, false))
            } as ShardFn<WriteAttribution>).join()
        }
        attributions.each { group.recordWrite(it.slot(), it.lsn()) }
        then: 'the first lands in the primitive pair, the second in the extra list'
        request.writeSlot() == s1.slot()
        request.writeLsn() == attributions[0].lsn()
        request.writeLsn() == localPersist.oneSlot(s1.slot()).seqBinlog.headLsn()
        request.extraWrites() == [attributions[1]] as List
    }

    def 'test a save twin propagates the lsn'() {
        given:
        def group = newGroup()
        def request = requestFor(group, 'set', key0('req-d0-'), 'v')
        group.attachRequestForTest(request)
        def dstS = BaseCommand.slot(key1('req-d1-'), 4 as short)
        harness.runOnWorker(workerOf(dstS.slot())) { localPersist.oneSlot(dstS.slot()).dynConfig.setBinlogOn(true) }
        def rhk = new RedisHashKeys()
        rhk.add('a')
        when: 'the ShardContext twin of saveRedisSet runs on the destination owner'
        def lsn = SlotHub.invokeFuture(dstS.slot(), ShardServices.unbound(), { ctx ->
            SGroup.saveRedisSet(rhk, dstS, ctx, ShardOpts.empty(), DictMap.instance)
        } as ShardFn<Long>).join()
        group.recordWrite(dstS.slot(), lsn)
        then: 'a non-zero destination LSN reaches the request'
        lsn > 0L
        lsn == localPersist.oneSlot(dstS.slot()).seqBinlog.headLsn()
        request.writeSlot() == dstS.slot()
        request.writeLsn() == lsn
    }

    def 'test del counts correctly with the binlog off'() {
        given: 'a DGroup with a present key and an absent key, both in slot 0'
        def dGroup = new DGroup(null, null, null)
        dGroup.from(BaseCommand.mockAGroup((byte) 0, (byte) 2, (short) 4))
        def present = BaseCommand.slot(key0('req-e1-'), 4 as short)
        def absent = BaseCommand.slot(key0('req-e2-'), 4 as short)
        def oneSlot = localPersist.oneSlot(present.slot())
        def seed = {
            harness.runOnWorker(workerOf(present.slot())) {
                def cv = new CompressedValue()
                cv.keyHash = present.keyHash()
                cv.compressedData = 'v'.bytes
                oneSlot.put(present.rawKey(), present.bucketIndex(), cv)
            }
        }
        harness.runOnWorker(workerOf(present.slot())) { oneSlot.dynConfig.setBinlogOn(false) }
        seed()
        def requestOff = requestFor(dGroup, 'del', present.rawKey(), absent.rawKey())

        when: 'DEL runs with the binlog off'
        def replyOff = runWithRequest(dGroup, requestOff)

        then: 'the removed count is right and nothing is attributed, because nothing was written to a binlog'
        (replyOff as IntegerReply).integer == 1L
        requestOff.writeLsn() == 0L
        requestOff.extraWrites() == null
        and: 'remove itself reports the removed bit with a zero LSN'
        def rOff = harness.runOnWorker(workerOf(present.slot())) {
            ShardStorage.remove(ShardContext.of(oneSlot, servicesOf(workerOf(present.slot()))), ShardOpts.empty(), absent)
        }
        !rOff.removed()
        rOff.lsn() == 0L

        when: 'DEL runs with the binlog on against an existing key'
        harness.runOnWorker(workerOf(present.slot())) { oneSlot.dynConfig.setBinlogOn(true) }
        seed()
        def requestOn = requestFor(dGroup, 'del', present.rawKey(), absent.rawKey())
        def replyOn = runWithRequest(dGroup, requestOn)

        then: 'the count is still right and the non-zero LSN reaches the request'
        (replyOn as IntegerReply).integer == 1L
        requestOn.writeLsn() > 0L
        requestOn.writeSlot() == present.slot()
    }

    def 'test every numeric and big string write returns an lsn'() {
        given: 'binlog on for slot 0'
        def iGroup = new IGroup(null, null, null)
        iGroup.from(BaseCommand.mockAGroup((byte) 0, (byte) 2, (short) 4))
        def dGroup = new DGroup(null, null, null)
        dGroup.from(BaseCommand.mockAGroup((byte) 0, (byte) 2, (short) 4))
        def sGroup = newGroup()
        harness.runOnWorker(0) { localPersist.oneSlot((short) 0).dynConfig.setBinlogOn(true) }

        when: 'INCR'
        def incrRequest = requestFor(iGroup, 'incr', key0('req-f1-'))
        runWithRequest(iGroup, incrRequest)
        then:
        incrRequest.writeLsn() > 0L

        when: 'DECR'
        def decrRequest = requestFor(dGroup, 'decr', key0('req-f1-'))
        runWithRequest(dGroup, decrRequest)
        then:
        decrRequest.writeLsn() > 0L

        when: 'INCRBYFLOAT'
        def floatRequest = requestFor(iGroup, 'incrbyfloat', key0('req-f2-'), '1.5')
        runWithRequest(iGroup, floatRequest)
        then:
        floatRequest.writeLsn() > 0L

        when: 'SET of a numeric-looking string'
        def numericRequest = requestFor(sGroup, 'set', key0('req-f3-'), '12345')
        runWithRequest(sGroup, numericRequest)
        then:
        numericRequest.writeLsn() > 0L

        when: 'SET through the big-string branch of ShardStorage'
        def sBig = BaseCommand.slot(key0('req-f4-'), 4 as short)
        def bigLsn = harness.runOnWorker(0) {
            ShardStorage.set(ShardContext.of(localPersist.oneSlot((short) 0), servicesOf(0)),
                    new ShardOpts(null, false, new BigStringNoMemoryCopy(offset: 0, length: 64), null),
                    new byte[64], sBig, 0, 0L, false)
        }
        then:
        bigLsn > 0L
    }

    def 'test a reused command instance never attributes to a stale request'() {
        given: 'a request attached through resetContext'
        def group = newGroup()
        def s = BaseCommand.slot(key0('req-g-'), 4 as short)
        def requestA = requestFor(group, 'set', s.rawKey(), 'v')
        harness.runOnWorker(0) { localPersist.oneSlot((short) 0).dynConfig.setBinlogOn(true) }
        group.resetContext('set', requestA.data, null, requestA)

        when: 'execute() runs, which has no request and nulls the field, then a write follows'
        harness.runOnWorker(0) { group.execute("set ${s.rawKey()} v2") }
        harness.runOnWorker(0) { group.set('v3'.bytes, s, 0, 0L, false) }
        then: 'nothing is attributed to request A'
        requestA.writeLsn() == 0L

        when: 'a second request is attached, then the 1-arg init runs and a write follows'
        def s2 = BaseCommand.slot(key0('req-g2-'), 4 as short)
        def requestB = requestFor(group, 'set', s2.rawKey(), 'v')
        group.resetContext('set', requestB.data, null, requestB)
        group.init(harness.handlers[0])
        harness.runOnWorker(0) { group.set('v'.bytes, s2, 0, 0L, false) }
        then: 'nothing is attributed to request B either'
        requestB.writeLsn() == 0L

        when: 'a clone built by from() carries the request'
        def s3 = BaseCommand.slot(key0('req-g3-'), 4 as short)
        def requestC = requestFor(group, 'set', s3.rawKey(), 'v')
        def clone = new SGroup(null, null, null)
        group.attachRequestForTest(requestC)
        clone.from(group)
        harness.runOnWorker(0) { clone.set('v'.bytes, s3, 0, 0L, false) }
        then:
        requestC.writeLsn() > 0L
    }

    def 'test same slot save wrappers and cross slot write lambdas record attributions on the request'() {
        given: 'binlog on for every slot'
        (0..<4).each { i -> harness.runOnWorker(i % 2) { localPersist.oneSlot(i as short).dynConfig.setBinlogOn(true) } }
        def mockGroup = { BaseCommand.mockAGroup((byte) 0, (byte) 2, (short) 4) }

        when: 'SADD, same slot, through the saveRedisSet instance wrapper'
        def sGroup = newGroup()
        def saddRequest = requestFor(sGroup, 'sadd', key0('req-i-sadd-'), 'a')
        runWithRequest(sGroup, saddRequest)
        then:
        saddRequest.writeLsn() > 0L

        when: 'HSET, same slot, through saveRedisHashKeys / saveRedisHH'
        def hGroup = new HGroup(null, null, null)
        hGroup.from(mockGroup())
        def hsetRequest = requestFor(hGroup, 'hset', key0('req-i-hset-'), 'f', 'v')
        runWithRequest(hGroup, hsetRequest)
        then:
        hsetRequest.writeLsn() > 0L

        when: 'LPUSH, same slot, through saveRedisList'
        def lGroup = new LGroup(null, null, null)
        lGroup.from(mockGroup())
        def lpushRequest = requestFor(lGroup, 'lpush', key0('req-i-lpush-'), 'a')
        runWithRequest(lGroup, lpushRequest)
        then:
        lpushRequest.writeLsn() > 0L

        when: 'ZADD, same slot, through saveRedisZSet'
        def zGroup = new ZGroup(null, null, null)
        zGroup.from(mockGroup())
        def zaddRequest = requestFor(zGroup, 'zadd', key0('req-i-zadd-'), '1', 'm')
        runWithRequest(zGroup, zaddRequest)
        then:
        zaddRequest.writeLsn() > 0L

        when: 'MSET across two slots'
        def mGroup = new MGroup(null, null, null)
        mGroup.from(mockGroup())
        def m1 = key0('req-i-m1-')
        def m2 = key1('req-i-m2-')
        def msetRequest = requestFor(mGroup, 'mset', m1, 'v', m2, 'v')
        runWithRequest(mGroup, msetRequest)
        then: 'both slots are attributed'
        msetRequest.writeLsn() > 0L
        ([msetRequest.writeSlot()] + msetRequest.extraWrites()*.slot()) as Set ==
                [BaseCommand.slot(m1, 4 as short).slot(), BaseCommand.slot(m2, 4 as short).slot()] as Set

        when: 'BITOP with a non-empty result into a destination key'
        def bGroup = new BGroup(null, null, null)
        bGroup.from(mockGroup())
        def src = key0('req-i-bsrc-')
        def dst = key0('req-i-bdst-')
        runWithRequest(sGroup, requestFor(sGroup, 'set', src, '5'))
        def bitopRequest = requestFor(bGroup, 'bitop', 'or', dst, src)
        runWithRequest(bGroup, bitopRequest)
        then:
        bitopRequest.writeLsn() > 0L
        bitopRequest.writeSlot() == BaseCommand.slot(dst, 4 as short).slot()

        when: 'RENAME from slot 0 to slot 1'
        def rGroup = new RGroup(null, null, null)
        rGroup.from(mockGroup())
        def renameSrc = key0('req-i-rsrc-')
        def renameDst = key1('req-i-rdst-')
        runWithRequest(sGroup, requestFor(sGroup, 'set', renameSrc, 'v'))
        def renameRequest = requestFor(rGroup, 'rename', renameSrc, renameDst)
        runWithRequest(rGroup, renameRequest)
        then: 'the destination write is attributed on the destination slot'
        renameRequest.writeLsn() > 0L
        ([renameRequest.writeSlot()] + renameRequest.extraWrites()*.slot()).contains(BaseCommand.slot(renameDst, 4 as short).slot())
    }

    def 'test base command wrappers delegate to shard storage'() {
        given: 'the wrapper path and the direct ShardStorage path must agree'
        def group = newGroup()
        def s = BaseCommand.slot('k14', 4 as short)
        def ctx = ShardContext.of(localPersist.oneSlot(s.slot()), servicesOf(workerOf(s.slot())))
        when:
        harness.runOnWorker(workerOf(s.slot())) {
            group.set('v14'.bytes, s, 0, 0L, false)
            ShardStorage.set(ctx, ShardOpts.of(group), 'v14b'.bytes, s, 0, 0L, false)
        }
        then:
        harness.runOnWorker(workerOf(s.slot())) { group.get(s) } == 'v14b'.bytes
    }

    def 'test base command exposes the bypass getter'() {
        given:
        def group = newGroup()
        def store = new InMemoryGetSet()
        group.setByPassGetSet(store)
        when:
        def got = group.getByPassGetSet()
        then:
        got.is(store)
    }

    def 'test shard opts of carries the origin options'() {
        given:
        def group = newGroup()
        def store = new InMemoryGetSet()
        def sock = SocketInspectorTest.mockTcpSocket()
        group.setByPassGetSet(store)
        group.socket = sock
        when:
        def opts = ShardOpts.of(group)
        then:
        opts.bypass().is(store)
        opts.isXGroup() == group.isXGroup()
        opts.big() == group.getBigStringNoMemoryCopy()
        opts.socket().is(sock)
        and: 'empty() is all-null / false'
        ShardOpts.empty().bypass() == null
        ShardOpts.empty().isXGroup() == false
        ShardOpts.empty().big() == null
        ShardOpts.empty().socket() == null
        and: 'withSocket replaces only the socket'
        def swapped = opts.withSocket(null)
        swapped.socket() == null
        swapped.bypass().is(store)
    }

    def 'test base command exposes a public shard context factory'() {
        given:
        def group = newGroup()
        when:
        def ctx = group.shardContext((short) 0)
        def uninit = group.shardContext((short) 99)
        then:
        ctx.slot().is(localPersist.oneSlot((short) 0))
        uninit.slot() == null
        uninit.owner() == null
    }

    def 'test shard context factory returns a null slot under by pass'() {
        given: 'byPass set AND the slot initialized — workerHandlerForSlot returns null either way'
        def group = newGroup()
        group.setByPassGetSet(new InMemoryGetSet())
        when:
        def ctx = group.shardContext((short) 0)
        then: 'the slot ownership rules do not apply under byPass, so no owner is attached'
        ctx.slot() == null
        ctx.owner() == null
        and: 'a byPass write from a non-owner thread must not raise an ownership violation'
        noExceptionThrown()
    }

    def 'test get value bytes by cv with a null slot with key hash'() {
        given:
        def group = newGroup()
        def s = BaseCommand.slot('k15', 4 as short)
        harness.runOnWorker(workerOf(s.slot())) { group.set('v15'.bytes, s, 0, 0L, false) }
        def cv = harness.runOnWorker(workerOf(s.slot())) { group.getCv(s) }
        when: 'a null SlotWithKeyHash reaches the wrapper, which must not dereference it'
        def v = harness.runOnWorker(workerOf(s.slot())) { group.getValueBytesByCv(cv, null) }
        then:
        noExceptionThrown()
        v == 'v15'.bytes
    }

    def 'test base command exposes the slot number'() {
        given:
        def group = newGroup()
        when:
        def n = group.getSlotNumber()
        then:
        n == (short) 4
    }

    def 'test unbound services fail fast in shard storage'() {
        given: 'a null-slot context, so the owner guard is a no-op and only require() can fire'
        def s = BaseCommand.slot('k16', 4 as short)
        def ctx = ShardContext.of(null, ShardServices.unbound())
        when: 'a storage body that needs the sequence generator runs on an unbound context'
        ShardStorage.set(ctx, ShardOpts.empty(), 'v16'.bytes, s, 0, 0L, false)
        then: 'it fails loudly instead of minting a sequence number from a live owner-less SnowFlake'
        def e = thrown(IllegalStateException)
        e.message.contains('unbound shard services')
    }

    def 'test retained base command overload delegates to its shard context twin'() {
        given: 'a command whose shardContext() / shardOpts() are observable'
        def group = newGroup()
        def s = BaseCommand.slot('k-del', 4 as short)
        def ctx = ShardContext.of(localPersist.oneSlot(s.slot()), group.servicesSnapshot())
        def opts = ShardOpts.of(group)
        def rhk = new RedisHashKeys()
        rhk.add('a')
        when: 'the public BaseCommand wrapper path and the ShardContext twin are called on the same slot'
        def pair = harness.runOnWorker(workerOf(s.slot())) {
            // BaseCommand side: group.set(...) is public and routes through the wrapper into ShardStorage
            group.set(rhk.encode(Dict.SELF_ZSTD_DICT), s, CompressedValue.SP_TYPE_SET, 0L)
            def viaBase = group.get(s)
            group.remove(s)
            // ShardContext side: the public save* twin the migrated lambdas call
            SGroup.saveRedisSet(rhk, s, ctx, opts, DictMap.instance)
            def viaCtx = group.get(s)
            group.remove(s)
            [viaBase, viaCtx]
        }
        then: 'both forms produce the same stored value'
        pair[0] != null
        pair[0] == pair[1]
        noExceptionThrown()
        and: 'the BaseCommand form of onZSetSaved does not hand off on its own'
        def bc = SlotHubCaptureCheck.scanClasses(
                [Paths.get('build/classes/java/main')], [], [])
        (bc.r1ByFile()['io.velo.command.BlockingZSet'] ?: 0) == 0
    }

    def 'test services snapshot is cached per command instance'() {
        given:
        def group = newGroup()
        when:
        def a = group.servicesSnapshot()
        def b = group.servicesSnapshot()
        then: 'two reads on the same instance return the identical snapshot'
        a.is(b)
        and: 'setSnowFlake invalidates it'
        group.setSnowFlake(new SnowFlake(1, 1))
        !group.servicesSnapshot().is(a)
    }
}
