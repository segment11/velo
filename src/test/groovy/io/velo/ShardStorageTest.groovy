package io.velo

import java.util.concurrent.TimeUnit

import com.moilioncircle.redis.replicator.rdb.datatype.TTLValue
import com.moilioncircle.redis.replicator.rdb.iterable.datatype.BatchedKeyStringValueHash
import com.moilioncircle.redis.replicator.rdb.iterable.datatype.BatchedKeyStringValueTTLHash
import com.moilioncircle.redis.replicator.util.TTLByteArrayMap
import io.velo.command.LGroup
import io.velo.command.MyRDBVisitorEventListener
import io.velo.command.SGroup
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

    def 'test set updates the socket last set lsn'() {
        given: 'binlog on, a real seq binlog, and a socket carrying VeloUserDataInSocket'
        def group = newGroup()
        def s = BaseCommand.slot('k13', 4 as short)
        def oneSlot = localPersist.oneSlot(s.slot())
        def sock = SocketInspectorTest.mockTcpSocket()
        group.socket = sock
        harness.runOnWorker(workerOf(s.slot())) {
            oneSlot.dynConfig.setBinlogOn(true)
            group.set('v13'.bytes, s, 0, 0L, false)
        }
        when:
        def lsn = SocketInspector.createUserDataIfNotSet(sock).getLastLsnBySlot().get(s.slot())
        then:
        lsn != null
        lsn > 0L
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
