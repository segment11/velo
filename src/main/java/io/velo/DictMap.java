package io.velo;

import java.io.DataInputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.commons.io.FileUtils;
import org.jetbrains.annotations.TestOnly;
import org.jetbrains.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.velo.ShardServices;
import io.velo.SlotHub;
import io.velo.metric.SimpleGauge;
import io.velo.persist.LocalPersist;
import io.velo.repl.v2.BinlogPayloadCodec;

/**
 * Manages a map of dictionaries used for compression and decompression.
 * This class provides methods for adding, retrieving, and managing dictionaries, as well as handling metrics and persistence.
 */
public class DictMap implements NeedCleanUp {

    /**
     * Minimum data length to trigger compression.
     */
    public static int TO_COMPRESS_MIN_DATA_LENGTH = 64;

    /**
     * Minimum data length to use the self-Zstd dictionary for compression.
     */
    public static int TO_COMPRESS_USE_SELF_DICT_MIN_DATA_LENGTH = 256;

    /**
     * Gauge for tracking dictionary compression metrics.
     */
    @VisibleForTesting
    static final SimpleGauge dictCompressedGauge = new SimpleGauge("dict", "Dict compressed metrics.", "name");

    static {
        dictCompressedGauge.register();
    }

    /**
     * Singleton instance of DictMap.
     */
    private static final DictMap instance = new DictMap();

    /**
     * Returns the singleton instance of DictMap.
     *
     * @return the singleton instance of DictMap
     */
    public static DictMap getInstance() {
        return instance;
    }

    /**
     * Private constructor to enforce the singleton pattern.
     */
    private DictMap() {
        initMetricsCollect();
    }

    /**
     * Logger for logging information and errors.
     */
    private static final Logger log = LoggerFactory.getLogger(DictMap.class);

    private record DictSnapshot(int[] seqs, Dict[] dicts) {
    }

    private static final DictSnapshot EMPTY_SNAPSHOT = new DictSnapshot(new int[0], new Dict[0]);
    private static final int DICT_SNAPSHOT_SCAN_LIMIT = 64;

    private volatile DictSnapshot dictBySeqSnapshot = EMPTY_SNAPSHOT;

    private void refreshDictBySeqSnapshot() {
        int n = cacheDictBySeq.size();
        if (n == 0) {
            dictBySeqSnapshot = EMPTY_SNAPSHOT;
            return;
        }
        int[] seqs = new int[n];
        Dict[] dicts = new Dict[n];
        int i = 0;
        for (var entry : cacheDictBySeq.entrySet()) {
            if (i >= n) {
                break;
            }
            seqs[i] = entry.getKey();
            dicts[i] = entry.getValue();
            i++;
        }
        dictBySeqSnapshot = new DictSnapshot(seqs, dicts);
    }

    /**
     * Retrieves a dictionary by its sequence number.
     * Uses a copy-on-write {@code volatile DictSnapshot(int[] seqs, Dict[] dicts)} scan for small dict counts
     * to avoid {@link Integer} boxing and {@link ConcurrentHashMap} lookup overhead.
     *
     * @param seq the sequence number of the dictionary
     * @return the dictionary with the specified sequence number, or null if not found
     */
    public Dict getDictBySeq(int seq) {
        var snap = dictBySeqSnapshot;
        var seqs = snap.seqs;
        int len = seqs.length;
        if (len == 0) {
            return null;
        }
        if (len == 1) {
            return seqs[0] == seq ? snap.dicts[0] : null;
        }
        if (len <= DICT_SNAPSHOT_SCAN_LIMIT) {
            for (int i = 0; i < len; i++) {
                if (seqs[i] == seq) {
                    return snap.dicts[i];
                }
            }
            return null;
        }
        return cacheDictBySeq.get(seq);
    }

    /**
     * Retrieves a dictionary by its key prefix or suffix.
     *
     * @param keyPrefixOrSuffix the key prefix or suffix of the dictionary
     * @return the dictionary with the specified key prefix or suffix, or null if not found
     */
    public Dict getDict(String keyPrefixOrSuffix) {
        return cacheDict.get(keyPrefixOrSuffix);
    }

    private final LocalPersist localPersist = LocalPersist.getInstance();

    /**
     * Stores a dictionary under the given key prefix or suffix.
     *
     * @param keyPrefixOrSuffix the key prefix or suffix of the dictionary
     * @param dict              the dictionary to put
     * @return the stored dict — i.e. the (possibly seq-regenerated) dict actually
     * inserted. This is NOT the previous dict for that prefix; the map
     * uses "store, don't replace" semantics, so the caller's {@code dict}
     * reference is what ends up in both the cache and the file.
     */
    public synchronized Dict putDict(String keyPrefixOrSuffix, Dict dict) {
        // The reserved SELF_ZSTD_DICT_SEQ is owned by the self-dict singleton.
        // generateRandomSeq() never returns 1 after the round-2 fix, but a caller
        // (e.g. corrupted binlog replay, hand-crafted test dict) could still force
        // it via setSeq(). Fail fast — do not silently regenerate, because the
        // value would already be on disk and the file write below would corrupt
        // the dict-map.
        assert dict.getSeq() != Dict.SELF_ZSTD_DICT_SEQ;

        // check dict seq is already in cache
        var existDict = cacheDictBySeq.get(dict.getSeq());
        if (existDict != null) {
            // generate new seq
            dict.setSeq(Dict.generateRandomSeq());
            // check again
            var existDict2 = cacheDictBySeq.get(dict.getSeq());
            if (existDict2 != null) {
                throw new RuntimeException("Dict seq conflict, dict seq=" + dict.getSeq());
            }
        }

        return storeDict(keyPrefixOrSuffix, dict);
    }

    /**
     * Slave-side idempotent apply. Stores {@code dict} under the master's exact seq, or returns the
     * already-present dict for that seq without touching anything. Unlike {@link #putDict} it never
     * regenerates the seq — values reference their dict by seq, so a slave must preserve the master's
     * seq or the values become undecodable. Being a no-op when the seq is already present makes it safe
     * for multiple slots to fetch the same dict concurrently during their own exists phase: whoever
     * stores it first wins, the rest are no-ops. No skip/barrier ordering is needed.
     *
     * @param keyPrefixOrSuffix the key prefix or suffix of the dictionary
     * @param dict              the dictionary to apply, carrying the master's seq
     * @return the dict now stored for that seq (the caller's {@code dict} if freshly stored, else the
     * existing one)
     */
    public synchronized Dict putDictIfNotExist(String keyPrefixOrSuffix, Dict dict) {
        assert dict.getSeq() != Dict.SELF_ZSTD_DICT_SEQ;

        var existDict = cacheDictBySeq.get(dict.getSeq());
        if (existDict != null) {
            return existDict;
        }

        return storeDict(keyPrefixOrSuffix, dict);
    }

    /**
     * Persists {@code dict} under its current seq: writes it to the dict-map file, updates the in-memory
     * caches, then appends it to the binlog for downstream replicas. The caller is responsible for having
     * resolved the seq (regenerate on conflict for {@link #putDict}, or no-op-if-present for
     * {@link #putDictIfNotExist}).
     */
    private Dict storeDict(String keyPrefixOrSuffix, Dict dict) {
        // 1. Write to file first — if this fails the dict is rejected outright
        try {
            fos.write(dict.encode(keyPrefixOrSuffix));
        } catch (IOException e) {
            throw new RuntimeException("Write dict to file error", e);
        }

        // 2. Update the in-memory cache BEFORE the binlog. The dict is already
        // persisted to disk above, so it is usable for compression/decompression
        // in this session regardless of binlog status.
        TrainSampleJob.addKeyPrefixGroupIfNotExist(keyPrefixOrSuffix);
        dict.setKeyPrefixOrSuffix(keyPrefixOrSuffix);
        dict.initCtx();
        cacheDictBySeq.put(dict.getSeq(), dict);
        cacheDict.put(keyPrefixOrSuffix, dict);
        refreshDictBySeqSnapshot();

        // 3. Append to binlog last. Dicts are node-global and referenced by ANY slot's compressed values,
        // but replication streams are per-slot: a slot-migration target replicates only the migrated slot's
        // binlog, not firstOneSlot. So the dict-creation entry must flow through EVERY initialized slot's
        // binlog — otherwise a replica/migration-target that does not stream firstOneSlot never receives an
        // incrementally-created dict and cannot decompress the values that reference it. The apply is
        // idempotent (putDictIfNotExist), so a full replica that streams every slot just no-ops the repeats.
        //
        // A binlog failure here is a REPLICATION event (that slave will not see this dict), NOT a put failure
        // — the dict is already in the cache and on disk. Log loudly and let operators detect the drift; do
        // not rethrow (it would leave the cache/file consistent but confuse the caller). Use a non-blocking
        // asyncRun per slot so we never hold the DictMap monitor across a cross-eventloop wait.
        for (var oneSlot : localPersist.initializedOneSlots()) {
            if (!oneSlot.getDynConfig().isBinlogOn()) {
                continue;
            }

            var dictRecord = new BinlogPayloadCodec.DictPayload(keyPrefixOrSuffix, dict.getSeq(), dict.getDictBytes()).toRecord();
            // invoke, not post: post rethrows on the inline path, which for the slots this worker owns would
            // propagate out of the DictMap monitor and abort the remaining slots' broadcast
            final var slotForLog = oneSlot.slot();
            SlotHub.invoke(oneSlot.slot(), ShardServices.unbound(), ctx -> {
                ctx.slot().appendBinlogRecord(dictRecord);
                return null;
            }).whenException(e ->
                            // Master-slave divergence: dict is in the master's cache and dict-map.dat, but no
                            // binlog entry was created for this slot, so a replica of it will not receive the
                            // dict. Operators must repair via re-train or a manual xdict sync.
                            log.error("Append binlog error (dict is in master cache but not replicated to slave), " +
                                    "dict key prefix={}, seq={}, slot={}", keyPrefixOrSuffix, dict.getSeq(), slotForLog, e));
        }

        return dict;
    }

    /**
     * Returns a copy of the cache dictionary map.
     *
     * @return a copy of the cache dictionary map
     */
    public HashMap<String, Dict> getCacheDictCopy() {
        return new HashMap<>(cacheDict);
    }

    /**
     * Returns a copy of the cache dictionary by sequence map.
     *
     * @return a copy of the cache dictionary by sequence map
     */
    public TreeMap<Integer, Dict> getCacheDictBySeqCopy() {
        return new TreeMap<>(cacheDictBySeq);
    }

    /**
     * Cache for dictionaries by key prefix or suffix.
     */
    private final ConcurrentHashMap<String, Dict> cacheDict = new ConcurrentHashMap<>();

    /**
     * Cache for dictionaries by sequence number.
     */
    private final ConcurrentHashMap<Integer, Dict> cacheDictBySeq = new ConcurrentHashMap<>();

    /**
     * Returns the size of the dictionary map.
     *
     * @return the size of the dictionary map
     */
    public int dictSize() {
        return cacheDictBySeq.size();
    }

    /**
     * File output stream for writing dictionaries to a file.
     */
    private FileOutputStream fos;

    /**
     * Sets the file output stream (test only).
     *
     * @param fos the new file output stream
     */
    @TestOnly
    public void setFos(FileOutputStream fos) {
        this.fos = fos;
    }

    /**
     * Returns the file output stream (test only).
     *
     * @return the file output stream
     */
    @TestOnly
    public FileOutputStream getFos() {
        return fos;
    }

    /**
     * Cleans up resources used by the dictionary map.
     */
    @Override
    public synchronized void cleanUp() {
        if (fos != null) {
            // finally block ensures fos is always nulled, even if close() throws.
            // Without it, a transient I/O error during shutdown leaves fos pointing
            // at a closed-or-broken stream, and the next cleanUp() / putDict()
            // would call into a closed stream (silently no-op'd or throws).
            // Use System.out/err directly: the SLF4J logger may already be
            // shut down at this point in the server-stop sequence.
            try {
                fos.close();
                System.out.println("Close dict fos");
            } catch (IOException e) {
                System.err.println("Close dict fos error, message=" + e.getMessage());
            } finally {
                fos = null;
            }
        }

        for (var entry : cacheDictBySeq.entrySet()) {
            entry.getValue().closeCtx();
        }
    }

    /**
     * Clears all dictionaries from the map and truncates the dictionary file.
     */
    public synchronized void clearAll() {
        for (var entry : cacheDictBySeq.entrySet()) {
            entry.getValue().closeCtx();
        }

        cacheDict.clear();
        cacheDictBySeq.clear();
        dictBySeqSnapshot = EMPTY_SNAPSHOT;

        // truncate file
        try {
            fos.getChannel().truncate(0);
            log.info("Truncate dict file");
        } catch (IOException e) {
            throw new RuntimeException("Truncate dict file error", e);
        }
    }

    /**
     * File name for the dictionary map file.
     */
    private static final String FILE_NAME = "dict-map.dat";

    /**
     * Initializes the dictionary map from the given directory.
     *
     * @param dirFile the directory file to initialize from
     * @throws IOException if an I/O error occurs while reading or creating the dict map file
     */
    public synchronized void initDictMap(File dirFile) throws IOException {
        var file = new File(dirFile, FILE_NAME);
        if (!file.exists()) {
            FileUtils.touch(file);
        }

        this.fos = new FileOutputStream(file, true);

        int n = 0;
        ArrayList<Integer> loadedSeqList = new ArrayList<>();
        // fix: wrap in try-with-resources so the DataInputStream (and underlying FileInputStream) is always closed.
        // previously the stream was never closed, leaking a file descriptor on every call.
        if (file.length() > 0) {
            try (var is = new DataInputStream(new FileInputStream(file))) {
                while (true) {
                    var dictWithKey = Dict.decode(is);
                    if (dictWithKey == null) {
                        break;
                    }

                    var dict = dictWithKey.dict();
                    dict.initCtx();

                    cacheDictBySeq.put(dict.getSeq(), dict);
                    cacheDict.put(dictWithKey.keyPrefixOrSuffix(), dict);

                    loadedSeqList.add(dict.getSeq());
                    n++;
                }
            }
        }

        refreshDictBySeqSnapshot();
        log.info("Dict map init, map size={}, seq map size={}, n={}, loaded seq list={}",
                cacheDict.size(), cacheDictBySeq.size(), n, loadedSeqList);

        // add exists dict key prefix or suffix as train sample key prefix or suffix group, so new request values can use exist dict directly
        for (var entry : cacheDict.entrySet()) {
            var keyPrefixOrSuffix = entry.getKey();
            TrainSampleJob.addKeyPrefixGroupIfNotExist(keyPrefixOrSuffix);
        }
    }

    /**
     * Label values for self dictionary metrics.
     */
    private final List<String> labelValuesSelf = List.of("self_");

    /**
     * Initializes the metrics collection for dictionary compression.
     */
    private void initMetricsCollect() {
        // only the first slot shows global metrics
        dictCompressedGauge.addRawGetter(() -> {
            var map = new HashMap<String, SimpleGauge.ValueWithLabelValues>();

            for (var entry : cacheDict.entrySet()) {
                var keyPrefixOrSuffix = entry.getKey();
                var dict = entry.getValue();
                var labelValues = List.of(keyPrefixOrSuffix);

                var compressedCount = dict.compressedCountTotal.sum();
                var compressedRatio = dict.compressedRatio();

                map.put("dict_compressed_count_" + dict.getSeq(), new SimpleGauge.ValueWithLabelValues((double) compressedCount, labelValues));
                map.put("dict_compressed_ratio_" + dict.getSeq(), new SimpleGauge.ValueWithLabelValues(compressedRatio, labelValues));
            }

            // self dict
            var compressedCount = Dict.SELF_ZSTD_DICT.compressedCountTotal.sum();
            var compressedRatio = Dict.SELF_ZSTD_DICT.compressedRatio();

            map.put("dict_compressed_count_" + Dict.SELF_ZSTD_DICT_SEQ, new SimpleGauge.ValueWithLabelValues((double) compressedCount, labelValuesSelf));
            map.put("dict_compressed_ratio_" + Dict.SELF_ZSTD_DICT_SEQ, new SimpleGauge.ValueWithLabelValues(compressedRatio, labelValuesSelf));

            return map;
        });
    }
}
