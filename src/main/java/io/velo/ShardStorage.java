package io.velo;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;

import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import io.velo.BaseCommand.SlotWithKeyHash;
import io.velo.persist.BigStringFileMissingException;
import io.velo.persist.CannotReadException;
import io.velo.persist.KeyLoader;
import io.velo.persist.LocalPersist;
import io.velo.persist.OneSlot;
import io.velo.persist.ReadonlyException;
import io.velo.persist.Wal;

/**
 * The storage bodies, as functions of a {@link ShardContext} plus an immutable {@link ShardOpts}.
 * <p>
 * Every entry point starts with a null-tolerant {@code ctx.owner()} check — a service with no owner is
 * not worker-owned and stays unchecked — and reads each worker-owned service through a
 * {@code require(...)} that fails fast on an unbound context rather than minting a sequence number
 * from a live owner-less {@link SnowFlake}.
 * <p>
 * The bodies are copied from {@code BaseCommand}; {@code BaseCommand}'s methods become thin wrappers
 * that build a context and delegate here. The six write entry points return the binlog head LSN after
 * the write ({@code 0L} when nothing was written to a binlog: bypassed, or binlog off) instead of
 * writing the client's socket — {@code BaseCommand} records it on the request, and the net worker owns
 * the {@code WAIT} write table. {@link #remove} returns a {@link RemoveResult}, so {@code DEL}'s count
 * stays correct on a slot whose binlog is off.
 */
public final class ShardStorage {

    private static final LocalPersist localPersist = LocalPersist.getInstance();

    private static final DictMap dictMap = DictMap.getInstance();

    private static final int MAX_LONG_VALUE_IN_BYTES_LENGTH = String.valueOf(Long.MAX_VALUE).length();

    private ShardStorage() {
    }

    private static void guard(ShardContext ctx, String what) {
        var o = ctx.owner();
        if (o != null) {
            o.check("ShardStorage." + what);
        }
    }

    // ------------------------------------------------------------------
    // slot-match recorder (observation only — no behaviour change, no signature change)
    // ------------------------------------------------------------------

    private static final AtomicLong SLOT_MISMATCH_COUNT = new AtomicLong();

    private static final List<String> SLOT_MISMATCH_SITES = new CopyOnWriteArrayList<>();

    private static final int SLOT_MISMATCH_SITES_MAX = 64;

    private static volatile boolean slotMismatchRecording = true;

    /**
     * Returns how many entry-point calls resolved a slot other than the one their {@link ShardContext} was built for.
     *
     * @return the recorded slot mismatch count
     */
    @TestOnly
    public static long slotMismatchCount() {
        return SLOT_MISMATCH_COUNT.get();
    }

    /** Resets the recorded slot mismatch count and sites. Test only. */
    @TestOnly
    public static void resetSlotMismatchCountForTest() {
        SLOT_MISMATCH_COUNT.set(0);
        SLOT_MISMATCH_SITES.clear();
    }

    /**
     * Returns the recorded slot mismatch sites.
     *
     * @return the recorded {@code <entryPoint>@slot<ctxSlot>->slot<slot>} sites, in record order, capped at 64
     */
    @TestOnly
    public static List<String> slotMismatchSitesForTest() {
        return List.copyOf(SLOT_MISMATCH_SITES);
    }

    /**
     * Enables or disables slot mismatch recording. Test only.
     *
     * @param enabled true to enable recording, false to disable it
     */
    @TestOnly
    public static void setSlotMismatchRecordingForTest(boolean enabled) {
        slotMismatchRecording = enabled;
    }

    /**
     * Records a context / key slot mismatch. Every public entry point calls this exactly once per external
     * invocation; internal recursive calls go through the {@code *Internal} helpers and never record again.
     *
     * @param ctx        the target worker's context
     * @param slot       the slot the entry point resolves
     * @param entryPoint the entry point name, for the recorded site
     */
    private static void recordSlotMatch(ShardContext ctx, short slot, String entryPoint) {
        var ctxSlot = ctx.slot();
        if (ctxSlot == null || ctxSlot.slot() == slot || !slotMismatchRecording) {
            return;
        }
        SLOT_MISMATCH_COUNT.incrementAndGet();
        if (SLOT_MISMATCH_SITES.size() < SLOT_MISMATCH_SITES_MAX) {
            SLOT_MISMATCH_SITES.add(entryPoint + "@slot" + ctxSlot.slot() + "->slot" + slot);
        }
    }

    private static <T> T require(T service, String name) {
        if (service == null) {
            throw new IllegalStateException("unbound shard services: " + name);
        }
        return service;
    }

    private static SnowFlake snowFlake(ShardContext ctx) {
        return require(ctx.snowFlake(), "snowFlake");
    }

    private static CompressStats compressStats(ShardContext ctx) {
        return require(ctx.compressStats(), "compressStats");
    }

    private static TrainSampleJob trainSampleJob(ShardContext ctx) {
        return require(ctx.trainSampleJob(), "trainSampleJob");
    }

    private static List<TrainSampleJob.TrainSampleKV> sampleToTrainList(ShardContext ctx) {
        return require(ctx.sampleToTrainList(), "sampleToTrainList");
    }

    private static int trainSampleListMaxSize(ShardContext ctx) {
        return ctx.trainSampleListMaxSize();
    }

    /**
     * @param oneSlot the slot that was just written
     * @return its binlog head LSN when the slot has a binlog and the binlog is on, else {@code 0L}
     */
    private static long headLsnOrZero(@NotNull OneSlot oneSlot) {
        var seqBinlog = oneSlot.getSeqBinlog();
        if (seqBinlog != null && oneSlot.getDynConfig() != null && oneSlot.getDynConfig().isBinlogOn()) {
            return seqBinlog.headLsn();
        }
        return 0L;
    }

    // ------------------------------------------------------------------
    // read
    // ------------------------------------------------------------------

    /**
     * Gets the CompressedValue for a key, optionally deferring big-string file loading.
     *
     * @param ctx           the target worker's context
     * @param opts          the origin's options
     * @param s             the precomputed slot and hash information
     * @param loadBigString whether to eagerly load the external big-string file body
     * @return the CompressedValue, or null if expired or not found
     */
    public static CompressedValue getCv(ShardContext ctx, ShardOpts opts, SlotWithKeyHash s,
                                        boolean loadBigString) {
        guard(ctx, "getCv");
        recordSlotMatch(ctx, s.slot(), "getCv");
        return getCvInternal(ctx, opts, s, loadBigString);
    }

    private static CompressedValue getCvInternal(ShardContext ctx, ShardOpts opts, SlotWithKeyHash s,
                                                 boolean loadBigString) {
        var key = s.rawKey();
        var slot = s.slot();

        CompressedValue cv;
        if (opts.bypass() != null) {
            var bufOrCompressedValue = opts.bypass().getBuf(slot, key, s.bucketIndex(), s.keyHash());
            if (bufOrCompressedValue == null) {
                return null;
            }
            cv = bufOrCompressedValue.cv() != null ? bufOrCompressedValue.cv() :
                    CompressedValue.decode(bufOrCompressedValue.buf(), Wal.keyBytes(key), s.keyHash());
        } else {
            var oneSlot = localPersist.oneSlot(slot);
            if (!oneSlot.isCanRead() && !opts.isXGroup()) {
                throw new CannotReadException();
            }
            cv = oneSlot.getDecodedCv(key, s.bucketIndex(), s.keyHash());
            if (cv == null) {
                return null;
            }
        }

        if (cv.isExpired()) {
            return null;
        }

        if (loadBigString) {
            loadBigStringBodyInternal(ctx, opts, cv, s);
        }

        return cv;
    }

    /**
     * Hydrates an external big-string pointer CompressedValue by loading its file bytes.
     *
     * @param ctx  the target worker's context
     * @param opts the origin's options
     * @param cv   the compressed value to hydrate
     * @param s    the precomputed slot and hash information
     */
    public static void loadBigStringBody(ShardContext ctx, ShardOpts opts, CompressedValue cv,
                                         SlotWithKeyHash s) {
        if (!cv.isBigString()) {
            return;
        }
        guard(ctx, "loadBigStringBody");
        if (s != null) {
            recordSlotMatch(ctx, s.slot(), "loadBigStringBody");
        }
        loadBigStringBodyInternal(ctx, opts, cv, s);
    }

    private static void loadBigStringBodyInternal(ShardContext ctx, ShardOpts opts, CompressedValue cv,
                                                  SlotWithKeyHash s) {
        if (!cv.isBigString()) {
            return;
        }

        var oneSlot = localPersist.oneSlot(s.slot());

        var buffer = ByteBuffer.wrap(cv.getCompressedData());
        var uuid = buffer.getLong();
        var realDictSeq = buffer.getInt();

        var bigStringBytes = oneSlot.getBigStringFiles().getBigStringBytes(uuid, s.bucketIndex(), s.keyHash(), true);
        if (bigStringBytes == null) {
            throw new BigStringFileMissingException("data inconsistency: big string file missing for key=" + s.rawKey());
        }

        cv.setCompressedData(bigStringBytes);
        cv.setDictSeqOrSpType(realDictSeq);
    }

    /**
     * Gets value bytes from a CompressedValue.
     *
     * @param ctx  the target worker's context
     * @param opts the origin's options
     * @param cv   the CompressedValue to decompress
     * @param s    the precomputed slot and hash information, may be null
     * @return the decompressed value bytes
     */
    public static byte[] getValueBytesByCv(ShardContext ctx, ShardOpts opts, CompressedValue cv,
                                           @Nullable SlotWithKeyHash s) {
        guard(ctx, "getValueBytesByCv");
        if (s != null) {
            recordSlotMatch(ctx, s.slot(), "getValueBytesByCv");
        }
        return getValueBytesByCvInternal(ctx, opts, cv, s);
    }

    private static byte[] getValueBytesByCvInternal(ShardContext ctx, ShardOpts opts, CompressedValue cv,
                                                    @Nullable SlotWithKeyHash s) {
        if (cv.isBigString()) {
            loadBigStringBodyInternal(ctx, opts, cv, s);
        }
        if (cv.isTypeNumber()) {
            return String.valueOf(cv.numberValue()).getBytes();
        }

        if (cv.isCompressed()) {
            Dict dict = null;
            if (cv.isUseDict()) {
                var dictSeqOrSpType = cv.getDictSeqOrSpType();
                if (dictSeqOrSpType == Dict.SELF_ZSTD_DICT_SEQ) {
                    dict = Dict.SELF_ZSTD_DICT;
                } else {
                    dict = dictMap.getDictBySeq(dictSeqOrSpType);
                    if (dict == null) {
                        throw new DictMissingException("Dict not found, dict seq=" + dictSeqOrSpType);
                    }
                }
            }

            var beginT = System.nanoTime();
            var decompressed = cv.decompress(dict);
            var costT = System.nanoTime() - beginT;

            // stats
            var activeCompressStats = compressStats(ctx);
            activeCompressStats.incDecompressedCount();
            activeCompressStats.addDecompressedCostTimeTotalNs(costT);

            if (s != null && opts.bypass() == null) {
                localPersist.oneSlot(s.slot()).monitorBigKeyByValueLength(s.rawKey(), decompressed.length);
            }
            return decompressed;
        } else {
            var compressedData = cv.getCompressedData();
            if (s != null && opts.bypass() == null) {
                localPersist.oneSlot(s.slot()).monitorBigKeyByValueLength(s.rawKey(), compressedData.length);
            }
            return compressedData;
        }
    }

    private static boolean contain(Integer[] expectSpTypeArray, int spType) {
        for (var expectSpType : expectSpTypeArray) {
            if (expectSpType == spType) {
                return true;
            }
        }
        return false;
    }

    /**
     * Gets value bytes from a key.
     *
     * @param ctx               the target worker's context
     * @param opts              the origin's options
     * @param s                 the precomputed slot and hash information
     * @param expectTypeString  whether to expect the CompressedValue to be a string type or ignore
     * @param expectSpTypeArray the expected CompressedValue special type array
     * @return the value bytes, or null if not found
     */
    public static byte[] get(ShardContext ctx, ShardOpts opts, SlotWithKeyHash s,
                             boolean expectTypeString, Integer[] expectSpTypeArray) {
        guard(ctx, "get");
        recordSlotMatch(ctx, s.slot(), "get");
        var cv = getCvInternal(ctx, opts, s, true);
        if (cv == null) {
            return null;
        }
        if (expectTypeString && !cv.isTypeString()) {
            throw new TypeMismatchException("Expect type string, but got sp type=" + cv.getDictSeqOrSpType());
        }
        if (expectSpTypeArray.length > 0 && !contain(expectSpTypeArray, cv.getDictSeqOrSpType())) {
            throw new TypeMismatchException("Expect sp type array=" + Arrays.toString(expectSpTypeArray) + ", but got sp type=" + cv.getDictSeqOrSpType());
        }
        return getValueBytesByCvInternal(ctx, opts, cv, s);
    }

    /**
     * Checks if a key exists.
     *
     * @param ctx  the target worker's context
     * @param opts the origin's options
     * @param s    the precomputed slot and hash information
     * @return true if the key exists and is not expired
     */
    public static boolean exists(ShardContext ctx, ShardOpts opts, SlotWithKeyHash s) {
        guard(ctx, "exists");
        recordSlotMatch(ctx, s.slot(), "exists");
        if (opts.bypass() != null) {
            var bufOrCompressedValue = opts.bypass().getBuf(s.slot(), s.rawKey(),
                    s.bucketIndex(), s.keyHash());
            return bufOrCompressedValue != null;
        }

        var oneSlot = localPersist.oneSlot(s.slot());
        if (!oneSlot.isCanRead() && !opts.isXGroup()) {
            throw new CannotReadException();
        }
        return oneSlot.exists(s.rawKey(), s.bucketIndex(), s.keyHash());
    }

    // ------------------------------------------------------------------
    // write
    // ------------------------------------------------------------------

    /**
     * Stores a CompressedValue.
     *
     * @param ctx  the target worker's context
     * @param opts the origin's options
     * @param cv   the CompressedValue to store
     * @param s    the precomputed slot and hash information
     * @return the binlog head LSN after the write, {@code 0L} when nothing was written to a binlog
     */
    public static long setCv(ShardContext ctx, ShardOpts opts, CompressedValue cv,
                             @NotNull SlotWithKeyHash s) {
        guard(ctx, "setCv");
        recordSlotMatch(ctx, s.slot(), "setCv");
        if (cv.isTypeNumber()) {
            return setNumberInternal(ctx, opts, cv.numberValue(), s, cv.getExpireAt());
        }
        // update to new seq
        cv.setSeq(snowFlake(ctx).nextId());
        // update key hash
        cv.setKeyHash(s.keyHash());

        if (cv.isCompressed()) {
            // set cv directly if the value is already compressed
            var slot = s.slot();
            var lsn = putToOneSlotInternal(ctx, opts, slot, s, cv, false);

            var indexHandlerPool = localPersist.getIndexHandlerPool();
            if (indexHandlerPool != null) {
                var shortType = KeyLoader.transferToShortType(cv.getDictSeqOrSpType());
                // compressed / uncompressed length only uses 24 bits
                var valueLengthHigh24WithShortTypeLow8 = cv.getUncompressedLength() << 8 | shortType;
                indexHandlerPool.getKeyAnalysisHandler().addKey(s.rawKey(), valueLengthHigh24WithShortTypeLow8);
            }
            return lsn;
        }
        // check if the value needs do compression
        return setInternal(ctx, opts, cv.getCompressedData(), s, 0, cv.getExpireAt(), false);
    }

    /**
     * Stores a number-typed value, choosing the narrowest representation.
     *
     * @param ctx      the target worker's context
     * @param opts     the origin's options
     * @param value    the number value
     * @param s        the precomputed slot and hash information
     * @param expireAt the expiration time
     * @return the binlog head LSN after the write, {@code 0L} when nothing was written to a binlog
     */
    public static long setNumber(ShardContext ctx, ShardOpts opts, Number value, SlotWithKeyHash s,
                                 long expireAt) {
        guard(ctx, "setNumber");
        recordSlotMatch(ctx, s.slot(), "setNumber");
        return setNumberInternal(ctx, opts, value, s, expireAt);
    }

    private static long setNumberInternal(ShardContext ctx, ShardOpts opts, Number value, SlotWithKeyHash s,
                                          long expireAt) {
        if (value instanceof Byte) {
            byte byteValue = value.byteValue();
            var newValueBytes = new byte[1];
            newValueBytes[0] = byteValue;
            return setInternal(ctx, opts, newValueBytes, s, CompressedValue.SP_TYPE_NUM_BYTE, expireAt, false);
        } else if (value instanceof Short) {
            short shortValue = value.shortValue();
            if (shortValue <= Byte.MAX_VALUE && shortValue >= Byte.MIN_VALUE) {
                var newValueBytes = new byte[1];
                newValueBytes[0] = (byte) shortValue;
                return setInternal(ctx, opts, newValueBytes, s, CompressedValue.SP_TYPE_NUM_BYTE, expireAt, false);
            } else {
                var newValueBytes = new byte[2];
                ByteBuffer.wrap(newValueBytes).putShort(shortValue);
                return setInternal(ctx, opts, newValueBytes, s, CompressedValue.SP_TYPE_NUM_SHORT, expireAt, false);
            }
        } else if (value instanceof Integer) {
            int intValue = value.intValue();
            if (intValue <= Byte.MAX_VALUE && intValue >= Byte.MIN_VALUE) {
                var newValueBytes = new byte[1];
                newValueBytes[0] = (byte) intValue;
                return setInternal(ctx, opts, newValueBytes, s, CompressedValue.SP_TYPE_NUM_BYTE, expireAt, false);
            } else if (intValue <= Short.MAX_VALUE && intValue >= Short.MIN_VALUE) {
                var newValueBytes = new byte[2];
                ByteBuffer.wrap(newValueBytes).putShort((short) intValue);
                return setInternal(ctx, opts, newValueBytes, s, CompressedValue.SP_TYPE_NUM_SHORT, expireAt, false);
            } else {
                var newValueBytes = new byte[4];
                ByteBuffer.wrap(newValueBytes).putInt(intValue);
                return setInternal(ctx, opts, newValueBytes, s, CompressedValue.SP_TYPE_NUM_INT, expireAt, false);
            }
        } else if (value instanceof Long) {
            long longValue = value.longValue();
            if (longValue <= Byte.MAX_VALUE && longValue >= Byte.MIN_VALUE) {
                var newValueBytes = new byte[1];
                newValueBytes[0] = (byte) longValue;
                return setInternal(ctx, opts, newValueBytes, s, CompressedValue.SP_TYPE_NUM_BYTE, expireAt, false);
            } else if (longValue <= Short.MAX_VALUE && longValue >= Short.MIN_VALUE) {
                var newValueBytes = new byte[2];
                ByteBuffer.wrap(newValueBytes).putShort((short) longValue);
                return setInternal(ctx, opts, newValueBytes, s, CompressedValue.SP_TYPE_NUM_SHORT, expireAt, false);
            } else if (longValue <= Integer.MAX_VALUE && longValue >= Integer.MIN_VALUE) {
                var newValueBytes = new byte[4];
                ByteBuffer.wrap(newValueBytes).putInt((int) longValue);
                return setInternal(ctx, opts, newValueBytes, s, CompressedValue.SP_TYPE_NUM_INT, expireAt, false);
            } else {
                var newValueBytes = new byte[8];
                ByteBuffer.wrap(newValueBytes).putLong(longValue);
                return setInternal(ctx, opts, newValueBytes, s, CompressedValue.SP_TYPE_NUM_LONG, expireAt, false);
            }
        } else if (value instanceof Double) {
            double doubleValue = value.doubleValue();
            var newValueBytes = new byte[8];
            ByteBuffer.wrap(newValueBytes).putDouble(doubleValue);
            return setInternal(ctx, opts, newValueBytes, s, CompressedValue.SP_TYPE_NUM_DOUBLE, expireAt, false);
        } else {
            throw new IllegalArgumentException("Not support number type=" + value.getClass());
        }
    }

    /**
     * Stores a key's value bytes.
     * <p>
     * The whole body runs even under a bypass: numeric-looking values still go through
     * {@link #setNumber} and are stored as {@code SP_TYPE_NUM_*}, and long values are still
     * compressed with stats. Only {@link #putToOneSlot} diverts to the bypass store.
     *
     * @param ctx            the target worker's context
     * @param opts           the origin's options
     * @param valueBytes     the value bytes
     * @param s              the precomputed slot and hash information
     * @param spType         the CompressedValue special type
     * @param expireAt       the expiration time
     * @param ignoreReadonly when true, bypass the slot readonly gate
     * @return the binlog head LSN after the write, {@code 0L} when nothing was written to a binlog
     */
    public static long set(ShardContext ctx, ShardOpts opts, byte[] valueBytes,
                           @NotNull SlotWithKeyHash s, int spType, long expireAt, boolean ignoreReadonly) {
        guard(ctx, "set");
        recordSlotMatch(ctx, s.slot(), "set");
        return setInternal(ctx, opts, valueBytes, s, spType, expireAt, ignoreReadonly);
    }

    private static long setInternal(ShardContext ctx, ShardOpts opts, byte[] valueBytes,
                                    @NotNull SlotWithKeyHash s, int spType, long expireAt, boolean ignoreReadonly) {
        var key = s.rawKey();
        var slot = s.slot();
        var activeSnowFlake = snowFlake(ctx);
        var activeCompressStats = compressStats(ctx);
        var activeTrainSampleListMaxSize = trainSampleListMaxSize(ctx);

        var bigStringNoMemoryCopy = opts.big();
        if (bigStringNoMemoryCopy != null) {
            var oneSlot = localPersist.oneSlot(slot);
            var seq = activeSnowFlake.nextId();
            var bigStringUuid = activeSnowFlake.nextId();

            var cvAsBigString = new CompressedValue();
            cvAsBigString.setSeq(seq);
            cvAsBigString.setKeyHash(s.keyHash());
            cvAsBigString.setExpireAt(expireAt);
            cvAsBigString.setDictSeqOrSpType(CompressedValue.SP_TYPE_BIG_STRING);

            if (bigStringNoMemoryCopy.length <= ConfForGlobal.bigStringNoCompressMinSize) {
                // can do compress
                activeCompressStats.addTotalInputLength(bigStringNoMemoryCopy.length);
                var beginT = System.nanoTime();
                var cr = CompressedValue.compress(valueBytes, bigStringNoMemoryCopy.offset, bigStringNoMemoryCopy.length, Dict.SELF_ZSTD_DICT);
                var costT = (System.nanoTime() - beginT) / 1000;

                // stats
                activeCompressStats.incCompressedCount();
                activeCompressStats.addCompressedTotalLength(cr.data().length);
                activeCompressStats.addCompressedCostTimeTotalUs(costT);

                var isWriteOk = oneSlot.getBigStringFiles().writeBigStringBytes(bigStringUuid, s.bucketIndex(), s.keyHash(), cr.data());
                if (!isWriteOk) {
                    throw new RuntimeException("Write big string file error, uuid=" + bigStringUuid + ", key=" + key);
                }

                cvAsBigString.setCompressedDataAsBigString(bigStringUuid, cr.isCompressed() ? Dict.SELF_ZSTD_DICT_SEQ : CompressedValue.NULL_DICT_SEQ);
            } else {
                // do not compress
                activeCompressStats.addTotalInputLength(bigStringNoMemoryCopy.length);
                activeCompressStats.incRaw();
                var isWriteOk = oneSlot.getBigStringFiles().writeBigStringBytes(bigStringUuid, s.bucketIndex(), s.keyHash(),
                        valueBytes, bigStringNoMemoryCopy.offset, bigStringNoMemoryCopy.length);
                if (!isWriteOk) {
                    throw new RuntimeException("Write big string file error, uuid=" + bigStringUuid + ", key=" + key);
                }

                cvAsBigString.setCompressedDataAsBigString(bigStringUuid, CompressedValue.NULL_DICT_SEQ);
            }

            // Big-string file is already written above; OneSlot.put detects cv.isBigString() and appends BIG_STRING_REF.
            oneSlot.put(key, s.bucketIndex(), cvAsBigString);
            var lsn = headLsnOrZero(oneSlot);

            if (opts.bypass() == null) {
                oneSlot.monitorBigKeyByValueLength(s.rawKey(), bigStringNoMemoryCopy.length);
            }

            return lsn;
        }

        // prefer store as a number type
        boolean isTypeNumber = CompressedValue.isTypeNumber(spType);
        if (valueBytes.length <= MAX_LONG_VALUE_IN_BYTES_LENGTH && !isTypeNumber) {
            var value = new String(valueBytes);

            // check if the value is a number
            long longValue;
            try {
                longValue = Long.parseLong(value);
                return setNumberInternal(ctx, opts, longValue, s, expireAt);
            } catch (NumberFormatException ignore) {
            }

            double doubleValue;
            try {
                doubleValue = Double.parseDouble(value);
                return setNumberInternal(ctx, opts, doubleValue, s, expireAt);
            } catch (NumberFormatException ignore) {
            }
        }

        activeCompressStats.addTotalInputLength(valueBytes.length);

        var preferDoCompress = valueBytes.length >= DictMap.TO_COMPRESS_MIN_DATA_LENGTH && valueBytes.length <= ConfForGlobal.bigStringNoCompressMinSize;
        var preferDoCompressUseSelfDict = valueBytes.length >= DictMap.TO_COMPRESS_USE_SELF_DICT_MIN_DATA_LENGTH;

        Dict dict = null;
        boolean isTypeString = CompressedValue.isTypeString(spType);
        if (isTypeString && ConfForGlobal.isValueSetUseCompression && preferDoCompress) {
            // use trained dict if key prefix or suffix match
            var keyPrefixOrSuffix = TrainSampleJob.keyPrefixOrSuffixGroup(key);
            dict = dictMap.getDict(keyPrefixOrSuffix);

            if (dict == null && preferDoCompressUseSelfDict) {
                // use self dict
                dict = Dict.SELF_ZSTD_DICT;
            }
        }

        var seq = activeSnowFlake.nextId();
        final long lsn;
        if (ConfForGlobal.isValueSetUseCompression && preferDoCompress && dict != null) {
            var beginT = System.nanoTime();
            // dict may be null
            var cr = CompressedValue.compress(valueBytes, dict);
            var costT = (System.nanoTime() - beginT) / 1000;

            var cv = new CompressedValue();
            cv.setSeq(seq);
            cv.setKeyHash(s.keyHash());
            cv.setExpireAt(expireAt);
            cv.setDictSeqOrSpType(cr.isCompressed() ? dict.getSeq() : CompressedValue.NULL_DICT_SEQ);
            cv.setCompressedData(cr.data());

            lsn = putToOneSlotInternal(ctx, opts, slot, s, cv, ignoreReadonly);

            // stats
            activeCompressStats.incCompressedCount();
            activeCompressStats.addCompressedTotalLength(cv.getCompressedLength());
            activeCompressStats.addCompressedCostTimeTotalUs(costT);

            if (ConfForGlobal.isOnDynTrainDictForCompression) {
                var activeTrainSampleJob = trainSampleJob(ctx);
                var activeSampleToTrainList = sampleToTrainList(ctx);
                if (dict == Dict.SELF_ZSTD_DICT) {
                    // add to the train sample list
                    if (activeSampleToTrainList.size() < activeTrainSampleListMaxSize) {
                        var kv = new TrainSampleJob.TrainSampleKV(key, null, cv.getSeq(), valueBytes);
                        activeSampleToTrainList.add(kv);
                    } else {
                        // no async train, latency sensitive
                        activeTrainSampleJob.resetSampleToTrainList(activeSampleToTrainList);
                        handleTrainSampleResult(activeTrainSampleJob.train(), activeSampleToTrainList);
                    }
                }
            }
        } else {
            var cvRaw = new CompressedValue();
            cvRaw.setSeq(seq);
            cvRaw.setKeyHash(s.keyHash());
            cvRaw.setExpireAt(expireAt);
            cvRaw.setDictSeqOrSpType(spType);
            cvRaw.setCompressedData(valueBytes);

            lsn = putToOneSlotInternal(ctx, opts, slot, s, cvRaw, ignoreReadonly);

            if (ConfForGlobal.isValueSetUseCompression && ConfForGlobal.isOnDynTrainDictForCompression) {
                var activeTrainSampleJob = trainSampleJob(ctx);
                var activeSampleToTrainList = sampleToTrainList(ctx);
                // add to the train sample list
                if (activeSampleToTrainList.size() < activeTrainSampleListMaxSize) {
                    if (preferDoCompress) {
                        var kv = new TrainSampleJob.TrainSampleKV(key, null, cvRaw.getSeq(), valueBytes);
                        activeSampleToTrainList.add(kv);
                    }
                } else {
                    // no async train, latency sensitive
                    activeTrainSampleJob.resetSampleToTrainList(activeSampleToTrainList);
                    handleTrainSampleResult(activeTrainSampleJob.train(), activeSampleToTrainList);
                }
            }

            // stats — tracked unconditionally, not gated behind the training flag
            activeCompressStats.incRaw();
        }

        var indexHandlerPool = localPersist.getIndexHandlerPool();
        if (indexHandlerPool != null) {
            var shortType = KeyLoader.transferToShortType(spType);
            var valueLengthHigh24WithShortTypeLow8 = valueBytes.length << 8 | shortType;
            indexHandlerPool.getKeyAnalysisHandler().addKey(key, valueLengthHigh24WithShortTypeLow8);
        }

        if (opts.bypass() == null) {
            localPersist.oneSlot(s.slot()).monitorBigKeyByValueLength(s.rawKey(), valueBytes.length);
        }

        return lsn;
    }

    /**
     * Applies a trained dictionary result.
     *
     * @param trainSampleResult       the training result, may be null
     * @param targetSampleToTrainList the sample list to prune
     */
    public static void handleTrainSampleResult(TrainSampleJob.TrainSampleResult trainSampleResult,
                                               List<TrainSampleJob.TrainSampleKV> targetSampleToTrainList) {
        if (trainSampleResult == null) {
            return;
        }

        var trainSampleCacheDict = trainSampleResult.cacheDict();
        if (!trainSampleCacheDict.isEmpty()) {
            // train success, set dict in this worker
            for (var entry : trainSampleCacheDict.entrySet()) {
                var keyPrefix = entry.getKey();
                var dict = entry.getValue();
                dictMap.putDict(keyPrefix, dict);
            }
        }

        var removedSampleKVSeqList = trainSampleResult.removedSampleKVSeqList();
        if (!removedSampleKVSeqList.isEmpty()) {
            // remove sample already trained
            var removedSeqSet = new HashSet<>(removedSampleKVSeqList);
            targetSampleToTrainList.removeIf(kv -> removedSeqSet.contains(kv.seq()));
        }
    }

    /**
     * Writes a CompressedValue to the target slot, or to the bypass store when one is set.
     *
     * @param ctx            the target worker's context
     * @param opts           the origin's options
     * @param slot           the target slot number
     * @param s              the precomputed slot and hash information
     * @param cv             the CompressedValue to store
     * @param ignoreReadonly when true, bypass the slot readonly gate
     * @return the binlog head LSN after the write, {@code 0L} when the bypass store took it or no binlog is on
     */
    public static long putToOneSlot(ShardContext ctx, ShardOpts opts, short slot,
                                    @NotNull SlotWithKeyHash s, CompressedValue cv, boolean ignoreReadonly) {
        guard(ctx, "putToOneSlot");
        recordSlotMatch(ctx, slot, "putToOneSlot");
        return putToOneSlotInternal(ctx, opts, slot, s, cv, ignoreReadonly);
    }

    private static long putToOneSlotInternal(ShardContext ctx, ShardOpts opts, short slot,
                                             @NotNull SlotWithKeyHash s, CompressedValue cv, boolean ignoreReadonly) {
        if (opts.bypass() != null) {
            opts.bypass().put(slot, s.rawKey(), s.bucketIndex(), cv);
            return 0L;
        }
        var oneSlot = localPersist.oneSlot(slot);
        if ((oneSlot.isReadonly() || localPersist.isRoleTransitionWriteFenced()) && !ignoreReadonly) {
            throw new ReadonlyException();
        }
        oneSlot.put(s.rawKey(), s.bucketIndex(), cv, ignoreReadonly);
        return headLsnOrZero(oneSlot);
    }

    /**
     * Removes a key.
     *
     * @param ctx  the target worker's context
     * @param opts the origin's options
     * @param s    the precomputed slot and hash information
     * @return whether the key was found and removed, with the binlog head LSN after the removal
     * ({@code 0L} when the bypass store took it or no binlog is on)
     */
    public static RemoveResult remove(ShardContext ctx, ShardOpts opts, SlotWithKeyHash s) {
        guard(ctx, "remove");
        recordSlotMatch(ctx, s.slot(), "remove");
        if (opts.bypass() != null) {
            return new RemoveResult(opts.bypass().remove(s.slot(), s.rawKey()), 0L);
        }

        var oneSlot = localPersist.oneSlot(s.slot());
        if (oneSlot.isReadonly() || localPersist.isRoleTransitionWriteFenced()) {
            throw new ReadonlyException();
        }
        var removed = oneSlot.remove(s.rawKey(), s.bucketIndex(), s.keyHash());
        return new RemoveResult(removed, removed ? headLsnOrZero(oneSlot) : 0L);
    }

    /**
     * Schedules a key for delayed removal.
     *
     * @param ctx  the target worker's context
     * @param opts the origin's options
     * @param s    the precomputed slot and hash information
     * @return the binlog head LSN after the write, {@code 0L} when the bypass store took it or no binlog is on
     */
    public static long removeDelay(ShardContext ctx, ShardOpts opts, SlotWithKeyHash s) {
        guard(ctx, "removeDelay");
        recordSlotMatch(ctx, s.slot(), "removeDelay");
        if (opts.bypass() != null) {
            opts.bypass().remove(s.slot(), s.rawKey());
            return 0L;
        }

        var oneSlot = localPersist.oneSlot(s.slot());
        if (oneSlot.isReadonly() || localPersist.isRoleTransitionWriteFenced()) {
            throw new ReadonlyException();
        }
        oneSlot.removeDelay(s.rawKey(), s.bucketIndex(), s.keyHash());
        return headLsnOrZero(oneSlot);
    }
}
