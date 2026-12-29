package io.velo.command;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import com.moilioncircle.redis.replicator.Replicator;
import com.moilioncircle.redis.replicator.event.Event;
import com.moilioncircle.redis.replicator.event.EventListener;
import com.moilioncircle.redis.replicator.rdb.datatype.ExpiredType;
import com.moilioncircle.redis.replicator.rdb.iterable.datatype.BatchedKeyStringValueHash;
import com.moilioncircle.redis.replicator.rdb.iterable.datatype.BatchedKeyStringValueList;
import com.moilioncircle.redis.replicator.rdb.iterable.datatype.BatchedKeyStringValueSet;
import com.moilioncircle.redis.replicator.rdb.iterable.datatype.BatchedKeyStringValueString;
import com.moilioncircle.redis.replicator.rdb.iterable.datatype.BatchedKeyStringValueTTLHash;
import com.moilioncircle.redis.replicator.rdb.iterable.datatype.BatchedKeyStringValueZSet;
import com.moilioncircle.redis.replicator.rdb.iterable.datatype.BatchedKeyValuePair;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import io.velo.BaseCommand;
import io.velo.CompressedValue;
import io.velo.DictMap;
import io.velo.ShardOpts;
import io.velo.ShardServices;
import io.velo.ShardStorage;
import io.velo.SlotHub;
import io.velo.WriteAttribution;
import io.velo.persist.LocalPersist;
import io.velo.persist.Wal;
import io.velo.type.RedisHH;
import io.velo.type.RedisHashKeys;
import io.velo.type.RedisList;
import io.velo.type.RedisZSet;

/**
 * Event listener for RDB visitor events.
 * <p>
 * Every write is handed off to the slot owner thread as a future and tracked here: once
 * {@link #MAX_IN_FLIGHT_WRITES} writes are handed off and not completed yet, the parse waits for that window, so a
 * large rdb never queues its whole content on the slot workers. The caller replies only after every write completed
 * ({@link #awaitPendingWrites()}) and a failure on any owner is reported instead of swallowed. Each write carries
 * the {@link WriteAttribution} of the slot it wrote — including the actual slot of a split-hash field write — and the
 * highest binlog LSN per slot is kept, so the caller can attribute every write to the LOAD request.
 * <p>
 * The fields of this class are confined to the thread running the rdb parse.
 */
public class MyRDBVisitorEventListener implements EventListener {
    /**
     * Snapshotted once at construction: the listener is not a {@code BaseCommand}, so it cannot build
     * these per hand-off. {@code opts} carries the LOAD client's socket for the blocking wake-ups.
     */
    private final ShardServices fallbackServices;
    private final ShardOpts opts;
    private final short slotNumber;

    int updateKeyCount;
    int skipKeyCount;

    // the batches of one list key are delivered consecutively, they are accumulated here until the last batch
    private RedisList listAccumulator;

    // the same for a split hash: the field index replaces h_k_{key}, so the fields of all batches of the key
    // are accumulated here and the index is saved once when the last batch arrives
    private RedisHashKeys splitHashKeysAccumulator;

    // the same for a member together hash: saveRedisHH replaces the key value, so the batches of the key
    // are accumulated here and the hash is saved once when the last batch arrives
    private RedisHH memberTogetherHashAccumulator;

    // the same for a set and a zset: saveRedisSet / saveRedisZSet replace the key value
    private RedisHashKeys setAccumulator;
    private RedisZSet zsetAccumulator;

    /**
     * The parse waits for the slot owners once this many writes are handed off and not completed yet.
     */
    static final int MAX_IN_FLIGHT_WRITES = 1_000;

    // the writes of the current window, and the highest binlog LSN written per slot so far
    private final ArrayList<CompletableFuture<WriteAttribution>> inFlight = new ArrayList<>();
    private final HashMap<Short, Long> maxLsnBySlot = new HashMap<>();
    private int submittedWriteCount;
    private Throwable firstFailure;

    /**
     * A field never outlives its key: the direct field reads bypass the index, so the field cv must carry the
     * key expiry as well whenever the field has no earlier own ttl.
     *
     * @param ownExpireAt the field's own expire time, {@link CompressedValue#NO_EXPIRE} for none
     * @param keyExpireAt the key's expire time, {@link CompressedValue#NO_EXPIRE} for none
     * @return the earlier one of the two that is set
     */
    private static long boundedExpireAt(long ownExpireAt, long keyExpireAt) {
        if (ownExpireAt == CompressedValue.NO_EXPIRE) {
            return keyExpireAt;
        }
        if (keyExpireAt == CompressedValue.NO_EXPIRE) {
            return ownExpireAt;
        }
        return Math.min(ownExpireAt, keyExpireAt);
    }

    /**
     * Tracks one handed-off write; a full window makes the calling thread wait for it.
     *
     * @param future the future of the write, handed off by {@code SlotHub.invokeFuture}
     */
    private void track(CompletableFuture<WriteAttribution> future) {
        inFlight.add(future);
        submittedWriteCount++;
        if (inFlight.size() >= MAX_IN_FLIGHT_WRITES) {
            awaitInFlight();
        }
    }

    /**
     * Waits until every write of the current window completed, then folds the results into the per-slot maximum
     * LSN and keeps the first failure. A window of already completed writes returns at once.
     */
    private void awaitInFlight() {
        try {
            CompletableFuture.allOf(inFlight.toArray(CompletableFuture[]::new)).join();
        } catch (CompletionException ignored) {
            // the failing futures are read one by one below
        }
        for (var future : inFlight) {
            try {
                var attribution = future.join();
                maxLsnBySlot.merge(attribution.slot(), attribution.lsn(), Math::max);
            } catch (CompletionException e) {
                if (firstFailure == null) {
                    firstFailure = Objects.requireNonNullElse(e.getCause(), e);
                }
            }
        }
        inFlight.clear();
    }

    /**
     * Waits until every write submitted so far completed. The rdb parse calls it after each full window and at
     * the end of the rdb; it blocks the calling thread, which therefore must not be a slot worker.
     *
     * @return the first failed write, or null when every write succeeded
     */
    public @Nullable Throwable awaitPendingWrites() {
        if (!inFlight.isEmpty()) {
            awaitInFlight();
        }
        return firstFailure;
    }

    /**
     * @return the highest binlog LSN written per slot by the writes completed so far
     */
    @NotNull Map<Short, Long> maxLsnBySlot() {
        return maxLsnBySlot;
    }

    /**
     * Returns how many writes were handed off so far. Test only.
     *
     * @return how many writes were handed off so far
     */
    @TestOnly
    public int submittedWriteCount() {
        return submittedWriteCount;
    }

    /**
     * Creates a new RDB visitor event listener backed by the given list command group.
     *
     * @param lGroup the list command group
     */
    public MyRDBVisitorEventListener(LGroup lGroup) {
        this.fallbackServices = lGroup.servicesSnapshot();
        this.opts = lGroup.shardOpts();
        this.slotNumber = lGroup.getSlotNumber();
    }

    private final LocalPersist localPersist = LocalPersist.getInstance();

    @Override
    public void onEvent(Replicator replicator, Event event) {
        if (event instanceof BatchedKeyValuePair<?, ?> kv) {
            long ttl;
            if (kv.getExpiredType() != ExpiredType.NONE) {
                ttl = kv.getExpiredMs();
            } else {
                ttl = 0;
            }

            var keyBytes = (byte[]) kv.getKey();
            var key = Wal.keyString(keyBytes);
            var slotWithKeyHash = BaseCommand.slot(key, slotNumber);
            if (!localPersist.isOneSlotInitialized(slotWithKeyHash.slot())) {
                // thrown on the parse thread: the replicator hands it to its exception listeners and keeps parsing,
                // so LGroup.loadRdb reports it instead of replying a count that silently lacks this key
                throw new IllegalStateException(
                        "load-rdb: slot=" + slotWithKeyHash.slot() + " is not initialized, key=" + key);
            }
            final ShardOpts optsLocal = this.opts;

            var isSkip = false;
            var isPendingBatch = false;
            if (event instanceof BatchedKeyStringValueString s) {
                track(SlotHub.invokeFuture(slotWithKeyHash.slot(), fallbackServices, ctx -> new WriteAttribution(
                        slotWithKeyHash.slot(),
                        ShardStorage.set(ctx, optsLocal, s.getValue(), slotWithKeyHash, 0, ttl, false))));
            } else if (event instanceof BatchedKeyStringValueList l) {
                // saveRedisList replaces the key value, so accumulate all batches of the key
                // and save once when the last batch arrives
                if (l.getBatch() == 0) {
                    listAccumulator = new RedisList();
                }
                for (var elementBytes : l.getValue()) {
                    listAccumulator.addLast(elementBytes);
                }
                isPendingBatch = !l.isLast();
                if (!isPendingBatch) {
                    // the whole save must run on the slot owner: set() resolves the owner's services (snow flake etc.)
                    // before the ownership guard in OneSlot.put
                    var rl = listAccumulator;
                    listAccumulator = null;
                    final DictMap dictMapFinal = DictMap.getInstance();
                    track(SlotHub.invokeFuture(slotWithKeyHash.slot(), fallbackServices, ctx -> new WriteAttribution(
                            slotWithKeyHash.slot(),
                            // the 6-arg overload with ttl — Bug 97.1's list-TTL fix
                            LGroup.saveRedisList(rl, slotWithKeyHash, ctx, optsLocal, dictMapFinal, ttl))));
                }
            } else if (event instanceof BatchedKeyStringValueHash h) {
                if (HGroup.isUseHH(keyBytes)) {
                    // saveRedisHH replaces the key value, so accumulate all batches of the key
                    // and save once when the last batch arrives
                    if (h.getBatch() == 0) {
                        memberTogetherHashAccumulator = new RedisHH();
                    }
                    var rhh = memberTogetherHashAccumulator;
                    for (var entry : h.getValue().entrySet()) {
                        rhh.put(Wal.keyString(entry.getKey()), entry.getValue());
                    }

                    isPendingBatch = !h.isLast();
                    if (!isPendingBatch) {
                        memberTogetherHashAccumulator = null;
                        track(SlotHub.invokeFuture(slotWithKeyHash.slot(), fallbackServices, ctx -> new WriteAttribution(
                                slotWithKeyHash.slot(),
                                HGroup.saveRedisHH(ctx, optsLocal, rhh, slotWithKeyHash, ttl))));
                    }
                } else {
                    // the index replaces h_k_{key}, so accumulate all batches of the key
                    // and save once when the last batch arrives
                    if (h.getBatch() == 0) {
                        splitHashKeysAccumulator = new RedisHashKeys();
                    }
                    var rhk = splitHashKeysAccumulator;
                    for (var entry : h.getValue().entrySet()) {
                        var field = Wal.keyString(entry.getKey());
                        rhk.add(field);
                        var fieldKey = RedisHashKeys.fieldKey(key, field);

                        var slotWithKeyHashThisField = BaseCommand.slot(fieldKey, slotNumber);
                        track(SlotHub.invokeFuture(slotWithKeyHash.slot(), fallbackServices, ctx -> new WriteAttribution(
                                slotWithKeyHashThisField.slot(),
                                ShardStorage.set(ctx, optsLocal, entry.getValue(), slotWithKeyHashThisField, 0, ttl, false))));
                    }
                    isPendingBatch = !h.isLast();
                    if (!isPendingBatch) {
                        splitHashKeysAccumulator = null;
                        final short slotNumberLocal = this.slotNumber;
                        final short keysKeySlot = BaseCommand.slot(RedisHashKeys.keysKey(key), slotNumberLocal).slot();
                        track(SlotHub.invokeFuture(slotWithKeyHash.slot(), fallbackServices, ctx -> new WriteAttribution(
                                keysKeySlot,
                                HGroup.saveRedisHashKeys(ctx, optsLocal, rhk, key, slotNumberLocal, ttl))));
                    }
                }
            } else if (event instanceof BatchedKeyStringValueTTLHash h) {
                if (HGroup.isUseHH(keyBytes)) {
                    // saveRedisHH replaces the key value, so accumulate all batches of the key
                    // and save once when the last batch arrives
                    if (h.getBatch() == 0) {
                        memberTogetherHashAccumulator = new RedisHH();
                    }
                    var rhh = memberTogetherHashAccumulator;
                    for (var entry : h.getValue().entrySet()) {
                        var ttlValue = entry.getValue();
                        rhh.put(Wal.keyString(entry.getKey()), ttlValue.getValue(), ttlValue.getExpires());
                    }

                    isPendingBatch = !h.isLast();
                    if (!isPendingBatch) {
                        memberTogetherHashAccumulator = null;
                        track(SlotHub.invokeFuture(slotWithKeyHash.slot(), fallbackServices, ctx -> new WriteAttribution(
                                slotWithKeyHash.slot(),
                                HGroup.saveRedisHH(ctx, optsLocal, rhh, slotWithKeyHash, ttl))));
                    }
                } else {
                    // the index replaces h_k_{key}, so accumulate all batches of the key
                    // and save once when the last batch arrives
                    if (h.getBatch() == 0) {
                        splitHashKeysAccumulator = new RedisHashKeys();
                    }
                    var rhk = splitHashKeysAccumulator;
                    for (var entry : h.getValue().entrySet()) {
                        var field = Wal.keyString(entry.getKey());
                        rhk.add(field);
                        final var ttlValue = entry.getValue();
                        // a field without a ttl arrives with a null expire
                        final var expires = ttlValue.getExpires();
                        final long ownExpireAt = expires == null ? CompressedValue.NO_EXPIRE : expires;
                        // the aggregate reads filter the fields by the ttl cached in the index, not by the field cv
                        rhk.putCachedExpireAt(field, ownExpireAt);
                        // the direct field reads bypass the index, so the key expiry must bound the field cv too
                        final long fieldExpireAt = boundedExpireAt(ownExpireAt, ttl);
                        var fieldKey = RedisHashKeys.fieldKey(key, field);

                        var slotWithKeyHashThisField = BaseCommand.slot(fieldKey, slotNumber);
                        track(SlotHub.invokeFuture(slotWithKeyHash.slot(), fallbackServices, ctx -> new WriteAttribution(
                                slotWithKeyHashThisField.slot(),
                                ShardStorage.set(ctx, optsLocal, ttlValue.getValue(), slotWithKeyHashThisField, 0,
                                        fieldExpireAt, false))));
                    }
                    isPendingBatch = !h.isLast();
                    if (!isPendingBatch) {
                        splitHashKeysAccumulator = null;
                        final short slotNumberLocal = this.slotNumber;
                        final short keysKeySlot = BaseCommand.slot(RedisHashKeys.keysKey(key), slotNumberLocal).slot();
                        track(SlotHub.invokeFuture(slotWithKeyHash.slot(), fallbackServices, ctx -> new WriteAttribution(
                                keysKeySlot,
                                HGroup.saveRedisHashKeys(ctx, optsLocal, rhk, key, slotNumberLocal, ttl))));
                    }
                }
            } else if (event instanceof BatchedKeyStringValueSet s) {
                // saveRedisSet replaces the key value, so accumulate all batches of the key
                // and save once when the last batch arrives
                if (s.getBatch() == 0) {
                    setAccumulator = new RedisHashKeys();
                }
                var rhk = setAccumulator;
                for (var memberBytes : s.getValue()) {
                    rhk.add(new String(memberBytes));
                }
                isPendingBatch = !s.isLast();
                if (!isPendingBatch) {
                    setAccumulator = null;
                    final DictMap dictMapFinal = DictMap.getInstance();
                    track(SlotHub.invokeFuture(slotWithKeyHash.slot(), fallbackServices, ctx -> new WriteAttribution(
                            slotWithKeyHash.slot(),
                            SGroup.saveRedisSet(rhk, slotWithKeyHash, ctx, optsLocal, dictMapFinal, false, ttl))));
                }
            } else if (event instanceof BatchedKeyStringValueZSet z) {
                // saveRedisZSet replaces the key value, so accumulate all batches of the key
                // and save once when the last batch arrives
                if (z.getBatch() == 0) {
                    zsetAccumulator = new RedisZSet();
                }
                var rz = zsetAccumulator;
                for (var entry : z.getValue()) {
                    rz.add(entry.getScore(), new String(entry.getElement()));
                }
                isPendingBatch = !z.isLast();
                if (!isPendingBatch) {
                    zsetAccumulator = null;
                    final DictMap dictMapFinal = DictMap.getInstance();
                    track(SlotHub.invokeFuture(slotWithKeyHash.slot(), fallbackServices, ctx -> new WriteAttribution(
                            slotWithKeyHash.slot(),
                            ZGroup.saveRedisZSet(rz, slotWithKeyHash, ctx, optsLocal, dictMapFinal, ttl))));
                }
            } else {
                isSkip = true;
            }

            if (isPendingBatch) {
                // counted when the last batch of this key arrives
                return;
            }
            if (isSkip) {
                skipKeyCount++;
            } else {
                updateKeyCount++;
            }
        } else {
            skipKeyCount++;
        }
    }
}
