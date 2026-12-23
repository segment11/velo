package io.velo.command;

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
import io.activej.promise.Promise;
import io.velo.BaseCommand;
import io.velo.ShardOpts;
import io.velo.ShardServices;
import io.velo.ShardStorage;
import io.velo.SlotHub;
import io.velo.CompressedValue;
import io.velo.DictMap;
import io.velo.WriteAttribution;
import io.velo.persist.LocalPersist;
import io.velo.persist.Wal;
import io.velo.type.RedisHH;
import io.velo.type.RedisHashKeys;
import io.velo.type.RedisList;
import io.velo.type.RedisZSet;
import org.jetbrains.annotations.NotNull;

import java.util.ArrayList;
import java.util.List;

/**
 * Event listener for RDB visitor events.
 * <p>
 * Every write is handed off to the slot owner thread as a {@link Promise} and collected in {@link #getPromises()},
 * so the caller replies only after all writes completed and a failure on any owner is reported instead of swallowed.
 * Each promise carries the {@link WriteAttribution} of the slot it wrote — including the actual slot of a
 * split-hash field write — so the caller can attribute every write to the LOAD request.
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

    private final ArrayList<Promise<WriteAttribution>> promises = new ArrayList<>();

    /**
     * @return the promise of every write submitted so far, in submission order, each carrying the attribution
     * of the slot it wrote; the list is only touched by the thread running the rdb parse loop
     */
    public @NotNull List<Promise<WriteAttribution>> getPromises() {
        return promises;
    }

    /**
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
            var oneSlot = localPersist.oneSlot(slotWithKeyHash.slot());
            final ShardOpts optsLocal = this.opts;

            var isSkip = false;
            var isListPending = false;
            if (event instanceof BatchedKeyStringValueString s) {
                promises.add(SlotHub.invoke(slotWithKeyHash.slot(), fallbackServices, ctx -> new WriteAttribution(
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
                isListPending = !l.isLast();
                if (!isListPending) {
                    // the whole save must run on the slot owner: set() resolves the owner's services (snow flake etc.)
                    // before the ownership guard in OneSlot.put
                    var rl = listAccumulator;
                    listAccumulator = null;
                    final DictMap dictMapFinal = DictMap.getInstance();
                    promises.add(SlotHub.invoke(slotWithKeyHash.slot(), fallbackServices, ctx -> new WriteAttribution(
                            slotWithKeyHash.slot(),
                            // the 6-arg overload with ttl — Bug 97.1's list-TTL fix
                            LGroup.saveRedisList(rl, slotWithKeyHash, ctx, optsLocal, dictMapFinal, ttl))));
                }
            } else if (event instanceof BatchedKeyStringValueHash h) {
                if (HGroup.isUseHH(keyBytes)) {
                    var rhh = new RedisHH();
                    for (var entry : h.getValue().entrySet()) {
                        rhh.put(Wal.keyString(entry.getKey()), entry.getValue());
                    }

                    promises.add(SlotHub.invoke(slotWithKeyHash.slot(), fallbackServices, ctx -> new WriteAttribution(
                            slotWithKeyHash.slot(),
                            HGroup.saveRedisHH(ctx, optsLocal, rhh, slotWithKeyHash, CompressedValue.NO_EXPIRE))));
                } else {
                    var rhk = new RedisHashKeys();
                    for (var entry : h.getValue().entrySet()) {
                        var field = Wal.keyString(entry.getKey());
                        var fieldKey = RedisHashKeys.fieldKey(key, field);

                        var slotWithKeyHashThisField = BaseCommand.slot(fieldKey, slotNumber);
                        promises.add(SlotHub.invoke(oneSlot.slot(), fallbackServices, ctx -> new WriteAttribution(
                                slotWithKeyHashThisField.slot(),
                                ShardStorage.set(ctx, optsLocal, entry.getValue(), slotWithKeyHashThisField, 0, 0L, false))));
                    }
                    final short slotNumberLocal = this.slotNumber;
                    final short keysKeySlot = BaseCommand.slot(RedisHashKeys.keysKey(key), slotNumberLocal).slot();
                    promises.add(SlotHub.invoke(oneSlot.slot(), fallbackServices, ctx -> new WriteAttribution(
                            keysKeySlot,
                            // rhk is always empty here (bug 98.1), so this reduces to removeDelay(h_k_{key})
                            HGroup.saveRedisHashKeys(ctx, optsLocal, rhk, key, slotNumberLocal, CompressedValue.NO_EXPIRE))));
                }
            } else if (event instanceof BatchedKeyStringValueTTLHash h) {
                if (HGroup.isUseHH(keyBytes)) {
                    var rhh = new RedisHH();
                    for (var entry : h.getValue().entrySet()) {
                        var ttlValue = entry.getValue();
                        rhh.put(Wal.keyString(entry.getKey()), ttlValue.getValue(), ttlValue.getExpires());
                    }

                    promises.add(SlotHub.invoke(slotWithKeyHash.slot(), fallbackServices, ctx -> new WriteAttribution(
                            slotWithKeyHash.slot(),
                            HGroup.saveRedisHH(ctx, optsLocal, rhh, slotWithKeyHash, CompressedValue.NO_EXPIRE))));
                } else {
                    var rhk = new RedisHashKeys();
                    for (var entry : h.getValue().entrySet()) {
                        var field = Wal.keyString(entry.getKey());
                        var fieldKey = RedisHashKeys.fieldKey(key, field);

                        var slotWithKeyHashThisField = BaseCommand.slot(fieldKey, slotNumber);
                        promises.add(SlotHub.invoke(oneSlot.slot(), fallbackServices, ctx -> {
                            var ttlValue = entry.getValue();
                            return new WriteAttribution(slotWithKeyHashThisField.slot(),
                                    ShardStorage.set(ctx, optsLocal, ttlValue.getValue(), slotWithKeyHashThisField, 0,
                                            ttlValue.getExpires(), false));
                        }));
                    }
                    final short slotNumberLocal = this.slotNumber;
                    final short keysKeySlot = BaseCommand.slot(RedisHashKeys.keysKey(key), slotNumberLocal).slot();
                    promises.add(SlotHub.invoke(oneSlot.slot(), fallbackServices, ctx -> new WriteAttribution(
                            keysKeySlot,
                            // rhk is always empty here (bug 98.1), so this reduces to removeDelay(h_k_{key})
                            HGroup.saveRedisHashKeys(ctx, optsLocal, rhk, key, slotNumberLocal, CompressedValue.NO_EXPIRE))));
                }
            } else if (event instanceof BatchedKeyStringValueSet s) {
                var rhk = new RedisHashKeys();
                for (var memberBytes : s.getValue()) {
                    rhk.add(new String(memberBytes));
                }
                final DictMap dictMapFinal = DictMap.getInstance();
                promises.add(SlotHub.invoke(slotWithKeyHash.slot(), fallbackServices, ctx -> new WriteAttribution(
                        slotWithKeyHash.slot(),
                        SGroup.saveRedisSet(rhk, slotWithKeyHash, ctx, optsLocal, dictMapFinal))));
            } else if (event instanceof BatchedKeyStringValueZSet z) {
                var rz = new RedisZSet();
                for (var entry : z.getValue()) {
                    rz.add(entry.getScore(), new String(entry.getElement()));
                }
                final DictMap dictMapFinal = DictMap.getInstance();
                promises.add(SlotHub.invoke(slotWithKeyHash.slot(), fallbackServices, ctx -> new WriteAttribution(
                        slotWithKeyHash.slot(),
                        ZGroup.saveRedisZSet(rz, slotWithKeyHash, ctx, optsLocal, dictMapFinal))));
            } else {
                isSkip = true;
            }

            if (isListPending) {
                // counted when the last batch of this list arrives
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
