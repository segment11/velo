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
import io.velo.DictMap;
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
 */
public class MyRDBVisitorEventListener implements EventListener {
    private final LGroup lGroup;
    private final HGroup hGroup;

    int updateKeyCount;
    int skipKeyCount;

    // the batches of one list key are delivered consecutively, they are accumulated here until the last batch
    private RedisList listAccumulator;

    private final ArrayList<Promise<Void>> promises = new ArrayList<>();

    /**
     * @return the promise of every write submitted so far, in submission order; the list is only touched by the
     * thread running the rdb parse loop
     */
    public @NotNull List<Promise<Void>> getPromises() {
        return promises;
    }

    /**
     * @param lGroup the list command group
     */
    public MyRDBVisitorEventListener(LGroup lGroup) {
        this.lGroup = lGroup;
        this.hGroup = new HGroup(null, null, null);
        this.hGroup.from(lGroup);
    }

    private final LocalPersist localPersist = LocalPersist.getInstance();
    private final DictMap dictMap = DictMap.getInstance();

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
            var slotWithKeyHash = lGroup.slot(key);
            var oneSlot = localPersist.oneSlot(slotWithKeyHash.slot());

            var isSkip = false;
            var isListPending = false;
            if (event instanceof BatchedKeyStringValueString s) {
                promises.add(oneSlot.asyncRun(() -> {
                    lGroup.set(s.getValue(), slotWithKeyHash, 0, ttl);
                }));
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
                    promises.add(oneSlot.asyncRun(() -> {
                        LGroup.saveRedisList(rl, slotWithKeyHash, lGroup, dictMap, ttl);
                    }));
                }
            } else if (event instanceof BatchedKeyStringValueHash h) {
                if (hGroup.isUseHH(keyBytes)) {
                    var rhh = new RedisHH();
                    for (var entry : h.getValue().entrySet()) {
                        rhh.put(Wal.keyString(entry.getKey()), entry.getValue());
                    }

                    promises.add(oneSlot.asyncRun(() -> {
                        hGroup.saveRedisHH(rhh, slotWithKeyHash);
                    }));
                } else {
                    var rhk = new RedisHashKeys();
                    for (var entry : h.getValue().entrySet()) {
                        var field = Wal.keyString(entry.getKey());
                        var fieldKey = RedisHashKeys.fieldKey(key, field);

                        var slotWithKeyHashThisField = lGroup.slot(fieldKey);
                        promises.add(oneSlot.asyncRun(() -> {
                            hGroup.set(entry.getValue(), slotWithKeyHashThisField, 0, 0);
                        }));
                    }
                    promises.add(oneSlot.asyncRun(() -> {
                        hGroup.saveRedisHashKeys(rhk, key);
                    }));
                }
            } else if (event instanceof BatchedKeyStringValueTTLHash h) {
                if (hGroup.isUseHH(keyBytes)) {
                    var rhh = new RedisHH();
                    for (var entry : h.getValue().entrySet()) {
                        var ttlValue = entry.getValue();
                        rhh.put(Wal.keyString(entry.getKey()), ttlValue.getValue(), ttlValue.getExpires());
                    }

                    promises.add(oneSlot.asyncRun(() -> {
                        hGroup.saveRedisHH(rhh, slotWithKeyHash);
                    }));
                } else {
                    var rhk = new RedisHashKeys();
                    for (var entry : h.getValue().entrySet()) {
                        var field = Wal.keyString(entry.getKey());
                        var fieldKey = RedisHashKeys.fieldKey(key, field);

                        var slotWithKeyHashThisField = lGroup.slot(fieldKey);
                        promises.add(oneSlot.asyncRun(() -> {
                            var ttlValue = entry.getValue();
                            hGroup.set(ttlValue.getValue(), slotWithKeyHashThisField, 0, ttlValue.getExpires());
                        }));
                    }
                    promises.add(oneSlot.asyncRun(() -> {
                        hGroup.saveRedisHashKeys(rhk, key);
                    }));
                }
            } else if (event instanceof BatchedKeyStringValueSet s) {
                var rhk = new RedisHashKeys();
                for (var memberBytes : s.getValue()) {
                    rhk.add(new String(memberBytes));
                }
                promises.add(oneSlot.asyncRun(() -> {
                    SGroup.saveRedisSet(rhk, slotWithKeyHash, lGroup, dictMap);
                }));
            } else if (event instanceof BatchedKeyStringValueZSet z) {
                var rz = new RedisZSet();
                for (var entry : z.getValue()) {
                    rz.add(entry.getScore(), new String(entry.getElement()));
                }
                promises.add(oneSlot.asyncRun(() -> {
                    ZGroup.saveRedisZSet(rz, slotWithKeyHash, lGroup, dictMap);
                }));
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
