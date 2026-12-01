package io.velo.repl.v2;

import java.io.IOException;
import java.util.Objects;

import org.jetbrains.annotations.NotNull;

import io.velo.CompressedValue;
import io.velo.Dict;
import io.velo.DictMap;
import io.velo.persist.OneSlot;
import io.velo.persist.Wal;
import io.velo.repl.v2.SnapshotItem.BigChunkItem;
import io.velo.repl.v2.SnapshotItem.DictItem;
import io.velo.repl.v2.SnapshotItem.KvEntryItem;
import io.velo.repl.v2.SnapshotItem.SnapshotBatch;

/**
 * Applies incoming {@link SnapshotBatch} frames to a target {@link OneSlot}, staging inline
 * big-string chunks via {@link BigStringStaging} and preserving monotonicity via sequence checks.
 *
 * <p>Owned by a single slot worker thread; not thread-safe for concurrent calls.
 */
public class SnapshotApplier {
    private final OneSlot oneSlot;
    private final BigStringStaging staging;
    private final DictMap dictMap;

    /**
     * Creates a new snapshot applier targeting {@code oneSlot}, using {@link DictMap#getInstance()}.
     *
     * @param oneSlot the target slot to apply snapshot items to
     * @param staging the big-string staging area for the target slot
     */
    public SnapshotApplier(@NotNull OneSlot oneSlot, @NotNull BigStringStaging staging) {
        this(oneSlot, staging, DictMap.getInstance());
    }

    /**
     * Creates a new snapshot applier with an explicit {@link DictMap}.
     *
     * @param oneSlot the target slot to apply snapshot items to
     * @param staging the big-string staging area for the target slot
     * @param dictMap the dictionary map to populate with {@link DictItem}s
     */
    public SnapshotApplier(@NotNull OneSlot oneSlot, @NotNull BigStringStaging staging, @NotNull DictMap dictMap) {
        this.oneSlot = Objects.requireNonNull(oneSlot, "oneSlot must not be null");
        this.staging = Objects.requireNonNull(staging, "staging must not be null");
        this.dictMap = Objects.requireNonNull(dictMap, "dictMap must not be null");
    }

    /**
     * Decodes and applies a wire-encoded {@link SnapshotBatch}.
     *
     * @param batchBytes the encoded batch bytes
     * @return {@code true} if the batch signals snapshot completion ({@code done == true})
     * @throws IOException              if staging or committing a big-string chunk fails
     * @throws IllegalArgumentException if {@code batchBytes} is malformed
     */
    public boolean applyBatch(@NotNull byte[] batchBytes) throws IOException {
        return applyBatch(SnapshotBatch.decode(batchBytes));
    }

    /**
     * Applies every item in the given {@link SnapshotBatch} in order.
     *
     * @param batch the decoded snapshot batch
     * @return {@code true} if the batch signals snapshot completion ({@code done == true})
     * @throws IOException if staging or committing a big-string chunk fails
     */
    public boolean applyBatch(@NotNull SnapshotBatch batch) throws IOException {
        Objects.requireNonNull(batch, "batch must not be null");

        for (var item : batch.items()) {
            switch (item) {
                case DictItem dictItem -> applyDict(dictItem);
                case BigChunkItem bigChunkItem -> applyBigChunk(bigChunkItem);
                case KvEntryItem kvEntryItem -> applyKvEntry(kvEntryItem);
            }
        }
        if (batch.done() && staging.hasInFlight()) {
            staging.purgeAll();
            throw new IOException("Snapshot completed with incomplete big-string transfer");
        }
        return batch.done();
    }

    private void applyDict(DictItem item) {
        if (item.seq() == Dict.SELF_ZSTD_DICT_SEQ) {
            return;
        }
        var dict = new Dict(item.dictBytes());
        dict.setSeq(item.seq());
        dict.setKeyPrefixOrSuffix(item.keyPrefixOrSuffix());
        dictMap.putDictIfNotExist(item.keyPrefixOrSuffix(), dict);
    }

    private void applyBigChunk(BigChunkItem item) throws IOException {
        staging.acceptChunk(
                item.uuid(),
                item.bucketIndex(),
                item.keyHash(),
                item.totalLen(),
                item.offset(),
                item.bytes());
    }

    private void applyKvEntry(KvEntryItem item) {
        if (CompressedValue.isDeleted(item.cvEncoded())) {
            oneSlot.removeIfSeqBigger(item.key(), item.bucketIndex(), item.keyHash(), item.seq(), true, false);
            return;
        }

        var cv = CompressedValue.decode(item.cvEncoded(), Wal.keyBytes(item.key()), item.keyHash());
        if (cv.getCompressedData() == null) {
            cv.setCompressedData(new byte[0]);
        }
        boolean applied = oneSlot.putIfSeqBigger(item.key(), item.bucketIndex(), cv, true, false);
        if (!applied && cv.isBigString()) {
            long uuid = cv.getBigStringMetaUuid();
            var bigStringFiles = oneSlot.getBigStringFiles();
            if (bigStringFiles != null && !bigStringFiles.containsUuid(uuid)) {
                bigStringFiles.deleteBigStringFileIfExist(uuid, item.bucketIndex(), item.keyHash());
            }
        }
    }
}
