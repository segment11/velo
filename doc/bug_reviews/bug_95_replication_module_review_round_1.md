# Bug 95 — Replication Module (`io.velo.repl` / `XGroup`) Review (Round 1)

**Module:** `io.velo.repl` (`Binlog`, `BinlogContent`, `LeaderSelector`, `Repl`, `ReplPair`, `ReplRequest`, `ReplType`, `RoleTransitionState`, `TcpClient`, `content/*`, `incremental/*`, `support/*`) + `io.velo.command.XGroup` + replication integration paths in `OneSlot`, `LocalPersist`, `DictMap`, `MultiWorkerServer`, `BigStringFiles`
**Round:** 1
**Author:** AI agent 1
**Reviewer:** AI agent 2
**Status:** fix phase complete — 15/15 findings fixed (15 commits + 1 cleanup refactor), pending Stage 5 re-review by AI agent 2
**Review branch:** `main` (current working branch; discovery-only, no production code changes)
**Reviewed commit:** `4328e63fbd4c4a833b77a1f4b9b6511a2f5b6dc8`

> Delta declaration: prior replication sweeps are `bug_7_replication_module_review.md`, `bug_8_replication_module_review_round_{3,4,5}.md`, `bug_54_replication_module_review_round_1.md` (6/6 fixed), `bug_55_replication_module_review_round_1.md` (2/2 fixed), `bug_56_replication_module_review_round_1.md` (4/4 fixed), `bug_57_replication_module_review_round_1.md` (1 fixed, 3 NOT A BUG), `bug_58_replication_module_review_round_1.md` (2/2 fixed), and `bug_68_replication_module_review_round_1.md` (4/4 fixed; Bug 3 observability/metric/runbook and minor observations deferred). **Not re-reported:** `bug_57` NOT A BUG items (ActiveJ `Promise.ofFuture` thread bounce for `XWalV`/`XBigStrings` callbacks; 13-byte `s_catch_up` `validateCatchUpPosition`), `bug_65` (cancelled cluster migration reusing stale source export pair in `ClusterxCommand`), `bug_68` deferred minor items (failed-fenced metric/runbook, same-direction concurrent transition guard, serve-during-resume read-policy check), or any already-fixed findings from `bug_54`–`bug_68`.

## Scope

Files read (method + line ranges):

- `src/main/java/io/velo/repl/Repl.java` — whole file (`buffer`, `ReplReplyFromBytes`, `ReplReply`, `reply`, `error`, `emptyReply`, `validateContentLength`, `decode`, 1-272)
- `src/main/java/io/velo/repl/ReplRequest.java` — whole file (1-179)
- `src/main/java/io/velo/repl/ReplType.java` — whole file (1-123)
- `src/main/java/io/velo/repl/BinlogContent.java` — whole file (1-106)
- `src/main/java/io/velo/repl/Binlog.java` — whole file (ctor 120-152, `earliestFileIndexAndOffset` 232-237, `moveToNextSegment` 289-317, `reopenAtFileIndexAndMarginOffset` 324-367, `removeFilesAndReadCacheAbove` 377-407, `clearByteBuffer` 432-439, `addForReadCacheSegmentBytes` 441-455, `append` 483-538, `writeFromMasterOneSegmentBytes` 548-607, `createAndUseNextFile` 609-649, `prevRaf` 652-682, `readPrevRafOneSegment` 720-777, `decode`/`decodeAndApply` 784-825, `analyseBinlogFile` 832-880, `truncateAll` 887-916, `cleanUp` 919-937)
- `src/main/java/io/velo/repl/PersistFile.java` — whole file (1-38)
- `src/main/java/io/velo/repl/ReplPair.java` — whole file (`equals`/`hashCode` 81-99, `initAsSlave` 427-445, `isLinkUp` 511-522, `setSlaveConnectSocketInMaster`/`closeSlaveConnectSocket` 532-554, `bye`/`ping`/`write`/`close` 578-626, big-string fetch queues 650-707)
- `src/main/java/io/velo/repl/TcpClient.java` — whole file (`write`/`ping`/`bye` 71-113, `connect` 121-168, `toReplyBufferOrClose` 171-188, `close` 193-200)
- `src/main/java/io/velo/repl/LeaderSelector.java` — whole file (`connect` 65-86, `tryConnectAndGetMasterListenAddress` 133-178, `getMasterListenAddressAsSlave` 217-249, `startLeaderLatch` 264-293, `stopLeaderLatch` 329-341, `resumePendingRoleTransition`/`resumeMasterTransition` 375-480, `resetAsMaster`/`doResetAsMaster` 502-676, `shouldPromoteSlot` 678-682, `rejectOppositePendingTransition`/`finishFailedTransition` 692-721, `checkMasterConfigMatch` 734-767, `resetAsSlave`/`doResetAsSlave` 776-892, `publishMasterSwitchMessage` 896-923, `getFirstSlaveListenAddressByMasterHostAndPort` 933-946)
- `src/main/java/io/velo/repl/RoleTransitionState.java` — whole file (1-232)
- `src/main/java/io/velo/repl/content/Hello.java` — whole file (1-69)
- `src/main/java/io/velo/repl/content/Hi.java` — whole file (1-73)
- `src/main/java/io/velo/repl/content/Ping.java` — whole file (1-79)
- `src/main/java/io/velo/repl/content/Pong.java` — whole file (1-51)
- `src/main/java/io/velo/repl/content/NextStepContent.java` — whole file (1-48)
- `src/main/java/io/velo/repl/content/RawBytesContent.java` — whole file (1-60)
- `src/main/java/io/velo/repl/content/ToSlaveExistsBigString.java` — whole file (1-181)
- `src/main/java/io/velo/repl/content/ToSlaveExistsDict.java` — whole file (1-101)
- `src/main/java/io/velo/repl/incremental/XAclUpdate.java` — whole file (1-135)
- `src/main/java/io/velo/repl/incremental/XBigStrings.java` — whole file (1-230)
- `src/main/java/io/velo/repl/incremental/XDict.java` — whole file (1-157)
- `src/main/java/io/velo/repl/incremental/XDynConfig.java` — whole file (1-43)
- `src/main/java/io/velo/repl/incremental/XFlush.java` — whole file (1-117)
- `src/main/java/io/velo/repl/incremental/XSkipApply.java` — whole file (1-113)
- `src/main/java/io/velo/repl/incremental/XUpdateSeq.java` — whole file (1-117)
- `src/main/java/io/velo/repl/incremental/XWalV.java` — whole file (1-218)
- `src/main/java/io/velo/repl/support/JedisPoolHolder.java` — whole file (1-103)
- `src/main/java/io/velo/repl/support/ExtendProtocolCommand.java` — whole file (1-40)
- `src/main/java/io/velo/decode/ReplDecoder.java` — whole file (1-94)
- `src/main/java/io/velo/command/XGroup.java` — whole file (`parseSlots` 78-110, `handle` 118-211, `handleRepl`/`handleReplInner` 255-453, `hello` 455-537, `hi` 606-740, `exists_wal`/`s_exists_wal` 742-860, `delayNextExistsRequest`/`wrapExistsReplyAfter`/`putToTargetWal` 868-949, `exists_chunk_segments`/`targetSlotForReplKey`/`s_exists_chunk_segments` 951-1152, `incremental_big_string`/`s_incremental_big_string`/`tryRePublishReadiness` 1154-1259, `exists_big_string`/`s_exists_big_string`/`findKeyMustInSlot`/`fetchExistsBigString` 1261-1470, `exists_short_string`/`s_exists_short_string` 1472-1555, `exists_dict`/`s_exists_dict` 1557-1637, `exists_all_done`/`s_exists_all_done` 1639-1674, `catch_up`/`s_catch_up`/`finishSlaveCatchUpApply` 1676-2052, `tryCatchUpAgainAfterSlaveTcpClientClosed` 2082-2167)
- `src/main/java/io/velo/persist/OneSlot.java` — ctor `binlog` init (251), replPair lifecycle (330-636), `initTasks`/`handleReplPairSubTasks` (1451-1556), `putIfSeqBigger`/`put` (2078-2260), `flush` (2340-2397), `resetAsMaster`/`prepareAsMaster`/`commitPreparedAsMaster`/`resetAsSlave`/`prepareAsSlave`/`addUpstream`/`dropUpstream`/`hasCaughtUpUpstream` (2727-2944)
- `src/main/java/io/velo/persist/LocalPersist.java` — `currentThreadFirstOneSlot` (642-649), `isAsSlaveScaleUp` & scale-up read gate (762-830)
- `src/main/java/io/velo/persist/BigStringFiles.java` — `writeBigStringBytes` (433-468)
- `src/main/java/io/velo/DictMap.java` — `putDict`/`putDictIfNotExist`/`storeDict`/`getCacheDictCopy`/`getCacheDictBySeqCopy`/`initDictMap` (105-355)
- `src/main/java/io/velo/Dict.java` — whole file (1-497)
- `src/main/java/io/velo/BaseCommand.java` — `tagHash`/`slot`/`calcSlotByKeyHash` (593-703), big-string write & binlog (1165-1195), `handleTrainSampleResult` (1397-1423)
- `src/main/java/io/velo/CompressedValue.java` — `isTypeString` (611-614), `isShortString` (727-732)
- `src/main/java/io/velo/ConfForSlot.java` — `ReplProperties`/`generateReplProperties` (64-78)
- `src/main/java/io/velo/ConfForGlobal.java` — `replDelayCloseTimeoutSeconds` (137), `canBeLeader` (194), `REPL_FAILOVER_SLAVE_WAIT_SECONDS` (204)
- `src/main/java/io/velo/RequestHandler.java` — `parseSlots`/`handle` repl dispatch (190-293)
- `src/main/java/io/velo/MultiWorkerServer.java` — `handleReplRequest` (510-518), `getByteBufPromiseByOtherEventloop` (650-687), `allPipelineByteBuf` (838-861), `onStart` primary schedule (1126-1156), `doReplAfterLeaderSelect` (1207-1277)
- `src/main/java/io/velo/command/FGroup.java` — `failover` latch stop & `flushdb` (175-249)
- `src/main/java/io/velo/repl/cluster/MultiShard.java` — `asInnerSlotByToClientSlot` (33-36)
- `src/test/groovy/io/velo/repl/LeaderSelectorTest.groovy` — lines 80-135 (verify why `canBeLeader=false` passed in tests)

Reference docs (ground truth):

- `AGENTS.md`
- `doc/design/09_replication_design.md`
- `doc/design/18_scale_up_design.md`
- `doc/design/20_slot_migration_replication_model.md`
- `doc/bug_reviews/bug_54_replication_module_review_round_1.md`
- `doc/bug_reviews/bug_55_replication_module_review_round_1.md`
- `doc/bug_reviews/bug_56_replication_module_review_round_1.md`
- `doc/bug_reviews/bug_57_replication_module_review_round_1.md`
- `doc/bug_reviews/bug_58_replication_module_review_round_1.md`
- `doc/bug_reviews/bug_65_cluster_module_review_round_1.md`
- `doc/bug_reviews/bug_68_replication_module_review_round_1.md`

---

## Finding 1 (Bug 95.1): `Binlog.truncateAll()` leaves `currentFileOffset`, read cache, append buffer, and `diskUsage` stale — and closes the active `raf` after promotion rebase

**Severity:** High
**Class:** Correctness
**Status:** `fixed`

### Cited files / lines
```java
// Binlog.java:353-361 — reopenAtFileIndexAndMarginOffset() installs a prevRafByFileIndex entry as raf
var prevRaf = prevRaf(resetFileIndex, true);
prevRaf.setLength(marginOffset);
prevRaf.seek(marginOffset);

currentFileIndex = resetFileIndex;
currentFileOffset = marginOffset;
clearByteBuffer();
raf = prevRaf;
```

```java
// Binlog.java:887-916 — truncateAll()
public void truncateAll() {
    try {
        raf.setLength(0);
    } catch (IOException e) {
        log.error("Repl clear binlog raf error, file index={}, slot={}", currentFileIndex, slot, e);
    }

    var it = prevRafByFileIndex.entrySet().iterator();
    while (it.hasNext()) {
        var entry = it.next();
        var prevRaf = entry.getValue();
        IOUtils.closeQuietly(prevRaf);
        it.remove();
    }

    var files = listFiles();
    for (var file : files) {
        if (file.fileIndex() == currentFileIndex) {
            continue;
        }
        ...
    }
}
```

```java
// OneSlot.java:2387-2396 — flush() calls truncateAll() then immediately appends XFlush
if (this.binlog != null) {
    this.binlog.truncateAll();
}
...
var xFlush = new XFlush();
appendBinlog(xFlush);
```

### Root cause
`Binlog.truncateAll()` truncates the active binlog file on disk to 0 bytes (`raf.setLength(0)`), but:
1. Never resets `currentFileOffset = 0` (nor seeks `raf` to `0`).
2. Never calls `clearByteBuffer()`, leaving pre-flush bytes and a non-zero position in `tempAppendSegmentBuffer`.
3. Never clears `latestAppendForReadCacheSegmentBytesSet`, so `readPrevRafOneSegment()` continues serving stale pre-flush cached segments for `currentFileIndex` / `currentFileIndex - 1`.
4. Never subtracts the truncated current file's length from `diskUsage` (or recomputes `diskUsage`).
5. Iterates `prevRafByFileIndex` and closes every `RandomAccessFile` unconditionally. Whenever `raf` was previously installed from `prevRaf(fileIndex, true)` — which happens in `reopenAtFileIndexAndMarginOffset()` (promotion rebase when `currentFileIndex != resetFileIndex`, `Binlog.java:353-361`) and `writeFromMasterOneSegmentBytes()` (`Binlog.java:576, 597`) — `prevRafByFileIndex` still holds the **exact same `RandomAccessFile` instance as `raf`**, so `truncateAll()` **closes `raf` itself**.

### Trigger / impact
- **On any master executing `FLUSHDB`/`FLUSHALL` (`FGroup.java:237` → `OneSlot.flush()`):** `OneSlot.flush()` calls `binlog.truncateAll()` and immediately calls `appendBinlog(new XFlush())`. `Binlog.append()` seeks to the stale `currentFileOffset > 0` on the 0-length file, creating a zero-filled hole `[0, oldOffset)` before `XFlush`. Any replica reading segment 0 hits byte `0x00` at offset 0 (`if (code == 0) break;`) and silently drops `XFlush` and every subsequent write in that segment; replicas reading earlier segments from `latestAppendForReadCacheSegmentBytesSet` receive stale pre-flush data; and when the segment eventually fills, `tempAppendSegmentBytes` caches pre-flush bytes + `XFlush`, diverging from disk.
- **On a promoted master (where `prepareAsMaster` called `reopenAtFileIndexAndMarginOffset` to a different file index) executing `FLUSHDB`/`FLUSHALL` (or a demoted slot calling `hi()` → `oneSlot.flush()`):** `truncateAll()` closes `raf`, so the very next `appendBinlog(new XFlush())` — and every subsequent write — throws `IOException: Stream Closed` permanently until restart.

### Suggested fix direction
In `Binlog.truncateAll()`:
1. Skip closing `prevRaf` when `prevRaf == raf` (only remove the map entry from `prevRafByFileIndex`).
2. Reset `currentFileOffset = 0`, seek `raf.seek(0)`, call `clearByteBuffer()`, clear `latestAppendForReadCacheSegmentBytesSet`, and call `recomputeDiskUsage()`.
3. Also verify interaction with active replicas on `FLUSHDB`: truncating `currentFileIndex` back to offset 0 while keeping `currentFileIndex` unchanged means a replica already at `(currentFileIndex, offset > 0)` will later fail `skipBytesN > readSegmentLength` unless `FLUSHDB` either advances to a new file index or resets the binlog cleanly without breaking live follower offsets.

---

## Finding 2 (Bug 95.2): `Binlog` constructor restart leaves `tempAppendSegmentBytes` zeroed at position 0, corrupting the read cache on the first post-restart `append()`

**Severity:** High
**Class:** Correctness
**Status:** `fixed`

### Cited files / lines
```java
// Binlog.java:131-152 — constructor reloads offset from disk but leaves tempAppendSegmentBuffer empty at 0
var files = listFiles();
if (!files.isEmpty()) {
    latestFile = files.getLast();
    this.currentFileIndex = latestFile.fileIndex();
    this.currentFileOffset = latestFile.length();
    ...
}
this.raf = new RandomAccessFile(latestFile.file(), "rw");
this.forReadCacheSegmentMaxCount = ConfForSlot.global.confRepl.binlogForReadCacheSegmentMaxCount;
this.tempAppendSegmentBytes = new byte[ConfForSlot.global.confRepl.binlogOneSegmentLength];
this.tempAppendSegmentBuffer = ByteBuffer.wrap(tempAppendSegmentBytes);
```

```java
// Binlog.java:497-531 — append() assumes tempAppendSegmentBytes mirrors [marginOffset, currentFileOffset)
var mod = currentFileOffset % oneSegmentLength;
if (mod == 0 && currentFileOffset != 0) {
    addForReadCacheSegmentBytes(currentFileIndex, currentFileOffset - oneSegmentLength, null);
    clearByteBuffer();
} else {
    var currentSegmentLeft = oneSegmentLength - mod;
    var isCrossSegment = encoded.length > currentSegmentLeft;
    if (isCrossSegment) {
        var padding = new byte[(int) currentSegmentLeft];
        ...
        tempAppendSegmentBuffer.put(padding);
        addForReadCacheSegmentBytes(currentFileIndex, currentFileOffset - oneSegmentLength, null);
        clearByteBuffer();
        ...
    }
}
raf.seek(currentFileOffset);
raf.write(encoded);
currentFileOffset += encoded.length;
diskUsage += encoded.length;
tempAppendSegmentBuffer.put(encoded);
```

```java
// OneSlot.java:251 — no moveToNextSegment() is called on startup
this.binlog = new Binlog(slot, slotDir, dynConfig);
```

### Root cause
`Binlog.append()` relies on the invariant that `tempAppendSegmentBytes[0..mod)` matches the bytes already written to disk in the active segment `[marginOffset, currentFileOffset)` (or the just-completed previous segment when `mod == 0 && currentFileOffset != 0`). On process restart, `new Binlog(...)` sets `currentFileOffset = latestFile.length()` without loading the partial active segment into `tempAppendSegmentBytes` (and without advancing past it via `moveToNextSegment()`), leaving `tempAppendSegmentBytes` all zeros at `position = 0`:
1. **Exact segment boundary (`latestFile.length() > 0 && mod == 0`):** The first post-restart `append()` enters `if (mod == 0 && currentFileOffset != 0)` (line 498) and caches **all zeros** in `latestAppendForReadCacheSegmentBytesSet` for the real previous segment `(currentFileIndex, currentFileOffset - oneSegmentLength)`.
2. **Mid-segment (`mod = M > 0`, the normal restart case):** Post-restart `append()` writes new entries to disk at offset `M`, but puts them into `tempAppendSegmentBuffer` starting at index **`0`**. When that segment later completes (via `isCrossSegment` padding at line 515, or the next `append()` when `mod == 0`, or end-of-file at line 533), `addForReadCacheSegmentBytes` caches `[post-restart entries shifted to 0][zeros]` — omitting all pre-restart `[0, M)` bytes and shifting every post-restart entry by `-M` bytes. (Because `position + currentSegmentLeft == oneSegmentLength - M < oneSegmentLength`, no `BufferOverflowException` is thrown.)

### Trigger / impact
Occurs on every master restart whenever the latest binlog file is non-empty (`latestFile.length() > 0`) and writes resume. Any replica calling `readPrevRafOneSegment()` for that segment hits the corrupted entry in `latestAppendForReadCacheSegmentBytesSet` (`Binlog.java:732-738`) instead of disk:
- In case 1, replicas receive all zeros and silently drop every record in that segment.
- In case 2, replicas reading from `skipBytesN = 0` silently lose all pre-restart writes in that segment; replicas that already synced the pre-restart `M` bytes (`skipBytesN = M`) skip into trailing zeros (silently losing post-restart writes) or into the middle of an entry (crashing `Binlog.decode`).

### Suggested fix direction
In the `Binlog` constructor when `!files.isEmpty()` and `currentFileOffset > 0`:
- If `currentFileOffset % oneSegmentLength != 0`, read `[marginOffset, currentFileOffset)` from `raf` into `tempAppendSegmentBytes` and advance `tempAppendSegmentBuffer.position((int) mod)`.
- If `currentFileOffset % oneSegmentLength == 0`, either avoid caching `tempAppendSegmentBytes` when `tempAppendSegmentBuffer.position() == 0` (track a `boolean hasBufferedSegment` flag or check `tempAppendSegmentBuffer.position() > 0` before caching at line 499), or load the previous segment.

---

## Finding 3 (Bug 95.3): `ToSlaveExistsDict` throws `NullPointerException` when any key prefix has been re-trained (superseded dict in `cacheDictBySeq` absent from `cacheDict`)

**Severity:** High
**Class:** Correctness
**Status:** `fixed`

### Cited files / lines
```java
// DictMap.java:173-174 (and initDictMap 350-351) — cacheDict overwrites old dict for same prefix, cacheDictBySeq keeps both
cacheDictBySeq.put(dict.getSeq(), dict);
cacheDict.put(keyPrefixOrSuffix, dict);
```

```java
// BaseCommand.java:1405-1409 — multiple workers / re-trains call putDict for the same keyPrefix
for (var entry : trainSampleCacheDict.entrySet()) {
    var keyPrefix = entry.getKey();
    var dict = entry.getValue();
    dictMap.putDict(keyPrefix, dict);
```

```java
// ToSlaveExistsDict.java:27-41, 64-71, 92-98 — looks up key only from cacheDict (latest), iterates cacheDictBySeq (all)
var cacheKeyByDict = new HashMap<Dict, String>();
for (var entry : cacheDict.entrySet()) {
    cacheKeyByDict.put(entry.getValue(), entry.getKey());
}
...
for (var entry : cacheDictBySeq.entrySet()) {
    if (!sentDictSeqList.contains(entry.getKey())) {
        toSendCacheDictBySeq.put(entry.getKey(), entry.getValue());
    }
}
...
for (var entry : toSendCacheDictBySeq.entrySet()) {
    var dict = entry.getValue();
    var key = cacheKeyByDict.get(dict);   // null for any superseded dict!

    var encodeLength = dict.encodeLength(key); // Dict.java:356 -> Wal.keyBytes(null) -> NPE!
    toBuf.writeInt(encodeLength);
    toBuf.write(dict.encode(key));
}
```

### Root cause
`DictMap` intentionally retains all historical dicts in `cacheDictBySeq` (so compressed values referencing an older `seq` remain decodable), while `cacheDict` maps each `keyPrefixOrSuffix` to only the **most recently stored** `Dict`. Whenever a second `Dict` (`dict2`) is stored for an existing `keyPrefixOrSuffix` (e.g., two slot workers training the same prefix or a periodic re-train — and persisted across restarts in `dict-map.dat`), `dict1` stays in `cacheDictBySeq` but is evicted from `cacheDict`.

`ToSlaveExistsDict` builds `cacheKeyByDict` exclusively from `cacheDict`, then iterates `toSendCacheDictBySeq` (built from `cacheDictBySeq`). Because `Dict.equals()` compares `seq`, `cacheKeyByDict.get(dict1)` returns `null`. When `Repl.buffer()` calls `ToSlaveExistsDict.encodeLength()` (line 96) or `encodeTo()` (line 68), `dict1.encodeLength(null)` calls `Wal.keyBytes(null)` and throws `NullPointerException`.

### Trigger / impact
As soon as any key prefix has been trained more than once on a master (which happens naturally with multiple slot workers or dict re-training, and survives restarts via `dict-map.dat`), **every** replica's `exists_dict` request crashes with `NullPointerException` during reply serialization (`Repl.buffer()`). No new replica or full re-sync can ever complete past the `exists_dict` step.

### Suggested fix direction
Preserve the `keyPrefixOrSuffix` per dict `seq` (either store a `cacheKeyBySeq` map in `DictMap` alongside `cacheDictBySeq`, or store `keyPrefixOrSuffix` on `Dict` itself during `storeDict`/`initDictMap`) and pass that seq→key mapping into `ToSlaveExistsDict` so every dict in `cacheDictBySeq` encodes with its original `keyPrefixOrSuffix`. Also note the order in `s_exists_dict`: if older and newer dicts share a prefix, applying them in ascending `createdTime` (or `seq`) order ensures `cacheDict` ends pointing at the newest dict.

---

## Finding 4 (Bug 95.4): Equal-slot replica never becomes readable (`canRead = true`) when master has no new binlog writes after `hi`

**Severity:** High
**Class:** Correctness
**Status:** `fixed`

### Cited files / lines
```java
// XGroup.java:525-531 — master hello appends XSkipApply and sends currentFo in Hi
var xSkipApply = new XSkipApply(oneSlot.getSnowFlake().nextId());
binlog.append(xSkipApply);

var currentFo = binlog.currentFileIndexAndOffset();
var chunk = oneSlot.getChunk();
var content = new Hi(slaveUuid, oneSlot.getMasterUuid(), currentFo, earliestFo, chunk.getSegmentIndex());
```

```java
// XGroup.java:1667-1673 — s_exists_all_done requests catch_up from the exact hi currentFo
metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(binlogMasterUuid, true,
        lastUpdatedFileIndex, lastUpdatedOffset);
var marginLastUpdatedOffset = Binlog.marginFileOffset(lastUpdatedOffset);
var content = toMasterCatchUp(binlogMasterUuid, lastUpdatedFileIndex, marginLastUpdatedOffset, lastUpdatedOffset);
return Repl.reply(slot, replPair, catch_up, content);
```

```java
// XGroup.java:1729-1736 — master catch_up returns 13-byte onlyReadonlyResponseContent when no new writes occurred
if (needFetchOffset != lastUpdatedOffset) {
    if (currentFo.fileIndex() == needFetchFileIndex && currentFo.offset() == lastUpdatedOffset) {
        replPair.setSlaveLastCatchUpBinlogFileIndexAndOffset(currentFo);
        replPair.setAllCaughtUp(true);
        return Repl.reply(slot, replPair, s_catch_up, onlyReadonlyResponseContent);
    }
}
```

```java
// XGroup.java:1804-1843 — s_catch_up 13-byte path opens 2N gate, but NEVER sets canRead=true in equal-slot mode
if (contentBytes.length == 13 || contentBytes.length == 2) {
    ...
    if (resetMasterReadonlyByContentBytes) {
        ...
        replPair.setMasterReadonly(isMasterReadonly);
        replPair.setAllCaughtUp(true);
        var masterCurrentFo = new Binlog.FileIndexAndOffset(masterCurrentFileIndex, masterCurrentOffset);
        replPair.setMasterBinlogCurrentFileIndexAndOffset(masterCurrentFo);
        replPair.setSlaveLastCatchUpBinlogFileIndexAndOffset(masterCurrentFo);

        // 2N scale-up: master has no more binlog, this stream is read-ready
        // unless big-string files are still being fetched
        if (localPersist.isAsSlaveScaleUp()) {
            localPersist.publishStreamReadyAndRefreshGate(slot, !replPair.hasPendingBigStringFetches());
        }
    }
    ...
    return Repl.emptyReply();
}
```

### Root cause
When a slot is demoted via `prepareAsSlave()`, `oneSlot.setCanRead(false)` disables reads. After `hello`→`hi`→`exists_*`→`s_exists_all_done`, the slave sends `catch_up` at the exact `currentFo` received in `Hi`. If the master has had no new writes since `hello` (an idle master, a readonly master, or a freshly loaded dataset with no ongoing traffic), master's `catch_up` hits line 1731 (or line 1749 when at segment boundary) and replies with the 13-byte `onlyReadonlyResponseContent`.

In `s_catch_up` (`XGroup.java:1804-1843`), the 13-byte branch sets `replPair.setAllCaughtUp(true)` and updates the 2N scale-up gate (`if (localPersist.isAsSlaveScaleUp())`), **but omits the equal-slot `else` branch to call `oneSlot.setCanRead(true)`** (when `!replPair.hasPendingBigStringFetches()`). The only other slave paths that call `oneSlot.setCanRead(true)` are `finishSlaveCatchUpApply` (line 2006, only reached when a non-empty binlog segment arrives) and `tryRePublishReadiness` (line 1253, only reached after `s_incremental_big_string`).

### Trigger / impact
Any equal-slot replica syncing from an idle or readonly master finishes full sync with `isAllCaughtUp == true`, loops sending `catch_up` and receiving 13-byte responses, yet stays `canRead == false` indefinitely. Every client read against the replica fails with `ERR slave can not read` until a new write arrives on the master (or forever if the master is readonly).

### Suggested fix direction
In `XGroup.s_catch_up` lines 1829-1832, mirror `finishSlaveCatchUpApply`:
```java
boolean ready = !replPair.hasPendingBigStringFetches();
if (localPersist.isAsSlaveScaleUp()) {
    localPersist.publishStreamReadyAndRefreshGate(slot, ready);
} else if (oneSlot.isCanRead() != ready) {
    try {
        oneSlot.setCanRead(ready);
    } catch (IOException e) {
        throw new RuntimeException(e);
    }
}
```

---

## Finding 5 (Bug 95.5): Full re-sync via `case error` / `hi()` wipes all local data while leaving `canRead = true`, `isAllCaughtUp = true`, 2N read gate open, and stale pending big-string fetches intact

**Severity:** High
**Class:** Correctness
**Status:** `fixed`

### Cited files / lines
```java
// XGroup.java:325-331 — case error invalidates durable offset and re-sends hello, without resetting readiness/catch-up/queues
if (replPair != null && !replPair.isAsMaster()) {
    oneSlot.getMetaChunkSegmentIndex().clearMasterBinlogFileIndexAndOffset();
    replPair.setMasterUuid(0);
    var helloContent = new Hello(replPair.getSlaveUuid(), ConfForGlobal.announcedHostPortString());
    yield Repl.reply(slot, replPair, hello, helloContent);
}
```

```java
// XGroup.java:706-718 — hi() flushes all local data without disabling reads, clearing isAllCaughtUp, or clearing pending big-string queues
// need flush local data
log.info("Repl slave exists: flush local data before full fetch, slot={}", slot);
var beginT = System.currentTimeMillis();
oneSlot.flush();
var costT = System.currentTimeMillis() - beginT;
log.info("Repl slave exists: flush local data done, cost={}ms, slot={}", costT, slot);

metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(masterUuid, false,
        currentFileIndex, currentOffset);
```

```java
// XGroup.java:1995-1997 — orphaned big-string queue entries permanently block canRead
if (canRead && replPair.hasPendingBigStringFetches()) {
    canRead = false;
}
```

### Root cause
When an already-synced replica (`canRead == true`, `isAllCaughtUp == true`, 2N gate open) triggers a full re-sync — either because `case error` (bug 68-1, e.g., binlog aged out or master UUID mismatch) re-sent `hello`, or because `hi()` took the full-fetch path (master restarted with a new UUID or saved offset behind `earliestFo`) — `hi()` calls `oneSlot.flush()` (wiping all local keys, WAL, chunks, and big-string files) without resetting any of the session's live replication state:
1. `oneSlot.setCanRead(false)` is never called, and in 2N scale-up mode `localPersist.publishStreamReadyAndRefreshGate(slot, false)` is never called (`OneSlot.flush()` does not touch `canRead`).
2. `replPair.setAllCaughtUp(false)` is never called.
3. `replPair.getToFetchBigStringIdList()` and `replPair.getDoFetchingBigStringIdList()` are never cleared.

### Trigger / impact
1. **Empty/partial reads during full re-sync:** Immediately after `hi()` flushes the slot and throughout the entire exists-fetch phase, `canRead` stays `true` (and the 2N read gate stays open), so clients read empty/partial data instead of receiving `ERR slave can not read`.
2. **Unsafe failover promotion / migration cutover:** `replPair.isAllCaughtUp()` remains `true` while the slot is empty and mid-sync. `LeaderSelector.doResetAsMaster` (`LeaderSelector.java:548-554`) and `OneSlot.hasCaughtUpUpstream()` (`OneSlot.java:2920-2923`) treat the slot as caught up — allowing failover to promote an empty replica or migration to serve/cut over an empty slot.
3. **Permanent read stall:** Any in-flight big-string UUID left in `doFetchingBigStringIdList` from before the error/reset will never receive `s_incremental_big_string` from the new session, so `replPair.hasPendingBigStringFetches()` remains `true` forever and `finishSlaveCatchUpApply` (`XGroup.java:1995`) permanently blocks `canRead = true` even after the fresh sync finishes.

### Suggested fix direction
Before `oneSlot.flush()` in `hi()` (and immediately in `case error`):
1. Set `replPair.setAllCaughtUp(false)`.
2. Clear `replPair.getToFetchBigStringIdList().clear()` and `replPair.getDoFetchingBigStringIdList().clear()`.
3. Close read visibility: if `localPersist.isAsSlaveScaleUp()`, call `localPersist.publishStreamReadyAndRefreshGate(slot, false)`; else if `oneSlot.isCanRead()`, call `oneSlot.setCanRead(false)`.

---

## Finding 6 (Bug 95.6): `XGroup.targetSlotForReplKey()` ignores `{hash_tag}` in non-cluster mode, misrouting hash-tagged keys during exists-phase full sync

**Severity:** High
**Class:** Correctness
**Status:** `fixed`

### Cited files / lines
```java
// BaseCommand.java:644-656 — normal reads/writes AND incremental XWalV/XBigStrings route by tagHash when present
final int halfSlotNumber = slotNumber / 2;
final int x = halfSlotNumber * bucketsPerSlot;

var tagHash = tagHash(keyBytes);
if (tagHash != 0L) {
    var slotPositive = slotNumber == 1 ? 0 : Math.abs((tagHash / x) & (halfSlotNumber - 1));
    var slot = tagHash > 0 ? slotPositive : halfSlotNumber + slotPositive;
    return new SlotWithKeyHash((short) slot, bucketIndex, keyHash, rawKey);
}

var slotPositive = slotNumber == 1 ? 0 : Math.abs((keyHash / x) & (halfSlotNumber - 1));
var slot = keyHash > 0 ? slotPositive : halfSlotNumber + slotPositive;
return new SlotWithKeyHash((short) slot, bucketIndex, keyHash, rawKey);
```

```java
// XGroup.java:1011-1019 — exists-phase helper ignores tagHash in non-cluster mode!
@VisibleForTesting
static short targetSlotForReplKey(@NotNull String key) {
    if (ConfForGlobal.clusterEnabled) {
        return BaseCommand.slot(Wal.keyBytes(key), ConfForGlobal.slotNumber).slot();
    }

    var keyHash = KeyHash.hash(Wal.keyBytes(key));
    return BaseCommand.calcSlotByKeyHash(keyHash, ConfForGlobal.slotNumber);
}
```

### Root cause
In non-cluster mode (`ConfForGlobal.clusterEnabled == false`), `BaseCommand.slot(key, slotNumber)` computes the slot from `tagHash(keyBytes)` whenever a key contains `{...}` hash tags (`BaseCommand.java:647-652`). Incremental replication (`XWalV.targetSlot`, `XBigStrings.targetSlot`, `XGroup.s_incremental_big_string`) all call `BaseCommand.slot(...)` and therefore route hash-tagged keys to the tag-hashed slot.

In contrast, `XGroup.targetSlotForReplKey(key)` — called by all four exists-phase handlers (`s_exists_wal` line 831, `s_exists_chunk_segments` lines 1098 & 1108, `s_exists_big_string` line 1382, `s_exists_short_string` line 1517) — bypasses `BaseCommand.slot()` when `!ConfForGlobal.clusterEnabled` and calls `BaseCommand.calcSlotByKeyHash(KeyHash.hash(...), ConfForGlobal.slotNumber)`, completely ignoring `{hash_tag}`.

### Trigger / impact
In any multi-slot non-cluster deployment (`slotNumber >= 2`, `clusterEnabled == false`, both equal-slot and 2N scale-up), every hash-tagged key (e.g., `user:{100}:profile`) whose full-key hash maps to a different slot than its tag hash is written to the **wrong slot** on the replica during full sync (`exists_*`). Client reads on the replica route via `BaseCommand.slot()` to the tag-hashed slot and return `nil` — silent data loss for `(slotNumber - 1) / slotNumber` of all hash-tagged keys present at full-sync time.

### Suggested fix direction
Delegate `XGroup.targetSlotForReplKey(String key)` directly to `BaseCommand.slot(Wal.keyBytes(key), ConfForGlobal.slotNumber).slot()` for both cluster and non-cluster modes, keeping slot routing single-sourced with `BaseCommand.slot()`.

---

## Finding 7 (Bug 95.7): `s_exists_big_string` / `fetchExistsBigString` stores unsliced bookkeeping keys in `firstOneSlot`, causing permanent big-string loss on non-first-slot re-sync and user-keyspace pollution

**Severity:** High
**Class:** Correctness
**Status:** `fixed`

### Cited files / lines
```java
// XGroup.java:1353-1360, 1387, 1411 — stores fetched UUIDs as a permanent Redis Set in firstOneSlot without slot in key
if (bigStringCount > 0) {
    firstOneSlot = localPersist.currentThreadFirstOneSlot();
    sSet = findKeyMustInSlot(firstOneSlot.slot(), "exists_big_string_uuids_bucket_index_" + bucketIndex);
    rhk = SGroup.getRedisSet(sSet, this);
    ...
    rhk.add(uuid + "_" + keyHash);
    ...
    promises[pi] = firstOneSlot.asyncRun(() -> SGroup.saveRedisSet(finalRhk, finalSSet, this, dictMap, true));
}
```

```java
// XGroup.java:1443-1449 — fetchExistsBigString reads from firstOneSlot (ignoring replicating slot)
Repl.ReplReply fetchExistsBigString(short slot, int bucketIndex) {
    var firstOneSlot = localPersist.currentThreadFirstOneSlot();
    final var s = findKeyMustInSlot(firstOneSlot.slot(), "exists_big_string_uuids_bucket_index_" + bucketIndex);
    var rhk = SGroup.getRedisSet(s, this);
    return fetchExistsBigString(slot, bucketIndex, rhk);
}
```

```java
// XGroup.java:709 — hi() only flushes the re-syncing oneSlot, NOT firstOneSlot!
oneSlot.flush();
```

### Root cause
During `exists_big_string`, the slave tracks already-fetched big-string UUIDs by storing a regular Redis Set key `"exists_big_string_uuids_bucket_index_" + bucketIndex + i` in `localPersist.currentThreadFirstOneSlot()` (e.g., slot 0 for worker 0). There are three coupled defects:
1. **Stale skip list on non-first-slot re-sync:** When a non-first slot owned by the same worker thread (e.g., slot 2 when `slotNumber = 4, slotWorkers = 2`) undergoes a full re-sync (`hi()` → `oneSlot.flush()`), `hi()` flushes **only** `oneSlot(2)` — deleting slot 2's big-string files on disk — while leaving `firstOneSlot` (slot 0) untouched. During the subsequent `exists_big_string` phase, `fetchExistsBigString(slot=2, bucketIndex)` reads the stale Set from `firstOneSlot` and sends the previously fetched `(uuid, keyHash)` entries as `sentIdList`. The master's `ToSlaveExistsBigString` (`ToSlaveExistsBigString.java:49-63`) excludes every entry in `sentIdList`, so those big-string files are **never re-sent**.
2. **Cross-slot key collision:** Two slots on the same worker thread share the exact same bookkeeping key name per `bucketIndex` (`slot` is omitted from the prefix).
3. **Permanent user-keyspace pollution:** These bookkeeping keys are written as ordinary user Redis Sets and are never deleted when `exists_big_string` finishes, leaking into `DBSIZE`, `KEYS *`, `SCAN`, and downstream replication after promotion.

### Trigger / impact
Any full re-sync of a non-first slot (`slot != currentThreadFirstOneSlot().slot()`, e.g., after binlog retention overflow, `migrate_from force`, or reconnect to a new master) silently omits all previously synced big-string files that still exist on the master. Slot 2 receives the `SP_TYPE_BIG_STRING` metadata pointers during `s_exists_short_string` / `s_exists_wal` without the backing files on disk, causing permanent data loss on reads of those big strings.

### Suggested fix direction
Do not store transient exists-phase big-string pagination state as user Redis Sets in `firstOneSlot`. Hold the per-slot in-progress `sentIdList` in memory on `ReplPair` (cleared on `hi()` / full re-sync and on `exists_big_string` completion) — `exists_big_string` already resets via `oneSlot.flush()` on reconnect anyway, so durable cross-restart pagination via user DB keys provides no benefit and causes both cross-slot corruption and user-keyspace pollution.

---

## Finding 8 (Bug 95.8): Double-queued `delayNeedCloseReplPairs` + value-based `ReplPair.equals()` removes a brand-new live `ReplPair` on reconnect to the same `host:port`

**Severity:** High
**Class:** Correctness
**Status:** `fixed`

### Cited files / lines
```java
// OneSlot.java:486-487 — removeReplPairAsSlave() enqueues P1 into delayNeedCloseReplPairs (1st time)
replPair.bye();
addDelayNeedCloseReplPair(replPair);
```

```java
// XGroup.java:414-435 — master case bye enqueues without setting isSendBye; slave case byeBye enqueues P1 a 2nd time!
case bye -> {
    ...
    if (replPair == null) {
        yield Repl.emptyReply();
    }
    oneSlot.addDelayNeedCloseReplPair(replPair);
    yield Repl.reply(slot, replPair, byeBye, new Pong(ConfForGlobal.announcedHostPortString()));
}
case byeBye -> {
    ...
    oneSlot.addDelayNeedCloseReplPair(replPair);
    yield Repl.emptyReply();
}
```

```java
// OneSlot.java:1509-1527 — delayed reaper removes by value-based .equals() instead of identity ==
if (System.currentTimeMillis() - first.getPutToDelayListToRemoveTimeMillis()
        > 1000L * ConfForGlobal.replDelayCloseTimeoutSeconds) {
    var needCloseReplPair = delayNeedCloseReplPairs.pop();
    needCloseReplPair.close();

    var it = replPairs.iterator();
    while (it.hasNext()) {
        var replPair = it.next();
        if (replPair.equals(needCloseReplPair)) {
            it.remove();
            log.warn("Remove repl pair after bye, to server={}, slot={}", replPair.getHostAndPort(), slot);
            break;
        }
    }
}
```

```java
// ReplPair.java:81-90 — equals() matches ANY pair with same (asMaster, slot, host, port)
var replPair = (ReplPair) obj;
return asMaster == replPair.asMaster && slot == replPair.slot && port == replPair.port && host.equals(replPair.host);
```

### Root cause
1. `OneSlot.removeReplPairAsSlave()` calls `replPair.bye()` (sending `ReplType.bye` to the master) and `addDelayNeedCloseReplPair(P1)` (1st push). When the master replies `ReplType.byeBye`, the slave's `case byeBye` calls `oneSlot.addDelayNeedCloseReplPair(P1)` **a second time** (2nd push, also resetting `putToDelayListToRemoveTimeMillis`).
2. `OneSlot.handleReplPairSubTasks()` removes the reaped pair from `replPairs` using `replPair.equals(needCloseReplPair)`. Because `ReplPair.equals()` compares only `(asMaster, slot, host, port)` (ignoring object identity and `isSendBye`), the second pop of `P1` matches a **brand-new live `ReplPair` `P2`** created for the same `(host, port)`!
3. On the master side, `case bye` (`XGroup.java:424`) enqueues the master-side pair without setting `isSendBye = true`, so `getReplPairAsMaster()` / `createIfNotExistReplPairAsMaster()` still match and reuse the dying pair (and if it gets queued twice via `bye` + `removeReplPairAsMaster()`, `.equals()` similarly deletes a newly created live master pair).

### Trigger / impact
Whenever a slave drops and re-establishes replication to the same `(host, port)` within `ConfForGlobal.replDelayCloseTimeoutSeconds` (default **60 seconds**, `ConfForGlobal.java:137`) — e.g., `migrate_from force`, `SLAVEOF` re-issue, or failover/demotion back to the same master — `replPairs` holds `[P1(bye'd), P2(live)]` and `delayNeedCloseReplPairs` holds `[P1, P1]`. After 60 seconds:
- First reaper tick pops `P1`, closes `P1`, and removes `P1` from `replPairs`.
- Next tick (1s later) pops the duplicate `P1`, sees `P2.equals(P1) == true`, and **removes the live `P2` from `replPairs` without closing `P2`'s socket**.
- Replication for that slot silently stops (`isAsSlave()` becomes `false`, pings cease, incoming `s_catch_up`/`pong` frames drop with `"upstream repl pair not found"`), and `P2`'s TCP socket leaks permanently.

### Suggested fix direction
1. In `OneSlot.addDelayNeedCloseReplPair(replPair)`: deduplicate by reference identity (do not enqueue if `delayNeedCloseReplPairs` already contains the same `replPair` reference, e.g., `for (var existing : delayNeedCloseReplPairs) if (existing == replPair) return;`).
2. In `OneSlot.handleReplPairSubTasks()` (`OneSlot.java:1521`): match by **reference identity** (`if (replPair == needCloseReplPair)`) instead of `.equals()`.
3. On the master side in `XGroup` `case bye` (`XGroup.java:424`): mark the master-side pair as closing/bye'd (a dedicated flag or `markBye()`) so `getReplPairAsMaster()` and `createIfNotExistReplPairAsMaster()` do not return a pair already scheduled for teardown.

---

## Finding 9 (Bug 95.9): Non-leader-eligible follower (`canBeLeader=false`) can never discover the master from ZooKeeper

**Severity:** High
**Class:** Correctness
**Status:** `fixed`

### Cited files / lines
```java
// LeaderSelector.java:145-147 — canBeLeader=false skips startLeaderLatch(), so leaderLatch remains null
if (!ConfForGlobal.canBeLeader) {
    return getMasterListenAddressAsSlave();
}
```

```java
// LeaderSelector.java:217-249 — guards on leaderLatch == null even though the body only uses client!
private String getMasterListenAddressAsSlave() {
    if (leaderLatch == null) {
        return null;
    }

    try {
        var latchPath = ConfForGlobal.zookeeperRootPath + ConfForGlobal.LEADER_LATCH_PATH;
        var children = client.getChildren().forPath(latchPath);
        ...
        var dataBytes = client.getData().forPath(latchPath + "/" + children.getFirst());
        var listenAddress = new String(dataBytes);
        lastGetMasterListenAddressAsSlave = listenAddress;
        return listenAddress;
    } catch (Exception e) { ... }
}
```

### Root cause
When a node is configured as a non-leader-eligible replica (`ConfForGlobal.canBeLeader = false`), `tryConnectAndGetMasterListenAddress()` connects the ZooKeeper `client` and immediately calls `getMasterListenAddressAsSlave()` without ever calling `startLeaderLatch()`, so `this.leaderLatch` is always `null`. However, `getMasterListenAddressAsSlave()` begins with `if (leaderLatch == null) { return null; }`, even though its implementation never uses `leaderLatch` at all — it queries `client.getChildren()` and `client.getData()` directly.

(This went undetected in `LeaderSelectorTest.groovy:100-104` because lines 80-96 of the same test method had already started `leaderLatch` with `canBeLeader = true` and left `leaderLatch != null` when flipping `ConfForGlobal.canBeLeader = false`.)

The same bug also causes `tryConnectAndGetMasterListenAddress(false)` (used when reading the master without starting a latch) to return `null` whenever `leaderLatch == null`.

### Trigger / impact
Any Velo replica configured with `canBeLeader=false` in `velo.properties` under ZooKeeper leader election returns `null` on every `doReplAfterLeaderSelect` tick and can **never** discover the master or initiate replication.

### Suggested fix direction
Replace `if (leaderLatch == null)` at `LeaderSelector.java:218` with `if (client == null)` (or `if (!isConnected())`), and add a unit test that starts with `leaderLatch == null` and `ConfForGlobal.canBeLeader = false`.

---

## Finding 10 (Bug 95.10): `LeaderSelector.startLeaderLatch()` publishes `ConfForGlobal.netListenAddress` instead of `announcedHostPortString()` to ZooKeeper

**Severity:** Medium
**Class:** Correctness
**Status:** `fixed`

### Cited files / lines
```java
// LeaderSelector.java:165-168 — claims announcedHostPortString() is what ZK publishes
// The address published to ZK as "the cluster master" — peers read this to connect
// as slaves, so it must be the externally-reachable announced address, not the raw
// bind address (which is typically 0.0.0.0).
return ConfForGlobal.announcedHostPortString();
```

```java
// LeaderSelector.java:279-283 — actually passes netListenAddress (e.g. 0.0.0.0:7379) to Curator LeaderLatch!
// client must not be null
// local listen address as id
leaderLatch = new LeaderLatch(client, ConfForGlobal.zookeeperRootPath + ConfForGlobal.LEADER_LATCH_PATH,
        ConfForGlobal.netListenAddress);
```

```java
// LeaderSelector.java:238-240 — followers read that znode payload verbatim as the master address
var dataBytes = client.getData().forPath(latchPath + "/" + children.getFirst());
var listenAddress = new String(dataBytes);
```

### Root cause
Curator's `LeaderLatch(client, latchPath, id)` writes `id` as the UTF-8 byte payload of the leader's ephemeral sequential znode in ZooKeeper, which followers read in `getMasterListenAddressAsSlave()` (`LeaderSelector.java:238-239`). Although `tryConnectAndGetMasterListenAddress` (line 168) and `MultiWorkerServer.doReplAfterLeaderSelect` (lines 1228-1232) were updated to use `ConfForGlobal.announcedHostPortString()`, `startLeaderLatch()` (line 282) was missed and still passes `ConfForGlobal.netListenAddress`.

### Trigger / impact
Whenever the master binds to `0.0.0.0:7379` (the typical server default) or runs behind NAT/containers with `replicaAnnounceIp` / `replicaAnnouncePort` configured, ZooKeeper stores `0.0.0.0:7379`. Followers read `0.0.0.0:7379` and attempt `resetAsSlave("0.0.0.0", 7379)` — connecting to themselves or failing instead of reaching the announced master address.

### Suggested fix direction
Pass `ConfForGlobal.announcedHostPortString()` to `new LeaderLatch(...)` at `LeaderSelector.java:282` (and also log `ConfForGlobal.announcedHostPortString()` at line 172 for consistency).

---

## Finding 11 (Bug 95.11): `MultiWorkerServer.doReplAfterLeaderSelect()` compares milliseconds against `REPL_FAILOVER_SLAVE_WAIT_SECONDS` (seconds), shrinking the failover cooldown from 5 s to 5 ms

**Severity:** Medium
**Class:** Correctness
**Status:** `fixed`

### Cited files / lines
```java
// ConfForGlobal.java:204
public static final int REPL_FAILOVER_SLAVE_WAIT_SECONDS = 5;
```

```java
// MultiWorkerServer.java:1216-1221
var leaderSelector = LeaderSelector.getInstance();
// if failover, wait 20s and then start leader select
if (System.currentTimeMillis() - leaderSelector.getLastStopLeaderLatchTimeMillis()
        < ConfForGlobal.REPL_FAILOVER_SLAVE_WAIT_SECONDS) {
    return;
}
```

```java
// LeaderSelector.java:295, 302-304, 335 — written on virtual thread (FGroup.java:200), read unsynchronized on primaryEventloop
private long lastStopLeaderLatchTimeMillis;
public long getLastStopLeaderLatchTimeMillis() { return lastStopLeaderLatchTimeMillis; }
```

### Root cause
`System.currentTimeMillis() - leaderSelector.getLastStopLeaderLatchTimeMillis()` yields elapsed **milliseconds**, whereas `ConfForGlobal.REPL_FAILOVER_SLAVE_WAIT_SECONDS` (`5`) is in **seconds**. Because `* 1000L` is missing, the cooldown guard evaluates `elapsedMs < 5` (5 milliseconds instead of 5 seconds). In addition, `lastStopLeaderLatchTimeMillis` is a plain `long` written on the `velo-failover-stop-latch` virtual thread (`FGroup.java:200-203`) inside `synchronized stopLeaderLatch()` and read without `volatile` or synchronization from `primaryEventloop`.

### Trigger / impact
After `FAILOVER` stops the old master's leader latch, `doReplAfterLeaderSelect()` (scheduled every 5 s on `primaryEventloop`, `MultiWorkerServer.java:1133`) can fire as soon as 6 ms later, immediately restart the old master's `LeaderLatch`, and re-acquire leadership before the standby replica's next 5 s tick observes the vacancy — defeating `FAILOVER`.

### Suggested fix direction
Multiply by `1000L`: `ConfForGlobal.REPL_FAILOVER_SLAVE_WAIT_SECONDS * 1000L` at `MultiWorkerServer.java:1219`, and mark `LeaderSelector.lastStopLeaderLatchTimeMillis` as `volatile`.

---

## Finding 12 (Bug 95.12): `LeaderSelector` recovery from `FAILED_FENCED` restores `masterFailoverState` back to `"failed-fenced"` (and `shouldPromoteSlot` skips partially committed `canRead=false` slots)

**Severity:** Medium
**Class:** Correctness
**Status:** `fixed`

### Cited files / lines
```java
// LeaderSelector.java:514-516, 656-658 — resetAsMaster() captures "failed-fenced" as prevFailoverState and restores it on success!
var prevFailoverState = MultiWorkerServer.STATIC_GLOBAL_V.masterFailoverState;
MultiWorkerServer.STATIC_GLOBAL_V.masterFailoverState = "promotion-in-progress";
doResetAsMaster(force, prevFailoverState, callback);
...
localPersist.setRoleTransitionWriteFenced(false);
MultiWorkerServer.STATIC_GLOBAL_V.masterFailoverState = prevFailoverState; // restores "failed-fenced"!
ConfForGlobal.masterSlotNumber = 0;
```

```java
// LeaderSelector.java:787-789, 876-878 — identical bug in resetAsSlave()
var prevFailoverState = MultiWorkerServer.STATIC_GLOBAL_V.masterFailoverState;
MultiWorkerServer.STATIC_GLOBAL_V.masterFailoverState = "waiting-for-promotion";
doResetAsSlave(host, port, prevFailoverState, callback);
...
localPersist.setRoleTransitionWriteFenced(false);
MultiWorkerServer.STATIC_GLOBAL_V.masterFailoverState = prevFailoverState; // restores "failed-fenced"!
```

```java
// LeaderSelector.java:678-682 & OneSlot.java:2765-2770
private boolean shouldPromoteSlot(LocalPersist localPersist, OneSlot oneSlot) {
    return oneSlot.getOnlyOneReplPairAsSlave() != null
            || oneSlot.isReadonly()
            || (localPersist.isAsSlaveScaleUp() && oneSlot.slot() >= ConfForGlobal.masterSlotNumber);
}
// OneSlot.commitPreparedAsMaster():
if (isReadonly()) { setReadonly(false); }
if (!isCanRead()) { setCanRead(true); }   // if this throws, reissue sees !isReadonly() && pair==null -> skips slot!
```

### Root cause
1. The documented recovery mechanism for `FAILED_FENCED` (bug 68-3) is for the controller to re-issue the same-direction `resetAsMaster()` or `resetAsSlave()` command. When that command starts, `MultiWorkerServer.STATIC_GLOBAL_V.masterFailoverState` is `"failed-fenced"` (set by `finishFailedTransition` or `resumePendingRoleTransition`). Both `resetAsMaster` and `resetAsSlave` save `prevFailoverState = "failed-fenced"` and write it back on **successful** convergence (`LeaderSelector.java:657, 877`), whereas `resumeMasterTransition` (line 476) correctly resets it to `"no-failover"`.
2. Furthermore, in `commitPreparedAsMaster()`, `setReadonly(false)` runs before `setCanRead(true)` (`OneSlot.java:2765-2770`). If `setReadonly(false)` succeeds and `setCanRead(true)` throws `IOException` (causing `FAILED_FENCED`), then on re-issue of `resetAsMaster()`, `shouldPromoteSlot()` checks `getOnlyOneReplPairAsSlave() != null || oneSlot.isReadonly() || ...` — which is `false` for that slot (its slave pair was removed and `readonly` is already `false`), so the recovery skips that slot and leaves it permanently `canRead = false`.

### Trigger / impact
- After any `FAILED_FENCED` transition is successfully reconciled via `resetAsMaster` / `resetAsSlave`, `INFO replication` permanently reports `master_failover_state:failed-fenced` even though the node is healthy and unfenced.
- If a commit failed on `setCanRead(true)`, the affected slot remains permanently unreadable (`ERR slave can not read`) after successful recovery.

### Suggested fix direction
1. On successful convergence in `doResetAsMaster` (line 657) and `doResetAsSlave` (line 877), set `MultiWorkerServer.STATIC_GLOBAL_V.masterFailoverState = "no-failover"` (keeping `prevFailoverState` only for pre-publication abort/error rollbacks).
2. Include `|| !oneSlot.isCanRead()` in `shouldPromoteSlot()` (or commit `setCanRead(true)` before `setReadonly(false)` in `commitPreparedAsMaster()`, or ensure `!isCanRead()` slots still run `commitPreparedAsMaster()` without re-running `prepareAsMaster` if already rebased).

---

## Finding 13 (Bug 95.13): `XGroup` ignores `BigStringFiles.writeBigStringBytes()` returning `false`, marking unwritten big-string files as fetched and opening `canRead`

**Severity:** Medium
**Class:** Correctness
**Status:** `fixed`

### Cited files / lines
```java
// BigStringFiles.java:445-467 — catches IOException and returns false instead of throwing
public boolean writeBigStringBytes(long uuid, int bucketIndex, long keyHash, byte[] bytes, int offset, int length) {
    ...
    try {
        ...
        FileUtils.writeByteArrayToFile(file, bytes, offset, length, false);
        ...
        return true;
    } catch (IOException e) {
        log.error("Write big string file error, uuid={}, bucket index={}, slot={}", uuid, bucketIndex, slot, e);
        return false;
    }
}
```

```java
// XGroup.java:1218-1234 — s_incremental_big_string ignores false return, still marks uuid done and opens canRead!
var writePromise = oneSlot.asyncRun(() -> {
    var bigStringFiles = oneSlot.getBigStringFiles();
    bigStringFiles.writeBigStringBytes(uuid, s.bucketIndex(), s.keyHash(), bigStringBytes);
    log.info("Repl slave catch-up: big string applied, uuid={}, key={}, slot={}", uuid, key, s.slot());
});
writePromise.whenResult(v -> {
    replPair.doneFetchBigStringUuid(uuid);
    if (!replPair.hasPendingBigStringFetches() && replPair.isAllCaughtUp()) {
        tryRePublishReadiness(streamSlot);
    }
});
```

```java
// XGroup.java:1399-1412 — s_exists_big_string ignores false return, still persists uuid into rhk and advances!
promises[pi++] = targetOneSlot.asyncRun(() -> {
    targetOneSlot.getBigStringFiles().writeBigStringBytes(entry.uuid(), entry.bucketIndexInner(),
            entry.keyHash(), contentBytes, entry.offset(), entry.length());
});
...
promises[pi] = firstOneSlot.asyncRun(() -> SGroup.saveRedisSet(finalRhk, finalSSet, this, dictMap, true));
```

### Root cause
`BigStringFiles.writeBigStringBytes()` swallows `IOException` and signals failure via a `false` boolean return value. Both master-side write callers (`OneSlot.java:2160-2163`, `BaseCommand.java:1165-1168`) check `if (!isWriteOk) throw new RuntimeException(...)`, but both slave replication apply paths (`s_incremental_big_string` and `s_exists_big_string`) discard the boolean return value. Consequently, `oneSlot.asyncRun(...)` completes normally even when the file write failed.

### Trigger / impact
On any disk/ENOSPC/permission error writing a replicated big-string file on a replica:
- In `s_incremental_big_string`, `writePromise.whenResult` still runs, removes the UUID from `doFetchingBigStringIdList`, and calls `tryRePublishReadiness()` to open `canRead` — leaving a dangling big-string pointer with no retry.
- In `s_exists_big_string`, `pendingWrites` succeeds, records the unwritten UUID as fetched, and advances to the next bucket — silently losing the big-string file during full sync.

### Suggested fix direction
Check `var isWriteOk = bigStringFiles.writeBigStringBytes(...)` in both `s_incremental_big_string` and `s_exists_big_string` and throw `new IOException("Repl slave write big string file error, uuid=" + uuid + ", slot=" + ...)` when `!isWriteOk`. In `s_exists_big_string`, `wrapExistsReplyAfter` will automatically surface the failure as `Repl.error(...)`; in `s_incremental_big_string`, failing `writePromise` prevents `whenResult` from calling `doneFetchBigStringUuid(uuid)` (leaving `hasPendingBigStringFetches() == true` so `canRead` stays closed and logging/returning an error or re-queuing).

---

## Finding 14 (Bug 95.14): Dual-role migration target (`addUpstream`) does not relay incremental `XBigStrings` records to its downstream binlog

**Severity:** Medium
**Class:** Correctness
**Status:** `fixed`

### Cited files / lines
```java
// doc/design/20_slot_migration_replication_model.md:210-211 (assumes OneSlot.put relays XBigStrings)
// - catch_up relay: XWalV.apply re-logs applied writes (self-gated on binlogOn); big-string catch_up
//   already relays via OneSlot.put.
```

```java
// XBigStrings.java:200-205, 216-222 — calls putIfSeqBigger with already-encoded SP_TYPE_BIG_STRING CompressedValue
var cv = CompressedValue.decode(cvEncoded, keyBytes, keyHash);
...
if (oneSlot.putIfSeqBigger(key, s.bucketIndex(), cv, true)) {
    replPair.addToFetchBigStringId(uuid, bucketIndex, keyHash, key);
}
```

```java
// OneSlot.java:2127-2141, 2234-2240 — cv.isShortString() is TRUE for SP_TYPE_BIG_STRING (12 bytes <= 32), so xBigStrings stays null!
var isValueShort = cv.isShortString(); // CompressedValue.isTypeString()=true && len(12)<=32 -> true!
Wal.V v;
XBigStrings xBigStrings = null;
if (isValueShort) {
    byte[] cvEncoded;
    if (cv.isTypeNumber()) { ... }
    else if (cv.isBigString()) {
        overwrittenBigStringUuid = getCurrentBigStringUuid(targetWal, key, bucketIndex, cv.getKeyHash());
        cvEncoded = cv.encode();
    } else { ... }
    ...
}
...
if (!isBinlogAppended) {
    if (xBigStrings != null) {     // ALWAYS NULL on the SP_TYPE_BIG_STRING branch!
        appendBinlog(xBigStrings);
    }
    var xWalV = new XWalV(putResult.v(), isValueShort);
    appendBinlog(xWalV);
}
```

### Root cause
In Tier-A dual-role migration (`OneSlot.addUpstream()`), the migration target keeps `binlogOn = true` so incremental `catch_up` writes from the source relay to its downstream shard replicas during the pre-cutover window (after the downstream replica's `exists` resync and before `setslot` cutover). While `XWalV.apply`/`applyAsync` explicitly appends `new XWalV(v2, isValueShort)` to the target's binlog, big strings rely on `OneSlot.put()` to relay.

However, `XBigStrings.apply`/`applyAsync` passes a `CompressedValue` whose `spType` is already `SP_TYPE_BIG_STRING` (12-byte payload: 8-byte UUID + 4-byte dict seq). Because `CompressedValue.isTypeString()` returns `true` for `SP_TYPE_BIG_STRING` (`CompressedValue.java:613`) and `12 <= SP_TYPE_SHORT_STRING_MIN_LEN (32)` (`CompressedValue.java:731`), `cv.isShortString()` is `true`. Therefore `OneSlot.put()` takes the `if (isValueShort)` → `else if (cv.isBigString())` branch where `xBigStrings` remains `null`, appending **only** `XWalV` (the pointer) and **never** `XBigStrings` to the target's binlog. Nor does `s_incremental_big_string` append `XBigStrings` after the big-string file lands on disk.

### Trigger / impact
Any big string written to the migration source during the pre-cutover relay window (after the target's downstream replica completes its `exists` resync and before `setslot` cutover) is relayed to the downstream replica as only an `XWalV` pointer with no `XBigStrings` entry. The downstream replica never adds the UUID to `toFetchBigStringIdList` and never fetches the big-string file. If the new owner crashes immediately after cutover (the exact Tier-A durability guarantee), the big-string value is lost on the replica.

### Suggested fix direction
Relay `XBigStrings` into the target slot's binlog **only after** the big-string file has actually been written on the target (in `s_incremental_big_string`, or buffer/gate downstream `incremental_big_string` until the file exists), so the downstream replica both learns about the UUID via `XBigStrings` and is guaranteed to find the file on the target when it requests `incremental_big_string` (rather than getting an empty missing-file response).

---

## Finding 15 (Bug 95.15): `Binlog.analyseBinlogFile()` does not set `byteBuffer.limit(n)` on a partial final segment read, decoding stale bytes from the previous segment

**Severity:** Low
**Class:** Edge case
**Status:** `fixed`

### Cited files / lines
```java
// Binlog.java:832-870
var oneSegmentBytes = new byte[binlogOneSegmentLength];
var byteBuffer = ByteBuffer.wrap(oneSegmentBytes);
...
try (var is = new BufferedInputStream(new FileInputStream(binlogFile))) {
    while (true) {
        var n = is.read(oneSegmentBytes);
        if (n < 0) {
            break;
        }
        byteBuffer.position(0);

        while (true) {
            if (byteBuffer.remaining() == 0) {
                break;
            }
            var code = byteBuffer.get();
            if (code == 0) {
                break;
            }
            var type = BinlogContent.Type.fromCode(code);
            var content = type.decodeFrom(byteBuffer);
            ...
        }
        if (n < binlogOneSegmentLength) {
            break;
        }
    }
}
```

### Root cause
`Binlog.analyseBinlogFile()` reuses a single `oneSegmentBytes` array and `byteBuffer` across segments. On the final partial segment (`0 < n < binlogOneSegmentLength`), `is.read(oneSegmentBytes)` overwrites only indices `[0, n)`, leaving bytes `[n, binlogOneSegmentLength)` filled with the previous segment's non-zero data. Because `byteBuffer.limit()` remains `binlogOneSegmentLength` (instead of `n`), the inner decode loop continues past byte `n` into the previous segment's leftover bytes — either double-counting stale entries or throwing `IllegalArgumentException("Invalid binlog type code=...")` / `BufferUnderflowException`. (Additionally, `InputStream.read(byte[])` is not guaranteed to fill the whole array on a single call, so `readNBytes` should be used.)

### Trigger / impact
Running `Binlog.analyseBinlogFile()` on any binlog file with more than one segment whose last segment is shorter than `binlogOneSegmentLength` (the normal state of an active binlog file) produces inflated counts or crashes with a decode exception.

### Suggested fix direction
Use `is.readNBytes(oneSegmentBytes, 0, binlogOneSegmentLength)` (returning `0` at EOF) and set `byteBuffer.position(0).limit(n)` on every iteration.

---

## Notes / non-findings

Checked and verified not a bug (kept so later rounds do not re-investigate):

- **`XGroup.hello()` (`475-486`) & `XGroup.hi()` (`637-648`) `ReplProperties` local variable names:** Local variables are misnamed (`segmentLength`, `segmentIndexHalf`, `segmentNumberPerFd`), but the wire read order (`int, int, int, byte, int, byte`) matches `Hello.writeReplProperties()` (`Hello.java:48-57`) and `ConfForSlot.ReplProperties` record constructor (`ConfForSlot.java:64-67`) positionally — no runtime corruption.
- **`Hi` constructor (`Hi.java:26-44`) vs `XGroup.hello()` (`530`) & `XGroup.hi()` (`612-613`):** `Hi`'s parameter names `(masterUuid, slaveUuid)` are swapped relative to how `XGroup.hello` constructs it (`new Hi(slaveUuid, oneSlot.getMasterUuid(), ...)`) and how `XGroup.hi` decodes it (`slaveUuid` first, `masterUuid` second). Both sides agree on the wire; naming debt only.
- **`MultiWorkerServer.allPipelineByteBuf()` (`838-861`) with `TcpClient.toReplyBufferOrClose()` (`171-188`):** `allPipelineByteBuf` explicitly checks `if (buf == null) continue;`, so returning `Promise.of(null)` on `ReplType.error` in a multi-frame pipeline does not NPE.
- **`XDict` 2-byte dict length (`XDict.java:94, 122`):** `Dict(byte[] dictBytes)` enforces `dictBytes.length <= Short.MAX_VALUE` (`Dict.java:489-491`), so valid dicts cannot overflow a signed `short`.
- **`ReplPair.initAsSlave()` (`ReplPair.java:427-445`):** Only invoked once at pair creation in `OneSlot.createReplPairAsSlave()` (`OneSlot.java:462`), not on a periodic reconnect timer, so overwriting `tcpClient` without closing an earlier one is not triggered in current production paths.
- **`MultiShard.asInnerSlotByToClientSlot()` (`MultiShard.java:33-35`):** Pure deterministic arithmetic (`toClientSlot / (16384 / slotNumber)`), independent of cluster ownership, so `BaseCommand.slot()` routes keys to the importing target slot correctly during `addUpstream` before `setslot`.
- **`ToSlaveExistsBigString` cross-thread file deletion edge (`ToSlaveExistsBigString.java:132-148`, `MultiWorkerServer.java:656-685`):** `ReplReply.buffer()` runs on the net-worker thread while the slot-worker thread can delete an expired/overwritten big-string file between `ToSlaveExistsBigString` construction and `encodeTo()`, throwing `FileNotFoundException` wrapped in `RuntimeException` and closing the connection (slave reconnects/retries). Minor TOCTOU race; left as a note rather than a primary finding.
- **`bug_68` deferred/minor items & `bug_65`:** Not re-reported (failed-fenced observability/runbook, same-direction transition concurrency guard, startup serve-during-resume read check, and `ClusterxCommand` cancelled-migration stale export pair reuse).

---

## Reviewer checklist (for AI agent 2)

- **Finding 95.1 (`Binlog.truncateAll`):**
  1. Create a `Binlog`, append several `XWalV` entries across >1 segment (so `currentFileOffset > 0`, `tempAppendSegmentBuffer.position() > 0`, and `latestAppendForReadCacheSegmentBytesSet` is non-empty). Call `binlog.truncateAll()`, then `binlog.append(new XFlush())`. Assert `binlog.currentFileOffset == new XFlush().encodedLength()` (fails: still `oldOffset + 5`), assert `binlog.readPrevRafOneSegment(currentFileIndex, 0)` decodes `[XFlush]` (fails: hits stale read cache or leading `0x00` hole so `Binlog.decode` returns `[]`).
  2. Create a `Binlog` with files `binlog-0` and `binlog-1`, call `binlog.reopenAtFileIndexAndMarginOffset(0, 0)` (different-file branch sets `raf = prevRaf`), then call `binlog.truncateAll()`, then `binlog.append(new XFlush())`. Observe `IOException: Stream Closed`.
- **Finding 95.2 (`Binlog` restart read-cache corruption):**
  1. **Mid-segment:** Create `Binlog` (e.g., `binlogOneSegmentLength = 1024`), append entry `A` (100 bytes), call `binlog.cleanUp()`. Construct a new `Binlog` on the same `slotDir`. Append entry `B` (100 bytes), then append entry `C` (>900 bytes, triggering `isCrossSegment` padding + read-cache insertion for segment `(0, 0)`). Call `binlog.readPrevRafOneSegment(0, 0)` and decode with `Binlog.decode(bytes, 0)`: observe `[B]` instead of `[A, B]` (`A` lost!); decode with `Binlog.decode(bytes, 100)`: observe `[]` (`B` lost!).
  2. **Exact boundary:** Fill segment 0 to exact `oneSegmentLength` (e.g., append `A` then `moveToNextSegment()`), `cleanUp()`, reopen `new Binlog(...)`, append `B`. Call `binlog.readPrevRafOneSegment(0, 0)`: observe all-zero array (`Binlog.decode` returns `[]`, losing `A`).
- **Finding 95.3 (`ToSlaveExistsDict` NPE on re-trained prefix):**
  Call `dictMap.putDict("user:", dict1)` and `dictMap.putDict("user:", dict2)` (two distinct seqs for the same prefix). Construct `new ToSlaveExistsDict(dictMap.getCacheDictCopy(), dictMap.getCacheDictBySeqCopy(), new ArrayList<>())` and call `encodeLength()` or `encodeTo(...)`. Observe `NullPointerException` inside `Dict.encodeLength(null)` → `Wal.keyBytes(null)`.
- **Finding 95.4 (equal-slot `s_catch_up` 13-byte `canRead`):**
  In equal-slot mode (`ConfForGlobal.masterSlotNumber == 0` or `== slotNumber`), set `oneSlot.setReadonly(true); oneSlot.setCanRead(false);`, attach a slave `ReplPair`, and feed a valid 13-byte `s_catch_up` payload (`readonly=0, fileIndex=0, offset=9`) to `XGroup.handleRepl(ReplType.s_catch_up)`. Observe `replPair.isAllCaughtUp() == true` while `oneSlot.isCanRead()` remains `false`.
- **Finding 95.5 (`case error` / `hi()` full re-sync state reset):**
  Start with a synced slave slot (`oneSlot.setCanRead(true)`, `replPair.setAllCaughtUp(true)`, one entry in `replPair.getDoFetchingBigStringIdList()` — and/or 2N gate open). Deliver `ReplType.error` followed by `ReplType.hi` (taking the full-fetch flush branch). Observe after `hi()` flushes the slot: `oneSlot.isCanRead()` is still `true`, `replPair.isAllCaughtUp()` is still `true`, and `replPair.hasPendingBigStringFetches()` is still `true`.
- **Finding 95.6 (`targetSlotForReplKey` hash tag):**
  With `ConfForGlobal.clusterEnabled = false` and `ConfForGlobal.slotNumber = 4`, find a key `"k:{tag}"` where `BaseCommand.slot("k:{tag}", 4).slot() != BaseCommand.calcSlotByKeyHash(KeyHash.hash("k:{tag}".bytes), 4)`. Call `XGroup.targetSlotForReplKey("k:{tag}")` and compare with `BaseCommand.slot("k:{tag}", 4).slot()`. Observe mismatch (and end-to-end via `s_exists_short_string` / `s_exists_wal`, the key lands in the wrong slot and `oneSlot(expected).get(...)` returns `null`).
- **Finding 95.7 (`s_exists_big_string` / `fetchExistsBigString` on non-first slot):**
  Configure 2 slots (`slot 0`, `slot 1`) on the same worker thread (`fixSlotThreadId` to current thread so `currentThreadFirstOneSlot()` is slot 0). Run `s_exists_big_string(slot=1, ...)` for bucket 0 with big string `(uuid=U, keyHash=H)` for a key routed to slot 1. Then simulate full re-sync of slot 1: call `oneSlot(1).flush()` (as `hi()` does), then call `fetchExistsBigString(slot=1, bucketIndex=0)`. Observe the request payload still lists `(U, H)` as already fetched (read from slot 0), causing master's `ToSlaveExistsBigString` to skip sending `(U, H)`. Also observe the `exists_big_string_uuids_bucket_index_0*` Redis Set key lingering in slot 0's user keyspace.
- **Finding 95.8 (double-queued `delayNeedCloseReplPairs` + `.equals()`):**
  On `OneSlot`: create slave pair `P1` to `("127.0.0.1", 7379)`, call `oneSlot.removeReplPairAsSlave()` (1st enqueue of `P1`), then deliver `ReplType.byeBye` for `P1` (2nd enqueue of `P1`). Now create a new live slave pair `P2` to the same `("127.0.0.1", 7379)`. Set `ConfForGlobal.replDelayCloseTimeoutSeconds = 0` (or backdate timestamps) and invoke the reaper task twice. Observe after tick 1 `replPairs == [P2]`, and after tick 2 `replPairs` is empty — live `P2` was removed!
- **Finding 95.9 (`canBeLeader=false` ZK discovery):**
  With a connected Curator `client` (or mocked `LeaderSelector.client`) and `leaderLatch == null` and `ConfForGlobal.canBeLeader = false`, call `leaderSelector.tryConnectAndGetMasterListenAddress(true)`. Observe it returns `null` without ever calling `client.getChildren()` because `getMasterListenAddressAsSlave()` returns `null` at line 218 (`if (leaderLatch == null)`).
- **Finding 95.10 (`LeaderLatch` publishes `netListenAddress`):**
  Set `ConfForGlobal.netListenAddress = "0.0.0.0:7379"` and `ConfForGlobal.replicaAnnounceIp = "10.0.0.5"`. Inspect `leaderSelector.startLeaderLatch()` (`LeaderSelector.java:281-282`) or run against a local/embedded ZK (or inspect `leaderLatch.getId()`): `leaderLatch.getId()` is `"0.0.0.0:7379"` instead of `"10.0.0.5:7379"`.
- **Finding 95.11 (`REPL_FAILOVER_SLAVE_WAIT_SECONDS` unit mismatch):**
  Record `lastStopLeaderLatchTimeMillis = System.currentTimeMillis() - 10` (10 ms ago — well inside the 5 s cooldown), call `MultiWorkerServer.doReplAfterLeaderSelect((short) 0)` (with `masterAddressLocalMocked` set to observe whether it proceeds past the guard). Observe it does NOT return early and invokes `tryConnectAndGetMasterListenAddress` after only 10 ms!
- **Finding 95.12 (`FAILED_FENCED` recovery `masterFailoverState` & `shouldPromoteSlot`):**
  1. Inject a promotion commit failure so `MultiWorkerServer.STATIC_GLOBAL_V.masterFailoverState == "failed-fenced"`. Clear the failure injection and re-issue `leaderSelector.resetAsMaster(true, cb)`. Observe `cb` receives `null` (success) and write fence is cleared, yet `MultiWorkerServer.STATIC_GLOBAL_V.masterFailoverState` is still `"failed-fenced"`. Same for `resetAsSlave`.
  2. Set a slot to `readonly = false, canRead = false, replPairAsSlave = null` (simulating failure inside `commitPreparedAsMaster` after `setReadonly(false)`), call `resetAsMaster(true, cb)`. Observe slot remains `canRead == false`.
- **Finding 95.13 (`writeBigStringBytes` returning `false` ignored):**
  Make the target bucket path unwritable (e.g., place a regular file where the bucket directory `bigStringDir/<bucketIndex>` would be created so `FileUtils.writeByteArrayToFile` throws `IOException` and `writeBigStringBytes` returns `false`). Run `s_incremental_big_string` and `s_exists_big_string`. Observe both complete without error, `s_incremental_big_string` removes the UUID from `doFetchingBigStringIdList` and opens `canRead`, and `s_exists_big_string` records the UUID as fetched.
- **Finding 95.14 (dual-role `addUpstream` big-string relay):**
  Configure a slot with `binlogOn = true` (dual-role migration target via `addUpstream`), apply an `XBigStrings` record via `XBigStrings.apply(slot, replPair)` (or `applyAsync`), and inspect the target slot's binlog contents via `Binlog.decode(...)`. Observe only `XWalV` (no `XBigStrings`) was appended to the target's binlog.
- **Finding 95.15 (`Binlog.analyseBinlogFile` partial last segment):**
  Write a binlog file with 1 full segment (`binlogOneSegmentLength`, non-zero entries past offset 20) plus 1 small entry (e.g., 9-byte `XSkipApply`) in segment 2, then call `Binlog.analyseBinlogFile(file)`. Observe either a decode exception or an inflated `totalCount` exceeding the actual number of appended entries.

---

## Review Feedback (AI agent 2, round 1)

*(Pending Stage 2 verification by AI agent 2)*

---

## Fix Log (AI agent 1, round 1 fix phase)

Stage 4 executed directly per user instruction (TDD RED -> GREEN -> JaCoCo -> `test_field_access_check.sh --include-methods` 0/0 per commit; one bug = one commit).

| Bug | Failing test evidence | Fix commit | Focused test | JaCoCo |
|---|---|---|---|---|
| 95.1 | `BinlogTest.test truncateAll... (bug 95.1)` failed on pre-fix `4328e63f` (`currentFileOffset`/`diskUsage` stale and rebased `raf` closed by `prevRafByFileIndex` cleanup) | `b2add3b2` | `BinlogTest` green | `Binlog` L889-922: 22/26 lines, 4/5 branch lines (all changed lines L890, 895-897, 903 2/2, 921 covered) |
| 95.2 | `BinlogTest.test restart binlog... (bug 95-2)` RED: `SpockComparisonFailure at BinlogTest.groovy:614` (`decodedAll.size() == 2` failed, pre-restart entry lost) | `86927a87` | `BinlogTest` 6/6 green | `Binlog` L149-161: 11/11 lines, 2/2 branch lines; L506-515: 8/8 lines, 4/4 branch lines (100%) |
| 95.3 | `ToSlaveExistsDictTest.test superseded dict... (bug 95.3)` RED: `NullPointerException at ToSlaveExistsDictTest.groovy:79` inside `Dict.encodeLength(null)` | `c53a9bc0` | `ToSlaveExistsDictTest`, `DictTest`, `DictMapTest` green | `ToSlaveExistsDict` L27-108: 100% lines & branches; `Dict` L105,114,464-471 & `DictMap` L172: 100% |
| 95.4 | `XGroupTest.test s catch up 13-byte idle reply... (bug 95.4)` RED: `ConditionNotSatisfiedError at XGroupTest.groovy:4437` (`oneSlot.isCanRead()` stayed `false`) | `3c8edb65` | `XGroupTest` (`s_catch_up` + `finish catch up*`) green | `XGroup` L1828-1834: all changed lines covered, 4/4 branch lines (8/8 branches) |
| 95.5 | `XGroupTest.test case error and hi full resync... (bug 95-5)` RED: `ConditionNotSatisfiedError at XGroupTest.groovy:4478` (`!oneSlot.isCanRead()` failed after `case error`) | `aaa74cdb` | `XGroupTest` (`case error`, `hi`, `resync`) green | `XGroup` L328, L708, `resetSlaveSyncState` L745-757: all functional lines + L748/L750 4/4 branches covered |
| 95.6 | `XGroupTest.test replication target slot honors hash tags... (bug 95-6)` RED: `SpockComparisonFailure at XGroupTest.groovy:102` (tag-hashed slot mismatch) | `6cdf35c3` | `XGroupTest` (`test replication target slot*`) green | `XGroup.targetSlotForReplKey` L1030: 1/1 line covered |
| 95.7 | `XGroupTest.test s exists big string tracks pagination... (bug 95-7)` RED: `SpockComparisonFailure at XGroupTest.groovy:4609` (slot 0 user keyspace polluted by bookkeeping Set) | `9229fab8` | `XGroupTest` (`exists_big_string*`, `s_exists_dict`), `ReplPairTest` green | `XGroup` L1405-1458: all changed lines + 7/7 branch lines covered; `ReplPair` L708-762: 11/11; `OneSlot` L2378-2380 covered |
| 95.8 | `XGroupTest.test as master handle bye` RED at L863 (`getReplPairAsMaster == null` failed) + `OneSlotTest.test delayed close... (bug 95-8)` RED at L2612 (`delayNeedCloseReplPairs.size() == 1` failed) | `59e5d377` | `OneSlotTest` (`delayed close`, `repl*`), `XGroupTest` (`bye`, `byeBye`) green | `OneSlot` L403-410: 7/7 lines, 2/2 branch lines; L1526: 2/2 branches; `XGroup` L423 covered |
| 95.9 | `LeaderSelectorTest.test canBeLeader false discovers master... (bug 95-9)` RED: `SpockComparisonFailure at LeaderSelectorTest.groovy:1496` (returned `null` with `leaderLatch == null`) | `c889bd2d` | `LeaderSelectorTest` (`canBeLeader false`, `leader latch`) green | `LeaderSelector` L218-242: all functional lines + L218 `if (client == null)` 2/2 branches covered |
| 95.10 | `LeaderSelectorTest.test startLeaderLatch publishes announcedHostPortString... (bug 95-10)` RED: `SpockComparisonFailure at LeaderSelectorTest.groovy:1545` (`getId()` was `0.0.0.0:7379`) | `aebb7213` | `LeaderSelectorTest` (`startLeaderLatch`, `leader latch`) green | `LeaderSelector` L172 and L281-282 covered |
| 95.11 | `MultiWorkerServerTest.test doReplAfterLeaderSelect honors REPL_FAILOVER_SLAVE_WAIT_SECONDS... (bug 95-11)` RED: `UnallowedExceptionThrownError` (`NumberFormatException`) after 100 ms | `2c434ec6` | `MultiWorkerServerTest` (`doReplAfterLeaderSelect*`, `do repl`) green | `MultiWorkerServer` L1218-1220: 2/2 branches covered; `lastStopLeaderLatchTimeMillis` verified `volatile` |
| 95.12 | `LeaderSelectorTest.test FAILED_FENCED recovery... (bug 95-12)` RED: `SpockComparisonFailure at LeaderSelectorTest.groovy:1593` (`masterFailoverState` remained `failed-fenced`) | `6a47597d` | `LeaderSelectorTest` (`FAILED_FENCED`, `resetAsMaster*`, `resetAsSlave*`) green | `LeaderSelector` L657, L681 (`!oneSlot.isCanRead()` 2/2 branches), L878 all covered |
| 95.13 | `XGroupTest.test big string write failure... (bug 95-13)` RED: `ConditionNotSatisfiedError at XGroupTest.groovy:4681` (UUID marked done and `canRead` opened despite write error) | `ead66afc` | `XGroupTest` (`big string write failure*`, `s_incremental_big_string*`, `s_exists_big_string*`) green | `XGroup` L1237-1240 (2/2 branches), L1255-1257 covered; L1407-1441: 28/28 lines, 8/8 branch lines (100%) |
| 95.14 | `XGroupTest.test dual-role migration target relays XBigStrings... (bug 95-14)` RED: `SpockComparisonFailure at XGroupTest.groovy:4740` (premature `XWalV` appended and no `XBigStrings` relayed) | `d5113a5d` | `XGroupTest` (`dual-role*`), `XBigStringsTest`, `OneSlotTest` (`putIfSeqBigger appendToBinlog*`) green | `XBigStrings` L198-223: 18/18 lines, 2/2 branch lines (100%); `XGroup` L1243-1249 & `OneSlot` L2101-2138 covered |
| 95.15 | `BinlogTest.test analyseBinlogFile... (bug 95-15)` RED: `SpockComparisonFailure at BinlogTest.groovy:673` (`Total count - 10` instead of `6`) | `1e7f4966` | `BinlogTest` 7/7 green | `Binlog.analyseBinlogFile` L844-880: 23/23 lines, 4/4 branch lines (100%) |

Cleanup follow-up (user-requested after 95.7):
- `10e4c215` — `refactor: remove unused findKeyMustInSlot from XGroup` (moved test helper into `XGroupTest.groovy`; full `XGroupTest` green, `test_field_access_check.sh --include-methods XGroupTest` 0/0).

---

## Re-review (AI agent 2)

*(Pending)*

---

## Residual Risk

*(Pending Stage 5 re-review)*

---

## Summary

| # | Finding | Severity | Class | Verdict | Disposition |
|---|---|---|---|---|---|
| 95.1 | `Binlog.truncateAll()` leaves offset/cache/buffer/diskUsage stale and closes active `raf` after promotion rebase | High | Correctness | | `fixed` (`b2add3b2`) |
| 95.2 | `Binlog` constructor restart leaves `tempAppendSegmentBytes` zeroed at pos 0, corrupting read cache on first post-restart `append()` | High | Correctness | | `fixed` (`86927a87`) |
| 95.3 | `ToSlaveExistsDict` NPE when any key prefix has been re-trained (superseded dict in `cacheDictBySeq` missing from `cacheDict`) | High | Correctness | | `fixed` (`c53a9bc0`) |
| 95.4 | Equal-slot replica never becomes readable (`canRead = true`) when master has no new binlog writes after `hi` | High | Correctness | | `fixed` (`3c8edb65`) |
| 95.5 | Full re-sync via `case error` / `hi()` flushes local data while leaving `canRead`, `isAllCaughtUp`, 2N gate, and pending big-string queues stale | High | Correctness | | `fixed` (`aaa74cdb`) |
| 95.6 | `XGroup.targetSlotForReplKey()` ignores `{hash_tag}` in non-cluster mode during exists-phase full sync | High | Correctness | | `fixed` (`6cdf35c3`) |
| 95.7 | `s_exists_big_string` / `fetchExistsBigString` stores unsliced bookkeeping Sets in `firstOneSlot`, losing big strings on non-first-slot re-sync and polluting user keyspace | High | Correctness | | `fixed` (`9229fab8`, cleanup `10e4c215`) |
| 95.8 | Double-queued `delayNeedCloseReplPairs` + value-based `ReplPair.equals()` deletes brand-new live `ReplPair` on reconnect to same `host:port` | High | Correctness | | `fixed` (`59e5d377`) |
| 95.9 | Non-leader-eligible follower (`canBeLeader=false`) can never discover master from ZooKeeper (`leaderLatch == null` guard) | High | Correctness | | `fixed` (`c889bd2d`) |
| 95.10 | `LeaderSelector.startLeaderLatch()` publishes `netListenAddress` instead of `announcedHostPortString()` to ZooKeeper | Medium | Correctness | | `fixed` (`aebb7213`) |
| 95.11 | `MultiWorkerServer.doReplAfterLeaderSelect()` compares ms against `REPL_FAILOVER_SLAVE_WAIT_SECONDS` (5 ms instead of 5 s) | Medium | Correctness | | `fixed` (`2c434ec6`) |
| 95.12 | `LeaderSelector` recovery from `FAILED_FENCED` leaves `masterFailoverState` stuck at `"failed-fenced"` (and `shouldPromoteSlot` skips `canRead=false` slots) | Medium | Correctness | | `fixed` (`6a47597d`) |
| 95.13 | `XGroup` ignores `BigStringFiles.writeBigStringBytes()` returning `false`, marking unwritten big strings done and opening `canRead` | Medium | Correctness | | `fixed` (`ead66afc`) |
| 95.14 | Dual-role migration target (`addUpstream`) fails to relay incremental `XBigStrings` records to its downstream binlog | Medium | Correctness | | `fixed` (`d5113a5d`) |
| 95.15 | `Binlog.analyseBinlogFile()` does not limit `byteBuffer` to `n` on a partial final segment, decoding stale bytes from previous segment | Low | Edge case | | `fixed` (`1e7f4966`) |
