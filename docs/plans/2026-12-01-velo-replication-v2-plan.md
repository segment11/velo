# Velo Replication v2 Implementation Plan

> **For Claude:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task.

**Goal:** Replace Velo's v1 replication stack (`Binlog`, `ReplPair`, 5-phase `exists_*`, out-of-band big-string fetching, 2N scale-up fan-out, and ZooKeeper `LeaderSelector`) in place with the clean v2 replication architecture defined in [`docs/plans/2026-12-01-velo-replication-v2-design.md`](2026-12-01-velo-replication-v2-design.md).

**Architecture:** Each `OneSlot` runs on its own slot-worker thread with 0–1 `UpstreamSession` and 0..N `DownstreamSession`s in a `DownstreamRegistry`, backed by an append-only LSN-indexed `SeqBinlog` with parked long-poll `FetchWaiter`s, a single-phase unified logical snapshot (`SnapshotReader`/`SnapshotApplier`) with inline 256 KB chunked big strings (`BigStringStaging`), a breaking in-place `X-REPL` 21-byte framed wire protocol, and a ZooKeeper-free `RoleController`. Dual-role cluster slot migration is natively a `OneSlot` holding an `UpstreamSession` and `DownstreamRegistry` simultaneously with `binlogOn = true`.

**Tech Stack:** Java 21, Groovy 4.0.12 (`@CompileStatic`), ActiveJ 6.0-beta2, Spock 2.3 / JUnit 5, Gradle 8.14, JaCoCo 0.8.12.

---

## Global Execution Rules & Verification Commands

- **Branch / Worktree:** Create and work on branch `redesign/repl-v2` (from `main`).
- **Strict TDD:** Every task follows RED (write failing Spock test, run it, confirm expected failure) → GREEN (implement minimal production code, run test, confirm pass) → JaCoCo coverage check → Groovy visibility check → commit.
- **Gradle Groovy compiler heap workaround:** Always prefix Gradle test commands with `_JAVA_OPTIONS="-Xmx2g"` so forked `compileGroovy` / `compileTestGroovy` workers do not OOM under their default `-Xmx512m`.
- **Gradle `--tests` dot rule:** Never put `.` inside Spock method names (use `-` or spaces); Gradle interprets `.` as a class/method separator.
- **Per-task verification commands:**
  ```bash
  _JAVA_OPTIONS="-Xmx2g" ./gradlew :test --tests "<TestClassName>"
  python3 scripts/jacoco_cover.py <fully.qualified.ClassName> <startLine> <endLine>
  scripts/test_field_access_check.sh --include-methods <TestClassName>
  ```
- **Target bar:** Every touched production class >= 80% line coverage with all new/changed lines executed in JaCoCo, and `0` field / `0` method issues from `scripts/test_field_access_check.sh --include-methods`.
- **Build & build-order strategy:** Stages 1–3 introduce new v2 classes alongside existing code so every single commit compiles and passes all unit tests cleanly. Stage 4 cuts over `X-REPL` framing, `OneSlot`, `XGroup`, `RoleController`, commands, and `dyn/src` scripts, and deletes v1/2N/ZK code in atomic commits. Stage 5 runs live multi-node TCP E2E tests and full regression verification.

---

## Stage 1: `SeqBinlog` (Monotonic LSN Log & Long-Poll Waiters)

### Task 1.1: `SeqBinlogRecord` Framing & CRC32 Codec

**Files:**
- Create: `src/main/java/io/velo/repl/v2/SeqBinlogRecord.java`
- Create: `src/test/groovy/io/velo/repl/v2/SeqBinlogRecordTest.groovy`

**Step 1: Write the failing test**

Create `src/test/groovy/io/velo/repl/v2/SeqBinlogRecordTest.groovy`:
```groovy
package io.velo.repl.v2

import spock.lang.Specification

import java.nio.ByteBuffer

class SeqBinlogRecordTest extends Specification {
    def 'encode and decode round-trip with valid crc32'() {
        given:
        byte[] payload = 'hello-binlog'.bytes
        var rec = new SeqBinlogRecord(SeqBinlogRecord.Type.WAL_PUT, payload)

        when:
        byte[] framed = rec.encode()
        var decoded = SeqBinlogRecord.decode(ByteBuffer.wrap(framed))

        then:
        framed.length == SeqBinlogRecord.HEADER_LENGTH + payload.length + SeqBinlogRecord.CRC_LENGTH
        decoded != null
        decoded.type() == SeqBinlogRecord.Type.WAL_PUT
        decoded.payload() == payload
        decoded.encodedLength() == framed.length
    }

    def 'detects truncated tail and corrupted crc32'() {
        given:
        byte[] framed = new SeqBinlogRecord(SeqBinlogRecord.Type.FLUSH, new byte[0]).encode()

        when: 'buffer has fewer bytes than header or payload+crc'
        byte[] shortHeader = Arrays.copyOf(framed, 3)
        byte[] shortBody = Arrays.copyOf(framed, framed.length - 1)

        then:
        SeqBinlogRecord.tryDecode(ByteBuffer.wrap(shortHeader)) == null
        SeqBinlogRecord.tryDecode(ByteBuffer.wrap(shortBody)) == null

        when: 'crc32 byte is flipped'
        byte[] corrupted = Arrays.copyOf(framed, framed.length)
        corrupted[corrupted.length - 1] = (byte) (corrupted[corrupted.length - 1] ^ 0xFF)
        SeqBinlogRecord.decode(ByteBuffer.wrap(corrupted))

        then:
        thrown(SeqBinlogRecord.CorruptRecordException)
    }

    def 'rejects unknown type code and negative or oversized payload length'() {
        given:
        var buf = ByteBuffer.allocate(16)
        buf.putInt(-1)
        buf.put((byte) 1)
        buf.flip()

        when:
        SeqBinlogRecord.decode(buf)

        then:
        thrown(SeqBinlogRecord.CorruptRecordException)
    }
}
```

**Step 2: Run test to verify it fails**

Run: `_JAVA_OPTIONS="-Xmx2g" ./gradlew :test --tests "io.velo.repl.v2.SeqBinlogRecordTest"`
Expected: Compilation failure — `SeqBinlogRecord` does not exist yet.

**Step 3: Implement `SeqBinlogRecord`**

Create `src/main/java/io/velo/repl/v2/SeqBinlogRecord.java`:
- Self-framed binary layout: `[4B payloadLen][1B recordType][payload][4B crc32]` (`HEADER_LENGTH = 5`, `CRC_LENGTH = 4`, `MAX_PAYLOAD_LENGTH = 64 * 1024 * 1024`).
- `enum Type(byte code)`:
  - `WAL_PUT((byte) 1)`
  - `BIG_STRING_REF((byte) 2)`
  - `DICT((byte) 3)`
  - `DYN_CONFIG((byte) 4)`
  - `ACL_UPDATE((byte) 5)`
  - `FLUSH((byte) 6)`
  - `UPDATE_SEQ((byte) 7)`
- `CRC32` computed over `[payloadLen(4B) + recordType(1B) + payload]`.
- `tryDecode(ByteBuffer)` returns `null` if remaining bytes are incomplete (used for torn-tail scan and streaming batch parsing), throws `CorruptRecordException` on invalid length/type or CRC32 mismatch; `decode(ByteBuffer)` wraps `tryDecode` and throws `CorruptRecordException` on `null`.
- Expose `public static int encodedLength(int payloadLen)` and `public int encodedLength()`.

**Step 4: Run tests, JaCoCo, and field access check**

```bash
_JAVA_OPTIONS="-Xmx2g" ./gradlew :test --tests "io.velo.repl.v2.SeqBinlogRecordTest"
python3 scripts/jacoco_cover.py io.velo.repl.v2.SeqBinlogRecord 1 200
scripts/test_field_access_check.sh --include-methods SeqBinlogRecordTest
```
Expected: PASS, >= 85% coverage, 0/0 visibility issues.

**Step 5: Commit**

```bash
git add src/main/java/io/velo/repl/v2/SeqBinlogRecord.java src/test/groovy/io/velo/repl/v2/SeqBinlogRecordTest.groovy
git commit -m "feat: add SeqBinlogRecord framing and crc32 codec"
```

---

### Task 1.2: `SeqBinlog` Append, Rotation, Retention, and Read-Range

**Files:**
- Create: `src/main/java/io/velo/repl/v2/SeqBinlog.java`
- Create: `src/test/groovy/io/velo/repl/v2/SeqBinlogTest.groovy`

**Step 1: Write the failing test**

Create `src/test/groovy/io/velo/repl/v2/SeqBinlogTest.groovy` covering:
- Fresh directory initialization creates `binlog-00000000000000000000.log` and `binlog.meta` (persisting `long replId`), with `headLsn() == 0L`, `earliestLsn() == 0L`.
- `append(SeqBinlogRecord)` advances `headLsn()` by `rec.encodedLength()` and returns the new `headLsn`.
- File rotation: when active file size + next record exceeds `maxFileLength` (e.g., 256 bytes in test), seals current file and opens `binlog-<20-digit startLsn>.log`.
- Retention: when sealed file count exceeds `maxKeepFiles` (e.g., 3), deletes oldest sealed files and advances `earliestLsn()` to the smallest remaining file's `startLsn`.
- `readBatch(long fromLsn, int maxBytes)`:
  - Returns `ReadResult(bytes, nextLsn, expired=false)` spanning across a file boundary while never splitting a record mid-frame (always returns whole `SeqBinlogRecord`s; if a single record exceeds `maxBytes`, still returns that 1 complete record so progress never stalls).
  - Returns `expired=true` when `fromLsn < earliestLsn()`.
  - Returns empty bytes (`nextLsn == fromLsn`) when `fromLsn == headLsn()`.
  - Throws `IllegalArgumentException` if `fromLsn > headLsn()`.
  - Uses separate read-only `FileChannel`s cached per sealed file and never closes or aliases the active writer `FileChannel`.

**Step 2: Run test to verify it fails**

Run: `_JAVA_OPTIONS="-Xmx2g" ./gradlew :test --tests "io.velo.repl.v2.SeqBinlogTest"`
Expected: Compilation failure — `SeqBinlog` does not exist yet.

**Step 3: Implement `SeqBinlog` core append/rotate/retain/read**

Create `src/main/java/io/velo/repl/v2/SeqBinlog.java`:
- Directory layout inside `<slotDir>/binlog/`:
  - `binlog.meta`: 16 bytes `[8B magic "VBINLOG2"][8B replId]` (written atomically via `.tmp` + `Files.move(..., ATOMIC_MOVE, REPLACE_EXISTING)`).
  - `binlog-<20-digit zero-padded startLsn>.log`: sequential append-only files managed in a `TreeMap<Long, File>` (`filesByStartLsn`).
- Active writer: single `FileChannel activeChannel` + `long activeStartLsn` + `long activeSize`.
- Read cache: `LinkedHashMap<Long, FileChannel>` (LRU, max e.g. 16 open read-only channels) strictly for sealed files; reading from the active file uses positional `activeChannel.read(buf, pos)` (which does not disturb write position) or a dedicated read-only channel opened on the active path — never closing `activeChannel` on eviction.
- `public long append(SeqBinlogRecord record) throws IOException`
- `public ReadResult readBatch(long fromLsn, int maxBytes) throws IOException`
- `public long replId()`, `public long headLsn()`, `public long earliestLsn()`, `public void cleanUp()`

**Step 4: Run tests, JaCoCo, and field access check**

```bash
_JAVA_OPTIONS="-Xmx2g" ./gradlew :test --tests "io.velo.repl.v2.SeqBinlogTest"
python3 scripts/jacoco_cover.py io.velo.repl.v2.SeqBinlog 1 350
scripts/test_field_access_check.sh --include-methods SeqBinlogTest
```
Expected: PASS, >= 85% coverage, 0/0 visibility issues.

**Step 5: Commit**

```bash
git add src/main/java/io/velo/repl/v2/SeqBinlog.java src/test/groovy/io/velo/repl/v2/SeqBinlogTest.groovy
git commit -m "feat: implement SeqBinlog append, rotation, retention, and readBatch"
```

---

### Task 1.3: `SeqBinlog` Crash Recovery, `FLUSHDB`, Promotion Rebase, and `FetchWaiter` Long-Poll

**Files:**
- Modify: `src/main/java/io/velo/repl/v2/SeqBinlog.java`
- Modify: `src/test/groovy/io/velo/repl/v2/SeqBinlogTest.groovy`

**Step 1: Write the failing tests**

Append tests to `src/test/groovy/io/velo/repl/v2/SeqBinlogTest.groovy`:
1. **Startup CRC32 torn-tail recovery:**
   - Write 3 valid records, close `SeqBinlog`, append 7 garbage/partial bytes to the tail of the latest `binlog-*.log`, reopen `SeqBinlog`.
   - Assert `headLsn()` equals exact end of the 3rd valid record, file was truncated to valid length, `replId()` was preserved, and appending a 4th record works and reads back cleanly across all 4 records.
   - Also test corrupt CRC in the last record truncates that record cleanly.
2. **`onFlushDb()`:**
   - Rotate across 3 files, then call `onFlushDb()`.
   - Assert all sealed files strictly older than the active file are deleted, `headLsn()` advances monotonically by one `FLUSH` record (never resets to 0), `earliestLsn()` equals active file `startLsn`, and `readBatch(beforeFlushLsn, 4096)` returns the `FLUSH` record.
3. **`rebase(long newReplId)` (promotion):**
   - Call `rebase(newReplId)`.
   - Assert old files deleted, `replId() == newReplId`, `headLsn() == 0L`, `earliestLsn() == 0L`, and subsequent appends work on `binlog-00000000000000000000.log` with `binlog.meta` persisted across reopen.
4. **`FetchWaiter` parking, immediate wakeup on `append()`, cancel on `BYE`, and `cleanUp()`:**
   - Park two `FetchWaiter` callbacks at `fromLsn == headLsn()`.
   - Cancel waiter #1 explicitly (`cancelWaiter(id1)`).
   - Call `append(rec)`: assert waiter #2 wakes immediately with `onDataAvailable()`, waiter #1 is not called.
   - Park waiter #3 and call `cleanUp()` or `rebase()`: assert waiter #3 receives `onCancelled()`.

**Step 2: Run test to verify it fails**

Run: `_JAVA_OPTIONS="-Xmx2g" ./gradlew :test --tests "io.velo.repl.v2.SeqBinlogTest"`
Expected: Compilation/assertion failure for missing `onFlushDb()`, `rebase()`, `parkWaiter()`, `cancelWaiter()`, and torn-tail truncation.

**Step 3: Implement recovery, `onFlushDb`, `rebase`, and `FetchWaiter` registry in `SeqBinlog`**

In `src/main/java/io/velo/repl/v2/SeqBinlog.java`:
- In constructor recovery: scan the latest file from offset 0 validating `SeqBinlogRecord.tryDecode`; on `null` or `CorruptRecordException`, log warning and call `activeChannel.truncate(validBytes)`, position at `validBytes`, set `headLsn = activeStartLsn + validBytes`.
- `public long onFlushDb() throws IOException`: close & delete all sealed files with `startLsn < activeStartLsn`, then `append(new SeqBinlogRecord(Type.FLUSH, new byte[0]))`.
- `public void rebase(long newReplId) throws IOException`: cancel all parked waiters (`onCancelled()`), close all channels, delete all `binlog-*.log`, write `binlog.meta` with `newReplId`, recreate `binlog-00000000000000000000.log` with `headLsn = 0L`.
- `public interface FetchWaiter { void onDataAvailable(); void onCancelled(); }`
- `public void parkWaiter(long sessionId, FetchWaiter waiter)` (replaces any prior waiter for the same `sessionId` by cancelling the old one first), `public void cancelWaiter(long sessionId)`, and inside `append(...)` drain & notify all parked waiters after the write succeeds.

**Step 4: Run tests, JaCoCo, and field access check**

```bash
_JAVA_OPTIONS="-Xmx2g" ./gradlew :test --tests "io.velo.repl.v2.SeqBinlogTest"
python3 scripts/jacoco_cover.py io.velo.repl.v2.SeqBinlog 1 500
scripts/test_field_access_check.sh --include-methods SeqBinlogTest
```
Expected: PASS, >= 85% coverage, 0/0 visibility issues.

**Step 5: Commit**

```bash
git add src/main/java/io/velo/repl/v2/SeqBinlog.java src/test/groovy/io/velo/repl/v2/SeqBinlogTest.groovy
git commit -m "feat: add SeqBinlog crash recovery, flushdb, rebase, and FetchWaiter wakeup"
```

---

## Stage 2: `BigStringStaging`, `SnapshotReader`, and `SnapshotApplier`

### Task 2.1: `BigStringFiles.commitStagedFile` and `BigStringStaging`

**Files:**
- Modify: `src/main/java/io/velo/persist/BigStringFiles.java`
- Create: `src/main/java/io/velo/repl/v2/BigStringStaging.java`
- Create: `src/test/groovy/io/velo/repl/v2/BigStringStagingTest.groovy`

**Step 1: Write the failing test**

Create `src/test/groovy/io/velo/repl/v2/BigStringStagingTest.groovy`:
- Reassembles a 600 KB payload across 3 chunks (`256 KB`, `256 KB`, `88 KB`) into `<bigStringDir>/<bucket>/<uuid>_<keyHash>.tmp`, verifying the final file does **not** exist until the last chunk arrives.
- On the final chunk, atomically renames `.tmp` → `<bucket>/<uuid>_<keyHash>`, removes `.tmp`, updates `BigStringFiles` stats, and `bigStringFiles.getBigStringBytes(uuid, bucketIndex, keyHash)` returns the exact 600 KB payload.
- Out-of-order offset or mismatched `totalLen` throws `IOException` and deletes the `.tmp` file.
- Simulated write/rename failure (e.g., unwritable directory or injected failure hook on `@TestOnly` seam if needed, or read-only directory) throws `IOException` loudly (never swallows to `false`) and cleans up `.tmp`.
- `purgeAll()` deletes any leftover `.tmp` files under `bigStringDir` without touching committed big-string files.

**Step 2: Run test to verify it fails**

Run: `_JAVA_OPTIONS="-Xmx2g" ./gradlew :test --tests "io.velo.repl.v2.BigStringStagingTest"`
Expected: Compilation failure — `BigStringStaging` and `BigStringFiles.commitStagedFile` do not exist.

**Step 3: Implement `BigStringFiles.commitStagedFile` and `BigStringStaging`**

- In `src/main/java/io/velo/persist/BigStringFiles.java`, add:
  ```java
  public void commitStagedFile(long uuid, int bucketIndex, long keyHash, @NotNull File stagedTmpFile, int totalLength) throws IOException
  ```
  which creates the bucket directory if absent, checks whether target already existed (`prevLen`), atomically moves `stagedTmpFile.toPath()` to target via `Files.move(..., ATOMIC_MOVE, REPLACE_EXISTING)` (falling back to `REPLACE_EXISTING` only if `AtomicMoveNotSupportedException`), evicts `uuid` from `bigStringBytesByUuidLRU` if present, and updates `bigStringFilesCount`, `diskUsage`, `writeByteLengthTotal`, `writeFileCountTotal`.
- Create `src/main/java/io/velo/repl/v2/BigStringStaging.java`:
  - `public static final int DEFAULT_CHUNK_SIZE = 256 * 1024;`
  - Tracks current in-flight staged file (`uuid`, `bucketIndex`, `keyHash`, `totalLength`, `writtenBytes`, `File tmpFile`, `FileChannel channel`).
  - `public boolean acceptChunk(long uuid, int bucketIndex, long keyHash, int totalLength, int offset, byte[] chunkBytes) throws IOException`:
    - Validates `offset == writtenBytes` (opening a fresh `<bucket>/<uuid>_<keyHash>.tmp` when `offset == 0`; closing/deleting any abandoned previous `.tmp` first).
    - Writes `chunkBytes` to `channel`.
    - When `writtenBytes == totalLength`: closes channel, calls `bigStringFiles.commitStagedFile(...)`, clears active state, returns `true` (complete).
    - On any `IOException` or validation mismatch: closes channel, deletes `.tmp`, clears active state, and rethrows `IOException`.
  - `public void purgeAll()`: closes active channel if open, deletes active `.tmp`, and scans `bigStringDir` deleting any `*.tmp` files (preserving non-`.tmp` committed files).

**Step 4: Run tests, JaCoCo, and field access check**

```bash
_JAVA_OPTIONS="-Xmx2g" ./gradlew :test --tests "io.velo.repl.v2.BigStringStagingTest"
python3 scripts/jacoco_cover.py io.velo.repl.v2.BigStringStaging 1 200
python3 scripts/jacoco_cover.py io.velo.persist.BigStringFiles 450 530
scripts/test_field_access_check.sh --include-methods BigStringStagingTest
```
Expected: PASS, >= 85% coverage, 0/0 visibility issues.

**Step 5: Commit**

```bash
git add src/main/java/io/velo/persist/BigStringFiles.java src/main/java/io/velo/repl/v2/BigStringStaging.java src/test/groovy/io/velo/repl/v2/BigStringStagingTest.groovy
git commit -m "feat: add atomic BigStringStaging and BigStringFiles.commitStagedFile"
```

---

### Task 2.2: `SnapshotItem` Codec, `SnapshotReader`, and `SnapshotApplier`

**Files:**
- Create: `src/main/java/io/velo/repl/v2/SnapshotItem.java`
- Create: `src/main/java/io/velo/repl/v2/SnapshotReader.java`
- Create: `src/main/java/io/velo/repl/v2/SnapshotApplier.java`
- Create: `src/test/groovy/io/velo/repl/v2/SnapshotRoundTripTest.groovy`

**Step 1: Write the failing test**

Create `src/test/groovy/io/velo/repl/v2/SnapshotRoundTripTest.groovy` using two real `OneSlot` instances (source slot 0 and target slot 0 in separate temp dirs via `LocalPersistTest.prepareLocalPersist()` or isolated `OneSlot`s):
- Seed source slot with:
  1. Two `Dict`s for the same `keyPrefixOrSuffix` (superseded dict seq 1 + active dict seq 2) so superseded-first ordering is verified.
  2. Short strings and compressed values persisted in `KeyLoader` buckets (after `flush` / WAL persist) plus expired keys (which must be skipped).
  3. Live entries sitting only in `Wal` (unpersisted) plus a WAL tombstone (deleted key overriding a bucket key — snapshot applies WAL after buckets so the tombstone wins or live value is preserved).
  4. A 600 KB big string (`CompressedValue.isBigString()`) in source's `BigStringFiles`.
  5. A stale big-string entry whose backing file was deleted from source's `BigStringFiles` (must be skipped cleanly without crashing `SnapshotReader`).
- Loop `SnapshotReader.nextBatch(maxBytes = 128 * 1024)` until `batch.done() == true`, feeding each encoded batch through `SnapshotApplier.applyBatch(batchBytes)` on the target slot.
- Assert:
  - Multiple batches were emitted (proving `maxBytes` pagination and inline 256 KB big-string chunking across batch boundaries).
  - Target `DictMap` contains both superseded and active dicts with original `keyPrefixOrSuffix` and seqs.
  - Target slot returns identical values for all live short strings, compressed values, WAL entries, and the 600 KB big string (with the big-string file on disk in target's `BigStringFiles`).
  - Expired keys were not replicated.
  - Re-applying the same batch is idempotent (`putIfSeqBigger`).

**Step 2: Run test to verify it fails**

Run: `_JAVA_OPTIONS="-Xmx2g" ./gradlew :test --tests "io.velo.repl.v2.SnapshotRoundTripTest"`
Expected: Compilation failure — `SnapshotItem`, `SnapshotReader`, `SnapshotApplier` do not exist.

**Step 3: Implement `SnapshotItem`, `SnapshotReader`, and `SnapshotApplier`**

1. `SnapshotItem.java`:
   - Sealed hierarchy / record types with binary encode/decode:
     - `DictItem(String keyPrefixOrSuffix, int seq, byte[] dictBytes)` (tag `1`)
     - `BigChunkItem(long uuid, int bucketIndex, long keyHash, int totalLen, int offset, byte[] bytes)` (tag `2`)
     - `KvEntryItem(long seq, int bucketIndex, long keyHash, long expireAt, int spType, String key, byte[] cvEncoded)` (tag `3`)
   - `SnapshotBatch(boolean done, List<SnapshotItem> items)` with `encode()` / `decode(byte[])`.
2. `SnapshotReader.java`:
   - Holds cursor state (`enum Stage { DICTS, BUCKETS, WAL, DONE }`, `dictIndex`, `bucketIndex`, `walGroupIndex`, and an optional `PendingBigString` when a multi-chunk big string spans across `nextBatch(maxBytes)` calls).
   - **Stage 0 (`DICTS`):** Collects all dicts from `DictMap.getInstance().getCacheDictBySeqCopy()` sorted ascending by `seq` (superseded-first, active-last, preserving each `Dict.getKeyPrefixOrSuffix()`).
   - **Stage 1 (`BUCKETS`):** Iterates `bucketIndex = 0 .. bucketsPerSlot - 1` via `oneSlot.getKeyLoader().readKeyBuckets(bucketIndex)`. For each live non-expired entry:
     - If short value (`CompressedValue.onlyReadSpType` / `isShortString` or inline `CompressedValue`), emits `KvEntryItem`.
     - If `PersistValueMeta`, reads `CompressedValue` from `oneSlot.getChunk()`. If expired, skips. If `cv.isBigString()`, reads bytes from `oneSlot.getBigStringFiles().getBigStringBytes(uuid, bucketIndex, keyHash, false)`; if `null` (already overwritten/deleted), skips cleanly; otherwise emits `BigChunkItem`s (up to `BigStringStaging.DEFAULT_CHUNK_SIZE`) followed immediately by `KvEntryItem`.
   - **Stage 2 (`WAL`):** Iterates `walGroupIndex = 0 .. walGroupNumber - 1` reading live entries (and tombstones if any) from `Wal` (using `wal.getDelayToKeyBucketShortValues()` / `wal.getDelayToKeyBucketValues()` or a clean read accessor on `Wal`), emitting inline `BigChunkItem`s before `KvEntryItem` for any big-string WAL entry.
   - **Stage 3 (`DONE`):** Returns `SnapshotBatch(true, items)`.
3. `SnapshotApplier.java`:
   - Constructed with `(OneSlot oneSlot, BigStringStaging staging)`.
   - Applies each `SnapshotItem` in order:
     - `DictItem` → `DictMap.getInstance().putDictIfNotExist(item.keyPrefixOrSuffix(), dict)`
     - `BigChunkItem` → `staging.acceptChunk(...)` (propagates `IOException`)
     - `KvEntryItem` → builds `Wal.V` and calls `oneSlot.putIfSeqBigger(v)` (handling tombstone/delete when `cvEncoded` represents deleted `Wal.V` or expired).

**Step 4: Run tests, JaCoCo, and field access check**

```bash
_JAVA_OPTIONS="-Xmx2g" ./gradlew :test --tests "io.velo.repl.v2.SnapshotRoundTripTest"
python3 scripts/jacoco_cover.py io.velo.repl.v2.SnapshotItem 1 250
python3 scripts/jacoco_cover.py io.velo.repl.v2.SnapshotReader 1 350
python3 scripts/jacoco_cover.py io.velo.repl.v2.SnapshotApplier 1 150
scripts/test_field_access_check.sh --include-methods SnapshotRoundTripTest
```
Expected: PASS, >= 85% coverage, 0/0 visibility issues.

**Step 5: Commit**

```bash
git add src/main/java/io/velo/repl/v2/SnapshotItem.java src/main/java/io/velo/repl/v2/SnapshotReader.java src/main/java/io/velo/repl/v2/SnapshotApplier.java src/test/groovy/io/velo/repl/v2/SnapshotRoundTripTest.groovy
git commit -m "feat: add unified SnapshotReader and SnapshotApplier with inline big-string chunking"
```

---

## Stage 3: `X-REPL` v2 Codec, `DownstreamRegistry`, and `UpstreamSession`

### Task 3.1: v2 Wire Message Types, Payloads, and Error Codes

**Files:**
- Create: `src/main/java/io/velo/repl/v2/ReplMessageType.java`
- Create: `src/main/java/io/velo/repl/v2/ReplErrorCode.java`
- Create: `src/main/java/io/velo/repl/v2/ReplPayloads.java`
- Create: `src/test/groovy/io/velo/repl/v2/ReplPayloadsTest.groovy`

**Step 1: Write the failing test**

Create `src/test/groovy/io/velo/repl/v2/ReplPayloadsTest.groovy` testing round-trip encode/decode of every v2 payload:
- `HelloPayload(short slotNumber, int bucketsPerSlot, String announceAddr, long savedReplId, long savedLsn)`
- `HiPayload(HiMode mode, long replId, long baseLsn, long headLsn, boolean masterReadonly, boolean serveSlot)`
- `SnapshotNextPayload(int maxBytes)`
- `SnapshotDataPayload(boolean done, byte[] batchBytes)`
- `FetchPayload(long fromLsn, int maxBytes, int waitMs)`
- `FetchBatchPayload(long replId, long headLsn, long nextLsn, boolean masterReadonly, boolean serveSlot, byte[] recordBytes)`
- `ByePayload()` / `ByeAckPayload()`
- `ErrorPayload(ReplErrorCode code, String message)`
- `ReplMessageType.fromCode(byte)` valid codes and unknown-code exception.
- `ReplErrorCode.fromCode(byte)` valid codes (`INCOMPATIBLE`, `LSN_EXPIRED`, `REPLID_MISMATCH`, `NOT_SERVING`, `INTERNAL`).

**Step 2: Run test to verify it fails**

Run: `_JAVA_OPTIONS="-Xmx2g" ./gradlew :test --tests "io.velo.repl.v2.ReplPayloadsTest"`
Expected: Compilation failure — v2 payload classes do not exist.

**Step 3: Implement `ReplMessageType`, `ReplErrorCode`, and `ReplPayloads`**

- `ReplMessageType` enum with explicit 1-byte opcodes:
  `HELLO(1)`, `HI(2)`, `SNAPSHOT_NEXT(3)`, `SNAPSHOT_DATA(4)`, `FETCH(5)`, `FETCH_BATCH(6)`, `BYE(7)`, `BYE_ACK(8)`, `ERROR(9)`.
- `ReplErrorCode` enum:
  `INCOMPATIBLE(1)`, `LSN_EXPIRED(2)`, `REPLID_MISMATCH(3)`, `NOT_SERVING(4)`, `INTERNAL(5)`.
- `ReplPayloads`: clean Java records implementing `ReplContent` (or `byte[] encode()` + `static decode(byte[])`), plus helper `WireBatchEncoder` / `WireBatchDecoder` for expanding `SeqBinlogRecord` (`BIG_STRING_REF` → inline `BIG_CHUNK × K` + `BIG_STRING_REF`) on master and applying wire records on slave.

**Step 4: Run tests, JaCoCo, and field access check**

```bash
_JAVA_OPTIONS="-Xmx2g" ./gradlew :test --tests "io.velo.repl.v2.ReplPayloadsTest"
python3 scripts/jacoco_cover.py io.velo.repl.v2.ReplPayloads 1 400
scripts/test_field_access_check.sh --include-methods ReplPayloadsTest
```
Expected: PASS, >= 90% coverage, 0/0 visibility issues.

**Step 5: Commit**

```bash
git add src/main/java/io/velo/repl/v2/ReplMessageType.java src/main/java/io/velo/repl/v2/ReplErrorCode.java src/main/java/io/velo/repl/v2/ReplPayloads.java src/test/groovy/io/velo/repl/v2/ReplPayloadsTest.groovy
git commit -m "feat: add X-REPL v2 message types, error codes, and payload codecs"
```

---

### Task 3.2: `DownstreamRegistry` (Master Side: `HELLO`, `SNAPSHOT_NEXT`, Long-Poll `FETCH`, `WAIT`, `BYE`)

**Files:**
- Create: `src/main/java/io/velo/repl/v2/DownstreamSession.java`
- Create: `src/main/java/io/velo/repl/v2/DownstreamRegistry.java`
- Create: `src/test/groovy/io/velo/repl/v2/DownstreamRegistryTest.groovy`

**Step 1: Write the failing test**

Create `src/test/groovy/io/velo/repl/v2/DownstreamRegistryTest.groovy` covering:
1. **`HELLO` capability check:**
   - Mismatched `slotNumber` or `bucketsPerSlot` → returns `ERROR(INCOMPATIBLE)`.
   - Matching config + matching `savedReplId` + `savedLsn in [earliestLsn, headLsn]` → returns `HI(INCREMENTAL, replId, baseLsn=savedLsn, headLsn, ...)` and registers `sessionId`.
   - Mismatched `savedReplId` or `savedLsn < earliestLsn` or `savedReplId == 0` → returns `HI(FULL_SNAPSHOT, replId, baseLsn=headLsn, headLsn, ...)` and initializes `session.snapshotCursor`.
   - Two sessions from the **same** `(host, port)` with distinct `sessionId`s coexist cleanly (never collide on `(host, port)` equality).
2. **`SNAPSHOT_NEXT`:**
   - Streams `SNAPSHOT_DATA` batches via `session.snapshotCursor` and clears `snapshotCursor` once `done == true`.
   - Unknown `sessionId` returns `ERROR(NOT_SERVING)`.
3. **Long-poll `FETCH`:**
   - `fromLsn < binlog.earliestLsn()` → synchronous `ERROR(LSN_EXPIRED)`.
   - `fromLsn < binlog.headLsn()` → synchronous `FETCH_BATCH` containing encoded wire records (expanding any `BIG_STRING_REF` into inline 256 KB `BIG_CHUNK`s + metadata record; skipping stale deleted big-string files).
   - `fromLsn == binlog.headLsn()` with `waitMs > 0` → parks `FetchWaiter` on `SeqBinlog`; when `binlog.append(...)` runs, parked waiter fires immediately and produces `FETCH_BATCH` with the new record!
   - When `waitMs` expires with no appends → emits empty `FETCH_BATCH` (`recordBytes.length == 0`, `nextLsn == headLsn`).
   - Every `FETCH` updates `session.ackedLsn = fromLsn` and invokes `onAckLsnAdvanced` listeners (used by `WAIT` command) immediately.
4. **`BYE` and `removeSession(sessionId)`:**
   - Immediately cancels any parked `FetchWaiter`, closes `snapshotCursor`, removes `sessionId` from registry, returns `BYE_ACK`.
5. **Reaper / idle timeout:**
   - Sessions with no `FETCH`/`SNAPSHOT_NEXT` activity beyond `idleTimeoutMs` (e.g., 30 s) are evicted by `evictStaleSessions(nowMs)` — no 60 s graveyard list.

**Step 2: Run test to verify it fails**

Run: `_JAVA_OPTIONS="-Xmx2g" ./gradlew :test --tests "io.velo.repl.v2.DownstreamRegistryTest"`
Expected: Compilation failure — `DownstreamSession` and `DownstreamRegistry` do not exist.

**Step 3: Implement `DownstreamSession` and `DownstreamRegistry`**

- `DownstreamSession.java`:
  - `final long sessionId`, `final String announceAddr`, `volatile long ackedLsn`, `volatile long lastActiveMs`, `SnapshotReader snapshotCursor`, `boolean hasPendingWaiter`.
- `DownstreamRegistry.java`:
  - `Map<Long, DownstreamSession> sessions = new HashMap<>()` (slot-thread owned; `sessionsSnapshot()` for `INFO replication` / `WAIT`).
  - `List<WaitListener> waitListeners` (`void onAckedLsnUpdated(long requiredLsn, int replicasAcked)`).
  - Handler methods returning a `ReplResponse` (either immediate `SyncReply(type, payload)` or `DeferredReply(CompletableFuture<SyncReply>)` / ActiveJ `SettablePromise` wired into `AsyncReply` in `XGroup`):
    - `handleHello(long sessionId, HelloPayload req)`
    - `handleSnapshotNext(long sessionId, SnapshotNextPayload req)`
    - `handleFetch(long sessionId, FetchPayload req, TimerScheduler timer)`
    - `handleBye(long sessionId)`
    - `onDisconnect(long sessionId)`
    - `countReplicasAtOrAbove(long targetLsn)` / `registerWaiter(long targetLsn, int numReplicas, Runnable onSatisfied)`
    - `closeAll()` (cancels all parked waiters and clears map).
  - Inline big-string expansion helper: when reading `SeqBinlogRecord`s for `FETCH_BATCH`, if `rec.type() == BIG_STRING_REF`, decode `(uuid, bucketIndex, keyHash, Wal.V)` and read `oneSlot.getBigStringFiles().getBigStringBytes(uuid, bucketIndex, keyHash, false)`; if `null`, skip record (newer write is ahead in binlog); else emit 256 KB `BIG_CHUNK` wire items followed by the `WAL_PUT` / `BIG_STRING_REF` commit item.

**Step 4: Run tests, JaCoCo, and field access check**

```bash
_JAVA_OPTIONS="-Xmx2g" ./gradlew :test --tests "io.velo.repl.v2.DownstreamRegistryTest"
python3 scripts/jacoco_cover.py io.velo.repl.v2.DownstreamRegistry 1 400
python3 scripts/jacoco_cover.py io.velo.repl.v2.DownstreamSession 1 150
scripts/test_field_access_check.sh --include-methods DownstreamRegistryTest
```
Expected: PASS, >= 85% coverage, 0/0 visibility issues.

**Step 5: Commit**

```bash
git add src/main/java/io/velo/repl/v2/DownstreamSession.java src/main/java/io/velo/repl/v2/DownstreamRegistry.java src/test/groovy/io/velo/repl/v2/DownstreamRegistryTest.groovy
git commit -m "feat: add DownstreamRegistry with long-poll FETCH, WAIT wakeup, and inline big-string expansion"
```

---

### Task 3.3: `UpstreamSession` State Machine, Reconnect Backoff, Single Readiness Invariant & Dual-Role Relay

**Files:**
- Create: `src/main/java/io/velo/repl/v2/UpstreamTransport.java`
- Create: `src/main/java/io/velo/repl/v2/UpstreamSession.java`
- Create: `src/test/groovy/io/velo/repl/v2/UpstreamSessionTest.groovy`

**Step 1: Write the failing test**

Create `src/test/groovy/io/velo/repl/v2/UpstreamSessionTest.groovy` using an in-memory `UpstreamTransport` that connects directly to a real `DownstreamRegistry` + `SeqBinlog` + `OneSlot` (enabling deterministic, instant, zero-flakiness testing of every state transition and failure mode):
1. **Full snapshot → streaming lifecycle:**
   - Start `UpstreamSession` with no saved LSN (`savedReplId = 0`).
   - Verify transitions: `INIT → HANDSHAKING → SNAPSHOT → STREAMING`.
   - During `HANDSHAKING` and `SNAPSHOT`, assert `oneSlot.isCanRead() == false` and `session.isCaughtUp() == false`.
   - Once snapshot completes (`done == true`), assert saved `(replId, baseLsn)` persisted to `MetaChunkSegmentIndex` (or slot metadata store), and `FETCH(baseLsn)` starts.
   - On first idle/caught-up `FETCH_BATCH` (including empty 0-byte idle reply), assert `caughtUp == true` and `oneSlot.isCanRead() == true`.
2. **Incremental resume after reconnect:**
   - Simulate transport disconnect while `STREAMING`.
   - Assert `transitionTo(HANDSHAKING)` sets `canRead = false`, `caughtUp = false`, purges `.tmp` files, and schedules reconnect with capped exponential backoff (`200ms → 400ms → ... → 5000ms`).
   - On reconnect, `HELLO` sends `(savedReplId, savedAppliedLsn)`; master replies `HI(INCREMENTAL)` → transitions directly to `STREAMING` without flushing slot!
3. **`ERROR(LSN_EXPIRED)` and `ERROR(REPLID_MISMATCH)`:**
   - Clears saved `(replId, appliedLsn)`, transitions to `HANDSHAKING` → `SNAPSHOT`, rebuilds slot cleanly.
4. **`ERROR(INCOMPATIBLE)` and `ERROR(NOT_SERVING)`:**
   - Transitions to `CLOSED` immediately without scheduling reconnect.
5. **`serveSlot == false`:**
   - Transitions to `CLOSED` cleanly.
6. **Big-string `IOException` during apply:**
   - Leaves `appliedLsn` unchanged, deletes `.tmp`, keeps `canRead = false`, triggers reconnect with backoff.
7. **Dual-role migration relay (in-memory 3-slot chain `Source → Target → Downstream`):**
   - `Target` holds both `UpstreamSession` (from `Source`) and `DownstreamRegistry` + `SeqBinlog` (`binlogOn = true`) serving `Downstream`.
   - Write a normal key, a `FLUSHDB`, and a 600 KB big string on `Source`.
   - Pump `Source → Target → Downstream`.
   - Assert `Downstream` receives the normal key, the `FLUSHDB`, and the 600 KB big string (confirming `Target` wrote the big-string file to disk before `putIfSeqBigger` logged `BIG_STRING_REF` to `Target`'s `SeqBinlog`, immediately waking `Downstream`'s `FetchWaiter`).

**Step 2: Run test to verify it fails**

Run: `_JAVA_OPTIONS="-Xmx2g" ./gradlew :test --tests "io.velo.repl.v2.UpstreamSessionTest"`
Expected: Compilation failure — `UpstreamTransport` and `UpstreamSession` do not exist.

**Step 3: Implement `UpstreamTransport` and `UpstreamSession`**

- `UpstreamTransport.java`: clean interface (`connect`, `send(sessionId, slot, type, payload)`, `close`, `isConnected`) implemented in production by `TcpClient` adapter and in unit tests by an in-memory harness.
- `UpstreamSession.java`:
  - `enum State { INIT, HANDSHAKING, SNAPSHOT, STREAMING, CLOSED }`
  - `private final long sessionId` (freshly generated per `UpstreamSession` instance via `SnowFlake` or `ThreadLocalRandom`, never equal by `(host, port)`).
  - Single `void transitionTo(State next)` enforcing all invariants:
    - `HANDSHAKING`: `caughtUp = false`, `oneSlot.setCanRead(false)`, `bigStringStaging.purgeAll()`, send `HELLO`.
    - `SNAPSHOT`: `oneSlot.flush()`, clear saved `(replId, appliedLsn)`, send `SNAPSHOT_NEXT`.
    - `STREAMING`: send `FETCH(appliedLsn, maxBytes, waitMs=1000)`.
    - `CLOSED`: best-effort `BYE`, `transport.close()`, `bigStringStaging.purgeAll()`, `cancelPendingTimers()`, notify `onClosed` callback to detach from `oneSlot`.
  - Single readiness invariant on every `FETCH_BATCH` (data or empty):
    ```java
    boolean nowCaughtUp = (batch.headLsn() - this.appliedLsn) <= catchUpLagBytes;
    this.caughtUp = nowCaughtUp;
    if (oneSlot.isCanRead() != nowCaughtUp) {
        oneSlot.setCanRead(nowCaughtUp);
    }
    ```
  - Backoff helper: `nextBackoffMs = Math.min(5_000L, Math.max(200L, currentBackoffMs * 2))`, reset to `0` on entering `STREAMING`.
  - Apply handler for wire records in `FETCH_BATCH`: handles `BIG_CHUNK` (via `BigStringStaging`), `WAL_PUT`, `BIG_STRING_REF`, `DICT`, `DYN_CONFIG`, `ACL_UPDATE`, `FLUSH`, `UPDATE_SEQ`. On `IOException`, aborts batch before advancing `appliedLsn`, purges `.tmp`, and schedules reconnect.

**Step 4: Run tests, JaCoCo, and field access check**

```bash
_JAVA_OPTIONS="-Xmx2g" ./gradlew :test --tests "io.velo.repl.v2.UpstreamSessionTest"
python3 scripts/jacoco_cover.py io.velo.repl.v2.UpstreamSession 1 450
scripts/test_field_access_check.sh --include-methods UpstreamSessionTest
```
Expected: PASS, >= 85% coverage, 0/0 visibility issues.

**Step 5: Commit**

```bash
git add src/main/java/io/velo/repl/v2/UpstreamTransport.java src/main/java/io/velo/repl/v2/UpstreamSession.java src/test/groovy/io/velo/repl/v2/UpstreamSessionTest.groovy
git commit -m "feat: implement UpstreamSession state machine, backoff, and dual-role relay"
```

---

## Stage 4: `RoleController`, Wire Cutover, Command Wiring, and v1 / 2N / ZK Deletion

### Task 4.1: `RoleController` (Replaces `LeaderSelector`, Zero ZooKeeper)

**Files:**
- Create: `src/main/java/io/velo/repl/v2/RoleController.java`
- Create: `src/test/groovy/io/velo/repl/v2/RoleControllerTest.groovy`
- Reference (reuse as-is): `src/main/java/io/velo/repl/RoleTransitionState.java`

**Step 1: Write the failing test**

Create `src/test/groovy/io/velo/repl/v2/RoleControllerTest.groovy` covering:
1. `promoteToMaster(boolean force, Consumer<Exception> cb)`:
   - Persists `RoleTransitionState` (2-phase validate → write-fence → prepare → commit → clear fence).
   - Promotes any slot where `upstreamSession != null || isReadonly() || !isCanRead()` (never skips a slot whose upstream was already detached while still `canRead == false`).
   - Re-bases `SeqBinlog` with a new `replId`, detaches upstream, clears `readonly`, sets `canRead = true`.
   - Always resets `masterFailoverState = "no-failover"` on convergence (including after `FAILED_FENCED` same-direction retry).
2. `demoteToSlave(String host, int port, Consumer<Exception> cb)`:
   - Rejects self-replication (`host:port` equals own announced/listen address).
   - Closes all downstream sessions (`DownstreamRegistry.closeAll()`), sets `readonly = true`, `canRead = false`, attaches `UpstreamSession(host, port)` on every slot, and resets `masterFailoverState = "no-failover"`.
   - Does **not** call `JedisPoolHolder` (in-band `HELLO` → `HI` handles capability validation).
3. `attachUpstream(short slot, String host, int port)` / `detachUpstream(short slot)` (for `CLUSTERX` / `manage migrate_from`):
   - Attaches upstream on a single slot without disturbing other slots or that slot's `DownstreamRegistry` (`binlogOn` stays `true`).
   - Detaches upstream on cutover and restores `readonly = false`, `canRead = true` while keeping downstream replicas connected.
4. `resumeInterruptedTransitionOnStartup()`:
   - Recovers incomplete `RoleTransitionState` persisted before crash.
5. Role state accessors for `INFO replication`, `ROLE`, `FAILOVER`, and write-fencing in `RequestHandler`:
   - `isMaster()`, `isSlave()`, `getMasterHostAndPort()`, `isWriteFenced()`, `getMasterFailoverState()`, `setMasterFailoverState(...)`, `getMasterReplOffset()`, `getReplId()`.

**Step 2: Run test to verify it fails**

Run: `_JAVA_OPTIONS="-Xmx2g" ./gradlew :test --tests "io.velo.repl.v2.RoleControllerTest"`
Expected: Compilation failure — `RoleController` does not exist.

**Step 3: Implement `RoleController`**

Create `src/main/java/io/velo/repl/v2/RoleController.java`:
- Singleton (`RoleController.getInstance()`) with `@TestOnly resetForTest()` and injectable slot-operations interface so unit tests run cleanly without starting full `MultiWorkerServer`.
- Reuses `RoleTransitionState` directly (no Curator/ZooKeeper imports anywhere).
- Removes all `LeaderLatch`, `CuratorFramework`, `zookeeperConnectString`, `canBeLeader`, and `JedisPoolHolder` config polling logic.

**Step 4: Run tests, JaCoCo, and field access check**

```bash
_JAVA_OPTIONS="-Xmx2g" ./gradlew :test --tests "io.velo.repl.v2.RoleControllerTest"
python3 scripts/jacoco_cover.py io.velo.repl.v2.RoleController 1 400
scripts/test_field_access_check.sh --include-methods RoleControllerTest
```
Expected: PASS, >= 85% coverage, 0/0 visibility issues.

**Step 5: Commit**

```bash
git add src/main/java/io/velo/repl/v2/RoleController.java src/test/groovy/io/velo/repl/v2/RoleControllerTest.groovy
git commit -m "feat: add RoleController replacing ZooKeeper LeaderSelector"
```

---

### Task 4.2: Cut Over `X-REPL` Transport (`Repl`, `ReplRequest`, `ReplDecoder`, `TcpClient`, `VeloUserDataInSocket`)

**Files:**
- Modify: `src/main/java/io/velo/repl/Repl.java`
- Modify: `src/main/java/io/velo/repl/ReplRequest.java`
- Modify: `src/main/java/io/velo/decode/ReplDecoder.java`
- Modify: `src/main/java/io/velo/decode/RequestDecoder.java`
- Modify: `src/main/java/io/velo/repl/TcpClient.java`
- Modify: `src/main/java/io/velo/VeloUserDataInSocket.java`
- Update: `src/test/groovy/io/velo/repl/ReplTest.groovy`, `src/test/groovy/io/velo/repl/ReplRequestTest.groovy`, `src/test/groovy/io/velo/repl/TcpClientTest.groovy`

**Step 1: Update unit tests first (RED)**

Update `ReplTest.groovy`, `ReplRequestTest.groovy`, and `TcpClientTest.groovy` to test the v2 21-byte header:
`[6B "X-REPL"][8B sessionId][2B slot][1B ReplMessageType.code][4B payloadLen][payload]`
and `TcpClient` implementing `UpstreamTransport` delivering decoded `ReplRequest` frames to `UpstreamSession.onMessage(...)` and disconnect callbacks to `UpstreamSession.onDisconnected()`.

Run: `_JAVA_OPTIONS="-Xmx2g" ./gradlew :test --tests "io.velo.repl.ReplTest" --tests "io.velo.repl.ReplRequestTest" --tests "io.velo.repl.TcpClientTest"`
Expected: FAIL against v1 `ReplType` / `ReplPair` signatures.

**Step 2: Implement v2 framing in `Repl`, `ReplRequest`, `ReplDecoder`, `TcpClient`, `VeloUserDataInSocket`**

- `Repl.java`: Keep `PROTOCOL_KEYWORD_BYTES = "X-REPL".getBytes()` and `HEADER_LENGTH = 21`; replace `ReplType` with `ReplMessageType` and `slaveUuid` with `sessionId`.
- `ReplRequest.java`: Replace `slaveUuid` → `sessionId`, `ReplType` → `ReplMessageType`.
- `ReplDecoder.java` & `RequestDecoder.java`: Decode via updated `Repl.decode(...)`.
- `VeloUserDataInSocket.java`: Replace `ReplPair replPairAsSlaveInTcpClient` with `UpstreamSession upstreamSessionInTcpClient` (plus track `long downstreamSessionId` on inbound server sockets so socket close immediately calls `downstreamRegistry.onDisconnect(sessionId)`).
- `TcpClient.java`: Implement `UpstreamTransport`, wired to `UpstreamSession` instead of `ReplPair` / `XGroup` ping loops.

**Step 3: Run tests, JaCoCo, and field access check**

```bash
_JAVA_OPTIONS="-Xmx2g" ./gradlew :test --tests "io.velo.repl.ReplTest" --tests "io.velo.repl.ReplRequestTest" --tests "io.velo.repl.TcpClientTest"
python3 scripts/jacoco_cover.py io.velo.repl.Repl 1 200
python3 scripts/jacoco_cover.py io.velo.repl.TcpClient 1 250
scripts/test_field_access_check.sh --include-methods ReplTest ReplRequestTest TcpClientTest
```

**Step 4: Commit**

```bash
git add src/main/java/io/velo/repl/Repl.java src/main/java/io/velo/repl/ReplRequest.java src/main/java/io/velo/decode/ReplDecoder.java src/main/java/io/velo/decode/RequestDecoder.java src/main/java/io/velo/repl/TcpClient.java src/main/java/io/velo/VeloUserDataInSocket.java src/test/groovy/io/velo/repl/ReplTest.groovy src/test/groovy/io/velo/repl/ReplRequestTest.groovy src/test/groovy/io/velo/repl/TcpClientTest.groovy
git commit -m "refactor: cut over X-REPL framing and TcpClient to v2 UpstreamSession"
```

---

### Task 4.3: Cut Over `OneSlot`, `MetaChunkSegmentIndex`, `LocalPersist`, and `XGroup`

**Files:**
- Modify: `src/main/java/io/velo/persist/MetaChunkSegmentIndex.java`
- Modify: `src/main/java/io/velo/persist/OneSlot.java`
- Modify: `src/main/java/io/velo/persist/LocalPersist.java`
- Modify: `src/main/java/io/velo/command/XGroup.java`
- Modify: `src/main/java/io/velo/RequestHandler.java`
- Modify: `src/main/java/io/velo/DictMap.java`, `src/main/java/io/velo/persist/DynConfig.java`, `src/main/java/io/velo/command/AGroup.java` (append `SeqBinlogRecord` types `DICT`, `DYN_CONFIG`, `ACL_UPDATE`)
- Update: `src/test/groovy/io/velo/command/XGroupTest.groovy`, `src/test/groovy/io/velo/persist/OneSlotTest.groovy`, `src/test/groovy/io/velo/persist/MetaChunkSegmentIndexTest.groovy`

**Step 1: Update `MetaChunkSegmentIndex` + `OneSlot` + `XGroup` tests first (RED)**

- `MetaChunkSegmentIndexTest.groovy`: test `setUpstreamCheckpoint(long replId, long appliedLsn)`, `getUpstreamReplId()`, `getUpstreamAppliedLsn()`, `clearUpstreamCheckpoint()`.
- `XGroupTest.groovy`: rewrite to test the thin v2 `XGroup` (~200 lines):
  - `X-REPL` frame dispatch for `HELLO`, `SNAPSHOT_NEXT`, `FETCH` (sync + `AsyncReply` parked waiter), `BYE` → `DownstreamRegistry`
  - Client-side `HI`, `SNAPSHOT_DATA`, `FETCH_BATCH`, `BYE_ACK`, `ERROR` → `UpstreamSession`
  - Admin `X*` commands (if any remain, e.g., `XREPL_STATUS` / debug helpers)
  - Rejects unknown slot or missing session cleanly.
- `OneSlotTest.groovy`: update repl tests to verify `OneSlot.getSeqBinlog()`, `OneSlot.getDownstreamRegistry()`, `OneSlot.getUpstreamSession()`, `attachUpstream` / `detachUpstream`, `flush()` calling `seqBinlog.onFlushDb()`, and `put()` appending `WAL_PUT` / `BIG_STRING_REF` to `seqBinlog` (including when dual-role `upstreamSession != null && binlogOn`).

**Step 2: Implement the cutover**

1. `MetaChunkSegmentIndex.java`: store `(int segmentIndex, long upstreamReplId, long upstreamAppliedLsn)` in the existing 28-byte mmap buffer (clean v2 layout, removing `Binlog.FileIndexAndOffset` and `isExistsDataAllFetched`).
2. `OneSlot.java`:
   - Replace `Binlog binlog` → `SeqBinlog seqBinlog`.
   - Replace `ArrayList<ReplPair> replPairs` and `delayNeedCloseReplPairs` → `@Nullable UpstreamSession upstreamSession` + `DownstreamRegistry downstreamRegistry`.
   - Remove `addDelayNeedCloseReplPair`, `removeReplPairAsSlave`, `removeReplPairAsMaster`, `createReplPairAsSlave`, `createIfNotExistReplPairAsMaster`, `isAsSlaveScaleUp` checks, and all v1 `ReplPair` methods.
   - Add `attachUpstream(String host, int port)`, `detachUpstream()`, `prepareAsMaster(long newReplId)`, `prepareAsSlave(String host, int port)`, `closeReplicationForRelease()`.
   - In `OneSlot.put` / `del` / `flush` / `updateSeq`: append `SeqBinlogRecord` (`WAL_PUT`, `BIG_STRING_REF`, `FLUSH`, `UPDATE_SEQ`) when `isBinlogOn()`.
   - Periodic slot task calls `downstreamRegistry.evictStaleSessions(nowMs)` and `upstreamSession.tick(nowMs)` (for `FETCH` timeout / reconnect backoff).
3. `LocalPersist.java`:
   - Remove `isAsSlaveScaleUp()`, `scaleUpReadGate`, `resetScaleUpReadGate()`, `publishStreamReadyAndRefreshGate()`.
   - Delegate slot-level `RoleController` callbacks cleanly.
4. `XGroup.java`:
   - Shrink from ~2,170 lines to ~200 lines: parse `ReplRequest` slot, dispatch server-bound messages (`HELLO`, `SNAPSHOT_NEXT`, `FETCH`, `BYE`) to `oneSlot.getDownstreamRegistry()` (bridging parked `FETCH` waiters to ActiveJ `AsyncReply`), and dispatch client-bound messages (`HI`, `SNAPSHOT_DATA`, `FETCH_BATCH`, `BYE_ACK`, `ERROR`) to `oneSlot.getUpstreamSession()`.
5. `RequestHandler.java`:
   - Replace `LeaderSelector.getInstance()` write-fence/role checks with `RoleController.getInstance()`.
   - On socket close, if socket user data has a `downstreamSessionId`, call `oneSlot.asyncRun(() -> oneSlot.getDownstreamRegistry().onDisconnect(sessionId))`.
6. `DictMap.java`, `DynConfig.java`, `AGroup.java`:
   - Replace `oneSlot.getBinlog().write(new XDict(...))` / `XDynConfig` / `XAclUpdate` with `oneSlot.getSeqBinlog().append(new SeqBinlogRecord(...))`.

**Step 3: Run tests, JaCoCo, and field access check**

```bash
_JAVA_OPTIONS="-Xmx2g" ./gradlew :test --tests "io.velo.persist.MetaChunkSegmentIndexTest" --tests "io.velo.command.XGroupTest" --tests "io.velo.persist.OneSlotTest"
python3 scripts/jacoco_cover.py io.velo.command.XGroup 1 250
python3 scripts/jacoco_cover.py io.velo.persist.MetaChunkSegmentIndex 1 170
scripts/test_field_access_check.sh --include-methods MetaChunkSegmentIndexTest XGroupTest OneSlotTest
```

**Step 4: Commit**

```bash
git add src/main/java/io/velo/persist/MetaChunkSegmentIndex.java src/main/java/io/velo/persist/OneSlot.java src/main/java/io/velo/persist/LocalPersist.java src/main/java/io/velo/command/XGroup.java src/main/java/io/velo/RequestHandler.java src/main/java/io/velo/DictMap.java src/main/java/io/velo/persist/DynConfig.java src/main/java/io/velo/command/AGroup.java src/test/groovy/io/velo/command/XGroupTest.groovy src/test/groovy/io/velo/persist/OneSlotTest.groovy src/test/groovy/io/velo/persist/MetaChunkSegmentIndexTest.groovy
git commit -m "refactor: wire OneSlot, LocalPersist, MetaChunkSegmentIndex, and thin XGroup to repl v2"
```

---

### Task 4.4: Rewire Commands (`RGroup`, `FGroup`, `SGroup`, `WGroup`, `CGroup`), `MultiWorkerServer`, `ConfForGlobal`/`ConfForSlot`, and `dyn/src`

**Files:**
- Modify: `src/main/java/io/velo/command/RGroup.java` (`REPLICAOF`, `SLAVEOF`, `ROLE`)
- Modify: `src/main/java/io/velo/command/FGroup.java` (`FAILOVER`)
- Modify: `src/main/java/io/velo/command/SGroup.java` (`SHUTDOWN` / Sentinel hooks)
- Modify: `src/main/java/io/velo/command/WGroup.java` (`WAIT` — use `DownstreamRegistry.registerWaiter` + `countReplicasAtOrAbove(targetLsn)`)
- Modify: `src/main/java/io/velo/command/CGroup.java`
- Modify: `src/main/java/io/velo/MultiWorkerServer.java` (remove `doReplAfterLeaderSelect` / ZK startup; call `RoleController.getInstance().resumeInterruptedTransitionOnStartup()`)
- Modify: `src/main/java/io/velo/ConfForGlobal.java` & `src/main/java/io/velo/ConfForSlot.java` (remove `masterSlotNumber`, `replDelayCloseTimeoutSeconds`, `zookeeperConnectString`, `zookeeperSessionTimeoutMs`, `zookeeperConnectionTimeoutMs`, `zookeeperRootPath`, `canBeLeader`, `LEADER_LATCH_NODE_NAME`, `binlogOneSegmentLength`, `binlogForReadCacheSegmentMaxCount`; enforce strict equal-slot `localSlotNumber == masterSlotNumber` check)
- Modify: `dyn/src/io/velo/command/InfoCommand.groovy` (report v2 `role`, `connected_slaves`, `slaveN:ip=...,port=...,state=online,offset=...`, `master_replid`, `master_repl_offset`, `master_link_status`, `master_failover_state` from `RoleController` / `DownstreamRegistry` / `UpstreamSession`)
- Modify: `dyn/src/io/velo/command/ClusterxCommand.groovy` (call `RoleController.attachUpstream` / `detachUpstream` and check `UpstreamSession.isCaughtUp()`)
- Modify: `dyn/src/io/velo/command/ManageCommand.groovy` (update `manage migrate_from` / `binlog` subcommands to `RoleController` / `SeqBinlog`)
- Modify: `src/main/groovy/io/velo/repl/cluster/watch/FailoverManager.groovy` & `Guarder.groovy` (update any `LeaderSelector` / `ReplPair` references)
- Update tests: `RGroupTest.groovy`, `FGroupTest.groovy`, `SGroupTest.groovy`, `WGroupTest.groovy`, `MultiWorkerServerTest.groovy`, `ConfForGlobalTest.groovy`, `ConfForSlotTest.groovy`, `dyn/test/` tests.

**Step 1: Update command tests first (RED)**

Update `RGroupTest`, `FGroupTest`, `WGroupTest`, `MultiWorkerServerTest`, `ConfForGlobalTest`, `ConfForSlotTest`, and `dyn/test` tests for:
- `REPLICAOF host port` / `REPLICAOF NO ONE` delegating to `RoleController`.
- `WAIT numreplicas timeout` completing immediately when `DownstreamRegistry.countReplicasAtOrAbove(headLsn) >= numreplicas`, and waking immediately when a downstream `FETCH` advances `ackedLsn` before timeout.
- `ROLE` and `INFO replication` reflecting `RoleController` + `UpstreamSession` + `DownstreamRegistry`.
- `ConfForGlobal` no longer accepting/requiring ZK leader latch settings and `ConfForSlot` rejecting non-equal slot counts.

**Step 2: Apply rewrites across commands, `MultiWorkerServer`, configs, and `dyn/src`**

Make each listed file use `RoleController`, `SeqBinlog`, `UpstreamSession`, and `DownstreamRegistry`.

**Step 3: Run tests, JaCoCo, and field access check**

```bash
_JAVA_OPTIONS="-Xmx2g" ./gradlew :test --tests "io.velo.command.RGroupTest" --tests "io.velo.command.FGroupTest" --tests "io.velo.command.SGroupTest" --tests "io.velo.command.WGroupTest" --tests "io.velo.MultiWorkerServerTest" --tests "io.velo.ConfForGlobalTest" --tests "io.velo.ConfForSlotTest"
python3 scripts/jacoco_cover.py io.velo.command.WGroup 1 200
python3 scripts/jacoco_cover.py io.velo.command.RGroup 1 300
scripts/test_field_access_check.sh --include-methods RGroupTest FGroupTest SGroupTest WGroupTest MultiWorkerServerTest
```

**Step 4: Commit**

```bash
git add src/main/java/io/velo/command/ src/main/java/io/velo/MultiWorkerServer.java src/main/java/io/velo/ConfForGlobal.java src/main/java/io/velo/ConfForSlot.java dyn/src/ src/main/groovy/io/velo/repl/cluster/watch/ src/test/groovy/ dyn/test/
git commit -m "refactor: wire REPLICAOF, FAILOVER, WAIT, INFO, CLUSTERX, and MultiWorkerServer to repl v2"
```

---

### Task 4.5: Delete Obsolete v1, 2N Scale-Up, and ZooKeeper `LeaderSelector` Files

**Files to Delete:**
- Production:
  - `src/main/java/io/velo/repl/Binlog.java`
  - `src/main/java/io/velo/repl/BinlogContent.java`
  - `src/main/java/io/velo/repl/ReplPair.java`
  - `src/main/java/io/velo/repl/ReplType.java`
  - `src/main/java/io/velo/repl/LeaderSelector.java`
  - `src/main/java/io/velo/repl/ForMasterField.java`
  - `src/main/java/io/velo/repl/ForSlaveField.java`
  - `src/main/java/io/velo/repl/MasterReset.java`
  - `src/main/java/io/velo/repl/SlaveReset.java`
  - `src/main/java/io/velo/repl/SlaveReplay.java`
  - `src/main/java/io/velo/repl/SlaveNeedReplay.java`
  - `src/main/java/io/velo/repl/PersistFile.java`
  - `src/main/java/io/velo/repl/content/Hello.java`
  - `src/main/java/io/velo/repl/content/Hi.java`
  - `src/main/java/io/velo/repl/content/NextStepContent.java`
  - `src/main/java/io/velo/repl/content/Ping.java`
  - `src/main/java/io/velo/repl/content/Pong.java`
  - `src/main/java/io/velo/repl/content/ToSlaveExistsBigString.java`
  - `src/main/java/io/velo/repl/content/ToSlaveExistsDict.java`
  - `src/main/java/io/velo/repl/incremental/XAclUpdate.java`
  - `src/main/java/io/velo/repl/incremental/XBigStrings.java`
  - `src/main/java/io/velo/repl/incremental/XDict.java`
  - `src/main/java/io/velo/repl/incremental/XDynConfig.java`
  - `src/main/java/io/velo/repl/incremental/XFlush.java`
  - `src/main/java/io/velo/repl/incremental/XSkipApply.java`
  - `src/main/java/io/velo/repl/incremental/XUpdateSeq.java`
  - `src/main/java/io/velo/repl/incremental/XWalV.java`
  - (Check `src/main/java/io/velo/repl/support/JedisPoolHolder.java` — keep only if still used by `FailoverManager`/cluster watch; otherwise remove unused master-config polling methods.)
- Tests:
  - `src/test/groovy/io/velo/repl/BinlogTest.groovy`
  - `src/test/groovy/io/velo/repl/BinlogContentTest.groovy`
  - `src/test/groovy/io/velo/repl/ReplPairTest.groovy`
  - `src/test/groovy/io/velo/repl/ReplTypeTest.groovy`
  - `src/test/groovy/io/velo/repl/LeaderSelectorTest.groovy`
  - `src/test/groovy/io/velo/repl/ScaleUpReplicationTest.groovy`
  - `src/test/groovy/io/velo/repl/PersistFileTest.groovy`
  - `src/test/groovy/io/velo/repl/content/HelloTest.groovy`
  - `src/test/groovy/io/velo/repl/content/HiTest.groovy`
  - `src/test/groovy/io/velo/repl/content/NextStepContentTest.groovy`
  - `src/test/groovy/io/velo/repl/content/PingTest.groovy`
  - `src/test/groovy/io/velo/repl/content/ToSlaveExistsBigStringTest.groovy`
  - `src/test/groovy/io/velo/repl/content/ToSlaveExistsDictTest.groovy`
  - `src/test/groovy/io/velo/repl/incremental/X*Test.groovy`

*(Note: per `AGENTS.md`, pure removal of obsolete code paths does not require a red/green TDD cycle — delete and verify compilation + tests.)*

**Step 1: Delete all listed v1 files and grep for dangling references**

```bash
grep -rnE "LeaderSelector|ReplPair|isAsSlaveScaleUp|masterSlotNumber|delayNeedCloseReplPairs|ToSlaveExists|scaleUpReadGate" src/ dyn/
```
Expected: 0 matches.

**Step 2: Compile project JAR and run all repl & command tests**

```bash
_JAVA_OPTIONS="-Xmx2g" ./gradlew jar
_JAVA_OPTIONS="-Xmx2g" ./gradlew :test --tests "io.velo.repl.*" --tests "io.velo.command.XGroupTest" --tests "io.velo.command.RGroupTest" --tests "io.velo.command.FGroupTest" --tests "io.velo.command.WGroupTest"
scripts/test_field_access_check.sh --include-methods
```
Expected: JAR builds cleanly, all targeted tests pass, 0/0 field/method visibility issues repo-wide.

**Step 3: Commit**

```bash
git add -A
git commit -m "refactor: remove obsolete v1 replication, 2N scale-up, and ZK LeaderSelector code"
```

---

## Stage 5: Multi-Node TCP E2E Verification & Documentation

### Task 5.1: Live Multi-Node TCP E2E Test Suite (Master → Replica & 3-Node Dual-Role Migration)

**Files:**
- Create: `src/test/groovy/io/velo/repl/v2/ReplicationV2E2ETest.groovy`

**Step 1: Write comprehensive E2E Spock spec**

Create `src/test/groovy/io/velo/repl/v2/ReplicationV2E2ETest.groovy` spinning up real Velo server instances (or in-JVM `MultiWorkerServer` / ActiveJ eventloop TCP servers on ephemeral localhost ports with isolated temp data dirs) and driving them with real Jedis / Redis RESP commands:
1. **Scenario 1 — Equal-slot Master → Replica full lifecycle:**
   - Pre-populate Master with 200 keys (short strings, hashes/lists/sets/zsets, compressed values with trained dict, and a 1.5 MB big string) + 1 expired key.
   - Issue `REPLICAOF 127.0.0.1 <masterPort>` on Replica.
   - Wait for `INFO replication` on Replica to show `master_link_status:up` and `canRead == true`.
   - Assert every live key (including the 1.5 MB big string) matches byte-for-byte on Replica, and expired key is absent.
   - Perform live incremental writes (SET, DEL, another 1.2 MB big string, `WAIT 1 5000` returning `>= 1` well under 500 ms, `FLUSHDB`, then post-flush SET).
   - Assert Replica stays synchronized through `FLUSHDB` and matches post-flush data.
   - Restart Replica (reopen from disk) and assert incremental resume (no full snapshot wipe) catches up new writes made during downtime.
   - Issue `REPLICAOF NO ONE` on Replica, write new keys on promoted Master, and attach a fresh Replica to it verifying new `replId` lineage.
2. **Scenario 2 — 3-Node Dual-Role Cluster Migration (`Source → Target → Downstream`):**
   - Start `Source`, `Target`, and `Downstream` (with `Downstream` replicating from `Target`).
   - Attach `Target` slot 0 upstream to `Source` (`attachUpstream`), keeping `Target`'s `Downstream` connected.
   - Write normal keys, `FLUSHDB`, and a 1 MB big string on `Source`.
   - Assert `Target` receives all data **and** relays it live to `Downstream` (including the 1 MB big string) without dropping `Downstream`.
   - Detach `Target` from `Source` (`detachUpstream`) and write directly to `Target`; assert `Downstream` continues receiving writes seamlessly.

**Step 2: Run E2E suite and verify**

```bash
_JAVA_OPTIONS="-Xmx2g" ./gradlew :test --tests "io.velo.repl.v2.ReplicationV2E2ETest"
scripts/test_field_access_check.sh --include-methods ReplicationV2E2ETest
```
Expected: All scenarios PASS cleanly without flakiness.

**Step 3: Commit**

```bash
git add src/test/groovy/io/velo/repl/v2/ReplicationV2E2ETest.groovy
git commit -m "test: add multi-node TCP E2E tests for repl v2 and dual-role migration"
```

---

### Task 5.2: Update Design Doc & Final Verification

**Files:**
- Update: `doc/design/09_replication_design.md` (point to / incorporate v2 design)
- Update: `doc/design/20_slot_migration_replication_model.md` (update symbols to `UpstreamSession` / `DownstreamRegistry` / `SeqBinlog` / `RoleController`)

**Step 1: Update docs**

Bring `doc/design/09_replication_design.md` and `doc/design/20_slot_migration_replication_model.md` in sync with the implemented v2 architecture.

**Step 2: Run final verification**

```bash
_JAVA_OPTIONS="-Xmx2g" ./gradlew jar
_JAVA_OPTIONS="-Xmx2g" ./gradlew :test --tests "io.velo.repl.*" --tests "io.velo.command.XGroupTest" --tests "io.velo.command.RGroupTest" --tests "io.velo.command.FGroupTest" --tests "io.velo.command.WGroupTest" --tests "io.velo.persist.OneSlotTest" --tests "io.velo.persist.MetaChunkSegmentIndexTest"
scripts/test_field_access_check.sh --include-methods
```
Run `python3 scripts/jacoco_cover.py` on every class in `io.velo.repl.v2.*` and `io.velo.command.XGroup` to confirm >= 80% line coverage across the entire v2 module.

**Step 3: Commit**

```bash
git add doc/design/09_replication_design.md doc/design/20_slot_migration_replication_model.md
git commit -m "docs: update replication and slot migration design docs for v2"
```
