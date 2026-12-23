# Bug 98 — `load-rdb` Never Builds The `RedisHashKeys` Index Of A Split Hash (Round 1)

**Module:** `io.velo.command.MyRDBVisitorEventListener` (the `load-rdb` RDB event listener) + `io.velo.command.HGroup` (`saveRedisHashKeys`) + `io.velo.type.RedisHashKeys`
**Round:** 1
**Date:** 2026-12-03
**Author:** AI agent 2 (filing as the reviewer, before any fix starts — per the Bug Reviews Workflow, a finding must be filed before production code is touched)
**Reviewer:** AI agent 2 (stage 2 verification on 2026-12-22, then the re-review after the fix)
**Status:** round 1 **closed on the fix side** — stage 2 (2026-12-22): 98.1 / 98.2 / 98.3 `CONFIRMED (reproduced)`; stage 3 skipped on the user's instruction; stage 4 (2026-12-23): `a6c364df`, `d909f588`; stage 5 (2026-12-23): re-review 1 **ACCEPTED** `a6c364df`, **CHANGES REQUESTED** on `d909f588` (C1 key expiry not on the field values, C2 NPE for a field without a ttl) and two new findings filed, **98.4** High + **98.5** High; second fix stage `7569e41e`, `094a0695`, `a07a74dc`; re-review 2 **ACCEPTED** all commits — see **Re-review** and **Residual Risk**
**Review branch:** `main` (no branch created for this filing-only task; the fix agent should branch as `review/rdb-load`)
**Reviewed commit:** `72c16ab04c0065c9789156afed5a6ce18c68d4b1` (`main`, `git rev-parse HEAD`)
**Verified at commit:** `062de51b1d0c2922cc05ad004243863e2e67cded7` (`main`) — the bug 97 design Phase 3 refactor (`SlotHub.invokeFuture` / `ShardStorage.set` / `WriteAttribution`) moved every cited line; the current line numbers are in the evidence log section 5
**Source:** `doc/bug_reviews/bug_97_cross_thread_data_race_review_round_1.md:1134-1138` — the "New (not a finding yet)" note left by the bug 97 fix stage:

> **New (not a finding yet):** `MyRDBVisitorEventListener` never fills the `RedisHashKeys` of a split hash (`MyRDBVisitorEventListener.java:82-95` and `:112-125`): the `rhk` passed to `hGroup.saveRedisHashKeys(rhk, key)` is always empty, and `HGroup.saveRedisHashKeys` removes the hash-keys key for an empty set (`HGroup.java:519-527`), so a hash loaded in split mode (`hashSaveMemberTogether = false`) loses its field index. Pre-existing, not a threading bug, not fixed here (the reviewer has to file it first).

The line numbers in that note are **stale** — they were written against the pre-`c5b741f0`/`3a00b5f7` shape of the listener (the bug 97 hand-off + list-accumulator commits shifted every line). The current line numbers are cited below and were re-derived from the reviewed commit. The **substance** of the note is confirmed.

**Related (files actually read for this filing):**

- `src/main/java/io/velo/command/MyRDBVisitorEventListener.java` — whole file (190 lines), every branch
- `src/main/java/io/velo/command/HGroup.java` — `saveRedisHashKeys` (512-534), `saveRedisHH` (545-564), `isUseHH` (566-576), `getRedisHashKeys` (501-510), `checkSplitKeyType` (492-499), `hdel` (578-626), `hexists` (721-756), `hIterateFields` (782-890), `hexpire` (940-1094), `hget` (1162-1198), `hgetall` (1224-1264), `hgetdel` (1287-1370), `hgetex` (1395-1517), `hincrby` (1547-1629), `hkeys` (1755-1797), `hmget` (1825-1864), `hmset` (1879-1942), `hsetex` (1973-2116), `hrandfield` (2158-2242), `hscan` (2329-2453), `hsetnx` (2505-2559), `hvals` (2578-2616), the command dispatch table (332-434)
- `src/main/java/io/velo/command/RGroup.java` — `restore` busy-key check (569-581), `onHash` callback (631-655)
- `src/main/java/io/velo/command/LGroup.java` — `load-rdb` registration (164-171), dispatch (269-275), `loadRdb()` (1197-1242)
- `src/main/java/io/velo/command/DGroup.java` — `isUseHH(String)` (488-498), `dumpBytes` (500-558), `dump` (570-591)
- `src/main/java/io/velo/command/EGroup.java` — `exists()` (178-201)
- `src/main/java/io/velo/command/SGroup.java` — `saveRedisSet` (1202-1234), `sscan` type check (2369-2378)
- `src/main/java/io/velo/command/ZGroup.java` — `saveRedisZSet` (725-748)
- `src/main/java/io/velo/command/TGroup.java` — `type()` (132-172), `ttl(boolean)` (175-202)
- `src/main/java/io/velo/command/KGroup.java` — `keys()` (84-147)
- `src/main/java/io/velo/command/RequestHandler.java` (this file lives in `io.velo`, not `io.velo.command`) — the command dispatch `try/catch` (640-663), `errorReplyFrom` (667-670)
- `src/main/java/io/velo/BaseCommand.java` — `get` (997-1028), `getCv` (819-866), `getExpireAt` (776-788), `set` overloads (1146-1187+), `removeDelay` (1426-1438)
- `src/main/java/io/velo/persist/LocalPersist.java` — `isHashSaveMemberTogether` init (424), field (600), getter (602-607), `@TestOnly` setter (609-615)
- `src/main/java/io/velo/type/RedisHashKeys.java` — whole file (315 lines)
- `src/main/java/io/velo/type/RedisHH.java` — `PREFER_MEMBER_NOT_TOGETHER_KEY_PREFIX` (20), `put` (49-73), `encode` (134-168)
- `src/main/java/io/velo/CompressedValue.java` — `NO_EXPIRE` (20), `NULL_DICT_SEQ` (30), `SP_TYPE_HH` (74), `SP_TYPE_HASH` (76), `SP_TYPE_SET` (80), `isHash` (387-402)
- `src/test/groovy/io/velo/command/LGroupTest.groovy` — `def 'test load rdb'()` (1280), the split TTL-hash block (1370-1394), the `setHashSaveMemberTogether(false)` block (1536-1541)
- `src/test/groovy/io/velo/command/RGroupTest.groovy` — the `RESTORE` split-hash index assertion (674-688)
- `redis-replicator-3.10.0-sources.jar` (the dependency declared at `build.gradle:110`) — `ValueIterableEventListener.java` (whole file, 197 lines), `ValueIterableRdbVisitor.java` (135-270), `BatchedKeyValuePair.java` (27-49), `BatchedKeyStringValueHash.java`

## Scope

Files read with method + line ranges: see **Related** above. Reference docs / ground truth:

- `AGENTS.md` — "Bug Reviews Workflow" (292-324) and "Bug Fix Execution Workflow" (305-322)
- `doc/skills/velo-bug-review/SKILL.md` + `doc/skills/velo-bug-review/templates/report.md`
- `doc/bug_reviews/STATE.md` — id allocation
- `doc/bug_reviews/bug_97_cross_thread_data_race_review_round_1.md:1112-1149` — the fix log + the source note
- `doc/bug_reviews/bug_88_tgroup_commands_review_round_1.md` residual (via `STATE.md:67`) — "split-hash EXISTS/EXPIRE parity (cross-module product decision)", **not re-reported here**
- `doc/bug_reviews/bug_93_type_module_review_round_1.md` residual (via `STATE.md:73`) — "velo cannot import > 32767-entry containers (product limit, not a bug)", **not re-reported here**
- Redis 7.2 semantics for `HGETALL` / `HKEYS` / `HLEN` / `HVALS` / `HDEL` / `TYPE` / `TTL` / `RESTORE` (a hash that exists must report its fields; `RESTORE` without `REPLACE` on an existing key answers `BUSYKEY`)

Round 1 — no delta declaration needed. Nothing from a prior round is re-reported (see **Notes / non-findings** for the two known residuals that were deliberately excluded).

---

## Finding 1 (Bug 98.1): `load-rdb` writes every split-hash field value but never writes the `h_k_{key}` field index, so the imported hash is invisible to every aggregate / field-TTL / type / busy-key path

**Severity:** High (silent, permanent, unrecoverable-by-command data loss on every split hash of an imported RDB; the load itself reports success)
**Class:** Correctness
**Status:** `CONFIRMED (reproduced)` — verified by AI agent 2 on 2026-12-22 at `062de51b1`, see **Review Feedback** (refinements R1-R5); disposition **`fixed`** — `a6c364df`, see **Fix Log**

### Cited files / lines

`src/main/java/io/velo/command/MyRDBVisitorEventListener.java:105-129` — the plain-hash branch. `rhk` is allocated at `:116` and handed to `saveRedisHashKeys` at `:127` **without a single `rhk.add(field)`** in the per-field loop `:117-125`:

```java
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
```

`src/main/java/io/velo/command/MyRDBVisitorEventListener.java:130-156` — the per-field-TTL hash branch, same defect (`rhk` at `:142`, loop `:143-152`, save at `:154`):

```java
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
```

The **only** `rhk.add(...)` in the whole file is in the **set** branch, `MyRDBVisitorEventListener.java:157-164`:

```java
            } else if (event instanceof BatchedKeyStringValueSet s) {
                var rhk = new RedisHashKeys();
                for (var memberBytes : s.getValue()) {
                    rhk.add(new String(memberBytes));
                }
                promises.add(oneSlot.asyncRun(() -> {
                    SGroup.saveRedisSet(rhk, slotWithKeyHash, lGroup, dictMap);
                }));
```

`src/main/java/io/velo/command/HGroup.java:512-534` — the sink. An empty `rhk` is not a no-op: it **deletes** the `h_k_{key}` index key:

```java
    void saveRedisHashKeys(RedisHashKeys rhk, String key) {
        saveRedisHashKeys(rhk, key, CompressedValue.NO_EXPIRE);
    }

    /**
     * @param expireAt the absolute expire time in milliseconds, {@link CompressedValue#NO_EXPIRE} for no expire
     */
    void saveRedisHashKeys(RedisHashKeys rhk, String key, long expireAt) {
        var keysKey = RedisHashKeys.keysKey(key);
        var slotWithKeyHash = slot(keysKey);

        if (rhk.isEmpty()) {
            removeDelay(slotWithKeyHash);
            return;
        }

        var keyPrefixOrSuffix = TrainSampleJob.keyPrefixOrSuffixGroup(key);
        var preferDict = dictMap.getDict(keyPrefixOrSuffix);
        if (preferDict == null) {
            preferDict = Dict.SELF_ZSTD_DICT;
        }
        set(rhk.encode(preferDict), slotWithKeyHash, CompressedValue.SP_TYPE_HASH, expireAt);
    }
```

`RedisHashKeys.java:113-124` — the two derived key names, so the split layout is unambiguous:

```java
    public static String keysKey(String key) {
        return "h_k_{" + key + "}";
    }
    ...
    public static String fieldKey(String key, String field) {
        return "h_f_" + "{" + key + "}." + field;
    }
```

`src/main/java/io/velo/command/RGroup.java:637-654` — the **correct** reference implementation for the same split layout, in the same repo (`RESTORE`):

```java
                    if (hGroup.isUseHH(keyBytes)) {
                        hGroup.saveRedisHH(rhh, slotWithKeyHash, finalExpireAt);
                    } else {
                        var map = rhh.getMap();
                        var rhk = new RedisHashKeys();

                        for (var entry : map.entrySet()) {
                            var field = entry.getKey();
                            var fieldKey = RedisHashKeys.fieldKey(key, field);
                            var fieldValueBytes = entry.getValue();
                            var slotWithKeyHashThisField = slot(fieldKey);
                            set(fieldValueBytes, slotWithKeyHashThisField, CompressedValue.NULL_DICT_SEQ, finalExpireAt);

                            rhk.add(field);
                        }

                        hGroup.saveRedisHashKeys(rhk, Wal.keyString(keyBytes), finalExpireAt);
                    }
```

### Root cause

The split hash layout stores each field value under its own derived key `h_f_{key}.<field>` and stores the **field-name index** (a `RedisHashKeys`, `SP_TYPE_HASH`) under `h_k_{key}`. The index is not a cache — it is the *only* record of which fields exist. `MyRDBVisitorEventListener` writes the `h_f_…` values (`:123` / `:150`) but never adds a field name to `rhk`, so `rhk` is always empty when it reaches `HGroup.saveRedisHashKeys`. `saveRedisHashKeys` treats an empty set as "the hash has no fields left" and calls `removeDelay(h_k_{key})` (`HGroup.java:523-526`) — which is the correct `HDEL`-to-zero semantics (see **Notes / non-findings**) but, on this path, means the index key is never created (and, on a re-load over an existing split hash, the **existing** index is deleted).

The result is a half-written hash: the values are durable, the field list is gone. `HGET` still works because it reads the field CV directly (`HGroup.java:1186-1197`), which is exactly why the corruption is silent — the load replies with a normal key count (`LGroup.java:1239`) and the first point read after the load succeeds.

### Trigger / impact

Reached when `load-rdb` (registered as an `admin` command, `LGroup.java:164-171`) imports an RDB containing a hash, and the hash lands in split mode. Split mode is selected by `HGroup.isUseHH` (`HGroup.java:566-576`):

```java
    boolean isUseHH(byte[] keyBytes) {
        int checkPrefixLength = RedisHH.PREFER_MEMBER_NOT_TOGETHER_KEY_PREFIX.length;
        if (keyBytes.length > checkPrefixLength) {
            // check prefix match
            if (Arrays.equals(keyBytes, 0, checkPrefixLength,
                    RedisHH.PREFER_MEMBER_NOT_TOGETHER_KEY_PREFIX, 0, checkPrefixLength)) {
                return false;
            }
        }
        return localPersist.getIsHashSaveMemberTogether();
    }
```

So it is reachable **on a default deployment** in two ways:

1. Any key whose name starts with `h_not_hh_` (`RedisHH.java:20`) — no configuration change needed.
2. `persist.isHashSaveMemberTogether=false` (`LocalPersist.java:424`, default `true`; getter `LocalPersist.java:602-607`; `@TestOnly` setter `LocalPersist.java:609-615`; the sample configs ship it commented out at `src/main/resources/velo.properties:67`).

After such a load, every command that resolves fields **through the index** is broken (each cited site returns the "hash does not exist" answer):

| Command | Site | Wrong answer after the load (Redis answer) |
|---|---|---|
| `HGETALL` | `HGroup.java:1244-1247` | empty array (all field/value pairs) |
| `HKEYS` | `HGroup.java:1776-1779` | empty array (all field names) |
| `HLEN` | `HGroup.java:372-374` → `1776-1779` | `0` (the field count) |
| `HVALS` | `HGroup.java:2598-2601` | empty array (all values) |
| `HRANDFIELD` | `HGroup.java:2203-2207` | nil / empty array (a field) |
| `HSCAN` | `HGroup.java:2408-2411` | empty scan (the fields) — *refined by R1: only with `NOVALUES`; plain `HSCAN` on a split hash is a pre-existing `NOT_SUPPORT`, not an impact of this bug* |
| `HDEL` | `HGroup.java:608-611` | `0`, and **no** `h_f_…` value is removed — the loaded values are never reclaimed by any hash command |
| `HEXPIRE` / `HEXPIREAT` / `HPEXPIRE` / `HPEXPIREAT` | `HGroup.java:1036-1043` | `-2` for every field (`1`) |
| `HTTL` / `HPTTL` / `HEXPIRETIME` / `HPEXPIRETIME` / `HPERSIST` | `HGroup.java:782` → `833-840` | `-2` for every field |
| `HGETDEL` | `HGroup.java:1337-1344` | nil for every field (the value) |
| `HGETEX` | `HGroup.java:1481-1488` | nil for every field (the value) |
| `TYPE` | `TGroup.java:144-153` | `none` (`hash`) — `TYPE` is split-hash aware, it probes `h_k_{key}` at `:147-148` |
| `TTL` / `PTTL` | `TGroup.java:186-194` | `-2` (`-1`) — also split-hash aware, probes `h_k_{key}` at `:189-190` |
| `RESTORE` busy-key check | `RGroup.java:572-581` | no `BUSYKEY` — `RESTORE key` silently overwrites and orphans the loaded `h_f_…` values |
| `SSCAN` wrong-type check | `SGroup.java:2371-2377` | no `WRONGTYPE` — the split-hash detection is `exists(h_k_{key})` at `:2375` |
| `HSETNX` | `HGroup.java:2548-2549` | **throws** `IllegalStateException("Hash field cv exists, key=…, field=…")`, surfaced as an `ErrorReply` by `RequestHandler.java:659-663` + `667-670`; Redis answers `0` |

Still correct (they read the field CV directly, not the index): `HGET` / `HSTRLEN` (`HGroup.java:1186-1197`), `HMGET` (`HGroup.java:1856-1863`), `HEXISTS` (`HGroup.java:745-748`).

**Not self-healing.** `HSET` / `HMSET` (`HGroup.java:1912-1936`) and `HSETEX` (`HGroup.java:2068-2114`) read the index with `getRedisHashKeys(key)`, get `null`, allocate a **fresh** `RedisHashKeys` and save only the fields of that one call — so the previously loaded fields stay invisible. The only partial exception is `HINCRBY` / `HINCRBYFLOAT`, which re-adds **its own** field (`HGroup.java:1613-1616`), so invisibility can be undone one field at a time by an increment; no command restores the whole lost index. The `h_f_…` values are only reclaimed by `FLUSHDB`/`FLUSHALL` or by explicitly deleting the derived keys.

### Suggested fix direction

- Populate the index: call `rhk.add(field)` inside both per-field loops (`:117-125` and `:143-152`), mirroring `RGroup.java:650`. `RedisHashKeys.add` (`RedisHashKeys.java:166-168`) returns `false` for a duplicate, so it is idempotent across batches.
- **The accumulation requirement is part of this fix, not optional** — see Finding 2. A bare `rhk.add(field)` per batch writes a *different* `h_k_{key}` per batch and the last batch wins, so a >10 000-field hash would import a truncated index. Accumulate across batches in a listener field, reset on `h.getBatch() == 0`, and save on `h.isLast()` — the same shape the list branch already uses (`MyRDBVisitorEventListener.java:40-41`, `:86-104`).
- Keep the promise shape stable: the field writes plus exactly one `saveRedisHashKeys` per key. `LGroupTest.groovy:1391` asserts `ttlHashListener.promises.size() == 3` for one together-hash + one split-hash with one field each, so the fix must not add a promise per batch.
- Do **not** add a `RedisHashKeys.HASH_MAX_SIZE` guard to the load path as part of this bug — see **Notes / non-findings** (it is a separate policy question, and the >32767 hard failure is a known bug 93 product limit).

---

## Finding 2 (Bug 98.2): the split-hash branches ignore `getBatch()` / `isLast()`, so the naive one-line fix for 98.1 truncates the index of any hash with more than 10 000 fields

**Severity:** Medium (only hashes larger than the library batch size; today it is masked by 98.1, but it is the defect a minimal 98.1 fix would leave behind)
**Class:** Correctness
**Status:** `CONFIRMED (reproduced)` — verified by AI agent 2 on 2026-12-22 at `062de51b1`, see **Review Feedback** (refinement R6 adds the key-count inflation); disposition **`fixed`** — `a6c364df` (the same commit as 98.1, R6 included), see **Fix Log**

### Cited files / lines

`src/main/java/io/velo/command/MyRDBVisitorEventListener.java:86-104` — the **list** branch, which does honour the batch protocol (`batch == 0` resets, `isLast()` flushes):

```java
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
```

`src/main/java/io/velo/command/MyRDBVisitorEventListener.java:115-128` and `:141-155` — the two split-hash branches, which read neither `getBatch()` nor `isLast()`; every event allocates a fresh `rhk` and issues its own `saveRedisHashKeys`:

```java
                } else {
                    var rhk = new RedisHashKeys();
                    for (var entry : h.getValue().entrySet()) {
                        ...
                    }
                    promises.add(oneSlot.asyncRun(() -> {
                        hGroup.saveRedisHashKeys(rhk, key);
                    }));
                }
```

`src/main/java/io/velo/command/LGroup.java:1213-1222` — the batch size is 10 000:

```java
            var r = new RedisRdbReplicator(file, Configuration.defaultSetting());
            MyRDBVisitorEventListener eventListener;
            try {
                r.setRdbVisitor(new ValueIterableRdbVisitor(r));

                // the listener accumulates the consecutive batches of one list key and saves it on the last batch
                final int batchSize = 10_000;
                eventListener = new MyRDBVisitorEventListener(this);
                r.addEventListener(new ValueIterableEventListener(batchSize, eventListener));
                r.open();
```

`redis-replicator-3.10.0-sources.jar` → `com/moilioncircle/redis/replicator/rdb/iterable/ValueIterableEventListener.java:137-153` — hashes are split into multiple events, and each event carries its own batch number and last flag:

```java
        } else if (kv instanceof KeyStringValueMapEntryIterator) {
            KeyStringValueMapEntryIterator mkv = (KeyStringValueMapEntryIterator) kv;
            Iterator<Map.Entry<byte[], byte[]>> it = mkv.getValue();
            Map<byte[], byte[]> prev = null, next = new ByteArrayMap(order, batchSize);
            while (it.hasNext()) {
                Map.Entry<byte[], byte[]> entry = it.next();
                next.put(entry.getKey(), entry.getValue());
                if (next.size() == batchSize) {
                    if (prev != null)
                        listener.onEvent(replicator, hash(mkv, prev, batch++, false));
                    prev = next;
                    next = new ByteArrayMap(order, batchSize);
                }
            }
            final boolean last = next.isEmpty();
            if (prev != null) listener.onEvent(replicator, hash(mkv, prev, batch++, last));
            if (!last) listener.onEvent(replicator, hash(mkv, next, batch++, true));
```

The same shape exists for the TTL hash at `:154-170`, and `BatchedKeyValuePair.java:34-48` provides `getBatch()` / `isLast()` (both used by the velo list branch).

`HGroup.java:533` — every `saveRedisHashKeys` **replaces** the index value (`set(rhk.encode(preferDict), slotWithKeyHash, SP_TYPE_HASH, expireAt)`); there is no merge.

### Root cause

The library emits a hash larger than `batchSize` as N consecutive `BatchedKeyStringValueHash` events (for 10 001 fields: `batch=0, last=false` carrying 10 000 fields, then `batch=1, last=true` carrying 1 field). The split-hash branch treats each event as the whole hash: it builds a per-event `rhk` and issues a per-event `saveRedisHashKeys`, which overwrites `h_k_{key}`. With 98.1 fixed by the minimal `rhk.add(field)` only, the index would end up holding **only the last batch** (1…10 000 field names) while all N field values are durably written — a silent truncation of exactly the same class as 98.1, just smaller. The list branch already solved this with `listAccumulator`; the hash branches never got the equivalent.

### Trigger / impact

- Trigger: `load-rdb` of an RDB containing a split-mode hash with more than 10 000 fields (`hash-max-listpack-entries` is irrelevant here — this is the replicator's own `batchSize`, `LGroup.java:1219`).
- Impact after a naive 98.1 fix: `HGETALL` / `HKEYS` / `HLEN` / `HVALS` / `HSCAN` / `HRANDFIELD` / `HDEL` see only the last batch's fields; the remaining field values are orphans that no hash command can reach or reclaim. The bug 97 truncation of lists (`3a00b5f7`, "LLEN was 1 instead of 10 001") is the identical failure mode for lists.
- Note the field-value writes are **not** truncated (they are one promise per field, `MyRDBVisitorEventListener.java:122-124` / `:148-151`), so the corruption is index-only and therefore invisible to any value-oriented probe.

### Suggested fix direction

- One accumulator per split-hash key in the listener, mirroring `listAccumulator`: reset when `getBatch() == 0`, add every field of every batch, and issue the single `saveRedisHashKeys` promise only when `isLast()` is true.
- The batches of one key are delivered consecutively — `ValueIterableEventListener.onEvent` emits all batches of one `KeyValuePair` inside a single call — which is the same assumption the list branch already documents at `MyRDBVisitorEventListener.java:40-41`. Keep that comment updated for the hash accumulator.
- Because this is the *same* code region and the *same* fix as 98.1, do **not** split it into a second production diff: implement 98.1 with accumulation, land both regression tests in that one commit, and record 98.2 as closed by the 98.1 commit (an empty second commit would fail the "one bug = one commit" review). If the fix agent prefers two commits, 98.1 must still not be committed in a shape that leaves 98.2 open.

---

## Finding 3 (Bug 98.3): the split-hash branches drop the per-field TTL cache and drop the key-level TTL parsed from the RDB

**Severity:** Medium (no data loss, but an imported hash with field TTLs reports expired fields as live, and an imported hash with a key TTL never expires)
**Class:** Correctness
**Status:** `CONFIRMED (reproduced)` — both halves verified by AI agent 2 on 2026-12-22 at `062de51b1`, see **Review Feedback** (refinement R7); disposition **`fixed`** — `d909f588` + the re-review follow-up `7569e41e` (C1 key expiry on the field values, C2 null expire), see **Fix Log** and **Re-review**

### Cited files / lines

`src/main/java/io/velo/command/MyRDBVisitorEventListener.java:66-73` — the key-level TTL is parsed for every key/value pair:

```java
    public void onEvent(Replicator replicator, Event event) {
        if (event instanceof BatchedKeyValuePair<?, ?> kv) {
            long ttl;
            if (kv.getExpiredType() != ExpiredType.NONE) {
                ttl = kv.getExpiredMs();
            } else {
                ttl = 0;
            }
```

It is consumed by the **string** branch (`:84`, `lGroup.set(s.getValue(), slotWithKeyHash, 0, ttl)`) and the **list** branch (`:102`, `LGroup.saveRedisList(rl, slotWithKeyHash, lGroup, dictMap, ttl)`), and by **nothing else** — not by the two hash branches, not by the set branch (`:163`) and not by the zset branch (`:171`).

`src/main/java/io/velo/command/MyRDBVisitorEventListener.java:143-152` — the per-field TTL **is** written onto the field CV, but is never cached into the index:

```java
                    for (var entry : h.getValue().entrySet()) {
                        var field = Wal.keyString(entry.getKey());
                        var fieldKey = RedisHashKeys.fieldKey(key, field);

                        var slotWithKeyHashThisField = lGroup.slot(fieldKey);
                        promises.add(oneSlot.asyncRun(() -> {
                            var ttlValue = entry.getValue();
                            hGroup.set(ttlValue.getValue(), slotWithKeyHashThisField, 0, ttlValue.getExpires());
                        }));
                    }
```

`src/main/java/io/velo/command/HGroup.java:512-514` — the 2-arg sink hardcodes `NO_EXPIRE`, and `HGroup.java:545-547` does the same for the member-together hash:

```java
    void saveRedisHashKeys(RedisHashKeys rhk, String key) {
        saveRedisHashKeys(rhk, key, CompressedValue.NO_EXPIRE);
    }
```
```java
    void saveRedisHH(RedisHH rhh, SlotWithKeyHash slotWithKeyHash) {
        saveRedisHH(rhh, slotWithKeyHash, CompressedValue.NO_EXPIRE);
    }
```

`src/main/java/io/velo/type/RedisHashKeys.java:56-107` — the index carries a **second**, independent per-field expire map that every aggregate read filters on:

```java
    public long getCachedExpireAt(String field) {
        var expireAt = expireAtByField.get(field);
        return expireAt == null ? CompressedValue.NO_EXPIRE : expireAt;
    }
    ...
    public void putCachedExpireAt(String field, long expireAt) {
        if (expireAt == CompressedValue.NO_EXPIRE) {
            expireAtByField.remove(field);
        } else {
            expireAtByField.put(field, expireAt);
        }
    }
    ...
    public ArrayList<String> liveFieldsByCache(long now) {
        var liveFields = new ArrayList<String>(set.size());
        for (var field : set) {
            if (isLiveByCache(field, now)) {
                liveFields.add(field);
            }
        }
        return liveFields;
    }
```

`src/main/java/io/velo/command/RGroup.java:638`, `:648`, `:653` — `RESTORE` passes the key-level TTL on all three writes of the same layout, which is what the load path fails to do:

```java
                        hGroup.saveRedisHH(rhh, slotWithKeyHash, finalExpireAt);
...
                            set(fieldValueBytes, slotWithKeyHashThisField, CompressedValue.NULL_DICT_SEQ, finalExpireAt);
...
                        hGroup.saveRedisHashKeys(rhk, Wal.keyString(keyBytes), finalExpireAt);
```

### Root cause

Two independent TTL channels exist in the split layout, and the load path feeds neither of them into the index:

1. **Per-field TTL.** The field CV gets `ttlValue.getExpires()` (`MyRDBVisitorEventListener.java:150`), but `rhk.putCachedExpireAt(field, …)` is never called. `RedisHashKeys` therefore encodes every field with `NO_EXPIRE` (`RedisHashKeys.java:209-215`). Every aggregate read filters liveness with `liveFieldsByCache()` / `isLiveByCache()`, **not** with the CV.
2. **Key-level TTL.** `ttl` is computed at `:68-73` and then dropped for every hash branch. Both hash sinks are the 2-arg overloads, which hardcode `CompressedValue.NO_EXPIRE` (`HGroup.java:513`, `:546`). The same drop exists for the set branch (`SGroup.java:1202-1204` → `1211-1213`) and the zset branch (`ZGroup.java:725-727`).

### Trigger / impact

**Per-field TTL half** — trigger: a Redis 7.4+ dump carrying `RDB_TYPE_HASH_METADATA` / `RDB_TYPE_HASH_LISTPACK_EX` (produced by `ValueIterableRdbVisitor.java:255-270`) whose hash lands in split mode. After 98.1 is fixed, an already-expired field is still listed as live because the cache says `NO_EXPIRE`:

- `HGETALL` (`HGroup.java:1249`) emits `field` + nil (the CV read returns null for an expired CV, `BaseCommand.java:854-856`) — Redis emits nothing.
- `HKEYS` (`:1781`), `HVALS` (`:2603`), `HRANDFIELD` (`:2209`), `HSCAN` (`:2413`) list the expired field name.
- `HSETEX … KEEPTTL` reads `rhk.getCachedExpireAt(field)` (`HGroup.java:2100`) → `NO_EXPIRE`, so the field TTL is silently dropped on an overwrite that Redis would preserve.
- `HSETEX FNX/FXX` (`:2076`) and `HSETNX` (`:2541`) use `isLiveByCache`, so an expired field is treated as non-existent — that direction happens to match Redis, but only by accident.

**Key-level TTL half** — trigger: any RDB whose hash key has an expiry. Impact: the imported hash never expires, in **both** hash modes (split and member-together), and the same holds for imported sets and zsets. For the split layout the expire must live on the `h_k_{key}` index CV (`HGroup.java:533`) — the field CVs are written with `0` (`MyRDBVisitorEventListener.java:123`) and `saveRedisHashKeys(rhk, key)` is the 2-arg form.

### Suggested fix direction

- In the TTL-hash split branch, cache the per-field expire next to the field add: `rhk.add(field)` + `rhk.putCachedExpireAt(field, ttlValue.getExpires())` (and for the plain hash branch, `rhk.putCachedExpireAt(field, CompressedValue.NO_EXPIRE)` is unnecessary — absence is already `NO_EXPIRE` per `RedisHashKeys.java:51-54`).
- Pass the key-level `ttl` into the sinks: use the 3-arg `hGroup.saveRedisHashKeys(rhk, key, ttl)` / `hGroup.saveRedisHH(rhh, slotWithKeyHash, ttl)` overloads, as `RESTORE` does.
- **Scope warning:** fixing the key-level TTL for split hashes makes the index CV expire, but `TGroup.ttl` (`TGroup.java:186-194`) still answers `-1` for a split hash because it only checks `exists(h_k_{key})` and never reads the index's `expireAt`. That gap is the **known bug 88 residual** ("split-hash EXISTS/EXPIRE parity (cross-module product decision)", `STATE.md:67`) and must **not** be claimed as fixed by this bug. Keep 98.3's key-level-TTL fix to "the imported data carries the TTL it had", and record the `TTL`/`PTTL` reply parity as out of scope.

---

---

## Finding 4 (Bug 98.4): the member-together hash branches ignore `getBatch()` / `isLast()`, so a hash with more than 10 000 fields is truncated to its last batch on a default deployment

**Severity:** High (silent, permanent truncation of an imported hash — reachable **today** on a default deployment, `persist.isHashSaveMemberTogether = true`, for every hash of 10 001…32 767 fields; `RedisHH.encode` rejects more)
**Class:** Correctness
**Status:** `CONFIRMED (reproduced)` — filed by AI agent 2 during the stage 5 re-review (2026-12-23, observed at `71a7cf86`), see **Re-review**; disposition **`fixed`** — `094a0695`

### Cited files / lines (at `71a7cf86`)

`src/main/java/io/velo/command/MyRDBVisitorEventListener.java:205-213` — the member-together branch of the plain hash; `:242-251` — the same shape in the per-field-TTL hash. Every batched event builds a **fresh** `RedisHH` holding only that batch and hands it to `saveRedisHH`:

```java
                if (HGroup.isUseHH(keyBytes)) {
                    var rhh = new RedisHH();
                    for (var entry : h.getValue().entrySet()) {
                        rhh.put(Wal.keyString(entry.getKey()), entry.getValue());
                    }

                    track(SlotHub.invokeFuture(slotWithKeyHash.slot(), fallbackServices, ctx -> new WriteAttribution(
                            slotWithKeyHash.slot(),
                            HGroup.saveRedisHH(ctx, optsLocal, rhh, slotWithKeyHash, ttl))));
                } else {
```

`HGroup.java:597-608` — `saveRedisHH` ends in `ShardStorage.set(...)`, which **replaces** the key's value; there is no merge. `MyRDBVisitorEventListener.java:313` — `updateKeyCount++` runs once per event, so the key is counted once per batch (the R6 defect). The library splits a hash at `batchSize` (`LGroup.java:1341-1342`, `ValueIterableEventListener` hash branch) exactly as described in Finding 2.

### Root cause

The same defect as Finding 2 and as the bug 97 list truncation (`3a00b5f7`): a container larger than the batch size arrives as N consecutive events, each branch treats every event as the whole value, and the save replaces the previous one — the last batch wins. Finding 2 covered only the **split** branches (masked by 98.1 until the fix); the member-together branches were missed by the filing and are **not** masked by anything.

### Trigger / impact (reproduced, `doc/bug_reviews/logs/20261223_021801_rdb_load_rereview_agent2_bug_98.log` §2.3)

```
load reply = 2 (redis: 1 key)
hlen       = 1 (redis: 10001)
hget f0    = nil (redis: v0)
hget f10000 = v10000 (redis: v10000)
--- member together hash, per field ttl, two batches ---
hgetall    = [b1 y1] (redis: [a1 x1 b1 y1])
submittedWriteCount=2, updateKeyCount=2
```

`load-rdb` reports success, counts the key twice, and the imported hash has lost its first 10 000 fields.

### Suggested fix direction

The list / split-hash accumulator shape: reset on `getBatch() == 0`, collect every batch, one `saveRedisHH` on `isLast()`, count the key once. Done in `094a0695` (both branches share `memberTogetherHashAccumulator`).

---

## Finding 5 (Bug 98.5): the set and zset branches ignore `getBatch()` / `isLast()` — a set or zset with more than 10 000 members is truncated to its last batch and counted once per batch

**Severity:** High (silent, permanent truncation of an imported set / zset on every deployment for 10 001…32 767 members)
**Class:** Correctness
**Status:** `CONFIRMED (reproduced)` — filed by AI agent 2 during the stage 5 re-review (2026-12-23, observed at `71a7cf86`), see **Re-review**; disposition **`fixed`** — `a07a74dc`

### Cited files / lines (at `71a7cf86`)

`src/main/java/io/velo/command/MyRDBVisitorEventListener.java:284-292` — the set branch; `:293-301` — the zset branch. Both build a fresh container per event and save it through a replacing sink (`SGroup.java:1260` `saveRedisSet` → `ShardStorage.set`, `ZGroup.java:781` `saveRedisZSet` → `ShardStorage.set`); `:313` counts the key per batch.

```java
            } else if (event instanceof BatchedKeyStringValueSet s) {
                var rhk = new RedisHashKeys();
                for (var memberBytes : s.getValue()) {
                    rhk.add(new String(memberBytes));
                }
                final DictMap dictMapFinal = DictMap.getInstance();
                track(SlotHub.invokeFuture(slotWithKeyHash.slot(), fallbackServices, ctx -> new WriteAttribution(
                        slotWithKeyHash.slot(),
                        SGroup.saveRedisSet(rhk, slotWithKeyHash, ctx, optsLocal, dictMapFinal, false, ttl))));
            } else if (event instanceof BatchedKeyStringValueZSet z) {
                var rz = new RedisZSet();
                ...
```

### Root cause

As Finding 4, for the two remaining container types. The filing listed this as an "adjacent observation (not filed)" and scoped it out ("different type, different code region"); the stage 5 re-review reproduced it and filed it here, since it is the same function, the same mechanism and the same fix.

### Trigger / impact (reproduced, log §2.3)

```
load reply  = 4 (redis: 2 keys)
scard       = 1 (redis: 10001)
sismember m0 = 0 (redis: 1)
zcard       = 1 (redis: 10001)
zscore m0   = nil (redis: 1)
```

### Suggested fix direction

The same accumulator shape per type (`setAccumulator`, `zsetAccumulator`), save on the last batch, count once. Done in `a07a74dc`.

## Notes / non-findings

Checked and found correct / out of scope — recorded so later rounds do not re-investigate:

- **`HGroup.saveRedisHashKeys`'s empty-set delete is correct semantics.** `HGroup.java:523-526` (`if (rhk.isEmpty()) { removeDelay(slotWithKeyHash); return; }`) is exactly what `HDEL`-to-zero needs: after the last field is removed (`HGroup.java:613-624`) the hash key must stop existing. The bug is that the `load-rdb` path hands it an empty set, not that the method deletes on empty.
- **`HGET` / `HMGET` / `HEXISTS` are unaffected** and were verified to bypass the index: `HGroup.java:1186-1197`, `:1856-1863`, `:745-748` (the last one even has the old index-based implementation commented out at `:750-755`).
- **The `RESTORE` path is correct** and is the reference implementation for the fix: `RGroup.java:637-654`, with `rhk.add(field)` at `:650` and the key-level TTL threaded through `:638`, `:648`, `:653`. Its busy-key check (`RGroup.java:572-581`, added by bug 85.13) is also correct — it is *defeated* by this bug, not broken.
- **`EXISTS` and `DUMP` are NOT impacts of this bug — deliberately excluded.** Both read only the main key, so they already answer `0` / nil for *every* split hash, index present or not: `EGroup.java:190-201` (`exists(slotWithKeyHash)` only) and `DGroup.java:576-580` (`getCv(slotWithKeyHash)` on the main key only). This is the known bug 88 residual "split-hash EXISTS/EXPIRE parity" (`STATE.md:67`) — a pre-existing cross-module gap, not caused by 98.1.
- **The >32767-field hard failure is a known product limit, not a new finding.** `RedisHashKeys.encode` throws `IllegalStateException("HashKeys size … exceeds Short.MAX_VALUE")` (`RedisHashKeys.java:190-192`); inside the `load-rdb` promise that surfaces through `LGroup.writeFailedReply` (`LGroup.java:1230-1240`, `:1252-1258`). bug 93 already recorded this as a product limit (`STATE.md:73`) — do not re-report.
- **`RedisHashKeys.HASH_MAX_SIZE` (4096, `RedisHashKeys.java:26`) is not enforced on the load path** — `HSET`/`HMSET` reject at `HGroup.java:1920-1922` (`ERR hash size too long`) and `HSETEX`/`hmset2` likewise, while `load-rdb` imports any size up to the `Short.MAX_VALUE` encode limit. Recorded here as an **observation, not a filed finding**: whether an admin bulk import should bypass the runtime `type_hash_max_size` knob is a product decision, and it is orthogonal to the index loss. Once 98.1 is fixed, note the side effect that `HSET` on a legitimately imported >4096-field hash will start answering `ERR hash size too long` even for an existing field (`HGroup.java:1920-1922` is checked before the field lookup) — worth a decision, not a silent regression.
- **Adjacent observation (not filed):** the **set** and **zset** branches have the same multi-batch truncation as Finding 2, without any index bug to mask it. `MyRDBVisitorEventListener.java:157-164` and `:165-172` ignore `getBatch()`/`isLast()` and each batch calls `SGroup.saveRedisSet` / `ZGroup.saveRedisZSet`, both of which **replace** the main key value (`SGroup.java:1233`, `ZGroup.java:744`). A >10 000-member set or zset therefore keeps only its last batch. Different type, different code region, out of scope for this doc — flagged for a future sweep.
- **`h_f_…` / `h_k_…` derived keys are not filtered from `KEYS`/`SCAN`** (`KGroup.java:84-147` has no prefix filter) — pre-existing velo behaviour, unrelated to this bug, not reported.
- **`LGroupTest.groovy:1391`** (`ttlHashListener.promises.size() == 3`) pins the current promise shape for one together-hash + one split-hash with a single field; the 98.1/98.2 fix must keep it at 3.

## Test coverage (verified, not assumed)

- `saveRedisHashKeys` has **zero** references from any test: `rg -n "saveRedisHashKeys" --glob '!build/**' --glob '!doc/**' .` returns only `HGroup.java`, `RGroup.java` and `MyRDBVisitorEventListener.java`.
- The only `load-rdb` spec is `src/test/groovy/io/velo/command/LGroupTest.groovy:1280` `def 'test load rdb'()`. Its two split-mode blocks assert **nothing** about the index:
  - `:1370-1394` (split via the `h_not_hh_` prefix, events built by hand with `batch = 0` / `last = true`) asserts only the promise count (`:1391`), the key count (`:1392`) and `hget` for both keys (`:1393-1394`) — i.e. exactly the one read that does not use the index.
  - `:1536-1541` (split via `localPersist.setHashSaveMemberTogether(false)`) asserts only the imported key count, and only when `canBulkLoad` is true (`:1434`: needs `/tmp/dump.rdb` or `/usr/local/bin/redis-server`).
  - No block uses more than one batch, so 98.2 is uncovered by construction.
- The ready-made assertion template for the fix is `RGroupTest.groovy:674-688`: `LocalPersist.instance.hashSaveMemberTogether = false`, then read `RedisHashKeys.keysKey('hash1')` out of the store and assert `RedisHashKeys.decode(...).size() == 3`.

## Suggested fix order

1. **98.1 + 98.2 together, one commit.** They are the same code region and 98.2 is created by a minimal 98.1 fix, so 98.1 must land with the per-key accumulator. Tests first (TDD): extend `LGroupTest.test load rdb` with (a) a split hash asserting `h_k_{key}` exists and `RedisHashKeys.decode(...).size() == n` plus `hgetall`/`hlen`/`hkeys`/`type`/`ttl` after the load, and (b) a two-batch split hash (`batch = 0 / last = false`, then `batch = 1 / last = true`) asserting the index holds **both** batches' fields. Watch both fail for the expected reason, then fix, then JaCoCo on `MyRDBVisitorEventListener` 105-156.
2. **98.3, its own commit.** Test first: a `BatchedKeyStringValueTTLHash` split event with one already-expired field and one live field, asserting `hgetall` omits the expired field after the load; plus a plain-hash split event with `expiredType` set, asserting the `h_k_{key}` CV carries the key-level `expireAt`. Do **not** assert `TTL`/`PTTL` reply parity (known bug 88 residual).
3. Do **not** touch the set/zset branches in this round (see the adjacent observation) — file them separately.

## Reviewer checklist (for AI agent 2 re-review)

- **98.1:** construct a `BatchedKeyStringValueHash` (or drive a real `load-rdb` of a `dump.rdb` that contains a hash) with `key = "h_not_hh_x"`, one batch, two fields. After the load assert: `hget h_not_hh_x f1` == the value (control, must already pass), `hgetall h_not_hh_x` returns 4 elements (fails today: empty), `hlen` == 2 (fails today: 0), `hkeys` == [f1, f2], `type h_not_hh_x` == `hash` (fails today: `none`), `ttl h_not_hh_x` == `-1` (fails today: `-2`), `hdel h_not_hh_x f1` == 1 (fails today: 0) and `exists` of `h_f_{h_not_hh_x}.f1` afterwards == false. Also assert `hsetnx h_not_hh_x f1 v` no longer produces an `ErrorReply` carrying `Hash field cv exists`.
- **98.2:** same, but split the fields over two events (`batch = 0, last = false` with 10 000 fields — or 2 fields with a hand-built event — then `batch = 1, last = true` with 1 field). Assert the decoded `h_k_{key}` index contains **all** fields, not just the last batch. Reject a fix that only adds `rhk.add(field)` inside the loop.
- **98.3:** (a) a `BatchedKeyStringValueTTLHash` split event with `f_expired` (`expires` in the past) and `f_live` (`expires` in the future) — after the load `hgetall` must list only `f_live`, and `httl … f_live` must be positive. (b) a plain-hash split event with `expiredType = EX` and `expiredMs = now + 600_000` — assert the `h_k_{key}` CV's `expireAt` equals that value. Confirm no claim is made about the `TTL`/`PTTL` **reply** for a split hash.
- **All findings:** confirm the diff does not change the promise count asserted at `LGroupTest.groovy:1391`, does not add a `HASH_MAX_SIZE` guard to the load path without a product decision, and does not touch the set/zset branches.
- **Process:** one bug = one commit with a `fix: <lowercase one line>` message; RED evidence pasted before the fix; focused test green; JaCoCo confirmation that the changed lines in `MyRDBVisitorEventListener` were actually executed.

## Verification method

**Static review only — no `./gradlew` invocation, no test run, no live server, no live Redis differential** (per the instruction for this filing task). Every claim above was re-derived by reading the cited files at `72c16ab04c0065c9789156afed5a6ce18c68d4b1`; nothing was taken from the summary in the request or from the bug 97 note without re-reading the current line numbers. The library batching behaviour was verified from the **sources jar** of the declared dependency (`build.gradle:110` → `redis-replicator-3.10.0-sources.jar`), not from memory.

Evidence strength per the skill's ordering: **static inspection** (the weakest tier). No Spock temp spec, no live Redis 7.2 differential, no JDK repro was produced — therefore no finding is marked `CONFIRMED (reproduced)`.

Could **not** verify:

- **No runtime reproduction** of any finding. In particular the exact split-mode read divergence (`HGET` works while `HGETALL` is empty) is derived from the code paths, not observed.
- **The TTL-hash branch end to end.** `BatchedKeyStringValueTTLHash` is produced only by `RDB_TYPE_HASH_METADATA` / `RDB_TYPE_HASH_LISTPACK_EX` (`ValueIterableRdbVisitor.java:255-270`), i.e. a Redis **7.4+** dump. The repo's oracle is 7.2.14 (`AGENTS.md:255-256`) and bug 97 already recorded that no available RDB writer produces this type (`bug_97…:1147-1149`). The branch is reachable in production for a 7.4+ dump; the local reproduction recipe for it is unproven.
- **The >10 000-field multi-batch behaviour at runtime.** Verified statically in `ValueIterableEventListener.java:137-153` and `LGroup.java:1219`; the 10 001-field event split (`batch 0 / last=false`, then `batch 1 / last=true`) is derived by reading the loop, not observed.
- **JaCoCo coverage** of the affected lines — no test was run, so no coverage claim is made.
- **Whether the `load-rdb` `admin` gate is enforced by ACL in a default deployment** — the command is registered with `Set.of("admin")` (`LGroup.java:164-171`); ACL enforcement was not traced.
- **The interaction with replication** (`load-rdb` writes directly through `OneSlot.put`, not through the replication apply path) — not traced.

## Summary

| # | Finding | Severity | Class | Verdict (agent 2, stage 2) | Disposition |
|---|---|---|---|---|---|
| 98.1 | Split-hash `load-rdb` never builds the `h_k_{key}` field index | High | Correctness | `CONFIRMED (reproduced)` — 2026-12-22, `062de51b1`; refinements R1-R5 | `fixed` — `a6c364df` (2026-12-23) |
| 98.2 | Split-hash branches ignore `getBatch()`/`isLast()` → >10 000-field index truncation | Medium | Correctness | `CONFIRMED (reproduced)` — 2026-12-22; refinement R6 (key count) | `fixed` — `a6c364df` (2026-12-23, with 98.1 and R6) |
| 98.3 | Per-field TTL never cached into the index; key-level TTL dropped for hashes (and set/zset) | Medium | Correctness | `CONFIRMED (reproduced)` — 2026-12-22; refinement R7; re-review C1 + C2 | `fixed` — `d909f588` + `7569e41e` (2026-12-23) |
| 98.4 | Member-together hash branches ignore batching → >10 000-field hash truncated to its last batch | High | Correctness | `CONFIRMED (reproduced)` — agent 2, stage 5, 2026-12-23 | `fixed` — `094a0695` (2026-12-23) |
| 98.5 | Set / zset branches ignore batching → truncated to the last batch, key counted per batch | High | Correctness | `CONFIRMED (reproduced)` — agent 2, stage 5, 2026-12-23 | `fixed` — `a07a74dc` (2026-12-23) |

---

## Review Feedback (AI agent 2 — stage 2 verification, 2026-12-22)

**Verified at commit:** `062de51b1d0c2922cc05ad004243863e2e67cded7` (`main`). The report was filed at `72c16ab0`; the bug 97 design Phase 3 refactor (`SlotHub.invokeFuture` / `ShardStorage.set` / `WriteAttribution` / the in-flight window) moved **every** cited line. All line numbers were re-derived at this commit — evidence log section 5 — and the substance of all three findings is unchanged.

**Evidence (highest tier, Spock temp spec):** `doc/bug_reviews/logs/20261222_232930_rdb_load_split_hash_keys_review_agent2_bug_98.log` — 5 features, run **twice**:

- **Run A** — HEAD, unpatched (the bug as filed).
- **Run B** — the naive one line fix (`rhk.add(field)` inside both per-field loops) applied temporarily, to observe what the minimal 98.1 fix leaves behind. The production file was restored with `git checkout --` and verified byte-identical to the pre-run copy.

The temp spec source is embedded in the log (section 1) so the fix agent can rebuild it as the permanent RED regression test; the spec file itself was deleted from `src/test/groovy` after the run. **No live Redis differential was run** — every divergence below is structural on the velo side, the `load-rdb` path was driven by real RDB bytes parsed by the real `redis-replicator` 3.10.0 `ValueIterableRdbVisitor` + `ValueIterableEventListener(10_000, …)`, and the "redis" column is the expected Redis answer (standard semantics, quoted — not captured from a live server; see *Residual risk*).

### 98.1 — `CONFIRMED (reproduced)`, severity **High** stands

Run A, one split hash (`h_not_hh_b98`, fields `f1`/`f2`) loaded through the real `load-rdb` command:

```
LOAD REPLY: 3
hgetall                            velo=(empty array)                    redis=f1 v1 f2 v2
hkeys                              velo=(empty array)                    redis=f1 f2
hlen                               velo=0                                redis=2
hvals                              velo=(empty array)                    redis=v1 v2
hrandfield                         velo=nil                              redis=a field
hscan                              velo=Error(operation not supported)   redis=f1 v1 f2 v2
hscan novalues                     velo=[0 (empty array)]                redis=f1 f2
httl                               velo=[-2]                             redis=-1
hexpire                            velo=[-2]                             redis=1
hgetdel                            velo=[nil]                            redis=v1
hgetex                             velo=[nil]                            redis=v2
type                               velo=none                             redis=hash
ttl                                velo=-2                               redis=-1
exists                             velo=0                                redis=1
sscan wrong type                   velo=[0 (empty array)]                redis=WRONGTYPE
hdel                               velo=0                                redis=1
index key exists                   velo=0                                redis=1
field key exists after hdel        velo=1                                redis=0
hsetnx                             velo=THREW java.lang.IllegalStateException: Hash field cv exists, key=h_not_hh_b98, field=f1
after hset f3: hgetall = [f3 v3]   (redis: f1 v1 f2 v2 f3 v3)
restore h_not_hh_b98b (no replace) = OK   (redis: BUSYKEY)
orphaned loaded field key g1 still exists = 1
hgetall after the restore = [f9 v9]
```

Controls that must stay green: `hget h_not_hh_b98 f1` = `v1`, `hexists … f1` = `1`, and the member-together key `hh_b98` loads with `hgetall = [f1 v1 f2 v2]`. The index key `h_k_{h_not_hh_b98}` does not exist (`exists` = 0) while `h_f_{h_not_hh_b98}.f1` does — exactly the half-written hash the finding describes. Run B turns every row above into the Redis answer, which proves the single missing `rhk.add(field)` is the whole root cause.

Refinements:

- **R1 — the `HSCAN` row of the impact table is wrong.** `HSCAN key 0` on a split hash answers `operation not supported` **regardless of this bug** (`HGroup.java:2448-2450` returns `ErrorReply.NOT_SUPPORT` for the split mode unless `NOVALUES` is given) — the answer is identical in run A and run B. The impact of 98.1 is only `HSCAN … NOVALUES`, which answers `[0 (empty array)]` instead of `[0 [f1 f2]]`. Drop `HSCAN` (plain) from the impact table and record the `NOT_SUPPORT` as a pre-existing split-mode limitation.
- **R2 — "the existing index is deleted on a re-load" is confirmed and is worse than stated.** A second feature (`verify 98.1 - a load over an existing split hash deletes its index`) creates the split hash with `hset` (index present, `hgetall = [a1 x1 a2 x2]`), then loads an RDB holding the same key: afterwards `index key exists = 0`, `hgetall = (empty array)`, and the pre-existing field CVs are still in the store (`old field key a1 exists = 1`, `hget a1 = x1`). The load path never removes the old derived field keys, so a re-load both destroys the index and orphans the old values. The orphaning stays after the naive fix (run B: `hgetall = [b1 w1]`, `old field key a1 exists = 1`) — it is a separate defect of the load path, see the follow-ups below.
- **R3 — the `EXISTS` / `DUMP` exclusion is correct and now proven.** `exists` answers `0` for the split hash in **both** runs, so it is not an impact of 98.1; it stays the known bug 88 residual.
- **R4 — the `RESTORE` busy-key impact is confirmed at runtime**, with a caveat the fix agent must respect: `RESTORE` probes `exists(h_k_{key})` (`RGroup.java:599`), so the missing index is exactly what defeats `BUSYKEY` — the reply was `OK` and the loaded `h_f_` value was orphaned. This only holds while the loaded key has not been touched by any other command: after a single `hset` the index exists again (run A: `after hset f3: hgetall = [f3 v3]`), so `exists(h_k_{key})` is true and `RESTORE` answers `BUSYKEY` from then on — run B shows exactly that reply once the index is present.
- **R5 — the `HSETNX` throw is confirmed** (`IllegalStateException: Hash field cv exists, key=…, field=…`, `HGroup.java:2594`). In the spec the exception escapes `handle()`; the `ErrorReply` wrapping happens in `RequestHandler.java:659-662` + `:667` (`errorReplyFrom`), which the spec does not go through.

### 98.2 — `CONFIRMED (reproduced)`, severity **Medium** stands

Run A, a 10 001-field split hash parsed by the very same wrapper the production path uses (`ValueIterableEventListener(10_000, listener)`), with a recording listener measuring the writes handed off per batched event:

```
[type:PreRdbSyncEvent, writes:0]
[type:hash, key:h_not_hh_b98big, batch:0, last:false, fields:10000, writes:10001]
[type:hash, key:h_not_hh_b98big, batch:1, last:true,  fields:1,     writes:2]
[type:PostRdbSyncEvent, writes:0]
submittedWriteCount=10003, updateKeyCount=2
hlen after load  = 0
hgetall after load = (empty array)
```

`10001 = 10 000 field writes + 1 index write` and `2 = 1 field write + 1 index write`: **one `saveRedisHashKeys` per batch**, which replaces `h_k_{key}`. Run B (the naive fix) shows the consequence — the index keeps only the last batch:

```
hlen after load  = 1
hgetall after load = [f10000 v10000]
```

The field values are not truncated (`hget … f0` = `v0` and `hget … f10000` = `v10000` in both runs), so the corruption is index-only exactly as filed. The batches of one key are delivered consecutively (only `PreRdbSyncEvent` / `PostRdbSyncEvent` surround them), which is the assumption the list accumulator already relies on.

- **R6 (new, same code region — must be part of the same fix): the key count is inflated for a multi-batch hash.** `updateKeyCount` is incremented once per event (`MyRDBVisitorEventListener.java:287-293`), so the `load-rdb` reply counts that single 10 001-field key **twice** (`updateKeyCount=2`, `LGroup.parseRdb` returns `new IntegerReply(eventListener.updateKeyCount)`). The list branch avoids this with `isListPending` (`:189`, `:283-286`); the hash branches have no equivalent. The accumulator fix must count the key once, on the last batch — otherwise `load-rdb` keeps replying a wrong key count for every hash (and set / zset, see the follow-ups) above 10 000 entries.

### 98.3 — `CONFIRMED (reproduced)`, both halves, severity **Medium** stands

Key-level TTL — an RDB carrying `OP_EXPIRETIME_MS = now + 600 s` on a split hash, a member-together hash and a set (run A, unchanged by the 98.1 fix in run B):

```
split hash    ttl = -2 (redis: 600)      # run B: -1
together hash ttl = -1 (redis: 600)
set           ttl = -1 (redis: 600)
split hash hget   = v1                   # the value itself is loaded
```

Per-field TTL — a `BatchedKeyStringValueTTLHash` split event with `f_expired` (expired 60 s ago) and `f_live` (+600 s). At HEAD the missing index masks it (`hgetall = (empty array)`); with the naive 98.1 fix the defect becomes visible:

```
hget f_expired = nil
hget f_live    = v_live
hgetall        = [f_expired nil f_live v_live]     # redis lists only f_live
hkeys          = [f_expired f_live]
httl f_live    = [599]
httl f_expired = [-2]
```

So `rhk.putCachedExpireAt(field, …)` is indeed never called, an already-expired field is listed as live (with a nil value in `HGETALL`), and `HTTL` is right only by accident because it reads the field CV.

- **R7 — scope / reproducibility.** The per-field half is **masked by 98.1 today** (no index ⇒ nothing to filter), so it must be fixed and tested together with 98.1 or immediately after it, never claimed as "already visible". The TTL-hash branch needs a Redis 7.4+ dump in production (`RDB_TYPE_HASH_METADATA` / `RDB_TYPE_HASH_LISTPACK_EX`); the local oracle is 7.2.11, so no fixture RDB can produce it — the spec drives `BatchedKeyStringValueTTLHash` directly, the same way `LGroupTest` does. The scope warning of the finding stands: do **not** claim `TTL` / `PTTL` reply parity for a split hash, that is the bug 88 residual.

### Corrections to the filing that the fix agent must apply

- `LGroupTest.groovy:1391` no longer exists in that shape: after the bug 97 Phase 3 refactor the assertion is `ttlHashListener.submittedWriteCount() == 3` (`LGroupTest.groovy:1395`). The **number 3 must stay** (one member-together hash + one split hash with one field = 1 + 1 field write + 1 index write), so the fix must not add a promise per batch.
- The `saveRedisHashKeys` sink is now the static `HGroup.saveRedisHashKeys(ShardContext, ShardOpts, RedisHashKeys, String, short, long)` (`HGroup.java:547-562`), the empty-set delete is `ShardStorage.removeDelay` at `:552-554`; the 2-arg instance overloads at `:517-530` / `:573-585` still hardcode `CompressedValue.NO_EXPIRE`.
- The listener now uses `SlotHub.invokeFuture` + `track(...)` (in-flight window) instead of a `promises` list; the `promises.add(oneSlot.asyncRun(...))` shape quoted in the findings is gone, the defect is not.

### Recommended fix order

1. **98.1 + 98.2 + R6, one commit** (same code region; 98.2 and R6 are created by the minimal 98.1 fix, an empty second commit would fail the "one bug = one commit" review).
   - **RED first** — rebuild the temp spec as a permanent regression test (the source is in the evidence log, section 1): (a) a single-batch split hash asserting the index exists and `hgetall` / `hkeys` / `hlen` / `hvals` / `hrandfield` / `hscan … novalues` / `httl` / `hexpire` / `hgetdel` / `hgetex` / `type` / `ttl` / `hdel` / `sscan` (WRONGTYPE) / `restore` (BUSYKEY) after the load; (b) a two-batch split hash (`batch = 0 / last = false`, then `batch = 1 / last = true`) asserting the decoded `h_k_{key}` index holds **both** batches' fields **and** that the load counts the key once; (c) the re-load case (R2): after a load over an existing split hash the index must exist and hold the RDB's fields (`hgetall = [b1 w1]` in the spec's terms) — the orphaned old field values are **not** part of this assertion, they are a separate follow-up. Watch all of them fail for the expected reason.
   - Reject a fix that only adds `rhk.add(field)` inside the loop — run B is the proof of what it leaves behind.
   - Keep `submittedWriteCount() == 3` for the existing `LGroupTest` case; do **not** add a `HASH_MAX_SIZE` guard to the load path (still a product decision); do **not** touch the set / zset branches.
   - JaCoCo on `MyRDBVisitorEventListener.java:211-260` (the two split branches) after the focused run — note the baseline: the existing `LGroupTest.test load rdb` already **executes** every line of both branches (`scripts/jacoco_cover.py io.velo.command.MyRDBVisitorEventListener 211 260` → all covered after the focused run at HEAD), so the gap is assertions, not execution; extend that spec (all cases of one command in one `def 'test load rdb'()`), do not add a second load-rdb spec.
2. **98.3, its own commit.** RED first: a `BatchedKeyStringValueTTLHash` split event with one expired and one live field — after the load `hgetall` / `hkeys` must list only the live field; plus a plain-hash split event with `expiredType = EX` — the `h_k_{key}` CV must carry the key-level `expireAt`; plus the member-together hash and the set (key-level TTL). Do **not** assert the `TTL` / `PTTL` **reply** for a split hash (bug 88 residual).
3. **Out of scope for this round — file separately, do not silently fix:**
   - the set / zset branches truncate multi-batch imports the same way and inflate the key count the same way (already an adjacent observation in the filing);
   - a load over an existing split hash orphans the pre-existing `h_f_…` values (R2);
   - `HSCAN` without `NOVALUES` on a split hash answers `operation not supported` (R1, pre-existing);
   - the `HASH_MAX_SIZE` policy on the load path.

### Residual risk of the verification

- The per-field TTL half was exercised through a hand-built `BatchedKeyStringValueTTLHash` event, not through a real 7.4+ RDB (no such writer is available locally) — the library path that produces that event type is verified statically only.
- No live Velo-vs-Redis differential was run for this round; the strongest evidence is the Spock temp spec (run A / run B), which exercises the production `load-rdb` command with real RDB bytes.
- `HSCAN`, `HRANDFIELD`, `HGETEX`… replies were probed through `BaseCommand.execute`, i.e. without `RequestHandler` wrapping, so exception-to-`ErrorReply` mapping (R5) is verified by reading `RequestHandler`, not by a live connection.

---

## Fix Log (AI agent 1 — stage 4, 2026-12-23)

**Branch:** `review/rdb-load`, base `062e51b1` (`main`). Stage 3 was skipped on the user's instruction; the fix below accepts every stage 2 verdict and R1-R7 as written (the only in-place correction of the filing is the `HSCAN` row of the 98.1 impact table, annotated with R1).

**Evidence log:** `doc/bug_reviews/logs/20261223_001952_rdb_load_fix_agent1_bug_98.log` — every RED (the Spock failure text), the GREEN runs, the JaCoCo excerpts and the field-access check output.

**Method:** the reviewer's temp spec was rebuilt as permanent `when` / `then` blocks of the existing `def 'test load rdb'()` in `LGroupTest` (one method per command, no second load-rdb spec); RED was watched before every production line; the smallest fix that turns the current RED green; focused test green; JaCoCo on the changed lines and branches; `scripts/test_field_access_check.sh --include-methods LGroupTest` → `[OK]`; one bug = one commit.

| Bug | Failing-test evidence (RED, watched) | Commit | Focused test pass | JaCoCo confirmation |
|---|---|---|---|---|
| **98.1 + 98.2 + R6** | 1. `LGroupTest.groovy:1691` — after a real `load-rdb` of a split hash `getBuf(h_k_{h_not_hh_load-rdb-split})` is `null` while the reply counts the key. 2. With the naive `rhk.add(field)`: every 98.1 block passes and the two-batch block fails — the index holds `1` field (`b3`) of `3`. 3. With the accumulator on the plain branch only: two batches of a per-field-TTL hash hand off `4` writes instead of `3` | `a6c364df` `fix: build the split hash field index over all batches when load rdb` | `LGroupTest.test load rdb` 1/1, `ShardStorageTest` 35/35, `SlotHubCaptureCheckTest` 64/64 | `MyRDBVisitorEventListener` 214-240 and 254-281 (both split branches): every changed line covered, every branch fully covered (`getBatch() == 0` both ways, `isLast()` both ways, pending both ways) |
| **98.3** | 1. `getCachedExpireAt('f_live')` is `0` (`NO_EXPIRE`) for a live field. 2. After the per-field fix: the split index CV has `expireAt = 0` for an RDB entry with `OP_EXPIRETIME_MS`. 3. After the key expiry is passed for the plain hash branches / set / zset: the member-together TTL-hash CV still has `expireAt = 0` | `d909f588` `fix: load rdb keeps the key expiry and caches the split hash field ttls` | the same three specs, same counts | changed lines 213, 238, 251, 263, 281, 292, 301 all covered by the focused run |

### What `a6c364df` changes

- One `splitHashKeysAccumulator` for both split branches, reset on `getBatch() == 0`, `rhk.add(field)` per field, the single `saveRedisHashKeys` handed off only on `isLast()` — the shape the list branch already has. `isListPending` became `isPendingBatch` for both, so a non-last batch returns before `updateKeyCount++` (R6: the key is counted once).
- The field writes and their hand-off target are untouched; `ShardStorageTest.test the load rdb listener records exactly the known split hash mismatches` (the pinned cross-slot sites) passes unchanged.
- Comment-only change in `LGroup.parseRdb` ("… of one list key or split hash key …").
- The two stale `// rhk is always empty here (bug 98.1) …` comments are gone with the code they described.

### What `d909f588` changes

- `rhk.putCachedExpireAt(field, entry.getValue().getExpires())` next to `rhk.add(field)` in the per-field-TTL branch.
- The key-level `ttl` of the RDB entry is passed to every container write: `saveRedisHH` (plain and TTL hash, member-together), `saveRedisHashKeys` (the split index, both branches), `SGroup.saveRedisSet(…, false, ttl)`, `ZGroup.saveRedisZSet(…, ttl)` — exactly what `RESTORE` does. `io.velo.CompressedValue` is no longer imported by the listener.
- **Decision for the re-reviewer (stage 5)** — *rejected by re-review 1 (C1): after the key expiry the values stayed readable through the direct field reads and `HSETNX` threw; closed by `7569e41e`, see **Re-review**.* The decision was: the field CVs of a split hash keep only their own per-field TTL and do **not** receive the key-level expiry. Reason: `HTTL` reads the field CV (a field without its own TTL must answer `-1` even when the key has a TTL, as Redis 7.4 does), and the confirmed scope of 98.3 plus the stage 2 checklist name the container CV only. Note the divergence: `RESTORE … REPLACE` of a split hash puts the key expiry on the field CVs too (`RGroup.java:669`), so after the key-level expiry of an imported split hash the field values outlive the index here but not there. Accept, or file the alignment as a follow-up.

### Regression blocks added to `LGroupTest.test load rdb` (permanent)

98.1: a split hash via a hand-built `RDB_TYPE_HASH` file through the real `load-rdb` — the index exists and holds 2 fields; `hgetall` / `hkeys` / `hlen` / `hvals` / `hrandfield` / `hscan … novalues` / `httl` / `type` / `ttl` answer as Redis does, `hget` / `hexists` unchanged, `sscan` → `WRONGTYPE`; `hdel` removes the field and its value, `hsetnx` answers `0`; `restore` without `REPLACE` → `BUSYKEY`; a re-load over the existing split hash keeps an index holding the RDB's fields (R2).
98.2 + R6: two hand-built batches (`batch 0 / last false`, `batch 1 / last true`) — index holds all 3 fields, 4 writes, `updateKeyCount == 1`; the same for two batches of a per-field-TTL hash (3 writes); a real 10 001-field split hash through `load-rdb` — reply `1`, index size 10 001, `hlen` 10001, first and last field readable.
98.3: a per-field-TTL split hash with one expired and one live field — the index cache carries both TTLs, `hgetall` / `hkeys` / `hlen` / `hscan … novalues` list only the live field, `httl` is positive / `-2`; a split hash, a member-together hash, a set and a zset with `OP_EXPIRETIME_MS` — the index CV's `expireAt` equals the RDB value and `ttl` answers 590..600 for the other three; a member-together TTL hash with a key expiry — the hash CV carries it, the field keeps its own TTL.

Helpers: `buildRdb(List<Map>)` (hash / set / zset-2 entries with an optional expiry; `buildHashRdb` delegates) and `replyText(Reply)` (flattens a reply for comparison — `IntegerReply.REPLY_0` and friends are anonymous `Reply` singletons, not `IntegerReply`).

### Deliberately not done in this stage

*(Update 2026-12-23, after the stage 5 re-review: the member-together hash truncation and the set / zset truncation below were reproduced and filed as **98.4** / **98.5** and fixed in `094a0695` / `a07a74dc`; the rest still holds.)*

- The set / zset branches still truncate a multi-batch import to its last batch and count the key once per batch (adjacent observation of the filing, unfiled).
- **The member-together hash branches have the same defect** (`MyRDBVisitorEventListener.java:205-213` and `:242-251`: a fresh `RedisHH` per batch, `saveRedisHH` replaces the value) and — unlike 98.2 — it is **not masked by 98.1**: on a default deployment a 10 001–32 767-field hash imported today keeps only its last batch. Noticed while preparing the stage 3 response; by inspection only, **not reproduced, not filed, not fixed** — it needs its own finding (98.4) and the same accumulate-on-last-batch fix.
- A load over an existing split hash leaves the old field values in the store (R2).
- `TTL` / `PTTL` of a split hash (bug 88 residual), `EXISTS` / `DUMP` of a split hash (bug 88 residual), plain `HSCAN` on a split hash (R1).
- No `HASH_MAX_SIZE` guard on the load path (still a product decision).

---

## Re-review (AI agent 2 — stage 5, 2026-12-23)

**Reviewed:** `a6c364df` and `d909f588` on `main` (`71a7cf86` = code of `d909f588`), then the second fix stage below. **Evidence log:** `doc/bug_reviews/logs/20261223_021801_rdb_load_rereview_agent2_bug_98.log` (RED re-derivations, the reviewer's probes at `71a7cf86` and again at `a07a74dc`, every GREEN run, JaCoCo, the temporary spec source).

### Re-review 1 — verdicts

| Commit | RED re-derived | Focused green | JaCoCo | Diff / behaviour | Verdict |
|---|---|---|---|---|---|
| `a6c364df` (98.1 + 98.2 + R6) | yes — parent production → `h_k_{h_not_hh_load-rdb-split}` is `null` | `LGroupTest.test load rdb` 1/1, `ShardStorageTest` 35/35, `SlotHubCaptureCheckTest` 64/64 | every changed line and branch covered (214-240, 254-281) | one accumulator for both split branches, saved on the last batch, counted once; field writes and their hand-off target untouched; the pinned cross-slot sites unchanged | **ACCEPTED** |
| `d909f588` (98.3) | yes — parent production → `getCachedExpireAt('f_live')` is `0` | same | same (213, 238, 251, 263, 281, 292, 301) | the four evidences hold, the behaviour does not: **C1**, **C2** below | **CHANGES REQUESTED** |

**C1 — the key expiry sits on the index CV only, but `HGET` / `HMGET` / `HEXISTS` / `HSTRLEN` read the field CV directly.** After the key expiry of an imported split hash its values stay readable and `HSETNX` on an old field throws, while `RESTORE` of the very same hash answers correctly (the reference puts the key expiry on the field CVs, `RGroup.java:669`). Reproduced with a 1.2 s expiry, real slot store:

```
                      load-rdb import        restore import        redis
hget f1               v1                     nil                   nil
hmget f1 f2           [v1 v2]                [nil nil]             [nil nil]
hexists f1            1                      0                     0
hstrlen f1            2                      0                     0
hsetnx f1 x           THREW IllegalStateException: Hash field cv exists   1   1
```

The "decision for the re-reviewer" of the first fix stage is therefore **rejected**: a TTL that leaves the data readable through the direct reads is not a TTL. The `HTTL` nuance that motivated it (a field without its own TTL should answer `-1`) is a split-layout limitation shared with `RESTORE` and is recorded as a residual, not traded against data expiry.

**C2 — a field without a TTL arrives with a null expire and is unboxed.** `ValueIterableRdbValueVisitor.applyHashMetadata` builds `new TTLValue(ttl != 0 ? ttl + minExpire - 1 : null, value)` (redis-replicator 3.10.0 sources `:526-532`): every field **without** a TTL of a real 7.4+ dump — the common case. The listener unboxes `getExpires()` into a `long` in the field write (pre-existing since the filing commit) and, since `d909f588`, also in `putCachedExpireAt`. On the parse thread this surfaces as the error reply of `load-rdb`:

```
onEvent THREW java.lang.NullPointerException: Cannot invoke "java.lang.Long.longValue()" because the return value of
  "com.moilioncircle.redis.replicator.rdb.datatype.TTLValue.getExpires()" is null
  at io.velo.command.MyRDBVisitorEventListener.onEvent(MyRDBVisitorEventListener.java:263)
```

The first fix stage never met it because every `TTLValue` in the tests carried an expire. C2 is filed as part of 98.3 (same branch, same lines) rather than as a new number.

**New findings filed by the reviewer (reproduced at `71a7cf86`, log §2.3):** **98.4** High — the member-together hash truncation, **98.5** High — the set / zset truncation and double key count. Both are the same mechanism as 98.2 in the two remaining code regions of the same function; 98.4 was noticed by the first fix stage (by inspection) and is reproduced here.

### Second fix stage (AI agent 1, 2026-12-23) — TDD per commit

| Bug | Failing-test evidence (RED, watched) | Commit | Focused test pass | JaCoCo confirmation |
|---|---|---|---|---|
| **C1 + C2** (98.3) | 1. the field CV of a split hash imported with a key expiry has `expireAt = 0`; 2. an intermediate wrong bound (`ttl < own ? ttl : own`) dropped a field's **own** TTL when the key had none — caught by the earlier 98.3 block, `httl f_live` answered `-1`; 3. the field without a TTL throws `NullPointerException` | `7569e41e` `fix: load rdb bounds the split hash field values by the key expiry and tolerates a field without ttl` | the three specs, 1/35/64 | `boundedExpireAt` both arms covered, the null guard both branches, 246-296: 40/40 lines, 8/8 branch lines |
| **98.4** | two batches of a member-together hash hand off `2` writes instead of `1`; then the same for the per-field-TTL branch after the first was fixed | `094a0695` `fix: keep all member together hash batches when load rdb` | same | both member-together branches: 12/12 and 13/13 lines, 4/4 and 4/4 branch lines |
| **98.5** | two batches of a set hand off `2` writes instead of `1`; then the same for the zset | `a07a74dc` `fix: keep all set and zset batches when load rdb` | same | set and zset branches: every changed line and branch covered |

The fix of C1: `boundedExpireAt(ownExpireAt, keyExpireAt)` — the earlier of the two that is set, `NO_EXPIRE` meaning none — on the field CVs of the per-field-TTL branch, the key expiry on the field CVs of the plain split branch; the index cache keeps the field's **own** TTL. C2: a null expire is `NO_EXPIRE`. Field-access check `[OK]` before every commit.

### Re-review 2 — verdicts

RED re-derived per commit with the final test file and only the production file reverted to the parent (`71a7cf86` → field CV `expireAt = 0`; `7569e41e` → `togetherBatchListener.submittedWriteCount()` `2`; `094a0695` → `setBatchListener.submittedWriteCount()` `2`). The reviewer's probes of re-review 1, re-run at `a07a74dc`:

```
hget f1               load-rdb: nil          restore: nil
hmget f1 f2           load-rdb: [nil nil]    restore: [nil nil]
hexists f1            load-rdb: 0            restore: 0
hstrlen f1            load-rdb: 0            restore: 0
hsetnx f1 x           load-rdb: 1            restore: 1
C2   no exception, hgetall=[f_none b f_ttl a], httl f_none=[-1], httl f_ttl=[599]
98.4 hlen = 10001, hget f0 = v0, hget f10000 = v10000; two ttl batches: hgetall [a1 x1 b1 y1], 1 write, counted once
98.5 scard = 10001, sismember m0 = 1, zcard = 10001, zscore m0 = 1; load reply = 3 for 3 keys
```

`LGroupTest.test load rdb` 1/1, `ShardStorageTest` 35/35, `SlotHubCaptureCheckTest` 64/64 at `a07a74dc`; the listener is 179/183 lines covered, the four uncovered lines (351, 370, 377, 378) are the untouched stream / module skip path.

| Commit | Verdict |
|---|---|
| `7569e41e` (C1 + C2) | **ACCEPTED** |
| `094a0695` (98.4) | **ACCEPTED** |
| `a07a74dc` (98.5) | **ACCEPTED** |
| `a6c364df` (98.1 + 98.2 + R6) | **ACCEPTED** (re-review 1) |
| `d909f588` (98.3) | **ACCEPTED with `7569e41e`** — the commit itself stays in history, its two defects are closed by the follow-up |

## Residual Risk

- **`HTTL` of a field without its own TTL under a key TTL** answers the key's remaining TTL instead of `-1` for a split hash — `hIterateFields` reads the field CV, which now carries the key expiry (as after `RESTORE`). Redis answers `-1`. To be exact the split-layout `HTTL` would consult the index cache; an `HGroup` change, out of this round's scope.
- **Accumulator memory.** A multi-batch key is now held whole on the parse thread until its last batch (list, member-together hash, split hash index, set, zset). Bounded only by the type limits at save time (`LIST_MAX_SIZE`, `Short.MAX_VALUE` entries for hash keys / zset) — a bigger key fails loudly instead of being truncated, but the memory is allocated before that.
- **A load over an existing split hash leaves the old field values in the store** when the field is not part of the new index (R2); and a field whose own TTL is later than the key's is now bounded by the key expiry, so that case cleans itself up — the general stale-`h_f_` cleanup is still a product decision.
- **An rdb entry whose expiry is already past** is written as an already-expired value (invisible to every read) instead of being skipped as Redis does — pre-existing for every type, unchanged.
- **Stream / module entries** of an rdb are skipped and counted in `skipKeyCount` (lines 351, 370, 377-378 uncovered) — pre-existing, unchanged.
- **Split-hash `EXISTS` / `DUMP` / `TTL` / `PTTL` parity** (bug 88 residual), plain `HSCAN` on a split hash (`NOT_SUPPORT`, R1), `HASH_MAX_SIZE` not enforced on the load path — unchanged, product decisions.
- **Multi-batch on bound slot workers.** The two-batch regression blocks run on the inline path; the hand-off path (`SlotHub.invokeFuture` to a worker loop) is exercised for single-batch split hashes by `ShardStorageTest`'s pinned test and for a 25 000-element list by the first half of `test load rdb`, not for a multi-batch hash / set / zset.
- **No live Velo-vs-Redis differential** was run in this round; the redis column is the documented semantics, the reference for the split layout is `RESTORE`.
