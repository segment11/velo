# Velo Codebase — Package-by-Package Code Quality Review

**Reviewed Commit:** `1997419d3f5ff87745d20b783c8838c2c3036b94` (`main`) | **Date:** 2026-12-02
**Scope:** All 30 source directories across `src/main/java`, `src/main/groovy`, and `dyn/src` (**210 files**, **71,868 LOC**) organized into **14 package groups**.
**Static Baseline:** `scripts/test_field_access_check.sh` passed with **0 field-access issues** across 196 Groovy test files; `0` `TODO`/`FIXME` markers in main sources; `56` `System.out`/`System.err` calls (concentrated in `io.velo` and `io.velo.persist`); `52` wildcard imports (concentrated in `io.velo.command`, `io.velo.persist`, `io.velo`, and `dyn/src`).
**Full Unabridged Evidence Log:** Detailed multi-paragraph root-cause traces and fix snippets for all 117 findings are preserved in [code_quality_review_by_packages_full.md](code_quality_review_by_packages_full.md).

> [!IMPORTANT]
> **Overall Codebase Grade: `C+` (117 Findings: 45 HIGH, 55 MEDIUM, 17 LOW).**
> Velo's newer subsystems (`io.velo.repl.v2`, `io.velo.acl`, `io.velo.metric/task`, `CommandRegistry`, `CommandResult`/`AsyncReply`) demonstrate strong modern Java 21 engineering and thoughtful crash/concurrency fixes. Overall maintainability and operational safety are held back by 10+ multi-thousand-line god classes, pervasive cross-thread boundary violations between network and slot workers, concrete wire/codec bounds and integer-overflow defects, and test-only code leaking into production paths.

---

## 1. Executive Scorecard by Package Group

| # | Package Group | Files | LOC | Grade | HIGH | MED | LOW | Primary Quality Focus |
| :-: | :--- | --: | --: | :-: | --: | --: | --: | :--- |
| 1 | `io.velo` (Core Root) | 26 | 9,746 | **C+** | 4 | 3 | 1 | God classes (`MultiWorkerServer`/`BaseCommand`/`SocketInspector`), `xh!` `KeyHash` backdoor, cross-thread visibility, `Dict` re-registration corruption |
| 2 | `io.velo.command` (A–L, Registry, Blocking, RDB) | 22 | 12,001 | **C+** | 3 | 4 | 1 | `HGroup`/`BGroup` god classes, `LGroup.lmpop()` slot-thread violation, unclosed RDB/RocksDB handles, `BlockingList` reversal bug |
| 3 | `io.velo.command` (M–Z) | 14 | 9,129 | **C+** | 4 | 3 | 1 | Reused `BaseCommand` mutable fields in async callbacks, blocking Jedis I/O in `MGroup.migrate()`, fire-and-forget cross-slot writes, `ZGroup`/`SGroup` bloat |
| 4 | `io.velo.persist` (Core Storage) | 28 | 13,246 | **C+** | 4 | 3 | 1 | 3,290-LOC `OneSlot` god class, 32-bit WAL offset overflow & RWX native pages, restart marker-loss & odd WAL-group starvation, static mutable state |
| 5 | `io.velo.persist.index` | 4 | 941 | **C** | 3 | 4 | 1 | Unsynchronized RocksDB lifecycle (JNI use-after-close), leaked native `WriteBatch`/`Options`, invalid `RocksIterator.key()` & null-pattern NPE |
| 6 | `io.velo.repl` + `content` + `support` + `cluster` | 16 | 2,280 | **C+** | 3 | 4 | 2 | Unsynchronized `MultiShard` reads/resets & non-atomic `nodes.json` save, `JedisPoolHolder.cleanUp()` race & pool leak |
| 7 | `io.velo.repl.v2` | 16 | 7,409 | **B-** | 3 | 4 | 1 | Unsynchronized `SeqBinlog` `TreeMap`/LSN reads, global monitor + per-slot `fsync` in `RoleController`, 2x–3x big-string heap amplification |
| 8 | `io.velo.repl.cluster.watch` & `io.velo.test.tools` | 8 | 1,616 | **C** | 4 | 4 | 2 | 825-LOC `FailoverManager` god singleton & inconsistent locking, broken `TmpEndpointsStatus` Jackson contract, test servers in `src/main/groovy` |
| 9 | `io.velo.type` + `type.encode` + `rdb` | 11 | 3,231 | **C+** | 2 | 5 | 1 | Unvalidated RDB/ZipList lengths & broken zipmap framing, silent 16-bit truncation in `RedisList`, 4-way Zstd/CRC header duplication |
| 10 | `io.velo.decode` + `io.velo.reply` | 23 | 2,514 | **C+** | 3 | 4 | 1 | Unsafe `BigStringNoMemoryCopy` recycled `ByteBuf` aliasing, unbounded RESP/HTTP lengths & >4 KB HTTP bug, `BulkReply.convert(Long.MIN_VALUE)` corruption |
| 11 | `io.velo.acl` | 8 | 2,449 | **B-** | 3 | 4 | 1 | `>nopass` password sentinel collision & plaintext leak in `toReplies()`, `U.checkCmdAndKey` hot-path allocations, unchecked rule parser bounds |
| 12 | `io.velo.dyn` + `dyn/src/**` | 19 | 4,084 | **C** | 4 | 3 | 1 | Broken slot-thread routing & `.get()` on eventloops, `RefreshLoader`/`CachedGroovyClassLoader` race & Metaspace leak, Parquet path traversal, god classes |
| 13 | `io.velo.metric` + `monitor` + `task` | 8 | 630 | **B-** | 2 | 5 | 2 | `TaskRunnable` TOCTOU duplicate slot registration, unsynchronized `BigKeyTopK` `PriorityQueue`, `SimpleGauge` label overwrite & scrape isolation |
| 14 | `io.velo.tools` + `extend` + `ingest` + `mock` + `perf` | 7 | 2,592 | **C+** | 3 | 5 | 1 | `ZippedLongArray` overflow/`Long.MIN_VALUE` corruption, `ParquetGroupToValue` null/CSV crashes, 1,844-LOC `TestFieldAccessCheck` & test code in `src/main` |
| | **Total** | **210** | **71,868** | **C+** | **45** | **55** | **17** | **117 verified findings across 6 quality dimensions** |

### Findings Distribution by Quality Category

```mermaid
xychart-beta
    title "Code Quality Findings by Category (Total: 117)"
    x-axis ["Error/Resource", "Concurrency", "Architecture", "Perf/Memory", "API/Style", "Maintainability"]
    y-axis "Findings Count" 0 --> 35
    bar [32, 24, 18, 15, 15, 13]
```

---

## 2. Cross-Cutting Systemic Themes

1. **Monolithic God Classes & Alphabetical Grouping Debt** — Over 25% of the codebase sits in just 12 files exceeding 1,100 LOC (`OneSlot` 3,290, `ZGroup` 2,860, `HGroup` 2,603, `SGroup` 2,456, `BGroup` 2,265, `TestFieldAccessCheck` 1,844, `MultiWorkerServer` 1,782, `ClusterxCommand` 1,589, `BaseCommand` 1,455, `RoleController` 1,397, `ManageCommand` 1,136, `GGroup` 1,116, `SocketInspector` 1,105). Grouping commands alphabetically causes cross-group instantiation hacks (`PGroup`/`RGroup`), dual-layout drift (`HGroup`), and 5 empty stub classes (`N`/`O`/`Q`/`V`/`Y`).
2. **Thread-Boundary & Visibility Violations (`net` vs `slot` workers)** — Velo's run-to-completion slot model breaks whenever state crosses between network reactors, slot workers, and admin/monitoring threads without synchronization or immutable snapshots: reused mutable `BaseCommand` fields in async callbacks (`MGroup`, `ZGroup`, `RGroup`, `PGroup`), unsynchronized `TreeMap`/`PriorityQueue`/`ArrayList` reads (`SeqBinlog`, `BigKeyTopK`, `MultiShard`, `FailoverManager`), blocking I/O or `.get()` on ActiveJ event loops (`MGroup.migrate()`, `ClusterxCommand`, `ManageCommand`), and broken `@ThreadNeedLocal` contracts (`LGroup.lmpop()`, `VeloUserDataInSocket`, `ManageCommand`).
3. **Wire, Codec & Numeric Bounds Hazards** — Untrusted or edge-case inputs trigger silent data corruption or DoS crashes: `BulkReply.convert(Long.MIN_VALUE)` floating-point/`Math.abs` corruption, unbounded RESP/HTTP lengths & 4 KB HTTP body breakage, unvalidated `RDBParser`/`ZipList` lengths, 32-bit WAL offset overflows, 16-bit `RedisList` element truncation, 3-bit length overflow & `Long.MIN_VALUE` corruption in `ZippedLongArray`, `>nopass` ACL sentinel collision, and Parquet path traversal in `ManageCommand`.
4. **Native JNI, FD & Connection Resource Safety** — Unclosed RocksDB JNI objects (`WriteBatch`, `WriteOptions`, `Options` in `KeyAnalysisHandler`), unclosed RDB/RocksDB/Jedis handles (`IGroup`, `VeloRDBImporter`, `MGroup.migrate()`, `JedisPoolHolder`, `dyn/src/ext/tools`), RWX native memory pages (`LocalPersist.PROTECTION`), and non-atomic JSON/config persistence (`MultiShard.saveMeta()`, `DynConfig`).
5. **Production / Test Boundary Leakage** — Test-only helpers, mocks, dev tools, and production behavior switches ship inside `src/main`: unconditional `"xh!"` key-hash backdoor in `KeyHash.hash()` (HashDoS + crash vector), pervasive `@TestOnly` branches in `FailoverManager` and `OneSlot`, and test harnesses/mocks/checkers packaged in `src/main` (`io.velo.mock`, `io.velo.perf`, `io.velo.tools`, `io.velo.test.tools`).
6. **Hot-Path Allocation & Duplication** — Repeated 14-byte Zstd/CRC header codecs across 4 `io.velo.type` classes, per-request allocations and per-key ACL category recomputation in `U.checkCmdAndKey`, 2x–3x big-string heap copies in `io.velo.repl.v2`, and copy-pasted blocking-pop logic across `BlockingList`, `BlockingZSet`, and `BGroup`.

---

## 3. Package-by-Package Detailed Review

### 3.1 `io.velo` (Core Root Package) — Grade `C+`
**Scope:** 26 files, 9,746 LOC | **Findings:** 4 HIGH, 3 MEDIUM, 1 LOW

**Strengths:** Thread-per-slot run-to-completion model with pre-allocated reusable command groups ([RequestHandler.java:L126-L170](../../src/main/java/io/velo/RequestHandler.java#L126-L170)); disciplined recent hardening for connection-state pipeline barriers ([MultiWorkerServer.java:L740-L812](../../src/main/java/io/velo/MultiWorkerServer.java#L740-L812)), CAS connection admission ([SocketInspector.java:L822-L875](../../src/main/java/io/velo/SocketInspector.java#L822-L875)), and Zstd frame size validation ([CompressedValue.java:L218-L229](../../src/main/java/io/velo/CompressedValue.java#L218-L229)); clean immutable value types (`HostAndPort`, `SlotWithKeyHash`, `CompressResult`).

**Hotspots:** [MultiWorkerServer.java](../../src/main/java/io/velo/MultiWorkerServer.java) (1,782 LOC), [BaseCommand.java](../../src/main/java/io/velo/BaseCommand.java) (1,455 LOC), [SocketInspector.java](../../src/main/java/io/velo/SocketInspector.java) (1,105 LOC), [RequestHandler.java](../../src/main/java/io/velo/RequestHandler.java) (601 LOC; `handle()` is 301 LOC).

| Sev | Category | Finding & Key Locations |
| :-: | :--- | :--- |
| 🔴 HIGH | Concurrency | **Cross-thread visibility races & violated `@ThreadNeedLocal` contracts** across net/slot worker boundaries ([VeloUserDataInSocket.java:L64-L206](../../src/main/java/io/velo/VeloUserDataInSocket.java#L64-L206), [MultiWorkerServer.java:L733](../../src/main/java/io/velo/MultiWorkerServer.java#L733), [RequestHandler.java:L182-L190](../../src/main/java/io/velo/RequestHandler.java#L182-L190), [MultiWorkerServer.java:L1667-L1705](../../src/main/java/io/velo/MultiWorkerServer.java#L1667-L1705)) |
| 🔴 HIGH | Error/Resource | **Dict re-registration corruption, unbounded Pub/Sub map leak, FD leaks, and `Slice` overflow/bounds gaps** ([TrainSampleJob.java:L284-L296](../../src/main/java/io/velo/TrainSampleJob.java#L284-L296), [BaseCommand.java:L1416-L1430](../../src/main/java/io/velo/BaseCommand.java#L1416-L1430), [DictMap.java:L101-L123](../../src/main/java/io/velo/DictMap.java#L101-L123), [SocketInspector.java:L624-L628](../../src/main/java/io/velo/SocketInspector.java#L624-L628), [MultiWorkerServer.java:L207-L226](../../src/main/java/io/velo/MultiWorkerServer.java#L207-L226), [Slice.java:L85-L94](../../src/main/java/io/velo/Slice.java#L85-L94)) |
| 🔴 HIGH | API/Style | **Unconditional `@TestOnly` `"xh!"` hash backdoor in production `KeyHash.hash()`** causes unchecked exceptions and HashDoS ([KeyHash.java:L45-L78](../../src/main/java/io/velo/KeyHash.java#L45-L78), [KeyHash.java:L131-L134](../../src/main/java/io/velo/KeyHash.java#L131-L134)) |
| 🔴 HIGH | Architecture | **God classes (1,100–1,782 LOC) and mutable global/enum singleton configuration state** ([MultiWorkerServer.java:L94-L1782](../../src/main/java/io/velo/MultiWorkerServer.java#L94-L1782), [BaseCommand.java:L38-L1455](../../src/main/java/io/velo/BaseCommand.java#L38-L1455), [SocketInspector.java:L31-L1105](../../src/main/java/io/velo/SocketInspector.java#L31-L1105), [ConfForSlot.java:L16-L516](../../src/main/java/io/velo/ConfForSlot.java#L16-L516), [ConfForGlobal.java:L12-L210](../../src/main/java/io/velo/ConfForGlobal.java#L12-L210)) |
| 🟠 MED | Maintainability | **Duplicated dispatch, auth, and persistence paths** causing single-worker `CLIENT REPLY OFF` bug and readonly-gate bypass ([MultiWorkerServer.java:L595-L612](../../src/main/java/io/velo/MultiWorkerServer.java#L595-L612), [RequestHandler.java:L305-L449](../../src/main/java/io/velo/RequestHandler.java#L305-L449), [BaseCommand.java:L998-L1057](../../src/main/java/io/velo/BaseCommand.java#L998-L1057)) |
| 🟠 MED | Perf/Memory | **Exception-driven parsing, per-request `Random` allocation, and O(N²) training/PubSub scans** ([BaseCommand.java:L1199-L1219](../../src/main/java/io/velo/BaseCommand.java#L1199-L1219), [MultiWorkerServer.java:L617](../../src/main/java/io/velo/MultiWorkerServer.java#L617), [RequestHandler.java:L65](../../src/main/java/io/velo/RequestHandler.java#L65), [SocketInspector.java:L527-L537](../../src/main/java/io/velo/SocketInspector.java#L527-L537)) |
| 🟠 MED | Error/Resource | **Unchecked bounds, null-message `ErrorReply`, and asymmetric connection counter updates** ([RequestHandler.java:L388-L390](../../src/main/java/io/velo/RequestHandler.java#L388-L390), [RequestHandler.java:L495-L578](../../src/main/java/io/velo/RequestHandler.java#L495-L578), [SocketInspector.java:L916-L917](../../src/main/java/io/velo/SocketInspector.java#L916-L917), [SocketInspector.java:L1065-L1089](../../src/main/java/io/velo/SocketInspector.java#L1065-L1089), [ConfForSlot.java:L395](../../src/main/java/io/velo/ConfForSlot.java#L395)) |
| 🟡 LOW | API/Style | **`System.out`/`printStackTrace` logging, wildcard imports, mixed loggers, and broken `Dict` `Serializable` contract** ([MultiWorkerServer.java:L54-L87](../../src/main/java/io/velo/MultiWorkerServer.java#L54-L87), [SnowFlake.java:L64-L77](../../src/main/java/io/velo/SnowFlake.java#L64-L77), [Dict.java:L27-L182](../../src/main/java/io/velo/Dict.java#L27-L182)) |

---

### 3.2 `io.velo.command` (A–L, Registry, Blocking, RDB Importer) — Grade `C+`
**Scope:** 22 files, 12,001 LOC | **Findings:** 3 HIGH, 4 MEDIUM, 1 LOW

**Strengths:** Immutable `CommandEntry` record and startup-only `CommandRegistry`; hardened `FGroup.failover()`, `KGroup.keys()`, `EGroup.expire()`, `CGroup` `CLIENT KILL`, and `BGroup.bitop()`; one-shot `AtomicBoolean` delivery arbiters in `BlockingList`/`BlockingZSet`.

**Hotspots:** [HGroup.java](../../src/main/java/io/velo/command/HGroup.java) (2,603 LOC; 17 duplicated split-vs-compact pairs), [BGroup.java](../../src/main/java/io/velo/command/BGroup.java) (2,265 LOC), [LGroup.java](../../src/main/java/io/velo/command/LGroup.java) (1,164 LOC), [GGroup.java](../../src/main/java/io/velo/command/GGroup.java) (1,116 LOC; `geosearch()` is 358 LOC).

| Sev | Category | Finding & Key Locations |
| :-: | :--- | :--- |
| 🔴 HIGH | Concurrency | **Slot-thread boundary violations & broken RDB listener concurrency** in `LGroup.lmpop()` and `MyRDBVisitorEventListener` ([LGroup.java:L686-L713](../../src/main/java/io/velo/command/LGroup.java#L686-L713), [MyRDBVisitorEventListener.java:L39-L135](../../src/main/java/io/velo/command/MyRDBVisitorEventListener.java#L39-L135)) |
| 🔴 HIGH | Error/Resource | **Unclosed RDB/RocksDB handles, swallowed I/O errors, unsafe `ByteBuf` assumptions, and element reversal corruption in `BlockingList`** ([LGroup.java:L1151-L1162](../../src/main/java/io/velo/command/LGroup.java#L1151-L1162), [IGroup.java:L447-L491](../../src/main/java/io/velo/command/IGroup.java#L447-L491), [VeloRDBImporter.java:L23-L34](../../src/main/java/io/velo/command/VeloRDBImporter.java#L23-L34), [BlockingList.java:L554-L560](../../src/main/java/io/velo/command/BlockingList.java#L554-L560)) |
| 🔴 HIGH | Architecture | **God-class bloat and dual-layout divergence** in `HGroup` (2,603 LOC), `BGroup` (2,265 LOC), `GGroup`, and `AGroup` ([HGroup.java:L1-L2603](../../src/main/java/io/velo/command/HGroup.java#L1-L2603), [BGroup.java:L1-L2265](../../src/main/java/io/velo/command/BGroup.java#L1-L2265), [GGroup.java:L758-L1115](../../src/main/java/io/velo/command/GGroup.java#L758-L1115), [AGroup.java:L133-L487](../../src/main/java/io/velo/command/AGroup.java#L133-L487)) |
| 🟠 MED | Maintainability | **Extensive copy-paste duplication** across `BlockingList`, `BlockingZSet`, and `BGroup` blocking commands ([BlockingList.java:L207-L673](../../src/main/java/io/velo/command/BlockingList.java#L207-L673), [BlockingZSet.java:L168-L436](../../src/main/java/io/velo/command/BlockingZSet.java#L168-L436), [BGroup.java:L1268-L2264](../../src/main/java/io/velo/command/BGroup.java#L1268-L2264)) |
| 🟠 MED | Concurrency | **Non-volatile static worker arrays, disconnect-vs-push races, and blocking disk I/O on eventloops** ([BlockingList.java:L207-L243](../../src/main/java/io/velo/command/BlockingList.java#L207-L243), [BlockingZSet.java:L168-L204](../../src/main/java/io/velo/command/BlockingZSet.java#L168-L204), [AGroup.java:L358-L378](../../src/main/java/io/velo/command/AGroup.java#L358-L378), [IGroup.java:L352-L586](../../src/main/java/io/velo/command/IGroup.java#L352-L586)) |
| 🟠 MED | Perf/Memory | **O(N²) random selection + negative-count null-reply bug in `HRANDFIELD`, O(slots×rows) re-reads in ingest, and bit-by-bit bitmap scans** ([HGroup.java:L2212-L2293](../../src/main/java/io/velo/command/HGroup.java#L2212-L2293), [IGroup.java:L352-L495](../../src/main/java/io/velo/command/IGroup.java#L352-L495), [BGroup.java:L458-L472](../../src/main/java/io/velo/command/BGroup.java#L458-L472)) |
| 🟠 MED | Error/Resource | **Argument parsing, protocol-reply, and range-normalization defects** across `BGroup`, `DGroup`, `HGroup`, and `LGroup` ([BGroup.java:L1004-L1076](../../src/main/java/io/velo/command/BGroup.java#L1004-L1076), [DGroup.java:L521-L527](../../src/main/java/io/velo/command/DGroup.java#L521-L527), [HGroup.java:L651-L693](../../src/main/java/io/velo/command/HGroup.java#L651-L693), [LGroup.java:L1101-L1109](../../src/main/java/io/velo/command/LGroup.java#L1101-L1109)) |
| 🟡 LOW | API/Style | **15 wildcard imports, inline FQCNs, mixed annotation libs, and unchecked `TcpSocket` casts** ([AGroup.java:L7](../../src/main/java/io/velo/command/AGroup.java#L7), [BGroup.java:L4](../../src/main/java/io/velo/command/BGroup.java#L4), [CGroup.java:L443-L489](../../src/main/java/io/velo/command/CGroup.java#L443-L489), [HGroup.java:L5](../../src/main/java/io/velo/command/HGroup.java#L5)) |

---

### 3.3 `io.velo.command` (M–Z) — Grade `C+`
**Scope:** 14 files, 9,129 LOC | **Findings:** 4 HIGH, 3 MEDIUM, 1 LOW

**Strengths:** Clean modern handlers in [WGroup.java](../../src/main/java/io/velo/command/WGroup.java), [XGroup.java](../../src/main/java/io/velo/command/XGroup.java), [TGroup.java](../../src/main/java/io/velo/command/TGroup.java), and [UGroup.java](../../src/main/java/io/velo/command/UGroup.java); consistent `CommandRegistry` metadata; overflow-checked TTL arithmetic and zero-decode size/membership fast paths.

**Hotspots:** [ZGroup.java](../../src/main/java/io/velo/command/ZGroup.java) (2,860 LOC; `zrange()` is 388 LOC), [SGroup.java](../../src/main/java/io/velo/command/SGroup.java) (2,456 LOC; `sort()` is 350 LOC), [RGroup.java](../../src/main/java/io/velo/command/RGroup.java) (1,078 LOC), [PGroup.java](../../src/main/java/io/velo/command/PGroup.java) (976 LOC), [MGroup.java](../../src/main/java/io/velo/command/MGroup.java) (751 LOC).

| Sev | Category | Finding & Key Locations |
| :-: | :--- | :--- |
| 🔴 HIGH | Concurrency | **Mutable reused `BaseCommand` fields & `@ThreadNeedLocal` state accessed across async callbacks and foreign worker threads** ([MGroup.java:L321-L344](../../src/main/java/io/velo/command/MGroup.java#L321-L344), [ZGroup.java:L2809-L2856](../../src/main/java/io/velo/command/ZGroup.java#L2809-L2856), [RGroup.java:L1001-L1026](../../src/main/java/io/velo/command/RGroup.java#L1001-L1026), [PGroup.java:L389-L392](../../src/main/java/io/velo/command/PGroup.java#L389-L392)) |
| 🔴 HIGH | Error/Resource | **Blocking Jedis network I/O on ActiveJ event loops & leaked Jedis connection on auth/select failure in `MGroup.migrate()`** ([MGroup.java:L582-L596](../../src/main/java/io/velo/command/MGroup.java#L582-L596), [MGroup.java:L608-L650](../../src/main/java/io/velo/command/MGroup.java#L608-L650), [MGroup.java:L700-L738](../../src/main/java/io/velo/command/MGroup.java#L700-L738)) |
| 🔴 HIGH | Concurrency | **Fire-and-forget cross-slot writes & unguarded async execution** drop write errors and break read-your-writes ([ZGroup.java:L2156-L2168](../../src/main/java/io/velo/command/ZGroup.java#L2156-L2168), [RGroup.java:L427-L447](../../src/main/java/io/velo/command/RGroup.java#L427-L447), [SGroup.java:L1477-L1524](../../src/main/java/io/velo/command/SGroup.java#L1477-L1524), [WGroup.java:L124-L133](../../src/main/java/io/velo/command/WGroup.java#L124-L133)) |
| 🔴 HIGH | Architecture | **Alphabetical god classes (`ZGroup` 2,860 LOC, `SGroup` 2,456 LOC), cross-group instantiation hacks, and 5 empty stub groups** ([ZGroup.java:L24-L2860](../../src/main/java/io/velo/command/ZGroup.java#L24-L2860), [SGroup.java:L30-L2456](../../src/main/java/io/velo/command/SGroup.java#L30-L2456), [PGroup.java:L264-L279](../../src/main/java/io/velo/command/PGroup.java#L264-L279), [NGroup.java:L14-L47](../../src/main/java/io/velo/command/NGroup.java#L14-L47)) |
| 🟠 MED | Error/Resource | **Unchecked empty-array indexing, lex lowercasing, missing loop advance in `WEIGHTS`, and off-by-one max-size check** ([ZGroup.java:L1008-L1042](../../src/main/java/io/velo/command/ZGroup.java#L1008-L1042), [ZGroup.java:L1353-L1372](../../src/main/java/io/velo/command/ZGroup.java#L1353-L1372), [ZGroup.java:L1974-L2009](../../src/main/java/io/velo/command/ZGroup.java#L1974-L2009), [RGroup.java:L628-L631](../../src/main/java/io/velo/command/RGroup.java#L628-L631)) |
| 🟠 MED | Perf/Memory | **Repeated O(N log N) parsing in `SGroup.sort()`, quadratic sampling loops, O(N) range removal, and per-call `ObjectMapper`/`Random`** ([SGroup.java:L1871-L1887](../../src/main/java/io/velo/command/SGroup.java#L1871-L1887), [ZGroup.java:L1850-L1879](../../src/main/java/io/velo/command/ZGroup.java#L1850-L1879), [XGroup.java:L128](../../src/main/java/io/velo/command/XGroup.java#L128), [RGroup.java:L304](../../src/main/java/io/velo/command/RGroup.java#L304)) |
| 🟠 MED | Maintainability | **Extensive copy-paste duplication & synthetic `byte[][]` command rewriting** ([SGroup.java:L1862-L2102](../../src/main/java/io/velo/command/SGroup.java#L1862-L2102), [ZGroup.java:L505-L629](../../src/main/java/io/velo/command/ZGroup.java#L505-L629), [RGroup.java:L782-L822](../../src/main/java/io/velo/command/RGroup.java#L782-L822)) |
| 🟡 LOW | API/Style | **Wildcard imports, binary-unsafe default-charset String conversions, dead code, and mixed annotations** ([SGroup.java:L6](../../src/main/java/io/velo/command/SGroup.java#L6), [PGroup.java:L905-L919](../../src/main/java/io/velo/command/PGroup.java#L905-L919), [ZGroup.java:L334-L382](../../src/main/java/io/velo/command/ZGroup.java#L334-L382)) |

---

### 3.4 `io.velo.persist` (Core Storage Engine) — Grade `C+`
**Scope:** 28 files, 13,246 LOC | **Findings:** 4 HIGH, 3 MEDIUM, 1 LOW

**Strengths:** Clear single-writer-per-slot threading model (`OneSlot.checkCurrentThreadId()`); thoughtful crash-window recovery (`KeyBucket.readWithFallback`, `Chunk` rollback, `BigStringFiles.commitStagedFile`, `ChunkWalGroupRebuilder`); rich `InSlotMetricCollector` & `InMemoryEstimate` observability; descriptive custom exception hierarchy.

**Hotspots:** [OneSlot.java](../../src/main/java/io/velo/persist/OneSlot.java) (3,290 LOC — ~25% of package), [KeyLoader.java](../../src/main/java/io/velo/persist/KeyLoader.java) (1,283 LOC), [Wal.java](../../src/main/java/io/velo/persist/Wal.java) (1,095 LOC), [LocalPersist.java](../../src/main/java/io/velo/persist/LocalPersist.java) (872 LOC), [KeyBucket.java](../../src/main/java/io/velo/persist/KeyBucket.java) (871 LOC), [FdReadWrite.java](../../src/main/java/io/velo/persist/FdReadWrite.java) (864 LOC).

| Sev | Category | Finding & Key Locations |
| :-: | :--- | :--- |
| 🔴 HIGH | Architecture | **`OneSlot` is a 3,290-LOC god class** conflating storage, replication, scheduling, metrics, and test fault injection ([OneSlot.java:L60-L3290](../../src/main/java/io/velo/persist/OneSlot.java#L60-L3290)) |
| 🔴 HIGH | Error/Resource | **32-bit WAL offset overflow, swallowed `resetWal` `IOException`, unchecked partial reads, and RWX (`PROT_EXEC`) native pages** ([Wal.java:L521-L899](../../src/main/java/io/velo/persist/Wal.java#L521-L899), [FdReadWrite.java:L311-L349](../../src/main/java/io/velo/persist/FdReadWrite.java#L311-L349), [LocalPersist.java:L48](../../src/main/java/io/velo/persist/LocalPersist.java#L48), [MetaChunkSegmentFlagSeq.java:L164-L171](../../src/main/java/io/velo/persist/MetaChunkSegmentFlagSeq.java#L164-L171)) |
| 🔴 HIGH | Error/Resource | **Restart marker-loss bug, odd WAL-group cleanup starvation, and dead `CompletableFuture` failure loops in startup fan-out** ([MetaChunkSegmentFlagSeq.java:L333-L374](../../src/main/java/io/velo/persist/MetaChunkSegmentFlagSeq.java#L333-L374), [OneSlot.java:L1297-L1312](../../src/main/java/io/velo/persist/OneSlot.java#L1297-L1312), [LocalPersist.java:L524-L600](../../src/main/java/io/velo/persist/LocalPersist.java#L524-L600), [ChunkWalGroupRebuilder.java:L150-L152](../../src/main/java/io/velo/persist/ChunkWalGroupRebuilder.java#L150-L152)) |
| 🔴 HIGH | Concurrency | **Unsynchronized mutable global static state, cross-thread `DynConfig` writes, and non-atomic config persistence** ([LRUPrepareBytesStats.java:L27-L60](../../src/main/java/io/velo/persist/LRUPrepareBytesStats.java#L27-L60), [DynConfig.java:L48-L175](../../src/main/java/io/velo/persist/DynConfig.java#L48-L175), [Wal.java:L282-L286](../../src/main/java/io/velo/persist/Wal.java#L282-L286), [ScanCursor.java:L17-L38](../../src/main/java/io/velo/persist/ScanCursor.java#L17-L38)) |
| 🟠 MED | Maintainability | **Diverged `SegmentBatch`/`SegmentBatch2` duplication, unreachable `DynConfig` callback, and dead v1-repl code** ([SegmentBatch.java:L236-L344](../../src/main/java/io/velo/persist/SegmentBatch.java#L236-L344), [SegmentBatch2.java:L100-L135](../../src/main/java/io/velo/persist/SegmentBatch2.java#L100-L135), [DynConfig.java:L247-L304](../../src/main/java/io/velo/persist/DynConfig.java#L247-L304), [Wal.java:L1026-L1094](../../src/main/java/io/velo/persist/Wal.java#L1026-L1094)) |
| 🟠 MED | Perf/Memory | **Unbounded glob backtracking, quadratic PVM remapping, over-read I/O buffers, and hot-path allocations** ([KeyLoader.java:L472-L560](../../src/main/java/io/velo/persist/KeyLoader.java#L472-L560), [SegmentBatch.java:L184-L268](../../src/main/java/io/velo/persist/SegmentBatch.java#L184-L268), [FdReadWrite.java:L619-L636](../../src/main/java/io/velo/persist/FdReadWrite.java#L619-L636), [KeyBucket.java:L800-L870](../../src/main/java/io/velo/persist/KeyBucket.java#L800-L870)) |
| 🟠 MED | Error/Resource | **Bit-packing mismatch, unchecked bounds, and cache-coherence gaps** ([ScanCursor.java:L35-L44](../../src/main/java/io/velo/persist/ScanCursor.java#L35-L44), [PersistValueMeta.java:L35-L37](../../src/main/java/io/velo/persist/PersistValueMeta.java#L35-L37), [FdReadWrite.java:L852-L863](../../src/main/java/io/velo/persist/FdReadWrite.java#L852-L863), [BigStringFiles.java:L478-L496](../../src/main/java/io/velo/persist/BigStringFiles.java#L478-L496)) |
| 🟡 LOW | API/Style | **22 `System.out`/`err` calls, 10 wildcard imports, misapplied `@TestOnly` annotations, and naming drift** ([FdReadWrite.java:L416-L463](../../src/main/java/io/velo/persist/FdReadWrite.java#L416-L463), [OneSlot.java:L13-L45](../../src/main/java/io/velo/persist/OneSlot.java#L13-L45), [KeyBucket.java:L11](../../src/main/java/io/velo/persist/KeyBucket.java#L11)) |

---

### 3.5 `io.velo.persist.index` — Grade `C`
**Scope:** 4 files, 941 LOC | **Findings:** 3 HIGH, 4 MEDIUM, 1 LOW

**Strengths:** Consistent event-loop handoff for most RocksDB scans and `try-with-resources` closing of `RocksIterator`; externalized RocksDB tuning via ActiveJ `Config`; paired Prometheus gauge unregistration.

**Hotspots:** [KeyAnalysisHandler.java](../../src/main/java/io/velo/persist/index/KeyAnalysisHandler.java) (475 LOC), [KeyAnalysisTask.java](../../src/main/java/io/velo/persist/index/KeyAnalysisTask.java) (257 LOC), [IndexHandlerPool.java](../../src/main/java/io/velo/persist/index/IndexHandlerPool.java) (153 LOC).

| Sev | Category | Finding & Key Locations |
| :-: | :--- | :--- |
| 🔴 HIGH | Concurrency | **Cross-thread data races & unsynchronized RocksDB lifecycle risking JNI use-after-close** ([KeyAnalysisHandler.java:L78-L85](../../src/main/java/io/velo/persist/index/KeyAnalysisHandler.java#L78-L85), [KeyAnalysisHandler.java:L450-L474](../../src/main/java/io/velo/persist/index/KeyAnalysisHandler.java#L450-L474), [IndexHandlerPool.java:L136-L152](../../src/main/java/io/velo/persist/index/IndexHandlerPool.java#L136-L152), [IndexHandler.java:L28](../../src/main/java/io/velo/persist/index/IndexHandler.java#L28)) |
| 🔴 HIGH | Error/Resource | **Unclosed RocksDB native JNI resources (`WriteBatch`, `WriteOptions`, `Options`) & unchecked batch buffer bounds** ([KeyAnalysisHandler.java:L91-L123](../../src/main/java/io/velo/persist/index/KeyAnalysisHandler.java#L91-L123), [KeyAnalysisHandler.java:L208-L232](../../src/main/java/io/velo/persist/index/KeyAnalysisHandler.java#L208-L232), [KeyAnalysisHandler.java:L464-L474](../../src/main/java/io/velo/persist/index/KeyAnalysisHandler.java#L464-L474)) |
| 🔴 HIGH | Error/Resource | **Invalid `RocksIterator.key()` dereference, broken `seekIterator` boundary semantics, and null `Pattern` NPE** ([KeyAnalysisTask.java:L149-L172](../../src/main/java/io/velo/persist/index/KeyAnalysisTask.java#L149-L172), [KeyAnalysisHandler.java:L277-L294](../../src/main/java/io/velo/persist/index/KeyAnalysisHandler.java#L277-L294), [KeyAnalysisHandler.java:L379-L395](../../src/main/java/io/velo/persist/index/KeyAnalysisHandler.java#L379-L395)) |
| 🟠 MED | Maintainability | **Task reset discards 6-hour cooldown and top-k results; 10x busy-threshold mismatch & batch overwrite bugs** ([KeyAnalysisTask.java:L72-L105](../../src/main/java/io/velo/persist/index/KeyAnalysisTask.java#L72-L105), [KeyAnalysisTask.java:L188-L210](../../src/main/java/io/velo/persist/index/KeyAnalysisTask.java#L188-L210), [KeyAnalysisHandler.java:L412-L423](../../src/main/java/io/velo/persist/index/KeyAnalysisHandler.java#L412-L423)) |
| 🟠 MED | Error/Resource | **Swallowed RocksDB exceptions, `System.out.println` in cleanup, and disabled-by-default `assert` guard** ([IndexHandlerPool.java:L89-L93](../../src/main/java/io/velo/persist/index/IndexHandlerPool.java#L89-L93), [KeyAnalysisHandler.java:L183-L190](../../src/main/java/io/velo/persist/index/KeyAnalysisHandler.java#L183-L190), [KeyAnalysisTask.java:L148](../../src/main/java/io/velo/persist/index/KeyAnalysisTask.java#L148)) |
| 🟠 MED | Architecture | **Prototype `IndexHandlerPool` coupled to production `KeyAnalysisHandler`, leaky `InnerTask`, and dead parameter** ([IndexHandlerPool.java:L26-L31](../../src/main/java/io/velo/persist/index/IndexHandlerPool.java#L26-L31), [KeyAnalysisHandler.java:L39-L59](../../src/main/java/io/velo/persist/index/KeyAnalysisHandler.java#L39-L59)) |
| 🟠 MED | Perf/Memory | **Hot-path allocation & unbounded queue growth in `addKey()`, plus heavy boxing in prefix counting** ([KeyAnalysisHandler.java:L169-L191](../../src/main/java/io/velo/persist/index/KeyAnalysisHandler.java#L169-L191), [KeyAnalysisTask.java:L144-L160](../../src/main/java/io/velo/persist/index/KeyAnalysisTask.java#L144-L160)) |
| 🟡 LOW | API/Style | **Wildcard imports, misleading `throws IOException`, unused logger, and default-charset key decoding** ([IndexHandlerPool.java:L3-L19](../../src/main/java/io/velo/persist/index/IndexHandlerPool.java#L3-L19), [KeyAnalysisHandler.java:L335](../../src/main/java/io/velo/persist/index/KeyAnalysisHandler.java#L335)) |

---

### 3.6 `io.velo.repl` + `repl.content` + `repl.support` + `repl.cluster` — Grade `C+`
**Scope:** 16 files, 2,280 LOC | **Findings:** 3 HIGH, 4 MEDIUM, 2 LOW

**Strengths:** Clean X-REPL v2 transport fencing in [TcpClient.java](../../src/main/java/io/velo/repl/TcpClient.java) (monotonic `connectAttemptId`, at-most-once disconnect delivery); well-modeled immutable `RoleTransitionState` record with defensive copies; bounded 64 MiB frame validation in [Repl.java](../../src/main/java/io/velo/repl/Repl.java).

**Hotspots:** [MultiShard.java](../../src/main/java/io/velo/repl/cluster/MultiShard.java) (326 LOC), [MultiSlotRange.java](../../src/main/java/io/velo/repl/cluster/MultiSlotRange.java) (266 LOC), [Repl.java](../../src/main/java/io/velo/repl/Repl.java) (240 LOC), [RoleTransitionState.java](../../src/main/java/io/velo/repl/RoleTransitionState.java) (232 LOC).

| Sev | Category | Finding & Key Locations |
| :-: | :--- | :--- |
| 🔴 HIGH | Concurrency | **Unsynchronized concurrent reads/resets, raw list exposure, and epoch persistence bug in `MultiShard`** ([MultiShard.java:L56-L65](../../src/main/java/io/velo/repl/cluster/MultiShard.java#L56-L65), [MultiShard.java:L140-L149](../../src/main/java/io/velo/repl/cluster/MultiShard.java#L140-L149), [MultiShard.java:L266-L325](../../src/main/java/io/velo/repl/cluster/MultiShard.java#L266-L325)) |
| 🔴 HIGH | Error/Resource | **Non-atomic `nodes.json` persistence, premature epoch increment, and `LocalPersist` lock coupling** ([MultiShard.java:L152-L169](../../src/main/java/io/velo/repl/cluster/MultiShard.java#L152-L169), [MultiShard.java:L242-L259](../../src/main/java/io/velo/repl/cluster/MultiShard.java#L242-L259)) |
| 🔴 HIGH | Concurrency | **Unsynchronized `cleanUp()` race and partial-close pool leak in `JedisPoolHolder`** ([JedisPoolHolder.java:L38](../../src/main/java/io/velo/repl/support/JedisPoolHolder.java#L38), [JedisPoolHolder.java:L51-L72](../../src/main/java/io/velo/repl/support/JedisPoolHolder.java#L51-L72), [JedisPoolHolder.java:L80-L86](../../src/main/java/io/velo/repl/support/JedisPoolHolder.java#L80-L86)) |
| 🟠 MED | Error/Resource | **Broken `Comparable` contract, `fromSelfString()`/`toString()` round-trip failure, and multi-range omission** ([MultiSlotRange.java:L58-L68](../../src/main/java/io/velo/repl/cluster/MultiSlotRange.java#L58-L68), [SlotRange.java:L72-L82](../../src/main/java/io/velo/repl/cluster/SlotRange.java#L72-L82), [MultiShard.java:L309-L325](../../src/main/java/io/velo/repl/cluster/MultiShard.java#L309-L325)) |
| 🟠 MED | Perf/Memory | **Boxed `TreeSet` rebuilds in `MultiSlotRange`, linear slot scans in `MultiShard`, and excessive Jedis `PING` validation** ([MultiSlotRange.java:L131-L188](../../src/main/java/io/velo/repl/cluster/MultiSlotRange.java#L131-L188), [MultiShard.java:L73-L81](../../src/main/java/io/velo/repl/cluster/MultiShard.java#L73-L81), [JedisPoolHolder.java:L63-L66](../../src/main/java/io/velo/repl/support/JedisPoolHolder.java#L63-L66)) |
| 🟠 MED | Perf/Memory | **Double payload allocation on fragmented frames, mutable magic array, and unvalidated duplicate header encoding** ([Repl.java:L31](../../src/main/java/io/velo/repl/Repl.java#L31), [Repl.java:L84-L103](../../src/main/java/io/velo/repl/Repl.java#L84-L103), [ReplRequest.java:L118-L138](../../src/main/java/io/velo/repl/ReplRequest.java#L118-L138)) |
| 🟠 MED | Architecture | **Missing `fsync` durability and production test-fault-injection hooks in `RoleTransitionState.Store`** ([RoleTransitionState.java:L130-L142](../../src/main/java/io/velo/repl/RoleTransitionState.java#L130-L142), [RoleTransitionState.java:L188-L230](../../src/main/java/io/velo/repl/RoleTransitionState.java#L188-L230)) |
| 🟡 LOW | Concurrency | **Synchronous DNS resolution on event loop and duplicated socket teardown in `TcpClient`** ([TcpClient.java:L85](../../src/main/java/io/velo/repl/TcpClient.java#L85), [TcpClient.java:L114-L127](../../src/main/java/io/velo/repl/TcpClient.java#L114-L127)) |
| 🟡 LOW | API/Style | **Dead legacy classes (`ReplConsts`, `RawBytesContent`, `TmpForJson`), POJO-to-I/O coupling, and style drift** ([ReplConsts.java:L6-L12](../../src/main/java/io/velo/repl/ReplConsts.java#L6-L12), [TmpForJson.java:L10-L71](../../src/main/java/io/velo/repl/cluster/TmpForJson.java#L10-L71), [Node.java:L140-L170](../../src/main/java/io/velo/repl/cluster/Node.java#L140-L170)) |

---

### 3.7 `io.velo.repl.v2` — Grade `B-`
**Scope:** 16 files, 7,409 LOC | **Findings:** 3 HIGH, 4 MEDIUM, 1 LOW

**Strengths:** Modern Java 21 protocol modeling (sealed interfaces/records, explicit opcodes/error codes, zero wildcard imports or `System.out`, thorough JavaDoc); clean DI interfaces (`UpstreamTransport`, `CheckpointStore`, `TimerScheduler`, `SlotRoleOperations`); crash-safe torn-tail CRC32 truncation in `SeqBinlog` and atomic `.tmp` staging in `BigStringStaging`.

**Hotspots:** [RoleController.java](../../src/main/java/io/velo/repl/v2/RoleController.java) (1,397 LOC; up to 8 nesting levels), [UpstreamSession.java](../../src/main/java/io/velo/repl/v2/UpstreamSession.java) (1,059 LOC; 18-param constructor), [SeqBinlog.java](../../src/main/java/io/velo/repl/v2/SeqBinlog.java) (863 LOC), [DownstreamRegistry.java](../../src/main/java/io/velo/repl/v2/DownstreamRegistry.java) (819 LOC).

| Sev | Category | Finding & Key Locations |
| :-: | :--- | :--- |
| 🔴 HIGH | Concurrency | **`SeqBinlog` exposes unsynchronized `TreeMap` and non-volatile LSN/`replId` fields to cross-thread readers (`INFO`/`ROLE`/metrics)** ([SeqBinlog.java:L93-L119](../../src/main/java/io/velo/repl/v2/SeqBinlog.java#L93-L119)) |
| 🔴 HIGH | Concurrency | **`RoleController` performs per-slot blocking disk `fsync` under a process-wide monitor on slot worker threads & has inconsistent lock/fence cleanup** ([RoleController.java:L849-L854](../../src/main/java/io/velo/repl/v2/RoleController.java#L849-L854)) |
| 🔴 HIGH | Perf/Memory | **2x–3x big-string heap amplification and per-record syscall/allocation churn on replication hot paths** ([SnapshotReader.java:L284-L309](../../src/main/java/io/velo/repl/v2/SnapshotReader.java#L284-L309)) |
| 🟠 MED | Architecture | **`RoleController` god-class complexity, v1 `BinlogTarget` overloading, and circular singleton coupling** ([RoleController.java:L301-L622](../../src/main/java/io/velo/repl/v2/RoleController.java#L301-L622)) |
| 🟠 MED | Architecture | **`UpstreamSession` responsibility bloat, 18-parameter constructor, and command-layer (`AGroup`) coupling** ([UpstreamSession.java:L222-L241](../../src/main/java/io/velo/repl/v2/UpstreamSession.java#L222-L241)) |
| 🟠 MED | Error/Resource | **Unguarded `clearCheckpoint()`/`flush()` can wedge `UpstreamSession`; swallowed `setSlotCanRead` `IOException`** ([UpstreamSession.java:L503-L511](../../src/main/java/io/velo/repl/v2/UpstreamSession.java#L503-L511)) |
| 🟠 MED | Concurrency | **Mixed thread-safety cues in `DownstreamRegistry.PendingFetch`, non-volatile `hasPendingWaiter`, and undocumented `closeAll` `WAIT` wakeups** ([DownstreamRegistry.java:L144-L227](../../src/main/java/io/velo/repl/v2/DownstreamRegistry.java#L144-L227)) |
| 🟡 LOW | Maintainability | **Duplicated binary codec helpers, big-chunk wire layouts, and ID generators across `repl.v2`** ([SnapshotItem.java:L124-L143](../../src/main/java/io/velo/repl/v2/SnapshotItem.java#L124-L143)) |

---

### 3.8 `io.velo.repl.cluster.watch` & `io.velo.test.tools` (`src/main/groovy`) — Grade `C`
**Scope:** 8 Groovy files, 1,616 LOC | **Findings:** 4 HIGH, 4 MEDIUM, 2 LOW

**Strengths:** Thoughtful failover broadcast safeguards (monotonic epochs, per-node retries, rejoin reconciliation, offset-based promotion); concise `@CompileStatic` watch models; SIGTERM→SIGKILL escalation in test servers.

**Hotspots:** [FailoverManager.groovy](../../src/main/groovy/io/velo/repl/cluster/watch/FailoverManager.groovy) (825 LOC; `doFailoverOneShard` 174 LOC, 10 `@TestOnly` hooks), [RedisServer.groovy](../../src/main/groovy/io/velo/test/tools/RedisServer.groovy) (220 LOC), [VeloServer.groovy](../../src/main/groovy/io/velo/test/tools/VeloServer.groovy) (188 LOC), [ClusterWatchZkClient.groovy](../../src/main/groovy/io/velo/repl/cluster/watch/ClusterWatchZkClient.groovy) (136 LOC).

| Sev | Category | Finding & Key Locations |
| :-: | :--- | :--- |
| 🔴 HIGH | Concurrency | **Inconsistent synchronization on shared endpoint status maps & split-map TOCTOU race** ([FailoverManager.groovy:L35-L73](../../src/main/groovy/io/velo/repl/cluster/watch/FailoverManager.groovy#L35-L73), [FailoverManager.groovy:L399-L531](../../src/main/groovy/io/velo/repl/cluster/watch/FailoverManager.groovy#L399-L531), [OneEndpointStatus.groovy:L66-L86](../../src/main/groovy/io/velo/repl/cluster/watch/OneEndpointStatus.groovy#L66-L86)) |
| 🔴 HIGH | Concurrency | **Unbounded lock-held ZK connect wait, unsynchronized client publication, and fragile scheduler/shutdown lifecycle** ([ClusterWatchZkClient.groovy:L33-L79](../../src/main/groovy/io/velo/repl/cluster/watch/ClusterWatchZkClient.groovy#L33-L79), [Guarder.groovy:L69-L78](../../src/main/groovy/io/velo/repl/cluster/watch/Guarder.groovy#L69-L78), [Guarder.groovy:L103-L114](../../src/main/groovy/io/velo/repl/cluster/watch/Guarder.groovy#L103-L114)) |
| 🔴 HIGH | API/Style | **Broken Jackson JSON deserialization contract for slave-to-leader `TmpEndpointsStatus` payloads** ([TmpEndpointsStatus.groovy:L11-L29](../../src/main/groovy/io/velo/repl/cluster/watch/TmpEndpointsStatus.groovy#L11-L29), [OneEndpointStatus.groovy:L39-L49](../../src/main/groovy/io/velo/repl/cluster/watch/OneEndpointStatus.groovy#L39-L49), [FailoverManager.groovy:L460-L465](../../src/main/groovy/io/velo/repl/cluster/watch/FailoverManager.groovy#L460-L465)) |
| 🔴 HIGH | Architecture | **`FailoverManager` is an 825-LOC god singleton with pervasive `@TestOnly` production branching** ([FailoverManager.groovy:L25-L83](../../src/main/groovy/io/velo/repl/cluster/watch/FailoverManager.groovy#L25-L83), [FailoverManager.groovy:L643-L824](../../src/main/groovy/io/velo/repl/cluster/watch/FailoverManager.groovy#L643-L824)) |
| 🟠 MED | Error/Resource | **Unchecked protocol/ZK parsing, broken multi-node ZK connect-string parsing, and coarse error isolation** ([Guarder.groovy:L54-L60](../../src/main/groovy/io/velo/repl/cluster/watch/Guarder.groovy#L54-L60), [FailoverManager.groovy:L173-L195](../../src/main/groovy/io/velo/repl/cluster/watch/FailoverManager.groovy#L173-L195), [FailoverManager.groovy:L653-L719](../../src/main/groovy/io/velo/repl/cluster/watch/FailoverManager.groovy#L653-L719)) |
| 🟠 MED | Error/Resource | **Shell-wrapped process spawning (`bash -c`), pipe deadlock risk, non-volatile handles, and resource leaks in server helpers** ([RedisServer.groovy:L41-L51](../../src/main/groovy/io/velo/test/tools/RedisServer.groovy#L41-L51), [RedisServer.groovy:L143-L168](../../src/main/groovy/io/velo/test/tools/RedisServer.groovy#L143-L168), [VeloServer.groovy:L122-L160](../../src/main/groovy/io/velo/test/tools/VeloServer.groovy#L122-L160)) |
| 🟠 MED | Architecture | **Test-only server harness classes packaged in `src/main/groovy` with global static-init side effects** ([RedisServer.groovy:L10-L13](../../src/main/groovy/io/velo/test/tools/RedisServer.groovy#L10-L13), [VeloServer.groovy:L10-L37](../../src/main/groovy/io/velo/test/tools/VeloServer.groovy#L10-L37)) |
| 🟠 MED | Maintainability | **Duplicated port allocator with identical wrap-around bug, duplicated `stop()`/`setnodes`, and dead code** ([RedisServer.groovy:L53-L68](../../src/main/groovy/io/velo/test/tools/RedisServer.groovy#L53-L68), [VeloServer.groovy:L61-L76](../../src/main/groovy/io/velo/test/tools/VeloServer.groovy#L61-L76), [FailoverManager.groovy:L596-L609](../../src/main/groovy/io/velo/repl/cluster/watch/FailoverManager.groovy#L596-L609)) |
| 🟡 LOW | Perf/Memory | **Repeated `ObjectMapper` per tick and per-call `SimpleDateFormat` allocation** ([FailoverManager.groovy:L168](../../src/main/groovy/io/velo/repl/cluster/watch/FailoverManager.groovy#L168), [OneEndpointStatus.groovy:L66-L71](../../src/main/groovy/io/velo/repl/cluster/watch/OneEndpointStatus.groovy#L66-L71)) |
| 🟡 LOW | API/Style | **`println` vs SLF4J, missing explicit `@CompileStatic`, and top-level script entry point in `Guarder`** ([Guarder.groovy:L1-L24](../../src/main/groovy/io/velo/repl/cluster/watch/Guarder.groovy#L1-L24), [RedisServer.groovy:L145](../../src/main/groovy/io/velo/test/tools/RedisServer.groovy#L145)) |

---

### 3.9 `io.velo.type` + `io.velo.type.encode` + `io.velo.rdb` — Grade `C+`
**Scope:** 11 files, 3,231 LOC | **Findings:** 2 HIGH, 5 MEDIUM, 1 LOW

**Strengths:** Faithful Redis edge-case fidelity (`RDBParser.isRedisIntegerString`, sentinel tail scan in `RedisZSet.between`, `0xFFFF` EOF scans in `ListPack`/`ZipList`); streaming `iterate()` and `getSizeWithoutDecode()` fast paths; concise domain classes (`RedisBitSet`, `BFSerializer`, `RedisGeo`).

**Hotspots:** [RDBParser.java](../../src/main/java/io/velo/rdb/RDBParser.java) (617 LOC), [RedisZSet.java](../../src/main/java/io/velo/type/RedisZSet.java) (499 LOC), [RedisGeo.java](../../src/main/java/io/velo/type/RedisGeo.java) (411 LOC), [RedisHH.java](../../src/main/java/io/velo/type/RedisHH.java) (365 LOC).

| Sev | Category | Finding & Key Locations |
| :-: | :--- | :--- |
| 🔴 HIGH | Error/Resource | **Unsafe RDB/`ZipList` decoding: unvalidated lengths, integer overflow, and broken zipmap framing** ([RDBParser.java:L156-L235](../../src/main/java/io/velo/rdb/RDBParser.java#L156-L235), [RDBParser.java:L377-L402](../../src/main/java/io/velo/rdb/RDBParser.java#L377-L402), [ZipList.java:L22](../../src/main/java/io/velo/type/encode/ZipList.java#L22), [ZipList.java:L30-L35](../../src/main/java/io/velo/type/encode/ZipList.java#L30-L35)) |
| 🔴 HIGH | Error/Resource | **Silent 16-bit truncation on `RedisList.encode`, unchecked Zstd error returns, and unvalidated decode bounds** ([RedisList.java:L150-L153](../../src/main/java/io/velo/type/RedisList.java#L150-L153), [RedisHH.java:L199-L218](../../src/main/java/io/velo/type/RedisHH.java#L199-L218), [RedisBF.java:L285-L295](../../src/main/java/io/velo/type/RedisBF.java#L285-L295), [RedisZSet.java:L350-L353](../../src/main/java/io/velo/type/RedisZSet.java#L350-L353)) |
| 🟠 MED | Architecture | **Heavy 4-way Zstd/CRC header duplication & misplaced shared codec helpers in `RedisHH`** ([RedisHH.java:L148-L221](../../src/main/java/io/velo/type/RedisHH.java#L148-L221), [RedisHashKeys.java:L203-L231](../../src/main/java/io/velo/type/RedisHashKeys.java#L203-L231), [RedisList.java:L145-L170](../../src/main/java/io/velo/type/RedisList.java#L145-L170), [RedisZSet.java:L344-L371](../../src/main/java/io/velo/type/RedisZSet.java#L344-L371)) |
| 🟠 MED | Concurrency | **Non-`volatile` mutable static type limits updated at runtime across threads** ([RedisHashKeys.java:L29](../../src/main/java/io/velo/type/RedisHashKeys.java#L29), [RedisList.java:L26](../../src/main/java/io/velo/type/RedisList.java#L26), [RedisZSet.java:L28](../../src/main/java/io/velo/type/RedisZSet.java#L28), [RedisHH.java:L184-L185](../../src/main/java/io/velo/type/RedisHH.java#L184-L185)) |
| 🟠 MED | Architecture | **Encapsulation leaks & invariant-breaking mutable accessors on collection types** ([RedisZSet.java:L81-L110](../../src/main/java/io/velo/type/RedisZSet.java#L81-L110), [RedisHH.java:L59-L68](../../src/main/java/io/velo/type/RedisHH.java#L59-L68), [RedisGeo.java:L82-L84](../../src/main/java/io/velo/type/RedisGeo.java#L82-L84)) |
| 🟠 MED | Perf/Memory | **Double UTF-8 encoding in `encode()`, `LinkedList` backing `RedisList`, and per-entry boxing** ([RedisHH.java:L136-L163](../../src/main/java/io/velo/type/RedisHH.java#L136-L163), [RedisList.java:L32](../../src/main/java/io/velo/type/RedisList.java#L32), [RedisGeo.java:L317-L344](../../src/main/java/io/velo/type/RedisGeo.java#L317-L344)) |
| 🟠 MED | Maintainability | **`RDBParser` mixes stateless parsing with static dumping, repeats pair-decoding boilerplate, and uses `assert` guards** ([RDBParser.java:L54-L153](../../src/main/java/io/velo/rdb/RDBParser.java#L54-L153), [RDBParser.java:L448-L518](../../src/main/java/io/velo/rdb/RDBParser.java#L448-L518)) |
| 🟡 LOW | API/Style | **`System.out` in public API, ignored constructor arg, unchecked negative `BitSet` offset, and charset hygiene** ([RedisZSet.java:L309-L313](../../src/main/java/io/velo/type/RedisZSet.java#L309-L313), [RedisBF.java:L112-L114](../../src/main/java/io/velo/type/RedisBF.java#L112-L114), [RedisBitSet.java:L60-L90](../../src/main/java/io/velo/type/RedisBitSet.java#L60-L90)) |

---

### 3.10 `io.velo.decode` + `io.velo.reply` — Grade `C+`
**Scope:** 23 files, 2,514 LOC | **Findings:** 3 HIGH, 4 MEDIUM, 1 LOW

**Strengths:** Clean Java 21 sealed [CommandResult.java](../../src/main/java/io/velo/reply/CommandResult.java) + [AsyncReply.java](../../src/main/java/io/velo/reply/AsyncReply.java) reactor bridge; accurate Redis `d2string`/`fpconv_dtoa` formatting in [DoubleFormat.java](../../src/main/java/io/velo/reply/DoubleFormat.java)/[ShortestDecimal.java](../../src/main/java/io/velo/reply/ShortestDecimal.java); clean incremental [ReplDecoder.java](../../src/main/java/io/velo/decode/ReplDecoder.java).

**Hotspots:** [Request.java](../../src/main/java/io/velo/decode/Request.java) (249 LOC), [HttpHeaderBody.java](../../src/main/java/io/velo/decode/HttpHeaderBody.java) (236 LOC), [RequestDecoder.java](../../src/main/java/io/velo/decode/RequestDecoder.java) (232 LOC), [RESP.java](../../src/main/java/io/velo/decode/RESP.java) (222 LOC), [BulkReply.java](../../src/main/java/io/velo/reply/BulkReply.java) (220 LOC).

| Sev | Category | Finding & Key Locations |
| :-: | :--- | :--- |
| 🔴 HIGH | Concurrency | **Unsafe `BigStringNoMemoryCopy` zero-copy aliases recycled `ByteBuf` across threads, drops `arrayOffset()`, and leaks stale state** ([RESP.java:L118](../../src/main/java/io/velo/decode/RESP.java#L118), [RESP.java:L175-L197](../../src/main/java/io/velo/decode/RESP.java#L175-L197), [RequestDecoder.java:L181-L206](../../src/main/java/io/velo/decode/RequestDecoder.java#L181-L206)) |
| 🔴 HIGH | Error/Resource | **Unbounded RESP/HTTP length parsing & integer overflows enable OOM/crash DoS and break HTTP bodies > 4 KB** ([RESP.java:L143-L173](../../src/main/java/io/velo/decode/RESP.java#L143-L173), [HttpHeaderBody.java:L162-L204](../../src/main/java/io/velo/decode/HttpHeaderBody.java#L162-L204), [Request.java:L236](../../src/main/java/io/velo/decode/Request.java#L236)) |
| 🔴 HIGH | Error/Resource | **`BulkReply.convert(long, boolean)` silently corrupts `Long.MIN_VALUE` and large 64-bit longs near powers of 10** ([BulkReply.java:L114-L131](../../src/main/java/io/velo/reply/BulkReply.java#L114-L131), [IntegerReply.java:L75-L87](../../src/main/java/io/velo/reply/IntegerReply.java#L75-L87)) |
| 🟠 MED | Error/Resource | **Incomplete HTTP/RESP3 reply contracts cause HTTP NPEs, broken RESP3 null/blob encoding, and `ErrorReply` CRLF injection** ([Reply.java:L30-L32](../../src/main/java/io/velo/reply/Reply.java#L30-L32), [BulkReply.java:L170-L207](../../src/main/java/io/velo/reply/BulkReply.java#L170-L207), [MultiBulkReply.java:L134-L147](../../src/main/java/io/velo/reply/MultiBulkReply.java#L134-L147), [ErrorReply.java:L224-L227](../../src/main/java/io/velo/reply/ErrorReply.java#L224-L227)) |
| 🟠 MED | Perf/Memory | **Per-command `CompositeByteBuf` allocations, O(N²) fragmented re-decoding, and avoidable boxing/regex on hot paths** ([RequestDecoder.java:L105-L124](../../src/main/java/io/velo/decode/RequestDecoder.java#L105-L124), [RESP.java:L208-L211](../../src/main/java/io/velo/decode/RESP.java#L208-L211), [BoolReply.java:L32-L47](../../src/main/java/io/velo/reply/BoolReply.java#L32-L47)) |
| 🟠 MED | Architecture | **God DTO `Request` with circular `io.velo` coupling, NPE in `toString()` for REPL, and monolithic `tryDecodeOne()`** ([Request.java:L3-L6](../../src/main/java/io/velo/decode/Request.java#L3-L6), [Request.java:L240-L248](../../src/main/java/io/velo/decode/Request.java#L240-L248), [RequestDecoder.java:L74-L209](../../src/main/java/io/velo/decode/RequestDecoder.java#L74-L209)) |
| 🟠 MED | Maintainability | **Duplicated HTTP header lookup, fragile `ErrorReply` identity sentinel, and broad `catch (Exception)` masking decoder bugs** ([HttpHeaderBody.java:L100-L112](../../src/main/java/io/velo/decode/HttpHeaderBody.java#L100-L112), [RequestDecoder.java:L228-L230](../../src/main/java/io/velo/decode/RequestDecoder.java#L228-L230), [ErrorReply.java:L14](../../src/main/java/io/velo/reply/ErrorReply.java#L14)) |
| 🟡 LOW | API/Style | **Broken `instanceof` contracts on static singletons, `equals()` without `hashCode()`, and `@TestOnly` API leakage** ([IntegerReply.java:L15-L52](../../src/main/java/io/velo/reply/IntegerReply.java#L15-L52), [BulkReply.java:L58-L69](../../src/main/java/io/velo/reply/BulkReply.java#L58-L69), [ErrorReply.java:L20-L30](../../src/main/java/io/velo/reply/ErrorReply.java#L20-L30)) |

---

### 3.11 `io.velo.acl` — Grade `B-`
**Scope:** 8 files, 2,449 LOC | **Findings:** 3 HIGH, 4 MEDIUM, 1 LOW

**Strengths:** Lock-free copy-on-write user snapshot publication in [AclUsers.java:L155-L192](../../src/main/java/io/velo/acl/AclUsers.java#L155-L192); constant-time `MessageDigest.isEqual` password comparison in [U.java:L79-L82](../../src/main/java/io/velo/acl/U.java#L79-L82); clean disjoint command-category sets across 263 commands.

**Hotspots:** [Category.java](../../src/main/java/io/velo/acl/Category.java) (1,038 LOC; 959-line static initializer), [U.java](../../src/main/java/io/velo/acl/U.java) (678 LOC), [AclUsers.java](../../src/main/java/io/velo/acl/AclUsers.java) (300 LOC), [RCmd.java](../../src/main/java/io/velo/acl/RCmd.java) (170 LOC).

| Sev | Category | Finding & Key Locations |
| :-: | :--- | :--- |
| 🔴 HIGH | Error/Resource | **Sentinel collision lets password `>nopass` disable authentication, and `toReplies()` leaks plaintext passwords** ([U.java:L45-L91](../../src/main/java/io/velo/acl/U.java#L45-L91), [U.java:L200-L212](../../src/main/java/io/velo/acl/U.java#L200-L212), [U.java:L336-L346](../../src/main/java/io/velo/acl/U.java#L336-L346)) |
| 🔴 HIGH | Perf/Memory | **Hot-path allocations, redundant per-key lookups, and locale-sensitive decoding in `U.checkCmdAndKey`** ([U.java:L598-L653](../../src/main/java/io/velo/acl/U.java#L598-L653), [Category.java:L39-L53](../../src/main/java/io/velo/acl/Category.java#L39-L53), [RKey.java:L43-L53](../../src/main/java/io/velo/acl/RKey.java#L43-L53)) |
| 🔴 HIGH | Error/Resource | **Unchecked bounds & broken input validation in ACL rule parsers and `AclUsers` ring buffer** ([RCmd.java:L145-L160](../../src/main/java/io/velo/acl/RCmd.java#L145-L160), [RPubSub.java:L48-L63](../../src/main/java/io/velo/acl/RPubSub.java#L48-L63), [U.java:L379-L437](../../src/main/java/io/velo/acl/U.java#L379-L437), [AclUsers.java:L224-L272](../../src/main/java/io/velo/acl/AclUsers.java#L224-L272)) |
| 🟠 MED | Concurrency | **Global `static synchronized` ACL audit log contends on network event loops & mixes static state into `AclUsers`** ([AclUsers.java:L95-L104](../../src/main/java/io/velo/acl/AclUsers.java#L95-L104), [AclUsers.java:L222-L298](../../src/main/java/io/velo/acl/AclUsers.java#L222-L298)) |
| 🟠 MED | Architecture | **Leaky freeze/immutability guarantees in `U`, mutable rule objects, and exposed mutable `Category` lists** ([U.java:L179-L195](../../src/main/java/io/velo/acl/U.java#L179-L195), [Category.java:L16-L24](../../src/main/java/io/velo/acl/Category.java#L16-L24), [RCmd.java:L23-L36](../../src/main/java/io/velo/acl/RCmd.java#L23-L36)) |
| 🟠 MED | Maintainability | **959-line boilerplate static initializer in `Category.java` and duplicated ACL rule parsing** ([Category.java:L63-L1021](../../src/main/java/io/velo/acl/Category.java#L63-L1021), [U.java:L397-L434](../../src/main/java/io/velo/acl/U.java#L397-L434)) |
| 🟠 MED | Error/Resource | **`loadAclFile` drops exception causes/stack traces & `AclInvalidRuleException` is inconsistently unused** ([AclUsers.java:L107-L146](../../src/main/java/io/velo/acl/AclUsers.java#L107-L146), [AclInvalidRuleException.java:L6-L13](../../src/main/java/io/velo/acl/AclInvalidRuleException.java#L6-L13)) |
| 🟡 LOW | API/Style | **Obsolete no-op API, duplicate methods, wildcard imports, and ACL-to-persist coupling** ([AclUsers.java:L73-L104](../../src/main/java/io/velo/acl/AclUsers.java#L73-L104), [LogRow.java:L10-L30](../../src/main/java/io/velo/acl/LogRow.java#L10-L30)) |

---

### 3.12 `io.velo.dyn` + `dyn/src/**` — Grade `C`
**Scope:** 19 files, 4,084 LOC | **Findings:** 4 HIGH, 3 MEDIUM, 1 LOW

**Strengths:** Global `@CompileStatic` enforcement via `ASTTransformationCustomizer`; careful stale-epoch cutover guards in `ClusterxCommand.setslot()`; clean `CommandRegistry` delegation in [CommandCommand.groovy](../../dyn/src/io/velo/command/CommandCommand.groovy).

**Hotspots:** [ClusterxCommand.groovy](../../dyn/src/io/velo/command/ClusterxCommand.groovy) (1,589 LOC; `setslot()` 215 LOC), [ManageCommand.groovy](../../dyn/src/io/velo/command/ManageCommand.groovy) (1,136 LOC; `manageInOneSlot()` 297 LOC), [InfoCommand.groovy](../../dyn/src/io/velo/command/InfoCommand.groovy) (395 LOC), [CachedGroovyClassLoader.java](../../src/main/java/io/velo/dyn/CachedGroovyClassLoader.java) (196 LOC).

| Sev | Category | Finding & Key Locations |
| :-: | :--- | :--- |
| 🔴 HIGH | Concurrency | **Broken slot-thread routing for 11 `manage` subcommands, blocking `.get()` on eventloops, and unhandled async gate in `setslot()`** ([ManageCommand.groovy:L89-L100](../../dyn/src/io/velo/command/ManageCommand.groovy#L89-L100), [ManageCommand.groovy:L200-L382](../../dyn/src/io/velo/command/ManageCommand.groovy#L200-L382), [ClusterxCommand.groovy:L48-L73](../../dyn/src/io/velo/command/ClusterxCommand.groovy#L48-L73), [ClusterxCommand.groovy:L1385-L1475](../../dyn/src/io/velo/command/ClusterxCommand.groovy#L1385-L1475)) |
| 🔴 HIGH | Concurrency | **Publish-order race in `RefreshLoader`, unbounded Metaspace cache, and stale `@CompileStatic` wrapper hot-reload bug** ([RefreshLoader.java:L34-L99](../../src/main/java/io/velo/dyn/RefreshLoader.java#L34-L99), [CachedGroovyClassLoader.java:L94-L195](../../src/main/java/io/velo/dyn/CachedGroovyClassLoader.java#L94-L195)) |
| 🔴 HIGH | Error/Resource | **Unchecked argument parsing, null/bounds hazards, and Parquet file path-traversal vector** ([ClusterxCommand.groovy:L220-L237](../../dyn/src/io/velo/command/ClusterxCommand.groovy#L220-L237), [ClusterxCommand.groovy:L1106-L1161](../../dyn/src/io/velo/command/ClusterxCommand.groovy#L1106-L1161), [ManageCommand.groovy:L950-L970](../../dyn/src/io/velo/command/ManageCommand.groovy#L950-L970), [CommandCommand.groovy:L186-L187](../../dyn/src/io/velo/command/CommandCommand.groovy#L186-L187)) |
| 🔴 HIGH | Architecture | **God-class bloat in `ClusterxCommand` (1,589 LOC) and `ManageCommand` (1,136 LOC)** ([ClusterxCommand.groovy:L30-L1589](../../dyn/src/io/velo/command/ClusterxCommand.groovy#L30-L1589), [ManageCommand.groovy:L42-L1136](../../dyn/src/io/velo/command/ManageCommand.groovy#L42-L1136)) |
| 🟠 MED | Perf/Memory | **Repeated `SystemInfo`/`Pattern` allocations, O(N²) slot lookup, and blocking I/O on eventloops** ([InfoCommand.groovy:L242-L245](../../dyn/src/io/velo/command/InfoCommand.groovy#L242-L245), [CommandCommand.groovy:L248-L264](../../dyn/src/io/velo/command/CommandCommand.groovy#L248-L264), [ClusterxCommand.groovy:L1556-L1585](../../dyn/src/io/velo/command/ClusterxCommand.groovy#L1556-L1585)) |
| 🟠 MED | Maintainability | **Boilerplate wrapper duplication, mixed `INFO` line endings, and incomplete `ConfigCommand` semantics** ([InfoCommand.groovy:L172-L191](../../dyn/src/io/velo/command/InfoCommand.groovy#L172-L191), [ConfigCommand.groovy:L48-L53](../../dyn/src/io/velo/command/ConfigCommand.groovy#L48-L53), [CommandCommandHandle.groovy:L8-L10](../../dyn/src/io/velo/script/CommandCommandHandle.groovy#L8-L10)) |
| 🟠 MED | Error/Resource | **Unclosed `Jedis` handles in `ext/tools`, fire-and-forget async mutations, and production `assert`** ([DoMockData.groovy:L10-L28](../../dyn/src/ext/tools/DoMockData.groovy#L10-L28), [DoWarmUpKeyBuckets.groovy:L10-L24](../../dyn/src/ext/tools/DoWarmUpKeyBuckets.groovy#L10-L24), [ManageCommand.groovy:L567-L626](../../dyn/src/io/velo/command/ManageCommand.groovy#L567-L626)) |
| 🟡 LOW | API/Style | **Excessive `@VisibleForTesting` surface, stray `dyn/src/Test.groovy`, and wildcard imports** ([Test.groovy:L1-L5](../../dyn/src/Test.groovy#L1-L5), [ClusterxCommand.groovy:L20](../../dyn/src/io/velo/command/ClusterxCommand.groovy#L20), [CachedGroovyClassLoader.java:L3-L18](../../src/main/java/io/velo/dyn/CachedGroovyClassLoader.java#L3-L18)) |

---

### 3.13 `io.velo.metric` + `io.velo.monitor` + `io.velo.task` — Grade `B-`
**Scope:** 8 files, 630 LOC | **Findings:** 2 HIGH, 5 MEDIUM, 2 LOW

**Strengths:** Compact, readable, single-purpose classes; recent concurrency hardening in event-loop schedulers (`arm()` reactor handoff, `Throwable` guards, bind-before-publish); clean unregister handles in `SimpleGauge`; defensive cadence normalization in `TaskChain`.

**Hotspots:** [TaskRunnable.java](../../src/main/java/io/velo/task/TaskRunnable.java) (161 LOC), [BigKeyTopK.java](../../src/main/java/io/velo/monitor/BigKeyTopK.java) (121 LOC), [SimpleGauge.java](../../src/main/java/io/velo/metric/SimpleGauge.java) (120 LOC).

| Sev | Category | Finding & Key Locations |
| :-: | :--- | :--- |
| 🔴 HIGH | Concurrency | **Non-atomic check-then-act in `TaskRunnable.addOneSlotIfCharged` allows duplicate `OneSlot` registration** ([TaskRunnable.java:L28-L74](../../src/main/java/io/velo/task/TaskRunnable.java#L28-L74)) |
| 🔴 HIGH | Concurrency | **Unsynchronized `BigKeyTopK` `PriorityQueue` races across slot-worker writes and monitoring reads** ([BigKeyTopK.java:L52-L120](../../src/main/java/io/velo/monitor/BigKeyTopK.java#L52-L120)) |
| 🟠 MED | Error/Resource | **`SimpleGauge.collect()` lacks per-getter fault isolation, null guards, and label-arity validation** ([SimpleGauge.java:L85-L120](../../src/main/java/io/velo/metric/SimpleGauge.java#L85-L120)) |
| 🟠 MED | API/Style | **`SimpleGauge.set()` keys gauges only by metric name, silently overwriting distinct label series** ([SimpleGauge.java:L44-L57](../../src/main/java/io/velo/metric/SimpleGauge.java#L44-L57)) |
| 🟠 MED | Perf/Memory | **`BigKeyTopK.add()` and `remove()` perform O(k) linear scans and allocations on write/delete hot paths** ([BigKeyTopK.java:L86-L111](../../src/main/java/io/velo/monitor/BigKeyTopK.java#L86-L111)) |
| 🟠 MED | Concurrency | **Scheduler visibility, shutdown, and double-arming inconsistencies across `PrimaryTaskRunnable`/`TaskRunnable`** ([PrimaryTaskRunnable.java:L15-L68](../../src/main/java/io/velo/task/PrimaryTaskRunnable.java#L15-L68), [TaskRunnable.java:L109-L146](../../src/main/java/io/velo/task/TaskRunnable.java#L109-L146)) |
| 🟠 MED | Architecture | **Raw mutable internal collections leaked via public getters** ([BigKeyTopK.java:L55-L57](../../src/main/java/io/velo/monitor/BigKeyTopK.java#L55-L57), [TaskChain.java:L22-L24](../../src/main/java/io/velo/task/TaskChain.java#L22-L24), [SimpleGauge.java:L39-L42](../../src/main/java/io/velo/metric/SimpleGauge.java#L39-L42)) |
| 🟡 LOW | Error/Resource | **`System.out.println` lifecycle logging & unguarded static OSHI usage** ([RuntimeCpuCollector.java:L10-L22](../../src/main/java/io/velo/monitor/RuntimeCpuCollector.java#L10-L22), [PrimaryTaskRunnable.java:L73-L76](../../src/main/java/io/velo/task/PrimaryTaskRunnable.java#L73-L76), [TaskRunnable.java:L157-L161](../../src/main/java/io/velo/task/TaskRunnable.java#L157-L161)) |
| 🟡 LOW | Maintainability | **Incomplete error-isolation boundary & missing input validation** ([TaskChain.java:L30-L87](../../src/main/java/io/velo/task/TaskChain.java#L30-L87), [BigKeyTopK.java:L77-L95](../../src/main/java/io/velo/monitor/BigKeyTopK.java#L77-L95)) |

---

### 3.14 `io.velo.tools` + `extend` + `ingest` + `mock` + `perf` — Grade `C+`
**Scope:** 7 files, 2,592 LOC | **Findings:** 3 HIGH, 5 MEDIUM, 1 LOW

**Strengths:** Clean testable `execute(args, out, err)` API, Java 21 records, and `try-with-resources` `Files.walk` in [TestFieldAccessCheck.java](../../src/main/java/io/velo/tools/TestFieldAccessCheck.java); compact utility APIs in `ByPassGetSet`, `BetaExtend`, and `ParquetGroupToValue`.

**Hotspots:** [TestFieldAccessCheck.java](../../src/main/java/io/velo/tools/TestFieldAccessCheck.java) (1,844 LOC; `analyzeGroovyFile()` 255 LOC), [E2ePerfTestMultiNetWorkerServer.java](../../src/main/java/io/velo/perf/E2ePerfTestMultiNetWorkerServer.java) (318 LOC), [ZippedLongArray.java](../../src/main/java/io/velo/extend/ZippedLongArray.java) (241 LOC), [ParquetGroupToValue.java](../../src/main/java/io/velo/ingest/ParquetGroupToValue.java) (83 LOC).

| Sev | Category | Finding & Key Locations |
| :-: | :--- | :--- |
| 🔴 HIGH | Error/Resource | **`ZippedLongArray` suffers from 3-bit length overflow, `Long.MIN_VALUE` corruption, and missing bounds checks** ([ZippedLongArray.java:L49-L66](../../src/main/java/io/velo/extend/ZippedLongArray.java#L49-L66), [ZippedLongArray.java:L95-L143](../../src/main/java/io/velo/extend/ZippedLongArray.java#L95-L143), [ZippedLongArray.java:L195-L235](../../src/main/java/io/velo/extend/ZippedLongArray.java#L195-L235)) |
| 🔴 HIGH | Error/Resource | **`ParquetGroupToValue` crashes on null/optional or nested Parquet fields and emits unescaped/broken CSV** ([ParquetGroupToValue.java:L30-L42](../../src/main/java/io/velo/ingest/ParquetGroupToValue.java#L30-L42), [ParquetGroupToValue.java:L52-L83](../../src/main/java/io/velo/ingest/ParquetGroupToValue.java#L52-L83)) |
| 🔴 HIGH | Architecture | **`TestFieldAccessCheck` is a 1,844-LOC god class in `src/main/java` depending on shaded Groovy internals** ([TestFieldAccessCheck.java:L25-L30](../../src/main/java/io/velo/tools/TestFieldAccessCheck.java#L25-L30), [TestFieldAccessCheck.java:L1533-L1843](../../src/main/java/io/velo/tools/TestFieldAccessCheck.java#L1533-L1843)) |
| 🟠 MED | Concurrency | **Unsynchronized cross-thread publication, broken thread-local routing, and unchecked arity in perf server** ([E2ePerfTestMultiNetWorkerServer.java:L58-L62](../../src/main/java/io/velo/perf/E2ePerfTestMultiNetWorkerServer.java#L58-L62), [E2ePerfTestMultiNetWorkerServer.java:L236-L311](../../src/main/java/io/velo/perf/E2ePerfTestMultiNetWorkerServer.java#L236-L311)) |
| 🟠 MED | Error/Resource | **`TestFieldAccessCheck` silently ignores Groovy parse failures and leaks inner variable scopes** ([TestFieldAccessCheck.java:L1537-L1545](../../src/main/java/io/velo/tools/TestFieldAccessCheck.java#L1537-L1545), [TestFieldAccessCheck.java:L1623-L1661](../../src/main/java/io/velo/tools/TestFieldAccessCheck.java#L1623-L1661)) |
| 🟠 MED | Perf/Memory | **Redundant re-inflation in `ZippedLongArray.add()` & uncached hierarchy BFS in `TestFieldAccessCheck`** ([ZippedLongArray.java:L59-L85](../../src/main/java/io/velo/extend/ZippedLongArray.java#L59-L85), [TestFieldAccessCheck.java:L1035-L1127](../../src/main/java/io/velo/tools/TestFieldAccessCheck.java#L1035-L1127)) |
| 🟠 MED | Architecture | **Test-only mocks, perf harness, and unused experimental code pollute `src/main/java`; `InMemoryGetSet` ignores slot isolation** ([ByPassGetSet.java:L11-L12](../../src/main/java/io/velo/mock/ByPassGetSet.java#L11-L12), [InMemoryGetSet.java:L13-L36](../../src/main/java/io/velo/mock/InMemoryGetSet.java#L13-L36)) |
| 🟠 MED | Maintainability | **Extensive duplication in `TestFieldAccessCheck` & `E2ePerfTestMultiNetWorkerServer`, plus dead code in `ZippedLongArray`** ([TestFieldAccessCheck.java:L1373-L1464](../../src/main/java/io/velo/tools/TestFieldAccessCheck.java#L1373-L1464), [ZippedLongArray.java:L145-L167](../../src/main/java/io/velo/extend/ZippedLongArray.java#L145-L167)) |
| 🟡 LOW | API/Style | **Import-order violations, unchecked generic arrays, `System.out` usage, and minor visibility gaps** ([E2ePerfTestMultiNetWorkerServer.java:L3-L40](../../src/main/java/io/velo/perf/E2ePerfTestMultiNetWorkerServer.java#L3-L40), [ParquetGroupToValue.java:L3-L10](../../src/main/java/io/velo/ingest/ParquetGroupToValue.java#L3-L10)) |

---

## 4. Prioritized Remediation Roadmap

### P0 — Immediate Safety, Security & Data-Corruption Fixes
1. **Close Security & Crash Vectors**:
   - Remove or strictly test-gate the `"xh!"` branch in [KeyHash.java:L45-L78](../../src/main/java/io/velo/KeyHash.java#L45-L78).
   - Separate the `noPass` boolean flag from credentials in [U.java:L45-L91](../../src/main/java/io/velo/acl/U.java#L45-L91) and stop emitting plaintext passwords in `toReplies()`.
   - Remove `PROT_EXEC` from [LocalPersist.java:L48](../../src/main/java/io/velo/persist/LocalPersist.java#L48).
   - Canonicalize and confine Parquet paths in [ManageCommand.groovy:L950-L970](../../dyn/src/io/velo/command/ManageCommand.groovy#L950-L970).
2. **Fix Silent Data Corruption & Protocol Bugs**:
   - Replace `Math.abs`/`Math.log10` in [BulkReply.java:L114-L131](../../src/main/java/io/velo/reply/BulkReply.java#L114-L131) with exact integer formatting.
   - Add strict length/depth caps and 64-bit bounds in [RESP.java:L143-L173](../../src/main/java/io/velo/decode/RESP.java#L143-L173) and [HttpHeaderBody.java:L162-L204](../../src/main/java/io/velo/decode/HttpHeaderBody.java#L162-L204).
   - Fix `BigStringNoMemoryCopy` `ByteBuf` ownership and `arrayOffset()` handling in [RESP.java:L175-L197](../../src/main/java/io/velo/decode/RESP.java#L175-L197) and [RequestDecoder.java:L181-L206](../../src/main/java/io/velo/decode/RequestDecoder.java#L181-L206).
   - Fix `BlockingList` reversal ([BlockingList.java:L554-L560](../../src/main/java/io/velo/command/BlockingList.java#L554-L560)), 32-bit WAL offset overflow ([Wal.java:L521-L899](../../src/main/java/io/velo/persist/Wal.java#L521-L899)), restart marker loss & odd WAL-group starvation ([MetaChunkSegmentFlagSeq.java:L333-L374](../../src/main/java/io/velo/persist/MetaChunkSegmentFlagSeq.java#L333-L374), [OneSlot.java:L1297-L1312](../../src/main/java/io/velo/persist/OneSlot.java#L1297-L1312)), `RedisList` 16-bit truncation ([RedisList.java:L150-L153](../../src/main/java/io/velo/type/RedisList.java#L150-L153)), `RDBParser` bounds/zipmap framing ([RDBParser.java:L156-L235](../../src/main/java/io/velo/rdb/RDBParser.java#L156-L235)), and `ZippedLongArray` overflow/corruption ([ZippedLongArray.java:L49-L66](../../src/main/java/io/velo/extend/ZippedLongArray.java#L49-L66)).

### P1 — Concurrency, Thread-Boundary & Resource Lifecycle Hardening
1. **Enforce Slot-Thread & Async Callback Discipline**: Snapshot parsed arguments before returning `AsyncReply` futures (`MGroup`, `ZGroup`, `RGroup`, `PGroup`); route `LGroup.lmpop()`, 11 `ManageCommand` subcommands, and `ClusterxCommand` mutations onto owning slot reactors; remove blocking `.get()` and synchronous Jedis I/O from ActiveJ event loops; await/chain cross-slot store and `setslot()` durability futures.
2. **Close Visibility & Lock Contention Gaps**: Publish immutable snapshots for `SeqBinlog`, `MultiShard`, `BigKeyTopK`, `FailoverManager`, `VeloUserDataInSocket`, and `RefreshLoader`; make `TaskRunnable.addOneSlotIfCharged` atomic; move per-slot `fsync` out of `RoleController`'s global monitor.
3. **Eliminate JNI, FD & Pool Leaks**: Close RocksDB `WriteBatch`/`WriteOptions`/`Options` and synchronize DB shutdown in `KeyAnalysisHandler`; use atomic temp+`fsync`+rename in `MultiShard.saveMeta()` and `DynConfig`; synchronize `JedisPoolHolder.cleanUp()` and close all RDB/Jedis handles on error paths.

### P2 — Architectural Decomposition & Duplication Elimination
1. **Break Up God Classes**: Extract focused subcomponents from `OneSlot`, `MultiWorkerServer`, `BaseCommand`, `SocketInspector`, `RoleController`, `ClusterxCommand`, `ManageCommand`, and `FailoverManager`; split command handlers by Redis domain/type rather than initial letter and remove the 5 empty stub groups (`N`/`O`/`Q`/`V`/`Y`).
2. **Consolidate Duplicated Core Logic**: Share blocking-waiter orchestration across `BlockingList`/`BlockingZSet`/`BGroup`, unify `SegmentBatch`/`SegmentBatch2`, and extract the 4-way Zstd/CRC header codec in `io.velo.type`.
3. **Reduce Hot-Path Allocations**: Pre-normalize ACL command/category bitmasks in `U.checkCmdAndKey`, eliminate double UTF-8 encoding in `io.velo.type`, and stream big-string chunks in `io.velo.repl.v2`.

### P3 — Hygiene, Packaging & `AGENTS.md` Style Alignment
1. **Clean Up Production/Test Boundaries**: Move `io.velo.mock`, `io.velo.perf`, `io.velo.tools`, and `io.velo.test.tools` out of `src/main` into test/tool source sets; replace `@TestOnly` branches in `FailoverManager`/`OneSlot` with DI seams.
2. **Resolve Remaining Style & Serialization Hygiene**: Replace all 52 wildcard imports and 56 `System.out`/`err` calls with explicit imports and SLF4J; fix Jackson round-trip serialization for `TmpEndpointsStatus`/`OneEndpointStatus`; isolate per-getter exceptions and label keying in `SimpleGauge`; bound `CachedGroovyClassLoader` Metaspace growth and fix `@CompileStatic` wrapper hot-reload staleness.
