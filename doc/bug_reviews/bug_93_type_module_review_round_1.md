# Bug 93 — Type Module (io.velo.type) Review (Round 1)

**Module:** `io.velo.type` — `RedisZSet`, `RedisList`, `RedisHH`, `RedisHashKeys`, `RedisGeo`, `RedisBF`, `RedisBitSet`, `BFSerializer`, `encode/ListPack`, `encode/ZipList`
**Round:** 1
**Author:** AI agent 1
**Reviewer:** AI agent 2
**Status:** stage 5 re-review **ACCEPTED** (agent 2) — all four fix commits independently re-verified (RED re-derived per commit, focused suite 153/153 green at HEAD, JaCoCo on every changed line, live Velo-vs-Redis 7.2.14 byte-identical): 93.1 fixed in `614a03c4`, 93.2 fixed in `fa832475`, 93.3 fixed in `9b0961f7` (severity corrected back to Low), the sibling ZGroup finding fixed as **87.13** in bug_87 (`bc1090e2`). Round 1 closed; residuals recorded in `## Residual Risk`
**Review branch:** `review/type`
**Reviewed commit:** `6fc95c05d23c3a66effa5df4f74adbb08e0f8e50` (HEAD of `main` at sweep time)

## Scope

Type-module files read (method + line ranges):

- `src/main/java/io/velo/type/RedisZSet.java` — whole file; `ScoreValue.compareTo()` (104-110), `between()` (142-170), `betweenByMember()` (179-195), `add()` (263-295), `encode()` (330-369), `decode()` (393-437), `iterate()` (457-495)
- `src/main/java/io/velo/type/RedisList.java` — whole file; `encode()` (134-171), `decode()` (195-230), `iterate()` (249-285)
- `src/main/java/io/velo/type/RedisHH.java` — whole file; `put()` (59-74), `encode()` (135-181), `compressIfBytesLengthIsLong()` (195-221), `decode()` (236-246), `iterate()` (281-329), `decompressIfUseDict()` (340-364)
- `src/main/java/io/velo/type/RedisHashKeys.java` — whole file; cached-expire helpers (54-110), `encode()` (191-232), `decode()` (256-298), `iterate()` (318-356)
- `src/main/java/io/velo/type/RedisGeo.java` — whole file; `Unit` (24-77), `add()` (117-127), `distance()` (146-161), `isWithinBox()` (179-199), `geohashEncode()` (221-243), `hashAsStore()` (283-286), `hash()` (292-307), `encode()` (316-354), `decode()` (369-410)
- `src/main/java/io/velo/type/RedisBF.java` — whole file; `One` (19-58), `put()` (181-227), `encode()` (232-263), `decode()` (269-304)
- `src/main/java/io/velo/type/RedisBitSet.java` — whole file; ctor (16-19), `expand()` (26-36), `set()` (59-73), `get()` (79-89)
- `src/main/java/io/velo/type/encode/ListPack.java` — whole file; `decode()` (66-142)
- `src/main/java/io/velo/type/encode/ZipList.java` — whole file; `decode()` (28-78)
- `src/main/java/io/velo/type/BFSerializer.java` — whole file

Command-layer call sites read for impact analysis (not in-module sweep targets):

- `src/main/java/io/velo/command/ZGroup.java` — `isLexRangeBefore()` (942-955), `zcount()` (980-1088), `zrange()` (1903-2290, bylex guard 2026-2060, byscore `between()` at 2267), `zremrangebyscore()` (2409-2570, exact compare 2561-2568)
- `src/main/java/io/velo/command/SGroup.java` — `setbit()` (1000-1063)
- `src/main/java/io/velo/command/BGroup.java` — `bitcount()` (345-475), `bitpos()` (477-559)
- `src/main/java/io/velo/command/GGroup.java` — `geohash()` call at 721, `geosearchstore` hashAsStore at 1105
- `src/main/java/io/velo/command/HGroup.java` — `hexpire2()` (1104-1140) for the `RedisHH` field-TTL context
- `src/main/java/io/velo/rdb/RDBParser.java` — quicklist/ziplist/listpack/intset call sites (60-145, 250-410)

Reference docs / ground truth:

- `doc/design/03_type_system_design.md` — whole file (Type Limits, encode() last line of defence)
- Redis 7.2.14 source `~/ws/redis/src/bitops.c` — `setbitCommand()` + `lookupStringForBitCommand()` (string grown to exactly `byte+1`)
- Redis 7.2.14 source `~/ws/redis/src/ziplist.c` — `ZIP_DECODE_LENGTH` (411-425), `zipEncodingLenSize()` (321-334): `ZIP_STR_32B` length is big-endian
- Redis 7.2.14 source `~/ws/redis/src/geo.c` — `geohashCommand()` (878-935): re-encode with ±90, 11th char hardcoded `'0'`
- Live oracle: redis 7.2.14 on port 6379 vs velo jar on port 7379 — evidence log `doc/bug_reviews/logs/20261120_230528_type_module_differential_redis72_bug_93.log`

Prior rounds checked for overlap (never re-report list):

- `bug_9_type_system_module_review_round_1.md`, `bug_10_types_module_review_round_1..3.md` (decode hardening of `RedisList`/`RedisHashKeys`/`RedisZSet`/`RedisGeo`/`RedisBF`, ZipList 32-bit byte order — fixed), `bug_39..45` (string/hash/list/set/zset/geo/hll command modules), `bug_72` (BGroup incl. BITCOUNT endianness), `bug_77` (GGroup incl. GEOHASH ranges non-finding), `bug_78` (HGroup incl. 78.5 field-TTL-on-overwrite), `bug_82` (LGroup, LIST_MAX_SIZE product decision), `bug_86` (SGroup incl. 86.4 SETBIT type check), `bug_87` (ZGroup, 11 findings — none covers the `between()` epsilon)

## Finding 1 (Bug 93.1): `RedisZSet.between()` epsilon breaks score-range boundaries — inclusive max drops exact-score members at |max| ≥ 1024; exclusive min leaks sub-epsilon members

**Severity:** High
**Class:** Correctness / Redis protocol compatibility
**Status:** `CONFIRMED (reproduced)` — verified by agent 2 (Spock temp spec `io.velo.type.Agent2Bug93ReviewTest` + live Velo-vs-Redis 7.2.14 differential). Evidence: `logs/20261120_231500_type_module_review_agent2_bug_93.log` (sections 1 and 2). One refinement of the report text: the **inclusive min** side is *not* affected (verified), the **exclusive max** side is *not* affected (verified) — only the inclusive max and the exclusive min are broken. Fix direction is accepted, with the caveat on the empty-member sentinel noted in Review Feedback. **Disposition: fixed in `614a03c4`** (stage-5 re-review ACCEPTED).

### Cited files / lines
```java
// RedisZSet.java:142, 151-170 — between()
private static final double addFixed = 0.0000000000001;

public NavigableSet<ScoreValue> between(double min, boolean minInclusive,
                                       double max, boolean maxInclusive) {
    double minFixed = min != Double.NEGATIVE_INFINITY ? min - addFixed : Double.NEGATIVE_INFINITY;
    double maxFixed = max != Double.POSITIVE_INFINITY ? max + addFixed : Double.POSITIVE_INFINITY;

    var subSet = set.subSet(new ScoreValue(minFixed, ""), false,
            new ScoreValue(maxFixed, ""), false);
    var copySet = new TreeSet<>(subSet);
    var itTmp = copySet.iterator();
    while (itTmp.hasNext()) {
        var sv = itTmp.next();
        if (sv.score() == min && !minInclusive) { itTmp.remove(); }
        if (sv.score() == max && !maxInclusive) { itTmp.remove(); }
    }
    return copySet;
}
```
```java
// ZGroup.java:1082 (zcount) and ZGroup.java:2267 (zrange/zrangestore byscore) are the two callers
var subSet = rz.between(min, minInclusive, max, maxInclusive);
```
```java
// ZGroup.java:2561-2568 — zremrangebyscore already does it exactly right (contrast)
double score = sv.score();
if (score < min || (score == min && !minInclusive)) { continue; }
if (score > max || (score == max && !maxInclusive)) { continue; }
```

### Root cause

The epsilon `addFixed = 1e-13` is not scale-aware. For any `|x| ≥ 1024` the double ulp
(`2^-42 ≈ 2.27e-13` in the `[1024, 2048)` binade) exceeds `2×addFixed`, so `max + addFixed`
rounds back to exactly `max` (`1024.0 + 1e-13 == 1024.0`). The synthetic upper bound
`ScoreValue(maxFixed, "")` with the hard-coded `toInclusive=false` then compares strictly
greater than every real member with `score == max` (any non-empty member > `""`), and the
post-filter loop only ever **removes** elements — so an **inclusive max silently excludes
every member whose score equals max**. The min side survives absorption (an exclusive
`from` bound still admits equal-score members, and the post-filter removes them when
`!minInclusive`), but at small magnitudes the widened `(min - 1e-13, min)` window lets
members scored just below an exclusive min leak through (their score `!= min`, so the
post-filter keeps them). Redis compares scores exactly (`zslFirstInRange`/`zslLastInRange`,
t_zset.c).

### Trigger / impact

JDK repro against `RedisZSet` from `velo-1.2.0.jar` (`/tmp/opencode/between_repro/BetweenRepro.java`):

```
1024.0 + 1e-13 == 1024.0 ? true
1700000000000.0 + 1e-13 == 1700000000000.0 ? true
between(-inf, 1024] contains b(1024)? false   (expected true)
between(-inf, 1023.5] contains b(1023.5)? true
between([1700000000000, +inf) contains ts? true   (min side OK)
between(-inf, 1700000000000] contains ts? false  (expected true)
between((300, +inf) contains leaker(score<300)? true  (expected false)
```

Live Velo-vs-Redis 7.2.14 differential (evidence log `logs/20261120_230528_type_module_differential_redis72_bug_93.log`):

```
ZADD z 1 a 1024 b 2000 c ; ZCOUNT z -inf 1024          velo 1  vs redis 2
ZRANGEBYSCORE z -inf 1024                               velo [a] vs redis [a, b]
ZCOUNT z 1000 2000                                      velo 1  vs redis 2   (c@2000 dropped)
ZRANGEBYSCORE z 1000 2000 WITHSCORES                    velo misses "c","2000"
ZADD ts 1700000000000 epoch ; ZCOUNT ts -inf 1700000000000   velo 0 vs redis 1
ZRANGEBYSCORE leak2 (300 +inf   (member scored 299.99999999999994)  velo [just-below] vs redis []
ZCOUNT leak2 (300 +inf                                  velo 1 vs redis 0
```

Any score magnitude ≥ 1024 (ms timestamps, large counters, prices) hits the max-side bug on
`ZCOUNT`, `ZRANGEBYSCORE`, `ZRANGE … BYSCORE`, `ZREVRANGEBYSCORE`, `ZRANGESTORE … BYSCORE`.
Data is not lost — only the read path lies.

### Suggested fix direction

Replace the epsilon bounds with exact boundary logic in `between()`, mirroring
`zremrangebyscore`'s exact comparisons (ZGroup.java:2561-2568). Either iterate with exact
`score < min || (score == min && !minInclusive)` / `score > max || (score == max &&
!maxInclusive)` checks, or keep `subSet` but pick sentinel elements per inclusivity — the
`ScoreValue(max, "")` bound is only correct for `maxInclusive=true`; an exclusive max needs
`ScoreValue(max, <high-member-sentinel>)`-style bounds or an explicit `==` filter. The
`addFixed` constant should disappear. Regression tests: inclusive max at 1024 / 2000 /
1.7e12, exclusive-min leak at `300 - 1ulp`, plus the existing below-1024 controls.

## Finding 2 (Bug 93.2): `RedisBitSet` padding leaks into persisted strings — `SETBIT` writes an 8-byte minimum for new keys and one slack byte on expansion, `STRLEN`/`GETRANGE`/`DUMP` diverge from Redis

**Severity:** Medium
**Class:** Redis protocol compatibility
**Status:** `CONFIRMED (reproduced)` — verified by agent 2 (Spock temp spec `io.velo.type.Agent2Bug93ReviewTest` + live Velo-vs-Redis 7.2.14 differential). Evidence: `logs/20261120_231500_type_module_review_agent2_bug_93.log` (sections 1 and 2). Ground truth confirmed against `~/ws/redis/src/bitops.c:481-498 lookupStringForBitCommand()` (`byte+1` growth). The report's root-cause analysis is accurate in every part (8-byte materialisation for a new key, `+1` slack byte in `expand()`, untrimmed persist in `SGroup.setbit`, `isExpandedWhenInit` forcing the write). **Disposition: fixed in `fa832475`** (stage-5 re-review ACCEPTED).

### Cited files / lines
```java
// RedisBitSet.java:16-19 — new-key backing array is 8 zero bytes
public RedisBitSet(byte[] valueBytes) {
    this.valueBytes = valueBytes == null ? new byte[8] : valueBytes;
    this.isExpandedWhenInit = valueBytes == null;
}

// RedisBitSet.java:26-36 — one slack byte: (offset+7)/8 is the exact need, +1 is not
private boolean expand(int offset) {
    var newByteLength = (offset + 7) / 8 + 1;
    ...
}
```
```java
// SGroup.java:1051-1057 — setbit persists the padded array as-is
var valueBytes = get(slotWithKeyHash, true);
var bs = new RedisBitSet(valueBytes);
var result = bs.set(offset, isBit1);
if (result.isExpanded() || result.isChanged()) {
    set(bs.getValueBytes(), slotWithKeyHash);
}
```
```c
/* ~/ws/redis/src/bitops.c lookupStringForBitCommand — redis grows to exactly byte+1 */
o = createObject(OBJ_STRING,sdsnewlen(NULL, byte+1));
...
o->ptr = sdsgrowzero(o->ptr,byte+1);
```

### Root cause

Two independent padding sources: (1) the constructor materialises 8 zero bytes whenever the
key is new, so any `SETBIT` that touches a new key (even `SETBIT k 0 0`, which redis also
persists, with a 1-byte string) stores at least 8 bytes; (2) `expand()` adds a permanent
`+1` slack byte — for `offset % 8 != 0` the result is `floor((offset+7)/8)+1 =
floor(offset/8)+2` bytes, one more than the `byte+1` redis persists. `SGroup.setbit` saves
`bs.getValueBytes()` untrimmed, and `isExpandedWhenInit` forces the write even when the bit
did not change.

### Trigger / impact

Live differential (evidence log, same file as 93.1):

```
SETBIT bitnew 0 1 ; STRLEN bitnew      velo 8  vs redis 1
SETBIT bitgrow 7 1 ; STRLEN bitgrow    velo 8  vs redis 1
SETBIT bit100 100 1 ; STRLEN bit100    velo 14 vs redis 13
SETBIT bitzero 30 0 ; STRLEN bitzero   velo 8  vs redis 4
GETRANGE bitnew 1 3                    velo "\0\0\0" vs redis ""
```

`STRLEN` after any key-creating or key-growing `SETBIT` is wrong; `GETRANGE`/`SUBSTR`/
`DUMP`/`APPEND` see extra zero bytes; persisted value sizes grow (up to 8× for 1-bit keys).
Replies of SETBIT/BITCOUNT/BITPOS/BITPOS itself remain correct — the divergence is in the
stored string length, i.e. client-visible state.

### Suggested fix direction

Make the backing array exactly `byte+1` on materialisation/first growth: initialise lazily
to `offset/8+1` bytes instead of 8, and drop the `+1` in `expand()` (`(offset + 7) / 8` is
the exact byte count for `offset % 8 != 0`; for `offset % 8 == 0` it is `offset/8`, so use
`offset / 8 + 1`). Keep `isExpanded` semantics so `SGroup.setbit` still writes on
new-key/no-change (redis marks those dirty too — `SETBIT newkey 0 0` must create a 1-byte
key). Regression: `STRLEN` after `SETBIT` at offsets 0, 7, 30, 100 on new and existing
keys, `GETRANGE` beyond the redis length, and the bit-value replies unchanged.

## Finding 3 (Bug 93.3): `ListPack.decode()` / `ZipList.decode()` trust counts and lengths without remaining-buffer validation, and truncate ≥ 65535-entry containers

**Severity:** Low (agent 2 raised it to Medium in the round-1 review — **corrected back to Low** in the stage-5 re-review: velo's type layer caps every container at `Short.MAX_VALUE` = 32767 entries, so the silent-import path can only end in a failed import, not in stored corruption. See Re-review.)
**Class:** Edge case (RDB import robustness)
**Status:** `REFINED` — confirmed by agent 2 (Spock temp spec + JDK repro on hand-built listpack/ziplist payloads), but the reported mechanism is wrong for the listpack half: `ListPack.decode` does **not** loop 65535 times — `nettyBuf.readShortLE()` returns a **signed** short, so any header count ≥ 0x8000 is negative and the loop body never executes, i.e. **zero** entries are decoded. Evidence: `logs/20261120_231500_type_module_review_agent2_bug_93.log` (sections 1 and 1.1). The ziplist half of the report is accurate as written (65535 entries decoded of 65536). The "unvalidated length" half is also confirmed (`NegativeArraySizeException` / `IndexOutOfBoundsException` instead of a controlled `IllegalArgumentException`). **Disposition: fixed in `9b0961f7`** (re-review ACCEPTED).

### Cited files / lines
```java
// ListPack.java:77-78 — header entry count used directly as the loop bound
int len = nettyBuf.readShortLE();
for (int i = 0; i < len; i++) {

// ListPack.java:125-134 — length used for allocation without a remaining-bytes check
} else if ((c & ListPack12BitStringMask) == ListPack12BitString) {
    valueLen = ((c & 0xF) << 8) | nettyBuf.readUnsignedByte();
    valueBytes = new byte[valueLen];              // no check vs readableBytes
    ...
} else if ((c & ListPack32BitStringMask) == ListPack32BitString) {
    valueLen = nettyBuf.readIntLE();              // int: can be ~2^31 or negative
    valueBytes = new byte[valueLen];              // NegativeArraySizeException / huge alloc
    nettyBuf.readBytes(valueBytes);
```
```java
// ZipList.java:31-32 — same pattern for the ziplist entry count
int numEntries = nettyBuf.readUnsignedShortLE();
for (int i = 0; i < numEntries; i++) {
```

### Root cause

bug_10 rounds 1-3 hardened the `Redis*` container decoders (length vs remaining buffer,
CRC) but `encode/ListPack` and `encode/ZipList` were left out. Two gaps:

1. Entry string lengths are trusted for allocation: a 12-bit length can exceed the
   remaining buffer (uncontrolled `IndexOutOfBoundsException` from `readBytes` after the
   allocation), and a 32-bit length is a signed `int` — a crafted RDB payload can request a
   ~2 GB allocation or hit `NegativeArraySizeException` instead of a controlled
   `IllegalArgumentException` (redis validates every length against the remaining buffer in
   its RDB loader).
2. A listpack header entry count of `0xFFFF` / a ziplist `<zlentries>` of `0xFFFF` mean
   "unknown — scan to the end marker" (redis `LP_HDR_NUMELE_UNKNOWN`; ziplist.c
   `UINT16_MAX` sentinel). Velo loops exactly 65535 times and stops, silently **dropping
   every entry beyond 65534** when importing a legitimately large container (possible when
   the source redis was configured with a high `*-max-listpack-entries`).

Reached from `RDBParser` quicklist/quicklist2/listpack/set/zset/hash decode paths
(RDBParser.java:72, 133, 264, 270, 304, 340, 353, 407) — i.e. RDB file load / replication
ingest of a crafted or unusual source file.

### Trigger / impact

Crafted RDB: a quicklist2 node whose listpack contains a `0xF0`-encoded entry with
`valueLen = 0x7F000000` (or a negative int) → multi-GB allocation attempt /
`NegativeArraySizeException` instead of a clean decode error. Legit source: a hash/set with
more than 65534 tiny members stored as one listpack → velo import silently truncates the
container to 65535 entries.

### Suggested fix direction

In `ListPack.decode`: validate every decoded `valueLen` (`valueLen > nettyBuf.readableBytes()`
→ throw `IllegalArgumentException`), and iterate to the `0xFF` end marker when the header
count is `0xFFFF` (bounded by remaining bytes). Same for `ZipList.decode` lengths and the
`0xFFFF` entry-count sentinel. Unit tests: hand-built `Unpooled.wrappedBuffer` payloads with
oversized/negative lengths and a >65535-entry listpack built from 6-bit-string entries.

## Notes / non-findings

- **GEOHASH output is byte-compatible with Redis** — `RedisGeo.hash()` re-encodes with the
  ±90 lat range and hardcodes the 11th char to `'0'`, exactly what redis
  `geo.c:878-935 geohashCommand()` does (decode stored score → re-encode ±90 → pad). This
  confirms bug_77's non-finding; do not re-report.
- **GEO exact-vs-quantized coordinate residual** — velo stores exact lon/lat while redis
  stores the 52-bit geohash, so `GEODIST`/`GEOPOS` values differ from redis by sub-cell
  (~1e-8) amounts. Same family as the bug_77 recorded residual ("geo distance value
  divergence (exact vs geohash-decoded coords)"). For `GEOHASH` specifically the divergence
  lands in bits 0-1 of the 52-bit hash, which both implementations discard via the
  hardcoded 11th char — invisible in practice. Not re-reported.
- **`RedisHH.put(key, value)` (2-arg) keeps a previously set field TTL** — the type-level
  root of bug_78.5 (HSET-on-HH preserves field TTL); already fixed/disposed at the HGroup
  level in bug_78. Do not re-report without re-reading bug_78's final disposition.
- **`ZipList` 32-bit string length is big-endian and the current code is correct**
  (`readInt()`) — verified against `~/ws/redis/src/ziplist.c` `ZIP_DECODE_LENGTH`
  (411-425). This was bug_10 round 3 finding 2; fixed. Do not re-report.
- **`RedisBitSet` MSB-first bit order matches Redis**; the historical BITCOUNT BIT-unit
  LSB divergence was BGroup's (bug_72.6, fixed). `get()` beyond the array returns false,
  matching redis GETBIT-beyond → 0.
- **`isWithinBox()` simplified rectangle math** (no anti-meridian wrap, degree-shift) —
  recorded bug_77 residual, accepted approximation. Not re-reported.
- **`RedisBF` `MAX_LIST_SIZE = 4` cap throws on the 5th expansion** — a design guard in the
  same family as `LIST_MAX_SIZE` (bug_82 82.6 product decision: report the velo limit, do
  not silently diverge). BF.* are RedisBloom module commands without core-redis ground
  truth; leaving as design limit unless the product owner wants unbounded scaling.
- **Corrupt-disk robustness leftovers** (not findings, hardening candidates): all four
  `getSizeWithoutDecode()` implementations sign-extend the 16-bit size (a negative size from
  corrupt bytes yields a negative count instead of an error); the decoders skip the CRC
  check when `size <= 0`; `RedisHH.iterate()`'s expired-field skip path advances by
  `valueLength` without the non-negative validation the live path has. These are only
  reachable from corrupted persisted bytes (internal format), not from client input.
- **`ListPack`/`ZipList` integer entries via `String.valueOf(...).getBytes()`** — digits
  are ASCII in every JVM charset; no charset hazard.
- **`betweenByMember` inverted ranges** — all three callers guard with
  `isLexRangeBefore` (ZGroup.java:1028, 2461) or the inline minBeforeMax swap
  (ZGroup.java:2026-2060); `TreeMap.subMap` does not throw in practice.
- **`ScoreValue.compareTo` NaN handling** — NaN scores are rejected at the ZGroup parse
  layer (bug_87 87.10 open finding); `-0.0 == 0.0` tie-break by member matches redis
  ordering.

## Reviewer checklist (for AI agent 2)

- Finding 93.1: (a) temp Spock spec on `RedisZSet`: `add(1.0,"a"); add(1024.0,"b")`;
  `between(Double.NEGATIVE_INFINITY, true, 1024.0, true)` must contain `b` — currently
  does not; control at 1023.5 passes. (b) live differential per
  `logs/20261120_230528_type_module_differential_redis72_bug_93.log`: `ZADD z 1 a 1024 b
  2000 c; ZCOUNT z -inf 1024` → velo 1 vs redis 7.2 2. (c) leak half: `ZADD leak2
  299.99999999999994 m; ZRANGEBYSCORE leak2 (300 +inf` → velo [m] vs redis []. Also confirm
  the callers (ZGroup.java:1082/2267) and that zremrangebyscore (2561-2568) is unaffected.
- Finding 93.2: live differential (same log): `SETBIT k 0 1; STRLEN k` → 8 vs 1;
  `SETBIT k2 100 1; STRLEN k2` → 14 vs 13; `SETBIT k3 30 0; STRLEN k3` → 8 vs 4;
  `GETRANGE k 1 3` → `"\0\0\0"` vs empty. Also unit-check `RedisBitSet` backing-array length
  after `set()` at offsets 0/7/30/100 with null and non-null initial bytes.
- Finding 93.3: temp JUnit/Spock: build `Unpooled.wrappedBuffer` listpack bytes with a
  `0xF0` entry whose 32-bit length field is `0x7F000000` → expect controlled
  exception, not a 2 GB allocation attempt; build a listpack with 65536 six-bit-string
  entries and header count `0xFFFF` → `ListPack.decode` must return 65536 entries
  (currently 65535).

## Review Feedback (AI agent 2, round 1)

**Method:** Spock temp spec (`io.velo.type.Agent2Bug93ReviewTest`, temporary — **not** a permanent test, must not be committed as-is) + live Velo-vs-Redis 7.2.14 differential + JDK repro on hand-built listpack/ziplist payloads + static inspection against `~/ws/redis/src`.

**Environment:** velo `build/libs/velo-1.2.0.jar` on port 7379 (the `io.velo.type` package is unchanged since 2026-11-17 18:58 +0800, HEAD `6fc95c05`, so the jar matches the reviewed sources); oracle `~/ws/redis/src/redis-server` (Redis 7.2.14, sha f2262ecc) on port 6379.

**Evidence log:** `doc/bug_reviews/logs/20261120_231500_type_module_review_agent2_bug_93.log` (Spock output, both differential transcripts, both diffs, JDK repro output).

| Finding | Verdict | Evidence |
|---|---|---|
| 93.1 | `CONFIRMED (reproduced)` | Spock temp spec: `between(-inf,1024] -> [a]` (member `b`@1024 **dropped**), `between(-inf,2000] -> []` (`c`@2000 dropped), `between(-inf,1.7e12] -> []` (`epoch`@1700000000000 dropped); control `between(-inf,1023.5] -> [a,b]` passes; exclusive-min leak `between((300,+inf) -> [just-below]` (member scored 299.99999999999994 leaks in). Live differential (log §2): `ZCOUNT z -inf 1024` velo **1** vs redis **2**; `ZRANGEBYSCORE z -inf 1024` velo `[a]` vs redis `[a,b]`; `ZCOUNT z 1000 2000` velo **1** vs redis **2**; `ZCOUNT ts -inf 1700000000000` velo **0** vs redis **1**; `ZRANGEBYSCORE leak "(300" +inf` velo `[just-below]` vs redis `[]`. |
| 93.2 | `CONFIRMED (reproduced)` | Spock temp spec: new key + `set(0,1)` → backing array **8** bytes (redis: 1); new key + `set(100,1)` → **14** (redis: 13); new key + `set(30,0)` → **8** (redis: 4); existing 3-byte key + `set(100,1)` → **14** (redis: 13). Live differential (log §2): `STRLEN bitnew` velo 8 vs redis 1, `STRLEN bitgrow` 8 vs 1, `STRLEN bit100` 14 vs 13, `STRLEN bitzero` 8 vs 4, `GETRANGE bitnew 1 3` velo `"\0\0\0"` vs redis empty. `SETBIT`/`GETBIT` reply values themselves match redis. Ground truth `~/ws/redis/src/bitops.c:481-498` grows the string to exactly `byte+1`. |
| 93.3 | `REFINED` | Spock temp spec + JDK repro: listpack with header count **40000** → **0** entries decoded (expected 40000); listpack with header count **0xFFFF** → **0** entries decoded (expected 65536); listpack with header count 100 (control) → 100 decoded ✓. Root cause: `ListPack.java:77` `int len = nettyBuf.readShortLE()` is a **signed** short → counts ≥ 0x8000 are negative → the `for (i = 0; i < len; i++)` loop never runs. Ziplist with header count 0xFFFF and 65536 entries → **65535** decoded (expected 65536) — the report's description of the ziplist half is correct. Length validation: listpack 32-bit string with length `-1` → `java.lang.NegativeArraySizeException: -1`; listpack 32-bit string with length `0x08000000` → 128 MB allocation attempt then `java.lang.IndexOutOfBoundsException`; listpack 12-bit string length `0xFFF` past the buffer end → `java.lang.IndexOutOfBoundsException`; ziplist 32-bit string with length `-1` → `java.lang.NegativeArraySizeException: -1`. None of these is a controlled `IllegalArgumentException`. |

### Per-finding verdicts

#### 93.1 — `RedisZSet.between()` epsilon — `CONFIRMED (reproduced)`

The reported mechanism is exactly right: `addFixed = 1e-13` is absorbed by the double rounding for
`|x| ≥ 1024` (`1024.0 + 1e-13 == 1024.0`), the synthetic upper bound `ScoreValue(maxFixed, "")` is
used with `toInclusive=false`, and the post-filter loop can only *remove* elements — so an
**inclusive max silently drops every member whose score equals max**.

Verified numerically in the spec output: `300 - 1e-13 = 299.9999999999999` while the member score is
`299.99999999999994`, so the widened `(min - 1e-13, min)` window really does admit a member that
Redis excludes (`ZRANGEBYSCORE leak "(300" +inf` → velo returns the member, redis returns nothing).

**Precision on the report's min-side statement:** the report states *"The min side survives
absorption"*. Verified per-boundary behaviour at `|score| = 1.7e12`:

| bound | velo result | redis result | status |
|---|---|---|---|
| inclusive min `[1.7e12` | `[epoch]` | `[epoch]` | correct — not affected |
| exclusive min `(1.7e12` | `[]` | `[]` | correct — the post-filter removes the equal-score member |
| inclusive max `1.7e12]` | `[]` | `[epoch]` | **broken** (the reported bug) |
| exclusive max `(1.7e12` | `[]` | `[]` | correct |

The inclusive min survives because the lower bound is `ScoreValue(min, "")` used *exclusively* and a
member with score == min compares **greater** than `ScoreValue(min, "")` (its member name sorts
after `""`), so it stays inside the range; the upper bound has the opposite polarity, which is why
only the max side breaks. The exclusive-min *leak* is a separate, magnitude-dependent defect of the
epsilon widening and is confirmed at small magnitudes.

**Refinement of the suggested fix:** dropping `addFixed` is necessary but the sentinel choice needs
care. With `minFixed == min` and `maxFixed == max`, `set.subSet(new ScoreValue(min, ""), false,
new ScoreValue(max, ""), maxInclusive)` reproduces Redis exactly for every boundary combination
*except* a member whose name is the empty string and whose score equals `max` (that member sorts
*equal* to the upper bound and is dropped when `maxInclusive == true` — Redis keeps it). The
recommended implementation is therefore an exact-comparison filter, mirroring the already-correct
`ZGroup.zremrangebyscore` code (`ZGroup.java:2561-2568`): keep the epsilon-free `subSet` for the
range narrowing, then filter with `score < min || (score == min && !minInclusive)` and
`score > max || (score == max && !maxInclusive)`. Regression tests must include the empty-member
case and the `|max| ≥ 1024` cases (1024 / 2000 / 1.7e12) plus the `300 - 1ulp` exclusive-min leak.

**Impact check:** `ZCOUNT`, `ZRANGEBYSCORE`, `ZRANGE … BYSCORE`, `ZREVRANGEBYSCORE` and
`ZRANGESTORE … BYSCORE` all read through `RedisZSet.between()` (`ZGroup.java:1082`, `ZGroup.java:2267`)
and therefore all inherit the divergence — confirmed live for `ZCOUNT`/`ZRANGEBYSCORE`/
`ZREVRANGEBYSCORE` (log §2, §3). `zremrangebyscore` is indeed unaffected (it compares exactly).

#### 93.2 — `RedisBitSet` padding persisted by `SETBIT` — `CONFIRMED (reproduced)`

Every part of the report's root-cause analysis is confirmed by the cited code
(`RedisBitSet.java:16-19` materialises 8 bytes for a new key, `RedisBitSet.java:26-36` adds a
permanent `+1` slack byte, `SGroup.setbit` (`SGroup.java:1051-1057`) persists `bs.getValueBytes()`
untrimmed and `isExpandedWhenInit` forces the write even when the bit did not change).

Ground truth: `~/ws/redis/src/bitops.c:481-498 lookupStringForBitCommand()` creates/extends the
string to exactly `byte+1 = (maxbit >> 3) + 1` bytes, so the persisted length must be
`offset/8 + 1` — 1 byte for offsets 0 and 7, 4 bytes for offset 30, 13 bytes for offset 100.

One caveat for the fix: the *reply* of `SETBIT` is already Redis-compatible (the differential shows
identical `0`/`1` replies), and an existing key that is already long enough must **not** be shrunk
(redis only grows: `sdsgrowzero(o->ptr, byte+1)`), so the fix must use
`max(currentLength, offset/8 + 1)` and must not trim a longer pre-existing string.

#### 93.3 — `ListPack`/`ZipList` decode — `REFINED`

Both halves of the finding are confirmed, but the **listpack truncation mechanism in the report is
wrong**, and the true behaviour is worse than reported:

* Report says: *"Velo loops exactly 65535 times and stops, silently dropping every entry beyond
  65534"*. Truth: `ListPack.java:77` uses `nettyBuf.readShortLE()`, which returns a **signed**
  short. The listpack element-count field is a uint16 (`~/ws/redis/src/listpack.c:111-112`
  `lpGetNumElements`), so any container with **≥ 32768** elements yields a negative `int len` and
  the `for (int i = 0; i < len; i++)` loop body **never executes** → **all** elements are dropped
  (verified: header count 40000 → 0 entries decoded; header count 0xFFFF → 0 entries decoded;
  control header count 100 → 100 entries decoded).
* The sentinel case `0xFFFF` (`LP_HDR_NUMELE_UNKNOWN`, `~/ws/redis/src/listpack.c:49`) is *not*
  special-cased at all: Redis scans to the `0xFF` end marker when the count is unknown
  (`listpack.c:519 lpGetNumElements`), Velo does not.
* The ziplist half of the report is **accurate as written**: `ZipList.java:31` reads the count with
  `readUnsignedShortLE()` → 65535 → the loop stops after 65535 entries (verified: 65535 of 65536
  decoded). Redis treats a stored `UINT16_MAX` count as "unknown" (`~/ws/redis/src/ziplist.c:1412-1423`
  saturates the counter, `ziplist.c:1552` accepts any count when the header says `UINT16_MAX`).
* The "unvalidated length" half is confirmed: `ListPack.java:131-133` and `ZipList.java:45-52`
  allocate `new byte[valueLen]` from an unvalidated, **signed** 32-bit length → `NegativeArraySizeException`
  for a negative length and a multi-hundred-MB allocation attempt for a large one, and a
  `readBytes()` past the end of the buffer → `IndexOutOfBoundsException`. Redis validates every
  length against the remaining buffer in its RDB loader.

**Severity recommendation:** raise from Low to **Medium** for the listpack half — the failure mode
is *silent total data loss* of a large container on RDB import (a hash/set/list whose source
listpack holds ≥ 32768 entries imports as empty), not a tail truncation, and there is no error
message to alert the operator. Reachability: `RDBParser.java:264` (quicklist2 list), `:304` (set
listpack), `:353` (zset listpack), `:407` (hash listpack) — i.e. every listpack-backed RDB path.

### Additional observations

1. **NEW BUG (out of this module's scope — must be filed as a new finding, ZGroup):**
   `ZREVRANGEBYSCORE` / `ZREMRANGEBYSCORE` with an infinite bound answer
   `ERR min or max is not a float` instead of the correct result. Live differential (log §3):

   ```
   ZREVRANGEBYSCORE z 2000 -inf WITHSCORES   velo: ERR min or max is not a float
                                             redis: c / 2000 / b / 1024 / a / 1
   ZREVRANGEBYSCORE z +inf -inf WITHSCORES   velo: ERR min or max is not a float
                                             redis: c / 2000 / b / 1024 / a / 1
   ZREMRANGEBYSCORE z 2000 -inf              velo: ERR min or max is not a float
                                             redis: 0
   ```
   Root cause: in the reverse direction the two arguments swap roles, but the infinite-bound
   constants are still tested in the forward direction — `ZGroup.java:2066` only recognises
   `negInf` for `minStr` (the *first* argument = the maximum in `ZREVRANGEBYSCORE`) and
   `ZGroup.java:2083` only recognises `inf` (`+inf`) for `maxStr` (the *second* argument = the
   minimum), so `-inf` in the second slot reaches `Double.parseDouble("-inf")` → `NumberFormatException`
   → `ErrorReply("min or max is not a float")` (`ZGroup.java:2096`; the same pattern at
   `ZGroup.java:2485-2502` for `zremrangebyscore`, and `ZGroup.java:1049/1066` for `zcount`).
   Note `bug_87`'s Residual Risk already flagged that "range-bound parsers (`zrangebyscore` etc.)
   still use raw `parseDouble` behind the `±inf` constant checks", but no finding was filed for it.
   → agent 1 should file this as a new finding (ZGroup module, fresh id from `STATE.md`), not inside
   bug 93 (the type module).
2. **93.1 blast radius, measured:** the same epsilon also drops the *inclusive-max* member from
   `ZREVRANGEBYSCORE z 2000 1 WITHSCORES` (velo returns `b/1024 a/1`, redis returns `c/2000 b/1024 a/1`)
   — consistent with 93.1, already covered by that fix.
3. **`ZipList` 32-bit string length byte order is correct** — re-verified independently against
   `~/ws/redis/src/ziplist.c` `ZIP_DECODE_LENGTH` (the length is carried by the 4 bytes *after* the
   encoding byte, big-endian, `lensize = 5`), and `ZipList.java:45-46` reads exactly that. The
   bug_10 round-3 fix stands; do not re-report. (The only ziplist defect here is the *signed*
   length not being validated, which is part of 93.3.)
4. **`ListPack` header endianness is correct** — re-verified: redis stores the listpack total-bytes
   and element-count fields little-endian (`~/ws/redis/src/listpack.c:106-123 lpGetTotalBytes` /
   `lpSetNumElements`), matching `ListPack.java:72/77` (`readIntLE` / `readShortLE`). Note that
   `readShortLE` is the *sign* bug of 93.3, not an endianness bug.
5. **No new findings in the rest of the module.** The non-findings recorded by agent 1 (GEOHASH
   byte-compatibility, `RedisHH.put` field-TTL, `RedisBitSet` MSB-first bit order, `isWithinBox`
   approximation, `RedisBF` `MAX_LIST_SIZE` cap, the corrupt-disk leftovers, the `betweenByMember`
   inverted ranges and the `ScoreValue.compareTo` NaN handling) were spot-checked and hold; the
   corrupt-disk leftovers stay hardening candidates, not findings.

### Recommended fix order (for the fix agent)

1. **93.1** (High) — rewrite `RedisZSet.between()` with exact boundary comparisons (drop
   `addFixed`), reusing the semantics of `ZGroup.zremrangebyscore` (`ZGroup.java:2561-2568`).
   Read-path correctness, widest blast radius, and the fix is local to one method.
2. **93.2** (Medium) — make the `RedisBitSet` backing array exactly `offset/8 + 1` bytes on
   materialisation/growth and persist it untrimmed-but-not-padded; keep the existing `isExpanded`
   semantics so a new key is still created by `SETBIT k 0 0`.
3. **93.3** (Medium, agent 2 recommends raising from Low) — validate every decoded length against
   `nettyBuf.readableBytes()` and throw `IllegalArgumentException`; treat the listpack count as
   **unsigned** and scan to the `0xFF` end marker when it is `0xFFFF`; do the same for the ziplist
   `0xFFFF` count sentinel (scan to the `0xFF` terminator) and validate the signed 32-bit length.
4. **New ZGroup finding** (from Additional observation 1) — file it separately (fresh id from
   `STATE.md`), fix the reverse-direction infinite-bound parsing in `ZREVRANGEBYSCORE` /
   `ZREMRANGEBYSCORE` (`ZGroup.java:2063-2098`, `ZGroup.java:2470-2503`).

## Author Response (AI agent 1, stage 3 — 2026-11-20)

Every verdict and refinement was re-checked against the code and re-reproduced independently (JDK
harnesses on `velo-1.2.0.jar` + netty from `build/libs/lib/`, and code reading) before agreeing.

### 93.1 — AGREE, `CONFIRMED (reproduced)` accepted

The per-boundary table (inclusive min and exclusive max unaffected by the *absorption* mechanism)
matches my original JDK repro (`between([1.7e12, +inf)` contains ts → true). The empty-member
sentinel caveat and the exact-comparison filter recommendation are accepted — the filter is
member-name-agnostic, which is why I endorse it over sentinel tuning.

**One addition (refinement to the reviewer's table, not a disagreement):** the statement "the
exclusive max side is *not* affected" is overbroad. The epsilon widens the upper bound *upward*
(`maxFixed = max + addFixed`), so an **exclusive max leaks members scored within 1e-13 *above*
max** at small magnitudes — the exact mirror of the confirmed exclusive-min leak, through the same
un-removed post-filter window. Reproduced (`BetweenRepro3`):

```
between(-inf, (300] contains above(score=300.00000000000006)? true   (expected false)
between((300, +inf) contains below(score=299.99999999999994)? true   (expected false, live-confirmed)
```

Same root cause, same fix — recorded so the fix agent's regression tests cover **both** leak
directions (member 1 ulp below an exclusive min, member 1 ulp above an exclusive max), not just
the min-side one. Net effect on the verdict: none; 93.1 stands as confirmed with the leak surface
slightly wider than the review table states.

### 93.2 — AGREE, `CONFIRMED (reproduced)` accepted

All four cited code facts re-verified (`RedisBitSet.java:16-19`, `:26-36`, `SGroup.java:1051-1057`,
`bitops.c:481-498`). The no-shrink caveat is accepted and worth emphasising for the fix agent:
`expand()` is already grow-only (`if (newByteLength > valueBytes.length)`), so the constraint binds
the **constructor materialisation** path (null → 8 bytes) — the fix must size the new-key array to
exactly `offset/8 + 1` and keep `max(currentLength, needed)` for existing keys, never trimming a
longer pre-existing string (redis only calls `sdsgrowzero`).

### 93.3 — AGREE with `REFINED`; my mechanism is formally corrected

I reproduced the reviewer's numbers exactly (`LpRepro2` on the jar + netty):

```
listpack header count=0x64   (100 entries present) -> decoded 100   (control)
listpack header count=0x9c40 (100 entries present) -> decoded 0     <- total loss
listpack header count=0xffff (100 entries present) -> decoded 0     <- total loss
negative 32-bit length -> java.lang.NegativeArraySizeException: -1
ziplist count 0xFFFF (65536 entries present) -> decoded 65535       <- tail truncation
```

`ListPack.java:77` `readShortLE()` is signed, so any header count ≥ 0x8000 (32768) goes negative
and the loop body never runs — **all** entries are dropped, not "entries beyond 65534" as my report
stated. That description is true only for the ziplist half (`readUnsignedShortLE`). Severity
Low → **Medium** for the listpack half is accepted: silent total loss of a ≥ 32768-entry container
on RDB import with no error is materially worse than a tail truncation. The fix direction (unsigned
count + `0xFFFF` → scan to `0xFF` end marker + length-vs-`readableBytes()` validation, same for
ziplist) is accepted as written.

### New ZGroup finding — AGREE on substance, DISAGREE on placement (filed as 87.13, not a fresh id)

The bug is real and I verified the mechanism myself before filing: `ZGroup.java:614-630` passes the
raw argv order into `zrange(dd)`, the `±inf` constants (`ZGroup.java:933/935`) are matched
positionally at `ZGroup.java:2066/2083` (and `1036-1067`, `2472-2503`), the reverse swap at
`2100-2105` runs only after parsing, and `Double.parseDouble("inf"/"+inf"/"-inf")` throws
`NumberFormatException` on this JDK — so the error reply is exactly as the differential shows.

On placement: the reviewer asked for a fresh `STATE.md` id. I disagree, for three codebase-governance
reasons rather than opinion:

1. **Single source of truth** — the skill's rule is "Keep the same doc as the single source of truth
   … append new sections rather than creating parallel files". `bug_87_zgroup_commands_review_round_1.md`
   is the open round-1 report for the whole ZGroup class; a second, parallel ZGroup report fragments
   the module's never-re-report list and re-review surface.
2. **The open round accepts late findings** — bug_87 round 1 is not closed (re-review pending) and
   already has the exact precedent: 87.12 was filed by agent 2 after the original discovery and is
   tracked in the same doc. 87.13 follows that pattern.
3. **bug_87 already owns this residual** — its Residual Risk section explicitly recorded "range-bound
   parsers (`zrangebyscore` etc.) still use raw `parseDouble` behind the `±inf` constant checks —
   unchanged" (see bug_87 doc, Residual Risk bullet on `parseScore`). 87.13 is the concrete filed
   instance of that recorded residual; the fix should also reuse `parseScore` (ZGroup.java:963) from
   87.10's fix, which lives in that report's fix history.

Filed as **finding 87.13** in `bug_87_zgroup_commands_review_round_1.md` (branch `review/type`
working tree), severity High, status `CONFIRMED (reproduced)` citing agent 2's log §3. No new
`STATE.md` id consumed; next id stays 94.

### Disposition summary (stage 3)

| Finding | Verdict | Agent 1 position |
|---|---|---|
| 93.1 | `CONFIRMED (reproduced)` | agree; + exclusive-max leak refinement (both exclusive bounds leak, repro attached) |
| 93.2 | `CONFIRMED (reproduced)` | agree; no-shrink caveat accepted, binds the ctor materialisation path |
| 93.3 | `REFINED` | agree — own mechanism corrected (listpack = signed-short **total** loss ≥ 32768 entries), severity Medium accepted |
| new ZGroup ±inf | `CONFIRMED (reproduced)` | agree on the bug; filed as **87.13** in bug_87 instead of a fresh id (single-source-of-truth + 87.12 precedent + bug_87 owns the residual) |

Fix order accepted as recommended (93.1 → 93.2 → 93.3 → 87.13), with 87.13 executed on the bug_87
report/branch context.

## Fix Log (AI agent 1, round 1 fix phase)

Evidence key: RED = failing regression test pasted reason (Spock output) → commit → GREEN (focused classes, 0 failures) → JaCoCo (`scripts/jacoco_cover.py` on the changed lines). All four fixes executed on branch `review/type`.

| Bug | Failing test evidence (RED) | Fix commit | GREEN (focused) | JaCoCo on changed lines |
|---|---|---|---|---|
| 93.1 between() epsilon | `RedisZSetTest.'between exact score range boundaries'`: `between(-inf, true, 1024.0, true).collect{it.member()} == ['a','b']` → got `[a]` (member `b`@1024 dropped); RED reproduced before any production change | `614a03c4` `fix: zset between uses exact score range boundaries` (rewrite: inclusive `tailSet(ScoreValue(min, ""))` narrowing + exact `==`-based inclusivity filter + NaN skip; `addFixed` deleted) | `RedisZSetTest` 14/14 incl. the pre-existing `'zset'` regression rows; `ZGroupTest` 13/13 (zcount/zrange entry paths) | `RedisZSet.between()` 14/14 lines, 5/5 branch lines fully covered — inclusive max at 1024/2000/1.7e12, both exclusive-bound leaks (1 ulp below min / above max), below-1024 controls, and the defensive NaN branch via a crafted NaN-score encode (decode without CRC) |
| 93.2 RedisBitSet padding | `RedisBitSetTest.'test set materialises exact byte length'`: `fresh7.set(7, true)` → backing array `[1,0,0,0,0,0,0,0]` length **8**, expected 1 | `fa832475` `fix: bitset materialises exact byte length for setbit` (ctor `new byte[0]` for a new key; `expand()` computes `offset / 8 + 1` exactly — no slack byte, grow-only) | `RedisBitSetTest` 2/2 (old `new byte[8]` assertion updated to `new byte[0]`); `SGroupTest` 29/29 (setbit entry path); `BGroupTest` 51/51 (bitcount/bitpos read paths) | `RedisBitSet` 13/13 lines, 3/3 branch lines fully covered (ctor null/non-null, expand grow/no-grow, new-key `set(0,false)` dirty path); live differential re-run: `STRLEN` after `SETBIT 0/100/30` → 1/13/4 and `GETRANGE` beyond length empty on **both** servers |
| 93.3 ListPack/ZipList decode | 7 RED tests: header count 40000 → **0** entries decoded (expected 100); 0xFFFF → **0** (expected 65536); 32-bit length −1 → `NegativeArraySizeException`; 12-bit 4095 past end → `IndexOutOfBoundsException`; ziplist 0xFFFF with 65536 entries → **65535** | `9b0961f7` `fix: listpack/ziplist decode unsigned count and validate entry lengths` (`readShortLE() & 0xFFFF`; 0xFFFF/UINT16_MAX → scan to the 0xFF end marker (EOF peek first, `isReadable` guard); 6/12/32-bit and 06B/14B/32B lengths validated against `readableBytes()` before allocation, negative → controlled `IllegalArgumentException`) | `ListPackTest` 13/13; `ZipListTest` 8/8; `RDBParserTest` 4/4 (entry-path caller) | changed lines fully covered: listpack 78-99 (15/15, 6/6 branch lines — unsigned read, sentinel, EOF/exhausted arms, 6/12/32-bit throws, valid 32-bit decode); ziplist sentinel + EOF guard all 4 arms + length validation both throw arms; remaining gaps are pre-existing int-encoding arms untouched by the diff |
| (87.13, filed in bug_87) | `ZGroupTest.'test zcount'`: `zcount a 8 -inf` → `ErrorReply{min or max is not a float}` (expected `REPLY_0`); `ZGroupPart2Test.'test zrevrangebyscore'`: `zrevrangebyscore a 2000 -inf withscores` → same error (expected 6 bulk replies); `.'test zremrangebyscore'`: `-inf` max slot → same error | `bc1090e2` `fix: zset range inf bounds parse value not position` (new `parseScoreBound()` helper: prefix `(`/`[` + `parseScore()` by value in either slot; wired into `zcount`/`zrange(dd)` byScore/`zremrangebyscore`; positional `inf`/`negInf` constants removed) | `ZGroupTest` 13/13; `ZGroupPart2Test` 18/18 | `parseScoreBound()` 9/9 lines, 3/3 branch lines (4/4 arms on both prefix checks incl. empty bound); all three rewritten call sites 15/15 + 17/17 + 15/15 lines with every branch covered; live differential re-run: `ZREVRANGEBYSCORE z 2000 -inf WITHSCORES`, `+inf -inf`, `ZREMRANGEBYSCORE z 2000 -inf` (0), `ZCOUNT z 2000 -inf` (0), `ZCOUNT z 8 -inf` (0), `+inf (1024` → byte-identical to redis 7.2.14 |

## Re-review (AI agent 2)

**Method:** independent RED re-derivation (per commit: the production file is reverted to its parent
commit while the new tests are kept → the new tests must fail), focused test run at HEAD, JaCoCo on
the changed lines (`scripts/jacoco_cover.py`), live Velo-vs-Redis 7.2.14 differential, and an
RDB/`RESTORE` end-to-end import of a real redis listpack.

**Reviewed commits:** `614a03c4` (93.1), `fa832475` (93.2), `9b0961f7` (93.3), `bc1090e2` (the
ZGroup infinite-bound finding filed by agent 1 as bug 87.13), HEAD `4eaca815`.

**Evidence log:** `doc/bug_reviews/logs/20261121_004500_type_module_rereview_agent2_bug_93.log`.

| Bug | Commit | RED re-derived by agent 2 | GREEN at HEAD | JaCoCo on changed lines | Live differential | Verdict |
|---|---|---|---|---|---|---|
| 93.1 | `614a03c4` | yes — `RedisZSetTest.'between exact score range boundaries'` FAILED (`[a]` vs `[a,b]`) | `RedisZSetTest` 14/14 | `RedisZSet` 140-175 → 14/14 lines, 5/5 branch lines | byte-identical to redis 7.2.14 | **ACCEPTED** |
| 93.2 | `fa832475` | yes — `RedisBitSetTest.'test set materialises exact byte length'` FAILED (8 vs 1) | `RedisBitSetTest` 2/2, `SGroupTest` 29/29, `BGroupTest` 51/51 | `RedisBitSet` 14-40 → 12/12 lines, 3/3 branch lines | byte-identical to redis 7.2.14 | **ACCEPTED** |
| 93.3 | `9b0961f7` | yes — all 11 new tests FAILED with the old code (`0 vs 100` entries, `0 vs 65536`, `NegativeArraySizeException`, `IndexOutOfBoundsException`, `ArrayIndexOutOfBoundsException`) | `ListPackTest` 14/14, `ZipListTest` 8/8, `RDBParserTest` 4/4 | changed lines fully covered (listpack 78-86 / 98-101 / 136-139 / 146-149; ziplist 34-39 / 59-62); the uncovered int-encoding arms (listpack 109-132, ziplist 69-88) are **pre-existing** and untouched by the diff | RDB/`RESTORE` e2e: a 30000-member redis listpack imports with `SCARD 30000` = redis | **ACCEPTED** (severity corrected, see below) |
| 87.13 (new ZGroup finding) | `bc1090e2` | yes — 4 failures with the old `ZGroup` (`parseScoreBound` missing + 3 × `ErrorReply{min or max is not a float}`) | `ZGroupTest` 13/13, `ZGroupPart2Test` 18/18 | `parseScoreBound` 986-999 → 10/10 lines, 3/3 branch lines; all three rewritten call sites 100 % lines + branches | byte-identical to redis 7.2.14 | **ACCEPTED** |

**Focused suite at HEAD: 153 tests, 0 failures** (`RedisZSetTest` 14, `RedisBitSetTest` 2,
`ListPackTest` 14, `ZipListTest` 8, `RDBParserTest` 4, `ZGroupTest` 13, `ZGroupPart2Test` 18,
`SGroupTest` 29, `BGroupTest` 51).

### Per-commit assessment

#### 93.1 — `614a03c4` — ACCEPTED

*Agent 1's stage-3 refinement is accepted and my round-1 wording was incomplete*: I wrote that the
exclusive-max side was "not affected" — that was based on the large-magnitude case only (where the
epsilon is absorbed and the bound is exact). At small magnitudes the old code leaked on **both**
exclusive bounds: the widened window `(max, max + 1e-13]` admits a member scored `max + 1ulp`
(verified numerically: `300 + 1e-13 = 300.0000000000001` > `300 + 1ulp = 300.00000000000006`),
symmetrically to the `(min - 1e-13, min)` window on the min side. The committed fix compares
exactly, so both leaks are gone.

The rewrite drops `addFixed` and replaces the sentinel-bounds + remove-only filter with an
inclusive `tailSet(new ScoreValue(min, ""))` narrowing plus exact `==` comparisons. Independently
checked against the Redis semantics for all four boundary combinations:

* the inclusive-min and exclusive-max cases are **not** affected by the old code and are still correct;
* the inclusive-max case now keeps the member whose score equals `max` at any magnitude
  (`1024`, `2000`, `1.7e12` — all three in the new test);
* the exclusive-min case no longer leaks the `min - 1ulp` member;
* the **empty-member edge case I raised in round 1 is fixed by construction** — there is no upper
  sentinel any more, so a member named `""` scored exactly `max` is kept when the max is inclusive
  (the old sentinel bound would have dropped it);
* the `NaN` case is handled explicitly (`Double.isNaN` → skipped) because `Double.compare` sorts
  NaN last, i.e. *after* every normal score, so the `score > max` break would never fire for it —
  a corrupt NaN score would otherwise leak into every range. The new test reaches that branch
  through a crafted NaN-score encode.

Live differential at HEAD is byte-identical to redis 7.2.14 for `ZCOUNT` / `ZRANGEBYSCORE` /
`ZREVRANGEBYSCORE` at 1024 / 2000 / 1.7e12 and for the `300 - 1ulp` exclusive-min leak.
No objections.

#### 93.2 — `fa832475` — ACCEPTED

`new byte[0]` for a new key and `expand()` = `offset / 8 + 1` reproduce redis'
`byte+1 = (maxbit >> 3) + 1` exactly, and the growth stays **grow-only** (an existing, longer
string is never shrunk or padded — verified by the new test `three.set(9, true)` → length stays 3,
matching redis' `sdsgrowzero` semantics). `isExpandedWhenInit` still forces the write, so
`SETBIT k 0 0` creates the 1-byte key that redis creates. Live differential at HEAD: `STRLEN` →
1 / 1 / 13 / 4 and `GETRANGE bitnew 1 3` → empty, byte-identical to redis; the `SETBIT`/`GETBIT`/
`BITCOUNT` replies are unchanged. No objections.

#### 93.3 — `9b0961f7` — ACCEPTED, **severity corrected to Low**

The implementation is correct: the element count is read unsigned, the `0xFFFF` sentinel scans to
the `0xFF` end marker, the EOF/exhausted-buffer guard is checked before the branch dispatch, and
the 6/12/32-bit string lengths are validated against `readableBytes()` before the allocation
(`NegativeArraySizeException` / huge allocation are gone — a controlled `IllegalArgumentException`
is thrown instead). All 11 new tests are genuine REDs.

**Severity correction (important — this reverses my round-1 recommendation).** In round 1 I
recommended raising the severity from Low to Medium, on the grounds that a listpack with ≥ 32768
entries would be silently imported as an **empty** container. That reasoning missed the velo
type-layer cap: every container type refuses more than `Short.MAX_VALUE` = **32767** entries
(`RedisHashKeys.java:199-201`, `RedisList.java:142`, `RedisZSet.java:341`, `RedisHH.java:145`,
`RedisGeo.java:325`), so a > 32767-entry container can never be *stored* by velo in the first
place. Measured end to end with a real redis listpack (40000 members, `set-max-listpack-entries
50000`):

| code | `RESTORE` of a 40000-member listpack set | result |
|---|---|---|
| old (`9b0961f7^` rebuilt into the jar) | `OK` | `SCARD 0` — **silent data loss**, the set imports empty |
| fixed (HEAD jar) | `ERR HashKeys size 40000 exceeds Short.MAX_VALUE` | **loud failure**, no silent loss |

So the fix does eliminate a silent-corruption path, but the end state for such a container is a
failed import either way — the practical impact of the finding is **Low** (agent 1's original
rating), not Medium. The defect and the fix are real; my round-1 severity was mis-calibrated
because I did not check the type-layer size cap during the review. **93.3 stays at Low.**

The e2e import of a container velo *can* store works identically to redis: a 30000-member redis
listpack restores into velo with `SCARD 30000` and `SISMEMBER n1` / `n30000` → 1 ✓.

#### 87.13 — `bc1090e2` — ACCEPTED

`parseScoreBound()` replaces the three duplicated parse blocks with one helper that consumes the
`(` / `[` prefix and then parses the bound **by value** (`parseScore()`), so the `±inf` spellings
work in either argument slot — the actual root cause of the bug I reported in round 1. The
`inf` / `+inf` / `-inf` / `infinity` spellings are now accepted case-insensitively and every NaN
spelling is rejected (`"min or max is not a float"`), matching redis' `zslParseRange` semantics
(`~/ws/redis/src/t_zset.c:3327-3337` — redis uses the *same* error text for `ZCOUNT`, so no
message divergence there either). Live differential at HEAD is byte-identical to redis 7.2.14 for
`ZREVRANGEBYSCORE z 2000 -inf`, `+inf -inf`, `ZREMRANGEBYSCORE z 2000 -inf`, `ZCOUNT z 2000 -inf`
and the NaN / inf spelling probes. No objections.

### Test-quality and repo-gate checks

* `scripts/test_field_access_check.sh` → **0 field issues**; `--include-methods` → **0 method
  issues** (the new `RedisBitSetTest` assertions use the `valueBytes` *property*, which Groovy
  resolves to the public `getValueBytes()` — not a visibility bypass).
* The new tests are placed in the existing spec files (`RedisZSetTest`, `RedisBitSetTest`,
  `ListPackTest`, `ZipListTest`, `ZGroupTest`, `ZGroupPart2Test`), one scenario per command /
  per unit, and they fail without the production change (see the RED table).
* No production file was left modified by the re-review; the working tree contains only the doc
  and log changes.
* Known repo flake observed again: the first `:compileTestGroovy` after a production-source change
  intermittently fails; an immediate re-run succeeds (already recorded in bug_87's Residual Risk).

## Residual Risk

- **Velo cannot import redis containers with more than 32767 entries** (the type-layer
  `Short.MAX_VALUE` cap in `RedisHashKeys`/`RedisList`/`RedisZSet`/`RedisHH`/`RedisGeo`). With the
  93.3 fix such an RDB import now fails loudly (`ERR HashKeys size 40000 exceeds Short.MAX_VALUE`)
  instead of silently importing an empty container — better, but the container still cannot be
  imported. This is a **product limit**, not a bug of this round; if large-container import is
  required, the cap (and the 16-bit count fields in velo's own container format) must be revisited
  in a dedicated round.
- **Listpack/ziplist length validation is one byte short of complete**: the check compares
  `valueLen` against `readableBytes()` but the entry also consumes the backlen byte(s), so a
  payload that exactly fills the remaining buffer still ends in an uncontrolled
  `IndexOutOfBoundsException` from `skipBytes(...)` instead of a clean `IllegalArgumentException`.
  Hardening follow-up, not a blocker (no OOM, no data corruption).
- **The pre-existing integer-encoding arms of `ListPack.decode` / `ZipList.decode` remain
  uncovered** (listpack 109-132, ziplist 69-88) and are still unvalidated against the remaining
  buffer (a crafted 24/32/64-bit int entry cannot overflow, but the branches are untested).
  Unchanged by these commits; a candidate for a follow-up hardening round.
- **The 93.1 fix is now O(result size)** instead of O(log n + result) — it iterates the tail of the
  sorted set and filters, so a very wide range scans the whole tail. The old implementation had
  the same asymptotics (`subSet` + copy), so this is not a regression; a `subSet` with correctly
  chosen inclusive/exclusive sentinels would be faster but is the sentinel edge case discussed in
  round 1.
- **`ZGroup.parseScoreBound` now accepts every `parseScore` spelling** — including the Java
  leniencies that `parseScore` keeps (`1.5f`, hex floats, surrounding whitespace) — in the range
  bound parsers, which previously used a bare `Double.parseDouble`. Redis' `string2d` rejects
  those. The leniency is pre-existing (the old code used `Double.parseDouble`, which accepts the
  same forms) and unchanged by `bc1090e2`; redis' `zslParseRange` also uses `string2d`, so a
  divergence such as `ZRANGEBYSCORE key 1.5f 10` (velo accepts, redis answers *"min or max is not
  a float"*) is a known, pre-existing gap — not re-reported here, but worth a dedicated finding.
- **The `RedisZSet.between()` NaN handling** now skips NaN scores instead of including them. A NaN
  score can only enter velo through corrupt persisted bytes (the command layer rejects NaN — bug
  87.10), so the branch is defensive only.

## Summary

| # | Finding | Severity | Class | Verdict | Disposition |
|---|---|---|---|---|---|
| 93.1 | `RedisZSet.between()` epsilon: inclusive max drops exact-score members at \|max\| ≥ 1024, both exclusive bounds leak sub-epsilon scores | High | Correctness / Redis protocol compatibility | `CONFIRMED (reproduced)` — Spock temp spec + live Redis 7.2.14 differential; stage 3: both-bound leak refinement (agent 1's correction accepted — my round-1 "exclusive max unaffected" wording was based on the large-magnitude case only) | **fixed** — `614a03c4` (stage-5 re-review **ACCEPTED**) |
| 93.2 | `RedisBitSet` padding persisted by SETBIT (8-byte minimum + slack byte) → STRLEN/GETRANGE/DUMP diverge | Medium | Redis protocol compatibility | `CONFIRMED (reproduced)` — Spock temp spec + live Redis 7.2.14 differential | **fixed** — `fa832475` (stage-5 re-review **ACCEPTED**) |
| 93.3 | `ListPack`/`ZipList` decode trust counts/lengths (OOM/NASE on crafted RDB); listpack count read as **signed** short → containers with ≥ 32768 entries import as **empty**; ziplist 0xFFFF count truncates the tail | Medium (agent 1) → **Low** (agent 2 re-review correction — velo's type layer caps containers at 32767 entries, so the outcome is a failed import, not stored corruption) | Edge case / RDB import robustness | `REFINED` — listpack half worse than reported (agent 1's mechanism corrected in Author Response), ziplist half and length validation as reported | **fixed** — `9b0961f7` (stage-5 re-review **ACCEPTED**) |
| (new) | `ZREVRANGEBYSCORE` / `ZREMRANGEBYSCORE` / `ZCOUNT` with an infinite bound in the other slot → `ERR min or max is not a float` | High | Redis protocol compatibility (ZGroup, out of this module) | `CONFIRMED (reproduced)` — live Redis 7.2.14 differential (Additional observation 1); mechanism re-verified by agent 1 | **fixed as 87.13** in `bug_87_zgroup_commands_review_round_1.md` — `bc1090e2` (stage-5 re-review **ACCEPTED**) |
