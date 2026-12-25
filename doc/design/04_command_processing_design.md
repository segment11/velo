# Velo Command Processing Design

## Overview

A request passes through two distinct execution stages, and it is important not to conflate them:

1. **Net worker** — [`MultiWorkerServer`](/home/kerry/ws/velo/src/main/java/io/velo/MultiWorkerServer.java) owns the
   socket, decodes, gates, dispatches, encodes the reply, and writes it.
2. **Slot worker** — [`RequestHandler`](/home/kerry/ws/velo/src/main/java/io/velo/RequestHandler.java) owns command
   execution, dispatching into the A-Z command-group classes under
   [`src/main/java/io/velo/command`](/home/kerry/ws/velo/src/main/java/io/velo/command).

There are 26 command groups, one per initial letter: `AGroup` through `ZGroup`.

## Pipeline Entry Point

The real entry point is `MultiWorkerServer.consumer(...)`, not `RequestHandler`:

```java
// MultiWorkerServer.java:841-850
return socket -> {
    var byteBufSupplier = ChannelSuppliers.prefetch(8, ChannelSuppliers.ofAsyncSupplier(socket::read, socket));
    BinaryChannelSupplier.of(byteBufSupplier)
            .decodeStream(new RequestDecoder())
            .mapAsync(pipeline -> handlePipeline(pipeline, socket, (short) slotNumber))
            .streamTo(ChannelConsumers.ofSocket(socket));
};
```

One decode produces a **pipeline** of `Request` objects, not a single request. `handlePipeline`
(`MultiWorkerServer.java:698`) then:

1. parses slots for every request in the pipeline, on the net worker thread, using
   `requestHandlerArray[0].parseSlots(request)` (`MultiWorkerServer.java:703-706`) — safe because `parseSlots` only
   computes slot numbers and key hashes, it does not touch slot data
2. splits the pipeline into segments at connection-state commands via `handlePipelineSegmented`
   (`MultiWorkerServer.java:731`). `isConnectionStateCommand` (`MultiWorkerServer.java:685`) matches `auth`, `hello`,
   `readonly`, and `readwrite`. These act as barriers: the barrier's reply is awaited before later requests run,
   so that socket-level state changes are visible to them.
3. coalesces all replies into a single `ByteBuf` via `allPipelineByteBuf` (`MultiWorkerServer.java:809`)

## Net Worker Stage

`handleRequest(request, socket)` (`MultiWorkerServer.java:503`) runs in this exact order:

| # | Check | Location | Result |
|---|---|---|---|
| 1 | replication request | `:504` | `handleReplRequest(...)` |
| 2 | `quit` | `:509-511` | `handleQuit` closes the socket, replies `OK` |
| 3 | auth gate | `:513-517` | `NO_AUTH` unless cmd is `auth` or `hello` |
| 4 | ACL check | `:519-531` | `ACL_PERMIT_LIMIT` / `ACL_PERMIT_KEY_LIMIT`, plus `AclUsers.recordAclLog` |
| 5 | `shutdown` | `:533-535` | `handleShutdown`, arg-validated, runs on a daemon thread after 100ms |
| 6 | `echo` / `ping` | `:537-540` | `handleFast` replies `BulkReply` / `PongReply`; wrong arity replies `WRONG_NUMBER` here directly (redis-aligned, `handleFast` bypasses the `serializeReply` FORMAT refinement) — **never reaches a command group** |
| 7 | readonly connection | `:542-544` | `READONLY` for write commands |
| 8 | cluster slot check | `:546-552` | `checkClusterSlot` → `CLUSTER_SLOT_NOT_SET` / `CLUSTER_SLOT_CROSS_SHARDS` / `MOVED` |
| 9 | cross-worker detection | `:554-571` | sets `request.isCrossRequestWorker` when a multi-key request spans slot workers |
| 10 | reply mode | `:577-579` | `ByteBuf.empty()` when `replyMode != ReplyMode.on` |
| 11 | dispatch to slot worker | `:597-608` | see [Thread Handoff](#thread-handoff) |

Steps 3 and 4 are the real authentication/authorization path. ACL command and key permission checking is **not**
performed in `RequestHandler.handle`; it happens here through `request.isAclCheckOk()`
(`Request.java:97-110` → `U.checkCmdAndKey`).

## Thread Handoff

```java
// MultiWorkerServer.java:614-625
RequestHandler targetHandler;
int i;
if (firstSlot == Request.SLOT_CAN_HANDLE_BY_ANY_WORKER) {   // -1: ping, echo, hello, auth, ...
    i = new Random().nextInt(requestHandlerArray.length);
    targetHandler = requestHandlerArray[i];
} else {
    i = firstSlot % requestHandlerArray.length;
    targetHandler = requestHandlerArray[i];
}

var otherNetWorkerEventloop = slotWorkerEventloopArray[i];
return getByteBufPromiseByOtherEventloop(request, socket, targetHandler, otherNetWorkerEventloop);
```

`Request.getSingleSlot()` (`Request.java:208`) returns `-1` (`SLOT_CAN_HANDLE_BY_ANY_WORKER`) when the slot list is
null or empty, in which case any slot worker is eligible. Otherwise the worker is chosen as `slot % workerCount`.

The actual submit (`MultiWorkerServer.java:666-676`) bridges both synchronous `Reply` and deferred `AsyncReply`
results directly back to the net-worker reactor in a single hop:

```java
var p = Promise.ofFuture(targetEventloop.<Reply>submit(cb -> {
    try {
        switch (targetHandler.handle(request, socket)) {
            case null -> cb.accept(null, null);
            case Reply reply -> cb.accept(reply, null);
            case AsyncReply asyncReply -> asyncReply.pipeTo(cb);
        }
    } catch (Throwable t) {
        cb.accept(null, t instanceof Exception ex ? ex : new RuntimeException(t));
    }
}));
```

**Special case:** when `slotWorkers == 1 && netWorkers == 1`, the slot worker reuses the net worker eventloop
(`isReuseNetWorkerEventloop = true`, set at `MultiWorkerServer.java:1041-1052`). In that configuration
`RequestHandler.handle` is called inline on the net worker at `MultiWorkerServer.java:595-612`, routing `Reply`
through `serializeReply` and `AsyncReply` through `transferAsyncReply`.

Replication requests use the same handoff, keyed on `replRequest.getSlot()` (`MultiWorkerServer.java:488-496`).

`RequestHandler` instances are created one per slot worker (`MultiWorkerServer.java:1711-1713`):

```java
var list = new RequestHandler[slotWorkers];
for (int i = 0; i < slotWorkers; i++) {
    list[i] = new RequestHandler((byte) i, (byte) slotWorkers, (short) slotNumber, snowFlakes[i], config);
}
```

## Slot Parsing

`RequestHandler.parseSlots(Request)` (`RequestHandler.java:234`) is called from the net worker, using the
read-only `commandGroups` parser table on `requestHandlerArray[0]`. It:

- returns a synthetic single-slot entry for replication requests
- returns a fresh **empty** `ArrayList<>(0)` for `echo`, `ping`, `quit`, `hello`, `auth` (`RequestHandler.java:244-251`),
  which is what makes those commands eligible for any worker
- lowercases the first command byte; returns early if it is outside `a-z`
- has a special case: if the group is `GGroup` and the first argument starts with the `x_repl` dispatch prefix, it
  re-parses through `XGroup`'s slot logic instead (`RequestHandler.java:267-278`)
- otherwise delegates to `commandGroup.parseSlots(cmd, data, slotNumber)`

Commands describe their key positions explicitly in `parseSlots(...)`. Common patterns:

- first argument is the key
- alternating key/value arguments
- source and destination keys for copy/move/store commands

The result is stored on the request as `Request.slotWithKeyHashList`.

## Dispatch Model

`RequestHandler` separates slot-parsing, synchronous fast-path execution, and general A–Z command execution into
three distinct roles (`RequestHandler.java:136-215`):

1. **Read-only parser table (`commandGroups[26]`):**
   ```java
   // RequestHandler.java:136, 223-225
   private final BaseCommand[] commandGroups = new BaseCommand[26];
   public BaseCommand getA_ZGroupCommand(byte firstByte) {
       return commandGroups[firstByte - 'a'];
   }
   ```
   `initCommandGroups()` (`RequestHandler.java:144-182`) populates one instance per letter `a`–`z` strictly for
   stateless `parseSlots(...)` lookups (used by net workers and `CommandCommand.groovy`). `handle()` never calls
   `resetContext(...)` on `commandGroups[]`.
2. **Dedicated synchronous `GET` / 3-arg `SET` shortcuts (`reuseGGroup`, `reuseSGroup`):**
   Allocated as private instances separate from `commandGroups[]` (`RequestHandler.java:178-181`). Because single-key
   `GET` and 3-arg `SET` run completely synchronously on the owning slot worker and never return `AsyncReply`, reusing
   these two private instances avoids per-request allocation on the hottest path while remaining isolated from all
   async commands. The `SET` shortcut clears `reuseSGroup.bigStringNoMemoryCopy = null` in `finally`
   (`RequestHandler.java:586`).
3. **Per-request `BaseCommand` allocation for all A–Z commands (`createCommandGroup(...)`):**
   ```java
   // RequestHandler.java:593-603
   var firstByte = data[0][0];
   if (firstByte >= 'A' && firstByte <= 'Z') { firstByte += 32; }
   if (firstByte < 'a' || firstByte > 'z') { return ErrorReply.FORMAT; }
   var commandGroup = createCommandGroup(firstByte, cmd, data, socket, request);
   var reply = commandGroup.handle();
   ```
   `createCommandGroup(...)` (`RequestHandler.java:184-215`) instantiates a fresh `AGroup`–`ZGroup` object per
   request and initializes it via `commandGroup.init(this, request)`. Because each request owns its own `BaseCommand`
   instance, subsequent requests on the same slot worker cannot overwrite `data`, `socket`, `slotWithKeyHashListParsed`,
   or `bigStringNoMemoryCopy` while an `AsyncReply` is suspended.

`RequestHandler` itself remains annotated `@ThreadNeedLocal` (`RequestHandler.java:35`) because it owns unsynchronized
per-worker services (`SnowFlake`, `CompressStats`, `TrainSampleJob`).

## BaseCommand Contract

[`BaseCommand`](/home/kerry/ws/velo/src/main/java/io/velo/BaseCommand.java) defines the shared contract:

- `parseSlots(String cmd, byte[][] data, int slotNumber)`
- `handle()` (returning `CommandResult`: either a concrete `Reply` or an `AsyncReply`)
- `init(RequestHandler, Request)` for per-request initialization (and `resetContext(...)` for the private synchronous
  `GET`/`SET` fast paths and unit tests)
- target-slot worker service helpers (`workerHandlerForSlot`, `snowFlakeForSlot`, `compressStatsForSlot`) that look up
  the owning slot worker's `RequestHandler` via `OneSlot.getRequestHandler()`, falling back to `this.*` when
  `byPassGetSet != null` or when a slot has no bound handler in unit tests
- shared helpers for slot hashing, auth lookup, type checks, common get/set helpers, and mock helpers for tests

The slot resolution helper implements Redis-style hash-tag handling and uses `JedisClusterCRC16` for the
client-visible cluster slot while keeping Velo's internal slot number separately
(`BaseCommand.slot(...)`, `BaseCommand.java:620`). Hash-tag extraction is `tagHash(...)` (`BaseCommand.java:585`).

### SlotWithKeyHash

`SlotWithKeyHash` is a **nested record inside `BaseCommand`** (`BaseCommand.java:556-580`), not a top-level source
file:

```java
public record SlotWithKeyHash(short slot, short toClientSlot, int bucketIndex,
                              long keyHash, String rawKey) {
    public static final short IGNORE_TO_CLIENT_SLOT = -1;
    // 4-arg and 3-arg convenience constructors set toClientSlot = IGNORE_TO_CLIENT_SLOT
    public static final SlotWithKeyHash TO_FIX_FIRST_SLOT = new SlotWithKeyHash((short) 0, 0, 0L, null);
}
```

`toClientSlot` is skipped by `MultiWorkerServer.checkClusterSlot` when it equals `IGNORE_TO_CLIENT_SLOT`.
`TO_FIX_FIRST_SLOT` is an unknown-slot placeholder used by e.g. `AGroup.java:92` and `U.java:607`.

## Slot Worker Stage

`RequestHandler.handle(request, socket)` (`RequestHandler.java:281`) runs in this order:

1. **stopped check** (`:282-284`) → `ErrorReply.SERVER_STOPPED`
2. **replication** (`:288-292`) → allocates a per-request `XGroup` and calls `handleRepl(request.getReplRequest())`
3. **HTTP single-token requests** (`:295-404`) — Basic-auth gate for non-health-check URLs, `?metrics` Prometheus
   dump, and the HAProxy health-check URLs `master`, `master_or_slave`, `slave`, `slave_with_zone=<zone>`
4. **format check** (`:406-408`) → `ErrorReply.FORMAT` if `data[0] == null`
5. **request timer** (`:410-411`) — `requestTimeSummary.labels(cmd).startTimer()` in a try-with-resources wrapper that
   spans the rest of the method
6. **HTTP Basic auth** (`:413-461`) — `Authorization` header, Base64 decode, `aclUsers.get(user)`,
   `SocketInspector.setAuthUser`
7. **`AUTH` command** (`:462-494`) — handled inline, not dispatched to a group; checks user existence, `isOn()`, and
   password, logging each failure via `AclUsers.recordAclLog`; returns `OKReply.INSTANCE`
8. **`GET` shortcut** (`:518-559`) — exactly `GET <key>`, executed synchronously on private `reuseGGroup`; also routes
   `x_repl`-prefixed keys to a freshly allocated `XGroup` via `transferDataForXGroup` (`RequestHandler.java:296`)
9. **`SET` shortcut** (`:563-590`) — exactly `SET <key> <value>`; validates `KEY_MAX_LENGTH` / `VALUE_MAX_LENGTH`,
   calls private `reuseSGroup.set(...)` directly (bypassing `SGroup`'s full option parsing), and clears
   `reuseSGroup.bigStringNoMemoryCopy = null` in `finally`
10. **group dispatch** (`:593-607`) — allocates a per-request `BaseCommand` via `createCommandGroup(...)`; see
    [Dispatch Model](#dispatch-model)
11. **exception mapping** (`:608-624`) — `CannotReadException` → `CANNOT_READ`, `ReadonlyException` → `READONLY`,
    `TypeMismatchException` → `WRONG_TYPE`, anything else → generic `ErrorReply`; `errorReplyCountTotal++` on every
    error reply

Note that `hello` is **not** special-cased here. It is dispatched through `HGroup` (`HGroup.java:313` → `hello()` at
`HGroup.java:555`), and that is where the RESP3 flag is flipped:

```java
if ("3".equals(ver)) { SocketInspector.setResp3(socket, true); isResp3 = true; }
else if ("2".equals(ver)) { SocketInspector.setResp3(socket, false); isResp3 = false; }
```

## Cross-Slot Behavior

Cross-slot operations are supported in selected commands. The typical implementation:

- group input keys by `slotWithKeyHash.slot()`
- hand each group to the owning slot worker through `SlotHub`: `invoke` / `invokeAll` return an ActiveJ `Promise` confined
  to the caller's reactor, `invokeFuture` / `invokeAllFuture` return a `CompletableFuture` for callers that are not on a
  reactor, and `post` is the fire-and-forget hop that carries a mandatory label
- the hand-off function receives the target worker's `ShardContext` (`slot` / `owner` / `services`) as a parameter and
  must not capture a `BaseCommand` or a `RequestHandler`; the origin's `bypass` / `isXGroup` / `big` / `socket` travel as
  an immutable `ShardOpts` built by `shardOpts()`, and the storage helpers are the `ShardStorage` functions of
  `(ShardContext, ShardOpts, ...)`, which keep the worker-owned services thread-confined and lock-free
  (`scripts/slot_hub_capture_check.sh` rejects a capturing hand-off)
- a write's binlog LSN comes back from `ShardStorage` and is recorded on the `Request` with `recordWrite(slot, lsn)`
  before the reply completes — the completion is the edge through which the net worker reads it for the client's
  `WAIT` table
- aggregate replies into one `Reply`, returning an `AsyncReply` (`CommandResult`) that settles when the sub-results complete

### Atomicity Contract: Strict Single-Slot, Best-Effort Cross-Slot

Velo intentionally provides **strict single-slot atomicity** and **best-effort cross-slot** execution:

- **Single-slot commands** (including multi-key commands whose keys all hash to the same slot, e.g. via Redis `{tag}`
  hash tags) execute sequentially to completion on that slot's owning `slot-worker` eventloop with no interleaving.
- **Cross-slot commands** (`MGET`, `MSET`, `MSETNX`, `DEL`, `RENAME`, `COPY`, `SMOVE`, `SDIFF`/`SDIFFSTORE`, `PFCOUNT`/
  `PFMERGE`, `BITOP`, `ZDIFF`/`ZINTERCARD`/`ZMPOP`, `BLPOP`/`BLMPOP`/`BZPOP*`/`BLMOVE`, etc.) use lock-free async
  scatter-gather across slot eventloops without distributed two-phase locks or global barriers. Consequently:
  - cross-slot reads are not an atomic point-in-time snapshot across slots;
  - cross-slot writes (`MSET`, `MSETNX`, `RENAME`, `SMOVE`, `*STORE`) execute per-slot steps independently and can
    expose intermediate states or partial updates if concurrent commands touch those slots or one slot fails.
- Callers that require strict multi-key atomicity should co-locate related keys in the same slot using `{hash_tag}` keys.

Examples:

- [`MGroup`](/home/kerry/ws/velo/src/main/java/io/velo/command/MGroup.java) for `mget`/`mset`/`msetnx` variants
- [`PGroup`](/home/kerry/ws/velo/src/main/java/io/velo/command/PGroup.java) for `pfcount` and `pfmerge`
- [`SGroup`](/home/kerry/ws/velo/src/main/java/io/velo/command/SGroup.java) for set operations
  (e.g. `SGroup.java:1261-1270`)

Commands also consult `request.isCrossRequestWorker` (copied in by `init`/`resetContext`) to decide whether extra
coordination is needed — see `SGroup.java:1240`, `GGroup.java:908`, `MGroup.java:181`.

## Reply Encoding

Reply encoding happens on the **net worker**, after `RequestHandler.handle` returns a `CommandResult` (either a
concrete `Reply` or a pending `AsyncReply`), not inside command code. Both the inline path (`MultiWorkerServer.java:607-611`)
and the cross-eventloop path (`MultiWorkerServer.java:666-693`) converge on `serializeReply` and `serializeError`:

```java
// MultiWorkerServer.java:634-650
private ByteBuf serializeReply(Request request, Reply reply, boolean isResp3) {
    if (reply == null) {
        return null;
    }
    if (reply == ErrorReply.FORMAT) {
        reply = ErrorReply.WRONG_NUMBER(request.cmd());
    }
    return request.isHttp() ?
            wrapHttpResponse(reply) :
            (isResp3 ? reply.bufferAsResp3() : reply.buffer());
}

private ByteBuf serializeError(Request request, Exception e) {
    var msg = e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();
    var errorReply = new ErrorReply(msg);
    return request.isHttp() ? wrapHttpResponse(errorReply) : errorReply.buffer();
}
```

Decision rules:

| Mode | Condition | Notes |
|---|---|---|
| HTTP | `request.isHttp()` | `wrapHttpResponse` (`MultiWorkerServer.java:304`) maps `NilReply` → 404, auth errors → `401`, other errors → `500`, else `200`. Body from `reply.bufferAsHttp()` |
| RESP3 | `SocketInspector.createUserDataIfNotSet(socket).isResp3` | field `VeloUserDataInSocket.isResp3`, default `false`. Only `HELLO 3` sets it |
| RESP2 | otherwise | the default |
| suppressed | `veloUserData.replyMode != ReplyMode.on` | `ByteBuf.empty()`; set by `CLIENT REPLY` (`CGroup.java:185-199`) |

`Reply.bufferAsHttp()` defaults to `null` (`Reply.java:30`) and is overridden only in `BulkReply`, `MultiBulkReply`,
`NilReply`, `ErrorReply`, `OKReply`, `PongReply`, and `IntegerReply`. Likewise `Reply.bufferAsResp3()` defaults to
`buffer()` (`Reply.java:23`) and is overridden in `BulkReply`, `NilReply`, `BoolReply`, `DoubleReply`, and
`MultiBulkReply`.

Two handling rules apply before encoding:

- `ErrorReply.FORMAT` is rewritten to `ErrorReply.WRONG_NUMBER(cmd)` inside `serializeReply` (`MultiWorkerServer.java:638-640`).
  `FORMAT` is a distinct identity marker (placeholder text `"format error"`, deliberately never sent un-refined), while
  `ErrorReply.SYNTAX` is a separate singleton for genuine syntax errors and is never refined — the two must not be
  merged despite their similar roles, and `handleFast` bypasses this refinement, building `WRONG_NUMBER` itself for
  `echo` / `ping` wrong arity
- an `AsyncReply` is bridged back onto the net-worker reactor before `serializeReply` / `serializeError` runs: via
  `asyncReply.pipeTo(cb)` on the multi-worker path (`:671`) or `transferAsyncReply` (`:703-711`, using
  `reply.toPromiseOnCurrentReactor()`) on the single-worker inline path

Socket state lives on `VeloUserDataInSocket` and is reached through `SocketInspector`. Because a pipeline is not an
atomic snapshot, `isResp3` and `replyMode` may change mid-pipeline, and replies already in flight use the older value.
See [Multithreading](/home/kerry/ws/velo/doc/design/11_multithreading_design.md).

## Container Size Limit Enforcement

Velo's types have hard limits that Redis does not have: a 256-byte key, a 1 MiB value, and a
16-bit element count per container. The format-level background is in
[Type System Design](/home/kerry/ws/velo/doc/design/03_type_system_design.md); the limits
themselves are runtime configurable (see
[Configuration Design](/home/kerry/ws/velo/doc/design/08_configuration_design.md)).

The command layer checks a limit **before** it touches the stored value and answers a dedicated
error instead of letting the write fail deep inside the encoder:

| Command | Guard | Reply |
|---|---|---|
| any command | key longer than `CompressedValue.KEY_MAX_LENGTH` (256) | `ERR key too long (max length is 256)` |
| any command | value longer than `CompressedValue.VALUE_MAX_LENGTH` (1 MiB) | `ERR value too long (max length is 1048576)` |
| `LINDEX key index` | `index >= RedisList.LIST_MAX_SIZE` (`LGroup.java:318`) | `ERR list size too long` |
| `LSET key index element` | `index >= RedisList.LIST_MAX_SIZE` (`LGroup.java:1031`) | `ERR list size too long` |
| `LPUSH` / `LPUSHX` / `RPUSH` / `RPUSHX` / `LINSERT` | the list already holds `LIST_MAX_SIZE` elements (`LGroup.addToList()`, `LGroup.java:365`) | `ERR list size too long` |
| `HSET` and the other hash writes | the hash already holds `HASH_MAX_SIZE` fields (`HGroup.java:1894` split mode, `HGroup.java:1927` HH mode) | `ERR hash size too long` |
| `SADD` | the set already holds `HASH_MAX_SIZE` members (`SGroup.java:1183`) | `ERR set size too long` |
| `ZADD` / `ZINCRBY` / the other zset writes | the zset already holds `ZSET_MAX_SIZE` members (`ZGroup.java:863`, `ZGroup.java:1086`, `ZGroup.java:1425`) | `ERR zset size too long` |
| `SADD` / `SREM` / `SISMEMBER` and the other set commands | member longer than `SET_MEMBER_MAX_LENGTH` (`SGroup.java:1166` and four more) | `ERR set member length too long` |
| `ZADD` / `ZSCORE` and the other zset commands | member longer than `ZSET_MEMBER_MAX_LENGTH` (`ZGroup.java:803` and five more) | `ERR zset member length too long` |
| `BF.RESERVE` and the other bloom filter commands | capacity is not positive (`BGroup.java:742`, `BGroup.java:932`) | `ERR capacity must be > 0` |

The list guard compares the size *before* the push, so a multi-element write that starts below the
ceiling and crosses it (`LPUSH key a b c` on a list one element short of the ceiling) is reported
by `RedisList.encode()` instead: the `IllegalStateException` becomes an error reply
(`RequestHandler.java:571`) and the write is not persisted.

An index at or beyond a container ceiling can never address an element of a Velo value, so it is
reported as a limit error rather than as an ordinary out-of-range index. This differs from Redis 7.2,
which has no such ceiling and answers `nil` / `index out of range`. The difference is intentional
(`doc/bug_reviews/bug_82_lgroup_commands_review_round_1.md`, finding 82.6, reverted in `56fb3137`) —
do not change these replies to the Redis behaviour without a product decision.

## Special Command Families

- ACL subcommands (`ACL SETUSER`, `ACL LIST`, etc.) live in
  [`AGroup`](/home/kerry/ws/velo/src/main/java/io/velo/command/AGroup.java). The `AUTH` command is handled inline in
  `RequestHandler` (`:462-494`) and `HELLO ... AUTH` lives in
  [`HGroup`](/home/kerry/ws/velo/src/main/java/io/velo/command/HGroup.java). See
  [ACL Security Design](/home/kerry/ws/velo/doc/design/10_acl_security_design.md).
- Bloom filter commands live in [`BGroup`](/home/kerry/ws/velo/src/main/java/io/velo/command/BGroup.java).
- GEO commands live in [`GGroup`](/home/kerry/ws/velo/src/main/java/io/velo/command/GGroup.java).
- HyperLogLog commands live in [`PGroup`](/home/kerry/ws/velo/src/main/java/io/velo/command/PGroup.java).
- Replication protocol handling lives in [`XGroup`](/home/kerry/ws/velo/src/main/java/io/velo/command/XGroup.java).

## Related Documents

- [Overall Architecture](/home/kerry/ws/velo/doc/design/01_overall_architecture.md)
- [Persistence](/home/kerry/ws/velo/doc/design/02_persist_layer_design.md)
- [Type System](/home/kerry/ws/velo/doc/design/03_type_system_design.md)
- [Protocol Decoding](/home/kerry/ws/velo/doc/design/05_protocol_decoding_design.md)
- [Response Encoding](/home/kerry/ws/velo/doc/design/06_response_encoding_design.md)
