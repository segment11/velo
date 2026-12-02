# `CommandResult` & `CompletableFuture`-Backed `AsyncReply` Design

Date: 2026-12-01  
Branch: `refactor/async-reply-command-result`

## 1. Problem Statement

Velo executes synchronous commands (95%+ of traffic) inline on a single slot worker and returns a plain `Reply` with zero async wrapper allocation. For asynchronous commands (~55 call sites: multi-slot fan-out, blocking commands like `BLPOP`/`BZPOP*`/`BLMOVE`, `WAIT`, long-poll `X-REPL FETCH`, and role transitions), commands return `AsyncReply`.

The current `AsyncReply` design has five concrete flaws:

1. **Wrong concurrency primitive (`SettablePromise` across threads):** ActiveJ `SettablePromise` is single-reactor and unsynchronized. Wrapping `SettablePromise` in `AsyncReply` required bridging `SettablePromise -> CompletableFuture -> SettablePromise` (3 async objects) and left `getSettablePromise()` public, allowing accidental cross-thread callbacks or unsynchronized settlement races.
2. **Real cross-slot data races in blocking commands:** Multi-key `BLPOP`/`BRPOP`/`BZPOP*` (`BGroup`) and cross-slot `BLMOVE` (`BlockingList`) register the same `SettablePromise` across multiple slots and invoke non-atomic `trySet(...)` / `set(...)` from different slot workers.
3. **Double thread-hop and 5 async allocations in multi-worker mode:** `MultiWorkerServer.getByteBufPromiseByOtherEventloop` uses `Promise.ofFuture(targetEventloop.submit(AsyncComputation.of(() -> targetHandler.handle(...))))`. Returning an unfinished `AsyncReply` hops `slot -> net` once to deliver the shell, then `transferAsyncReply` attaches another `SettablePromise` and hops `slot -> net` a second time when the real `Reply` arrives.
4. **Liskov Substitution violation (`AsyncReply implements Reply` with `buffer() == null`):** `AsyncReply` is not serializable, forcing defensive `instanceof AsyncReply` checks and casts (`MultiWorkerServer`, `IGroup`, `InfoCommand`).
5. **Producer boilerplate:** Multi-slot commands manually create `SettablePromise<Reply> finalPromise`, construct `new AsyncReply(finalPromise)`, and wire `Promises.all(...).whenComplete(...)` plus `completePromiseOnSocketReactor(...)` / `failPromiseOnSocketReactor(...)` helpers solely to work around `SettablePromise`.

## 2. Design Goals

- Keep synchronous commands **zero-allocation** (no `Promise.of(reply)` wrapping inside `BaseCommand.handle()`).
- Make `AsyncReply` **thread-safe by construction** using `CompletableFuture<Reply>` as its sole backing primitive (clean break: remove `SettablePromise` from `AsyncReply` completely).
- Enforce sync vs. async exhaustiveness at compile time via a Java 21 **sealed type hierarchy** (`CommandResult permits Reply, AsyncReply`), eliminating `AsyncReply.buffer() == null`.
- Collapse multi-worker async dispatch in `MultiWorkerServer` from **2 cross-reactor hops / 5 objects** down to **1 cross-reactor hop / 1 `submit` future**.
- Fix cross-slot settlement races in `BlockingList` and `BlockingZSet` via `CompletableFuture.complete(...)` CAS atomicity.
- Preserve 100% compatibility with existing Redis protocol semantics, HTTP endpoints, RESP3, `CLIENT REPLY OFF/SKIP`, dynamic Groovy commands (`dyn/src/`), and `-Dchk=on`.

## 3. Architecture

### 3.1 Sealed Type Hierarchy

```java
package io.velo.reply;

public sealed interface CommandResult permits Reply, AsyncReply {
}
```

- `Reply` becomes `public non-sealed interface Reply extends CommandResult`. Every production `Reply` is concrete and serializable via `buffer()` / `bufferAsResp3()` / `bufferAsHttp()`.
- `AsyncReply` becomes `public final class AsyncReply implements CommandResult`. It no longer implements `Reply` and has no `buffer()` method.
- `BaseCommand.handle()` changes signature to `public abstract CommandResult handle();`.
  - Purely synchronous command groups (`HGroup`, `JGroup`, `LGroup`, `NGroup`, `OGroup`, `QGroup`, `TGroup`, `UGroup`, `VGroup`, `YGroup`, `CommandCommand`, `ConfigCommand`, `ExtendCommand`) may retain covariant `public Reply handle()`.
  - Async-capable groups (`AGroup`, `BGroup`, `CGroup`, `DGroup`, `EGroup`, `FGroup`, `GGroup`, `IGroup`, `KGroup`, `MGroup`, `PGroup`, `RGroup`, `SGroup`, `WGroup`, `XGroup`, `ZGroup`, `ClusterxCommand`, `InfoCommand`, `ManageCommand`) declare `public CommandResult handle()`.
- `RequestHandler.handle(Request, ITcpSocket)` returns `@NotNull CommandResult`.
- Dynamic Groovy command eval sites (`CGroup`, `EGroup`, `IGroup`, `MGroup`) cast `(CommandResult)` instead of `(Reply)`.

### 3.2 `AsyncReply` API

```java
public final class AsyncReply implements CommandResult {
    private final CompletableFuture<Reply> future;

    public AsyncReply() {
        this(new CompletableFuture<>());
    }

    public AsyncReply(@NotNull CompletableFuture<Reply> future) {
        this.future = Objects.requireNonNull(future, "future");
    }

    public static @NotNull AsyncReply from(@NotNull Promise<Reply> promise) {
        if (promise.isComplete()) {
            Exception ex = promise.getException();
            if (ex != null) {
                return new AsyncReply(CompletableFuture.failedFuture(ex));
            }
            return new AsyncReply(CompletableFuture.completedFuture(promise.getResult()));
        }
        var future = new CompletableFuture<Reply>();
        promise.whenComplete((r, e) -> {
            if (e != null) {
                future.completeExceptionally(e);
            } else {
                future.complete(r);
            }
        });
        return new AsyncReply(future);
    }

    public boolean complete(@NotNull Reply reply) {
        return future.complete(reply);
    }

    public boolean completeExceptionally(@NotNull Throwable ex) {
        return future.completeExceptionally(ex);
    }

    public boolean isDone() {
        return future.isDone();
    }

    public @NotNull CompletableFuture<Reply> getFuture() {
        return future;
    }

    public void pipeTo(@NotNull Callback<Reply> callback) {
        if (future.isDone()) {
            try {
                callback.accept(future.join(), null);
            } catch (CompletionException ce) {
                callback.accept(null, unwrapException(ce));
            }
            return;
        }
        future.whenComplete((r, t) -> {
            if (t != null) {
                callback.accept(null, unwrapException(t));
            } else {
                callback.accept(r, null);
            }
        });
    }

    public @NotNull Promise<Reply> toPromiseOnCurrentReactor() {
        if (future.isDone()) {
            try {
                return Promise.of(future.join());
            } catch (CompletionException ce) {
                return Promise.ofException(unwrapException(ce));
            }
        }
        Reactor reactor = Reactor.getCurrentReactorOrNull();
        SettablePromise<Reply> reactorPromise = new SettablePromise<>();
        future.whenComplete((r, t) -> {
            Exception ex = t == null ? null : unwrapException(t);
            if (reactor == null || reactor.inReactorThread()) {
                reactorPromise.trySet(r, ex);
            } else {
                reactor.execute(() -> reactorPromise.trySet(r, ex));
            }
        });
        return reactorPromise;
    }
}
```

### 3.3 Single-Hop `MultiWorkerServer` Dispatch

Extract a single serialization helper:

```java
private ByteBuf serializeReply(Request request, Reply reply, boolean isResp3) {
    if (reply == ErrorReply.FORMAT) {
        reply = ErrorReply.WRONG_NUMBER(request.cmd());
    }
    return request.isHttp()
            ? wrapHttpResponse(reply)
            : (isResp3 ? reply.bufferAsResp3() : reply.buffer());
}
```

- **Single-worker (`isReuseNetWorkerEventloop == true`):**
  ```java
  return switch (targetHandler.handle(request, socket)) {
      case Reply reply -> Promise.of(serializeReply(request, reply, veloUserData.isResp3));
      case AsyncReply asyncReply -> transferAsyncReply(request, asyncReply, veloUserData.isResp3);
  };
  ```
- **Multi-worker (`getByteBufPromiseByOtherEventloop`):**
  ```java
  var p = Promise.ofFuture(targetEventloop.submit((Callback<Reply> cb) -> {
      switch (targetHandler.handle(request, socket)) {
          case Reply reply -> cb.accept(reply, null);
          case AsyncReply asyncReply -> asyncReply.pipeTo(cb);
      }
  }));

  return p.map((reply, e) -> {
      var veloUserData = SocketInspector.createUserDataIfNotSet(socket);
      if (veloUserData.replyMode != VeloUserDataInSocket.ReplyMode.on) {
          socketInspector.closeIfReplySuppressed((TcpSocket) socket);
          return ByteBuf.empty();
      }
      if (e != null) {
          var errorReply = new ErrorReply(e.getMessage());
          return request.isHttp() ? wrapHttpResponse(errorReply) : errorReply.buffer();
      }
      if (reply == null) {
          return null;
      }
      return serializeReply(request, reply, veloUserData.isResp3);
  });
  ```

`Eventloop.submit(AsyncComputation<Reply>)` creates one `CompletableFuture<Reply>` and executes the `Callback<Reply>` inside `targetEventloop`. When `targetHandler.handle(...)` returns an `AsyncReply`, `asyncReply.pipeTo(cb)` attaches directly to `asyncReply`'s future; when the final `Reply` is ready, `cb.accept(reply, null)` completes the `submit` future directly and `Promise.ofFuture` delivers it onto the `net-worker` reactor in a single hop.

### 3.4 Producer & Blocking Command Refactors

1. **Multi-slot fan-out (`LocalPersist.doSthInSlots`, `MGroup`, `DGroup`, `EGroup`, `GGroup`, `KGroup`, `PGroup`, `SGroup`, `ZGroup`, `CGroup`, `RGroup`):**
   - Replace `SettablePromise<Reply> finalPromise = new SettablePromise<>(); var asyncReply = new AsyncReply(finalPromise);` with `var asyncReply = new AsyncReply();` (completing via `asyncReply.complete(...)` / `asyncReply.completeExceptionally(...)`) or `AsyncReply.from(promise)`.
2. **Blocking lists & zsets (`BlockingList`, `BlockingZSet`, `BGroup`, `RGroup`):**
   - Replace `SettablePromise<Reply>` in `BlockingList.PromiseWithLeftOrRightAndCreatedTime` and `BlockingZSet.PromiseWithMinOrMaxAndCreatedTime` with `AsyncReply` (or `CompletableFuture<Reply>`).
   - `complete(reply)` returns `boolean` atomically via CAS — eliminating the concurrent multi-slot `trySet` race in `BLPOP`/`BRPOP`/`BZPOP*` and cross-slot `BLMOVE`.
3. **Callback-driven commands (`FGroup`, `SGroup`, `WGroup`, `XGroup`, `ClusterxCommand`, `ManageCommand`):**
   - Replace `completePromiseOnSocketReactor(finalPromise, reply)` / `failPromiseOnSocketReactor(finalPromise, ex)` with `asyncReply.complete(reply)` / `asyncReply.completeExceptionally(ex)`.
   - Remove `BaseCommand.completePromiseOnSocketReactor` and `BaseCommand.failPromiseOnSocketReactor`. Retain `BaseCommand.runOnSocketReactor` for `ClusterxCommand`'s `fGroup.flushdb()` dispatch.
4. **Composition sites (`IGroup`, `RGroup`, `ClusterxCommand`):**
   - Replace `asyncReply.getSettablePromise().whenComplete(...)` with `asyncReply.getFuture().whenComplete(...)`.
   - Update `InfoCommand.StringOrReply` cleanly to hold `String` or `AsyncReply` without relying on `AsyncReply instanceof Reply`.

## 4. Rollout Strategy (Compiling & Green at Every Commit)

To avoid a giant unreviewable flag-day commit while still ending in a 100% clean break on this branch:

1. **Commit 1:** Add `CommandResult` (initially `permits Reply` while `AsyncReply` still temporarily implements `Reply` during branch migration) + add the new `CompletableFuture`-native `AsyncReply` constructors/methods (`AsyncReply()`, `AsyncReply(CompletableFuture)`, `from(Promise)`, `complete`, `completeExceptionally`, `isDone`, `pipeTo`) + TDD tests in `AsyncReplyTest`.
2. **Commit 2:** Update `BaseCommand.handle()`, `RequestHandler.handle()`, async command group return types, dynamic Groovy eval casts, and `MultiWorkerServer` single-hop `targetEventloop.submit(Callback<Reply>)` + `serializeReply` + tests in `MultiWorkerServerTest` / `AsyncReplyTest`.
3. **Commit 3:** Migrate `LocalPersist.doSthInSlots`, `BlockingList`, `BlockingZSet`, `BGroup`, and `RGroup` + their tests (`LocalPersistTest`, `BlockingListTest`, `BlockingZSetTest`, `BGroupTest`, `RGroupTest`).
4. **Commit 4:** Migrate remaining Java command groups (`AGroup`, `CGroup`, `DGroup`, `EGroup`, `FGroup`, `GGroup`, `IGroup`, `KGroup`, `MGroup`, `PGroup`, `SGroup`, `WGroup`, `XGroup`, `ZGroup`) + their tests.
5. **Commit 5:** Migrate dynamic Groovy commands (`ClusterxCommand`, `InfoCommand`, `ManageCommand`) + their tests, remove `BaseCommand.completePromiseOnSocketReactor` / `failPromiseOnSocketReactor` + update `BaseCommandTest`.
6. **Commit 6 (Clean-Break Finalization):** Remove `implements Reply`, `buffer()`, `SettablePromise` field/constructor, and `getSettablePromise()` from `AsyncReply`; change `CommandResult` to `sealed interface CommandResult permits Reply, AsyncReply`; switch `MultiWorkerServer` to exhaustive `switch (CommandResult)`; update `RESPReplyTest`; run combined verification tests, JaCoCo >= 80%, `scripts/test_field_access_check.sh --include-methods` (0/0), and live multi-worker `-Dchk=on` `redis-cli` verification.
