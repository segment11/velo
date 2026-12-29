package io.velo;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

import io.activej.async.callback.AsyncComputation;
import io.activej.promise.Promise;
import io.activej.reactor.Reactor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.velo.persist.LocalPersist;

/**
 * The single cross-shard hand-off primitive.
 * <p>
 * Replaces the four closure-based helpers ({@code OneSlot.asyncCall} / {@code asyncRun} /
 * {@code asyncExecute} and {@code LocalPersist.doSthInSlots}) with a message-only hop: the target
 * worker's services reach the target thread as a {@link ShardContext} <b>parameter</b>, so no
 * hand-off lambda captures a {@code BaseCommand} instance.
 * <p>
 * Every entry point carries an explicit {@link ShardServices} fallback so a slot with no bound
 * {@code RequestHandler} still resolves a context.
 */
public final class SlotHub {

    private static final Logger log = LoggerFactory.getLogger(SlotHub.class);

    private static final LocalPersist localPersist = LocalPersist.getInstance();

    private static final AtomicLong POST_FAILURE_COUNT = new AtomicLong();

    private static final AtomicLong HANDOFF_COUNT = new AtomicLong();

    private SlotHub() {
    }

    /**
     * Returns the number of {@link #post} failures observed on the submit path.
     *
     * @return the number of {@link #post} failures observed on the submit path
     */
    public static long postFailureCount() {
        return POST_FAILURE_COUNT.get();
    }

    /**
     * Returns the number of hand-offs actually dispatched to a slot worker other than the caller's.
     * <p>
     * Counts only the branches that cross a thread boundary: the inline branches (the caller already
     * owns the slot, or the slot has no loop) never increment it. A spec can therefore assert that a
     * command really reached its target worker.
     * <p>
     * <b>Why {@link AtomicLong} and not {@code LongAdder}:</b> the increment sits on the remote branch
     * only, so single-slot hot paths never touch it, and a single-slot uncontended
     * {@code incrementAndGet} is one {@code LOCK XADD}. A {@code LongAdder} would remove the shared
     * cache-line bounce under heavy multi-worker cross-slot load, but it costs more on the uncontended
     * path (a cell probe plus a CAS) and its {@code sum()} is <b>not</b> an atomic snapshot — which
     * would make the exact-equality assertions in the two-worker specs ({@code handoffCount() == before})
     * flaky. Exact, monotonic reads are worth more here than the contended-throughput win.
     *
     * @return the cross-worker hand-off count
     */
    public static long handoffCount() {
        return HANDOFF_COUNT.get();
    }

    /**
     * Runs {@code fn} on the target slot's owner thread and returns a promise confined to the
     * caller's reactor.
     * <p>
     * Keeps the inline / reactor branches of {@code OneSlot.asyncCall}: inline when the caller already
     * owns the slot, {@code Promise.ofFuture(loop.submit(...))} when the caller is on a reactor. This is
     * the {@code asyncRun}-shaped primitive: its inline branch returns a failed promise and never throws.
     * <p>
     * An ActiveJ promise may only be completed by the thread that created <b>and</b> subscribes it —
     * {@code AbstractPromise} keeps {@code result} / {@code exception} / {@code next} in plain
     * non-volatile fields — so a caller with neither the slot nor a reactor gets a failed promise
     * naming {@link #invokeFuture} instead of a promise published to a foreign loop thread.
     *
     * @param slot     the target slot
     * @param fallback the services to fall back to per component
     * @param fn       the hand-off function
     * @param <T>      the result type
     * @return the promise of the result
     */
    public static <T> Promise<T> invoke(short slot, ShardServices fallback, ShardFn<T> fn) {
        if (!localPersist.isOneSlotInitialized(slot)) {
            return Promise.ofException(new IllegalStateException("slot not initialized, slot=" + slot));
        }
        var oneSlot = localPersist.oneSlot(slot);
        if (oneSlot.isOwnedByCurrentThread()) {
            try {
                return Promise.of(fn.apply(ShardContext.of(oneSlot, fallback)));
            } catch (Exception e) {
                return Promise.ofException(e);
            }
        }

        var loop = oneSlot.getSlotWorkerEventloop();
        if (loop == null) {
            try {
                return Promise.of(fn.apply(ShardContext.of(oneSlot, fallback)));
            } catch (Exception e) {
                return Promise.ofException(e);
            }
        }

        if (Reactor.getCurrentReactorOrNull() != null) {
            HANDOFF_COUNT.incrementAndGet();
            return Promise.ofFuture(loop.submit(AsyncComputation.of(() -> fn.apply(ShardContext.of(oneSlot, fallback)))));
        }

        return Promise.ofException(offReactor("invoke", "invokeFuture"));
    }

    /**
     * Runs {@code fn} on every given slot's owner thread, preserving input order and skipping
     * uninitialized slots.
     * <p>
     * There is no aggregator argument: the {@code ShardFn} at argument position 2 <b>is</b> the
     * boundary-crossing function, and the R1 capture check inspects it (the two-arg
     * {@link #invokeAll(ShardServices, ShardFn)} overload puts it at position 1 — the check
     * resolves the crossing position by arity).
     * <p>
     * Off-reactor this only succeeds when every initialized slot resolves inline (the caller owns it,
     * or it has no slot worker loop). That question is settled <b>before</b> anything is dispatched, so
     * an off-reactor caller that must fail never runs {@code fn} on a foreign worker and never
     * increments {@link #handoffCount()}; it gets a failed promise naming {@link #invokeAllFuture}.
     *
     * @param slots    the target slots
     * @param fallback the services to fall back to per component
     * @param fn       the hand-off function
     * @param <T>      the result type
     * @return the promise of the results, in input order
     */
    public static <T> Promise<List<T>> invokeAll(Collection<Short> slots, ShardServices fallback, ShardFn<T> fn) {
        var onReactor = Reactor.getCurrentReactorOrNull() != null;
        if (!onReactor && wouldDispatchToForeignLoop(slots)) {
            // An ActiveJ promise cannot be completed from a foreign loop thread, so an off-reactor
            // caller must be rejected before any body is handed to another worker - never after.
            return Promise.ofException(offReactor("invokeAll", "invokeAllFuture"));
        }
        var aggregated = aggregate(slots, fallback, fn);
        if (onReactor) {
            // Promise.ofFuture captures the caller's reactor and bounces the completion back to it
            return Promise.ofFuture(aggregated);
        }
        if (!aggregated.isDone()) {
            // Unreachable unless a slot got bound to another loop between the pre-check and the
            // dispatch; fail fast rather than blocking the off-reactor caller on aggregated.join() below.
            return Promise.ofException(offReactor("invokeAll", "invokeAllFuture"));
        }
        try {
            return Promise.of(aggregated.join());
        } catch (CompletionException e) {
            return Promise.ofException(unwrap(e));
        }
    }

    /**
     * Convenience overload of {@link #invokeAll(Collection, ShardServices, ShardFn)}: fans out over
     * {@code localPersist.initializedSlotNumbers()}, i.e. every currently initialized slot of this
     * node — the target set of every production caller today.
     * <p>
     * The {@code ShardFn} at argument position 1 <b>is</b> the boundary-crossing function here; the
     * R1 capture check resolves the crossing position by arity, not by a fixed index. Callers that
     * need a specific subset (specs, or a fan-out over selected slots) use the explicit-slots form.
     *
     * @param fallback the services to fall back to per component
     * @param fn       the hand-off function
     * @param <T>      the result type
     * @return the promise of the results, in {@code initializedSlotNumbers()} order
     */
    public static <T> Promise<List<T>> invokeAll(ShardServices fallback, ShardFn<T> fn) {
        return invokeAll(localPersist.initializedSlotNumbers(), fallback, fn);
    }

    /**
     * Whether {@link #aggregate} would hand at least one slot body to a slot worker loop other than
     * the calling thread.
     * <p>
     * Mirrors the remote branch of {@link #invokeToFuture} exactly: uninitialized slots are skipped,
     * an owned slot and a slot with no loop both resolve inline.
     *
     * @param slots the target slots
     * @return true when at least one initialized slot would cross a thread boundary
     */
    private static boolean wouldDispatchToForeignLoop(Collection<Short> slots) {
        for (var s : slots) {
            if (!localPersist.isOneSlotInitialized(s)) {
                continue;
            }
            var oneSlot = localPersist.oneSlot(s);
            if (!oneSlot.isOwnedByCurrentThread() && oneSlot.getSlotWorkerEventloop() != null) {
                return true;
            }
        }
        return false;
    }

    /**
     * Aggregates the per-slot futures with {@link CompletableFuture#allOf}.
     * <p>
     * Deliberately not {@code Promises.all}: ActiveJ's promise reducer is reactor-confined (its
     * listener list and counter are plain fields), so a fan-out whose per-slot promises complete on
     * <b>different</b> loop threads from a foreign caller races it and intermittently hangs.
     * {@code CompletableFuture} is thread-safe by construction, and {@link #invokeToFuture} never
     * creates an ActiveJ promise that a foreign thread would complete.
     */
    @SuppressWarnings("unchecked")
    private static <T> CompletableFuture<List<T>> aggregate(Collection<Short> slots, ShardServices fallback,
                                                            ShardFn<T> fn) {
        var initialized = new ArrayList<Short>();
        for (var s : slots) {
            if (localPersist.isOneSlotInitialized(s)) {
                initialized.add(s);
            }
        }
        var futures = (CompletableFuture<T>[]) new CompletableFuture[initialized.size()];
        for (int i = 0; i < initialized.size(); i++) {
            futures[i] = invokeToFuture(initialized.get(i), fallback, fn);
        }
        return CompletableFuture.allOf(futures).thenApply(v -> {
            var out = new ArrayList<T>(futures.length);
            for (var f : futures) {
                out.add(f.join());
            }
            return out;
        });
    }

    /**
     * Runs {@code fn} on the target slot's owner thread and returns a thread-safe future.
     * <p>
     * The {@code CompletableFuture} is created on the caller thread and completed on the target loop
     * thread; {@code CompletableFuture} is thread-safe by construction, so subscribing from the caller
     * while the worker completes is safe. The uninitialized, inline and no-loop branches return an
     * already-completed future, so nothing is ever handed to a foreign thread in those cases.
     *
     * @param slot     the target slot
     * @param fallback the services to fall back to per component
     * @param fn       the hand-off function
     * @param <T>      the result type
     * @return the future of the result
     */
    private static <T> CompletableFuture<T> invokeToFuture(short slot, ShardServices fallback, ShardFn<T> fn) {
        if (!localPersist.isOneSlotInitialized(slot)) {
            return CompletableFuture.failedFuture(new IllegalStateException("slot not initialized, slot=" + slot));
        }
        var oneSlot = localPersist.oneSlot(slot);
        if (oneSlot.isOwnedByCurrentThread()) {
            try {
                return CompletableFuture.completedFuture(fn.apply(ShardContext.of(oneSlot, fallback)));
            } catch (Exception e) {
                return CompletableFuture.failedFuture(e);
            }
        }

        var loop = oneSlot.getSlotWorkerEventloop();
        if (loop == null) {
            try {
                return CompletableFuture.completedFuture(fn.apply(ShardContext.of(oneSlot, fallback)));
            } catch (Exception e) {
                return CompletableFuture.failedFuture(e);
            }
        }

        HANDOFF_COUNT.incrementAndGet();
        return loop.submit(AsyncComputation.of(() -> fn.apply(ShardContext.of(oneSlot, fallback))));
    }

    private static IllegalStateException offReactor(String method, String replacement) {
        return new IllegalStateException("SlotHub." + method + " needs the slot owner thread or a current reactor; "
                + "an off-reactor caller must use SlotHub." + replacement + " instead");
    }

    private static Exception unwrap(Throwable t) {
        var cur = t;
        while ((cur instanceof CompletionException || cur instanceof ExecutionException)
                && cur.getCause() != null) {
            cur = cur.getCause();
        }
        return cur instanceof Exception e ? e : new RuntimeException(cur);
    }

    /**
     * Fire-and-forget hand-off, callable from any thread, never blocking.
     * <p>
     * On the <b>inline</b> path it rethrows the wrapped {@link RuntimeException}, exactly as
     * {@code OneSlot.asyncExecute} does — {@code BlockingList.getInner()} throws
     * {@link OwnershipViolationException} and its callers rely on that reaching them. On the submit
     * path it logs {@code what} plus the exception and increments {@link #postFailureCount()}.
     *
     * @param slot     the target slot
     * @param fallback the services to fall back to per component
     * @param fn       the hand-off function
     * @param what     a mandatory label for the failure log
     */
    public static void post(short slot, ShardServices fallback, Consumer<ShardContext> fn, String what) {
        if (!localPersist.isOneSlotInitialized(slot)) {
            POST_FAILURE_COUNT.incrementAndGet();
            log.error("Slot hub post on an uninitialized slot, what={}, slot={}", what, slot);
            return;
        }
        var oneSlot = localPersist.oneSlot(slot);
        if (oneSlot.isOwnedByCurrentThread()) {
            try {
                fn.accept(ShardContext.of(oneSlot, fallback));
                return;
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }

        var loop = oneSlot.getSlotWorkerEventloop();
        if (loop == null) {
            try {
                fn.accept(ShardContext.of(oneSlot, fallback));
            } catch (Exception e) {
                POST_FAILURE_COUNT.incrementAndGet();
                log.error("Slot hub post failed without an event loop, what={}, slot={}", what, slot, e);
            }
            return;
        }

        HANDOFF_COUNT.incrementAndGet();
        loop.execute(() -> {
            try {
                fn.accept(ShardContext.of(oneSlot, fallback));
            } catch (Exception e) {
                POST_FAILURE_COUNT.incrementAndGet();
                log.error("Slot hub post failed, what={}, slot={}", what, slot, e);
            }
        });
    }

    /**
     * Off-reactor variant of {@link #invoke}, for callers with no reactor (the launcher thread, a
     * topology writer, tests).
     * <p>
     * Returns a thread-safe {@link CompletableFuture}: it is created on the caller thread and completed
     * on the target loop thread, so no ActiveJ promise ever crosses a thread boundary.
     *
     * @param slot     the target slot
     * @param fallback the services to fall back to per component
     * @param fn       the hand-off function
     * @param <T>      the result type
     * @return the future of the result
     */
    public static <T> CompletableFuture<T> invokeFuture(short slot, ShardServices fallback, ShardFn<T> fn) {
        return invokeToFuture(slot, fallback, fn);
    }

    /**
     * Off-reactor variant of {@link #invokeAll}.
     *
     * @param slots    the target slots
     * @param fallback the services to fall back to per component
     * @param fn       the hand-off function
     * @param <T>      the result type
     * @return the future of the results, in input order
     */
    public static <T> CompletableFuture<List<T>> invokeAllFuture(Collection<Short> slots, ShardServices fallback,
                                                                ShardFn<T> fn) {
        return aggregate(slots, fallback, fn);
    }
}
