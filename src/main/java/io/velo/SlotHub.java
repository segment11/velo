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
import io.activej.promise.SettablePromise;
import io.activej.reactor.Reactor;
import io.velo.persist.LocalPersist;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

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

    private SlotHub() {
    }

    /** @return the number of {@link #post} failures observed on the submit path */
    public static long postFailureCount() {
        return POST_FAILURE_COUNT.get();
    }

    /**
     * Runs {@code fn} on the target slot's owner thread and returns a promise confined to the
     * caller's reactor.
     * <p>
     * Keeps all three branches of {@code OneSlot.asyncCall}: inline when the caller already owns the
     * slot, {@code Promise.ofFuture(loop.submit(...))} when the caller is on a reactor, and a
     * {@code SettablePromise} completed from the target loop otherwise. This is the
     * {@code asyncRun}-shaped primitive: its inline branch returns a failed promise and never throws.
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
            return Promise.ofFuture(loop.submit(AsyncComputation.of(() -> fn.apply(ShardContext.of(oneSlot, fallback)))));
        }

        SettablePromise<T> promise = new SettablePromise<>();
        loop.execute(() -> {
            try {
                promise.set(fn.apply(ShardContext.of(oneSlot, fallback)));
            } catch (Exception e) {
                promise.setException(e);
            }
        });
        return promise;
    }

    /**
     * Runs {@code fn} on every given slot's owner thread, preserving input order and skipping
     * uninitialized slots.
     * <p>
     * There is no aggregator argument: the {@code ShardFn} at argument position 2 <b>is</b> the
     * boundary-crossing function, and the R1 capture check inspects it.
     *
     * @param slots    the target slots
     * @param fallback the services to fall back to per component
     * @param fn       the hand-off function
     * @param <T>      the result type
     * @return the promise of the results, in input order
     */
    public static <T> Promise<List<T>> invokeAll(Collection<Short> slots, ShardServices fallback, ShardFn<T> fn) {
        var aggregated = aggregate(slots, fallback, fn);
        if (Reactor.getCurrentReactorOrNull() != null) {
            // Promise.ofFuture captures the caller's reactor and bounces the completion back to it
            return Promise.ofFuture(aggregated);
        }
        SettablePromise<List<T>> promise = new SettablePromise<>();
        aggregated.whenComplete((r, e) -> {
            if (e != null) {
                promise.setException(unwrap(e));
            } else {
                promise.set(r);
            }
        });
        return promise;
    }

    /**
     * Aggregates the per-slot futures with {@link CompletableFuture#allOf}.
     * <p>
     * Deliberately not {@code Promises.all}: ActiveJ's promise reducer is reactor-confined (its
     * listener list and counter are plain fields), so a fan-out whose per-slot promises complete on
     * <b>different</b> loop threads from a foreign caller races it and intermittently hangs.
     * {@code CompletableFuture} is thread-safe by construction.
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
            futures[i] = invoke(initialized.get(i), fallback, fn).toCompletableFuture();
        }
        return CompletableFuture.allOf(futures).thenApply(v -> {
            var out = new ArrayList<T>(futures.length);
            for (var f : futures) {
                out.add(f.join());
            }
            return out;
        });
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
     *
     * @param slot     the target slot
     * @param fallback the services to fall back to per component
     * @param fn       the hand-off function
     * @param <T>      the result type
     * @return the future of the result
     */
    public static <T> CompletableFuture<T> invokeFuture(short slot, ShardServices fallback, ShardFn<T> fn) {
        return invoke(slot, fallback, fn).toCompletableFuture();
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
