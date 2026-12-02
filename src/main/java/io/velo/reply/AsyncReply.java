package io.velo.reply;

import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import io.activej.async.callback.Callback;
import io.activej.bytebuf.ByteBuf;
import io.activej.promise.Promise;
import io.activej.promise.SettablePromise;
import io.activej.reactor.Reactor;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/**
 * Asynchronous reply backed by a thread-safe {@link CompletableFuture} so producer threads
 * (such as slot workers) can settle replies safely while the consumer ({@code net-worker})
 * receives completion strictly on its own ActiveJ {@link Reactor}.
 */
public class AsyncReply implements Reply {
    private final SettablePromise<Reply> settablePromise;
    private final CompletableFuture<Reply> future;

    /**
     * Constructs an incomplete asynchronous reply backed by a new {@link CompletableFuture}.
     */
    public AsyncReply() {
        this(new CompletableFuture<>());
    }

    /**
     * Constructs an asynchronous reply backed by the given {@link CompletableFuture}.
     *
     * @param future the future backing this asynchronous reply
     */
    public AsyncReply(@NotNull CompletableFuture<Reply> future) {
        this.settablePromise = null;
        this.future = Objects.requireNonNull(future, "future");
    }

    /**
     * Constructs an asynchronous reply and immediately attaches a bridge from {@code settablePromise}
     * to the internal thread-safe {@link CompletableFuture} on the calling thread.
     *
     * @param settablePromise the promise for the asynchronous reply
     * @deprecated Use {@link #AsyncReply()}, {@link #AsyncReply(CompletableFuture)}, or {@link #from(Promise)} instead.
     */
    @Deprecated(forRemoval = true)
    public AsyncReply(SettablePromise<Reply> settablePromise) {
        this.settablePromise = settablePromise;
        this.future = new CompletableFuture<>();
        if (settablePromise != null) {
            settablePromise.whenComplete((r, e) -> {
                if (e != null) {
                    this.future.completeExceptionally(e);
                } else {
                    this.future.complete(r);
                }
            });
        }
    }

    /**
     * Adapts an ActiveJ {@link Promise} into an {@link AsyncReply}.
     * <p>
     * Must be called on the ActiveJ {@link Reactor} thread that owns {@code promise} when {@code promise}
     * is not yet complete, because attaching a completion listener to an ActiveJ {@link Promise} is not thread-safe.
     *
     * @param promise the source promise
     * @return an asynchronous reply reflecting completion of {@code promise}
     */
    public static @NotNull AsyncReply from(@NotNull Promise<Reply> promise) {
        Objects.requireNonNull(promise, "promise");
        if (promise.isComplete()) {
            if (promise.getException() != null) {
                return new AsyncReply(CompletableFuture.failedFuture(promise.getException()));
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

    /**
     * Completes this asynchronous reply with the given reply if not already completed.
     *
     * @param reply the reply value
     * @return {@code true} if this invocation caused the reply to transition to a completed state
     */
    public boolean complete(@Nullable Reply reply) {
        return future.complete(reply);
    }

    /**
     * Completes this asynchronous reply exceptionally with the given throwable if not already completed.
     *
     * @param ex the exception or throwable
     * @return {@code true} if this invocation caused the reply to transition to a completed state
     */
    public boolean completeExceptionally(@NotNull Throwable ex) {
        return future.completeExceptionally(Objects.requireNonNull(ex, "ex"));
    }

    /**
     * @return {@code true} if this asynchronous reply has completed normally or exceptionally
     */
    public boolean isDone() {
        return future.isDone();
    }

    /**
     * Delivers the completed reply or unwrapped exception to the given callback.
     * <p>
     * Invokes {@code callback} inline on the calling thread if the underlying future is already complete,
     * or on whichever thread completes the future if still pending, without marshaling to a reactor.
     * Cross-reactor consumers that require callbacks on their own ActiveJ {@link Reactor} should use
     * {@link #toPromiseOnCurrentReactor()} instead.
     *
     * @param callback the callback to notify on completion
     */
    public void pipeTo(@NotNull Callback<Reply> callback) {
        Objects.requireNonNull(callback, "callback");
        if (future.isDone()) {
            Reply result;
            try {
                result = future.join();
            } catch (CompletionException | CancellationException ex) {
                callback.accept(null, unwrapException(ex));
                return;
            }
            callback.accept(result, null);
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

    /**
     * @return the promise backing this asynchronous reply, or {@code null} when constructed without one
     * @deprecated Use {@link #getFuture()}, {@link #complete(Reply)}, {@link #completeExceptionally(Throwable)},
     *             or {@link #pipeTo(Callback)} instead.
     */
    @Deprecated(forRemoval = true)
    public @Nullable SettablePromise<Reply> getSettablePromise() {
        return settablePromise;
    }

    /**
     * @return the thread-safe future reflecting completion of this asynchronous reply
     */
    public @NotNull CompletableFuture<Reply> getFuture() {
        return future;
    }

    /**
     * Returns a {@link Promise} that settles on the caller's current ActiveJ {@link Reactor}
     * (or inline if already completed or called outside a reactor thread, such as in unit tests).
     * Never attaches callbacks directly to {@link #settablePromise} from a foreign thread.
     *
     * @return a reactor-confined promise for the asynchronous reply
     */
    public @NotNull Promise<Reply> toPromiseOnCurrentReactor() {
        if (future.isDone()) {
            try {
                return Promise.of(future.join());
            } catch (CompletionException | CancellationException ex) {
                return Promise.ofException(unwrapException(ex));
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

    private static @NotNull Exception unwrapException(@NotNull Throwable t) {
        Throwable cause = t instanceof CompletionException ce && ce.getCause() != null ? ce.getCause() : t;
        if (cause instanceof Exception ex) {
            return ex;
        }
        return new RuntimeException(cause);
    }

    @Override
    public ByteBuf buffer() {
        return null;
    }
}