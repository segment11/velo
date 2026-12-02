package io.velo.reply;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import io.activej.bytebuf.ByteBuf;
import io.activej.promise.Promise;
import io.activej.promise.SettablePromise;
import io.activej.reactor.Reactor;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/**
 * Asynchronous reply backed by a {@link SettablePromise} and bridged through a thread-safe
 * {@link CompletableFuture} so producer threads (such as slot workers) can settle replies safely
 * while the consumer ({@code net-worker}) receives completion strictly on its own ActiveJ {@link Reactor}.
 */
public class AsyncReply implements Reply {
    private final SettablePromise<Reply> settablePromise;
    private final CompletableFuture<Reply> future;

    /**
     * Constructs an asynchronous reply and immediately attaches a bridge from {@code settablePromise}
     * to the internal thread-safe {@link CompletableFuture} on the calling thread.
     *
     * @param settablePromise the promise for the asynchronous reply
     */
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
     * @return the promise backing this asynchronous reply
     */
    public SettablePromise<Reply> getSettablePromise() {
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

    private static @NotNull Exception unwrapException(@Nullable Throwable t) {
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