package io.velo.task;

import io.activej.eventloop.Eventloop;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.function.Consumer;

/**
 * Runnable task that executes repeatedly with 1s delay on the primary Eventloop.
 */
public class PrimaryTaskRunnable implements Runnable {
    private static final Logger log = LoggerFactory.getLogger(PrimaryTaskRunnable.class);

    private final Consumer<Integer> task;

    /**
     * Creates a runnable wrapper around the given task consumer.
     *
     * @param task the task to execute, accepts loop count as parameter
     */
    public PrimaryTaskRunnable(Consumer<Integer> task) {
        this.task = task;
    }

    private Eventloop primaryEventloop;

    /**
     * Sets the primary event loop used for rescheduling.
     *
     * @param primaryEventloop the Eventloop for scheduling this task
     */
    public void setPrimaryEventloop(Eventloop primaryEventloop) {
        this.primaryEventloop = primaryEventloop;
    }

    private int loopCount = 0;

    /** Executes the task, increments loop count, and reschedules after 1s. */
    @Override
    public void run() {
        if (isStopped) {
            return;
        }

        try {
            task.accept(loopCount);
        } catch (Throwable e) {
            // catch Throwable, not Exception: an Error (OOM, StackOverflowError, LinkageError)
            // would skip the reschedule below and silently kill the primary scheduler
            log.error("Primary task error, loop count={}", loopCount, e);
        }
        loopCount++;

        if (isStopped) {
            return;
        }

        primaryEventloop.delay(1000L, this);
    }

    /**
     * Arms this runnable on its own event loop.
     * <p>
     * The arming is handed over to the event loop thread: {@link Eventloop#delay} mutates an
     * unsynchronized priority queue, so arming it from a foreign thread races the reactor, which
     * can lose the arming or even kill the reactor thread.
     *
     * @param delayMillis the delay before the first run
     */
    public void arm(long delayMillis) {
        var loop = primaryEventloop;
        loop.execute(() -> loop.delay(delayMillis, this));
    }

    private volatile boolean isStopped = false;

    /** Stops the task from rescheduling. */
    public void stop() {
        isStopped = true;
        log.info("Task delay stopped for primary eventloop");
    }
}
