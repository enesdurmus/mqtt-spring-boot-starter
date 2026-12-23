package io.github.enesdurmus.mqtt.core;

import org.springframework.scheduling.TaskScheduler;
import org.springframework.scheduling.Trigger;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Delayed;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/** A {@link TaskScheduler} that only runs tasks when the test says so. */
final class ManualTaskScheduler implements TaskScheduler {

    private final List<Task> tasks = new ArrayList<>();

    /** Tasks scheduled and neither run nor cancelled yet. */
    synchronized int pending() {
        return (int) tasks.stream().filter(task -> !task.isDone()).count();
    }

    /** Runs the tasks pending right now; tasks they schedule stay pending. */
    void runPending() {
        List<Task> due;
        synchronized (this) {
            due = tasks.stream().filter(task -> !task.isDone()).toList();
        }
        due.forEach(Task::run);
    }

    @Override
    public synchronized ScheduledFuture<?> schedule(Runnable task, Instant startTime) {
        Task scheduled = new Task(task);
        tasks.add(scheduled);
        return scheduled;
    }

    @Override
    public ScheduledFuture<?> schedule(Runnable task, Trigger trigger) {
        throw new UnsupportedOperationException();
    }

    @Override
    public ScheduledFuture<?> scheduleAtFixedRate(Runnable task, Instant startTime, Duration period) {
        throw new UnsupportedOperationException();
    }

    @Override
    public ScheduledFuture<?> scheduleAtFixedRate(Runnable task, Duration period) {
        throw new UnsupportedOperationException();
    }

    @Override
    public ScheduledFuture<?> scheduleWithFixedDelay(Runnable task, Instant startTime, Duration delay) {
        throw new UnsupportedOperationException();
    }

    @Override
    public ScheduledFuture<?> scheduleWithFixedDelay(Runnable task, Duration delay) {
        throw new UnsupportedOperationException();
    }

    private static final class Task implements ScheduledFuture<Object> {

        private final Runnable runnable;
        private volatile boolean done;
        private volatile boolean cancelled;

        private Task(Runnable runnable) {
            this.runnable = runnable;
        }

        private void run() {
            if (done) {
                return;
            }
            done = true;
            runnable.run();
        }

        @Override
        public boolean cancel(boolean mayInterruptIfRunning) {
            if (done) {
                return false;
            }
            done = true;
            cancelled = true;
            return true;
        }

        @Override
        public boolean isCancelled() {
            return cancelled;
        }

        @Override
        public boolean isDone() {
            return done;
        }

        @Override
        public Object get() {
            return null;
        }

        @Override
        public Object get(long timeout, TimeUnit unit) {
            return null;
        }

        @Override
        public long getDelay(TimeUnit unit) {
            return 0;
        }

        @Override
        public int compareTo(Delayed other) {
            return 0;
        }
    }
}
