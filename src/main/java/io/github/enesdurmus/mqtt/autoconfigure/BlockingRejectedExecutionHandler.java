package io.github.enesdurmus.mqtt.autoconfigure;

import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.RejectedExecutionHandler;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

final class BlockingRejectedExecutionHandler implements RejectedExecutionHandler {

    private static final long SHUTDOWN_CHECK_INTERVAL_MILLIS = 100;

    @Override
    public void rejectedExecution(Runnable task, ThreadPoolExecutor pool) {
        try {
            while (!pool.isShutdown()) {
                if (pool.getQueue().offer(task, SHUTDOWN_CHECK_INTERVAL_MILLIS, TimeUnit.MILLISECONDS)) {
                    if (pool.isShutdown() && pool.remove(task)) {
                        break;
                    }
                    return;
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RejectedExecutionException("Interrupted while waiting for a free MQTT listener thread", e);
        }
        throw new RejectedExecutionException("MQTT listener executor has been shut down");
    }
}
