package io.github.enesdurmus.mqtt.autoconfigure;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;

class BlockingRejectedExecutionHandlerTests {

    private final CountDownLatch release = new CountDownLatch(1);
    private final List<String> ran = new CopyOnWriteArrayList<>();
    private final ThreadPoolExecutor pool = new ThreadPoolExecutor(1, 1, 0, TimeUnit.SECONDS,
            new ArrayBlockingQueue<>(1), new BlockingRejectedExecutionHandler());

    @AfterEach
    void tearDown() {
        release.countDown();
        pool.shutdownNow();
    }

    private Runnable task(String name) {
        return () -> {
            awaitRelease();
            ran.add(name);
        };
    }

    private void awaitRelease() {
        try {
            release.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private CompletableFuture<Void> submitThirdWhileSaturated() {
        pool.execute(task("busy"));
        pool.execute(task("queued"));
        return CompletableFuture.runAsync(() -> pool.execute(task("waiting")));
    }

    @Test
    void waitsForAFreeSlotInsteadOfDroppingTheTask() {
        CompletableFuture<Void> submit = submitThirdWhileSaturated();

        await().during(300, TimeUnit.MILLISECONDS).atMost(1, TimeUnit.SECONDS)
                .until(() -> !submit.isDone());
        release.countDown();

        await().atMost(5, TimeUnit.SECONDS).until(submit::isDone);
        await().atMost(5, TimeUnit.SECONDS)
                .untilAsserted(() -> assertThat(ran).containsExactly("busy", "queued", "waiting"));
    }

    @Test
    void rejectsOnceThePoolShutsDown() {
        CompletableFuture<Void> submit = submitThirdWhileSaturated();
        await().during(200, TimeUnit.MILLISECONDS).atMost(1, TimeUnit.SECONDS)
                .until(() -> !submit.isDone());

        pool.shutdown();

        Throwable failure = catchThrowable(() -> submit.get(5, TimeUnit.SECONDS));
        assertThat(failure).isInstanceOf(ExecutionException.class)
                .cause().isInstanceOf(RejectedExecutionException.class);
    }
}
