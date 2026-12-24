package io.github.enesdurmus.mqtt.listener;

import io.github.enesdurmus.mqtt.core.MqttSubscriptionManager;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.core.task.SyncTaskExecutor;
import org.springframework.messaging.MessageHandler;
import org.springframework.messaging.support.MessageBuilder;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

class DefaultMqttListenerContainerFactoryTests {

    private final MqttSubscriptionManager subscriptions = mock(MqttSubscriptionManager.class);
    private final DefaultMqttListenerContainerFactory factory = new DefaultMqttListenerContainerFactory(
            subscriptions, new SyncTaskExecutor(), (message, exception) -> {
            });

    private MessageHandler start(SimpleMqttListenerEndpoint endpoint) {
        factory.createContainer(endpoint).start();
        ArgumentCaptor<MessageHandler> handler = ArgumentCaptor.forClass(MessageHandler.class);
        verify(subscriptions).subscribe(eq(endpoint.getTopics().get(0)), any(), handler.capture());
        return handler.getValue();
    }

    @Test
    void anEndpointWithConcurrencyRunsOnItsOwnThreads() throws InterruptedException {
        Set<String> threads = ConcurrentHashMap.newKeySet();
        CountDownLatch bothRunning = new CountDownLatch(2);
        MessageHandler handler = start(SimpleMqttListenerEndpoint.builder("t").id("orders").concurrency(2)
                .messageHandler(message -> {
                    threads.add(Thread.currentThread().getName());
                    bothRunning.countDown();
                    awaitQuietly(bothRunning);
                })
                .build());

        handler.handleMessage(MessageBuilder.withPayload("a").build());
        handler.handleMessage(MessageBuilder.withPayload("b").build());

        assertThat(bothRunning.await(10, TimeUnit.SECONDS)).isTrue();
        factory.destroy();
        assertThat(threads).containsExactlyInAnyOrder("mqtt-listener-orders-1", "mqtt-listener-orders-2");
    }

    @Test
    void anEndpointWithoutConcurrencySharesTheExecutor() {
        Set<Thread> threads = ConcurrentHashMap.newKeySet();
        MessageHandler handler = start(SimpleMqttListenerEndpoint.builder("t")
                .messageHandler(message -> threads.add(Thread.currentThread()))
                .build());

        handler.handleMessage(MessageBuilder.withPayload("a").build());

        assertThat(threads).containsExactly(Thread.currentThread());
    }

    private static void awaitQuietly(CountDownLatch latch) {
        try {
            latch.await(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
