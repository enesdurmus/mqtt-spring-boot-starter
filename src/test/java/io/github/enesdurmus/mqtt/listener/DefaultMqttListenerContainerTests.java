package io.github.enesdurmus.mqtt.listener;

import io.github.enesdurmus.mqtt.MqttListenerOverflowException;
import io.github.enesdurmus.mqtt.core.AcknowledgingMessageHandler;
import io.github.enesdurmus.mqtt.core.MqttAcknowledgement;
import io.github.enesdurmus.mqtt.core.MqttHeaders;
import io.github.enesdurmus.mqtt.core.MqttMessageHeaderAccessor;
import io.github.enesdurmus.mqtt.core.MqttSubscriptionManager;
import io.github.enesdurmus.mqtt.core.MqttSubscriptionOptions;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.core.task.SyncTaskExecutor;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessageHandler;
import org.springframework.messaging.support.MessageBuilder;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.RejectedExecutionException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

class DefaultMqttListenerContainerTests {

    private StubSubscriptionManager subscriptions;

    @BeforeEach
    void setUp() {
        subscriptions = new StubSubscriptionManager();
    }

    @Test
    void startSubscribesEveryTopicOnceAndStopCancelsThem() {
        DefaultMqttListenerContainer container = container(endpoint("a", List.of("t/1", "t/2"), message -> {
        }));

        container.start();
        container.start();

        assertThat(subscriptions.registered()).containsExactly("t/1", "t/2");
        assertThat(container.isRunning()).isTrue();

        container.stop();
        container.stop();

        assertThat(subscriptions.registered()).isEmpty();
        assertThat(container.isRunning()).isFalse();
    }

    @Test
    void aFailedSubscribeLeavesNoSubscriptionBehind() {
        subscriptions.failOn("t/2");
        DefaultMqttListenerContainer container = container(endpoint("a", List.of("t/1", "t/2"), message -> {
        }));

        assertThat(catchThrowable(container::start)).isInstanceOf(IllegalStateException.class);
        assertThat(subscriptions.registered()).isEmpty();
        assertThat(container.isRunning()).isFalse();
    }

    @Test
    void deliveredMessagesCarryTheListenerId() {
        List<Message<?>> handled = new ArrayList<>();
        DefaultMqttListenerContainer container = container(endpoint("sensors", List.of("t"), handled::add));
        container.start();

        subscriptions.deliver("t", MessageBuilder.withPayload("payload").build());

        assertThat(handled).singleElement()
                .satisfies(message -> assertThat(message.getHeaders().get(MqttHeaders.LISTENER_ID))
                        .isEqualTo("sensors"));
    }

    @Test
    void aFailingListenerFallsBackToTheDefaultErrorHandler() {
        List<Exception> handled = new ArrayList<>();
        RuntimeException failure = new RuntimeException("boom");
        DefaultMqttListenerContainer container = new DefaultMqttListenerContainer(
                endpoint("a", List.of("t"), message -> {
                    throw failure;
                }),
                subscriptions,
                new SyncTaskExecutor(),
                (message, exception) -> handled.add(exception));
        container.start();

        subscriptions.deliver("t", MessageBuilder.withPayload("payload").build());

        assertThat(handled).containsExactly(failure);
    }

    @Test
    void anEndpointErrorHandlerWinsOverTheDefaultOne() {
        List<String> called = new ArrayList<>();
        SimpleMqttListenerEndpoint endpoint = SimpleMqttListenerEndpoint.builder("t")
                .id("a")
                .messageHandler(message -> {
                    throw new RuntimeException("boom");
                })
                .errorHandler((message, exception) -> called.add("endpoint"))
                .build();

        DefaultMqttListenerContainer container = new DefaultMqttListenerContainer(
                endpoint, subscriptions, new SyncTaskExecutor(), (message, exception) -> called.add("default"));
        container.start();

        subscriptions.deliver("t", MessageBuilder.withPayload("payload").build());

        assertThat(called).containsExactly("endpoint");
    }

    private DefaultMqttListenerContainer container(MqttListenerEndpoint endpoint) {
        return new DefaultMqttListenerContainer(endpoint, subscriptions, new SyncTaskExecutor(),
                (message, exception) -> {
                });
    }

    private static SimpleMqttListenerEndpoint endpoint(String id, List<String> topics, MessageHandler handler) {
        return SimpleMqttListenerEndpoint.builder()
                .id(id)
                .topics(topics)
                .messageHandler(handler)
                .build();
    }

    private static final class StubSubscriptionManager implements MqttSubscriptionManager {

        private final Map<String, MessageHandler> handlers = new LinkedHashMap<>();
        private String failingTopic;

        void failOn(String topicFilter) {
            this.failingTopic = topicFilter;
        }

        List<String> registered() {
            return List.copyOf(handlers.keySet());
        }

        void deliver(String topicFilter, Message<?> message) {
            handlers.get(topicFilter).handleMessage(message);
        }

        void deliver(String topicFilter, Message<?> message, MqttAcknowledgement acknowledgement) {
            ((AcknowledgingMessageHandler) handlers.get(topicFilter)).handleMessage(message, acknowledgement);
        }

        @Override
        public SubscriptionHandle subscribe(String topicFilter, MqttSubscriptionOptions options,
                                            MessageHandler handler) {
            if (topicFilter.equals(failingTopic)) {
                throw new IllegalStateException("broker rejected [" + topicFilter + "]");
            }
            handlers.put(topicFilter, handler);
            return () -> handlers.remove(topicFilter);
        }
    }

    private List<String> acknowledgementOrder(MqttAckMode mode, boolean fail) {
        List<String> events = new ArrayList<>();
        SimpleMqttListenerEndpoint endpoint = SimpleMqttListenerEndpoint.builder("t")
                .id("a")
                .ackMode(mode)
                .messageHandler(message -> {
                    events.add("handled");
                    if (fail) {
                        throw new IllegalStateException("boom");
                    }
                })
                .build();
        List<Runnable> tasks = new ArrayList<>();
        DefaultMqttListenerContainer container = new DefaultMqttListenerContainer(endpoint, subscriptions,
                tasks::add, (message, exception) -> events.add("error"));
        container.start();

        subscriptions.deliver("t", MessageBuilder.withPayload("payload").build(), () -> events.add("acknowledged"));
        tasks.forEach(Runnable::run);
        return events;
    }

    @Test
    void afterProcessingAcknowledgesOnceTheListenerOrErrorHandlerIsDone() {
        assertThat(acknowledgementOrder(MqttAckMode.AFTER_PROCESSING, false))
                .containsExactly("handled", "acknowledged");
        assertThat(acknowledgementOrder(MqttAckMode.AFTER_PROCESSING, true))
                .containsExactly("handled", "error", "acknowledged");
        assertThat(acknowledgementOrder(null, false)).containsExactly("handled", "acknowledged");
    }

    @Test
    void onReceiptAcknowledgesBeforeProcessing() {
        assertThat(acknowledgementOrder(MqttAckMode.ON_RECEIPT, false).get(0)).isEqualTo("acknowledged");
    }

    @Test
    void manualLeavesASuccessfulMessageToTheListener() {
        assertThat(acknowledgementOrder(MqttAckMode.MANUAL, false)).containsExactly("handled");
        assertThat(acknowledgementOrder(MqttAckMode.MANUAL, true))
                .containsExactly("handled", "error", "acknowledged");
    }

    @Test
    void manualHandlersFindTheAcknowledgementInTheHeaders() {
        List<String> events = new ArrayList<>();
        SimpleMqttListenerEndpoint endpoint = SimpleMqttListenerEndpoint.builder("t")
                .ackMode(MqttAckMode.MANUAL)
                .messageHandler(message -> MqttMessageHeaderAccessor.wrap(message).getAcknowledgement().acknowledge())
                .build();
        DefaultMqttListenerContainer container = container(endpoint);
        container.start();

        subscriptions.deliver("t", MessageBuilder.withPayload("payload").build(), () -> events.add("acknowledged"));

        assertThat(events).containsExactly("acknowledged");
    }

    private List<String> interceptorEvents(MessageHandler handler, MqttMessageInterceptor... interceptors) {
        DefaultMqttListenerContainer container = new DefaultMqttListenerContainer(
                endpoint("a", List.of("t"), handler), subscriptions, new SyncTaskExecutor(),
                (message, exception) -> events.add("error"));
        container.setInterceptors(List.of(interceptors));
        container.start();
        subscriptions.deliver("t", MessageBuilder.withPayload("payload").build(), () -> events.add("acknowledged"));
        return events;
    }

    private final List<String> events = new ArrayList<>();

    private MqttMessageInterceptor recording(String name) {
        return new MqttMessageInterceptor() {

            @Override
            public Message<?> beforeHandle(Message<?> message) {
                events.add("before " + name);
                return MessageBuilder.fromMessage(message).setHeader("last", name).build();
            }

            @Override
            public void afterHandle(Message<?> message, Exception exception) {
                events.add("after " + name + (exception != null ? " " + exception.getMessage() : ""));
            }
        };
    }

    @Test
    void interceptorsRunAroundTheListenerAndCanChangeTheMessage() {
        assertThat(interceptorEvents(message -> events.add("handled " + message.getHeaders().get("last")),
                recording("1"), recording("2")))
                .containsExactly("before 1", "before 2", "handled 2", "after 2", "after 1", "acknowledged");
    }

    @Test
    void interceptorsSeeTheFailureBeforeTheErrorHandler() {
        assertThat(interceptorEvents(message -> {
            throw new IllegalStateException("boom");
        }, recording("1"))).containsExactly("before 1", "after 1 boom", "error", "acknowledged");
    }

    @Test
    void anInterceptorCanSkipAMessage() {
        MqttMessageInterceptor skipping = new MqttMessageInterceptor() {

            @Override
            public Message<?> beforeHandle(Message<?> message) {
                return null;
            }
        };

        assertThat(interceptorEvents(message -> events.add("handled"), recording("1"), skipping, recording("3")))
                .containsExactly("before 1", "after 1", "acknowledged");
    }

    @Test
    void aMessageTheExecutorRejectsIsReportedToTheErrorHandler() {
        List<Message<?>> failedMessages = new ArrayList<>();
        List<Exception> failures = new ArrayList<>();
        DefaultMqttListenerContainer container = new DefaultMqttListenerContainer(
                endpoint("sensors", List.of("t"), message -> {
                }),
                subscriptions,
                task -> {
                    throw new RejectedExecutionException("saturated");
                },
                (message, exception) -> {
                    failedMessages.add(message);
                    failures.add(exception);
                });
        container.start();

        subscriptions.deliver("t", MessageBuilder.withPayload("payload").build());

        assertThat(failures).singleElement()
                .isInstanceOf(MqttListenerOverflowException.class)
                .satisfies(failure -> assertThat(failure.getMessage()).contains("[sensors]"))
                .extracting(Throwable::getCause).isInstanceOf(RejectedExecutionException.class);
        assertThat(failedMessages).singleElement()
                .satisfies(message -> assertThat(message.getHeaders().get(MqttHeaders.LISTENER_ID))
                        .isEqualTo("sensors"));
    }
}
