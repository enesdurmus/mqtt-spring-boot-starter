package io.github.enesdurmus.mqtt.listener;

import io.github.enesdurmus.mqtt.MqttListenerOverflowException;
import io.github.enesdurmus.mqtt.core.AcknowledgingMessageHandler;
import io.github.enesdurmus.mqtt.core.MqttAcknowledgement;
import io.github.enesdurmus.mqtt.core.MqttHeaders;
import io.github.enesdurmus.mqtt.core.MqttPhases;
import io.github.enesdurmus.mqtt.core.MqttSubscriptionManager;
import io.github.enesdurmus.mqtt.core.MqttTopicFilters;
import io.github.enesdurmus.mqtt.observation.MqttListenerContext;
import io.github.enesdurmus.mqtt.observation.MqttObservations;

import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.task.TaskExecutor;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessageHandler;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.util.Assert;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Subscribes an endpoint's topics and dispatches every message to a {@link TaskExecutor}, so a
 * slow listener never blocks the MQTT network thread or any other listener.
 */
public class DefaultMqttListenerContainer implements MqttListenerContainer {

    private static final Logger log = LoggerFactory.getLogger(DefaultMqttListenerContainer.class);

    private final MqttListenerEndpoint endpoint;
    private final MqttSubscriptionManager subscriptionManager;
    private final TaskExecutor taskExecutor;
    private final MqttListenerErrorHandler defaultErrorHandler;
    private final MqttAckMode ackMode;
    private List<MqttMessageInterceptor> interceptors = List.of();
    private ObservationRegistry observationRegistry = ObservationRegistry.NOOP;

    private final Object lifecycleMonitor = new Object();
    private final List<MqttSubscriptionManager.SubscriptionHandle> handles = new ArrayList<>();
    private volatile boolean running;

    /** Creates a container that acknowledges after processing by default. */
    public DefaultMqttListenerContainer(MqttListenerEndpoint endpoint,
                                        MqttSubscriptionManager subscriptionManager,
                                        TaskExecutor taskExecutor,
                                        MqttListenerErrorHandler defaultErrorHandler) {
        this(endpoint, subscriptionManager, taskExecutor, defaultErrorHandler, MqttAckMode.AFTER_PROCESSING);
    }

    /** @param defaultAckMode used when the endpoint does not set a mode of its own */
    public DefaultMqttListenerContainer(MqttListenerEndpoint endpoint,
                                        MqttSubscriptionManager subscriptionManager,
                                        TaskExecutor taskExecutor,
                                        MqttListenerErrorHandler defaultErrorHandler,
                                        MqttAckMode defaultAckMode) {
        Assert.notNull(endpoint, "endpoint must not be null");
        Assert.notEmpty(endpoint.getTopics(), "endpoint must declare at least one topic");
        Assert.notNull(subscriptionManager, "subscriptionManager must not be null");
        Assert.notNull(taskExecutor, "taskExecutor must not be null");
        Assert.notNull(defaultErrorHandler, "defaultErrorHandler must not be null");
        Assert.notNull(defaultAckMode, "defaultAckMode must not be null");
        for (String topic : endpoint.getTopics()) {
            try {
                MqttTopicFilters.validate(topic);
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("MQTT listener [" + endpoint.getId() + "]: " + e.getMessage(), e);
            }
            Assert.isTrue(!(endpoint.getSubscriptionOptions().isNoLocal() && MqttTopicFilters.isShared(topic)),
                    () -> "MQTT listener [" + endpoint.getId() + "]: noLocal is not allowed on shared subscription ["
                            + topic + "] (MQTT-3.8.3-4)");
        }
        this.endpoint = endpoint;
        this.subscriptionManager = subscriptionManager;
        this.taskExecutor = taskExecutor;
        this.defaultErrorHandler = defaultErrorHandler;
        MqttAckMode endpointAckMode = endpoint.getAckMode();
        this.ackMode = endpointAckMode != null ? endpointAckMode : defaultAckMode;
    }

    /** Sets the interceptors to run around the listener, in order. */
    public void setInterceptors(List<MqttMessageInterceptor> interceptors) {
        Assert.notNull(interceptors, "interceptors must not be null");
        this.interceptors = List.copyOf(interceptors);
    }

    /** Records an observation for every processed message. Nothing is recorded by default. */
    public void setObservationRegistry(ObservationRegistry observationRegistry) {
        Assert.notNull(observationRegistry, "observationRegistry must not be null");
        this.observationRegistry = observationRegistry;
    }

    @Override
    public String getListenerId() {
        return endpoint.getId();
    }

    @Override
    public List<String> getTopics() {
        return endpoint.getTopics();
    }

    @Override
    public void start() {
        synchronized (lifecycleMonitor) {
            if (running) {
                return;
            }
            MessageHandler handler = endpoint.createMessageHandler();
            try {
                for (String topic : endpoint.getTopics()) {
                    AcknowledgingMessageHandler dispatching =
                            (message, acknowledgement) -> dispatch(topic, handler, message, acknowledgement);
                    handles.add(subscriptionManager.subscribe(topic, endpoint.getSubscriptionOptions(), dispatching));
                }
            } catch (RuntimeException e) {
                cancelHandles();
                throw e;
            }
            running = true;
        }
        log.info("Started MQTT listener [{}] on {}", endpoint.getId(), endpoint.getTopics());
    }

    @Override
    public void stop() {
        synchronized (lifecycleMonitor) {
            if (!running) {
                return;
            }
            cancelHandles();
            running = false;
        }
        log.info("Stopped MQTT listener [{}]", endpoint.getId());
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public boolean isAutoStartup() {
        return endpoint.isAutoStartup();
    }

    @Override
    public int getPhase() {
        return MqttPhases.LISTENERS;
    }

    private void dispatch(String topicFilter, MessageHandler handler, Message<?> message,
                          MqttAcknowledgement acknowledgement) {
        MessageBuilder<?> builder = MessageBuilder.fromMessage(message)
                .setHeader(MqttHeaders.LISTENER_ID, endpoint.getId());
        if (ackMode == MqttAckMode.MANUAL) {
            builder.setHeader(MqttHeaders.ACKNOWLEDGEMENT, acknowledgement);
        }
        Message<?> tagged = builder.build();
        try {
            taskExecutor.execute(() -> observe(topicFilter, handler, tagged, acknowledgement));
            if (ackMode == MqttAckMode.ON_RECEIPT) {
                acknowledgement.acknowledge();
            }
        } catch (RejectedExecutionException e) {
            handleError(tagged, new MqttListenerOverflowException(tagged,
                    "Listener [" + endpoint.getId() + "] dropped a message: every listener thread is busy. "
                            + "Raise mqtt.listener.concurrency or mqtt.listener.queue-capacity, "
                            + "or set mqtt.listener.overflow=block", e));
            acknowledgement.acknowledge();
        }
    }

    private void observe(String topicFilter, MessageHandler handler, Message<?> message,
                         MqttAcknowledgement acknowledgement) {
        if (observationRegistry.isNoop()) {
            process(handler, message, acknowledgement, Observation.NOOP);
            return;
        }
        Observation observation = MqttObservations.listener(observationRegistry,
                new MqttListenerContext(endpoint.getId(), topicFilter, message)).start();
        try {
            observation.scoped(() -> process(handler, message, acknowledgement, observation));
        } finally {
            observation.stop();
        }
    }

    private void process(MessageHandler handler, Message<?> message, MqttAcknowledgement acknowledgement,
                         Observation observation) {
        boolean handled = false;
        try {
            handled = intercept(handler, message);
        } catch (Exception e) {
            observation.error(e);
            handleError(message, e);
        } finally {
            if (!handled || ackMode != MqttAckMode.MANUAL) {
                acknowledgement.acknowledge();
            }
        }
    }

    private boolean intercept(MessageHandler handler, Message<?> message) {
        Deque<Runnable> completions = new ArrayDeque<>();
        AtomicReference<@Nullable Exception> failure = new AtomicReference<>();
        Message<?> current = message;
        try {
            for (MqttMessageInterceptor interceptor : interceptors) {
                Message<?> intercepted = interceptor.beforeHandle(current);
                if (intercepted == null) {
                    return false;
                }
                current = intercepted;
                completions.push(() -> afterHandle(interceptor, intercepted, failure.get()));
            }
            handler.handleMessage(current);
            return true;
        } catch (RuntimeException e) {
            failure.set(e);
            throw e;
        } finally {
            completions.forEach(Runnable::run);
        }
    }

    private void afterHandle(MqttMessageInterceptor interceptor, Message<?> message, @Nullable Exception exception) {
        try {
            interceptor.afterHandle(message, exception);
        } catch (RuntimeException e) {
            log.error("Interceptor [{}] for listener [{}] threw an exception", interceptor, endpoint.getId(), e);
        }
    }

    private void handleError(Message<?> message, Exception exception) {
        MqttListenerErrorHandler handler = endpoint.getErrorHandler();
        if (handler == null) {
            handler = defaultErrorHandler;
        }
        try {
            handler.handleError(message, exception);
        } catch (Exception e) {
            log.error("Error handler for listener [{}] threw an exception", endpoint.getId(), e);
        }
    }

    private void cancelHandles() {
        handles.forEach(MqttSubscriptionManager.SubscriptionHandle::cancel);
        handles.clear();
    }
}
