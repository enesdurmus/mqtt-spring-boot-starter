package io.github.enesdurmus.mqtt.listener;

import io.github.enesdurmus.mqtt.MqttListenerOverflowException;
import io.github.enesdurmus.mqtt.core.MqttHeaders;
import io.github.enesdurmus.mqtt.core.MqttPhases;
import io.github.enesdurmus.mqtt.core.MqttSubscriptionManager;
import io.github.enesdurmus.mqtt.core.MqttTopicFilters;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.task.TaskExecutor;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessageHandler;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.util.Assert;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.RejectedExecutionException;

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

    private final Object lifecycleMonitor = new Object();
    private final List<MqttSubscriptionManager.SubscriptionHandle> handles = new ArrayList<>();
    private volatile boolean running;

    public DefaultMqttListenerContainer(MqttListenerEndpoint endpoint,
                                        MqttSubscriptionManager subscriptionManager,
                                        TaskExecutor taskExecutor,
                                        MqttListenerErrorHandler defaultErrorHandler) {
        Assert.notNull(endpoint, "endpoint must not be null");
        Assert.notEmpty(endpoint.getTopics(), "endpoint must declare at least one topic");
        Assert.notNull(subscriptionManager, "subscriptionManager must not be null");
        Assert.notNull(taskExecutor, "taskExecutor must not be null");
        Assert.notNull(defaultErrorHandler, "defaultErrorHandler must not be null");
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
            MessageHandler dispatching = message -> dispatch(handler, message);
            try {
                for (String topic : endpoint.getTopics()) {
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
        return MqttPhases.SUBSCRIPTIONS;
    }

    private void dispatch(MessageHandler handler, Message<?> message) {
        Message<?> tagged = MessageBuilder.fromMessage(message)
                .setHeader(MqttHeaders.LISTENER_ID, endpoint.getId())
                .build();
        try {
            taskExecutor.execute(() -> {
                try {
                    handler.handleMessage(tagged);
                } catch (Exception e) {
                    handleError(tagged, e);
                }
            });
        } catch (RejectedExecutionException e) {
            handleError(tagged, new MqttListenerOverflowException(tagged,
                    "Listener [" + endpoint.getId() + "] dropped a message: every listener thread is busy. "
                            + "Raise mqtt.listener.concurrency or mqtt.listener.queue-capacity, "
                            + "or set mqtt.listener.overflow=block", e));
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
