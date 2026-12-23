package io.github.enesdurmus.mqtt.listener;

import io.github.enesdurmus.mqtt.core.MqttSubscriptionManager;

import org.jspecify.annotations.Nullable;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.core.task.TaskExecutor;
import org.springframework.scheduling.concurrent.ExecutorConfigurationSupport;
import org.springframework.util.Assert;

/**
 * Creates {@link DefaultMqttListenerContainer}s that share one {@link TaskExecutor}.
 *
 * <p>The auto-configuration creates the listener thread pool inside this factory rather than as
 * an {@code Executor} bean: an {@code Executor} or {@code TaskScheduler} bean makes Spring Boot
 * back off its own {@code applicationTaskExecutor} and {@code taskScheduler}, which would move
 * the application's {@code @Async} and {@code @Scheduled} work onto MQTT threads.
 */
public class DefaultMqttListenerContainerFactory implements MqttListenerContainerFactory, DisposableBean {

    private final MqttSubscriptionManager subscriptionManager;
    private final TaskExecutor taskExecutor;
    private final MqttListenerErrorHandler errorHandler;
    private final @Nullable ExecutorConfigurationSupport ownedExecutor;

    /**
     * Creates a factory dispatching to an executor managed elsewhere, typically a bean; it is
     * left running when this factory is destroyed.
     */
    public DefaultMqttListenerContainerFactory(MqttSubscriptionManager subscriptionManager,
                                               TaskExecutor taskExecutor,
                                               MqttListenerErrorHandler errorHandler) {
        this(subscriptionManager, taskExecutor, errorHandler, null);
    }

    private DefaultMqttListenerContainerFactory(MqttSubscriptionManager subscriptionManager,
                                                TaskExecutor taskExecutor,
                                                MqttListenerErrorHandler errorHandler,
                                                @Nullable ExecutorConfigurationSupport ownedExecutor) {
        Assert.notNull(subscriptionManager, "subscriptionManager must not be null");
        Assert.notNull(taskExecutor, "taskExecutor must not be null");
        Assert.notNull(errorHandler, "errorHandler must not be null");
        this.subscriptionManager = subscriptionManager;
        this.taskExecutor = taskExecutor;
        this.errorHandler = errorHandler;
        this.ownedExecutor = ownedExecutor;
    }

    /**
     * Creates a factory that owns {@code executor}: it is shut down, waiting for running
     * listeners as configured on it, when this factory is destroyed.
     */
    public static <E extends ExecutorConfigurationSupport & TaskExecutor> DefaultMqttListenerContainerFactory
    withOwnedExecutor(MqttSubscriptionManager subscriptionManager, E executor, MqttListenerErrorHandler errorHandler) {
        Assert.notNull(executor, "executor must not be null");
        return new DefaultMqttListenerContainerFactory(subscriptionManager, executor, errorHandler, executor);
    }

    @Override
    public MqttListenerContainer createContainer(MqttListenerEndpoint endpoint) {
        return new DefaultMqttListenerContainer(endpoint, subscriptionManager, taskExecutor, errorHandler);
    }

    /** The executor listener invocations are dispatched to. */
    public TaskExecutor getTaskExecutor() {
        return taskExecutor;
    }

    @Override
    public void destroy() {
        if (ownedExecutor != null) {
            ownedExecutor.shutdown();
        }
    }
}
