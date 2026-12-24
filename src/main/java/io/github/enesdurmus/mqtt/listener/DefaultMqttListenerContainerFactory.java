package io.github.enesdurmus.mqtt.listener;

import io.github.enesdurmus.mqtt.core.MqttSubscriptionManager;

import org.jspecify.annotations.Nullable;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.core.task.TaskExecutor;
import org.springframework.scheduling.concurrent.ExecutorConfigurationSupport;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.util.Assert;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;

/** Creates {@link DefaultMqttListenerContainer}s that share an executor and a default error handler. */
public class DefaultMqttListenerContainerFactory implements MqttListenerContainerFactory, DisposableBean {

    private final MqttSubscriptionManager subscriptionManager;
    private final TaskExecutor taskExecutor;
    private final MqttListenerErrorHandler errorHandler;
    private final @Nullable ExecutorConfigurationSupport ownedExecutor;
    private final List<ThreadPoolTaskExecutor> dedicatedExecutors = new CopyOnWriteArrayList<>();
    private MqttAckMode ackMode = MqttAckMode.AFTER_PROCESSING;
    private Consumer<ThreadPoolTaskExecutor> dedicatedExecutorCustomizer = executor -> {
    };

    /** Creates a factory that uses {@code taskExecutor} without managing its lifecycle. */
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

    /** Creates a factory that shuts {@code executor} down when it is destroyed. */
    public static <E extends ExecutorConfigurationSupport & TaskExecutor> DefaultMqttListenerContainerFactory
    withOwnedExecutor(MqttSubscriptionManager subscriptionManager, E executor, MqttListenerErrorHandler errorHandler) {
        Assert.notNull(executor, "executor must not be null");
        return new DefaultMqttListenerContainerFactory(subscriptionManager, executor, errorHandler, executor);
    }

    @Override
    public MqttListenerContainer createContainer(MqttListenerEndpoint endpoint) {
        Integer concurrency = endpoint.getConcurrency();
        TaskExecutor executor = concurrency != null
                ? createDedicatedExecutor(endpoint.getId(), concurrency)
                : taskExecutor;
        return new DefaultMqttListenerContainer(endpoint, subscriptionManager, executor, errorHandler, ackMode);
    }

    private TaskExecutor createDedicatedExecutor(String listenerId, int concurrency) {
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        dedicatedExecutorCustomizer.accept(executor);
        executor.setCorePoolSize(concurrency);
        executor.setMaxPoolSize(concurrency);
        executor.setThreadNamePrefix("mqtt-listener-" + listenerId + "-");
        executor.initialize();
        dedicatedExecutors.add(executor);
        return executor;
    }

    /**
     * Configures the executors created for endpoints with a concurrency of their own, for example
     * their queue capacity. The pool size and thread names are set afterwards.
     */
    public void setDedicatedExecutorCustomizer(Consumer<ThreadPoolTaskExecutor> customizer) {
        Assert.notNull(customizer, "customizer must not be null");
        this.dedicatedExecutorCustomizer = customizer;
    }

    /** Sets the mode for listeners that do not choose one. Defaults to after-processing. */
    public void setAckMode(MqttAckMode ackMode) {
        Assert.notNull(ackMode, "ackMode must not be null");
        this.ackMode = ackMode;
    }

    /** Returns the executor listeners run on. */
    public TaskExecutor getTaskExecutor() {
        return taskExecutor;
    }

    @Override
    public void destroy() {
        dedicatedExecutors.forEach(ThreadPoolTaskExecutor::shutdown);
        dedicatedExecutors.clear();
        if (ownedExecutor != null) {
            ownedExecutor.shutdown();
        }
    }
}
