package io.github.enesdurmus.mqtt.core;

/**
 * Names of the infrastructure beans the auto-configuration contributes or looks up. Declaring a
 * bean under one of these names replaces the default.
 *
 * <p>Declared here so the listener infrastructure can reference them without depending on the
 * {@code autoconfigure} package.
 */
public final class MqttBeanNames {

    /** The {@code MessageConverter} used for both inbound and outbound payload conversion. */
    public static final String MESSAGE_CONVERTER = "mqttMessageConverter";

    /**
     * A {@code TaskExecutor} that listener invocations are dispatched to. Not contributed by
     * default: the listener pool is internal to the listener container factory, so that Spring
     * Boot keeps its own {@code applicationTaskExecutor}. Declare a bean under this name to supply
     * your own.
     */
    public static final String LISTENER_TASK_EXECUTOR = "mqttListenerTaskExecutor";

    /** The {@code MessageHandlerMethodFactory} that binds listener method arguments. */
    public static final String HANDLER_METHOD_FACTORY = "mqttHandlerMethodFactory";

    /**
     * A {@code TaskScheduler} for connect attempts. Not contributed by default: the connection
     * owns a thread of its own, so that Spring Boot keeps its own {@code taskScheduler}. Declare a
     * bean under this name to supply your own.
     */
    public static final String TASK_SCHEDULER = "mqttTaskScheduler";

    private MqttBeanNames() {
    }
}
