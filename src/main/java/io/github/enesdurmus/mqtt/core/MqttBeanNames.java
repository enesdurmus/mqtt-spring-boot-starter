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

    /** The {@code TaskExecutor} that runs listeners. Only looked up, never contributed. */
    public static final String LISTENER_TASK_EXECUTOR = "mqttListenerTaskExecutor";

    /** The {@code MessageHandlerMethodFactory} that binds listener method arguments. */
    public static final String HANDLER_METHOD_FACTORY = "mqttHandlerMethodFactory";

    /** The {@code TaskScheduler} for connect retries. Only looked up, never contributed. */
    public static final String TASK_SCHEDULER = "mqttTaskScheduler";

    private MqttBeanNames() {
    }
}
