package io.github.enesdurmus.mqtt.listener;

import io.github.enesdurmus.mqtt.core.MqttSubscriptionOptions;

import org.jspecify.annotations.Nullable;
import org.springframework.messaging.MessageHandler;

import java.util.List;

/**
 * Description of a listener: what it subscribes to, and what handles the messages.
 * Implementations are immutable once registered.
 *
 * @see MethodMqttListenerEndpoint
 * @see SimpleMqttListenerEndpoint
 */
public interface MqttListenerEndpoint {

    /** Unique id of the listener. */
    String getId();

    /** Resolved topic filters, never empty. */
    List<String> getTopics();

    /** Options every topic is subscribed with. */
    MqttSubscriptionOptions getSubscriptionOptions();

    /** Whether the owning container subscribes as soon as the context starts. */
    boolean isAutoStartup();

    /** Error handler for this endpoint, or {@code null} to use the application-wide one. */
    @Nullable
    MqttListenerErrorHandler getErrorHandler();

    /** Acknowledgement mode of this endpoint, or {@code null} to use the container factory's. */
    @Nullable
    default MqttAckMode getAckMode() {
        return null;
    }

    /** Number of threads reserved for this endpoint, or {@code null} to share the factory's executor. */
    @Nullable
    default Integer getConcurrency() {
        return null;
    }

    /** Creates the handler invoked for each message. Called once, when the container starts. */
    MessageHandler createMessageHandler();
}
