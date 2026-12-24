package io.github.enesdurmus.mqtt.listener;

import org.jspecify.annotations.Nullable;
import org.springframework.messaging.Message;

/**
 * Runs around every listener invocation, on the listener's thread. All beans of this type are
 * applied in {@link org.springframework.core.annotation.Order @Order}.
 */
public interface MqttMessageInterceptor {

    /**
     * Called before the listener. An exception thrown here is handled like one from the listener.
     *
     * @return the message to continue with, or {@code null} to acknowledge it without processing
     */
    @Nullable
    default Message<?> beforeHandle(Message<?> message) {
        return message;
    }

    /**
     * Called after the listener, and before the error handler, in reverse order. Runs only if this
     * interceptor's {@link #beforeHandle} returned a message.
     *
     * @param exception what the listener or a later interceptor threw, or {@code null}
     */
    default void afterHandle(Message<?> message, @Nullable Exception exception) {
    }
}
