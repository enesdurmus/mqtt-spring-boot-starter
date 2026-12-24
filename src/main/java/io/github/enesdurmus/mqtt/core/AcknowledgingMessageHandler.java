package io.github.enesdurmus.mqtt.core;

import org.springframework.messaging.Message;
import org.springframework.messaging.MessageHandler;

/**
 * A {@link MessageHandler} that decides itself when a message is acknowledged. For any other
 * handler, {@link DefaultMqttSubscriptionManager} acknowledges once {@code handleMessage} returns.
 */
@FunctionalInterface
public interface AcknowledgingMessageHandler extends MessageHandler {

    /**
     * Handles a message.
     *
     * @param acknowledgement must be called eventually, whether or not processing succeeds
     */
    void handleMessage(Message<?> message, MqttAcknowledgement acknowledgement);

    @Override
    default void handleMessage(Message<?> message) {
        handleMessage(message, () -> {
        });
    }
}
