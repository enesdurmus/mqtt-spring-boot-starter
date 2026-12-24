package io.github.enesdurmus.mqtt;

import org.springframework.messaging.Message;

/** Reported to the error handler when a message is dropped because every listener thread is busy. */
public class MqttListenerOverflowException extends MqttClientException {

    private static final long serialVersionUID = 1L;

    public MqttListenerOverflowException(Message<?> message, String description, Throwable cause) {
        super(message, description, cause);
    }
}
