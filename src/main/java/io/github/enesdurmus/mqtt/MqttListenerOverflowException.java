package io.github.enesdurmus.mqtt;

import org.springframework.messaging.Message;

public class MqttListenerOverflowException extends MqttClientException {

    private static final long serialVersionUID = 1L;

    public MqttListenerOverflowException(Message<?> message, String description, Throwable cause) {
        super(message, description, cause);
    }
}
