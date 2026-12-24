package io.github.enesdurmus.mqtt;

/** Thrown when a request receives no reply in time. */
public class MqttReplyException extends MqttClientException {

    private static final long serialVersionUID = 1L;

    public MqttReplyException(String description) {
        super(description);
    }

    public MqttReplyException(String description, Throwable cause) {
        super(description, cause);
    }
}
