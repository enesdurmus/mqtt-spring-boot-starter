package io.github.enesdurmus.mqtt.core;

import io.github.enesdurmus.mqtt.MqttPublishException;

import org.springframework.messaging.core.MessageSendingOperations;

import java.time.Duration;
import java.util.Map;

/**
 * Publishing contract. Extends Spring's {@link MessageSendingOperations} with the MQTT-specific
 * QoS and RETAIN controls, so both {@code convertAndSend(...)} and {@code publish(...)} styles
 * are available.
 *
 * <p>Every method throws {@link MqttPublishException} on failure; Paho's checked exceptions are
 * never propagated.
 */
public interface MqttOperations extends MessageSendingOperations<String> {

    /** Publishes at QoS 0 without retaining. */
    void publish(String topic, Object payload);

    /** Publishes without retaining. */
    void publish(String topic, Object payload, int qos);

    /** Publishes a message. */
    void publish(String topic, Object payload, int qos, boolean retained);

    /** Publishes a message with additional {@link MqttHeaders}. */
    void publish(String topic, Object payload, int qos, boolean retained, Map<String, Object> headers);

    /**
     * Publishes a retained message, so the broker keeps it as the last known value for the topic
     * and delivers it to every future subscriber.
     */
    void retain(String topic, Object payload);

    /** Publishes a retained message at the given QoS. */
    void retain(String topic, Object payload, int qos);

    /**
     * Removes the retained message for a topic by publishing a zero-length retained payload,
     * as required by the MQTT specification. Subscribers connecting afterwards receive nothing
     * until a new message is published.
     */
    void clearRetained(String topic);

    /** Removes the retained message for a topic at the given QoS. */
    void clearRetained(String topic, int qos);

    /**
     * Publishes a request at QoS 0 and waits for the reply.
     *
     * @throws io.github.enesdurmus.mqtt.MqttReplyException if no reply arrives within {@code timeout}
     */
    default <T> T sendAndReceive(String topic, Object payload, Class<T> replyType, Duration timeout) {
        return sendAndReceive(topic, payload, Map.of(), replyType, timeout);
    }

    /**
     * Publishes a request with additional {@link MqttHeaders} and waits for the reply. The request
     * carries an MQTT 5 response topic and correlation data, which the responder has to use. Do not
     * call this from a listener that can occupy every listener thread.
     *
     * @throws io.github.enesdurmus.mqtt.MqttReplyException if no reply arrives within {@code timeout}
     */
    default <T> T sendAndReceive(String topic, Object payload, Map<String, Object> headers,
                                 Class<T> replyType, Duration timeout) {
        throw new UnsupportedOperationException(getClass().getName() + " does not support request/reply");
    }
}
