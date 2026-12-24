package io.github.enesdurmus.mqtt.core;

import org.jspecify.annotations.Nullable;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageHeaderAccessor;

import java.util.Collections;
import java.util.List;
import java.util.Map;

/**
 * Typed access to {@link MqttHeaders} on a received message.
 *
 * <pre>{@code
 * MqttMessageHeaderAccessor mqtt = MqttMessageHeaderAccessor.wrap(message);
 * if (mqtt.isRetained()) { ... }
 * }</pre>
 */
public class MqttMessageHeaderAccessor extends MessageHeaderAccessor {

    /** Creates an accessor over the headers of {@code message}. */
    public MqttMessageHeaderAccessor(Message<?> message) {
        super(message);
    }

    /** Creates an accessor over the headers of {@code message}. */
    public static MqttMessageHeaderAccessor wrap(Message<?> message) {
        return new MqttMessageHeaderAccessor(message);
    }

    /** Returns the topic the message was published to. */
    @Nullable
    public String getReceivedTopic() {
        return getHeader(MqttHeaders.RECEIVED_TOPIC, String.class);
    }

    /** Returns the QoS the message was delivered with. */
    public int getQos() {
        Integer qos = getHeader(MqttHeaders.RECEIVED_QOS, Integer.class);
        return qos != null ? qos : 0;
    }

    /** Whether the broker set the RETAIN flag. */
    public boolean isRetained() {
        return Boolean.TRUE.equals(getHeader(MqttHeaders.RECEIVED_RETAINED, Boolean.class));
    }

    /** Whether this may be a redelivery. */
    public boolean isDuplicate() {
        return Boolean.TRUE.equals(getHeader(MqttHeaders.DUPLICATE, Boolean.class));
    }

    /** Returns the MQTT packet identifier, or 0 at QoS 0. */
    public int getMessageId() {
        Integer id = getHeader(MqttHeaders.ID, Integer.class);
        return id != null ? id : 0;
    }

    /** The MQTT 5 content-type property, distinct from the Spring {@code contentType} header. */
    @Nullable
    public String getMqttContentType() {
        return getHeader(MqttHeaders.CONTENT_TYPE, String.class);
    }

    /** Returns the topic the sender expects a reply on. */
    @Nullable
    public String getResponseTopic() {
        return getHeader(MqttHeaders.RESPONSE_TOPIC, String.class);
    }

    /** Returns the data that ties a reply to its request. */
    public byte @Nullable [] getCorrelationData() {
        return getHeader(MqttHeaders.CORRELATION_DATA, byte[].class);
    }

    /** Returns the remaining lifetime of the message in seconds. */
    @Nullable
    public Long getMessageExpiryInterval() {
        return getHeader(MqttHeaders.MESSAGE_EXPIRY_INTERVAL, Long.class);
    }

    /** Returns the id of the listener that received the message. */
    @Nullable
    public String getListenerId() {
        return getHeader(MqttHeaders.LISTENER_ID, String.class);
    }

    /** Present only in manual acknowledgement mode. */
    @Nullable
    public MqttAcknowledgement getAcknowledgement() {
        return getHeader(MqttHeaders.ACKNOWLEDGEMENT, MqttAcknowledgement.class);
    }

    /** Returns the user properties, with the first value of each name. */
    @SuppressWarnings("unchecked")
    public Map<String, String> getUserProperties() {
        Object value = getHeader(MqttHeaders.USER_PROPERTIES);
        return value instanceof Map ? (Map<String, String>) value : Collections.emptyMap();
    }

    /** Returns every user property in order, including repeated names. */
    @SuppressWarnings("unchecked")
    public List<MqttUserProperty> getUserPropertyList() {
        Object value = getHeader(MqttHeaders.USER_PROPERTY_LIST);
        if (value instanceof List) {
            return (List<MqttUserProperty>) value;
        }
        return getUserProperties().entrySet().stream()
                .map(entry -> new MqttUserProperty(entry.getKey(), entry.getValue()))
                .toList();
    }

    @Nullable
    private <T> T getHeader(String name, Class<T> type) {
        Object value = getHeader(name);
        return type.isInstance(value) ? type.cast(value) : null;
    }
}
