package io.github.enesdurmus.mqtt.core;

/**
 * Message header names used by this starter. Names prefixed {@code mqtt_received} are inbound
 * only; the remaining names are honoured on outbound messages sent through {@link MqttOperations}.
 *
 * @see MqttMessageHeaderAccessor
 */
public final class MqttHeaders {

    private static final String PREFIX = "mqtt_";

    /** Topic to publish to. Outbound, {@code String}. */
    public static final String TOPIC = PREFIX + "topic";
    /** QoS to publish with. Outbound, {@code Integer}. */
    public static final String QOS = PREFIX + "qos";
    /** Whether to publish as a retained message. Outbound, {@code Boolean}. */
    public static final String RETAINED = PREFIX + "retained";

    /** Topic the message was published to. Inbound, {@code String}. */
    public static final String RECEIVED_TOPIC = PREFIX + "receivedTopic";
    /** QoS the message was delivered with. Inbound, {@code Integer}. */
    public static final String RECEIVED_QOS = PREFIX + "receivedQos";
    /** Whether the broker set the RETAIN flag. Inbound, {@code Boolean}. */
    public static final String RECEIVED_RETAINED = PREFIX + "receivedRetained";
    /** Whether this may be a redelivery. Inbound, {@code Boolean}. */
    public static final String DUPLICATE = PREFIX + "duplicate";
    /** MQTT packet identifier. Inbound, {@code Integer}. */
    public static final String ID = PREFIX + "id";

    /** MQTT 5 content type, {@code String}. */
    public static final String CONTENT_TYPE = PREFIX + "contentType";
    /** MQTT 5 response topic, {@code String}. */
    public static final String RESPONSE_TOPIC = PREFIX + "responseTopic";
    /** MQTT 5 correlation data, {@code byte[]}. */
    public static final String CORRELATION_DATA = PREFIX + "correlationData";
    /** MQTT 5 message expiry interval in seconds, {@code Long}. */
    public static final String MESSAGE_EXPIRY_INTERVAL = PREFIX + "messageExpiryInterval";
    /** MQTT 5 user properties as a {@code Map<String, String>}, with the first value of each name. */
    public static final String USER_PROPERTIES = PREFIX + "userProperties";
    /** Every MQTT 5 user property in order, as a {@code List} of {@link MqttUserProperty}. */
    public static final String USER_PROPERTY_LIST = PREFIX + "userPropertyList";

    /** Id of the listener that received the message. */
    public static final String LISTENER_ID = PREFIX + "listenerId";

    /** {@link MqttAcknowledgement} of a message received in manual acknowledgement mode. */
    public static final String ACKNOWLEDGEMENT = PREFIX + "acknowledgement";

    private MqttHeaders() {
    }
}
