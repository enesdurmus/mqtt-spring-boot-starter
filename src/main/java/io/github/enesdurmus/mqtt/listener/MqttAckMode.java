package io.github.enesdurmus.mqtt.listener;

import io.github.enesdurmus.mqtt.core.MqttAcknowledgement;

/**
 * When a received QoS 1 message is acknowledged to the broker. QoS 0 has no acknowledgement, and
 * the client library acknowledges QoS 2 messages on arrival whatever the mode.
 */
public enum MqttAckMode {

    /**
     * After the listener returns, or after the error handler has dealt with its exception. A
     * persistent session redelivers messages whose processing a crash interrupted.
     */
    AFTER_PROCESSING,

    /** As soon as the message is handed to a listener thread. A crash can lose it. */
    ON_RECEIPT,

    /**
     * When the listener calls {@link MqttAcknowledgement#acknowledge()}. A message whose listener
     * throws is acknowledged after the error handler returns.
     */
    MANUAL
}
