package io.github.enesdurmus.mqtt.core;

/**
 * Acknowledges a received QoS 1 message to the broker. Listeners in manual acknowledgement mode
 * take it as a method parameter.
 */
@FunctionalInterface
public interface MqttAcknowledgement {

    /**
     * Marks the message as handled. May be called from any thread; repeated calls have no effect.
     * Acknowledgements reach the broker in the order the messages arrived, so this one is held
     * back until every earlier message is acknowledged too.
     */
    void acknowledge();
}
