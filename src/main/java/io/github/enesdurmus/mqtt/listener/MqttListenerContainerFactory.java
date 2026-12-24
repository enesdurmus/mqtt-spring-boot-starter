package io.github.enesdurmus.mqtt.listener;

/**
 * Creates a {@link MqttListenerContainer} for an endpoint. Declare a bean of this type to
 * replace the container implementation or its defaults.
 */
@FunctionalInterface
public interface MqttListenerContainerFactory {

    /** Creates a stopped container for the endpoint. */
    MqttListenerContainer createContainer(MqttListenerEndpoint endpoint);
}
