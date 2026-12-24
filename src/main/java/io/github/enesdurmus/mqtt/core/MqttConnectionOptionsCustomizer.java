package io.github.enesdurmus.mqtt.core;

import org.eclipse.paho.mqttv5.client.MqttConnectionOptions;

/**
 * Callback for tuning the Paho connection options beyond what the {@code mqtt.*} properties
 * expose — TLS socket factories, custom WebSocket headers, authentication data, and so on.
 *
 * <p>All beans of this type are applied in {@link org.springframework.core.Ordered} order.
 */
@FunctionalInterface
public interface MqttConnectionOptionsCustomizer {

    /** Changes the options before the client connects. */
    void customize(MqttConnectionOptions options);
}
