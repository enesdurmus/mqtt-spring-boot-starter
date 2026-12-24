package io.github.enesdurmus.mqtt.core;

import org.springframework.util.Assert;

/**
 * An MQTT 5 user property. Names may repeat within a message.
 *
 * @param name  the property name
 * @param value the property value
 */
public record MqttUserProperty(String name, String value) {

    public MqttUserProperty {
        Assert.notNull(name, "name must not be null");
        Assert.notNull(value, "value must not be null");
    }
}
