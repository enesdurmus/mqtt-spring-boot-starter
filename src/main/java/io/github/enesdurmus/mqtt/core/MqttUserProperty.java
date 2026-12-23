package io.github.enesdurmus.mqtt.core;

import org.springframework.util.Assert;

public record MqttUserProperty(String name, String value) {

    public MqttUserProperty {
        Assert.notNull(name, "name must not be null");
        Assert.notNull(value, "value must not be null");
    }
}
