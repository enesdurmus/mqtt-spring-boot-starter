package io.github.enesdurmus.mqtt.autoconfigure;

import org.jspecify.annotations.Nullable;
import org.springframework.util.Assert;
import org.springframework.util.StringUtils;

/** Reads the connection details from {@link MqttProperties}. */
class PropertiesMqttConnectionDetails implements MqttConnectionDetails {

    private final MqttProperties properties;

    PropertiesMqttConnectionDetails(MqttProperties properties) {
        this.properties = properties;
    }

    @Override
    public String getUrl() {
        String url = properties.getUrl();
        Assert.state(StringUtils.hasText(url), "mqtt.url must be set");
        return url;
    }

    @Override
    @Nullable
    public String getUsername() {
        return properties.getUsername();
    }

    @Override
    @Nullable
    public String getPassword() {
        return properties.getPassword();
    }
}
