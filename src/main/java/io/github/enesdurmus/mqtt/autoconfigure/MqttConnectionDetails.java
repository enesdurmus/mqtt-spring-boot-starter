package io.github.enesdurmus.mqtt.autoconfigure;

import org.jspecify.annotations.Nullable;
import org.springframework.boot.autoconfigure.service.connection.ConnectionDetails;

/**
 * Where and as whom to connect. A bean of this type takes precedence over {@code mqtt.url},
 * {@code mqtt.username} and {@code mqtt.password}; Testcontainers' {@code @ServiceConnection}
 * contributes one.
 */
public interface MqttConnectionDetails extends ConnectionDetails {

    /** Returns the broker URL, for example {@code tcp://localhost:1883}. */
    String getUrl();

    /** Returns the username, or {@code null} to connect without one. */
    @Nullable
    default String getUsername() {
        return null;
    }

    /** Returns the password, or {@code null} to connect without one. */
    @Nullable
    default String getPassword() {
        return null;
    }
}
