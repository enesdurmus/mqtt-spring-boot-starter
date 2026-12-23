package io.github.enesdurmus.mqtt.core;

/**
 * Observes the state of an {@link MqttConnection}.
 *
 * <p>Notifications arrive one at a time, in the order the events happened, on a thread owned by
 * the connection rather than Paho's callback thread, so implementations may block on the
 * connection, for example to subscribe or to publish and await the acknowledgement. A slow
 * listener delays the notifications that follow it.
 */
public interface MqttConnectionListener {

    /**
     * @param reconnect {@code true} when this is a re-establishment rather than the first connect
     */
    default void onConnected(boolean reconnect) {
    }

    /**
     * @param cause the failure that closed the connection, or {@code null} on a clean disconnect
     */
    default void onDisconnected(Throwable cause) {
    }
}
