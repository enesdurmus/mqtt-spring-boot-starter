package io.github.enesdurmus.mqtt.core;

/**
 * {@link org.springframework.context.SmartLifecycle#getPhase() Lifecycle phases}. Startup runs in
 * ascending order and shutdown in descending order. Listeners are registered before the connection
 * is opened and removed after it is closed, so a persistent session loses no messages on a restart.
 */
public final class MqttPhases {

    /** Listener containers. */
    public static final int LISTENERS = Integer.MAX_VALUE - 3000;
    /** The broker connection. */
    public static final int CONNECTION = Integer.MAX_VALUE - 2000;
    /** Subscribing at the broker, and finishing received messages on shutdown. */
    public static final int SUBSCRIPTIONS = Integer.MAX_VALUE - 1000;

    private MqttPhases() {
    }
}
