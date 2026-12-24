package io.github.enesdurmus.mqtt.listener;

import org.springframework.context.SmartLifecycle;

import java.util.List;

/**
 * Manages the subscriptions of a single {@link MqttListenerEndpoint} and can be started and
 * stopped independently of the application context.
 */
public interface MqttListenerContainer extends SmartLifecycle {

    /** Returns the id the listener is registered under. */
    String getListenerId();

    /** Returns the topic filters the listener subscribes to. */
    List<String> getTopics();
}
