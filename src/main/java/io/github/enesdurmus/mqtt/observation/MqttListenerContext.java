package io.github.enesdurmus.mqtt.observation;

import io.github.enesdurmus.mqtt.core.MqttMessageHeaderAccessor;
import io.github.enesdurmus.mqtt.core.MqttUserProperty;

import io.micrometer.observation.transport.ReceiverContext;
import org.springframework.messaging.Message;

/** Context of an {@code mqtt.listener} observation. The trace context comes from the user properties. */
public final class MqttListenerContext extends ReceiverContext<Message<?>> {

    private final String listenerId;
    private final String topicFilter;

    /** Creates a context for a message received through the subscription to {@code topicFilter}. */
    public MqttListenerContext(String listenerId, String topicFilter, Message<?> message) {
        super((carrier, key) -> MqttMessageHeaderAccessor.wrap(carrier).getUserPropertyList().stream()
                .filter(property -> property.name().equalsIgnoreCase(key))
                .map(MqttUserProperty::value)
                .findFirst()
                .orElse(null));
        this.listenerId = listenerId;
        this.topicFilter = topicFilter;
        setCarrier(message);
        setRemoteServiceName("mqtt");
    }

    /** Returns the id of the listener. */
    public String getListenerId() {
        return listenerId;
    }

    /** Returns the topic filter the message was received through. */
    public String getTopicFilter() {
        return topicFilter;
    }
}
