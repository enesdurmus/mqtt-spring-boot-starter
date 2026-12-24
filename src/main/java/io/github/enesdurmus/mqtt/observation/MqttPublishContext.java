package io.github.enesdurmus.mqtt.observation;

import io.github.enesdurmus.mqtt.core.MqttUserProperty;

import io.micrometer.observation.transport.SenderContext;

import java.util.ArrayList;
import java.util.List;

/** Context of an {@code mqtt.publish} observation. The trace context goes into the user properties. */
public final class MqttPublishContext extends SenderContext<List<MqttUserProperty>> {

    private final String topic;
    private final int qos;

    /** Creates a context for a message that already carries {@code userProperties}. */
    public MqttPublishContext(String topic, int qos, List<MqttUserProperty> userProperties) {
        super((carrier, key, value) -> {
            if (carrier != null) {
                carrier.removeIf(property -> property.name().equalsIgnoreCase(key));
                carrier.add(new MqttUserProperty(key, value));
            }
        });
        this.topic = topic;
        this.qos = qos;
        setCarrier(new ArrayList<>(userProperties));
        setRemoteServiceName("mqtt");
    }

    /** Returns the topic the message is published to. */
    public String getTopic() {
        return topic;
    }

    /** Returns the QoS the message is published with. */
    public int getQos() {
        return qos;
    }
}
