package io.github.enesdurmus.mqtt.core;

import io.github.enesdurmus.mqtt.MqttConversionException;
import io.github.enesdurmus.mqtt.observation.MqttObservations;
import io.github.enesdurmus.mqtt.observation.MqttPublishContext;

import io.micrometer.observation.ObservationRegistry;
import org.eclipse.paho.mqttv5.common.packet.UserProperty;
import org.jspecify.annotations.Nullable;
import org.springframework.messaging.Message;
import org.springframework.messaging.core.AbstractMessageSendingTemplate;
import org.springframework.util.Assert;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Default {@link MqttOperations} implementation.
 *
 * <p>Payload conversion is delegated to the configured
 * {@link org.springframework.messaging.converter.MessageConverter}, so {@code String} and
 * {@code byte[]} go out verbatim while other types are serialized as JSON. Outbound
 * {@link MqttHeaders} — {@code mqtt_qos}, {@code mqtt_retained}, {@code mqtt_contentType},
 * {@code mqtt_responseTopic}, {@code mqtt_correlationData}, {@code mqtt_messageExpiryInterval}
 * and {@code mqtt_userProperties} — are honoured on any message sent through this template.
 */
public class MqttTemplate extends AbstractMessageSendingTemplate<String> implements MqttOperations {

    private final MqttConnection connection;
    private final boolean awaitDelivery;
    private @Nullable ReplyExchange replyExchange;
    private ObservationRegistry observationRegistry = ObservationRegistry.NOOP;

    /**
     * Creates a template.
     *
     * @param awaitDelivery whether publishing waits for the broker to acknowledge the message
     */
    public MqttTemplate(MqttConnection connection, boolean awaitDelivery) {
        this.connection = connection;
        this.awaitDelivery = awaitDelivery;
    }

    /** Returns a template that differs from this one only in whether publishing waits for the broker. */
    public MqttTemplate withAwaitDelivery(boolean awaitDelivery) {
        MqttTemplate template = new MqttTemplate(connection, awaitDelivery);
        template.setMessageConverter(getMessageConverter());
        template.replyExchange = replyExchange;
        template.observationRegistry = observationRegistry;
        return template;
    }

    /** Enables {@link #sendAndReceive}, with replies arriving on {@code replyTopic}. */
    public void setReplyTopic(MqttSubscriptionManager subscriptionManager, String replyTopic) {
        this.replyExchange = new ReplyExchange(subscriptionManager, replyTopic);
    }

    /** Records an observation for every published message. Nothing is recorded by default. */
    public void setObservationRegistry(ObservationRegistry observationRegistry) {
        Assert.notNull(observationRegistry, "observationRegistry must not be null");
        this.observationRegistry = observationRegistry;
    }

    @Override
    public void publish(String topic, Object payload) {
        publish(topic, payload, 0, false);
    }

    @Override
    public void publish(String topic, Object payload, int qos) {
        publish(topic, payload, qos, false);
    }

    @Override
    public void publish(String topic, Object payload, int qos, boolean retained) {
        publish(topic, payload, qos, retained, Map.of());
    }

    @Override
    public void publish(String topic, Object payload, int qos, boolean retained, Map<String, Object> headers) {
        Map<String, Object> merged = new HashMap<>(headers);
        merged.put(MqttHeaders.QOS, Qos.validate(qos));
        merged.put(MqttHeaders.RETAINED, retained);
        convertAndSend(topic, payload, merged);
    }

    @Override
    public void retain(String topic, Object payload) {
        publish(topic, payload, 0, true);
    }

    @Override
    public void retain(String topic, Object payload, int qos) {
        publish(topic, payload, qos, true);
    }

    @Override
    public void clearRetained(String topic) {
        clearRetained(topic, 0);
    }

    @Override
    public void clearRetained(String topic, int qos) {
        Assert.hasText(topic, "topic must not be empty");
        org.eclipse.paho.mqttv5.common.MqttMessage message = new org.eclipse.paho.mqttv5.common.MqttMessage();
        message.setPayload(new byte[0]);
        message.setQos(Qos.validate(qos));
        message.setRetained(true);
        message.setProperties(new org.eclipse.paho.mqttv5.common.packet.MqttProperties());
        publish(topic, message, List.of());
    }

    @Override
    public <T> T sendAndReceive(String topic, Object payload, Map<String, Object> headers,
                                Class<T> replyType, Duration timeout) {
        Assert.notNull(replyType, "replyType must not be null");
        Assert.isTrue(timeout.toMillis() > 0, "timeout must be positive");
        ReplyExchange exchange = replyExchange;
        Assert.state(exchange != null, "No reply topic is set on this template");
        Message<?> reply = exchange.exchange(correlationData -> {
            Map<String, Object> request = new HashMap<>(headers);
            request.put(MqttHeaders.RESPONSE_TOPIC, exchange.getReplyTopic());
            request.put(MqttHeaders.CORRELATION_DATA, correlationData);
            convertAndSend(topic, payload, request);
        }, timeout);
        return convertReply(reply, replyType);
    }

    private <T> T convertReply(Message<?> reply, Class<T> replyType) {
        Object payload = reply.getPayload();
        Object converted = replyType.isInstance(payload)
                ? payload
                : getMessageConverter().fromMessage(reply, replyType);
        if (converted == null) {
            throw new MqttConversionException("Cannot convert a reply to " + replyType.getName());
        }
        return replyType.cast(converted);
    }

    @Override
    protected void doSend(String topic, Message<?> message) {
        Assert.hasText(topic, "topic must not be empty");
        publish(topic, toPahoMessage(message), MqttMessageHeaderAccessor.wrap(message).getUserPropertyList());
    }

    private void publish(String topic, org.eclipse.paho.mqttv5.common.MqttMessage message,
                         List<MqttUserProperty> userProperties) {
        if (observationRegistry.isNoop()) {
            connection.publish(topic, message, awaitDelivery);
            return;
        }
        MqttPublishContext context = new MqttPublishContext(topic, message.getQos(), userProperties);
        MqttObservations.publish(observationRegistry, context).observe(() -> {
            message.getProperties().setUserProperties(toUserProperties(Objects.requireNonNull(context.getCarrier())));
            connection.publish(topic, message, awaitDelivery);
        });
    }

    private org.eclipse.paho.mqttv5.common.MqttMessage toPahoMessage(Message<?> message) {
        MqttMessageHeaderAccessor headers = MqttMessageHeaderAccessor.wrap(message);

        org.eclipse.paho.mqttv5.common.MqttMessage target = new org.eclipse.paho.mqttv5.common.MqttMessage();
        target.setPayload(toBytes(message.getPayload()));
        target.setQos(Qos.validate(intHeader(message, MqttHeaders.QOS)));
        target.setRetained(Boolean.TRUE.equals(message.getHeaders().get(MqttHeaders.RETAINED, Boolean.class)));

        org.eclipse.paho.mqttv5.common.packet.MqttProperties properties =
                new org.eclipse.paho.mqttv5.common.packet.MqttProperties();
        properties.setContentType(headers.getMqttContentType());
        properties.setResponseTopic(headers.getResponseTopic());
        properties.setCorrelationData(headers.getCorrelationData());
        properties.setMessageExpiryInterval(headers.getMessageExpiryInterval());
        properties.setUserProperties(toUserProperties(headers.getUserPropertyList()));
        target.setProperties(properties);
        return target;
    }

    private byte[] toBytes(Object payload) {
        if (payload instanceof byte[] bytes) {
            return bytes;
        }
        if (payload instanceof String text) {
            return text.getBytes(StandardCharsets.UTF_8);
        }
        throw new MqttConversionException("Message converter produced an unsupported payload type: "
                + payload.getClass().getName() + ". Expected byte[] or String.");
    }

    private int intHeader(Message<?> message, String name) {
        Object value = message.getHeaders().get(name);
        return value instanceof Number number ? number.intValue() : 0;
    }

    private List<UserProperty> toUserProperties(List<MqttUserProperty> source) {
        List<UserProperty> properties = new ArrayList<>(source.size());
        source.forEach(property -> properties.add(new UserProperty(property.name(), property.value())));
        return properties;
    }
}
