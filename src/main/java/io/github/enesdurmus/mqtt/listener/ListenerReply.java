package io.github.enesdurmus.mqtt.listener;

import io.github.enesdurmus.mqtt.core.MqttHeaders;
import io.github.enesdurmus.mqtt.core.MqttMessageHeaderAccessor;
import io.github.enesdurmus.mqtt.core.MqttOperations;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.messaging.Message;
import org.springframework.util.StringUtils;

import java.util.HashMap;
import java.util.Map;

/** Publishes what a listener returns to the requester's response topic, or else to a default topic. */
record ListenerReply(MqttOperations operations, @Nullable String defaultTopic) {

    private static final Logger log = LoggerFactory.getLogger(ListenerReply.class);

    void send(Message<?> request, @Nullable Object result) {
        if (result == null) {
            return;
        }
        MqttMessageHeaderAccessor requestHeaders = MqttMessageHeaderAccessor.wrap(request);
        String topic = StringUtils.hasText(requestHeaders.getResponseTopic())
                ? requestHeaders.getResponseTopic()
                : defaultTopic;
        if (!StringUtils.hasText(topic)) {
            log.debug("Listener [{}] has no topic to reply to: the message carries no response topic",
                    requestHeaders.getListenerId());
            return;
        }

        Map<String, Object> headers = new HashMap<>();
        headers.put(MqttHeaders.QOS, requestHeaders.getQos());
        Object payload = result;
        if (result instanceof Message<?> message) {
            headers.putAll(message.getHeaders());
            payload = message.getPayload();
        }
        byte[] correlationData = requestHeaders.getCorrelationData();
        if (correlationData != null) {
            headers.put(MqttHeaders.CORRELATION_DATA, correlationData);
        }
        operations.convertAndSend(topic, payload, headers);
    }
}
