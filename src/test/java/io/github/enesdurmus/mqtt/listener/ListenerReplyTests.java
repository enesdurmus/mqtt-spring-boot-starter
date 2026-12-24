package io.github.enesdurmus.mqtt.listener;

import io.github.enesdurmus.mqtt.core.MqttHeaders;
import io.github.enesdurmus.mqtt.core.MqttOperations;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

class ListenerReplyTests {

    private final MqttOperations operations = mock(MqttOperations.class);
    private final Message<String> request = MessageBuilder.withPayload("ping")
            .setHeader(MqttHeaders.RESPONSE_TOPIC, "replies/42")
            .setHeader(MqttHeaders.CORRELATION_DATA, new byte[]{4, 2})
            .setHeader(MqttHeaders.RECEIVED_QOS, 1)
            .build();

    @SuppressWarnings("unchecked")
    private Map<String, Object> sentHeaders(String topic, Object payload) {
        ArgumentCaptor<Map<String, Object>> headers = ArgumentCaptor.forClass(Map.class);
        verify(operations).convertAndSend(eq(topic), eq(payload), headers.capture());
        return headers.getValue();
    }

    @Test
    void repliesToTheResponseTopicWithTheCorrelationDataAndQosOfTheRequest() {
        new ListenerReply(operations, "fallback").send(request, "pong");

        assertThat(sentHeaders("replies/42", "pong"))
                .containsEntry(MqttHeaders.CORRELATION_DATA, new byte[]{4, 2})
                .containsEntry(MqttHeaders.QOS, 1);
    }

    @Test
    void usesTheDefaultTopicWhenTheRequestHasNoResponseTopic() {
        new ListenerReply(operations, "fallback").send(MessageBuilder.withPayload("ping").build(), "pong");

        assertThat(sentHeaders("fallback", "pong")).doesNotContainKey(MqttHeaders.CORRELATION_DATA);
    }

    @Test
    void aReturnedMessageCanSetHeaders() {
        new ListenerReply(operations, null).send(request, MessageBuilder.withPayload("pong")
                .setHeader(MqttHeaders.QOS, 2).setHeader(MqttHeaders.CONTENT_TYPE, "text/plain").build());

        assertThat(sentHeaders("replies/42", "pong"))
                .containsEntry(MqttHeaders.QOS, 2)
                .containsEntry(MqttHeaders.CONTENT_TYPE, "text/plain");
    }

    @Test
    void sendsNothingWithoutAResultOrATopic() {
        new ListenerReply(operations, "fallback").send(request, null);
        new ListenerReply(operations, null).send(MessageBuilder.withPayload("ping").build(), "pong");

        verifyNoInteractions(operations);
    }
}
