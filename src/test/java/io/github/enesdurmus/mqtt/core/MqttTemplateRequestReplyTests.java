package io.github.enesdurmus.mqtt.core;

import io.github.enesdurmus.mqtt.MqttReplyException;
import io.github.enesdurmus.mqtt.support.MqttMessageConverters;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.messaging.MessageHandler;
import org.springframework.messaging.converter.CompositeMessageConverter;
import org.springframework.messaging.support.MessageBuilder;

import java.nio.charset.StandardCharsets;
import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

class MqttTemplateRequestReplyTests {

    private static final Duration TIMEOUT = Duration.ofSeconds(5);

    private final MqttConnection connection = mock(MqttConnection.class);
    private final MqttSubscriptionManager subscriptions = mock(MqttSubscriptionManager.class);
    private final MqttTemplate template = new MqttTemplate(connection, true);

    @BeforeEach
    void setUp() {
        template.setMessageConverter(new CompositeMessageConverter(MqttMessageConverters.defaults()));
        template.setReplyTopic(subscriptions, "replies/me");
    }

    private void respondWith(String payload, boolean sameCorrelation) {
        doAnswer(invocation -> {
            org.eclipse.paho.mqttv5.common.MqttMessage request = invocation.getArgument(1);
            assertThat(request.getProperties().getResponseTopic()).isEqualTo("replies/me");
            byte[] correlation = sameCorrelation
                    ? request.getProperties().getCorrelationData()
                    : "someone-else".getBytes(StandardCharsets.UTF_8);
            ArgumentCaptor<MessageHandler> handler = ArgumentCaptor.forClass(MessageHandler.class);
            verify(subscriptions).subscribe(eq("replies/me"), any(), handler.capture());
            handler.getValue().handleMessage(MessageBuilder.withPayload(payload.getBytes(StandardCharsets.UTF_8))
                    .setHeader(MqttHeaders.CORRELATION_DATA, correlation)
                    .build());
            return null;
        }).when(connection).publish(eq("requests"), any(), anyBoolean());
    }

    @Test
    void returnsTheReplyThatCarriesTheCorrelationData() {
        respondWith("pong", true);

        assertThat(template.sendAndReceive("requests", "ping", String.class, TIMEOUT)).isEqualTo("pong");
    }

    @Test
    void subscribesToTheReplyTopicOnce() {
        respondWith("pong", true);

        template.sendAndReceive("requests", "a", String.class, TIMEOUT);
        template.withAwaitDelivery(false).sendAndReceive("requests", "b", String.class, TIMEOUT);

        verify(subscriptions, times(1)).subscribe(any(), any(), any());
    }

    @Test
    void ignoresRepliesToOtherRequests() {
        respondWith("pong", false);

        assertThatExceptionOfType(MqttReplyException.class)
                .isThrownBy(() -> template.sendAndReceive("requests", "ping", String.class, Duration.ofMillis(50)))
                .withMessageContaining("replies/me");
    }

    @Test
    void needsAReplyTopicWithoutWildcards() {
        assertThatIllegalStateException().isThrownBy(() -> new MqttTemplate(connection, true)
                .sendAndReceive("requests", "ping", String.class, TIMEOUT));
        assertThatIllegalArgumentException().isThrownBy(() -> template.setReplyTopic(subscriptions, "replies/#"));
    }
}
