package io.github.enesdurmus.mqtt.observation;

import io.github.enesdurmus.mqtt.core.AcknowledgingMessageHandler;
import io.github.enesdurmus.mqtt.core.MqttConnection;
import io.github.enesdurmus.mqtt.core.MqttHeaders;
import io.github.enesdurmus.mqtt.core.MqttSubscriptionManager;
import io.github.enesdurmus.mqtt.core.MqttTemplate;
import io.github.enesdurmus.mqtt.core.MqttUserProperty;
import io.github.enesdurmus.mqtt.listener.DefaultMqttListenerContainer;
import io.github.enesdurmus.mqtt.listener.SimpleMqttListenerEndpoint;
import io.github.enesdurmus.mqtt.support.MqttMessageConverters;

import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationHandler;
import io.micrometer.observation.tck.TestObservationRegistry;
import io.micrometer.observation.tck.TestObservationRegistryAssert;
import org.eclipse.paho.mqttv5.common.packet.UserProperty;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.core.task.SyncTaskExecutor;
import org.springframework.messaging.MessageHandler;
import org.springframework.messaging.converter.CompositeMessageConverter;
import org.springframework.messaging.support.MessageBuilder;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.assertj.core.api.Assertions.tuple;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

class MqttObservationTests {

    private final TestObservationRegistry registry = TestObservationRegistry.create();
    private final MqttConnection connection = mock(MqttConnection.class);
    private final MqttTemplate template = new MqttTemplate(connection, true);

    @BeforeEach
    void setUp() {
        registry.observationConfig().observationHandler(new ObservationHandler<MqttPublishContext>() {

            @Override
            public void onStart(MqttPublishContext context) {
                context.getSetter().set(context.getCarrier(), "traceparent", "current");
            }

            @Override
            public boolean supportsContext(Observation.Context context) {
                return context instanceof MqttPublishContext;
            }
        });
        template.setMessageConverter(new CompositeMessageConverter(MqttMessageConverters.defaults()));
        template.setObservationRegistry(registry);
    }

    @Test
    void publishingIsObservedAndPropagatesTheTraceContextOnce() {
        template.publish("sensors/1", "x", 1, false, Map.of(MqttHeaders.USER_PROPERTY_LIST, List.of(
                new MqttUserProperty("tenant", "acme"), new MqttUserProperty("traceparent", "received"))));

        ArgumentCaptor<org.eclipse.paho.mqttv5.common.MqttMessage> sent =
                ArgumentCaptor.forClass(org.eclipse.paho.mqttv5.common.MqttMessage.class);
        verify(connection).publish(eq("sensors/1"), sent.capture(), anyBoolean());
        assertThat(sent.getValue().getProperties().getUserProperties())
                .extracting(UserProperty::getKey, UserProperty::getValue)
                .containsExactly(tuple("tenant", "acme"), tuple("traceparent", "current"));
        TestObservationRegistryAssert.assertThat(registry).hasObservationWithNameEqualTo("mqtt.publish").that()
                .hasBeenStarted().hasBeenStopped()
                .hasLowCardinalityKeyValue("mqtt.qos", "1")
                .hasHighCardinalityKeyValue("mqtt.topic", "sensors/1");
    }

    @Test
    void aFailedPublishIsRecordedAndRethrown() {
        IllegalStateException failure = new IllegalStateException("offline");
        doThrow(failure).when(connection).publish(any(), any(), anyBoolean());

        assertThatIllegalStateException().isThrownBy(() -> template.clearRetained("sensors/1"));

        TestObservationRegistryAssert.assertThat(registry).hasObservationWithNameEqualTo("mqtt.publish").that()
                .hasError(failure);
    }

    @Test
    void listenersRunInsideAnObservationThatSeesTheReceivedTraceContext() {
        List<Observation> current = new ArrayList<>();
        IllegalStateException failure = new IllegalStateException("boom");

        receive(message -> {
            current.add(registry.getCurrentObservation());
            throw failure;
        }, current);

        assertThat(current).hasSize(2).doesNotContainNull();
        MqttListenerContext context = (MqttListenerContext) current.get(0).getContext();
        assertThat(context.getGetter().get(context.getCarrier(), "traceparent")).isEqualTo("received");
        TestObservationRegistryAssert.assertThat(registry).hasObservationWithNameEqualTo("mqtt.listener").that()
                .hasBeenStopped()
                .hasError(failure)
                .hasLowCardinalityKeyValue("mqtt.listener.id", "readings")
                .hasLowCardinalityKeyValue("mqtt.topic.filter", "sensors/+")
                .hasLowCardinalityKeyValue("mqtt.qos", "1")
                .hasHighCardinalityKeyValue("mqtt.topic", "sensors/1");
    }

    private void receive(MessageHandler listener, List<Observation> seenByErrorHandler) {
        MqttSubscriptionManager subscriptions = mock(MqttSubscriptionManager.class);
        DefaultMqttListenerContainer container = new DefaultMqttListenerContainer(
                SimpleMqttListenerEndpoint.builder("sensors/+").id("readings").messageHandler(listener).build(),
                subscriptions, new SyncTaskExecutor(),
                (message, exception) -> seenByErrorHandler.add(registry.getCurrentObservation()));
        container.setObservationRegistry(registry);
        container.start();
        ArgumentCaptor<MessageHandler> handler = ArgumentCaptor.forClass(MessageHandler.class);
        verify(subscriptions).subscribe(eq("sensors/+"), any(), handler.capture());
        ((AcknowledgingMessageHandler) handler.getValue()).handleMessage(MessageBuilder.withPayload("x")
                .setHeader(MqttHeaders.RECEIVED_TOPIC, "sensors/1")
                .setHeader(MqttHeaders.RECEIVED_QOS, 1)
                .setHeader(MqttHeaders.USER_PROPERTIES, Map.of("traceparent", "received"))
                .build(), () -> {
                });
    }
}
