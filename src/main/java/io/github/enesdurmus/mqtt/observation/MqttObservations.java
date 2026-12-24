package io.github.enesdurmus.mqtt.observation;

import io.github.enesdurmus.mqtt.core.MqttMessageHeaderAccessor;

import io.micrometer.common.KeyValue;
import io.micrometer.common.KeyValues;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationConvention;
import io.micrometer.observation.ObservationRegistry;

import java.util.Objects;

/**
 * Creates the observations of the starter. Register a
 * {@link io.micrometer.observation.GlobalObservationConvention} for {@link MqttPublishContext} or
 * {@link MqttListenerContext} to change their names and key values.
 */
public final class MqttObservations {

    /** Name of the observation around publishing a message. */
    public static final String PUBLISH = "mqtt.publish";

    /** Name of the observation around processing a received message. */
    public static final String LISTENER = "mqtt.listener";

    private static final ObservationConvention<MqttPublishContext> PUBLISH_CONVENTION = new PublishConvention();
    private static final ObservationConvention<MqttListenerContext> LISTENER_CONVENTION = new ListenerConvention();

    private MqttObservations() {
    }

    /** Creates an {@value #PUBLISH} observation that is not started yet. */
    public static Observation publish(ObservationRegistry registry, MqttPublishContext context) {
        return Observation.createNotStarted(null, PUBLISH_CONVENTION, () -> context, registry);
    }

    /** Creates an {@value #LISTENER} observation that is not started yet. */
    public static Observation listener(ObservationRegistry registry, MqttListenerContext context) {
        return Observation.createNotStarted(null, LISTENER_CONVENTION, () -> context, registry);
    }

    private static final class PublishConvention implements ObservationConvention<MqttPublishContext> {

        @Override
        public String getName() {
            return PUBLISH;
        }

        @Override
        public String getContextualName(MqttPublishContext context) {
            return "mqtt publish";
        }

        @Override
        public KeyValues getLowCardinalityKeyValues(MqttPublishContext context) {
            return KeyValues.of(KeyValue.of("mqtt.qos", Integer.toString(context.getQos())));
        }

        @Override
        public KeyValues getHighCardinalityKeyValues(MqttPublishContext context) {
            return KeyValues.of(KeyValue.of("mqtt.topic", context.getTopic()));
        }

        @Override
        public boolean supportsContext(Observation.Context context) {
            return context instanceof MqttPublishContext;
        }
    }

    private static final class ListenerConvention implements ObservationConvention<MqttListenerContext> {

        @Override
        public String getName() {
            return LISTENER;
        }

        @Override
        public String getContextualName(MqttListenerContext context) {
            return "mqtt process " + context.getTopicFilter();
        }

        @Override
        public KeyValues getLowCardinalityKeyValues(MqttListenerContext context) {
            return KeyValues.of(
                    KeyValue.of("mqtt.listener.id", context.getListenerId()),
                    KeyValue.of("mqtt.topic.filter", context.getTopicFilter()),
                    KeyValue.of("mqtt.qos", Integer.toString(headers(context).getQos())));
        }

        @Override
        public KeyValues getHighCardinalityKeyValues(MqttListenerContext context) {
            String topic = headers(context).getReceivedTopic();
            return topic != null ? KeyValues.of(KeyValue.of("mqtt.topic", topic)) : KeyValues.empty();
        }

        @Override
        public boolean supportsContext(Observation.Context context) {
            return context instanceof MqttListenerContext;
        }

        private static MqttMessageHeaderAccessor headers(MqttListenerContext context) {
            return MqttMessageHeaderAccessor.wrap(Objects.requireNonNull(context.getCarrier()));
        }
    }
}
