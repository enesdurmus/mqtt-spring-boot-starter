package io.github.enesdurmus.mqtt.listener;

import io.github.enesdurmus.mqtt.annotation.MqttListener;
import io.github.enesdurmus.mqtt.core.MqttSubscriptionOptions;
import io.github.enesdurmus.mqtt.core.RetainHandling;

import org.jspecify.annotations.Nullable;
import org.springframework.messaging.MessageHandler;
import org.springframework.util.Assert;

import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/**
 * Endpoint backed by a directly supplied {@link MessageHandler}, for listeners registered
 * programmatically rather than through {@link MqttListener}.
 *
 * <pre>{@code
 * SimpleMqttListenerEndpoint.builder("devices/" + deviceId + "/events")
 *         .id("device-" + deviceId)
 *         .qos(1)
 *         .retainHandling(RetainHandling.DO_NOT_SEND)
 *         .messageHandler(message -> process(message.getPayload()))
 *         .build();
 * }</pre>
 */
public final class SimpleMqttListenerEndpoint implements MqttListenerEndpoint {

    private final String id;
    private final List<String> topics;
    private final MqttSubscriptionOptions subscriptionOptions;
    private final MessageHandler messageHandler;
    private final @Nullable MqttListenerErrorHandler errorHandler;
    private final @Nullable MqttAckMode ackMode;
    private final @Nullable Integer concurrency;
    private final boolean autoStartup;

    private SimpleMqttListenerEndpoint(Builder builder) {
        this.id = builder.id != null ? builder.id : "mqtt-" + UUID.randomUUID();
        this.topics = List.copyOf(builder.topics);
        this.subscriptionOptions = builder.options.build();
        this.messageHandler = Objects.requireNonNull(builder.messageHandler, "messageHandler is required");
        this.errorHandler = builder.errorHandler;
        this.ackMode = builder.ackMode;
        this.concurrency = builder.concurrency;
        this.autoStartup = builder.autoStartup;
    }

    /** Starts building an endpoint for one or more topic filters. */
    public static Builder builder(String... topics) {
        return new Builder().topics(topics);
    }

    @Override
    public String getId() {
        return id;
    }

    @Override
    public List<String> getTopics() {
        return topics;
    }

    @Override
    public MqttSubscriptionOptions getSubscriptionOptions() {
        return subscriptionOptions;
    }

    @Override
    public boolean isAutoStartup() {
        return autoStartup;
    }

    @Override
    @Nullable
    public MqttListenerErrorHandler getErrorHandler() {
        return errorHandler;
    }

    @Override
    @Nullable
    public MqttAckMode getAckMode() {
        return ackMode;
    }

    @Override
    @Nullable
    public Integer getConcurrency() {
        return concurrency;
    }

    @Override
    public MessageHandler createMessageHandler() {
        return messageHandler;
    }

    /** Builds {@link SimpleMqttListenerEndpoint}s. */
    public static final class Builder {

        private @Nullable String id;
        private List<String> topics = List.of();
        private final MqttSubscriptionOptions.Builder options = MqttSubscriptionOptions.builder();
        private @Nullable MessageHandler messageHandler;
        private @Nullable MqttListenerErrorHandler errorHandler;
        private @Nullable MqttAckMode ackMode;
        private @Nullable Integer concurrency;
        private boolean autoStartup = true;

        private Builder() {
        }

        /** Sets the listener id. Defaults to a random one. */
        public Builder id(String id) {
            this.id = id;
            return this;
        }

        /** Sets the topic filters. */
        public Builder topics(String... topics) {
            return topics(Arrays.asList(topics));
        }

        /** Sets the topic filters. */
        public Builder topics(List<String> topics) {
            this.topics = topics;
            return this;
        }

        /** Sets the subscription QoS: 0, 1 or 2. Defaults to 0. */
        public Builder qos(int qos) {
            options.qos(qos);
            return this;
        }

        /** Sets whether retained messages are replayed on subscribe. */
        public Builder retainHandling(RetainHandling retainHandling) {
            options.retainHandling(retainHandling);
            return this;
        }

        /** Sets whether the broker preserves the RETAIN flag on forwarded messages. */
        public Builder retainAsPublished(boolean retainAsPublished) {
            options.retainAsPublished(retainAsPublished);
            return this;
        }

        /** Sets whether messages published by this client are left out. */
        public Builder noLocal(boolean noLocal) {
            options.noLocal(noLocal);
            return this;
        }

        /** Sets the handler invoked for each message. Required. */
        public Builder messageHandler(MessageHandler messageHandler) {
            this.messageHandler = messageHandler;
            return this;
        }

        /** Sets the error handler, in place of the application-wide one. */
        public Builder errorHandler(MqttListenerErrorHandler errorHandler) {
            this.errorHandler = errorHandler;
            return this;
        }

        /**
         * With {@link MqttAckMode#MANUAL} the handler finds the acknowledgement in the
         * {@link io.github.enesdurmus.mqtt.core.MqttHeaders#ACKNOWLEDGEMENT} header.
         */
        public Builder ackMode(MqttAckMode ackMode) {
            this.ackMode = ackMode;
            return this;
        }

        /** Reserves this many threads for the listener instead of sharing the default pool. */
        public Builder concurrency(int concurrency) {
            Assert.isTrue(concurrency > 0, "concurrency must be at least 1");
            this.concurrency = concurrency;
            return this;
        }

        /** Sets whether the listener starts with the application. Defaults to {@code true}. */
        public Builder autoStartup(boolean autoStartup) {
            this.autoStartup = autoStartup;
            return this;
        }

        /** Creates the endpoint. */
        public SimpleMqttListenerEndpoint build() {
            Assert.notEmpty(topics, "at least one topic is required");
            return new SimpleMqttListenerEndpoint(this);
        }
    }
}
