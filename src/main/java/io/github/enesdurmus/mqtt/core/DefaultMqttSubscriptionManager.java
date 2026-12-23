package io.github.enesdurmus.mqtt.core;

import io.github.enesdurmus.mqtt.MqttSubscriptionException;

import org.eclipse.paho.mqttv5.common.MqttSubscription;
import org.eclipse.paho.mqttv5.common.util.MqttTopicValidator;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessageHandler;
import org.springframework.util.Assert;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Multiplexes many handlers onto one broker subscription per topic filter, merging their
 * {@link MqttSubscriptionOptions} and unsubscribing only once the last handler for a filter is
 * gone.
 *
 * <p>Subscriptions follow the connection rather than requiring it: a handler registered while
 * the client is disconnected is kept and subscribed as soon as the connection is established,
 * and every subscription is re-applied once per new connection, since the broker may have
 * dropped the session in between. Each subscription is sent at most once per connection, so
 * retained messages are not replayed twice.
 *
 * <p>The auto-configuration contributes one of these; declare an {@link MqttSubscriptionManager}
 * bean to replace it.
 */
public final class DefaultMqttSubscriptionManager implements MqttSubscriptionManager, MqttConnectionListener {

    private static final Logger log = LoggerFactory.getLogger(DefaultMqttSubscriptionManager.class);

    private final MqttConnection connection;
    private final Map<String, TopicSubscription> subscriptions = new ConcurrentHashMap<>();
    private final Object monitor = new Object();

    private DefaultMqttSubscriptionManager(MqttConnection connection) {
        this.connection = connection;
    }

    /**
     * Creates a manager, attaches it to {@code connection} as the receiver of inbound messages and
     * as the listener that applies subscriptions whenever a connection is established. A factory
     * method rather than a constructor, so the connection never sees a half-constructed listener.
     */
    public static DefaultMqttSubscriptionManager create(MqttConnection connection) {
        Assert.notNull(connection, "connection must not be null");
        DefaultMqttSubscriptionManager manager = new DefaultMqttSubscriptionManager(connection);
        connection.addListener(manager);
        connection.setMessageListener(manager::route);
        return manager;
    }

    /**
     * Hands a message to every filter it matches. A message may match more than one filter, and
     * each of them gets it. Shared subscriptions are matched on the filter after
     * {@code $share/<group>/}, since the broker delivers them under the plain topic.
     */
    private void route(String topic, org.eclipse.paho.mqttv5.common.MqttMessage message) {
        boolean delivered = false;
        for (TopicSubscription subscription : subscriptions.values()) {
            if (MqttTopicValidator.isMatched(subscription.matchingFilter, topic)) {
                delivered = true;
                subscription.dispatch(topic, message);
            }
        }
        if (!delivered) {
            log.debug("Received a message on [{}] matching no subscription", topic);
        }
    }

    /**
     * {@inheritDoc}
     *
     * <p>While the client is disconnected the handler is only recorded; the broker subscription
     * follows on the next connect.
     *
     * @throws MqttSubscriptionException if the client is connected and the broker rejects the
     *                                   subscription or does not acknowledge it in time
     * @throws IllegalArgumentException  if {@code topicFilter} is not a valid topic filter, or is a
     *                                   shared subscription with {@code noLocal}, which MQTT 5
     *                                   forbids
     */
    @Override
    public SubscriptionHandle subscribe(String topicFilter, MqttSubscriptionOptions options, MessageHandler handler) {
        Assert.hasText(topicFilter, "topicFilter must not be empty");
        Assert.notNull(options, "options must not be null");
        Assert.notNull(handler, "handler must not be null");
        MqttTopicFilters.validate(topicFilter);
        Assert.isTrue(!(options.isNoLocal() && MqttTopicFilters.isShared(topicFilter)),
                () -> "noLocal is not allowed on shared subscription [" + topicFilter + "] (MQTT-3.8.3-4)");

        Registration registration = new Registration(topicFilter, options, handler);
        synchronized (monitor) {
            TopicSubscription subscription = subscriptions.computeIfAbsent(topicFilter, TopicSubscription::new);
            subscription.add(registration);
            try {
                applyIfConnected(subscription);
            } catch (MqttSubscriptionException e) {
                subscription.remove(registration);
                if (subscription.isEmpty()) {
                    subscriptions.remove(topicFilter);
                }
                throw e;
            }
        }
        return registration;
    }

    /** Applies every subscription not yet sent on the current connection. */
    @Override
    public void onConnected(boolean reconnect) {
        int applied = 0;
        synchronized (monitor) {
            for (TopicSubscription subscription : subscriptions.values()) {
                try {
                    if (subscription.applyTo(connection, connection.getConnectionEpoch())) {
                        applied++;
                    }
                } catch (RuntimeException e) {
                    log.error("Failed to apply subscription [{}] after {}",
                            subscription.topicFilter, reconnect ? "reconnect" : "connect", e);
                }
            }
        }
        if (applied > 0) {
            log.info("Applied {} MQTT subscription(s) after {}", applied, reconnect ? "reconnect" : "connect");
        }
    }

    private void cancel(Registration registration) {
        synchronized (monitor) {
            TopicSubscription subscription = subscriptions.get(registration.topicFilter);
            if (subscription == null) {
                return;
            }
            subscription.remove(registration);
            if (!subscription.isEmpty()) {
                applyQuietly(subscription);
                return;
            }
            subscriptions.remove(registration.topicFilter);
            if (connection.isConnected() && subscription.isAppliedOn(connection.getConnectionEpoch())) {
                try {
                    connection.unsubscribe(registration.topicFilter);
                } catch (MqttSubscriptionException e) {
                    log.warn("Failed to unsubscribe from [{}]: {}", registration.topicFilter, e.getMessage());
                }
            }
        }
    }

    /**
     * Sends the subscription now if the client is connected. A failure caused by the connection
     * dropping at that moment is not an error: the next connect applies it.
     */
    private void applyIfConnected(TopicSubscription subscription) {
        if (!connection.isConnected()) {
            log.debug("Client disconnected; subscription to [{}] will be applied on connect", subscription.topicFilter);
            return;
        }
        long epoch = connection.getConnectionEpoch();
        try {
            subscription.applyTo(connection, epoch);
        } catch (MqttSubscriptionException e) {
            if (connection.isConnected()) {
                throw e;
            }
            log.debug("Connection dropped while subscribing to [{}]; it will be applied on reconnect",
                    subscription.topicFilter);
        }
    }

    private void applyQuietly(TopicSubscription subscription) {
        try {
            applyIfConnected(subscription);
        } catch (MqttSubscriptionException e) {
            log.warn("Failed to update subscription [{}]: {}", subscription.topicFilter, e.getMessage());
        }
    }

    private static final class TopicSubscription {

        private static final long NEVER = -1;

        private final String topicFilter;
        private final String matchingFilter;
        private final List<Registration> registrations = new CopyOnWriteArrayList<>();
        private @Nullable MqttSubscriptionOptions appliedOptions;
        private long appliedOn = NEVER;

        private TopicSubscription(String topicFilter) {
            this.topicFilter = topicFilter;
            this.matchingFilter = MqttTopicFilters.matchingFilter(topicFilter);
        }

        private void add(Registration registration) {
            registrations.add(registration);
        }

        private void remove(Registration registration) {
            registrations.remove(registration);
        }

        private boolean isEmpty() {
            return registrations.isEmpty();
        }

        private boolean isAppliedOn(long epoch) {
            return appliedOn == epoch;
        }

        /**
         * Subscribes unless the same options were already sent on this connection.
         *
         * @return {@code true} if a SUBSCRIBE was sent
         */
        private boolean applyTo(MqttConnection connection, long epoch) {
            MqttSubscriptionOptions merged = merge();
            if (appliedOn == epoch && merged.equals(appliedOptions)) {
                return false;
            }
            MqttSubscription subscription = new MqttSubscription(topicFilter, merged.getQos());
            subscription.setRetainHandling(merged.getRetainHandling().value());
            subscription.setRetainAsPublished(merged.isRetainAsPublished());
            subscription.setNoLocal(merged.isNoLocal());

            connection.subscribe(subscription);
            appliedOptions = merged;
            appliedOn = epoch;
            log.debug("Subscribed to [{}] with {} for {} listener(s)", topicFilter, merged, registrations.size());
            return true;
        }

        private MqttSubscriptionOptions merge() {
            MqttSubscriptionOptions merged = registrations.get(0).options;
            for (int i = 1; i < registrations.size(); i++) {
                merged = merged.mergeWith(registrations.get(i).options);
            }
            return merged;
        }

        private void dispatch(String topic, org.eclipse.paho.mqttv5.common.MqttMessage source) {
            Message<byte[]> message = MqttInboundMessageFactory.create(topic, source);
            for (Registration registration : registrations) {
                try {
                    registration.handler.handleMessage(message);
                } catch (Exception e) {
                    log.error("Listener for [{}] rejected message from [{}]", topicFilter, topic, e);
                }
            }
        }
    }

    private final class Registration implements SubscriptionHandle {

        private final String topicFilter;
        private final MqttSubscriptionOptions options;
        private final MessageHandler handler;
        private volatile boolean cancelled;

        private Registration(String topicFilter, MqttSubscriptionOptions options, MessageHandler handler) {
            this.topicFilter = topicFilter;
            this.options = options;
            this.handler = handler;
        }

        @Override
        public void cancel() {
            if (cancelled) {
                return;
            }
            cancelled = true;
            DefaultMqttSubscriptionManager.this.cancel(this);
        }
    }
}
