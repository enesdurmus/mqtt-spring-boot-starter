package io.github.enesdurmus.mqtt.core;

import io.github.enesdurmus.mqtt.MqttSubscriptionException;

import org.eclipse.paho.mqttv5.common.MqttSubscription;
import org.eclipse.paho.mqttv5.common.util.MqttTopicValidator;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessageHandler;
import org.springframework.util.Assert;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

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
 * <p>When the broker supports MQTT 5 subscription identifiers, every filter is subscribed with an
 * identifier of its own and messages are routed by the identifiers the broker attaches to them.
 * That keeps overlapping filters, such as {@code a/#} and {@code a/b}, from receiving the same
 * message twice when the broker sends one copy per matching subscription. Without that support
 * messages are routed by matching their topic against the filters.
 *
 * <p>The auto-configuration contributes one of these; declare an {@link MqttSubscriptionManager}
 * bean to replace it.
 */
public final class DefaultMqttSubscriptionManager
        implements MqttSubscriptionManager, MqttConnectionListener, SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(DefaultMqttSubscriptionManager.class);

    private static final int MAX_SUBSCRIPTION_IDENTIFIER = 268_435_455;
    private static final int AT_LEAST_ONCE = 1;
    private static final Duration DEFAULT_SHUTDOWN_TIMEOUT = Duration.ofSeconds(30);

    private final MqttConnection connection;
    private final Map<String, TopicSubscription> subscriptions = new ConcurrentHashMap<>();
    private final AtomicInteger nextIdentifier = new AtomicInteger();
    private final Object monitor = new Object();
    private final PendingAcknowledgements pendingAcknowledgements;
    private final Duration shutdownTimeout;
    private volatile boolean running;
    private volatile boolean stopping;

    private DefaultMqttSubscriptionManager(MqttConnection connection, Duration shutdownTimeout) {
        this.connection = connection;
        this.shutdownTimeout = shutdownTimeout;
        this.pendingAcknowledgements = new PendingAcknowledgements(connection);
    }

    /** Creates a manager that waits up to 30 seconds for unfinished messages when stopped. */
    public static DefaultMqttSubscriptionManager create(MqttConnection connection) {
        return create(connection, DEFAULT_SHUTDOWN_TIMEOUT);
    }

    /**
     * Creates a manager, attaches it to {@code connection} as the receiver of inbound messages and
     * as the listener that applies subscriptions whenever a connection is established. A factory
     * method rather than a constructor, so the connection never sees a half-constructed listener.
     *
     * @param shutdownTimeout how long {@link #stop()} waits for received messages to be acknowledged
     */
    public static DefaultMqttSubscriptionManager create(MqttConnection connection, Duration shutdownTimeout) {
        Assert.notNull(connection, "connection must not be null");
        Assert.notNull(shutdownTimeout, "shutdownTimeout must not be null");
        DefaultMqttSubscriptionManager manager = new DefaultMqttSubscriptionManager(connection, shutdownTimeout);
        connection.setManualAcks(true);
        connection.addListener(manager);
        connection.setMessageListener(manager::route);
        return manager;
    }

    /**
     * Hands a message to every filter it matches. A message may match more than one filter, and
     * each of them gets it. Shared subscriptions are matched on the filter after
     * {@code $share/<group>/}, since the broker delivers them under the plain topic. A message
     * queued in a persistent session can carry the identifier of a subscription made by an earlier
     * run, so one that matches no current identifier is routed by its topic alone.
     *
     * <p>While stopping, QoS 1 messages are left unacknowledged for the next run to receive.
     */
    private void route(String topic, org.eclipse.paho.mqttv5.common.MqttMessage message) {
        if (message.getQos() != AT_LEAST_ONCE) {
            route(topic, message, null);
            return;
        }
        if (stopping) {
            return;
        }
        PendingAcknowledgements.Delivery delivery = pendingAcknowledgements.register(message.getId());
        MqttAcknowledgement routed = delivery.hold();
        try {
            route(topic, message, delivery);
        } finally {
            routed.acknowledge();
        }
    }

    private void route(String topic, org.eclipse.paho.mqttv5.common.MqttMessage message,
                       PendingAcknowledgements.@Nullable Delivery delivery) {
        org.eclipse.paho.mqttv5.common.packet.MqttProperties properties = message.getProperties();
        List<Integer> identifiers = properties != null && properties.getSubscriptionIdentifiers() != null
                ? properties.getSubscriptionIdentifiers()
                : List.of();
        List<TopicSubscription> matching = subscriptions.values().stream()
                .filter(subscription -> subscription.matches(topic))
                .toList();
        List<TopicSubscription> identified = matching.stream()
                .filter(subscription -> subscription.isIdentifiedBy(identifiers))
                .toList();
        if (matching.isEmpty()) {
            log.debug("Received a message on [{}] matching no subscription", topic);
        }
        for (TopicSubscription subscription : identified.isEmpty() ? matching : identified) {
            subscription.dispatch(topic, message, delivery);
        }
    }

    /** Subscribes everything registered so far, if the client is already connected. */
    @Override
    public void start() {
        stopping = false;
        synchronized (monitor) {
            subscriptions.values().forEach(this::applyIfConnected);
        }
        running = true;
    }

    /** Stops taking QoS 1 messages and waits for those already taken to be acknowledged. */
    @Override
    public void stop() {
        stopping = true;
        try {
            if (!pendingAcknowledgements.awaitEmpty(shutdownTimeout)) {
                log.warn("Stopping with {} unacknowledged message(s) after waiting {}",
                        pendingAcknowledgements.size(), shutdownTimeout);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        running = false;
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public int getPhase() {
        return MqttPhases.SUBSCRIPTIONS;
    }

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
            TopicSubscription subscription = subscriptions.computeIfAbsent(topicFilter,
                    filter -> new TopicSubscription(filter, allocateIdentifier()));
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

    private int allocateIdentifier() {
        return nextIdentifier.updateAndGet(current -> current >= MAX_SUBSCRIPTION_IDENTIFIER ? 1 : current + 1);
    }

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
        private static final MqttAcknowledgement NOTHING_TO_ACKNOWLEDGE = () -> {
        };

        private final String topicFilter;
        private final String matchingFilter;
        private final int identifier;
        private final List<Registration> registrations = new CopyOnWriteArrayList<>();
        private @Nullable MqttSubscriptionOptions appliedOptions;
        private long appliedOn = NEVER;
        private volatile @Nullable Integer appliedIdentifier;

        private TopicSubscription(String topicFilter, int identifier) {
            this.topicFilter = topicFilter;
            this.matchingFilter = MqttTopicFilters.matchingFilter(topicFilter);
            this.identifier = identifier;
        }

        private boolean matches(String topic) {
            return MqttTopicValidator.isMatched(matchingFilter, topic);
        }

        private boolean isIdentifiedBy(List<Integer> identifiers) {
            Integer applied = appliedIdentifier;
            return applied == null || identifiers.contains(applied);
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

        private boolean applyTo(MqttConnection connection, long epoch) {
            MqttSubscriptionOptions merged = merge();
            if (appliedOn == epoch && merged.equals(appliedOptions)) {
                return false;
            }
            MqttSubscription subscription = new MqttSubscription(topicFilter, merged.getQos());
            subscription.setRetainHandling(merged.getRetainHandling().value());
            subscription.setRetainAsPublished(merged.isRetainAsPublished());
            subscription.setNoLocal(merged.isNoLocal());

            Integer subscriptionIdentifier = connection.isSubscriptionIdentifiersAvailable() ? identifier : null;
            connection.subscribe(subscription, subscriptionIdentifier);
            appliedOptions = merged;
            appliedOn = epoch;
            appliedIdentifier = subscriptionIdentifier;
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

        private void dispatch(String topic, org.eclipse.paho.mqttv5.common.MqttMessage source,
                              PendingAcknowledgements.@Nullable Delivery delivery) {
            Message<byte[]> message = MqttInboundMessageFactory.create(topic, source);
            for (Registration registration : registrations) {
                MqttAcknowledgement acknowledgement = delivery != null ? delivery.hold() : NOTHING_TO_ACKNOWLEDGE;
                try {
                    if (registration.handler instanceof AcknowledgingMessageHandler handler) {
                        handler.handleMessage(message, acknowledgement);
                    } else {
                        registration.handler.handleMessage(message);
                        acknowledgement.acknowledge();
                    }
                } catch (Exception e) {
                    log.error("Listener for [{}] rejected message from [{}]", topicFilter, topic, e);
                    acknowledgement.acknowledge();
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
