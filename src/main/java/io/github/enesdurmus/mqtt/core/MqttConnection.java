package io.github.enesdurmus.mqtt.core;

import io.github.enesdurmus.mqtt.MqttConnectionException;
import io.github.enesdurmus.mqtt.MqttPublishException;
import io.github.enesdurmus.mqtt.MqttSubscriptionException;

import org.eclipse.paho.mqttv5.client.IMqttMessageListener;
import org.eclipse.paho.mqttv5.client.IMqttToken;
import org.eclipse.paho.mqttv5.client.MqttActionListener;
import org.eclipse.paho.mqttv5.client.MqttAsyncClient;
import org.eclipse.paho.mqttv5.client.MqttCallback;
import org.eclipse.paho.mqttv5.client.MqttClientException;
import org.eclipse.paho.mqttv5.client.MqttConnectionOptions;
import org.eclipse.paho.mqttv5.client.MqttDisconnectResponse;
import org.eclipse.paho.mqttv5.common.MqttException;
import org.eclipse.paho.mqttv5.common.MqttSubscription;
import org.jspecify.annotations.Nullable;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.context.SmartLifecycle;
import org.springframework.scheduling.TaskScheduler;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;
import org.springframework.util.Assert;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Owns a single Paho MQTT 5 client and its lifecycle. This is the only place where Paho types
 * are touched; everything above it works with {@code org.springframework.messaging} types.
 *
 * <p>Connecting happens on {@link #start()} rather than at bean creation. With
 * {@code mqtt.fail-fast} unset, {@code start()} returns immediately and the connection is
 * established in the background, retried every {@code connect-retry-interval} until the broker
 * is reachable; with it set, {@code start()} blocks until connected and fails if it cannot.
 *
 * <p>{@link MqttConnectionListener}s are notified in order on a dedicated thread, never on Paho's
 * callback thread, so a listener may safely block on the connection — subscribe, publish and
 * wait for the acknowledgement — which would deadlock inside a Paho callback.
 */
public class MqttConnection implements SmartLifecycle, DisposableBean {

    private static final Logger log = LoggerFactory.getLogger(MqttConnection.class);

    private final String clientId;
    private final MqttAsyncClient client;
    private final MqttConnectionOptions options;
    private final MqttConnectionSettings settings;
    private final TaskScheduler scheduler;
    private final Executor eventExecutor;
    private final @Nullable ExecutorService ownedEventExecutor;
    private final @Nullable ThreadPoolTaskScheduler ownedScheduler;
    private final CopyOnWriteArrayList<MqttConnectionListener> listeners = new CopyOnWriteArrayList<>();
    private final AtomicLong connectionEpoch = new AtomicLong();

    private volatile @Nullable IMqttMessageListener messageListener;

    private volatile @Nullable Boolean subscriptionIdentifiersAvailable;

    private final Object lifecycleMonitor = new Object();
    private final ReentrantLock connectLock = new ReentrantLock();
    private volatile boolean running;
    private volatile boolean everConnected;
    private @Nullable ScheduledFuture<?> pendingConnect;

    /** Creates a connection with its own scheduler and event thread. */
    public MqttConnection(String clientId,
                          MqttAsyncClient client,
                          MqttConnectionOptions options,
                          MqttConnectionSettings settings) {
        this(clientId, client, options, settings, null, null);
    }

    /** Creates a connection that schedules its retries on {@code scheduler}. */
    public MqttConnection(String clientId,
                          MqttAsyncClient client,
                          MqttConnectionOptions options,
                          MqttConnectionSettings settings,
                          TaskScheduler scheduler) {
        this(clientId, client, options, settings, scheduler, null);
    }

    /** Creates a connection. A {@code null} scheduler or executor is replaced by an internal one. */
    public MqttConnection(String clientId,
                          MqttAsyncClient client,
                          MqttConnectionOptions options,
                          MqttConnectionSettings settings,
                          @Nullable TaskScheduler scheduler,
                          @Nullable Executor eventExecutor) {
        Assert.hasText(clientId, "clientId must not be empty");
        Assert.notNull(client, "client must not be null");
        Assert.notNull(options, "options must not be null");
        Assert.notNull(settings, "settings must not be null");
        this.clientId = clientId;
        this.client = client;
        this.options = options;
        this.settings = settings;
        if (scheduler != null) {
            this.scheduler = scheduler;
            this.ownedScheduler = null;
        } else {
            ThreadPoolTaskScheduler owned = new ThreadPoolTaskScheduler();
            owned.setPoolSize(1);
            owned.setThreadNamePrefix("mqtt-connect-" + clientId + "-");
            owned.setDaemon(true);
            owned.setWaitForTasksToCompleteOnShutdown(false);
            owned.initialize();
            this.scheduler = owned;
            this.ownedScheduler = owned;
        }
        if (eventExecutor != null) {
            this.eventExecutor = eventExecutor;
            this.ownedEventExecutor = null;
        } else {
            ExecutorService executor = Executors.newSingleThreadExecutor(task -> {
                Thread thread = new Thread(task, "mqtt-events-" + clientId);
                thread.setDaemon(true);
                return thread;
            });
            this.eventExecutor = executor;
            this.ownedEventExecutor = executor;
        }
        this.client.setCallback(new CallbackAdapter());
    }

    /** Registering the same listener twice has no effect. */
    public void addListener(MqttConnectionListener listener) {
        Assert.notNull(listener, "listener must not be null");
        listeners.addIfAbsent(listener);
    }

    /** @return {@code true} if the listener was registered */
    public boolean removeListener(MqttConnectionListener listener) {
        return listeners.remove(listener);
    }

    /** Returns the client identifier sent to the broker. */
    public String getClientId() {
        return clientId;
    }

    /** Whether the broker has accepted the current connection. */
    public boolean isConnected() {
        return client.isConnected() && subscriptionIdentifiersAvailable != null;
    }

    /** Whether subscriptions on the current connection can carry an MQTT 5 subscription identifier. */
    public boolean isSubscriptionIdentifiersAvailable() {
        return options.useSubscriptionIdentifiers() && Boolean.TRUE.equals(subscriptionIdentifiersAvailable);
    }

    /** Returns a number that changes whenever a connection ends, identifying the current one. */
    public long getConnectionEpoch() {
        return connectionEpoch.get();
    }

    @Override
    public void start() {
        synchronized (lifecycleMonitor) {
            if (running) {
                return;
            }
            running = true;
        }
        if (settings.isFailFast()) {
            connectOrFail();
        } else {
            scheduleConnect(Duration.ZERO);
        }
    }

    @Override
    public void stop() {
        synchronized (lifecycleMonitor) {
            if (!running) {
                return;
            }
            running = false;
            if (pendingConnect != null) {
                pendingConnect.cancel(false);
                pendingConnect = null;
            }
        }
        try {
            if (client.isConnected()) {
                client.disconnect(settings.getDisconnectTimeout().toMillis())
                        .waitForCompletion(settings.getDisconnectTimeout().toMillis());
            }
            log.info("Disconnected MQTT client [{}]", clientId);
        } catch (MqttException e) {
            log.warn("Graceful disconnect of MQTT client [{}] failed, forcing close: {}", clientId, e.getMessage());
            forceDisconnect();
        } finally {
            connectionEpoch.incrementAndGet();
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public int getPhase() {
        return MqttPhases.CONNECTION;
    }

    @Override
    public void destroy() {
        stop();
        boolean locked = awaitConnectAttempt();
        try {
            if (client.isConnected()) {
                forceDisconnect();
            }
            client.close(true);
        } catch (MqttException e) {
            log.warn("Failed to close MQTT client [{}]: {}", clientId, e.getMessage());
        } finally {
            if (locked) {
                connectLock.unlock();
            }
        }
        if (ownedScheduler != null) {
            ownedScheduler.shutdown();
        }
        if (ownedEventExecutor != null) {
            ownedEventExecutor.shutdown();
        }
    }

    /**
     * Sets the single listener every inbound message is handed to, replacing any previous one.
     * It is called on Paho's callback thread and must not block on the connection.
     *
     * <p>Deliberately one listener for the whole connection rather than one per topic filter:
     * Paho keeps per-filter listeners in plain {@code HashMap}s that its callback thread iterates
     * while delivering, so subscribing or unsubscribing under traffic corrupts them and takes the
     * connection down. Which subscriber a message belongs to is decided by
     * {@link MqttSubscriptionManager}, which already knows the filters.
     */
    public void setMessageListener(@Nullable IMqttMessageListener messageListener) {
        this.messageListener = messageListener;
    }

    /**
     * Whether received messages stay unacknowledged until {@link #acknowledge(int, int)} is called,
     * instead of being acknowledged when the message listener returns.
     */
    public void setManualAcks(boolean manualAcks) {
        client.setManualAcks(manualAcks);
    }

    /** Acknowledges a message received on the current connection; does nothing while disconnected. */
    public void acknowledge(int messageId, int qos) {
        if (!client.isConnected()) {
            return;
        }
        try {
            client.messageArrivedComplete(messageId, qos);
        } catch (MqttException e) {
            log.warn("Failed to acknowledge message [{}]: {}", messageId, e.getMessage());
        }
    }

    /** Subscribes and waits for the broker to grant it. */
    public IMqttToken subscribe(MqttSubscription subscription) {
        return subscribe(subscription, null);
    }

    /** Subscribes with a subscription identifier and waits for the broker to grant it. */
    public IMqttToken subscribe(MqttSubscription subscription, @Nullable Integer subscriptionIdentifier) {
        Assert.notNull(subscription, "subscription must not be null");
        org.eclipse.paho.mqttv5.common.packet.MqttProperties properties = null;
        if (subscriptionIdentifier != null) {
            properties = new org.eclipse.paho.mqttv5.common.packet.MqttProperties();
            properties.setSubscriptionIdentifier(subscriptionIdentifier);
        }
        try {
            IMqttToken token = client.subscribe(new MqttSubscription[]{subscription}, null, null, properties);
            token.waitForCompletion(settings.getActionTimeout().toMillis());
            verifyGranted(subscription, token);
            return token;
        } catch (MqttException e) {
            throw new MqttSubscriptionException(
                    "Failed to subscribe client [" + clientId + "] to [" + subscription.getTopic() + "]", e);
        }
    }

    /** Unsubscribes and waits for the broker to confirm it. */
    public void unsubscribe(String topicFilter) {
        try {
            client.unsubscribe(topicFilter).waitForCompletion(settings.getActionTimeout().toMillis());
        } catch (MqttException e) {
            throw new MqttSubscriptionException(
                    "Failed to unsubscribe client [" + clientId + "] from [" + topicFilter + "]", e);
        }
    }

    /** Publishes a message, waiting for the broker to acknowledge it if {@code awaitDelivery} is set. */
    public void publish(String topic, org.eclipse.paho.mqttv5.common.MqttMessage message, boolean awaitDelivery) {
        try {
            IMqttToken token = client.publish(topic, message);
            if (awaitDelivery) {
                token.waitForCompletion(settings.getActionTimeout().toMillis());
            }
        } catch (MqttException e) {
            throw new MqttPublishException("Failed to publish to topic [" + topic + "]", e);
        }
    }

    private void verifyGranted(MqttSubscription subscription, IMqttToken token) {
        int[] reasonCodes = token.getReasonCodes();
        if (reasonCodes == null || reasonCodes.length == 0) {
            return;
        }
        int granted = reasonCodes[0];
        if (granted >= 0x80) {
            throw new MqttSubscriptionException("Broker rejected subscription to ["
                    + subscription.getTopic() + "] with reason code 0x" + Integer.toHexString(granted));
        }
        if (granted < subscription.getQos()) {
            log.warn("Broker downgraded QoS for [{}] from {} to {}",
                    subscription.getTopic(), subscription.getQos(), granted);
        }
    }

    private void connectAndWait() throws MqttException {
        IMqttToken token = client.connect(options, null, connackListener);
        token.waitForCompletion(settings.getConnectionTimeout().toMillis());
        recordConnack(token);
    }

    private void recordConnack(IMqttToken token) {
        org.eclipse.paho.mqttv5.common.packet.MqttProperties connack = token.getResponseProperties();
        subscriptionIdentifiersAvailable = connack == null || connack.isSubscriptionIdentifiersAvailable();
    }

    private void connectOrFail() {
        try {
            connectAndWait();
        } catch (MqttException e) {
            synchronized (lifecycleMonitor) {
                running = false;
            }
            throw new MqttConnectionException(
                    "Failed to connect MQTT client [" + clientId + "] to " + settings.getUrl(), e);
        }
    }

    /**
     * Schedules a connect attempt unless one is already pending, so there is never more than one
     * retry chain however many failures are reported.
     */
    private void scheduleConnect(Duration delay) {
        synchronized (lifecycleMonitor) {
            if (!running || pendingConnect != null) {
                return;
            }
            pendingConnect = scheduler.schedule(this::attemptConnect, Instant.now().plus(delay));
        }
    }

    private boolean awaitConnectAttempt() {
        try {
            return connectLock.tryLock(settings.getConnectionTimeout().toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private void attemptConnect() {
        synchronized (lifecycleMonitor) {
            pendingConnect = null;
            if (!running) {
                return;
            }
        }
        connectLock.lock();
        try {
            if (running && !client.isConnected()) {
                connectOnce();
            }
        } finally {
            connectLock.unlock();
        }
    }

    private void connectOnce() {
        try {
            connectAndWait();
        } catch (MqttException e) {
            if (e.getReasonCode() == MqttClientException.REASON_CODE_CLIENT_CONNECTED) {
                return;
            }
            log.warn("MQTT client [{}] could not connect to {}: {}. Retrying in {}.",
                    clientId, settings.getUrl(), e.getMessage(), settings.getConnectRetryInterval());
            scheduleConnect(settings.getConnectRetryInterval());
        } catch (RuntimeException e) {
            log.error("MQTT client [{}] failed to connect to {}. Retrying in {}.",
                    clientId, settings.getUrl(), settings.getConnectRetryInterval(), e);
            scheduleConnect(settings.getConnectRetryInterval());
        }
    }

    private final MqttActionListener connackListener = new MqttActionListener() {

        @Override
        public void onSuccess(IMqttToken token) {
            recordConnack(token);
        }

        @Override
        public void onFailure(IMqttToken token, Throwable exception) {
        }
    };

    private void forceDisconnect() {
        try {
            client.disconnectForcibly(settings.getDisconnectTimeout().toMillis());
        } catch (MqttException ignored) {
            // discarding the client either way
        }
    }

    private void notifyListeners(String event, ListenerCall call) {
        eventExecutor.execute(() -> {
            for (MqttConnectionListener listener : listeners) {
                try {
                    call.invoke(listener);
                } catch (Exception e) {
                    log.error("Connection listener failed on {} for client [{}]", event, clientId, e);
                }
            }
        });
    }

    @FunctionalInterface
    private interface ListenerCall {
        void invoke(MqttConnectionListener listener);
    }

    private class CallbackAdapter implements MqttCallback {

        @Override
        public void connectComplete(boolean reconnect, String serverUri) {
            everConnected = true;
            log.info("MQTT client [{}] {} to [{}]", clientId, reconnect ? "reconnected" : "connected", serverUri);
            notifyListeners("connect", listener -> listener.onConnected(reconnect));
        }

        @Override
        public void disconnected(MqttDisconnectResponse response) {
            connectionEpoch.incrementAndGet();
            Throwable cause = response.getException();
            log.warn("MQTT client [{}] disconnected: {}", clientId,
                    response.getReasonString() != null ? response.getReasonString() : String.valueOf(cause));
            notifyListeners("disconnect", listener -> listener.onDisconnected(cause));
            if (!everConnected) {
                scheduleConnect(settings.getConnectRetryInterval());
            }
        }

        @Override
        public void mqttErrorOccurred(MqttException exception) {
            log.error("MQTT client [{}] error: {}", clientId, exception.getMessage(), exception);
        }

        @Override
        public void messageArrived(String topic, org.eclipse.paho.mqttv5.common.MqttMessage message) {
            IMqttMessageListener listener = messageListener;
            if (listener == null) {
                log.debug("Client [{}] received a message on [{}] with no registered listener", clientId, topic);
                return;
            }
            try {
                listener.messageArrived(topic, message);
            } catch (Exception e) {
                log.error("Message listener failed on a message from [{}]", topic, e);
            }
        }

        @Override
        public void deliveryComplete(IMqttToken token) {
        }

        @Override
        public void authPacketArrived(int reasonCode, org.eclipse.paho.mqttv5.common.packet.MqttProperties props) {
        }
    }
}
