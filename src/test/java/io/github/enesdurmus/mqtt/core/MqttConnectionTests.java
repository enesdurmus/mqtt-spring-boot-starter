package io.github.enesdurmus.mqtt.core;

import io.github.enesdurmus.mqtt.MqttConnectionException;

import org.eclipse.paho.mqttv5.client.IMqttToken;
import org.eclipse.paho.mqttv5.client.MqttAsyncClient;
import org.eclipse.paho.mqttv5.client.MqttCallback;
import org.eclipse.paho.mqttv5.client.MqttClientException;
import org.eclipse.paho.mqttv5.client.MqttConnectionOptions;
import org.eclipse.paho.mqttv5.client.MqttDisconnectResponse;
import org.eclipse.paho.mqttv5.common.MqttException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.eclipse.paho.mqttv5.common.MqttMessage;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class MqttConnectionTests {

    private final ManualTaskScheduler scheduler = new ManualTaskScheduler();
    private final List<Runnable> events = new ArrayList<>();

    private MqttAsyncClient client;
    private MqttConnection connection;
    private MqttCallback callback;

    @BeforeEach
    void setUp() throws Exception {
        client = mock(MqttAsyncClient.class);
        when(client.connect(any(MqttConnectionOptions.class), any(), any())).thenReturn(mock(IMqttToken.class));
        connection = connection(false, Runnable::run);
    }

    private MqttConnection connection(boolean failFast, Executor eventExecutor) {
        MqttConnection created = new MqttConnection("client-1", client, new MqttConnectionOptions(),
                MqttConnectionSettings.builder("tcp://localhost:1883").failFast(failFast).build(),
                scheduler, eventExecutor);
        ArgumentCaptor<MqttCallback> captor = ArgumentCaptor.forClass(MqttCallback.class);
        verify(client, org.mockito.Mockito.atLeastOnce()).setCallback(captor.capture());
        callback = captor.getValue();
        return created;
    }

    private void brokerUnreachable() throws MqttException {
        when(client.connect(any(MqttConnectionOptions.class), any(), any()))
                .thenThrow(new MqttException(MqttClientException.REASON_CODE_SERVER_CONNECT_ERROR));
    }

    @Test
    void inboundMessagesGoToTheRegisteredListener() throws Exception {
        List<String> received = new ArrayList<>();
        connection.setMessageListener((topic, message) -> received.add(topic));

        callback.messageArrived("devices/pump/events", new MqttMessage("x".getBytes()));

        assertThat(received).containsExactly("devices/pump/events");
    }

    @Test
    void aFailingMessageListenerDoesNotBringTheConnectionDown() throws Exception {
        connection.setMessageListener((topic, message) -> {
            throw new IllegalStateException("boom");
        });

        callback.messageArrived("t", new MqttMessage("x".getBytes()));
    }

    @Test
    void messagesArrivingWithoutAListenerAreDropped() throws Exception {
        callback.messageArrived("t", new MqttMessage("x".getBytes()));
    }

    private static MqttConnectionListener onConnected(List<String> events) {
        return new MqttConnectionListener() {
            @Override
            public void onConnected(boolean reconnect) {
                events.add("connected");
            }
        };
    }

    @Test
    void listenersAreNotifiedOnConnectAndDisconnect() {
        List<String> events = new ArrayList<>();
        connection.addListener(new MqttConnectionListener() {
            @Override
            public void onConnected(boolean reconnect) {
                events.add("connected:" + reconnect);
            }

            @Override
            public void onDisconnected(Throwable cause) {
                events.add("disconnected");
            }
        });

        callback.connectComplete(false, "tcp://localhost:1883");
        callback.disconnected(new MqttDisconnectResponse(null));

        assertThat(events).containsExactly("connected:false", "disconnected");
    }

    @Test
    void registeringTheSameListenerTwiceNotifiesItOnce() {
        List<String> events = new ArrayList<>();
        MqttConnectionListener listener = onConnected(events);

        connection.addListener(listener);
        connection.addListener(listener);
        callback.connectComplete(true, "tcp://localhost:1883");

        assertThat(events).containsExactly("connected");
    }

    @Test
    void removedListenersStopReceivingEvents() {
        List<String> events = new ArrayList<>();
        MqttConnectionListener listener = onConnected(events);

        connection.addListener(listener);
        connection.removeListener(listener);
        callback.connectComplete(true, "tcp://localhost:1883");

        assertThat(events).isEmpty();
    }

    @Test
    void aFailingListenerDoesNotStopTheOthers() {
        List<String> events = new ArrayList<>();
        connection.addListener(new MqttConnectionListener() {
            @Override
            public void onConnected(boolean reconnect) {
                throw new IllegalStateException("boom");
            }
        });
        connection.addListener(onConnected(events));

        callback.connectComplete(true, "tcp://localhost:1883");

        assertThat(events).containsExactly("connected");
    }

    @Test
    void startDoesNotConnectOnTheCallingThreadUnlessFailFast() throws Exception {
        connection.start();

        verify(client, never()).connect(any(MqttConnectionOptions.class), any(), any());
        assertThat(scheduler.pending()).isEqualTo(1);

        scheduler.runPending();

        verify(client).connect(any(MqttConnectionOptions.class), any(), any());
    }

    @Test
    void aFailedConnectIsRetried() throws Exception {
        brokerUnreachable();
        connection.start();

        scheduler.runPending();
        scheduler.runPending();

        verify(client, times(2)).connect(any(MqttConnectionOptions.class), any(), any());
        assertThat(scheduler.pending()).isEqualTo(1);
    }

    @Test
    void aFailureReportedTwiceStillLeavesASingleRetry() throws Exception {
        brokerUnreachable();
        connection.start();

        scheduler.runPending();
        callback.disconnected(new MqttDisconnectResponse(new MqttException(32109)));

        assertThat(scheduler.pending()).isEqualTo(1);
    }

    @Test
    void stopCancelsThePendingConnect() throws Exception {
        brokerUnreachable();
        connection.start();
        scheduler.runPending();

        connection.stop();

        assertThat(scheduler.pending()).isZero();
    }

    @Test
    void afterTheFirstConnectReconnectingIsLeftToPaho() {
        connection.start();
        scheduler.runPending();
        callback.connectComplete(false, "tcp://localhost:1883");

        callback.disconnected(new MqttDisconnectResponse(new MqttException(32109)));

        assertThat(scheduler.pending()).isZero();
    }

    @Test
    void failFastIsConnectedOnceStartReturnsEvenIfPahoHasNotCalledBackYet() {
        when(client.isConnected()).thenReturn(true);
        MqttConnection failFast = connection(true, Runnable::run);

        failFast.start();

        assertThat(failFast.isConnected()).isTrue();
    }

    @Test
    void failFastConnectsOnStartAndThrowsWhenTheBrokerIsUnreachable() throws Exception {
        brokerUnreachable();
        MqttConnection failFast = connection(true, Runnable::run);

        assertThatThrownBy(failFast::start).isInstanceOf(MqttConnectionException.class);
        assertThat(failFast.isRunning()).isFalse();
        assertThat(scheduler.pending()).isZero();
    }

    @Test
    void theEpochMovesOnWhenAConnectionEndsNotWhenOneStarts() {
        connection.start();
        callback.connectComplete(false, "tcp://localhost:1883");
        assertThat(connection.getConnectionEpoch()).isZero();

        callback.disconnected(new MqttDisconnectResponse(new MqttException(32109)));
        callback.connectComplete(true, "tcp://localhost:1883");
        assertThat(connection.getConnectionEpoch()).isEqualTo(1);

        connection.stop();
        assertThat(connection.getConnectionEpoch()).isEqualTo(2);
    }

    @Test
    void listenersAreNotifiedThroughTheEventExecutorNotPahosThread() {
        MqttConnection queued = connection(false, events::add);
        List<String> notified = new ArrayList<>();
        queued.addListener(onConnected(notified));

        callback.connectComplete(false, "tcp://localhost:1883");

        assertThat(notified).isEmpty();
        events.forEach(Runnable::run);
        assertThat(notified).containsExactly("connected");
    }

    @Test
    void withoutASchedulerTheConnectionConnectsOnAThreadOfItsOwnAndStopsItOnDestroy() throws Exception {
        MqttConnection standalone = new MqttConnection("client-1", client, new MqttConnectionOptions(),
                MqttConnectionSettings.builder("tcp://localhost:1883").build());

        standalone.start();
        verify(client, org.mockito.Mockito.timeout(5_000)).connect(any(MqttConnectionOptions.class), any(), any());
        standalone.destroy();

        assertThat(Thread.getAllStackTraces().keySet())
                .noneMatch(thread -> thread.getName().startsWith("mqtt-connect-client-1") && thread.isAlive()
                        && !thread.getState().equals(Thread.State.TERMINATED)
                        && waitForExit(thread));
    }

    private static boolean waitForExit(Thread thread) {
        try {
            thread.join(5_000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        return thread.isAlive();
    }

    private void brokerAccepts(org.eclipse.paho.mqttv5.common.packet.MqttProperties connack) throws Exception {
        IMqttToken token = mock(IMqttToken.class);
        when(token.getResponseProperties()).thenReturn(connack);
        java.util.concurrent.atomic.AtomicBoolean connected = new java.util.concurrent.atomic.AtomicBoolean();
        when(client.isConnected()).thenAnswer(invocation -> connected.get());
        when(client.connect(any(MqttConnectionOptions.class), any(), any())).thenAnswer(invocation -> {
            connected.set(true);
            invocation.<org.eclipse.paho.mqttv5.client.MqttActionListener>getArgument(2).onSuccess(token);
            return token;
        });
    }

    @Test
    void isNotConnectedUntilTheConnackHasBeenProcessed() throws Exception {
        when(client.isConnected()).thenReturn(true);
        assertThat(connection.isConnected()).as("socket up, CONNACK not processed").isFalse();

        brokerAccepts(new org.eclipse.paho.mqttv5.common.packet.MqttProperties());
        connection.start();
        scheduler.runPending();

        assertThat(connection.isConnected()).isTrue();
    }

    @Test
    void subscriptionIdentifiersFollowTheConnack() throws Exception {
        org.eclipse.paho.mqttv5.common.packet.MqttProperties connack =
                new org.eclipse.paho.mqttv5.common.packet.MqttProperties();
        connack.setSubscriptionIdentifiersAvailable(false);
        brokerAccepts(connack);
        assertThat(connection.isSubscriptionIdentifiersAvailable()).isFalse();

        connection.start();
        scheduler.runPending();
        assertThat(connection.isSubscriptionIdentifiersAvailable()).isFalse();

        connack.setSubscriptionIdentifiersAvailable(true);
        brokerAccepts(connack);
        MqttConnection supported = connection(false, Runnable::run);
        supported.start();
        scheduler.runPending();
        assertThat(supported.isSubscriptionIdentifiersAvailable()).isTrue();
    }

    @Test
    void subscriptionIdentifiersCanBeTurnedOffInTheOptions() throws Exception {
        brokerAccepts(new org.eclipse.paho.mqttv5.common.packet.MqttProperties());
        MqttConnectionOptions options = new MqttConnectionOptions();
        options.setUseSubscriptionIdentifiers(false);
        MqttConnection disabled = new MqttConnection("client-1", client, options,
                MqttConnectionSettings.builder("tcp://localhost:1883").build(), scheduler, Runnable::run);

        disabled.start();
        scheduler.runPending();

        assertThat(disabled.isSubscriptionIdentifiersAvailable()).isFalse();
    }

    @Test
    void aSubscriptionIdentifierIsSentAsASubscribeProperty() throws Exception {
        IMqttToken token = mock(IMqttToken.class);
        ArgumentCaptor<org.eclipse.paho.mqttv5.common.packet.MqttProperties> properties =
                ArgumentCaptor.forClass(org.eclipse.paho.mqttv5.common.packet.MqttProperties.class);
        when(client.subscribe(any(org.eclipse.paho.mqttv5.common.MqttSubscription[].class), any(), any(),
                properties.capture())).thenReturn(token);

        connection.subscribe(new org.eclipse.paho.mqttv5.common.MqttSubscription("a", 1), 7);

        assertThat(properties.getValue().getSubscriptionIdentifier()).isEqualTo(7);
    }
}
