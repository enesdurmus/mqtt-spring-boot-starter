package io.github.enesdurmus.mqtt.core;

import io.github.enesdurmus.mqtt.MqttSubscriptionException;

import org.eclipse.paho.mqttv5.client.IMqttMessageListener;
import org.eclipse.paho.mqttv5.common.MqttSubscription;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.messaging.Message;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class DefaultMqttSubscriptionManagerTests {

    private MqttConnection connection;
    private DefaultMqttSubscriptionManager manager;

    @BeforeEach
    void setUp() {
        connection = mock(MqttConnection.class);
        when(connection.isConnected()).thenReturn(true);
        manager = DefaultMqttSubscriptionManager.create(connection);
    }

    /** The single listener the manager registers with the connection to receive every message. */
    private IMqttMessageListener router() {
        ArgumentCaptor<IMqttMessageListener> captor = ArgumentCaptor.forClass(IMqttMessageListener.class);
        verify(connection).setMessageListener(captor.capture());
        return captor.getValue();
    }

    private List<MqttSubscription> subscriptions() {
        ArgumentCaptor<MqttSubscription> captor = ArgumentCaptor.forClass(MqttSubscription.class);
        verify(connection, org.mockito.Mockito.atLeastOnce()).subscribe(captor.capture(), nullable(Integer.class));
        return captor.getAllValues();
    }

    private void deliver(String topic, String payload) throws Exception {
        router().messageArrived(topic, new org.eclipse.paho.mqttv5.common.MqttMessage(
                payload.getBytes(StandardCharsets.UTF_8)));
    }

    @Test
    void twoListenersOnTheSameFilterBothReceiveTheMessage() throws Exception {
        List<String> first = new ArrayList<>();
        List<String> second = new ArrayList<>();

        manager.subscribe("sensor/temp", MqttSubscriptionOptions.DEFAULTS,
                message -> first.add(new String((byte[]) message.getPayload(), StandardCharsets.UTF_8)));
        manager.subscribe("sensor/temp", MqttSubscriptionOptions.DEFAULTS,
                message -> second.add(new String((byte[]) message.getPayload(), StandardCharsets.UTF_8)));

        deliver("sensor/temp", "21.5");

        assertThat(first).containsExactly("21.5");
        assertThat(second).containsExactly("21.5");
    }

    @Test
    void oneFailingListenerDoesNotStarveTheOthers() throws Exception {
        List<String> received = new ArrayList<>();

        manager.subscribe("t", MqttSubscriptionOptions.DEFAULTS, message -> {
            throw new IllegalStateException("boom");
        });
        manager.subscribe("t", MqttSubscriptionOptions.DEFAULTS, message -> received.add("ok"));

        deliver("t", "x");

        assertThat(received).containsExactly("ok");
    }

    @Test
    void sharedFilterSubscribesWithMergedOptions() {
        manager.subscribe("t", MqttSubscriptionOptions.of(0), message -> {
        });
        manager.subscribe("t", MqttSubscriptionOptions.builder()
                .qos(2).retainHandling(RetainHandling.DO_NOT_SEND).build(), message -> {
        });

        MqttSubscription last = subscriptions().get(subscriptions().size() - 1);
        assertThat(last.getQos()).isEqualTo(2);
        assertThat(last.getRetainHandling()).isEqualTo(RetainHandling.SEND.value());
    }

    @Test
    void identicalOptionsDoNotTriggerASecondSubscribe() {
        manager.subscribe("t", MqttSubscriptionOptions.of(1), message -> {
        });
        manager.subscribe("t", MqttSubscriptionOptions.of(1), message -> {
        });

        verify(connection, times(1)).subscribe(any(), nullable(Integer.class));
    }

    @Test
    void retainOptionsReachTheBroker() {
        manager.subscribe("state/#", MqttSubscriptionOptions.builder()
                .qos(1)
                .retainHandling(RetainHandling.DO_NOT_SEND)
                .retainAsPublished(true)
                .noLocal(true)
                .build(), message -> {
        });

        MqttSubscription subscription = subscriptions().get(0);
        assertThat(subscription.getTopic()).isEqualTo("state/#");
        assertThat(subscription.getQos()).isEqualTo(1);
        assertThat(subscription.getRetainHandling()).isEqualTo(2);
        assertThat(subscription.isRetainAsPublished()).isTrue();
        assertThat(subscription.isNoLocal()).isTrue();
    }

    @Test
    void unsubscribeOnlyHappensAfterTheLastListenerIsGone() {
        MqttSubscriptionManager.SubscriptionHandle first =
                manager.subscribe("t", MqttSubscriptionOptions.DEFAULTS, message -> {
                });
        MqttSubscriptionManager.SubscriptionHandle second =
                manager.subscribe("t", MqttSubscriptionOptions.DEFAULTS, message -> {
                });

        first.cancel();
        verify(connection, never()).unsubscribe("t");

        second.cancel();
        verify(connection).unsubscribe("t");
    }

    @Test
    void cancellingTwiceUnsubscribesOnce() {
        MqttSubscriptionManager.SubscriptionHandle handle =
                manager.subscribe("t", MqttSubscriptionOptions.DEFAULTS, message -> {
                });

        handle.cancel();
        handle.cancel();

        verify(connection, times(1)).unsubscribe("t");
    }

    @Test
    void cancelledListenerStopsReceiving() throws Exception {
        List<String> received = new ArrayList<>();
        MqttSubscriptionManager.SubscriptionHandle cancelled =
                manager.subscribe("t", MqttSubscriptionOptions.DEFAULTS, message -> received.add("gone"));
        manager.subscribe("t", MqttSubscriptionOptions.DEFAULTS, message -> received.add("kept"));

        cancelled.cancel();
        deliver("t", "x");

        assertThat(received).containsExactly("kept");
    }

    @Test
    void aMessageGoesToEveryFilterItMatches() throws Exception {
        List<String> wildcard = new ArrayList<>();
        List<String> exact = new ArrayList<>();
        List<String> unrelated = new ArrayList<>();
        manager.subscribe("devices/+/events", MqttSubscriptionOptions.DEFAULTS, message -> wildcard.add("hit"));
        manager.subscribe("devices/pump/events", MqttSubscriptionOptions.DEFAULTS, message -> exact.add("hit"));
        manager.subscribe("other/#", MqttSubscriptionOptions.DEFAULTS, message -> unrelated.add("hit"));

        deliver("devices/pump/events", "x");

        assertThat(wildcard).containsExactly("hit");
        assertThat(exact).containsExactly("hit");
        assertThat(unrelated).isEmpty();
    }

    @Test
    void subscriptionsAreRestoredAfterReconnect() {
        manager.subscribe("a", MqttSubscriptionOptions.of(1), message -> {
        });
        manager.subscribe("b", MqttSubscriptionOptions.of(2), message -> {
        });

        when(connection.getConnectionEpoch()).thenReturn(1L);
        manager.onConnected(true);

        assertThat(subscriptions()).extracting(MqttSubscription::getTopic)
                .containsExactly("a", "b", "a", "b");
    }

    @Test
    void aSubscriptionIsSentOnlyOncePerConnection() {
        manager.subscribe("a", MqttSubscriptionOptions.DEFAULTS, message -> {
        });

        manager.onConnected(false);

        verify(connection, times(1)).subscribe(any(), nullable(Integer.class));
    }

    @Test
    void subscribingWhileDisconnectedDefersToTheNextConnect() {
        when(connection.isConnected()).thenReturn(false);

        manager.subscribe("a", MqttSubscriptionOptions.of(1), message -> {
        });
        verify(connection, never()).subscribe(any(), nullable(Integer.class));

        when(connection.isConnected()).thenReturn(true);
        when(connection.getConnectionEpoch()).thenReturn(1L);
        manager.onConnected(false);

        assertThat(subscriptions()).extracting(MqttSubscription::getTopic, MqttSubscription::getQos)
                .containsExactly(org.assertj.core.groups.Tuple.tuple("a", 1));
    }

    @Test
    void aDisconnectedHandlerStillReceivesMessagesOnceSubscribed() throws Exception {
        when(connection.isConnected()).thenReturn(false);
        List<Message<?>> received = new ArrayList<>();
        manager.subscribe("a", MqttSubscriptionOptions.DEFAULTS, received::add);

        when(connection.isConnected()).thenReturn(true);
        when(connection.getConnectionEpoch()).thenReturn(1L);
        manager.onConnected(false);
        deliver("a", "x");

        assertThat(received).hasSize(1);
    }

    @Test
    void aSubscribeInterruptedByADisconnectIsAppliedOnReconnect() {
        when(connection.subscribe(any(), nullable(Integer.class)))
                .thenAnswer(invocation -> {
                    when(connection.isConnected()).thenReturn(false);
                    throw new MqttSubscriptionException("connection lost");
                })
                .thenReturn(null);

        manager.subscribe("a", MqttSubscriptionOptions.DEFAULTS, message -> {
        });

        when(connection.isConnected()).thenReturn(true);
        when(connection.getConnectionEpoch()).thenReturn(1L);
        manager.onConnected(true);

        verify(connection, times(2)).subscribe(any(), nullable(Integer.class));
    }

    @Test
    void aBrokerRejectionFailsTheSubscribeAndLeavesNothingBehind() throws Exception {
        when(connection.subscribe(any(), nullable(Integer.class))).thenThrow(new MqttSubscriptionException("not authorized"));
        List<Message<?>> received = new ArrayList<>();

        assertThatThrownBy(() -> manager.subscribe("a", MqttSubscriptionOptions.DEFAULTS, received::add))
                .isInstanceOf(MqttSubscriptionException.class);

        deliver("a", "x");
        assertThat(received).isEmpty();
    }

    @Test
    void cancellingAPendingSubscriptionDoesNotUnsubscribe() {
        when(connection.isConnected()).thenReturn(false);
        MqttSubscriptionManager.SubscriptionHandle handle =
                manager.subscribe("a", MqttSubscriptionOptions.DEFAULTS, message -> {
                });

        when(connection.isConnected()).thenReturn(true);
        handle.cancel();

        verify(connection, never()).unsubscribe(any());
    }

    @Test
    void aFailedRestoreDoesNotStopTheOtherFilters() {
        manager.subscribe("a", MqttSubscriptionOptions.DEFAULTS, message -> {
        });
        manager.subscribe("b", MqttSubscriptionOptions.DEFAULTS, message -> {
        });
        when(connection.getConnectionEpoch()).thenReturn(1L);
        when(connection.subscribe(any(), nullable(Integer.class)))
                .thenThrow(new MqttSubscriptionException("timeout"))
                .thenReturn(null);

        manager.onConnected(true);

        assertThat(subscriptions()).extracting(MqttSubscription::getTopic)
                .containsExactly("a", "b", "a", "b");
    }

    @Test
    void inboundMessageCarriesTheConcreteTopic() throws Exception {
        List<Message<?>> received = new ArrayList<>();
        manager.subscribe("devices/#", MqttSubscriptionOptions.DEFAULTS, received::add);

        deliver("devices/thermostat-1/events", "{}");

        assertThat(MqttMessageHeaderAccessor.wrap(received.get(0)).getReceivedTopic())
                .isEqualTo("devices/thermostat-1/events");
    }

    @Test
    void sharedSubscriptionsReceiveMessagesPublishedOnThePlainTopic() throws Exception {
        List<Message<?>> received = new ArrayList<>();
        manager.subscribe("$share/workers/jobs/+", MqttSubscriptionOptions.DEFAULTS, received::add);

        deliver("jobs/42", "{}");
        deliver("other/42", "{}");

        assertThat(received).hasSize(1);
        assertThat(subscriptions()).extracting(MqttSubscription::getTopic).containsExactly("$share/workers/jobs/+");
    }

    @Test
    void noLocalIsRejectedOnSharedSubscriptions() {
        MqttSubscriptionOptions noLocal = MqttSubscriptionOptions.builder().noLocal(true).build();

        org.assertj.core.api.Assertions.assertThatIllegalArgumentException()
                .isThrownBy(() -> manager.subscribe("$share/g/a", noLocal, message -> {
                }))
                .withMessageContaining("MQTT-3.8.3-4");
        verify(connection, never()).subscribe(any(), nullable(Integer.class));
    }

    @Test
    void invalidFiltersAreRejectedBeforeReachingTheBroker() {
        org.assertj.core.api.Assertions.assertThatIllegalArgumentException()
                .isThrownBy(() -> manager.subscribe("a/#/b", MqttSubscriptionOptions.DEFAULTS, message -> {
                }));
        verify(connection, never()).subscribe(any(), nullable(Integer.class));
    }

    private void deliver(String topic, String payload, Integer... subscriptionIdentifiers) throws Exception {
        org.eclipse.paho.mqttv5.common.MqttMessage message =
                new org.eclipse.paho.mqttv5.common.MqttMessage(payload.getBytes(StandardCharsets.UTF_8));
        org.eclipse.paho.mqttv5.common.packet.MqttProperties properties =
                new org.eclipse.paho.mqttv5.common.packet.MqttProperties();
        properties.setSubscriptionIdentifiers(List.of(subscriptionIdentifiers));
        message.setProperties(properties);
        router().messageArrived(topic, message);
    }

    private List<Integer> identifiers() {
        ArgumentCaptor<Integer> captor = ArgumentCaptor.forClass(Integer.class);
        verify(connection, org.mockito.Mockito.atLeastOnce()).subscribe(any(), captor.capture());
        return captor.getAllValues();
    }

    @Test
    void withoutBrokerSupportNoIdentifierIsSent() {
        manager.subscribe("a", MqttSubscriptionOptions.DEFAULTS, message -> {
        });

        verify(connection).subscribe(any(), eq(null));
    }

    @Test
    void eachFilterGetsAnIdentifierOfItsOwnThatSurvivesReconnects() {
        when(connection.isSubscriptionIdentifiersAvailable()).thenReturn(true);
        manager.subscribe("a/#", MqttSubscriptionOptions.DEFAULTS, message -> {
        });
        manager.subscribe("a/b", MqttSubscriptionOptions.DEFAULTS, message -> {
        });
        manager.subscribe("a/b", MqttSubscriptionOptions.of(1), message -> {
        });

        when(connection.getConnectionEpoch()).thenReturn(1L);
        manager.onConnected(true);

        List<Integer> sent = identifiers();
        assertThat(sent).doesNotContainNull();
        assertThat(sent.get(0)).isNotEqualTo(sent.get(1));
        assertThat(sent.get(2)).as("options update keeps the identifier").isEqualTo(sent.get(1));
        assertThat(sent.subList(3, 5)).containsExactlyInAnyOrder(sent.get(0), sent.get(1));
    }

    @Test
    void overlappingFiltersReceiveOneCopyEachWhenTheBrokerSendsACopyPerSubscription() throws Exception {
        when(connection.isSubscriptionIdentifiersAvailable()).thenReturn(true);
        List<Message<?>> wide = new ArrayList<>();
        List<Message<?>> narrow = new ArrayList<>();
        manager.subscribe("a/#", MqttSubscriptionOptions.DEFAULTS, wide::add);
        manager.subscribe("a/b", MqttSubscriptionOptions.DEFAULTS, narrow::add);
        List<Integer> ids = identifiers();

        deliver("a/b", "x", ids.get(0));
        deliver("a/b", "x", ids.get(1));

        assertThat(wide).hasSize(1);
        assertThat(narrow).hasSize(1);
    }

    @Test
    void oneCopyCarryingSeveralIdentifiersReachesEachOfThem() throws Exception {
        when(connection.isSubscriptionIdentifiersAvailable()).thenReturn(true);
        List<Message<?>> wide = new ArrayList<>();
        List<Message<?>> narrow = new ArrayList<>();
        manager.subscribe("a/#", MqttSubscriptionOptions.DEFAULTS, wide::add);
        manager.subscribe("a/b", MqttSubscriptionOptions.DEFAULTS, narrow::add);
        List<Integer> ids = identifiers();

        deliver("a/b", "x", ids.get(0), ids.get(1));

        assertThat(wide).hasSize(1);
        assertThat(narrow).hasSize(1);
    }

    @Test
    void aMessageQueuedUnderAnEarlierRunsIdentifierIsRoutedByItsTopic() throws Exception {
        when(connection.isSubscriptionIdentifiersAvailable()).thenReturn(true);
        List<Message<?>> received = new ArrayList<>();
        manager.subscribe("orders/#", MqttSubscriptionOptions.DEFAULTS, received::add);
        int unknownIdentifier = identifiers().get(0) + 100;

        deliver("orders/1", "x", unknownIdentifier);

        assertThat(received).hasSize(1);
    }

    @Test
    void startingAppliesListenersRegisteredBeforeTheConnection() {
        when(connection.isConnected()).thenReturn(false);
        manager.subscribe("a", MqttSubscriptionOptions.DEFAULTS, message -> {
        });
        verify(connection, never()).subscribe(any(), nullable(Integer.class));

        when(connection.isConnected()).thenReturn(true);
        manager.start();
        manager.onConnected(false);

        verify(connection, times(1)).subscribe(any(), nullable(Integer.class));
    }

    @Test
    void startingFailsWhenTheBrokerRejectsASubscription() {
        when(connection.isConnected()).thenReturn(false);
        manager.subscribe("a", MqttSubscriptionOptions.DEFAULTS, message -> {
        });
        when(connection.isConnected()).thenReturn(true);
        when(connection.subscribe(any(), nullable(Integer.class)))
                .thenThrow(new MqttSubscriptionException("not authorized"));

        assertThatThrownBy(manager::start).isInstanceOf(MqttSubscriptionException.class);
    }

    private void deliver(String topic, int id, int qos) throws Exception {
        org.eclipse.paho.mqttv5.common.MqttMessage message =
                new org.eclipse.paho.mqttv5.common.MqttMessage(new byte[0]);
        message.setId(id);
        message.setQos(qos);
        router().messageArrived(topic, message);
    }

    @Test
    void aMessageIsAcknowledgedAfterEveryAcknowledgingHandler() throws Exception {
        List<MqttAcknowledgement> acknowledgements = new ArrayList<>();
        AcknowledgingMessageHandler handler = (message, acknowledgement) -> acknowledgements.add(acknowledgement);
        manager.subscribe("a/#", MqttSubscriptionOptions.of(1), handler);
        manager.subscribe("a/b", MqttSubscriptionOptions.of(1), handler);

        deliver("a/b", 9, 1);
        acknowledgements.get(0).acknowledge();
        verify(connection, never()).acknowledge(anyInt(), anyInt());

        acknowledgements.get(1).acknowledge();
        verify(connection).acknowledge(9, 1);
    }

    @Test
    void plainFailingAndMissingHandlersAreAcknowledgedOnReturn() throws Exception {
        manager.subscribe("plain", MqttSubscriptionOptions.of(1), message -> {
        });
        AcknowledgingMessageHandler failing = (message, acknowledgement) -> {
            throw new IllegalStateException("boom");
        };
        manager.subscribe("failing", MqttSubscriptionOptions.of(1), failing);

        deliver("plain", 1, 1);
        deliver("failing", 2, 1);
        deliver("unknown", 3, 1);

        verify(connection).acknowledge(1, 1);
        verify(connection).acknowledge(2, 1);
        verify(connection).acknowledge(3, 1);
    }

    @Test
    void onlyQosOneIsAcknowledgedByTheManager() throws Exception {
        manager.subscribe("t", MqttSubscriptionOptions.of(2), message -> {
        });

        deliver("t", 0, 0);
        deliver("t", 4, 2);

        verify(connection, never()).acknowledge(anyInt(), anyInt());
    }

    @Test
    void whileStoppingQosOneMessagesAreLeftForTheNextRun() throws Exception {
        List<Message<?>> received = new ArrayList<>();
        manager.subscribe("t", MqttSubscriptionOptions.of(1), received::add);
        manager.stop();

        deliver("t", 1, 1);

        assertThat(received).isEmpty();
        verify(connection, never()).acknowledge(anyInt(), anyInt());

        manager.start();
        deliver("t", 1, 1);

        assertThat(received).hasSize(1);
        verify(connection).acknowledge(1, 1);
    }

    @Test
    void anIdentifierLeftOverFromAnEarlierSessionCannotMisrouteAMessage() throws Exception {
        when(connection.isSubscriptionIdentifiersAvailable()).thenReturn(true);
        List<Message<?>> received = new ArrayList<>();
        manager.subscribe("orders/#", MqttSubscriptionOptions.DEFAULTS, received::add);
        int ordersIdentifier = identifiers().get(0);

        deliver("invoices/1", "x", ordersIdentifier);

        assertThat(received).isEmpty();
    }
}
