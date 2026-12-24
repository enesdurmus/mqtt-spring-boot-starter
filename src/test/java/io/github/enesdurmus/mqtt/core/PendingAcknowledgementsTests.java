package io.github.enesdurmus.mqtt.core;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class PendingAcknowledgementsTests {

    private MqttConnection connection;
    private PendingAcknowledgements pending;

    @BeforeEach
    void setUp() {
        connection = mock(MqttConnection.class);
        pending = new PendingAcknowledgements(connection);
    }

    @Test
    void acknowledgementsAreSentInArrivalOrder() {
        MqttAcknowledgement first = pending.register(7).hold();
        MqttAcknowledgement second = pending.register(3).hold();
        MqttAcknowledgement third = pending.register(5).hold();

        third.acknowledge();
        second.acknowledge();
        verify(connection, never()).acknowledge(anyInt(), anyInt());

        first.acknowledge();

        InOrder order = inOrder(connection);
        order.verify(connection).acknowledge(7, 1);
        order.verify(connection).acknowledge(3, 1);
        order.verify(connection).acknowledge(5, 1);
        assertThat(pending.size()).isZero();
    }

    @Test
    void aMessageIsAcknowledgedOnceEveryHolderIsDone() {
        PendingAcknowledgements.Delivery delivery = pending.register(1);
        MqttAcknowledgement first = delivery.hold();
        MqttAcknowledgement second = delivery.hold();

        first.acknowledge();
        first.acknowledge();
        verify(connection, never()).acknowledge(anyInt(), anyInt());

        second.acknowledge();
        second.acknowledge();
        verify(connection, times(1)).acknowledge(1, 1);
    }

    @Test
    void acknowledgementsFromAnEarlierConnectionAreDropped() {
        MqttAcknowledgement stale = pending.register(1).hold();
        when(connection.getConnectionEpoch()).thenReturn(1L);
        MqttAcknowledgement current = pending.register(1).hold();

        stale.acknowledge();
        verify(connection, never()).acknowledge(anyInt(), anyInt());

        current.acknowledge();
        verify(connection, times(1)).acknowledge(1, 1);
    }

    @Test
    void waitingEndsWithTheLastAcknowledgement() throws InterruptedException {
        MqttAcknowledgement acknowledgement = pending.register(1).hold();
        assertThat(pending.awaitEmpty(Duration.ofMillis(20))).isFalse();

        Thread worker = new Thread(acknowledgement::acknowledge);
        worker.start();

        assertThat(pending.awaitEmpty(Duration.ofSeconds(10))).isTrue();
        worker.join();
    }

    @Test
    void waitingEndsWhenTheConnectionIsLost() throws InterruptedException {
        pending.register(1).hold();
        when(connection.getConnectionEpoch()).thenReturn(1L);

        assertThat(pending.awaitEmpty(Duration.ofSeconds(10))).isTrue();
    }
}
