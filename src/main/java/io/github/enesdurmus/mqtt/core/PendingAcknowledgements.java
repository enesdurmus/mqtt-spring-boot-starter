package io.github.enesdurmus.mqtt.core;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

final class PendingAcknowledgements {

    private static final int QOS = 1;
    private static final long POLL_MILLIS = 100;

    private final MqttConnection connection;
    private final Deque<Delivery> deliveries = new ArrayDeque<>();
    private long epoch;

    PendingAcknowledgements(MqttConnection connection) {
        this.connection = connection;
        this.epoch = connection.getConnectionEpoch();
    }

    synchronized Delivery register(int messageId) {
        discardEarlierConnections();
        Delivery delivery = new Delivery(messageId);
        deliveries.add(delivery);
        return delivery;
    }

    synchronized int size() {
        discardEarlierConnections();
        return deliveries.size();
    }

    synchronized boolean awaitEmpty(Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (size() > 0) {
            long remaining = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
            if (remaining <= 0) {
                return false;
            }
            wait(Math.min(remaining, POLL_MILLIS));
        }
        return true;
    }

    private void discardEarlierConnections() {
        long current = connection.getConnectionEpoch();
        if (current != epoch) {
            deliveries.clear();
            epoch = current;
        }
    }

    private synchronized void complete(Delivery delivery) {
        delivery.completed = true;
        discardEarlierConnections();
        while (!deliveries.isEmpty() && deliveries.element().completed) {
            connection.acknowledge(deliveries.remove().messageId, QOS);
        }
        notifyAll();
    }

    final class Delivery {

        private final int messageId;
        private final AtomicInteger holders = new AtomicInteger();
        private boolean completed;

        private Delivery(int messageId) {
            this.messageId = messageId;
        }

        MqttAcknowledgement hold() {
            holders.incrementAndGet();
            AtomicBoolean released = new AtomicBoolean();
            return () -> {
                if (released.compareAndSet(false, true) && holders.decrementAndGet() == 0) {
                    complete(this);
                }
            };
        }
    }
}
