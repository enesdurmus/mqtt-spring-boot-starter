package io.github.enesdurmus.mqtt.core;

import io.github.enesdurmus.mqtt.MqttReplyException;

import org.jspecify.annotations.Nullable;
import org.springframework.messaging.Message;
import org.springframework.util.Assert;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;

/** Matches replies arriving on one reply topic to the requests waiting for them. */
final class ReplyExchange {

    private final MqttSubscriptionManager subscriptionManager;
    private final String replyTopic;
    private final Map<String, CompletableFuture<Message<?>>> pending = new ConcurrentHashMap<>();
    private final Object subscriptionMonitor = new Object();
    private boolean subscribed;

    ReplyExchange(MqttSubscriptionManager subscriptionManager, String replyTopic) {
        Assert.notNull(subscriptionManager, "subscriptionManager must not be null");
        Assert.hasText(replyTopic, "replyTopic must not be empty");
        Assert.isTrue(!replyTopic.contains("+") && !replyTopic.contains("#"),
                () -> "reply topic [" + replyTopic + "] must not contain wildcards");
        this.subscriptionManager = subscriptionManager;
        this.replyTopic = replyTopic;
    }

    String getReplyTopic() {
        return replyTopic;
    }

    /** Runs {@code request} with fresh correlation data and waits for the reply that carries it. */
    Message<?> exchange(Consumer<byte[]> request, Duration timeout) {
        subscribeOnce();
        String correlationId = UUID.randomUUID().toString();
        CompletableFuture<Message<?>> reply = new CompletableFuture<>();
        pending.put(correlationId, reply);
        try {
            request.accept(correlationId.getBytes(StandardCharsets.UTF_8));
            return reply.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            throw new MqttReplyException("No reply arrived on [" + replyTopic + "] within " + timeout, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new MqttReplyException("Interrupted while waiting for a reply on [" + replyTopic + "]", e);
        } catch (ExecutionException e) {
            throw new MqttReplyException("Failed to receive a reply on [" + replyTopic + "]", e);
        } finally {
            pending.remove(correlationId);
        }
    }

    private void subscribeOnce() {
        synchronized (subscriptionMonitor) {
            if (!subscribed) {
                subscriptionManager.subscribe(replyTopic,
                        MqttSubscriptionOptions.builder().qos(1).build(), this::onReply);
                subscribed = true;
            }
        }
    }

    private void onReply(Message<?> message) {
        byte @Nullable [] correlationData = MqttMessageHeaderAccessor.wrap(message).getCorrelationData();
        if (correlationData == null) {
            return;
        }
        CompletableFuture<Message<?>> reply = pending.get(new String(correlationData, StandardCharsets.UTF_8));
        if (reply != null) {
            reply.complete(message);
        }
    }
}
