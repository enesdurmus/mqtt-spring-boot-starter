package io.github.enesdurmus.mqtt.listener;

import io.github.enesdurmus.mqtt.MqttListenerInvocationException;
import io.github.enesdurmus.mqtt.annotation.MqttListener;
import io.github.enesdurmus.mqtt.core.MqttMessageHeaderAccessor;
import io.github.enesdurmus.mqtt.core.MqttSubscriptionOptions;

import org.jspecify.annotations.Nullable;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessageHandler;
import org.springframework.messaging.handler.annotation.support.MessageHandlerMethodFactory;
import org.springframework.messaging.handler.invocation.InvocableHandlerMethod;
import org.springframework.util.Assert;

import java.lang.reflect.Method;
import java.util.List;
import java.util.function.Supplier;

/**
 * Endpoint backed by a {@link MqttListener}-annotated method. Invocation goes through Spring's
 * {@link InvocableHandlerMethod}, so argument binding, payload conversion and {@code @Valid}
 * behave exactly as they do for {@code @KafkaListener} or {@code @RabbitListener}.
 */
public class MethodMqttListenerEndpoint implements MqttListenerEndpoint {

    private final String id;
    private final List<String> topics;
    private final MqttSubscriptionOptions subscriptionOptions;
    private final boolean autoStartup;
    private final @Nullable MqttListenerErrorHandler errorHandler;
    private final @Nullable MqttAckMode ackMode;
    private final @Nullable Integer concurrency;
    private final @Nullable ListenerReply reply;
    private final Supplier<Object> beanSupplier;
    private final Method method;
    private final MessageHandlerMethodFactory handlerMethodFactory;

    MethodMqttListenerEndpoint(String id,
                               List<String> topics,
                               MqttSubscriptionOptions subscriptionOptions,
                               boolean autoStartup,
                               @Nullable MqttListenerErrorHandler errorHandler,
                               @Nullable MqttAckMode ackMode,
                               @Nullable Integer concurrency,
                               @Nullable ListenerReply reply,
                               Supplier<Object> beanSupplier,
                               Method method,
                               MessageHandlerMethodFactory handlerMethodFactory) {
        Assert.notEmpty(topics, "at least one topic is required");
        this.id = id;
        this.topics = List.copyOf(topics);
        this.subscriptionOptions = subscriptionOptions;
        this.autoStartup = autoStartup;
        this.errorHandler = errorHandler;
        this.ackMode = ackMode;
        this.concurrency = concurrency;
        this.reply = reply;
        this.beanSupplier = beanSupplier;
        this.method = method;
        this.handlerMethodFactory = handlerMethodFactory;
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

    /** Returns the annotated method. */
    public Method getMethod() {
        return method;
    }

    @Override
    public MessageHandler createMessageHandler() {
        InvocableHandlerMethod handlerMethod =
                handlerMethodFactory.createInvocableHandlerMethod(beanSupplier.get(), method);
        return message -> invoke(handlerMethod, message);
    }

    private void invoke(InvocableHandlerMethod handlerMethod, Message<?> message) {
        try {
            Object result = handlerMethod.invoke(message);
            if (reply != null) {
                reply.send(message, result);
            }
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new MqttListenerInvocationException(message,
                    "Listener [" + id + "] failed to handle message from ["
                            + MqttMessageHeaderAccessor.wrap(message).getReceivedTopic() + "]", e);
        }
    }
}
