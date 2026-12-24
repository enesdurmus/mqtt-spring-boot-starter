package io.github.enesdurmus.mqtt.autoconfigure;

import io.github.enesdurmus.mqtt.MqttConnectionException;
import io.github.enesdurmus.mqtt.core.DefaultMqttSubscriptionManager;
import io.github.enesdurmus.mqtt.core.MqttBeanNames;
import io.github.enesdurmus.mqtt.core.MqttConnection;
import io.github.enesdurmus.mqtt.core.MqttConnectionListener;
import io.github.enesdurmus.mqtt.core.MqttConnectionOptionsCustomizer;
import io.github.enesdurmus.mqtt.core.MqttConnectionSettings;
import io.github.enesdurmus.mqtt.core.MqttMessageHeaderAccessor;
import io.github.enesdurmus.mqtt.core.MqttOperations;
import io.github.enesdurmus.mqtt.core.MqttSubscriptionManager;
import io.github.enesdurmus.mqtt.core.MqttTemplate;
import io.github.enesdurmus.mqtt.listener.DefaultMqttListenerContainerFactory;
import io.github.enesdurmus.mqtt.listener.MqttListenerAnnotationBeanPostProcessor;
import io.github.enesdurmus.mqtt.listener.MqttListenerContainerFactory;
import io.github.enesdurmus.mqtt.listener.MqttListenerEndpointRegistry;
import io.github.enesdurmus.mqtt.listener.MqttListenerErrorHandler;
import io.github.enesdurmus.mqtt.listener.MqttMessageInterceptor;
import io.github.enesdurmus.mqtt.support.Jackson2MqttMessageConverterFactory;
import io.github.enesdurmus.mqtt.support.JacksonMqttMessageConverterFactory;
import io.github.enesdurmus.mqtt.support.MqttAcknowledgementArgumentResolver;
import io.github.enesdurmus.mqtt.support.MqttHeaderAccessorArgumentResolver;
import io.github.enesdurmus.mqtt.support.MqttMessageConverters;
import io.github.enesdurmus.mqtt.support.TopicMethodArgumentResolver;

import io.micrometer.observation.ObservationRegistry;
import org.eclipse.paho.mqttv5.client.MqttAsyncClient;
import org.eclipse.paho.mqttv5.client.MqttConnectionOptions;
import org.eclipse.paho.mqttv5.client.MqttClientPersistence;
import org.eclipse.paho.mqttv5.client.persist.MemoryPersistence;
import org.eclipse.paho.mqttv5.client.persist.MqttDefaultFilePersistence;
import org.eclipse.paho.mqttv5.common.MqttException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.config.BeanDefinition;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingClass;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Conditional;
import org.springframework.context.annotation.ImportRuntimeHints;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Role;
import org.springframework.core.task.TaskExecutor;
import org.springframework.messaging.converter.CompositeMessageConverter;
import org.springframework.messaging.converter.MessageConverter;
import org.springframework.messaging.handler.annotation.support.DefaultMessageHandlerMethodFactory;
import org.springframework.messaging.handler.annotation.support.MessageHandlerMethodFactory;
import org.springframework.messaging.handler.invocation.HandlerMethodArgumentResolver;
import org.springframework.scheduling.TaskScheduler;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.util.StringUtils;
import org.springframework.validation.Validator;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * Auto-configuration for MQTT 5 publishing and annotation-driven listeners.
 *
 * <p>Backs off entirely unless {@code mqtt.url} is set or an {@link MqttConnectionDetails} bean exists. Every bean is conditional, so any part
 * can be replaced by declaring a bean of the same type or name.
 */
@AutoConfiguration(afterName = {
        "org.springframework.boot.jackson.autoconfigure.JacksonAutoConfiguration",
        "org.springframework.boot.jackson2.autoconfigure.Jackson2AutoConfiguration"})
@ConditionalOnClass(MqttAsyncClient.class)
@Conditional(OnBrokerCondition.class)
@EnableConfigurationProperties(MqttProperties.class)
@ImportRuntimeHints(MqttRuntimeHints.class)
public class MqttAutoConfiguration {

    private static final Logger log = LoggerFactory.getLogger(MqttAutoConfiguration.class);

    private static final String JACKSON_3 = "tools.jackson.databind.json.JsonMapper";
    private static final String JACKSON_2 = "com.fasterxml.jackson.databind.ObjectMapper";

    @Bean
    @ConditionalOnMissingBean(MqttConnectionDetails.class)
    PropertiesMqttConnectionDetails mqttConnectionDetails(MqttProperties properties) {
        return new PropertiesMqttConnectionDetails(properties);
    }

    @Bean
    @ConditionalOnMissingBean
    public MqttConnection mqttConnection(MqttProperties properties,
                                         MqttConnectionDetails details,
                                         ObjectProvider<MqttConnectionOptionsCustomizer> customizers,
                                         ObjectProvider<MqttClientPersistence> persistence,
                                         @Qualifier(MqttBeanNames.TASK_SCHEDULER) ObjectProvider<TaskScheduler> taskScheduler) {
        List<String> errors = properties.validate();
        if (!errors.isEmpty()) {
            throw new IllegalStateException("Invalid MQTT configuration: " + String.join("; ", errors));
        }

        String clientId = resolveClientId(properties);
        warnIfTheSessionCannotOutliveARestart(properties, clientId);
        MqttConnectionOptions options = buildOptions(properties, details, customizers);
        MqttConnectionSettings settings = buildSettings(properties, details);
        try {
            MqttAsyncClient client = new MqttAsyncClient(details.getUrl(), clientId,
                    persistence.getIfAvailable(() -> createPersistence(properties.getPersistence())));
            return new MqttConnection(clientId, client, options, settings, taskScheduler.getIfAvailable(), null);
        } catch (MqttException e) {
            throw new MqttConnectionException(
                    "Failed to create MQTT client [" + clientId + "] for " + details.getUrl(), e);
        }
    }

    /** Attaches every {@link MqttConnectionListener} bean, once all of them exist. */
    @Bean
    @Role(BeanDefinition.ROLE_INFRASTRUCTURE)
    SmartInitializingSingleton mqttConnectionListenerRegistrar(MqttConnection connection,
                                                               ObjectProvider<MqttConnectionListener> listeners) {
        return () -> listeners.orderedStream().forEach(connection::addListener);
    }

    @Bean
    @ConditionalOnMissingBean
    @Role(BeanDefinition.ROLE_INFRASTRUCTURE)
    MqttSubscriptionManager mqttSubscriptionManager(MqttConnection connection, MqttProperties properties) {
        return DefaultMqttSubscriptionManager.create(connection, properties.getListener().getShutdownTimeout());
    }

    @Bean
    @ConditionalOnMissingBean
    public MqttOperations mqttTemplate(MqttConnection connection,
                                       MqttSubscriptionManager subscriptionManager,
                                       MqttProperties properties,
                                       ObjectProvider<ObservationRegistry> observationRegistry,
                                       @Qualifier(MqttBeanNames.MESSAGE_CONVERTER) MessageConverter messageConverter) {
        MqttTemplate template = new MqttTemplate(connection, properties.getPublisher().isAwaitDelivery());
        template.setMessageConverter(messageConverter);
        if (properties.getObservation().isEnabled()) {
            observationRegistry.ifAvailable(template::setObservationRegistry);
        }
        template.setReplyTopic(subscriptionManager, resolveReplyTopic(properties, connection.getClientId()));
        return template;
    }

    private static String resolveReplyTopic(MqttProperties properties, String clientId) {
        String configured = properties.getPublisher().getReplyTopic();
        return StringUtils.hasText(configured)
                ? configured
                : "mqtt-replies/" + clientId.replaceAll("[+#/]", "-");
    }

    private static ThreadPoolTaskExecutor listenerExecutor(MqttProperties properties) {
        MqttProperties.Listener listener = properties.getListener();
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        configureExecutor(executor, listener);
        executor.setCorePoolSize(listener.getConcurrency());
        executor.setMaxPoolSize(listener.getMaxConcurrency());
        executor.setThreadNamePrefix("mqtt-listener-");
        executor.initialize();
        return executor;
    }

    private static void configureExecutor(ThreadPoolTaskExecutor executor, MqttProperties.Listener listener) {
        executor.setQueueCapacity(listener.getQueueCapacity());
        executor.setWaitForTasksToCompleteOnShutdown(true);
        executor.setAwaitTerminationSeconds((int) listener.getShutdownTimeout().toSeconds());
        if (listener.getOverflow() == MqttProperties.Listener.Overflow.BLOCK) {
            executor.setRejectedExecutionHandler(new BlockingRejectedExecutionHandler());
        }
    }

    @Bean
    @ConditionalOnMissingBean
    public MqttListenerErrorHandler mqttListenerErrorHandler() {
        return (message, exception) -> {
            MqttMessageHeaderAccessor headers = MqttMessageHeaderAccessor.wrap(message);
            log.error("Listener [{}] failed to process a message from [{}]",
                    headers.getListenerId(), headers.getReceivedTopic(), exception);
        };
    }

    @Bean
    @ConditionalOnMissingBean
    public MqttListenerEndpointRegistry mqttListenerEndpointRegistry() {
        return new MqttListenerEndpointRegistry();
    }

    @Bean
    @ConditionalOnMissingBean(MqttListenerContainerFactory.class)
    DefaultMqttListenerContainerFactory mqttListenerContainerFactory(
            MqttSubscriptionManager subscriptionManager,
            @Qualifier(MqttBeanNames.LISTENER_TASK_EXECUTOR) ObjectProvider<TaskExecutor> customExecutor,
            MqttListenerErrorHandler errorHandler,
            ObjectProvider<MqttMessageInterceptor> interceptors,
            ObjectProvider<ObservationRegistry> observationRegistry,
            MqttProperties properties) {
        TaskExecutor custom = customExecutor.getIfAvailable();
        DefaultMqttListenerContainerFactory factory = custom != null
                ? new DefaultMqttListenerContainerFactory(subscriptionManager, custom, errorHandler)
                : DefaultMqttListenerContainerFactory.withOwnedExecutor(
                        subscriptionManager, listenerExecutor(properties), errorHandler);
        factory.setInterceptors(interceptors.orderedStream().toList());
        if (properties.getObservation().isEnabled()) {
            observationRegistry.ifAvailable(factory::setObservationRegistry);
        }
        factory.setAckMode(properties.getListener().getAckMode());
        factory.setDedicatedExecutorCustomizer(executor -> configureExecutor(executor, properties.getListener()));
        return factory;
    }

    @Bean
    @ConditionalOnMissingBean
    @Role(BeanDefinition.ROLE_INFRASTRUCTURE)
    public static MqttListenerAnnotationBeanPostProcessor mqttListenerAnnotationBeanPostProcessor() {
        return new MqttListenerAnnotationBeanPostProcessor();
    }

    @Bean(name = MqttBeanNames.HANDLER_METHOD_FACTORY)
    @ConditionalOnMissingBean(name = MqttBeanNames.HANDLER_METHOD_FACTORY)
    public MessageHandlerMethodFactory mqttHandlerMethodFactory(
            @Qualifier(MqttBeanNames.MESSAGE_CONVERTER) MessageConverter messageConverter,
            ObjectProvider<Validator> validator,
            ObjectProvider<HandlerMethodArgumentResolver> customResolvers) {

        DefaultMessageHandlerMethodFactory factory = new DefaultMessageHandlerMethodFactory();
        factory.setMessageConverter(messageConverter);
        validator.ifAvailable(factory::setValidator);

        List<HandlerMethodArgumentResolver> resolvers = new ArrayList<>();
        resolvers.add(new TopicMethodArgumentResolver());
        resolvers.add(new MqttHeaderAccessorArgumentResolver());
        resolvers.add(new MqttAcknowledgementArgumentResolver());
        customResolvers.orderedStream().forEach(resolvers::add);
        factory.setCustomArgumentResolvers(resolvers);

        factory.afterPropertiesSet();
        return factory;
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(name = JACKSON_3)
    static class JacksonConverterConfiguration {

        @Bean(name = MqttBeanNames.MESSAGE_CONVERTER)
        @ConditionalOnMissingBean(name = MqttBeanNames.MESSAGE_CONVERTER)
        MessageConverter mqttMessageConverter(ObjectProvider<tools.jackson.databind.json.JsonMapper> mapper) {
            List<MessageConverter> converters = MqttMessageConverters.defaults();
            converters.add(JacksonMqttMessageConverterFactory.create(mapper.getIfAvailable()));
            return new CompositeMessageConverter(converters);
        }
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(name = JACKSON_2)
    @ConditionalOnMissingClass(JACKSON_3)
    @SuppressWarnings("removal")
    static class Jackson2ConverterConfiguration {

        @Bean(name = MqttBeanNames.MESSAGE_CONVERTER)
        @ConditionalOnMissingBean(name = MqttBeanNames.MESSAGE_CONVERTER)
        MessageConverter mqttMessageConverter(ObjectProvider<com.fasterxml.jackson.databind.ObjectMapper> mapper) {
            List<MessageConverter> converters = MqttMessageConverters.defaults();
            converters.add(Jackson2MqttMessageConverterFactory.create(mapper.getIfAvailable()));
            return new CompositeMessageConverter(converters);
        }
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnMissingClass({JACKSON_3, JACKSON_2})
    static class SimpleConverterConfiguration {

        @Bean(name = MqttBeanNames.MESSAGE_CONVERTER)
        @ConditionalOnMissingBean(name = MqttBeanNames.MESSAGE_CONVERTER)
        MessageConverter mqttMessageConverter() {
            return new CompositeMessageConverter(MqttMessageConverters.defaults());
        }
    }

    private static MqttConnectionOptions buildOptions(MqttProperties props,
                                                      MqttConnectionDetails details,
                                                      ObjectProvider<MqttConnectionOptionsCustomizer> customizers) {
        MqttConnectionOptions options = new MqttConnectionOptions();
        options.setServerURIs(new String[]{details.getUrl()});
        options.setCleanStart(props.isCleanStart());
        options.setKeepAliveInterval((int) props.getKeepAliveInterval().toSeconds());
        options.setConnectionTimeout((int) props.getConnectionTimeout().toSeconds());
        options.setAutomaticReconnect(props.isAutomaticReconnect());
        options.setAutomaticReconnectDelay(
                (int) props.getReconnectMinDelay().toSeconds(),
                (int) props.getReconnectMaxDelay().toSeconds());

        if (props.getSessionExpiryInterval() != null) {
            options.setSessionExpiryInterval(props.getSessionExpiryInterval().toSeconds());
        }
        if (props.getReceiveMaximum() != null) {
            options.setReceiveMaximum(props.getReceiveMaximum());
        }
        if (props.getMaximumPacketSize() != null) {
            options.setMaximumPacketSize(props.getMaximumPacketSize());
        }
        if (StringUtils.hasText(details.getUsername())) {
            options.setUserName(details.getUsername());
        }
        String password = details.getPassword();
        if (password != null) {
            options.setPassword(password.getBytes(StandardCharsets.UTF_8));
        }

        MqttProperties.Will will = props.getWill();
        if (StringUtils.hasText(will.getTopic())) {
            org.eclipse.paho.mqttv5.common.MqttMessage message =
                    new org.eclipse.paho.mqttv5.common.MqttMessage(
                            will.getPayload().getBytes(StandardCharsets.UTF_8));
            message.setQos(will.getQos());
            message.setRetained(will.isRetained());
            options.setWill(will.getTopic(), message);
        }

        customizers.orderedStream().forEach(customizer -> customizer.customize(options));
        return options;
    }

    private static MqttConnectionSettings buildSettings(MqttProperties props, MqttConnectionDetails details) {
        return MqttConnectionSettings.builder(details.getUrl())
                .connectionTimeout(props.getConnectionTimeout())
                .actionTimeout(props.getActionTimeout())
                .disconnectTimeout(props.getDisconnectTimeout())
                .connectRetryInterval(props.getConnectRetryInterval())
                .failFast(props.isFailFast())
                .build();
    }

    private static MqttClientPersistence createPersistence(MqttProperties.Persistence persistence) {
        if (persistence.getType() == MqttProperties.Persistence.Type.MEMORY) {
            return new MemoryPersistence();
        }
        String directory = persistence.getDirectory();
        return StringUtils.hasText(directory)
                ? new MqttDefaultFilePersistence(directory)
                : new MqttDefaultFilePersistence();
    }

    private static void warnIfTheSessionCannotOutliveARestart(MqttProperties properties, String clientId) {
        boolean persistentSession = !properties.isCleanStart()
                || (properties.getSessionExpiryInterval() != null && !properties.getSessionExpiryInterval().isZero());
        if (persistentSession && !StringUtils.hasText(properties.getClientId())) {
            log.warn("mqtt.client-id is not set, so this run connects as [{}], a random id. A session kept by "
                    + "mqtt.clean-start=false or mqtt.session-expiry-interval cannot be resumed after a restart "
                    + "and stays behind on the broker. Set mqtt.client-id to a stable, unique value.", clientId);
        }
    }

    private static String resolveClientId(MqttProperties properties) {
        if (StringUtils.hasText(properties.getClientId())) {
            return properties.getClientId();
        }
        return "spring-mqtt-" + UUID.randomUUID().toString().substring(0, 8);
    }

}
