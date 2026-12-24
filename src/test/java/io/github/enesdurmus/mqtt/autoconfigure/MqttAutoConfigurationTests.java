package io.github.enesdurmus.mqtt.autoconfigure;

import io.github.enesdurmus.mqtt.core.MqttConnection;
import io.github.enesdurmus.mqtt.core.MqttConnectionListener;
import io.github.enesdurmus.mqtt.core.MqttConnectionOptionsCustomizer;
import io.github.enesdurmus.mqtt.core.MqttOperations;
import io.github.enesdurmus.mqtt.listener.MqttListenerContainerFactory;
import io.github.enesdurmus.mqtt.listener.MqttListenerEndpointRegistry;
import io.github.enesdurmus.mqtt.listener.MqttListenerErrorHandler;

import org.eclipse.paho.mqttv5.client.MqttConnectionOptions;
import io.micrometer.observation.ObservationRegistry;
import io.micrometer.observation.tck.TestObservationRegistry;
import io.micrometer.observation.tck.TestObservationRegistryAssert;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.jackson.autoconfigure.JacksonAutoConfiguration;
import org.springframework.boot.test.context.FilteredClassLoader;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.boot.jackson2.autoconfigure.Jackson2AutoConfiguration;
import org.springframework.messaging.converter.CompositeMessageConverter;
import org.springframework.messaging.converter.JacksonJsonMessageConverter;
import org.springframework.messaging.converter.MappingJackson2MessageConverter;
import org.springframework.messaging.converter.MessageConverter;
import org.springframework.boot.autoconfigure.task.TaskExecutionAutoConfiguration;
import org.springframework.boot.autoconfigure.task.TaskSchedulingAutoConfiguration;
import org.springframework.core.task.SyncTaskExecutor;
import org.springframework.core.task.TaskExecutor;
import org.springframework.scheduling.TaskScheduler;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;
import org.springframework.test.util.ReflectionTestUtils;
import io.github.enesdurmus.mqtt.core.MqttBeanNames;
import io.github.enesdurmus.mqtt.listener.DefaultMqttListenerContainerFactory;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.Executor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MqttAutoConfigurationTests {

    /** Port 1 is never bound, so these tests never touch a broker that happens to run locally. */
    private static final String UNREACHABLE_BROKER = "mqtt.url=tcp://localhost:1";

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(JacksonAutoConfiguration.class, MqttAutoConfiguration.class));

    @Test
    void backsOffEntirelyWithoutABrokerUrl() {
        runner.run(context -> assertThat(context)
                .doesNotHaveBean(MqttConnection.class)
                .doesNotHaveBean(MqttOperations.class)
                .doesNotHaveBean(MqttListenerEndpointRegistry.class));
    }

    @Test
    void connectionDetailsReplaceTheConnectionProperties() {
        MqttConnectionDetails details = () -> "tcp://localhost:2";
        runner.withBean(MqttConnectionDetails.class, () -> details)
                .run(context -> assertThat(context).hasNotFailed()
                        .hasSingleBean(MqttConnectionDetails.class)
                        .hasSingleBean(MqttConnection.class));
    }

    @Test
    void observesOnlyWhenEnabled() {
        TestObservationRegistry registry = TestObservationRegistry.create();
        ApplicationContextRunner observed = runner.withPropertyValues(UNREACHABLE_BROKER)
                .withBean(ObservationRegistry.class, () -> registry);

        observed.run(context -> assertThatThrownBy(() -> context.getBean(MqttOperations.class).publish("t", "x")));
        TestObservationRegistryAssert.assertThat(registry).doesNotHaveAnyObservation();

        observed.withPropertyValues("mqtt.observation.enabled=true").run(context ->
                assertThatThrownBy(() -> context.getBean(MqttOperations.class).publish("t", "x")));
        TestObservationRegistryAssert.assertThat(registry).hasNumberOfObservationsWithNameEqualTo("mqtt.publish", 1);
    }

    @Test
    void registersTheInfrastructureWhenAUrlIsPresent() {
        runner.withPropertyValues(UNREACHABLE_BROKER).run(context -> assertThat(context)
                .hasSingleBean(MqttConnection.class)
                .hasSingleBean(MqttOperations.class)
                .hasSingleBean(MqttListenerEndpointRegistry.class)
                .hasSingleBean(MqttListenerContainerFactory.class)
                .hasSingleBean(MqttListenerErrorHandler.class));
    }

    @Test
    void doesNotDefineAnObjectMapperBeanOfItsOwn() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(MqttAutoConfiguration.class))
                .withPropertyValues(UNREACHABLE_BROKER)
                .run(context -> assertThat(context).doesNotHaveBean("objectMapper"));
    }

    @Test
    void startsWithoutJacksonOnTheClasspath() {
        runner.withPropertyValues(UNREACHABLE_BROKER)
                .withClassLoader(new FilteredClassLoader("tools.jackson.databind", "com.fasterxml.jackson.databind"))
                .run(context -> {
                    assertThat(context).hasNotFailed().hasBean("mqttMessageConverter");
                    MessageConverter converter = context.getBean("mqttMessageConverter", MessageConverter.class);
                    assertThat(converter.toMessage("plain", null)).isNotNull();
                    assertThat(converters(converter)).hasSize(2);
                });
    }

    @Test
    void usesJackson3WhenPresent() {
        runner.withPropertyValues(UNREACHABLE_BROKER)
                .run(context -> assertThat(converters(context.getBean("mqttMessageConverter", MessageConverter.class)))
                        .last().isInstanceOf(JacksonJsonMessageConverter.class));
    }

    @Test
    @SuppressWarnings("removal")
    void fallsBackToJackson2WhenItIsTheOnlyJackson() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(Jackson2AutoConfiguration.class, MqttAutoConfiguration.class))
                .withPropertyValues(UNREACHABLE_BROKER)
                .withClassLoader(new FilteredClassLoader("tools.jackson.databind"))
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    List<MessageConverter> converters =
                            converters(context.getBean("mqttMessageConverter", MessageConverter.class));
                    assertThat(converters).last().isInstanceOf(MappingJackson2MessageConverter.class);
                    assertThat(((MappingJackson2MessageConverter) converters.get(converters.size() - 1)).getObjectMapper())
                            .isSameAs(context.getBean(com.fasterxml.jackson.databind.ObjectMapper.class));
                });
    }

    private static List<MessageConverter> converters(MessageConverter converter) {
        assertThat(converter).isInstanceOf(CompositeMessageConverter.class);
        return ((CompositeMessageConverter) converter).getConverters();
    }

    @Test
    void leavesSpringBootsTaskExecutorAndSchedulerInPlace() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(TaskExecutionAutoConfiguration.class,
                        TaskSchedulingAutoConfiguration.class, MqttAutoConfiguration.class))
                .withUserConfiguration(SchedulingConfiguration.class)
                .withPropertyValues(UNREACHABLE_BROKER)
                .run(context -> {
                    assertThat(context).hasNotFailed()
                            .hasBean("applicationTaskExecutor")
                            .hasBean("taskScheduler")
                            .doesNotHaveBean(MqttBeanNames.LISTENER_TASK_EXECUTOR)
                            .doesNotHaveBean(MqttBeanNames.TASK_SCHEDULER);
                    assertThat(context.getBeansOfType(Executor.class))
                            .containsOnlyKeys("applicationTaskExecutor", "taskScheduler");
                    assertThat(context.getBean(DefaultMqttListenerContainerFactory.class).getTaskExecutor())
                            .isNotSameAs(context.getBean("applicationTaskExecutor"));
                    assertThat(ReflectionTestUtils.getField(context.getBean(MqttConnection.class), "scheduler"))
                            .isNotSameAs(context.getBean("taskScheduler"));
                });
    }

    @Test
    void aListenerTaskExecutorBeanReplacesTheInternalPool() {
        runner.withPropertyValues(UNREACHABLE_BROKER)
                .withBean(MqttBeanNames.LISTENER_TASK_EXECUTOR, TaskExecutor.class, SyncTaskExecutor::new)
                .run(context -> assertThat(context.getBean(DefaultMqttListenerContainerFactory.class).getTaskExecutor())
                        .isSameAs(context.getBean(MqttBeanNames.LISTENER_TASK_EXECUTOR)));
    }

    @Test
    void aTaskSchedulerBeanNamedForMqttIsUsedForConnectAttempts() {
        runner.withPropertyValues(UNREACHABLE_BROKER)
                .withBean(MqttBeanNames.TASK_SCHEDULER, TaskScheduler.class, () -> {
                    ThreadPoolTaskScheduler scheduler = new ThreadPoolTaskScheduler();
                    scheduler.initialize();
                    return scheduler;
                })
                .run(context -> assertThat(ReflectionTestUtils.getField(context.getBean(MqttConnection.class), "scheduler"))
                        .isSameAs(context.getBean(MqttBeanNames.TASK_SCHEDULER)));
    }

    @Test
    void aCustomContainerFactoryReplacesTheDefault() {
        MqttListenerContainerFactory custom = endpoint -> {
            throw new UnsupportedOperationException();
        };
        runner.withPropertyValues(UNREACHABLE_BROKER)
                .withBean(MqttListenerContainerFactory.class, () -> custom)
                .run(context -> assertThat(context).hasNotFailed()
                        .hasSingleBean(MqttListenerContainerFactory.class)
                        .doesNotHaveBean(DefaultMqttListenerContainerFactory.class));
    }

    @Configuration(proxyBeanMethods = false)
    @EnableScheduling
    static class SchedulingConfiguration {
    }

    @Test
    void startsWithListenersWhileTheBrokerIsUnreachable() {
        runner.withPropertyValues(UNREACHABLE_BROKER)
                .withUserConfiguration(ListenerConfiguration.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(MqttListenerEndpointRegistry.class).getListenerContainers())
                            .singleElement()
                            .satisfies(container -> assertThat(container.isRunning()).isTrue());
                });
    }

    @Test
    void failFastRefusesToStartWhileTheBrokerIsUnreachable() {
        runner.withPropertyValues(UNREACHABLE_BROKER, "mqtt.fail-fast=true")
                .withUserConfiguration(ListenerConfiguration.class)
                .run(context -> assertThat(context).hasFailed()
                        .getFailure().rootCause().isInstanceOf(java.net.ConnectException.class));
    }

    @Configuration(proxyBeanMethods = false)
    static class ListenerConfiguration {

        @Bean
        Object deviceListener() {
            return new Object() {
                @io.github.enesdurmus.mqtt.annotation.MqttListener(topics = "devices/+/events")
                void onEvent(String payload) {
                }
            };
        }
    }

    @Test
    void startsWithoutHealthSupportOnTheClasspath() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                        JacksonAutoConfiguration.class, MqttAutoConfiguration.class,
                        MqttHealthAutoConfiguration.class))
                .withPropertyValues(UNREACHABLE_BROKER)
                .withClassLoader(new FilteredClassLoader("org.springframework.boot.health"))
                .run(context -> assertThat(context)
                        .hasNotFailed()
                        .hasSingleBean(MqttConnection.class)
                        .doesNotHaveBean("mqttHealthIndicator"));
    }

    @Test
    void contributesAHealthIndicatorWhenHealthSupportIsPresent() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                        JacksonAutoConfiguration.class, MqttAutoConfiguration.class,
                        MqttHealthAutoConfiguration.class))
                .withPropertyValues(UNREACHABLE_BROKER)
                .run(context -> {
                    assertThat(context).hasSingleBean(MqttHealthIndicator.class);
                    assertThat(context.getBean(MqttHealthIndicator.class).health().getStatus().getCode())
                            .isEqualTo("DOWN");
                });
    }

    @Test
    void connectionIsNotEstablishedDuringContextRefresh() {
        runner.withPropertyValues(UNREACHABLE_BROKER, "spring.main.lazy-initialization=false")
                .run(context -> assertThat(context).hasNotFailed());
    }

    @Test
    void willIsAppliedToTheConnectionOptions() {
        runner.withPropertyValues(
                        UNREACHABLE_BROKER,
                        "mqtt.will.topic=status/app",
                        "mqtt.will.payload=offline",
                        "mqtt.will.qos=1",
                        "mqtt.will.retained=true")
                .withUserConfiguration(CapturingCustomizerConfiguration.class)
                .run(context -> {
                    context.getBean(MqttConnection.class);
                    MqttConnectionOptions options = context.getBean(CapturingCustomizer.class).captured;
                    assertThat(options.getWillDestination()).isEqualTo("status/app");
                    assertThat(options.getWillMessage().getQos()).isEqualTo(1);
                    assertThat(options.getWillMessage().isRetained()).isTrue();
                    assertThat(options.getWillMessage().getPayload())
                            .isEqualTo("offline".getBytes(StandardCharsets.UTF_8));
                });
    }

    @Test
    void connectionPropertiesReachPaho() {
        runner.withPropertyValues(
                        UNREACHABLE_BROKER,
                        "mqtt.username=user",
                        "mqtt.password=secret",
                        "mqtt.clean-start=false",
                        "mqtt.session-expiry-interval=1h",
                        "mqtt.keep-alive-interval=45s",
                        "mqtt.receive-maximum=50")
                .withUserConfiguration(CapturingCustomizerConfiguration.class)
                .run(context -> {
                    context.getBean(MqttConnection.class);
                    MqttConnectionOptions options = context.getBean(CapturingCustomizer.class).captured;
                    assertThat(options.getUserName()).isEqualTo("user");
                    assertThat(options.getPassword()).isEqualTo("secret".getBytes(StandardCharsets.UTF_8));
                    assertThat(options.isCleanStart()).isFalse();
                    assertThat(options.getSessionExpiryInterval()).isEqualTo(3600L);
                    assertThat(options.getKeepAliveInterval()).isEqualTo(45);
                    assertThat(options.getReceiveMaximum()).isEqualTo(50);
                });
    }

    @Test
    void rejectsAnInvalidListenerPoolConfiguration() {
        runner.withPropertyValues(
                        UNREACHABLE_BROKER,
                        "mqtt.listener.concurrency=4",
                        "mqtt.listener.max-concurrency=2")
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure())
                            .hasRootCauseMessage("Invalid MQTT configuration: "
                                    + "mqtt.listener.max-concurrency must not be smaller "
                                    + "than mqtt.listener.concurrency");
                });
    }

    @Test
    void rejectsANonPositiveTimeout() {
        runner.withPropertyValues(UNREACHABLE_BROKER, "mqtt.action-timeout=0s")
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure())
                            .hasRootCauseMessage("Invalid MQTT configuration: "
                                    + "mqtt.action-timeout must be positive");
                });
    }

    @Test
    void userSuppliedBeansReplaceTheDefaults() {
        runner.withPropertyValues(UNREACHABLE_BROKER)
                .withUserConfiguration(CustomErrorHandlerConfiguration.class)
                .run(context -> assertThat(context.getBean(MqttListenerErrorHandler.class))
                        .isSameAs(context.getBean("myErrorHandler")));
    }

    @Test
    void connectionListenerBeansAreAttachedToTheConnection() {
        runner.withPropertyValues(UNREACHABLE_BROKER)
                .withUserConfiguration(ConnectionListenerConfiguration.class)
                .run(context -> {
                    MqttConnection connection = context.getBean(MqttConnection.class);
                    MqttConnectionListener listener = context.getBean("recordingListener", MqttConnectionListener.class);

                    // Already attached, so a second attempt is a no-op and removal is enough to detach.
                    connection.addListener(listener);
                    assertThat(connection.removeListener(listener)).isTrue();
                    assertThat(connection.removeListener(listener)).isFalse();
                });
    }

    @Configuration(proxyBeanMethods = false)
    static class ConnectionListenerConfiguration {

        @Bean
        MqttConnectionListener recordingListener() {
            return new MqttConnectionListener() {
            };
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class CapturingCustomizerConfiguration {

        @Bean
        CapturingCustomizer capturingCustomizer() {
            return new CapturingCustomizer();
        }
    }

    static class CapturingCustomizer implements MqttConnectionOptionsCustomizer {

        private MqttConnectionOptions captured;

        @Override
        public void customize(MqttConnectionOptions options) {
            this.captured = options;
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class CustomErrorHandlerConfiguration {

        @Bean
        MqttListenerErrorHandler myErrorHandler() {
            return (message, exception) -> {
            };
        }
    }

    private static java.util.concurrent.RejectedExecutionHandler listenerRejectionHandler(
            org.springframework.context.ApplicationContext context) {
        return ((ThreadPoolTaskExecutor) context.getBean(DefaultMqttListenerContainerFactory.class).getTaskExecutor())
                .getThreadPoolExecutor().getRejectedExecutionHandler();
    }

    @Test
    void aSaturatedListenerPoolHoldsBackDeliveriesByDefault() {
        runner.withPropertyValues(UNREACHABLE_BROKER)
                .run(context -> assertThat(listenerRejectionHandler(context))
                        .isInstanceOf(BlockingRejectedExecutionHandler.class));
    }

    @Test
    void aSaturatedListenerPoolCanDropMessagesInstead() {
        runner.withPropertyValues(UNREACHABLE_BROKER, "mqtt.listener.overflow=drop")
                .run(context -> assertThat(listenerRejectionHandler(context))
                        .isInstanceOf(java.util.concurrent.ThreadPoolExecutor.AbortPolicy.class));
    }

    private static Object clientPersistence(org.springframework.context.ApplicationContext context) {
        Object client = ReflectionTestUtils.getField(context.getBean(MqttConnection.class), "client");
        return ReflectionTestUtils.getField(client, "persistence");
    }

    @Test
    void inFlightMessagesAreKeptInMemoryByDefault() {
        runner.withPropertyValues(UNREACHABLE_BROKER)
                .run(context -> assertThat(clientPersistence(context))
                        .isInstanceOf(org.eclipse.paho.mqttv5.client.persist.MemoryPersistence.class));
    }

    @Test
    void filePersistenceUsesTheConfiguredDirectory(@org.junit.jupiter.api.io.TempDir java.nio.file.Path directory) {
        runner.withPropertyValues(UNREACHABLE_BROKER, "mqtt.client-id=orders",
                        "mqtt.persistence.type=file", "mqtt.persistence.directory=" + directory)
                .run(context -> assertThat(clientPersistence(context))
                        .isInstanceOf(org.eclipse.paho.mqttv5.client.persist.MqttDefaultFilePersistence.class)
                        .extracting("dataDir").isEqualTo(directory.toFile()));
    }

    @Test
    void aClientPersistenceBeanIsUsedAsIs() {
        org.eclipse.paho.mqttv5.client.MqttClientPersistence persistence =
                new org.eclipse.paho.mqttv5.client.persist.MemoryPersistence();
        runner.withPropertyValues(UNREACHABLE_BROKER, "mqtt.persistence.type=file")
                .withBean(org.eclipse.paho.mqttv5.client.MqttClientPersistence.class, () -> persistence)
                .run(context -> assertThat(clientPersistence(context)).isSameAs(persistence));
    }

    @Test
    @org.junit.jupiter.api.extension.ExtendWith(org.springframework.boot.test.system.OutputCaptureExtension.class)
    void warnsWhenAPersistentSessionUsesARandomClientId(org.springframework.boot.test.system.CapturedOutput output) {
        runner.withPropertyValues(UNREACHABLE_BROKER, "mqtt.clean-start=false")
                .run(context -> assertThat(output).contains("mqtt.client-id is not set"));
    }

    @Test
    @org.junit.jupiter.api.extension.ExtendWith(org.springframework.boot.test.system.OutputCaptureExtension.class)
    void staysQuietWithAStableClientIdOrACleanSession(org.springframework.boot.test.system.CapturedOutput output) {
        runner.withPropertyValues(UNREACHABLE_BROKER, "mqtt.clean-start=false", "mqtt.client-id=orders")
                .run(context -> assertThat(context).hasNotFailed());
        runner.withPropertyValues(UNREACHABLE_BROKER)
                .run(context -> assertThat(context).hasNotFailed());

        assertThat(output).doesNotContain("mqtt.client-id is not set");
    }
}
