package io.github.enesdurmus.mqtt;

import io.github.enesdurmus.mqtt.annotation.MqttListener;
import io.github.enesdurmus.mqtt.autoconfigure.MqttAutoConfiguration;
import io.github.enesdurmus.mqtt.core.MqttConnection;
import io.github.enesdurmus.mqtt.core.MqttOperations;

import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.PortBinding;
import com.github.dockerjava.api.model.Ports;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.assertj.AssertableApplicationContext;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.hivemq.HiveMQContainer;
import org.testcontainers.utility.DockerImageName;

import java.io.IOException;
import java.net.ServerSocket;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@EnabledIf("io.github.enesdurmus.mqtt.MqttIntegrationIT#dockerAvailable")
class MqttConnectionRecoveryIT {

    private static final DockerImageName IMAGE = DockerImageName.parse("hivemq/hivemq-ce:2024.3");
    private static final Duration TIMEOUT = Duration.ofSeconds(60);

    private final int port = freePort();

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(MqttAutoConfiguration.class))
            .withUserConfiguration(ListenerConfiguration.class)
            .withPropertyValues(
                    "mqtt.url=tcp://" + DockerClientFactory.instance().dockerHostIpAddress() + ":" + port,
                    "mqtt.client-id=recovery-it",
                    "mqtt.connect-retry-interval=500ms",
                    "mqtt.reconnect-min-delay=1s",
                    "mqtt.reconnect-max-delay=2s",
                    "mqtt.clean-start=true");

    @Test
    void listenersSubscribeOnceABrokerThatWasDownAtStartupComesUp() {
        runner.run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(connection(context).isConnected()).isFalse();

            try (HiveMQContainer broker = broker()) {
                broker.start();

                await().atMost(TIMEOUT).until(() -> connection(context).isConnected());
                assertDelivered(context, "after-startup");
            }
        });
    }

    @Test
    void subscriptionsAreRestoredWhenTheBrokerComesBackWithoutTheSession() {
        HiveMQContainer first = broker();
        first.start();
        runner.run(context -> {
            try {
                await().atMost(TIMEOUT).until(() -> connection(context).isConnected());
                assertDelivered(context, "before-restart");
            } finally {
                first.stop();
            }
            await().atMost(TIMEOUT).until(() -> !connection(context).isConnected());

            try (HiveMQContainer second = broker()) {
                second.start();

                await().atMost(TIMEOUT).until(() -> connection(context).isConnected());
                assertDelivered(context, "after-restart");
            }
        });
    }

    @Test
    void messagesPublishedWhileTheApplicationIsDownArriveAfterARestart() {
        try (HiveMQContainer broker = broker()) {
            broker.start();
            ApplicationContextRunner durable = runner.withPropertyValues(
                    "mqtt.fail-fast=true",
                    "mqtt.clean-start=false",
                    "mqtt.session-expiry-interval=10m");
            durable.run(context -> assertDelivered(context, "before-restart"));

            new ApplicationContextRunner()
                    .withConfiguration(AutoConfigurations.of(MqttAutoConfiguration.class))
                    .withPropertyValues(
                            "mqtt.url=tcp://" + DockerClientFactory.instance().dockerHostIpAddress() + ":" + port,
                            "mqtt.fail-fast=true")
                    .run(context -> {
                        for (int i = 0; i < 20; i++) {
                            context.getBean(MqttOperations.class).publish("recovery/probe", "offline-" + i, 1);
                        }
                    });

            durable.run(context -> await().atMost(TIMEOUT).untilAsserted(() ->
                    assertThat(context.getBean(Received.class).payloads)
                            .contains(IntStream.range(0, 20).mapToObj(i -> "offline-" + i).toArray(String[]::new))));
        }
    }

    private static void assertDelivered(AssertableApplicationContext context, String payload) {
        Received received = context.getBean(Received.class);
        MqttOperations mqtt = context.getBean(MqttOperations.class);
        await().atMost(TIMEOUT).pollInterval(Duration.ofMillis(500)).ignoreExceptions().untilAsserted(() -> {
            mqtt.publish("recovery/probe", payload, 1);
            assertThat(received.payloads).contains(payload);
        });
    }

    private static MqttConnection connection(AssertableApplicationContext context) {
        return context.getBean(MqttConnection.class);
    }

    @SuppressWarnings("resource")
    private HiveMQContainer broker() {
        return new HiveMQContainer(IMAGE).withCreateContainerCmdModifier(cmd -> cmd.getHostConfig()
                .withPortBindings(new PortBinding(Ports.Binding.bindPort(port), new ExposedPort(1883))));
    }

    private static int freePort() {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    static final class Received {
        final List<String> payloads = new CopyOnWriteArrayList<>();
    }

    @Configuration(proxyBeanMethods = false)
    static class ListenerConfiguration {

        @Bean
        Received received() {
            return new Received();
        }

        @Bean
        ProbeListener probeListener(Received received) {
            return new ProbeListener(received);
        }
    }

    static class ProbeListener {

        private final Received received;

        ProbeListener(Received received) {
            this.received = received;
        }

        @MqttListener(topics = "recovery/probe", qos = 1)
        void onProbe(String payload) {
            received.payloads.add(payload);
        }
    }
}
