package io.github.enesdurmus.mqtt;

import io.github.enesdurmus.mqtt.core.MqttOperations;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Configuration;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import static org.assertj.core.api.Assertions.assertThatNoException;

@Testcontainers
@EnabledIf("io.github.enesdurmus.mqtt.MqttIntegrationIT#dockerAvailable")
@SpringBootTest(classes = MosquittoServiceConnectionIT.TestApplication.class, properties = "mqtt.fail-fast=true")
class MosquittoServiceConnectionIT {

    @Container
    @ServiceConnection
    static final GenericContainer<?> BROKER = new GenericContainer<>("eclipse-mosquitto:2")
            .withCommand("mosquitto", "-c", "/mosquitto-no-auth.conf")
            .withExposedPorts(1883);

    @Autowired
    MqttOperations mqtt;

    @Test
    void connectsToTheContainer() {
        assertThatNoException().isThrownBy(() -> mqtt.publish("greetings", "hello", 1));
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    static class TestApplication {
    }
}
