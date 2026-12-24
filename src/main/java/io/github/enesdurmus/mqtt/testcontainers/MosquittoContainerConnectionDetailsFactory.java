package io.github.enesdurmus.mqtt.testcontainers;

import io.github.enesdurmus.mqtt.autoconfigure.MqttConnectionDetails;

import org.springframework.boot.testcontainers.service.connection.ContainerConnectionDetailsFactory;
import org.springframework.boot.testcontainers.service.connection.ContainerConnectionSource;
import org.testcontainers.containers.Container;

/** Connects to a container of the {@code eclipse-mosquitto} image. */
class MosquittoContainerConnectionDetailsFactory extends ContainerConnectionDetailsFactory<Container<?>, MqttConnectionDetails> {

    private static final int MQTT_PORT = 1883;

    MosquittoContainerConnectionDetailsFactory() {
        super("eclipse-mosquitto");
    }

    @Override
    protected MqttConnectionDetails getContainerConnectionDetails(ContainerConnectionSource<Container<?>> source) {
        return new BrokerConnectionDetails(source);
    }

    private static final class BrokerConnectionDetails extends ContainerConnectionDetails<Container<?>>
            implements MqttConnectionDetails {

        private BrokerConnectionDetails(ContainerConnectionSource<Container<?>> source) {
            super(source);
        }

        @Override
        public String getUrl() {
            return "tcp://" + getContainer().getHost() + ":" + getContainer().getMappedPort(MQTT_PORT);
        }
    }
}
