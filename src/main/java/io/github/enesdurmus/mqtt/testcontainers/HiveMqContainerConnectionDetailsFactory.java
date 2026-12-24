package io.github.enesdurmus.mqtt.testcontainers;

import io.github.enesdurmus.mqtt.autoconfigure.MqttConnectionDetails;

import org.springframework.boot.testcontainers.service.connection.ContainerConnectionDetailsFactory;
import org.springframework.boot.testcontainers.service.connection.ContainerConnectionSource;
import org.testcontainers.hivemq.HiveMQContainer;

/** Connects to a {@link HiveMQContainer}. */
class HiveMqContainerConnectionDetailsFactory extends ContainerConnectionDetailsFactory<HiveMQContainer, MqttConnectionDetails> {

    @Override
    protected MqttConnectionDetails getContainerConnectionDetails(ContainerConnectionSource<HiveMQContainer> source) {
        return new BrokerConnectionDetails(source);
    }

    private static final class BrokerConnectionDetails extends ContainerConnectionDetails<HiveMQContainer>
            implements MqttConnectionDetails {

        private BrokerConnectionDetails(ContainerConnectionSource<HiveMQContainer> source) {
            super(source);
        }

        @Override
        public String getUrl() {
            return "tcp://" + getContainer().getHost() + ":" + getContainer().getMqttPort();
        }
    }
}
