package io.github.enesdurmus.mqtt.autoconfigure;

import org.springframework.boot.autoconfigure.condition.AnyNestedCondition;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;

/** Matches when a broker is configured, by property or by an {@link MqttConnectionDetails} bean. */
class OnBrokerCondition extends AnyNestedCondition {

    OnBrokerCondition() {
        super(ConfigurationPhase.REGISTER_BEAN);
    }

    @ConditionalOnProperty(prefix = "mqtt", name = "url")
    static class UrlProperty {
    }

    @ConditionalOnBean(MqttConnectionDetails.class)
    static class ConnectionDetailsBean {
    }
}
