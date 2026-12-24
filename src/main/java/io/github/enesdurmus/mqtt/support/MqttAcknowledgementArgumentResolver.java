package io.github.enesdurmus.mqtt.support;

import io.github.enesdurmus.mqtt.core.MqttAcknowledgement;
import io.github.enesdurmus.mqtt.core.MqttHeaders;

import org.springframework.core.MethodParameter;
import org.springframework.messaging.Message;
import org.springframework.messaging.handler.invocation.HandlerMethodArgumentResolver;

/**
 * Resolves {@link MqttAcknowledgement} parameters of listeners in manual acknowledgement mode.
 */
public class MqttAcknowledgementArgumentResolver implements HandlerMethodArgumentResolver {

    @Override
    public boolean supportsParameter(MethodParameter parameter) {
        return MqttAcknowledgement.class == parameter.getParameterType();
    }

    @Override
    public Object resolveArgument(MethodParameter parameter, Message<?> message) {
        Object acknowledgement = message.getHeaders().get(MqttHeaders.ACKNOWLEDGEMENT);
        if (acknowledgement == null) {
            throw new IllegalStateException("An MqttAcknowledgement parameter requires manual acknowledgement; "
                    + "set ackMode = \"manual\" on @MqttListener or mqtt.listener.ack-mode=manual: "
                    + parameter.getExecutable());
        }
        return acknowledgement;
    }
}
