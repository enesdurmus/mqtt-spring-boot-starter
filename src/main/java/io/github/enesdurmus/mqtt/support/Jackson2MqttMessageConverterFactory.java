package io.github.enesdurmus.mqtt.support;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.jspecify.annotations.Nullable;
import org.springframework.messaging.converter.MappingJackson2MessageConverter;
import org.springframework.messaging.converter.MessageConverter;
import org.springframework.util.MimeTypeUtils;

@Deprecated(since = "3.0.0", forRemoval = true)
@SuppressWarnings("removal")
public final class Jackson2MqttMessageConverterFactory {

    private Jackson2MqttMessageConverterFactory() {
    }

    public static MessageConverter create(@Nullable ObjectMapper objectMapper) {
        MappingJackson2MessageConverter converter =
                new MappingJackson2MessageConverter(MimeTypeUtils.APPLICATION_JSON);
        if (objectMapper != null) {
            converter.setObjectMapper(objectMapper);
        }
        converter.setSerializedPayloadClass(byte[].class);
        converter.setStrictContentTypeMatch(false);
        return converter;
    }
}
