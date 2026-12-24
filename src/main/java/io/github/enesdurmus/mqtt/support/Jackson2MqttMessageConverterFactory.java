package io.github.enesdurmus.mqtt.support;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.jspecify.annotations.Nullable;
import org.springframework.messaging.converter.MappingJackson2MessageConverter;
import org.springframework.messaging.converter.MessageConverter;
import org.springframework.util.MimeTypeUtils;

/**
 * Creates the Jackson 2 JSON converter, used only when Jackson 3 is absent.
 *
 * @deprecated in favour of {@link JacksonMqttMessageConverterFactory}
 */
@Deprecated(since = "3.0.0", forRemoval = true)
@SuppressWarnings("removal")
public final class Jackson2MqttMessageConverterFactory {

    private Jackson2MqttMessageConverterFactory() {
    }

    /** Creates a converter. A {@code null} mapper lets the converter create its own. */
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
