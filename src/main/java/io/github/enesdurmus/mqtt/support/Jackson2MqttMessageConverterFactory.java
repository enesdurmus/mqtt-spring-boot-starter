package io.github.enesdurmus.mqtt.support;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.jspecify.annotations.Nullable;
import org.springframework.messaging.converter.MappingJackson2MessageConverter;
import org.springframework.messaging.converter.MessageConverter;
import org.springframework.util.MimeTypeUtils;

/**
 * Jackson 2 counterpart of {@link JacksonMqttMessageConverterFactory}, used by the
 * auto-configuration only when Jackson 2 is on the classpath and Jackson 3 is not.
 *
 * <p>Only call this when {@code com.fasterxml.jackson.databind.ObjectMapper} is present.
 *
 * @deprecated since 3.0.0 for removal, following Spring Framework's deprecation of its Jackson 2
 * support; use {@link JacksonMqttMessageConverterFactory} with Jackson 3
 */
@Deprecated(since = "3.0.0", forRemoval = true)
@SuppressWarnings("removal")
public final class Jackson2MqttMessageConverterFactory {

    private Jackson2MqttMessageConverterFactory() {
    }

    /**
     * @param objectMapper the mapper to use, or {@code null} to let the converter create its own
     */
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
