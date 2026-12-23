package io.github.enesdurmus.mqtt.support;

import org.jspecify.annotations.Nullable;
import org.springframework.messaging.converter.JacksonJsonMessageConverter;
import org.springframework.messaging.converter.MessageConverter;
import org.springframework.util.MimeTypeUtils;
import tools.jackson.databind.json.JsonMapper;

/**
 * Creates the Jackson 3 JSON converter the starter uses, configured for MQTT: payloads are
 * serialized to {@code byte[]}, and content-type matching is lenient because brokers and devices
 * routinely publish JSON without an MQTT 5 content-type property.
 *
 * <p>Isolates every reference to Jackson 3 in one class, so the rest of the starter loads without
 * Jackson on the classpath. Only call this when {@code tools.jackson.databind.json.JsonMapper} is
 * present.
 *
 * @see Jackson2MqttMessageConverterFactory
 */
public final class JacksonMqttMessageConverterFactory {

    private JacksonMqttMessageConverterFactory() {
    }

    /**
     * @param jsonMapper the mapper to use, or {@code null} to let the converter create its own
     */
    public static MessageConverter create(@Nullable JsonMapper jsonMapper) {
        JacksonJsonMessageConverter converter = jsonMapper != null
                ? new JacksonJsonMessageConverter(jsonMapper, MimeTypeUtils.APPLICATION_JSON)
                : new JacksonJsonMessageConverter(MimeTypeUtils.APPLICATION_JSON);
        converter.setSerializedPayloadClass(byte[].class);
        converter.setStrictContentTypeMatch(false);
        return converter;
    }
}
