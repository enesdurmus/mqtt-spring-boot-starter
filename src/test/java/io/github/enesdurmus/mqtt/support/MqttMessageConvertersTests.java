package io.github.enesdurmus.mqtt.support;

import org.junit.jupiter.api.Test;
import org.springframework.messaging.Message;
import org.springframework.messaging.converter.ByteArrayMessageConverter;
import org.springframework.messaging.converter.JacksonJsonMessageConverter;
import org.springframework.messaging.converter.MappingJackson2MessageConverter;
import org.springframework.messaging.converter.MessageConverter;
import org.springframework.messaging.converter.StringMessageConverter;
import org.springframework.util.MimeTypeUtils;
import tools.jackson.databind.PropertyNamingStrategies;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class MqttMessageConvertersTests {

    record Reading(String deviceId, double value) {
    }

    @Test
    void defaultsAreByteArrayThenString() {
        assertThat(MqttMessageConverters.defaults())
                .hasExactlyElementsOfTypes(ByteArrayMessageConverter.class, StringMessageConverter.class);
    }

    @Test
    void defaultsAreMutableSoCallersCanAppendTheirOwn() {
        List<MessageConverter> converters = MqttMessageConverters.defaults();
        converters.add(JacksonMqttMessageConverterFactory.create(null));

        assertThat(converters).hasSize(3);
        assertThat(MqttMessageConverters.defaults()).hasSize(2);
    }

    @Test
    void theJsonConverterSerializesToBytesAndDoesNotRequireAContentType() {
        JacksonJsonMessageConverter converter =
                (JacksonJsonMessageConverter) JacksonMqttMessageConverterFactory.create(null);

        assertThat(converter.getSerializedPayloadClass()).isEqualTo(byte[].class);
        assertThat(converter.isStrictContentTypeMatch()).isFalse();
        assertThat(converter.getSupportedMimeTypes()).containsExactly(MimeTypeUtils.APPLICATION_JSON);
    }

    @Test
    void aSuppliedJsonMapperIsUsed() {
        JsonMapper mapper = JsonMapper.builder()
                .propertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE)
                .build();
        MessageConverter converter = JacksonMqttMessageConverterFactory.create(mapper);

        Message<?> message = converter.toMessage(new Reading("d-1", 2.5), null);

        assertThat(message).isNotNull();
        assertThat(new String((byte[]) message.getPayload(), StandardCharsets.UTF_8))
                .contains("\"device_id\":\"d-1\"");
    }

    @Test
    @SuppressWarnings("removal")
    void theJackson2ConverterIsConfiguredTheSameWay() {
        com.fasterxml.jackson.databind.ObjectMapper mapper = new com.fasterxml.jackson.databind.ObjectMapper();
        MappingJackson2MessageConverter converter =
                (MappingJackson2MessageConverter) Jackson2MqttMessageConverterFactory.create(mapper);

        assertThat(converter.getObjectMapper()).isSameAs(mapper);
        assertThat(converter.getSerializedPayloadClass()).isEqualTo(byte[].class);
        assertThat(converter.isStrictContentTypeMatch()).isFalse();
        assertThat(converter.getSupportedMimeTypes()).containsExactly(MimeTypeUtils.APPLICATION_JSON);
    }
}
