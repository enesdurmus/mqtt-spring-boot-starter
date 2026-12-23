package io.github.enesdurmus.mqtt.core;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

class MqttTopicFiltersTests {

    @ParameterizedTest
    @CsvSource({
            "devices/+/events,         devices/+/events",
            "#,                        #",
            "$share/workers/jobs/#,    jobs/#",
            "$share/g/a,               a",
            "$share/g/$SYS/broker,     $SYS/broker",
    })
    void matchingFilterStripsTheSharePrefix(String filter, String expected) {
        assertThat(MqttTopicFilters.matchingFilter(filter)).isEqualTo(expected);
    }

    @Test
    void recognisesSharedSubscriptions() {
        assertThat(MqttTopicFilters.isShared("$share/g/a")).isTrue();
        assertThat(MqttTopicFilters.isShared("share/g/a")).isFalse();
        assertThat(MqttTopicFilters.isShared("$SYS/broker")).isFalse();
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "",
            "a/#/b",
            "a+",
            "$share/",
            "$share//a",
            "$share/g",
            "$share/g/",
            "$share/g+/a",
            "$share/g#/a",
            "$share/g/a/#/b",
    })
    void rejectsInvalidFilters(String filter) {
        assertThatIllegalArgumentException().isThrownBy(() -> MqttTopicFilters.validate(filter));
    }
}
