package io.github.enesdurmus.mqtt.core;

import org.eclipse.paho.mqttv5.common.util.MqttTopicValidator;
import org.springframework.util.Assert;

/** Validates and inspects MQTT topic filters, including shared subscriptions. */
public final class MqttTopicFilters {

    private static final String SHARE_PREFIX = "$share/";

    private MqttTopicFilters() {
    }

    /** Whether the filter has the form {@code $share/<group>/<filter>}. */
    public static boolean isShared(String topicFilter) {
        return topicFilter.startsWith(SHARE_PREFIX);
    }

    /** Returns the filter without its {@code $share/<group>/} prefix, as matched against topics. */
    public static String matchingFilter(String topicFilter) {
        validate(topicFilter);
        if (!isShared(topicFilter)) {
            return topicFilter;
        }
        return topicFilter.substring(topicFilter.indexOf('/', SHARE_PREFIX.length()) + 1);
    }

    /**
     * Checks a topic filter.
     *
     * @throws IllegalArgumentException if the filter is invalid
     */
    public static void validate(String topicFilter) {
        Assert.hasText(topicFilter, "topicFilter must not be empty");
        String filter = topicFilter;
        if (isShared(topicFilter)) {
            int end = topicFilter.indexOf('/', SHARE_PREFIX.length());
            Assert.isTrue(end > SHARE_PREFIX.length(),
                    () -> "Shared subscription [" + topicFilter + "] must have the form $share/<group>/<filter>");
            String group = topicFilter.substring(SHARE_PREFIX.length(), end);
            Assert.isTrue(!group.contains("+") && !group.contains("#"),
                    () -> "Share name [" + group + "] in [" + topicFilter + "] must not contain wildcards");
            filter = topicFilter.substring(end + 1);
            Assert.hasText(filter, () -> "Shared subscription [" + topicFilter + "] has an empty topic filter");
        }
        try {
            MqttTopicValidator.validate(filter, true, false);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Invalid topic filter [" + topicFilter + "]: " + e.getMessage(), e);
        }
    }
}
