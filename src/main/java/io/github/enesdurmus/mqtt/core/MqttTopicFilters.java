package io.github.enesdurmus.mqtt.core;

import org.eclipse.paho.mqttv5.common.util.MqttTopicValidator;
import org.springframework.util.Assert;

/**
 * Topic filter helpers, including MQTT 5 shared subscriptions.
 *
 * <p>A shared subscription filter has the form {@code $share/<group>/<filter>}. The broker
 * delivers each matching message to one subscriber of the group, but the PUBLISH carries the
 * plain topic, so routing must match against {@code <filter>}, not the whole string.
 */
public final class MqttTopicFilters {

    private static final String SHARE_PREFIX = "$share/";

    private MqttTopicFilters() {
    }

    /** @return {@code true} if {@code topicFilter} is a shared subscription ({@code $share/...}) */
    public static boolean isShared(String topicFilter) {
        return topicFilter.startsWith(SHARE_PREFIX);
    }

    /**
     * The part of {@code topicFilter} that published topics are matched against: the filter
     * itself, or {@code <filter>} for {@code $share/<group>/<filter>}.
     *
     * @throws IllegalArgumentException if {@code topicFilter} is not a valid topic filter
     */
    public static String matchingFilter(String topicFilter) {
        validate(topicFilter);
        if (!isShared(topicFilter)) {
            return topicFilter;
        }
        return topicFilter.substring(topicFilter.indexOf('/', SHARE_PREFIX.length()) + 1);
    }

    /**
     * Checks {@code topicFilter} against the MQTT 5 rules, including those for shared
     * subscriptions: a non-empty share name without {@code /}, {@code +} or {@code #}, followed by
     * a non-empty filter.
     *
     * @throws IllegalArgumentException if it is not a valid topic filter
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
