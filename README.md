# MQTT Spring Boot Starter

[![CI](https://github.com/enesdurmus/mqtt-spring-boot-starter/actions/workflows/ci.yml/badge.svg)](https://github.com/enesdurmus/mqtt-spring-boot-starter/actions/workflows/ci.yml)
[![Maven Central](https://img.shields.io/maven-central/v/io.github.enesdurmus/mqtt-spring-boot-starter.svg)](https://central.sonatype.com/artifact/io.github.enesdurmus/mqtt-spring-boot-starter)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](LICENSE)

MQTT 5 for Spring Boot. Listen with an annotation, publish with a template. Spring messaging takes
care of argument binding, JSON conversion and validation.

```java
@MqttListener(topics = "sensors/+/temperature", qos = 1)
void onReading(@Topic String topic, @Payload Reading reading) {
    log.info("{} reported {}", topic, reading.value());
}
```

## Features

- `@MqttListener` methods with `@Payload`, `@Header`, `@Topic` and `@Valid` binding
- `MqttTemplate` for publishing, with MQTT 5 properties (response topic, correlation data, user
  properties) as message headers
- Request/reply with `@SendTo` and `sendAndReceive`
- Acknowledgement after processing, on receipt or manually
- Wildcard and shared subscriptions, and control over retained-message replay
- Starts without a broker, reconnects and restores subscriptions on its own, and holds back
  deliveries when listeners fall behind
- Micrometer observations with trace propagation, message interceptors and an Actuator health
  indicator
- Testcontainers `@ServiceConnection`, GraalVM native image support and configuration metadata for
  the IDE

## Getting started

```xml
<dependency>
    <groupId>io.github.enesdurmus</groupId>
    <artifactId>mqtt-spring-boot-starter</artifactId>
    <version>3.1.0</version>
</dependency>
```

```yaml
mqtt:
  url: tcp://localhost:1883
```

```java
@Service
class Alerts {

    private final MqttOperations mqtt;

    Alerts(MqttOperations mqtt) {
        this.mqtt = mqtt;
    }

    void raise(Alert alert) {
        mqtt.publish("alerts", alert, 1);
    }

    @MqttListener(topics = "alerts", qos = 1)
    void onAlert(@Payload Alert alert) {
    }
}
```

## Compatibility

| Starter | Spring Boot | Java | Status |
|---|---|---|---|
| 3.x | 4.x | 17+ | Current |
| 2.0.x | 3.x | 17+ | Bug and security fixes on [`2.x`](https://github.com/enesdurmus/mqtt-spring-boot-starter/tree/2.x) |
| 1.x | — | — | End of life |

Any MQTT 5 broker works, for example Mosquitto, HiveMQ, EMQX, VerneMQ or AWS IoT Core.

## Documentation

The [reference guide](docs/reference.md) covers configuration, listeners, publishing, retained
messages, error handling, the connection lifecycle, delivery guarantees and migration. Changes
are listed in the [changelog](CHANGELOG.md).

## Contributing

Issues and pull requests are welcome. See [CONTRIBUTING.md](CONTRIBUTING.md) for how to build and
test. Report vulnerabilities privately, as described in [SECURITY.md](SECURITY.md).

## License

[Apache License 2.0](LICENSE)
