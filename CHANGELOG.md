# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project adheres to
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [3.1.0] - 2026-12-24

### Added

- `concurrency` on `@MqttListener` and `SimpleMqttListenerEndpoint` gives a listener threads of its
  own, and `containerFactory` selects the container factory for a listener (#54).
- `@SendTo` publishes a listener's return value to the response topic of the request, and
  `MqttOperations.sendAndReceive` sends a request and waits for its reply (#53).
- `mqtt.observation.enabled` records Micrometer observations for publishing and listeners, and
  propagates the trace context through MQTT 5 user properties (#55).
- `MqttMessageInterceptor` beans run around every listener (#55).
- `@ServiceConnection` support for HiveMQ and Mosquitto containers, based on the new
  `MqttConnectionDetails` (#55).

### Fixed

- With `mqtt.fail-fast=true`, every subscription is active once the application has started. Messages
  published right after startup could be missed (#83).

## [3.0.0] - 2026-12-24

The first release for Spring Boot 4. This section lists the changes since 3.0.0-RC1; coming from
2.x, read the RC1 section below too, and
[Migrating from 2.x](docs/reference.md#migrating-from-2x).

### Added

- Acknowledgement modes for QoS 1 messages: `after-processing`, `on-receipt` and `manual`, set with
  `ackMode` on `@MqttListener` or `mqtt.listener.ack-mode` (#52). Manual listeners take an
  `MqttAcknowledgement` parameter.

### Changed

- QoS 1 messages are acknowledged after processing by default, so a persistent session redelivers
  messages interrupted by a crash. They used to be acknowledged on arrival.
- Shutdown waits for QoS 1 messages in progress before it closes the connection.

### Fixed

- Restarting an application with a persistent session no longer loses the messages published in the
  meantime. Shutdown used to unsubscribe from every topic, and queued messages could arrive before
  the listeners were registered (#70).

## [3.0.0-RC1] - 2026-12-24

Targets Spring Boot 4. Spring Boot 3.x users stay on 2.0.x, maintained on the `2.x` branch.
See [Migrating from 2.x](docs/reference.md#migrating-from-2x).

### Added

- `mqtt.persistence.type=file` and `mqtt.persistence.directory` keep in-flight QoS 1/2 messages on
  disk. An `MqttClientPersistence` bean replaces the persistence entirely (#23).
- A warning at startup when `mqtt.clean-start=false` or `mqtt.session-expiry-interval` is set
  without `mqtt.client-id`. The random id makes the session impossible to resume and leaves it
  behind on the broker (#24).

### Changed

- **Spring Boot 4 and Spring Framework 7** are the new baseline.
- `MqttConnectionListener`s are notified on a dedicated thread instead of Paho's callback thread.
- `MqttConnection.getConnectionEpoch()` identifies the current broker connection.
- `MqttConnection.isConnected()` turns true once the broker's CONNACK has been processed, not
  merely once the socket is up. `MqttConnection.isSubscriptionIdentifiersAvailable()` reports what
  the broker announced.
- The default `MqttListenerContainerFactory` is now the public `DefaultMqttListenerContainerFactory`,
  which owns the listener thread pool.
- **Jackson 3** is the default JSON library; the converter picks up the application's `JsonMapper`.
  `JacksonMqttMessageConverterFactory.create(...)` now takes a `JsonMapper`.
- The health contribution uses Spring Boot 4's `spring-boot-health` module.

- Nullability is now checked at build time with NullAway, and the annotations say what the code
  does. These now return `@Nullable`, which Kotlin callers will see:
  - `MqttMessageHeaderAccessor.getReceivedTopic()`
  - `MqttListenerEndpoint.getErrorHandler()`
  - `MqttListenerEndpointRegistrar.getRegistry()` and `getContainerFactory()`
  - the `MqttProperties` getters for settings without a default

### Deprecated

- `Jackson2MqttMessageConverterFactory`, the Jackson 2 converter, used only when Jackson 3 is absent.
  Deprecated for removal, following Spring Framework.

### Fixed

- A saturated listener pool no longer drops messages silently (#19). By default the client now
  waits for a free listener thread, which applies back-pressure through the broker's
  `receive-maximum`. `mqtt.listener.overflow=drop` keeps dropping, and reports each dropped message
  to the listener's error handler as an `MqttListenerOverflowException` with the listener id and
  topic. Executors supplied as `mqttListenerTaskExecutor` that reject a task are reported the same
  way.
- Repeated MQTT 5 user property keys are no longer collapsed (#22). Inbound messages carry every
  property, in order, in the new `mqtt_userPropertyList` header (`List<MqttUserProperty>`). Outbound
  messages send that list, so a key can be repeated. It takes precedence over
  `mqtt_userProperties`. The map header now keeps the first value of a repeated key instead of the
  last, and preserves the broker's order.
- Overlapping topic filters no longer receive the same message twice when the broker sends one
  copy per matching subscription. Subscriptions carry MQTT 5 subscription identifiers whenever
  the broker supports them, and messages are routed by those identifiers (#18).
- The starter no longer declares `mqttListenerTaskExecutor` and `mqttTaskScheduler` beans, which
  made Spring Boot back off `applicationTaskExecutor` and `taskScheduler` and ran the
  application's `@Async` and `@Scheduled` work on MQTT threads (#15). Declaring a bean under
  either name still replaces the internal one.
- Shared subscriptions (`$share/<group>/<filter>`) now reach their listeners. Messages arrive under
  the plain topic and were matched against the whole `$share/...` string, so they were dropped
  (#16).
- Topic filters are validated when a listener is registered, including the shared subscription
  syntax and the MQTT 5 ban on `noLocal` for shared subscriptions, instead of failing at the broker.
- An unreachable broker no longer fails startup when `@MqttListener`s are present and
  `mqtt.fail-fast` is `false` (#14). Subscriptions made while disconnected are applied as soon as
  the client connects, including when the first connect only succeeds on a retry.
- Subscriptions are restored after a reconnect without blocking Paho's callback thread, which
  could stall the restore until `mqtt.action-timeout` and leave listeners unsubscribed (#17).
- Startup no longer blocks for up to `mqtt.connection-timeout` when the broker is unreachable and
  `mqtt.fail-fast` is `false`; the connection is established in the background (#20).
- Connect failures reported more than once no longer start parallel retry chains (#21).
- Configuration and auto-configuration metadata are generated on JDK 23+, which no longer runs
  annotation processors found on the classpath implicitly.
- Closing the application while a connect attempt is in progress no longer leaves the client open
  and the `file` persistence directory locked (#66).

## [2.0.1] - 2026-12-23

Bug fixes from 3.0, backported to the Spring Boot 3 line. See the
[2.x changelog](https://github.com/enesdurmus/mqtt-spring-boot-starter/blob/2.x/CHANGELOG.md#201---2026-12-23).

## [2.0.0] - 2026-08-15

Complete rewrite on MQTT 5 (Paho `mqttv5`) and `spring-messaging`. This is a breaking release;
see [Migrating from 1.x](#migrating-from-1x).

### Added

- MQTT 5 subscription options on `@MqttListener`: `retainHandling`, `retainAsPublished`, `noLocal`.
- Retained-message API on `MqttOperations`: `retain(...)` and `clearRetained(...)`.
- MQTT 5 message properties surfaced as headers — content type, response topic, correlation data,
  message expiry interval and user properties — with typed access through
  `MqttMessageHeaderAccessor`.
- `MqttListenerConfigurer` and `SimpleMqttListenerEndpoint` for registering listeners
  programmatically.
- `MqttListenerEndpointRegistry` for starting and stopping individual listeners by id at runtime.
- `MqttListenerErrorHandler`, per-listener or application-wide.
- `MqttConnectionOptionsCustomizer` for Paho settings not exposed through `mqtt.*` properties.
- `MqttConnectionListener` beans are attached to the connection and notified on connect and
  disconnect.
- Actuator health contribution reporting the connection and every listener's state.
- GraalVM native image support: reflection hints for `@MqttListener` methods and for the Paho
  internals a native image cannot discover statically.
- `Automatic-Module-Name: io.github.enesdurmus.mqtt` in the jar manifest.
- `MqttConnectionSettings`, the timing and failure-handling values an `MqttConnection` needs.
  Building one by hand is all it takes to use `MqttConnection` outside the auto-configuration.
- `MqttSubscriptionManager`, the interface listener containers subscribe through —
  `DefaultMqttSubscriptionManager` is the implementation, replaceable by declaring a bean of the
  interface.
- `MqttMessageConverters` and `JacksonMqttMessageConverterFactory`, the default converter chain,
  so a custom `mqttMessageConverter` bean can build on it instead of reproducing it.

### Changed

- **Types are split across packages** instead of one flat package — see the migration table below.
- Listener invocation goes through Spring's `InvocableHandlerMethod`, so argument binding,
  payload conversion and `@Valid` behave as they do for `@KafkaListener` and `@RabbitListener`.
- Messages are dispatched to a dedicated `TaskExecutor`, so a slow listener no longer blocks the
  MQTT network thread or other listeners.
- Several listeners may now share one topic filter; their subscription options are merged and the
  broker sees a single subscription per filter.
- The connection is established on context start rather than at bean creation, so an unreachable
  broker no longer prevents startup unless `mqtt.fail-fast` is set.
- Subscriptions are restored automatically after a reconnect.
- The build imports `spring-boot-dependencies` as a BOM rather than inheriting from
  `spring-boot-starter-parent`, so the published POM no longer imposes build conventions on
  consumers.

### Migrating from 1.x

Imports move; the type names themselves are unchanged.

| 1.x                                          | 2.0                                                             |
|----------------------------------------------|-----------------------------------------------------------------|
| `io.github.enesdurmus.mqtt.MqttListener`     | `io.github.enesdurmus.mqtt.annotation.MqttListener`             |
| `io.github.enesdurmus.mqtt.Topic`            | `io.github.enesdurmus.mqtt.annotation.Topic`                    |
| `io.github.enesdurmus.mqtt.MqttOperations`   | `io.github.enesdurmus.mqtt.core.MqttOperations`                 |
| `io.github.enesdurmus.mqtt.MqttTemplate`     | `io.github.enesdurmus.mqtt.core.MqttTemplate`                   |
| `io.github.enesdurmus.mqtt.MqttHeaders`      | `io.github.enesdurmus.mqtt.core.MqttHeaders`                    |
| `io.github.enesdurmus.mqtt.MqttProperties`   | `io.github.enesdurmus.mqtt.autoconfigure.MqttProperties`        |
| (listener containers, endpoints, registry)   | `io.github.enesdurmus.mqtt.listener.*`                          |
| (exceptions)                                 | `io.github.enesdurmus.mqtt` — unchanged                         |

Search and replace `import io.github.enesdurmus.mqtt.` and let the compiler point out the rest.
The `mqtt.*` configuration properties and the `@MqttListener` attributes are source-compatible
apart from the new MQTT 5 additions.

## [1.1.0]

Last MQTT 3.1.1 release. See the [release notes](https://github.com/enesdurmus/mqtt-spring-boot-starter/releases).

[Unreleased]: https://github.com/enesdurmus/mqtt-spring-boot-starter/compare/v3.1.0...HEAD
[3.1.0]: https://github.com/enesdurmus/mqtt-spring-boot-starter/compare/v3.0.0...v3.1.0
[3.0.0]: https://github.com/enesdurmus/mqtt-spring-boot-starter/compare/v3.0.0-RC1...v3.0.0
[3.0.0-RC1]: https://github.com/enesdurmus/mqtt-spring-boot-starter/compare/v2.0.0...v3.0.0-RC1
[2.0.1]: https://github.com/enesdurmus/mqtt-spring-boot-starter/compare/v2.0.0...v2.0.1
[2.0.0]: https://github.com/enesdurmus/mqtt-spring-boot-starter/releases/tag/v2.0.0
[1.1.0]: https://github.com/enesdurmus/mqtt-spring-boot-starter/releases/tag/v1.1.0
