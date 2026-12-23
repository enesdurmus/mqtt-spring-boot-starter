# MQTT Spring Boot Starter

[![Maven Central](https://img.shields.io/maven-central/v/io.github.enesdurmus/mqtt-spring-boot-starter.svg)](https://central.sonatype.com/artifact/io.github.enesdurmus/mqtt-spring-boot-starter)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)

Annotation-driven MQTT 5 listeners for Spring Boot, in the style of `@KafkaListener` and
`@RabbitListener`. Built on `spring-messaging`, so argument binding, payload conversion and
validation work the way they do everywhere else in Spring.

```java
@MqttListener(topics = "sensors/+/temperature", qos = 1)
public void onReading(@Topic String topic, @Payload Reading reading) {
    log.info("{} reported {}", topic, reading.value());
}
```

## Installation

```xml
<dependency>
    <groupId>io.github.enesdurmus</groupId>
    <artifactId>mqtt-spring-boot-starter</artifactId>
    <version>2.0.0</version>
</dependency>
```

```groovy
implementation 'io.github.enesdurmus:mqtt-spring-boot-starter:2.0.0'
```

### Compatibility

| Starter | Spring Boot | Java | Status |
|---|---|---|---|
| 3.0.x | 4.x | 17+ | In development on `main` |
| 2.0.x | 3.x | 17+ | Maintained on the [`2.x`](https://github.com/enesdurmus/mqtt-spring-boot-starter/tree/2.x) branch — bug and security fixes only |
| 1.x | — | — | End of life (MQTT 3.1.1) |

Requires a broker that speaks **MQTT 5** (Mosquitto 2.x, HiveMQ,
EMQX, VerneMQ, AWS IoT Core). Jackson is optional: JSON payloads need Jackson 3
(`tools.jackson.core:jackson-databind`, which `spring-boot-starter-json` brings), or Jackson 2 when it
is the only Jackson on the classpath. GraalVM native images are supported out of the box.

The MQTT client underneath is [Eclipse Paho](https://github.com/eclipse-paho/paho.mqtt.java) MQTT v5,
version 1.2.5, which has had no release for several years. `@MqttListener`, `MqttOperations` and
the message headers do not expose Paho types. `MqttConnectionOptionsCustomizer`, an
`MqttClientPersistence` bean and `MqttConnection` do, and would change if the client were
replaced. Follow [#28](https://github.com/enesdurmus/mqtt-spring-boot-starter/issues/28) for that
decision.

## Packages

| Package | Contents |
|---|---|
| `io.github.enesdurmus.mqtt` | Exceptions — everything thrown across the API extends `MqttClientException` |
| `…mqtt.annotation` | `@MqttListener`, `@Topic` |
| `…mqtt.core` | `MqttOperations` / `MqttTemplate`, `MqttConnection` / `MqttConnectionSettings`, `MqttSubscriptionManager`, `MqttHeaders`, `MqttMessageHeaderAccessor`, `MqttSubscriptionOptions` |
| `…mqtt.listener` | Endpoints, containers, `MqttListenerEndpointRegistry`, `MqttListenerConfigurer`, `MqttListenerErrorHandler` |
| `…mqtt.support` | Argument resolvers, `MqttMessageConverters` and other extension points |
| `…mqtt.autoconfigure` | `MqttAutoConfiguration`, `MqttProperties`, health indicator |

## Configuration

```yaml
mqtt:
  url: tcp://localhost:1883
```

That is the whole required configuration; the starter backs off entirely when `mqtt.url` is absent.

<details>
<summary>All properties</summary>

| Property | Description | Default |
|---|---|---|
| `mqtt.url` | Broker URL: `tcp://`, `ssl://`, `ws://`, `wss://` | *(required)* |
| `mqtt.client-id` | Client identifier | `spring-mqtt-<random>` |
| `mqtt.username` / `mqtt.password` | Broker credentials | - |
| `mqtt.clean-start` | Discard broker-held session state on connect | `true` |
| `mqtt.session-expiry-interval` | Session lifetime after disconnect (needs `clean-start: false`) | broker default |
| `mqtt.keep-alive-interval` | Ping interval | `60s` |
| `mqtt.connection-timeout` | Connect handshake timeout | `30s` |
| `mqtt.action-timeout` | Subscribe / unsubscribe / awaited publish timeout | `10s` |
| `mqtt.disconnect-timeout` | Graceful disconnect budget at shutdown | `5s` |
| `mqtt.fail-fast` | Fail application startup if the broker is unreachable | `false` |
| `mqtt.connect-retry-interval` | Delay between connect attempts until the first successful connect | `10s` |
| `mqtt.automatic-reconnect` | Reconnect after losing an established connection | `true` |
| `mqtt.reconnect-min-delay` / `mqtt.reconnect-max-delay` | Reconnect backoff bounds | `1s` / `2m` |
| `mqtt.receive-maximum` | Max in-flight QoS 1/2 messages towards this client | broker default |
| `mqtt.maximum-packet-size` | Largest accepted packet, in bytes | broker default |
| `mqtt.persistence.type` | Where in-flight QoS 1/2 messages are kept: `memory` or `file` | `memory` |
| `mqtt.persistence.directory` | Directory for `file` persistence | working directory |
| `mqtt.listener.concurrency` | Core listener threads | `3` |
| `mqtt.listener.max-concurrency` | Max listener threads | `concurrency * 2` |
| `mqtt.listener.queue-capacity` | Queued messages awaiting a thread | `100` |
| `mqtt.listener.shutdown-timeout` | Wait for in-flight messages at shutdown | `30s` |
| `mqtt.listener.overflow` | `block` or `drop` a message when every thread is busy and the queue is full | `block` |
| `mqtt.publisher.await-delivery` | Block publishes until the broker acknowledges | `true` |
| `mqtt.will.topic` | Last Will topic (empty disables the will) | - |
| `mqtt.will.payload` / `mqtt.will.qos` / `mqtt.will.retained` | Last Will message | `""` / `0` / `false` |

</details>

## Listening

### Argument binding

Listener methods use Spring's own messaging annotations, plus `@Topic` for the concrete topic a
message arrived on:

```java
@MqttListener(topics = "devices/+/events", qos = 1)
public void onEvent(@Topic String topic,
                    @Payload DeviceEvent event,
                    @Header(MqttHeaders.RECEIVED_QOS) int qos,
                    @Header(MqttHeaders.USER_PROPERTIES) Map<String, String> properties) {
}
```

| Parameter | Binds to |
|---|---|
| `@Payload T` | Payload converted to `T` (`String` and `byte[]` pass through, everything else is JSON) |
| `@Topic String` | The concrete topic, not the subscribed filter |
| `@Header(MqttHeaders.…)` | A single header — see `MqttHeaders` for the full list |
| `@Headers Map<String, Object>` | All headers |
| `Message<byte[]>` | The raw Spring message |
| `MqttMessageHeaderAccessor` | Typed access to every MQTT header at once |

`@Valid` on a `@Payload` parameter is honoured when a `Validator` bean is present.

MQTT 5 lets a user property key repeat. `MqttHeaders.USER_PROPERTIES` is a `Map` holding the first
value of each key. `MqttHeaders.USER_PROPERTY_LIST` is a `List<MqttUserProperty>` holding every
property in order. When publishing, set the list to send a key more than once. If a message
carries both headers, the list wins, so a received message can be forwarded unchanged.

### Topic placeholders

`${...}` property placeholders and `#{...}` SpEL expressions are resolved in `topics`, `id` and
`autoStartup`. A single entry may list several comma-separated filters.

```java
@MqttListener(topics = "${app.sensor-topic}", id = "sensor-listener")
public void onSensor(@Payload SensorData data) {
}
```

### Multiple listeners on one topic

Every listener subscribed to a filter receives every message. The starter keeps one broker
subscription per filter, merges the listeners' options, fans messages out, and only unsubscribes
once the last listener is gone.

Overlapping filters, such as `devices/#` and `devices/pump`, each receive a matching message
exactly once. The starter tags every subscription with an MQTT 5 subscription identifier and routes
by the identifiers the broker attaches. With a broker that does not support subscription
identifiers, or with `MqttConnectionOptions.setUseSubscriptionIdentifiers(false)`, messages are
routed by topic. A broker that then sends one copy per matching subscription delivers duplicates.

### Shared subscriptions

To spread a stream across several instances of a service, subscribe through an MQTT 5 shared
subscription. The broker hands each message to one subscriber of the group:

```java
@MqttListener(topics = "$share/order-workers/orders/+/created", qos = 1)
void onOrderCreated(@Topic String topic, @Payload Order order) { }
```

`@Topic` binds the topic the message was published on (`orders/17/created`), not the filter.
`noLocal` is not allowed on shared subscriptions (MQTT-3.8.3-4); invalid filters fail at startup.

## Retained messages

Retained messages are the broker's last-known-value store: a subscriber receives the retained
message for a topic the moment it subscribes, without waiting for the next publish.

### Publishing

```java
mqtt.retain("devices/pump-1/state", new State("running"), 1);   // becomes the last known value
mqtt.publish("devices/pump-1/events", event, 1);                // ordinary, not retained
mqtt.clearRetained("devices/pump-1/state", 1);                  // removes the stored value
```

### Controlling the replay on subscribe

MQTT 5 lets a subscriber decide whether it wants that replay at all:

```java
// Never receive the retained replay — only live events from here on.
@MqttListener(topics = "devices/+/state", retainHandling = RetainHandling.DO_NOT_SEND)
public void onLiveStateOnly(@Payload State state) {
}

// Receive current state on first subscribe, but not again on every reconnect.
@MqttListener(topics = "devices/+/state", qos = 1,
              retainHandling = RetainHandling.SEND_IF_NEW_SUBSCRIPTION)
public void onStateOnce(@Payload State state) {
}
```

| `RetainHandling` | Replay on subscribe |
|---|---|
| `SEND` *(default)* | Always |
| `SEND_IF_NEW_SUBSCRIPTION` | Only when the subscription did not already exist |
| `DO_NOT_SEND` | Never |

### Telling retained apart from live

By default the broker clears the RETAIN flag on forwarded messages, so
`@Header(MqttHeaders.RECEIVED_RETAINED)` is only ever `true` for the replay at subscribe time.
`retainAsPublished = true` makes the broker preserve the flag as published:

```java
@MqttListener(topics = "devices/+/state", retainAsPublished = true)
public void onState(@Payload State state,
                    @Header(MqttHeaders.RECEIVED_RETAINED) boolean retained) {
    if (retained) {
        // replayed history, not a fresh transition
    }
}
```

`noLocal = true` additionally suppresses messages this same client published.

## Publishing

`MqttOperations` extends Spring's `MessageSendingOperations`, so both styles are available:

```java
@Service
class Notifier {

    private final MqttOperations mqtt;

    Notifier(MqttOperations mqtt) {
        this.mqtt = mqtt;
    }

    void notifyAll(Alert alert) {
        mqtt.publish("alerts", alert, 1);
        mqtt.convertAndSend("alerts", alert, Map.of(
                MqttHeaders.QOS, 1,
                MqttHeaders.RESPONSE_TOPIC, "alerts/ack",
                MqttHeaders.USER_PROPERTIES, Map.of("tenant", "acme")));
    }
}
```

Failures raise `MqttPublishException`; Paho's checked exceptions never cross the API.

## Programmatic listeners

When topics are only known at runtime, register endpoints through `MqttListenerConfigurer`:

```java
@Configuration
class DeviceListeners implements MqttListenerConfigurer {

    private final DeviceRepository devices;

    @Override
    public void configureMqttListeners(MqttListenerEndpointRegistrar registrar) {
        devices.findAll().forEach(device -> registrar.registerEndpoint(
                SimpleMqttListenerEndpoint.builder("devices/" + device.id() + "/events")
                        .id("device-" + device.id())
                        .qos(1)
                        .retainHandling(RetainHandling.DO_NOT_SEND)
                        .messageHandler(message -> process(device, message))
                        .build()));
    }
}
```

## Managing listeners at runtime

Containers can be started and stopped by id without touching the broker connection:

```java
@Autowired
MqttListenerEndpointRegistry registry;

registry.getListenerContainer("sensor-listener").stop();
registry.getListenerContainerIds();
```

Use `autoStartup = "false"` on `@MqttListener` to register a listener without subscribing at startup.

## Error handling

Listener failures go to an error handler instead of killing the subscription.

```java
@Bean
MqttListenerErrorHandler mqttListenerErrorHandler() {   // application-wide default
    return (message, exception) -> deadLetters.record(message, exception);
}

@MqttListener(topics = "critical/#", errorHandler = "criticalErrorHandler")
public void onCritical(@Payload CriticalEvent event) {
}
```

### When listeners fall behind

Messages are handed from the MQTT client to the listener pool (`mqtt.listener.*`). If every thread
is busy and the queue is full:

- **`block` (default):** the client waits for a free slot before taking the next message, so
  deliveries on the connection pause. The broker stops sending once `receive-maximum` messages are
  unacknowledged, and nothing is lost. A listener must not wait for another MQTT message to arrive,
  such as a reply to a request it published, because that message waits behind it.
- **`drop`:** the message is discarded and reported to the error handler as an
  `MqttListenerOverflowException`.

Either way, a QoS 1 or 2 message is acknowledged once it is handed to the pool, not once the
listener returns. A message that is queued or being processed when the application crashes is not
redelivered.

## Connection lifecycle

The broker connection is established when the application context starts, not when beans are
created.

- **By default** startup does not wait for the broker. The client connects in the background,
  retrying every `mqtt.connect-retry-interval` until the broker is reachable; after the first
  successful connect, Paho's automatic reconnect takes over (`mqtt.reconnect-min-delay` /
  `mqtt.reconnect-max-delay`).
- **With `mqtt.fail-fast: true`** startup blocks until the client is connected and fails if it
  cannot connect.

Listeners can be registered whatever the connection state. Subscriptions made while disconnected
are sent as soon as the client connects, and every subscription is sent again after a reconnect,
since the broker may have dropped the session. Each one is sent at most once per connection, so
retained messages are not delivered twice.

Declare an `MqttConnectionListener` bean to observe the connection. Notifications arrive in order
on a dedicated thread, not Paho's network thread, so a listener may subscribe or publish and wait
for the acknowledgement:

```java
@Bean
MqttConnectionListener connectionLogger() {
    return new MqttConnectionListener() {
        @Override
        public void onConnected(boolean reconnect) { }

        @Override
        public void onDisconnected(Throwable cause) { }
    };
}
```

### Persistent sessions

To keep subscriptions and queued messages across restarts, the broker needs to recognise the
client:

```yaml
mqtt:
  client-id: order-service-1      # stable and unique per instance
  clean-start: false
  session-expiry-interval: 1h
  persistence:
    type: file                    # keeps unacknowledged outgoing QoS 1/2 messages on disk
    directory: /var/lib/order-service/mqtt
```

Without `mqtt.client-id`, every start connects under a new random id. The broker cannot hand the
old session back, and the session stays on the broker until it expires. The starter logs a
warning when a persistent session is configured without a client id.

## Extension points

Every bean the starter declares is conditional; declaring your own replaces it.

The starter declares no `Executor` or `TaskScheduler` beans of its own: its threads are internal,
so Spring Boot's `applicationTaskExecutor` and `taskScheduler`, which back `@Async` and
`@Scheduled`, stay in place.

| Bean / interface | Replaces |
|---|---|
| `MqttConnectionOptionsCustomizer` | TLS socket factories, WebSocket headers, auth data — anything the properties do not expose |
| `MqttClientPersistence` | Storage for in-flight messages, in place of `mqtt.persistence.*` |
| `MessageConverter` named `mqttMessageConverter` | Payload conversion — start from `MqttMessageConverters.defaults()` to keep the built-in ones |
| `HandlerMethodArgumentResolver` beans | Extra listener parameter types |
| `MqttListenerContainerFactory` | Container creation and dispatch (default: `DefaultMqttListenerContainerFactory`) |
| `MqttListenerErrorHandler` | Default error handling |
| `TaskExecutor` named `mqttListenerTaskExecutor` | The listener thread pool, sized by `mqtt.listener.*` by default |
| `TaskScheduler` named `mqttTaskScheduler` | The thread that runs connect attempts |
| `MqttListenerConfigurer` | Programmatic endpoint registration |

TLS example:

```java
@Bean
MqttConnectionOptionsCustomizer tlsCustomizer(SSLContext sslContext) {
    return options -> options.setSocketFactory(sslContext.getSocketFactory());
}
```

## Actuator

With `spring-boot-starter-actuator` (or `spring-boot-health`) on the classpath, `/actuator/health`
gets an `mqtt` component. It is `UP` while the client is connected and `DOWN` otherwise, with
the client id and the state of every listener as details. Disable it with
`management.health.mqtt.enabled: false`.

### Kubernetes probes

A broker outage should take the pod out of rotation, not restart it. Restarting does not bring
the broker back, and the client already reconnects on its own. Add `mqtt` to the readiness group
only:

```yaml
management:
  endpoint:
    health:
      probes:
        enabled: true
      group:
        readiness:
          include: readinessState,mqtt
```

Point the liveness probe at `/actuator/health/liveness`, which only reports `livenessState`. Do
not point it at `/actuator/health`, which includes `mqtt`. If the application serves traffic that
does not need the broker, keep `mqtt` out of readiness as well.

## Delivery guarantees

**Receiving**

- QoS 0 messages are delivered at most once.
- A QoS 1 or 2 message is acknowledged once it is handed to the listener pool, not once the
  listener returns. A message still queued or running when the process dies is not redelivered.
  See [When listeners fall behind](#when-listeners-fall-behind).
- A listener that throws does not cause a redelivery. The message goes to the error handler,
  which is the place to dead-letter it.
- QoS 1 may deliver a message more than once. `MqttHeaders.DUPLICATE` marks a redelivery the
  broker knows about, and listeners should be idempotent.
- The broker queues messages for a client that is offline only within a persistent session; see
  [Persistent sessions](#persistent-sessions).

**Publishing**

- With `mqtt.publisher.await-delivery: true` (the default), a QoS 1 or 2 publish returns once the
  broker acknowledges it. Any failure raises `MqttPublishException`. A timeout
  (`mqtt.action-timeout`) means the outcome is unknown: the message may still arrive.
- Publishing while disconnected fails immediately with `MqttPublishException`. Nothing is buffered
  for later.
- With `await-delivery: false`, `publish` returns as soon as the client has queued the message,
  and later failures are not reported.

## Migrating from 2.x

3.0 moves to Spring Boot 4. Spring Boot 3 applications stay on 2.0.x.

- **Jackson 3 is the default JSON library.** The converter uses the application's `JsonMapper`
  bean, so `spring.jackson.*` settings apply as before. Jackson 2 is only used when Jackson 3 is
  absent.
- `JacksonMqttMessageConverterFactory.create(...)` now takes a Jackson 3 `JsonMapper`. The Jackson 2
  variant moved to `Jackson2MqttMessageConverterFactory`, deprecated for removal.
- `MqttHealthIndicator` implements Spring Boot 4's
  `org.springframework.boot.health.contributor.HealthIndicator`.
- **A saturated listener pool now holds back deliveries instead of dropping messages.** Set
  `mqtt.listener.overflow=drop` to keep the 2.x behaviour; dropped messages now reach the error
  handler.

## Migrating from 1.x

2.0.0 moves from Paho MQTT 3.1.1 to Paho MQTT 5 and removes Paho types from the public API.

Types are also split out of the single flat package — see [Packages](#packages). The names are
unchanged, so search and replace `import io.github.enesdurmus.mqtt.` and let the compiler point
out the rest.

| 1.x | 2.0.0 |
|---|---|
| `MqttTemplate` | `MqttOperations` (`MqttTemplate` is the implementation) |
| `publish(topic, payload)` throws `MqttException` | Same signature, throws unchecked `MqttPublishException` |
| `io.github.enesdurmus.mqtt.Payload` / `Header` | `org.springframework.messaging.handler.annotation.Payload` / `Header` |
| `@Header("qos")`, `@Header("retained")` | `@Header(MqttHeaders.RECEIVED_QOS)`, `@Header(MqttHeaders.RECEIVED_RETAINED)` |
| `org.eclipse.paho…MqttMessage` parameter | `Message<byte[]>` or `MqttMessageHeaderAccessor` |
| `MqttMessageHandler` | `org.springframework.messaging.MessageHandler` |
| `MqttListenerContainerFactory.createContainer(...)` builder | `SimpleMqttListenerEndpoint.builder(...)` + `MqttListenerConfigurer` |
| `mqtt.clean-session` | `mqtt.clean-start` |
| `mqtt.concurrency`, `mqtt.queue-capacity` | `mqtt.listener.concurrency`, `mqtt.listener.queue-capacity` |
| `mqtt.keep-alive-interval: 60` (seconds) | `mqtt.keep-alive-interval: 60s` (duration) |

Two behavioural fixes worth knowing about: several listeners may now share a topic (previously the
last registration silently displaced the others), and payloads are UTF-8 rather than the platform
default charset.

## Building

```bash
./mvnw verify
```

Unit tests (`*Tests`) run under Surefire in `test`; integration tests (`*IT`) run under Failsafe in
`integration-test`, against a real HiveMQ broker via Testcontainers. They skip themselves when
Docker is unavailable — pass `-Dmqtt.it.required=true` to turn that skip into a failure, as CI does.

`verify` also checks formatting with Spotless (`./mvnw spotless:apply` fixes it) and writes a
JaCoCo coverage report to `target/site/jacoco/`. The release profile builds Javadoc with doclint.

Release notes live in [CHANGELOG.md](CHANGELOG.md); the release procedure in
[RELEASING.md](RELEASING.md).

## License

[Apache License 2.0](LICENSE)
