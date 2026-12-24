# Reference

Everything the starter does, in detail. For a quick start see the [README](../README.md).

- [Requirements](#requirements)
- [Configuration](#configuration)
- [Listening](#listening)
  - [Argument binding](#argument-binding)
  - [Topic placeholders](#topic-placeholders)
  - [Multiple listeners on one topic](#multiple-listeners-on-one-topic)
  - [Shared subscriptions](#shared-subscriptions)
  - [Acknowledging messages](#acknowledging-messages)
- [Retained messages](#retained-messages)
  - [Publishing retained messages](#publishing-retained-messages)
  - [Controlling the replay on subscribe](#controlling-the-replay-on-subscribe)
  - [Telling retained apart from live](#telling-retained-apart-from-live)
- [Publishing](#publishing)
- [Request and reply](#request-and-reply)
- [Programmatic listeners](#programmatic-listeners)
- [Managing listeners at runtime](#managing-listeners-at-runtime)
- [Error handling](#error-handling)
  - [Threads and container factories](#threads-and-container-factories)
  - [When listeners fall behind](#when-listeners-fall-behind)
  - [Interceptors](#interceptors)
- [Connection lifecycle](#connection-lifecycle)
  - [Persistent sessions](#persistent-sessions)
- [Extension points](#extension-points)
- [Actuator](#actuator)
  - [Kubernetes probes](#kubernetes-probes)
- [Observability](#observability)
- [Testing](#testing)
- [Delivery guarantees](#delivery-guarantees)
- [Migrating from 2.x](#migrating-from-2x)
- [Migrating from 1.x](#migrating-from-1x)

## Requirements

- An MQTT 5 broker.
- Jackson 3 for JSON payloads (`spring-boot-starter-json` brings it). Jackson 2 is used when it is
  the only Jackson on the classpath.

The client underneath is [Eclipse Paho](https://github.com/eclipse-paho/paho.mqtt.java) MQTT v5.

## Configuration

```yaml
mqtt:
  url: tcp://localhost:1883
```

That is all that is required. Without `mqtt.url` the starter stays inactive.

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
| `mqtt.listener.ack-mode` | When QoS 1 messages are acknowledged: `after-processing`, `on-receipt` or `manual` | `after-processing` |
| `mqtt.publisher.await-delivery` | Block publishes until the broker acknowledges | `true` |
| `mqtt.publisher.reply-topic` | Topic on which replies to `sendAndReceive` arrive | `mqtt-replies/<client-id>` |
| `mqtt.observation.enabled` | Record Micrometer observations | `false` |
| `mqtt.will.topic` | Last Will topic (empty disables the will) | - |
| `mqtt.will.payload` / `mqtt.will.qos` / `mqtt.will.retained` | Last Will message | `""` / `0` / `false` |

</details>

## Listening

### Argument binding

Listener methods use Spring's messaging annotations, plus `@Topic` for the topic a message arrived
on:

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
| `MqttAcknowledgement` | Acknowledges the message, in [manual mode](#acknowledging-messages) |

`@Valid` on a `@Payload` parameter is honoured when a `Validator` bean is present.

User properties are available as a `Map` (`MqttHeaders.USER_PROPERTIES`) and, including repeated
keys, as a `List<MqttUserProperty>` (`MqttHeaders.USER_PROPERTY_LIST`).

### Topic placeholders

`${...}` property placeholders and `#{...}` SpEL expressions are resolved in every text attribute of
`@MqttListener`. A single entry may list several comma-separated filters.

```java
@MqttListener(topics = "${app.sensor-topic}", id = "sensor-listener")
public void onSensor(@Payload SensorData data) {
}
```

### Multiple listeners on one topic

Every listener on a filter receives every message, and overlapping filters such as `devices/#`
and `devices/pump` each receive a matching message once.

### Shared subscriptions

To spread messages across instances of a service, use a shared subscription. The broker hands
each message to one member of the group:

```java
@MqttListener(topics = "$share/order-workers/orders/+/created", qos = 1)
void onOrderCreated(@Topic String topic, @Payload Order order) { }
```

`@Topic` binds the published topic (`orders/17/created`), not the filter.

### Acknowledging messages

`ackMode` on `@MqttListener`, or `mqtt.listener.ack-mode` for all listeners, decides when a QoS 1
message is acknowledged:

- **`after-processing` (default):** once the listener returns, or once the error handler has dealt
  with its exception.
- **`on-receipt`:** before the listener runs.
- **`manual`:** when the listener calls `acknowledge()`, from any thread. If the listener throws,
  the message is acknowledged after the error handler returns.

```java
@MqttListener(topics = "orders/#", qos = 1, ackMode = "manual")
public void onOrder(@Payload Order order, MqttAcknowledgement acknowledgement) {
    orders.saveAsync(order).thenRun(acknowledgement::acknowledge);
}
```

MQTT requires acknowledgements in arrival order, so a message that is never acknowledged holds back
all later ones, and the broker stops sending after `mqtt.receive-maximum` messages. The broker
redelivers unacknowledged messages only when a
[persistent session](#persistent-sessions) reconnects.

## Retained messages

A retained message is the broker's last known value for a topic, delivered to every new
subscriber.

### Publishing retained messages

```java
mqtt.retain("devices/pump-1/state", new State("running"), 1);   // becomes the last known value
mqtt.publish("devices/pump-1/events", event, 1);                // ordinary, not retained
mqtt.clearRetained("devices/pump-1/state", 1);                  // removes the stored value
```

### Controlling the replay on subscribe

A listener can choose whether it gets that replay:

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

`@Header(MqttHeaders.RECEIVED_RETAINED)` is `true` for the replay on subscribe. With
`retainAsPublished = true` it also reflects the flag of live messages:

```java
@MqttListener(topics = "devices/+/state", retainAsPublished = true)
public void onState(@Payload State state,
                    @Header(MqttHeaders.RECEIVED_RETAINED) boolean retained) {
    if (retained) {
        // replayed history, not a fresh transition
    }
}
```

`noLocal = true` skips messages this client published itself.

## Publishing

`MqttOperations` offers `publish` methods and Spring's `MessageSendingOperations`:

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

Failures raise `MqttPublishException`.

## Request and reply

With `@SendTo`, a listener's return value is published to the response topic of the request, with
its correlation data. A topic given to `@SendTo` is used for messages without a response topic:

```java
@MqttListener(topics = "prices/get", qos = 1)
@SendTo
public Price onPriceRequest(@Payload PriceRequest request) {
    return prices.find(request);
}
```

The requesting side waits for the reply, or gets an `MqttReplyException` after the timeout:

```java
Price price = mqtt.sendAndReceive("prices/get", request, Price.class, Duration.ofSeconds(5));
```

Replies arrive on `mqtt.publisher.reply-topic`, by default `mqtt-replies/<client-id>`. The responder
needs permission to publish there. Replies are sent with the QoS of the request, without waiting for
the broker to acknowledge them.

## Programmatic listeners

For topics known only at runtime, register endpoints through `MqttListenerConfigurer`:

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

Listeners can be stopped and started by id:

```java
@Autowired
MqttListenerEndpointRegistry registry;

registry.getListenerContainer("sensor-listener").stop();
registry.getListenerContainerIds();
```

`autoStartup = "false"` registers a listener without starting it.

## Error handling

Exceptions thrown by a listener go to an error handler:

```java
@Bean
MqttListenerErrorHandler mqttListenerErrorHandler() {   // application-wide default
    return (message, exception) -> deadLetters.record(message, exception);
}

@MqttListener(topics = "critical/#", errorHandler = "criticalErrorHandler")
public void onCritical(@Payload CriticalEvent event) {
}
```

### Threads and container factories

Listeners share the `mqtt.listener.*` thread pool. `concurrency` gives a listener threads of its own,
so a slow one cannot hold up the others:

```java
@MqttListener(topics = "reports/#", concurrency = "2")
public void onReport(@Payload Report report) {
}
```

`containerFactory` names the `MqttListenerContainerFactory` bean to use for a listener. Declare an
additional factory with `defaultCandidate = false` to keep the starter's as the default:

```java
@Bean(defaultCandidate = false)
MqttListenerContainerFactory auditedFactory(MqttSubscriptionManager subscriptions) {
    return new DefaultMqttListenerContainerFactory(subscriptions, auditExecutor(), auditErrorHandler());
}
```

### When listeners fall behind

When every listener thread is busy and the queue (`mqtt.listener.*`) is full:

- **`block` (default):** deliveries pause until a thread is free, and nothing is lost. A listener
  must therefore not wait for another MQTT message, such as a reply, to arrive.
  Broker acknowledgements can be held up the same way: if every listener publishes at QoS 1 or 2
  under sustained load, publishing can time out after `mqtt.action-timeout`. Set
  `mqtt.publisher.await-delivery: false` in such an application. `@SendTo` replies never wait.
- **`drop`:** the message is discarded and reported to the error handler as an
  `MqttListenerOverflowException`.

### Interceptors

`MqttMessageInterceptor` beans run around every listener, for example to fill the logging context:

```java
@Component
class TenantInterceptor implements MqttMessageInterceptor {

    @Override
    public Message<?> beforeHandle(Message<?> message) {
        MDC.put("tenant", MqttMessageHeaderAccessor.wrap(message).getUserProperties().get("tenant"));
        return message;
    }

    @Override
    public void afterHandle(Message<?> message, Exception exception) {
        MDC.remove("tenant");
    }
}
```

Returning `null` from `beforeHandle` skips the message. `@Order` decides the order.

## Connection lifecycle

The client connects when the application starts.

- **By default** startup does not wait for the broker. The client keeps retrying in the background
  and reconnects on its own after a connection is lost.
- **With `mqtt.fail-fast: true`** startup fails if the broker cannot be reached.

Subscriptions are restored automatically after every connect. To observe the connection, declare
an `MqttConnectionListener` bean:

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

To keep subscriptions and queued messages across restarts:

```yaml
mqtt:
  client-id: order-service-1      # stable and unique per instance
  clean-start: false
  session-expiry-interval: 1h
  persistence:
    type: file                    # keeps unacknowledged outgoing QoS 1/2 messages on disk
    directory: /var/lib/order-service/mqtt
```

A fixed `mqtt.client-id` is required. With a random one the broker cannot resume the session.

## Extension points

Declaring any of these beans replaces the starter's default:

| Bean / interface | Replaces |
|---|---|
| `MqttConnectionOptionsCustomizer` | TLS socket factories, WebSocket headers, auth data — anything the properties do not expose |
| `MqttConnectionDetails` | `mqtt.url`, `mqtt.username` and `mqtt.password` |
| `MqttClientPersistence` | Storage for in-flight messages, in place of `mqtt.persistence.*` |
| `MessageConverter` named `mqttMessageConverter` | Payload conversion — start from `MqttMessageConverters.defaults()` to keep the built-in ones |
| `HandlerMethodArgumentResolver` beans | Extra listener parameter types |
| `MqttListenerContainerFactory` | Container creation and dispatch (default: `DefaultMqttListenerContainerFactory`) |
| `MqttListenerErrorHandler` | Default error handling |
| `TaskExecutor` named `mqttListenerTaskExecutor` | The listener thread pool, sized by `mqtt.listener.*` by default |
| `TaskScheduler` named `mqttTaskScheduler` | The thread that runs connect attempts |
| `MqttListenerConfigurer` | Programmatic endpoint registration |

For example, TLS:

```java
@Bean
MqttConnectionOptionsCustomizer tlsCustomizer(SSLContext sslContext) {
    return options -> options.setSocketFactory(sslContext.getSocketFactory());
}
```

## Actuator

With Actuator, `/actuator/health` includes an `mqtt` component that is `UP` while connected. Disable
it with `management.health.mqtt.enabled: false`.

### Kubernetes probes

A broker outage should take the pod out of rotation, not restart it. Add `mqtt` to the readiness
group only:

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

Point the liveness probe at `/actuator/health/liveness`, not at `/actuator/health`.

## Observability

With `mqtt.observation.enabled: true` and an `ObservationRegistry` bean, which Actuator provides, the
starter records two observations as metrics and spans:

| Name | Around | Tags |
|---|---|---|
| `mqtt.publish` | Publishing a message | `mqtt.qos` |
| `mqtt.listener` | Interceptors, listener and error handler | `mqtt.listener.id`, `mqtt.topic.filter`, `mqtt.qos` |

Spans also carry the topic. The trace context travels in MQTT 5 user properties, so a listener's span
continues the publisher's trace.

## Testing

`@ServiceConnection` connects the starter to a Testcontainers broker. It needs
`spring-boot-testcontainers`, and `testcontainers-hivemq` for HiveMQ:

```java
@Container
@ServiceConnection
static HiveMQContainer broker = new HiveMQContainer("hivemq/hivemq-ce:2024.3");
```

A `GenericContainer` running the `eclipse-mosquitto` image works the same way. Start it with
`mosquitto -c /mosquitto-no-auth.conf`, since Mosquitto otherwise accepts local connections only.

## Delivery guarantees

**Receiving**

- A QoS 1 message is [acknowledged](#acknowledging-messages) after processing. With a persistent
  session, a message whose processing a crash interrupted is redelivered.
- A QoS 2 message is acknowledged on arrival. A crash during processing loses it.
- Shutdown waits up to `mqtt.listener.shutdown-timeout` for messages in progress.
- A listener exception does not cause a redelivery; handle it in the error handler.
- QoS 1 can deliver a message twice, so listeners should be idempotent.

**Publishing**

- By default a QoS 1 or 2 publish returns once the broker has acknowledged it, and failures raise
  `MqttPublishException`.
- Publishing while disconnected fails right away; nothing is buffered.

## Migrating from 2.x

3.0 moves to Spring Boot 4. Spring Boot 3 applications stay on 2.0.x.

- **Jackson 3 is the default JSON library.** The converter uses the application's `JsonMapper`
  bean, so `spring.jackson.*` settings apply as before. Jackson 2 is only used when Jackson 3 is
  absent.
- `JacksonMqttMessageConverterFactory.create(...)` now takes a Jackson 3 `JsonMapper`. The Jackson 2
  variant moved to `Jackson2MqttMessageConverterFactory`, deprecated for removal.
- **QoS 1 messages are acknowledged after processing** instead of on arrival. Set
  `mqtt.listener.ack-mode=on-receipt` to keep the 2.x behaviour.
- `MqttHealthIndicator` implements Spring Boot 4's
  `org.springframework.boot.health.contributor.HealthIndicator`.
- **A saturated listener pool now holds back deliveries instead of dropping messages.** Set
  `mqtt.listener.overflow=drop` to keep the 2.x behaviour; dropped messages now reach the error
  handler.

## Migrating from 1.x

Upgrade to 2.0 first; see the
[2.x migration guide](https://github.com/enesdurmus/mqtt-spring-boot-starter/blob/2.x/README.md#migrating-from-1x).
