# kkafka-reactor

Kotlin Kafka Reactor Client (`kkafka-reactor`) wraps Apache Kafka's `KafkaConsumer` in a Project Reactor `Flux<ConsumerRecords<K, V>>`. It runs Kafka operations on a dedicated scheduler and supports manual acknowledgements, periodic commits, and backpressure.

## Build from source

The build uses JDK 21, Kotlin 2.3.10, Kafka Clients 4.2.0, and Reactor Core 3.8.3.

```bash
./gradlew jar
```

## Quick start

Run this example with a Kafka broker at `localhost:9092` and a topic named `events`.

```kotlin
import kkafka.ReactiveClient
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.StringDeserializer

val kafkaProperties = mapOf(
    ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG to "localhost:9092",
    ConsumerConfig.GROUP_ID_CONFIG to "events-reader",
    ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG to StringDeserializer::class.java,
    ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG to StringDeserializer::class.java,
    ConsumerConfig.AUTO_OFFSET_RESET_CONFIG to "earliest",
    ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG to false,
)

val client = ReactiveClient<String, String>(kafkaProperties, listOf("events"))
val subscription = client.start().subscribe(
    { batch ->
        batch.forEach { record ->
            println(record.value()) // Replace with your processing logic.
            client.ack(TopicPartition(record.topic(), record.partition()), record.offset())
        }
    },
    { error -> error.printStackTrace() },
)

// In your application's shutdown hook:
// subscription.dispose()
```

`start()` returns a Flux that begins Kafka work on subscription. The initial broker check runs on the consumer scheduler. To bound that check, set Kafka's `default.api.timeout.ms`. Startup and polling failures reach the subscriber through `onError`.

Each client instance accepts one subscription. Create a new instance to restart. You can also pass an existing `KafkaConsumer` to the constructor. The client takes ownership of that consumer and schedules its closure when the subscription is cancelled or fails.

## Processing and offset commits

- **Acknowledge after processing succeeds.** Call `ack()` once per processed record. With Kafka's `enable.auto.commit` disabled, the wrapper commits only the leading sequence of acknowledged records in each partition. An earlier unacknowledged record holds back later offsets in that partition.
- **Commit attempts are asynchronous.** The client attempts commits when the acknowledgement threshold is reached or the periodic interval elapses. `commit()` schedules an extra attempt and returns before Kafka confirms it. Commit failures are logged and the batch is made available for retry.
- **Expect possible redelivery.** Records processed before their offsets are committed can be delivered again after a restart or rebalance. Use idempotent processing if repeated delivery would repeat side effects.
- **Pause controls fetching.** `pause()` and `resume()` schedule changes on the consumer thread. Kafka polling continues while fetching is paused, and batches already queued for delivery may still reach the subscriber. When Reactor's one-batch prefetch fills, the client pauses fetching until demand returns.

The current partition revocation handler waits for all tracked records to be committed. If records remain outstanding during revocation, the wait can stall polling or shutdown.

## Configuration

Kafka consumer properties go in the Kafka configuration map. Pass `ReactiveClientProperties` as the optional third constructor argument with either the map or an existing consumer.

| Property | Default | Behavior |
|---|---:|---|
| `pollTimeout` | 1 second | Timeout passed to each Kafka poll and period of the polling task. |
| `commitBatchSize` | 5 | Pending acknowledgements that trigger a commit attempt. Set to `0` to disable this trigger while keeping periodic and manual commits. |
| `commitInterval` | 5 seconds | Initial delay and interval for periodic commit attempts. |

Durations must be positive whole milliseconds. `commitBatchSize` must be non-negative. The following example uses the Kafka properties from the quick start.

```kotlin
import java.time.Duration
import kkafka.ReactiveClient
import kkafka.ReactiveClientProperties

val client = ReactiveClient<String, String>(
    kafkaProperties,
    listOf("events"),
    ReactiveClientProperties(
        pollTimeout = Duration.ofMillis(250),
        commitBatchSize = 50,
        commitInterval = Duration.ofSeconds(2),
    ),
)
```

## Testing

The full suite uses Testcontainers to start Kafka and requires Docker or a compatible container runtime. The offset-state unit tests run without a broker.

```bash
./gradlew test
```

## License

[MIT License](LICENSE)
