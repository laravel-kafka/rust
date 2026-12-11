---
title: Configuring consumer options
weight: 6
---

The consumer builder, returned by `kafka::consumer()`, offers the following configuration options. Options shared by every consumer of a Kafka cluster belong in the [connection configuration](../advanced-usage/connections.md) instead. A consumer declared with `#[consumer]` sets the most common ones with its [options](class-structure.md#available-options), and any other one in its [`configure` function](class-structure.md#configuring-the-consumer-builder).

```+parse
<x-sponsors.request-sponsor/>
```

### Configuring a dead letter queue
In kafka, a Dead Letter Queue (or DLQ), is a simple kafka topic in the kafka cluster which acts as the destination for messages that were not
able to make it to the desired destination due to some error.

To create a `dlq` in this package, you can use the `with_dlq` method. The DLQ topic name is based on the first topic you are consuming (or the topic of the first assigned partition),
adding the `-dlq` suffix to the topic name. To choose the name yourself, use the `with_dlq_topic` method. The name is resolved by the `build` method, which returns an error when there is no topic to name the DLQ after.

Failed messages are published to the dead letter queue with the producer options of the consumer connection, and the consumer waits for their delivery. If the dead letter queue can't be reached, the consumer stops without committing the offset of the message, so it is not lost.

Without a dead letter queue, the consumer stops when a message fails, without committing its offset. See [handling failed messages](handling-failed-messages.md) for the available options.

```rust
use laravel_kafka as kafka;

let consumer = kafka::consumer(["topic"]).with_dlq();

// Or, specifying the dlq topic name:
let consumer = kafka::consumer(["topic"]).with_dlq_topic("your-dlq-topic-name");
```

Messages are published to the dead letter queue with their original payload, key and headers, and with headers describing where they came from and why they failed. Their names are available as constants of `laravel_kafka::DeadLetterHeaders`, and are the ones the PHP package uses, so PHP and Rust services can share a dead letter queue:

| Header | Constant | Value |
| --- | --- | --- |
| `laravel-kafka::original-topic` | `ORIGINAL_TOPIC` | The topic the message was consumed from. |
| `laravel-kafka::original-partition` | `ORIGINAL_PARTITION` | The partition the message was consumed from. |
| `laravel-kafka::original-offset` | `ORIGINAL_OFFSET` | The offset of the message in that partition. |
| `laravel-kafka::original-timestamp` | `ORIGINAL_TIMESTAMP` | The Kafka timestamp of the message, in milliseconds since the Unix epoch, when it has one. |
| `laravel-kafka::consumer-group` | `CONSUMER_GROUP` | The group of the consumer, when it has one. |
| `laravel-kafka::attempts` | `ATTEMPTS` | How many attempts were made to handle the message, counting the first one. |
| `laravel-kafka::failed-at` | `FAILED_AT` | When the message was sent to the dead letter queue, in milliseconds since the Unix epoch. Inside an application, it is the time of its clock, which tests can move with `travel_to`. |
| `laravel-kafka::exception-class` | `EXCEPTION_CLASS` | The type name of the error. It is `HandlerError` for errors created with `HandlerError::msg`, and the full path of the original type (such as `my_app::orders::PaymentDeclined`) for any other error. |
| `laravel-kafka::exception-message` | `EXCEPTION_MESSAGE` | The error message, cut to its first 4 KB (without splitting a character), so a long message, such as a database error holding a whole query, can't make the dead letter too large to publish. |
| `laravel-kafka::exception-code` | `EXCEPTION_CODE` | The error code, set with `HandlerError::with_code`, or `0`. |

Header values are strings, so the numbers are sent as strings. A consumer of the dead letter queue can read them to find, or to reprocess, the original message:

```rust
use laravel_kafka::{ConsumerMessage, DeadLetterHeaders};

async fn handle_dead_letter(message: ConsumerMessage) -> laravel::Result<()> {
    let topic = message.header(DeadLetterHeaders::ORIGINAL_TOPIC);
    let offset: Option<i64> = message
        .header(DeadLetterHeaders::ORIGINAL_OFFSET)
        .and_then(|offset| offset.parse().ok());

    Ok(())
}
```

Inside a Laravel application, a `MessageSentToDlq` [event](../advanced-usage/events.md) is dispatched for every message sent to the dead letter queue.

#### Adding context metadata to dead letter queue

Sometimes you need additional information (context) in dead letter queue messages. To add custom headers to them, such as ids or correlation keys, return a `HandlerError` with context entries, added with the `with_context` method. The headers of the dead letter are, in order:

- The headers of the original message.
- The context of the error, which overwrites original headers with the same name.
- The headers listed above, which the context can't overwrite: context entries using one of their names are ignored.

Using it inside a consumer handler:

```rust
use laravel_kafka::{self as kafka, ConsumerMessage, HandlerError};

async fn process_order(message: ConsumerMessage) -> laravel::Result<()> {
    let payload = message.body();

    // Simulate failure
    Err(HandlerError::msg("Order processing failed")
        .with_context("x-order-id", payload["order_id"].as_str().unwrap_or("unknown"))
        .with_context("x-user-id", payload["user_id"].as_str().unwrap_or("unknown"))
        .into())
}

let consumer = kafka::consumer(["orders"])
    .with_dlq() // DLQ topic will default to "orders-dlq"
    .with_handler(process_order)
    .build()?;

consumer.consume().await?;
```

The dead letter then has the `x-order-id` and `x-user-id` headers, next to the ones listed above.

To keep the type of your own error and still add context, wrap it with `HandlerError::new`:

```rust
use laravel_kafka::{ConsumerMessage, HandlerError};

#[derive(Debug)]
struct PaymentDeclined;

impl std::fmt::Display for PaymentDeclined {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("The payment was declined")
    }
}

impl std::error::Error for PaymentDeclined {}

async fn process_payment(message: ConsumerMessage) -> laravel::Result<()> {
    Err(HandlerError::new(PaymentDeclined)
        .with_code(402)
        .with_context("x-order-id", message.key_str().unwrap_or_default())
        .into())
}
```

```+parse
<x-docs.tip title="Hot tip!">
Header values are always strings, and context entries with an empty key are ignored. The headers of the original message are kept unless the context overwrites them, except the ones listed above, which always describe the last failure: a dead letter that fails again, for instance, has the topic of the dead letter queue as its `laravel-kafka::original-topic`, and loses an older `laravel-kafka::consumer-group` header when its consumer has no group.
</x-docs.tip>
```

### Commit modes: Auto vs Manual
The package supports two commit modes for controlling when message offsets are committed to Kafka. Both deliver every message at least once, since failed messages are never committed unless they are sent to a dead letter queue or skipped on purpose.

#### Auto Commit (Default)
With auto commit, the offset of each message is stored after your handler processes it, and librdkafka commits the stored offsets in the background, every `auto.commit.interval.ms` and when the consumer is closed. This is the default and simplest mode:

```rust
use laravel_kafka::{self as kafka, ConsumerMessage};

let consumer = kafka::consumer(["orders"])
    .with_handler(|message: ConsumerMessage| async move {
        // Process your message. Its offset is stored once the handler returns.
    });
```

The `consumer.auto_commit` setting of the connection (`KAFKA_AUTO_COMMIT`, for the default connection) defines whether consumers use auto commit, and `with_auto_commit` overrides it for a single consumer.

#### Manual Commit
With manual commit, the handler decides when offsets are committed, by calling the `commit` or `commit_async` methods of the consumer:

```rust
use laravel_kafka::{self as kafka, Consumer, ConsumerMessage};

async fn handle(message: ConsumerMessage, consumer: Consumer) -> laravel::Result<()> {
    // Process the message...

    consumer.commit(&message).await?;

    Ok(())
}

let consumer = kafka::consumer(["orders"])
    .with_auto_commit(false)
    .with_handler(handle);
```

Let errors propagate from the handler. Handling the error of a failed message without returning it makes the consumer move on as if it was processed.

See the [manual commit guide](../advanced-usage/manual-commit.md) for the available commit methods and patterns.

### Stopping after a number of messages or seconds
If you want to consume a limited amount of messages, use the `stop_after_messages` method, and to consume for a limited amount of time, use the `stop_after_seconds` method:

```rust
use laravel_kafka as kafka;

let consumer = kafka::consumer(["orders"]).stop_after_messages(100);

let consumer = kafka::consumer(["orders"]).stop_after_seconds(3600);
```

Both must be at least 1: given 0, `build` returns an `Error::InvalidArgument`. The messages and the time are counted again each time `consume` is called, as is the number returned by `consumed_messages_count`.

The consumer checks both limits after each message, or after each poll that received nothing, so it stops after the message it is handling. The `kafka:consume` command sets them with its `--max-messages` and `--max-time` options, which must be whole numbers of at least 1.

To stop once there are no messages left, see [stopping the consumer when there are no messages left](../advanced-usage/stop-consumer-after-last-message.md).

### Setting Kafka configuration options
To set configuration options, you can use two methods: `with_options`, passing pairs of option names and values, or the `with_option` method, passing two arguments, the option name and the option value. Values can be anything that implements `ToString`:

```rust
use laravel_kafka as kafka;

let consumer = kafka::consumer(["orders"])
    .with_options([("option-name", "option-value")]);
// Or:
let consumer = kafka::consumer(["orders"])
    .with_option("option-name", "option-value");
```

These options are applied after the options of the connection. Options that only apply to producers are left out of the consumer configuration, and options that only apply to consumers are left out of the producer of the dead letter queue. In auto commit mode, the consumer always sets `enable.auto.offset.store` to `false` itself.

The builder also replaces a few settings of the connection for a single consumer: `with_brokers` sets the brokers, and `with_sasl` the [SASL credentials](../advanced-usage/sasl-authentication.md).

### Configuration callbacks
librdkafka reports some information through callbacks, which you can register on the consumer builder:

```rust
use laravel_kafka::rdkafka::Statistics;
use laravel_kafka::rdkafka::config::RDKafkaLogLevel;
use laravel_kafka::rdkafka::error::{KafkaError, KafkaResult};
use laravel_kafka::{self as kafka, TopicPartition};

let consumer = kafka::consumer(["orders"])
    .on_error(|error: &KafkaError, reason: &str| {
        tracing::error!(%error, "Kafka error: {reason}");
    })
    .on_log(|level: RDKafkaLogLevel, facility: &str, message: &str| {
        tracing::debug!(?level, facility, "{message}");
    })
    .on_statistics(|statistics: &Statistics| {
        // Emitted every "statistics.interval.ms", when that option is set
    })
    .on_offset_commit(|result: &KafkaResult<()>, partitions: &[TopicPartition]| {
        // Called with the result of every commit, including background and asynchronous ones
    });
```

The `on_log` callback replaces the default logging of librdkafka, which writes to `tracing` under the `librdkafka` target.

The `on_error`, `on_log` and `on_statistics` methods are also available on [connections](../advanced-usage/connections.md), where they apply to the producer and to every consumer of the connection. Each of them holds a single callback, so a consumer callback replaces the one of its connection. To receive these reports in several places, listen to the `StatisticsReported`, `KafkaErrorOccurred`, `PartitionsAssigned`, `PartitionsRevoked`, `OffsetsCommitted` and `OffsetCommitFailed` [events](../advanced-usage/events.md) instead. The `on_rebalance` method sets the rebalance callback, see [partition discovery](partition-discovery.md) for simpler ways to react to partition assignments. There is no OAuth bearer token refresh callback.
