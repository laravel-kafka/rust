---
title: Configuring consumer options
weight: 6
---

The consumer builder, returned by `kafka::consumer()`, offers the following configuration options. Options shared by every consumer of a Kafka cluster belong in the [connection configuration](/advanced-usage/connections) instead. A consumer declared with `#[consumer]` sets the most common ones with its [options](/consuming-messages/class-structure#available-options), and any other one in its [`configure` function](/consuming-messages/class-structure#configuring-the-consumer-builder).

### Configuring a dead letter queue

In Kafka, a Dead Letter Queue (or DLQ) is a regular topic in the cluster which acts as the destination for messages that could not be processed due to some error.

To send failed messages to a dead letter queue, use the `with_dlq` method. It names the dead letter queue after the first topic the consumer subscribes to (or the topic of the first assigned partition), adding the `-dlq` suffix. The name is resolved when the consumer is built, so `with_dlq` can be called before `subscribe`. To choose the name yourself, use `with_dlq_topic`:

```rust no_run
use laravel_kafka as kafka;

fn example() {
    // The dead letter queue is "topic-dlq":
    let builder = kafka::consumer(["topic"]).with_dlq();

    // Or, specifying the dead letter queue topic name:
    let builder = kafka::consumer(["topic"]).with_dlq_topic("your-dlq-topic-name");
}
```

A consumer declared with `#[consumer]` uses the `dlq` option, as in `#[consumer(topics = ["topic"], dlq)]` or `#[consumer(topics = ["topic"], dlq = "your-dlq-topic-name")]`. When `with_dlq` has no topic to name the dead letter queue after, `build` returns an error.

Failed messages are published to the dead letter queue with the producer options of the consumer's connection, and the consumer waits for their delivery. If the dead letter queue can't be reached, the consumer stops without committing the offset of the message, so it is not lost.

Without a dead letter queue, the consumer stops when a message fails, without committing its offset. See [handling failed messages](/consuming-messages/handling-failed-messages) for the available options.

When a message is sent to the dead letter queue, it keeps its key, payload and headers, and the package adds three headers describing what happened to it:

| Header | Value |
|---|---|
| `kafka_throwable_message` | The error message. |
| `kafka_throwable_code` | The error code. |
| `kafka_throwable_class_name` | The name of the error type. |

The error code is the one set with `HandlerError::with_code`, and `0` when none was set. The type name is `HandlerError` for errors created with `HandlerError::msg`, and the full path of the original type (such as `my_app::orders::PaymentDeclined`) for any other error. Inside a Laravel application, a `MessageSentToDlq` event is dispatched for every message sent to the dead letter queue.

#### Adding context metadata to the dead letter queue

Sometimes you need additional information (context) in dead letter queue messages, such as ids, correlation keys or retry information. The PHP package reads it from exceptions implementing the `ContextAware` interface. Here, add it to the `HandlerError` you return, with `with_context`.

The consumer merges these headers, in order: the original message headers, the three headers described above, then the context of the error.

Using it inside a consumer:

```rust no_run
use laravel_kafka::{ConsumerMessage, HandlerError, consumer};

#[consumer(topics = ["orders"], dlq)]
pub async fn store_order(message: ConsumerMessage) -> laravel::Result<()> {
    let payload = message.body();

    // Simulate a failure.
    Err(HandlerError::msg("Order processing failed")
        .with_context("x-order-id", payload["order_id"].as_str().unwrap_or("unknown"))
        .with_context("x-user-id", payload["user_id"].as_str().unwrap_or("unknown"))
        .with_context("x-retry-count", "3")
        .into())
}

fn main() {}
```

The resulting dead letter queue headers look like this:

```text
kafka_throwable_message: Order processing failed
kafka_throwable_code: 0
kafka_throwable_class_name: HandlerError
x-order-id: 42
x-user-id: 7
x-retry-count: 3
```

To keep the type of your own error and still add context, wrap it with `HandlerError::new`:

```rust no_run
use laravel_kafka::{ConsumerMessage, HandlerError};

#[derive(Debug)]
struct PaymentDeclined;

impl std::fmt::Display for PaymentDeclined {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("The payment was declined")
    }
}

impl std::error::Error for PaymentDeclined {}

async fn handle(message: ConsumerMessage) -> laravel::Result<()> {
    Err(HandlerError::new(PaymentDeclined)
        .with_code(402)
        .with_context("x-order-id", message.key_str().unwrap_or_default())
        .into())
}
```

Header values are always strings. Context entries with an empty key are ignored, and the context overwrites original headers with the same name.

### Commit modes: auto vs manual

The package supports two commit modes for controlling when message offsets are committed to Kafka. Both deliver every message at least once, since failed messages are never committed unless they are sent to a dead letter queue or skipped on purpose.

#### Auto commit (default)

With auto commit, the offset of each message is stored after your handler processes it, and librdkafka commits the stored offsets in the background, every `auto.commit.interval.ms`, and when the consumer is closed. This is the default and simplest mode:

```rust no_run
use laravel_kafka::{self as kafka, ConsumerMessage};

fn example() {
    let builder = kafka::consumer(["orders"]).with_handler(|message: ConsumerMessage| async move {
        // Process your message. Its offset is stored once the handler returns.
    });
}
```

The `consumer.auto_commit` setting of the connection defines whether consumers use auto commit (`KAFKA_AUTO_COMMIT` for the default connection), and `with_auto_commit` overrides it for a single consumer.

#### Manual commit

With manual commit, the handler decides when offsets are committed, by calling the `commit` or `commit_async` methods of the consumer:

```rust no_run
use laravel_kafka::{self as kafka, Consumer, ConsumerMessage};

async fn process_message(message: &ConsumerMessage) -> laravel::Result<()> {
    Ok(())
}

async fn handle(message: ConsumerMessage, consumer: Consumer) -> laravel::Result<()> {
    process_message(&message).await?;

    consumer.commit(&message).await?;

    Ok(())
}

fn example() {
    let builder = kafka::consumer(["orders"]).with_manual_commit().with_handler(handle);
}
```

Let errors propagate from the handler. Handling the error of a failed message without returning it makes the consumer move on as if the message was processed.

See the [manual commit guide](/advanced-usage/manual-commit) for the available commit methods and patterns.

### Stopping after a number of messages or seconds

If you want to consume a limited amount of messages, use the `stop_after_messages` method, and to consume for a limited amount of time, use the `stop_after_seconds` method:

```rust no_run
use laravel_kafka as kafka;

fn example() {
    let builder = kafka::consumer(["orders"]).stop_after_messages(100);

    let builder = kafka::consumer(["orders"]).stop_after_seconds(3600);
}
```

The consumer checks both limits after each message, or after each poll that received nothing, so it stops after the message it is handling. The `kafka:consume` command sets them with its `--max-messages` and `--max-time` options. To stop once there are no messages left, see [stopping the consumer when there are no messages left](/advanced-usage/stop-consumer-after-last-message).

### Setting Kafka configuration options

To set librdkafka configuration options, use `with_options`, passing pairs of option names and values, or `with_option`, passing the option name and its value. Values can be anything that implements `ToString`:

```rust no_run
use laravel_kafka as kafka;

fn example() {
    let builder = kafka::consumer(["orders"])
        .with_options([("session.timeout.ms", "10000"), ("fetch.min.bytes", "1024")]);

    // Or:
    let builder = kafka::consumer(["orders"]).with_option("enable.partition.eof", true);
}
```

These options are applied after the options of the connection. Options that only apply to producers are left out of the consumer configuration, and options that only apply to consumers are left out of the producer used to send messages to the dead letter queue. In auto commit mode, the consumer always sets `enable.auto.offset.store` to `false` itself.

The builder also replaces a few settings of the connection for a single consumer: `with_brokers` sets the brokers, and `with_sasl` the SASL credentials (see [SASL authentication](/advanced-usage/sasl-authentication)).

### Configuration callbacks

librdkafka reports some information through callbacks, which you can register on the consumer builder:

```rust no_run
use laravel_kafka::rdkafka::Statistics;
use laravel_kafka::rdkafka::config::RDKafkaLogLevel;
use laravel_kafka::rdkafka::error::{KafkaError, KafkaResult};
use laravel_kafka::{self as kafka, TopicPartition};

fn example() {
    let builder = kafka::consumer(["orders"])
        .on_error(|error: &KafkaError, reason: &str| {
            tracing::error!(%error, "Kafka error: {reason}");
        })
        .on_log(|level: RDKafkaLogLevel, facility: &str, message: &str| {
            tracing::debug!(?level, facility, "{message}");
        })
        .on_statistics(|statistics: &Statistics| {
            // Emitted every "statistics.interval.ms", when that option is set.
        })
        .on_offset_commit(|result: &KafkaResult<()>, partitions: &[TopicPartition]| {
            // Called with the result of every commit, including background and asynchronous ones.
        });
}
```

The `on_log` callback replaces the default logging of librdkafka, which writes to `tracing` under the `librdkafka` target.

`on_error`, `on_log` and `on_statistics` are also available on [connections](/advanced-usage/connections), where they apply to the producer and to every consumer of the connection. Each of them holds a single callback, so a consumer callback replaces the one of its connection. To receive these reports in several places, listen to the `StatisticsReported`, `KafkaErrorOccurred`, `PartitionsAssigned`, `PartitionsRevoked`, `OffsetsCommitted` and `OffsetCommitFailed` [events](/advanced-usage/events) instead. The `on_rebalance` method sets the rebalance callback, see [partition discovery](/consuming-messages/partition-discovery) for simpler ways to react to partition assignments. The OAuth bearer token refresh callback of the PHP package is not available.
