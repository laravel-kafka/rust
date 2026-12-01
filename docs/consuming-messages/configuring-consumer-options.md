---
title: Configuring consumer options
weight: 6
---

Consumers declared with `#[consumer]` set the most common options with the [attribute](/consuming-messages/creating-consumer#consumer-options). Consumers built in code set them with the methods of the `ConsumerBuilder`, which also has a few options the attribute doesn't.

### Configuring a dead letter queue

In Kafka, a Dead Letter Queue (or DLQ) is a regular topic in the cluster which acts as the destination for messages that could not be processed due to some error.

To send failed messages to a dead letter queue, add the `dlq` option. It names the dead letter queue after the first topic the consumer subscribes to, adding the `-dlq` suffix. To choose the name yourself, give it a topic:

```rust no_run
use laravel_kafka::{ConsumerMessage, consumer};

// The dead letter queue is "orders-dlq":
#[consumer(topics = ["orders"], dlq)]
pub async fn store_order(message: ConsumerMessage) {}

// Or, specifying the dead letter queue topic name:
#[consumer(topics = ["payments"], dlq = "your-dlq-topic-name")]
pub async fn store_payment(message: ConsumerMessage) {}

fn main() {}
```

The `--dlq` option of the `kafka:consume` command sets the dead letter queue topic too, replacing the declared one. For a consumer built in code, use the `with_dlq` or the `with_dlq_topic` method:

```rust no_run
use laravel_kafka as kafka;

fn example() {
    // The dead letter queue is "topic-dlq":
    let builder = kafka::consumer(["topic"]).with_dlq();

    // Or, specifying the dead letter queue topic name:
    let builder = kafka::consumer(["topic"]).with_dlq_topic("your-dlq-topic-name");
}
```

Both need at least one subscribed topic, so call them after `subscribe`. Otherwise, `build` returns an error.

Without a dead letter queue, messages whose handler fails are skipped and their offsets are committed. See [handling failed messages](/consuming-messages/handling-failed-messages) for the available options.

When a message is sent to the dead letter queue, it keeps its key, payload and headers, and the package adds three headers describing what happened to it:

| Header | Value |
|---|---|
| `kafka_throwable_message` | The error message. |
| `kafka_throwable_code` | The error code. |
| `kafka_throwable_class_name` | The name of the error type. |

The error code is the one set with `HandlerError::with_code`, and `0` when none was set. The type name is `HandlerError` for errors created with `HandlerError::msg`, and the full path of the original type (such as `my_app::orders::PaymentDeclined`) for any other error.

The message key comes from the `dlq_key` function of a [consumer struct](/consuming-messages/creating-consumer#consumer-structs), or the `producer_key` method of a [handler type](/consuming-messages/message-handlers#handler-types). Both return the key of the original message by default.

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

The package supports two commit modes for controlling when message offsets are committed to Kafka.

#### Auto commit (default)

With auto commit enabled, the consumer commits each message after your handler processes it. This is the default behavior, and the simplest to use. The `kafka:consume` command always uses it, unless the consumer declares `manual_commit`. For consumers built in code, it is controlled by the `KAFKA_AUTO_COMMIT` environment variable, or by `with_auto_commit`:

```rust no_run
use laravel_kafka::{self as kafka, ConsumerMessage};

fn example() {
    let builder = kafka::consumer(["orders"])
        .with_auto_commit(true) // Optional, as this is the default.
        .with_handler(|message: ConsumerMessage| async move {
            // Process your message.
            // The message is committed after the handler returns.
        });
}
```

To commit less often, commit in batches. The consumer then commits once every given number of messages, and when the max messages limit is reached. Declare the batch size with the `commit` option, pass it to `kafka:consume` with `--commit`, or set it on the builder:

```rust no_run
use laravel_kafka::{ConsumerMessage, consumer};

#[consumer(topics = ["orders"], commit = 100)]
pub async fn store_order(message: ConsumerMessage) {}

fn main() {}
```

```rust no_run
use laravel_kafka as kafka;

fn example() {
    let builder = kafka::consumer(["orders"]).with_commit_batch_size(100);
}
```

Commits that fail with a retryable error (such as a rebalance in progress) are retried up to six times by default. Change this with `with_max_commit_retries`.

#### Manual commit

With manual commit, you have full control over when messages are committed, which gives you stronger processing guarantees. Declare it with the `manual_commit` option (see [manual commit in handlers](/consuming-messages/message-handlers#manual-commit-in-handlers)), or call `with_manual_commit` on the builder:

```rust no_run
use laravel_kafka::{self as kafka, Consumer, ConsumerMessage};

async fn process_message(message: &ConsumerMessage) -> laravel::Result<()> {
    Ok(())
}

fn example() {
    let builder = kafka::consumer(["orders"])
        .with_manual_commit()
        .with_handler(|message: ConsumerMessage, consumer: Consumer| async move {
            match process_message(&message).await {
                // Commit the message synchronously.
                Ok(()) => consumer.commit(&message).await?,
                // Or not, when it fails.
                Err(error) => tracing::error!(%error, "Message processing failed"),
            }

            Ok(())
        });
}
```

#### When to use each mode

Auto commit suits simple use cases where losing a failed message is acceptable, and you want automatic offset management. Manual commit suits cases where you need guaranteed processing, complex error handling, or a custom commit strategy.

#### Available commit methods

In manual commit mode, handlers take the `Consumer` as an argument and call `commit` (synchronous) or `commit_async` (asynchronous). Both accept a message to commit its offset, `CommitOffsets::Current` to commit the offsets of the current assignment, or a list of `TopicPartition` values. See [manual commit in handlers](/consuming-messages/message-handlers#manual-commit-in-handlers).

### Configuring max messages to be consumed

If you want to consume a limited amount of messages, pass `--maxMessage` to `kafka:consume`, or use the `with_max_messages` method, to set the max number of messages the consumer handles before it stops:

```rust no_run
use laravel_kafka as kafka;

fn example() {
    let builder = kafka::consumer(["orders"]).with_max_messages(2);
}
```

### Configuring the max time a consumer can process messages

If you want to consume for a limited amount of time, pass `--maxTime` to `kafka:consume`, or use the `with_max_time` method, to set the max number of seconds the consumer runs. Zero, the default, means forever:

```rust no_run
use laravel_kafka as kafka;

fn example() {
    let builder = kafka::consumer(["orders"]).with_max_time(3600);
}
```

The consumer checks both limits after each message, or after each poll that received nothing, so it stops after the message it is handling.

### Setting Kafka configuration options

To set librdkafka configuration options on a consumer built in code, use `with_options`, passing pairs of option names and values, or `with_option`, passing the option name and its value. Values can be anything that implements `ToString`:

```rust no_run
use laravel_kafka as kafka;

fn example() {
    let builder = kafka::consumer(["orders"])
        .with_options([("session.timeout.ms", "10000"), ("fetch.min.bytes", "1024")]);

    // Or:
    let builder = kafka::consumer(["orders"]).with_option("enable.partition.eof", true);
}
```

Options that only apply to producers are left out of the consumer configuration, and options that only apply to consumers are left out of the producer used to send messages to the dead letter queue. Your options override the defaults of the package, except the SASL settings given to `with_sasl`, and `enable.auto.offset.store`, which the consumer sets itself when it [retries failed messages or stops on failure](/consuming-messages/handling-failed-messages).
