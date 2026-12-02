---
title: Handling failed messages
weight: 6
---

A message fails when its handler returns an error, or when the deserializer can't decode it. Once the message is handled as failed, the error is logged through the consumer's [logger](/advanced-usage/custom-loggers), and reported through the application's error handler, the way failed jobs are reported. Outside an application, it is written to `tracing` under the `laravel_kafka` target. What happens to the message next depends on how the consumer is configured.

## Default behavior

Without a dead letter queue, the consumer stops when a message fails, and **the offset of the failed message is not committed**. The consumer is closed, leaving the consumer group, and `consume` returns `Error::StoppedOnFailure`, which makes the `kafka:consume` command fail. It holds the topic, partition and offset of the failed message, and the original error as `source`. The next consumer of the partition, including the same consumer once it is restarted, starts from the failed message, so failed messages are not lost.

```rust no_run
use laravel_kafka::{self as kafka, ConsumerMessage, Error};

async fn store_order(message: ConsumerMessage) -> laravel::Result<()> {
    Ok(())
}

async fn example() -> laravel_kafka::Result<()> {
    let result = kafka::consumer(["orders"])
        .with_group_id("orders-group")
        .with_handler(store_order)
        .build()?
        .consume()
        .await;

    if let Err(Error::StoppedOnFailure { topic, partition, offset, source }) = &result {
        tracing::error!(topic, partition, offset, error = %source, "The consumer stopped on a failed message");
    }

    result
}
```

The consumer process is expected to exit, and to be restarted by a process monitor such as Supervisor. Keep in mind that messages are delivered at least once: a message can be processed again after a restart, so handlers should be idempotent. A message that always fails stops the consumer every time it is consumed, blocking its partition until the cause is fixed, so use a dead letter queue to move such messages out of the way. Also make sure your process monitor keeps restarting the consumer. Supervisor, for instance, considers a process that exits within `startsecs` seconds of starting as a failed start, and gives up after `startretries` failed starts.

This works both in auto commit mode and in [manual commit](/advanced-usage/manual-commit) mode. In auto commit mode, the consumer sets the `enable.auto.offset.store` option to `false` and stores the offset of each message only after it is processed. This keeps librdkafka from committing the offset of a failed message in the background, which it would otherwise do as soon as the message is fetched.

Failed messages can be retried before they are handled as failed. After that, they can also be sent to a dead letter queue, or skipped.

## Retrying failed messages

Failures caused by a temporary problem, such as a dependency that is briefly unavailable, can be retried with the `retry_failed_messages` method. It receives the number of retries and the time to wait before each retry, as a `Duration` or a `Span`:

```rust no_run
use laravel::time::ToSpan;
use laravel_kafka::{self as kafka, ConsumerMessage};

async fn store_order(message: ConsumerMessage) -> laravel::Result<()> {
    Ok(())
}

fn example() {
    let builder = kafka::consumer(["orders"])
        .with_group_id("orders-group")
        .retry_failed_messages(3, 1.seconds())
        .with_dlq()
        .with_handler(store_order);
}
```

A consumer declared with `#[consumer]` uses the `retries` and `backoff` options instead:

```rust no_run
use laravel_kafka::{ConsumerMessage, consumer};

#[consumer(topics = ["orders"], group = "orders-group", retries = 3, backoff = 1.seconds(), dlq)]
pub async fn store_order(message: ConsumerMessage) -> laravel::Result<()> {
    Ok(())
}

fn main() {}
```

When the handler returns an error, it is called again with the same message, up to the given number of times. Middlewares run again on every attempt. The `attempts` method of the message returns how many times the handler was called with it, including the current call:

```rust no_run
use laravel_kafka::ConsumerMessage;

async fn store_order(message: ConsumerMessage) -> laravel::Result<()> {
    if message.attempts() > 1 {
        tracing::info!(offset = message.offset(), "Retrying the message");
    }

    Ok(())
}
```

Once all retries are used, the message is handled as failed: the [failure callbacks](#being-notified-of-failed-messages) are called, and the message is sent to the dead letter queue, stops the consumer, or is skipped, depending on the configuration. Retries also end early when the consumer is asked to stop, for instance by a termination signal. Messages that can't be deserialized are not retried, as decoding them again would fail the same way.

Some failures will never succeed no matter how many times the handler is called, such as a validation error or a database constraint violation. To retry only some of them, use `retry_failed_messages_when`. Its closure receives the `HandlerError`, and the message is retried only when it returns `true`. `HandlerError::is` tells you the type of the original error, even when it went through a `laravel::Error`:

```rust no_run
use laravel::time::ToSpan;
use laravel_kafka::{self as kafka, ConsumerMessage, HandlerError};

#[derive(Debug)]
struct ServiceUnavailable;

impl std::fmt::Display for ServiceUnavailable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("The inventory service is unavailable")
    }
}

impl std::error::Error for ServiceUnavailable {}

async fn reserve_stock(message: ConsumerMessage) -> laravel::Result<()> {
    Err(ServiceUnavailable.into())
}

fn example() {
    let builder = kafka::consumer(["orders"])
        .with_group_id("orders-group")
        .retry_failed_messages_when(3, 1.seconds(), |error: &HandlerError| error.is::<ServiceUnavailable>())
        .with_handler(reserve_stock);
}
```

The closure is called after each failed attempt. When it returns `false`, the remaining retries are skipped and the message is handled as failed right away. The attribute has no option for it, so a consumer struct calls `retry_failed_messages_when` from its [`configure` function](/consuming-messages/class-structure#configuring-the-consumer-builder).

To wait longer before each retry, pass a list of backoffs instead. Each retry waits for the value at its position, and the last value is used for the remaining retries:

```rust no_run
use laravel::time::ToSpan;
use laravel_kafka::{self as kafka, ConsumerMessage};

async fn store_order(message: ConsumerMessage) -> laravel::Result<()> {
    Ok(())
}

fn example() {
    let builder = kafka::consumer(["orders"])
        .retry_failed_messages(5, [1.seconds(), 5.seconds(), 10.seconds()])
        .with_handler(store_order);
}
```

The consumer waits during the backoff, so no other message is consumed while a message is being retried. Keep the total time spent retrying a message (the number of retries multiplied by the backoff, plus the time the handler takes) well below the `max.poll.interval.ms` consumer option, 5 minutes by default. A consumer that does not poll Kafka within that interval is removed from the consumer group. Longer outages are better handled by a dead letter queue or by letting the consumer stop.

## Sending failed messages to a dead letter queue

When a dead letter queue is configured, with `with_dlq`, `with_dlq_topic` or the `dlq` option, failed messages are published to the dead letter queue topic before their offsets are committed, and the consumer moves on to the next message instead of stopping. See [configuring a dead letter queue](/consuming-messages/configuring-consumer-options#configuring-a-dead-letter-queue) for details.

## Skipping failed messages

If losing a failed message is acceptable, use the `skip_failed_messages` method, or the `skip_failed_messages` option of `#[consumer]`. The consumer then commits the offset of the failed message and moves on to the next one, so **the failed message is not consumed again**:

```rust no_run
use laravel_kafka::{self as kafka, ConsumerMessage};

async fn store_page_view(message: ConsumerMessage) -> laravel::Result<()> {
    Ok(())
}

fn example() {
    let builder = kafka::consumer(["page-views"])
        .with_group_id("analytics")
        .skip_failed_messages()
        .with_handler(store_page_view);
}
```

A `MessageSkipped` event is dispatched for every skipped message, with the message and the error that made it fail, so you can monitor them:

```rust no_run
use std::process::ExitCode;

use laravel::Application;
use laravel::event::Event;
use laravel_kafka::KafkaServiceProvider;
use laravel_kafka::events::MessageSkipped;

async fn log_skipped_message(event: Event<MessageSkipped>) {
    tracing::warn!(
        topic = event.message.topic_name(),
        offset = event.message.offset(),
        error = %event.error,
        "Kafka message skipped"
    );
}

fn main() -> ExitCode {
    Application::configure()
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new());
        })
        .with_events(|events, _| {
            events.listen(log_skipped_message);
        })
        .run()
}
```

When a dead letter queue is also configured, failed messages are sent to it instead of being skipped.

Skipping is useful when a failure is permanent, like a message that can not be deserialized, which would stop the consumer every time it is restarted. A failure that is temporary, like a database or a cache that is down, is better handled by stopping the consumer, because the message can succeed once the consumer is restarted. To skip only some failures, use `skip_failed_messages_when`. Its closure receives the error that made the message fail, and the message is skipped only when it returns `true`:

```rust no_run
use laravel_kafka::{self as kafka, ConsumerMessage, Error, HandlerError};

async fn store_order(message: ConsumerMessage) -> laravel::Result<()> {
    Ok(())
}

fn example() {
    let builder = kafka::consumer(["orders"])
        .with_group_id("orders-group")
        // Skip the messages that can't be decoded, and stop for any other failure.
        .skip_failed_messages_when(|error: &HandlerError| {
            matches!(error.downcast_ref::<Error>(), Some(Error::Deserialization(_)))
        })
        .with_handler(store_order);
}
```

When the closure returns `false`, the consumer stops, as it would without `skip_failed_messages`. The closure receives the error returned while processing the message, not an error returned by a failure callback, and it is not called when the message is sent to a dead letter queue.

## Being notified of failed messages

To run some code when a message is handled as failed, once its retries are used, add a `failed` function to a [consumer struct](/consuming-messages/class-structure#consumer-structs):

```rust no_run
use laravel_kafka::{ConsumerMessage, HandlerError, consumer};

pub struct StoreOrder;

#[consumer(topics = ["orders"], dlq)]
impl StoreOrder {
    async fn handle(message: ConsumerMessage) -> laravel::Result<()> {
        Ok(())
    }

    async fn failed(message: &ConsumerMessage, error: &HandlerError) {
        tracing::error!(offset = message.offset(), %error, "Couldn't store the order");
    }
}

fn main() {}
```

A [handler type](/consuming-messages/message-handlers#handler-types) overrides the `failed` method of the `Handler` trait instead. When building a consumer yourself, use the `on_message_failed` method of the consumer builder:

```rust no_run
use laravel_kafka::{self as kafka, ConsumerMessage, HandlerError};

async fn store_order(message: ConsumerMessage) -> laravel::Result<()> {
    Ok(())
}

fn example() {
    let builder = kafka::consumer(["orders"])
        .on_message_failed(|message: &ConsumerMessage, error: &HandlerError| {
            tracing::error!(offset = message.offset(), %error, "Couldn't store the order");
        })
        .with_handler(store_order);
}
```

The callbacks run before the message is sent to the dead letter queue, skipped, or stops the consumer, and they can't change what happens to it. An error returned by `failed` is reported, and the message is handled as usual.

To be notified of the failed messages of every consumer, listen to the `MessageFailed` [event](/advanced-usage/events), which is dispatched right before the failure callbacks are called. The `RetryingMessage` event is dispatched before each retry.

Messages of [queued consumers](/consuming-messages/queueable-handlers) are handled by a queue worker, which retries and fails them as jobs instead.
