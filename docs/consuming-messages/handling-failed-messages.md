---
title: Handling failed messages
weight: 6
---

When a message handler returns an error, or the deserializer can't decode the message, the error is reported through the application's error handler, once its retries are used. It is reported in a `kafka` tracing span holding the consumer, connection, group, topic, partition, offset and attempts of the failed message, so the log line of the report carries them, without the payload of the message, which may hold personal data. The error is reported as the handler returned it, so like any reported error, it is not logged when the error handler ignores its type, for instance one added with `dont_report`. The `MessageFailed` [event](../advanced-usage/events.md) is dispatched for every failed message, whether it is reported or not, and retries dispatch the `RetryingMessage` event without being logged. Outside an application, the error is logged once with [tracing](https://crates.io/crates/tracing), under the `laravel_kafka` target, with the same fields. What happens to the message next depends on how the consumer is configured.

```+parse
<x-sponsors.request-sponsor/>
```

## Default behavior

Without a dead letter queue, the consumer stops when a message fails, and **the offset of the failed message is not committed**. The consumer is closed, leaving the consumer group, and `consume` returns an `Error::StoppedOnFailure`, which makes the `kafka:consume` command fail. It holds the `topic`, `partition` and `offset` of the failed message, the original error as its `source`, and whether the consumer reported that error to the error handler of your application as `reported`, so it is not reported twice. The next consumer of the partition, including the same consumer once it is restarted, starts from the failed message, so failed messages are not lost.

```rust
use laravel_kafka::{self as kafka, ConsumerMessage};

let consumer = kafka::consumer(["orders"])
    .with_group_id("orders-group")
    .with_handler(|message: ConsumerMessage| async move {
        // Store the order...
    })
    .build()?;

consumer.consume().await?; // Returns an Error::StoppedOnFailure when a message fails
```

The consumer process is expected to exit, and to be restarted by a process monitor such as Supervisor. Keep in mind that:

- Messages are delivered at least once. A message can be processed again after a restart, so handlers should be idempotent.
- A message that always fails stops the consumer every time it is consumed, blocking its partition until the cause is fixed. Use a dead letter queue to move such messages out of the way.
- Make sure your process monitor keeps restarting the consumer. Supervisor, for instance, considers a process that exits within `startsecs` seconds of starting as a failed start, and gives up after `startretries` failed starts.

This works both in auto commit mode and in [manual commit](../advanced-usage/manual-commit.md) mode. In auto commit mode, the consumer sets the `enable.auto.offset.store` option to `false` and stores the offset of each message only after it is processed. This keeps librdkafka from committing the offset of a failed message in the background, which it would otherwise do as soon as the message is fetched.

Failed messages can be retried before they are handled as failed. After that, they can also be sent to a dead letter queue, or skipped.

## Messages published by the handler

Delivering the messages a handler publishes is part of handling a message. Once the handler returns, the consumer waits until they are delivered. When Kafka does not deliver one of them, for instance because its topic name is invalid, the application is not allowed to write to that topic, the message is too large for the topic or it was not acknowledged within the `message.timeout.ms` producer option, the message fails as if the handler had returned the `Error::MessageNotDelivered` of the delivery, so its offset is not committed while the messages it published are lost. The failure is not reported again when the messages are flushed, even when a flush runs before the handler returns, such as the one after a job the handler runs synchronously. The `code` method of the `HandlerError` returns the librdkafka error code, and the error message names the topic of the message that was not delivered.

The failed message is then retried, sent to the dead letter queue, skipped or stops the consumer, like any other failed message. A retry calls the handler again, which publishes its messages again, including the ones delivered in a previous attempt, so their consumers may receive them twice.

When the messages are still waiting to be delivered after the flush timeout of their connection, Kafka is unavailable or too slow, and the next message would fail the same way. The consumer then stops right away with an `Error::StoppedOnFailure` holding the `Error::CouldNotPublishMessage` of the flush, without committing the message, instead of retrying it or handling it as failed.

When the handler commits the message itself with `commit` or `commit_async`, the messages it published are delivered first, and the commit returns the same error, without committing, when one of them can't be delivered. The message fails even when the handler ignores that error.

Only the messages published by the task running the handler, on any connection, are checked. Other tasks may publish on the same connections while the consumer handles a message, for instance the HTTP requests of the same application, and their failures don't fail the message, even when they are delivered at the same time. This also means that the messages published by a task the handler spawns, with `tokio::spawn` for instance, are not checked: they are still delivered before the offset is stored, but a failure to deliver one of them is only reported to your exception handler, as a `MessageNotDelivered` error. Await the work in the handler itself for it to count. Messages published by the `failed` function of the handler, by the `on_message_failed` callbacks, or by listeners of events such as `MessageFailed`, are not checked either. Messages published in a [transaction](../producing-messages/configuring-producers.md#transactions) are not checked, as `transaction` already returns an error when one of them is not delivered, and a transaction that succeeds when it is retried must not fail the message.

To keep consuming when the messages a handler publishes can't be delivered, while stopping on other failures, skip them:

```rust
use laravel_kafka::{self as kafka, ConsumerMessage, Error, HandlerError};

let consumer = kafka::consumer(["orders"])
    .with_group_id("orders-group")
    .skip_failed_messages_when(|error: &HandlerError| {
        matches!(error.downcast_ref::<Error>(), Some(Error::MessageNotDelivered(_)))
    })
    .with_handler(|message: ConsumerMessage| async move {
        // Store the order and publish an invoice...
    })
    .build()?;
```

## Retrying failed messages

Failures caused by a temporary problem, such as a dependency that is briefly unavailable, can be retried with the `retry_failed_messages` method. It receives the number of retries and the time to wait before each retry, as a `Duration` or a `Span`:

```rust
use laravel::time::ToSpan;
use laravel_kafka::{self as kafka, ConsumerMessage};

let consumer = kafka::consumer(["orders"])
    .with_group_id("orders-group")
    .retry_failed_messages(3, 1.seconds())
    .with_dlq()
    .with_handler(|message: ConsumerMessage| async move {
        // Store the order...
    })
    .build()?;
```

A consumer declared with `#[consumer]` uses its `tries` and `backoff` options instead, which follow the conventions of queued jobs: `tries` is the total number of attempts, including the first one, so `#[consumer(topics = ["orders"], tries = 4, backoff = 1.seconds())]` is the same as `retry_failed_messages(3, 1.seconds())`. It defaults to `1`, which does not retry failed messages, and must be at least `1`. To retry only some errors with `retry_failed_messages_when`, described below, call it from the [`configure` function](class-structure.md#configuring-the-consumer-builder) of a consumer struct. It replaces the `tries` and `backoff` options, and takes the number of retries rather than tries.

When the handler returns an error, it is called again with the same message, up to the given number of times. Middlewares run again on every attempt. The `attempts` method of the message returns how many times the handler was called with it, including the current call, so with the `tries` option, the last attempt is the one where `attempts` equals `tries`:

```rust
use laravel_kafka::ConsumerMessage;

async fn store_order(message: ConsumerMessage) -> laravel::Result<()> {
    if message.attempts() > 1 {
        tracing::info!(offset = message.offset(), "Retrying message");
    }

    // ...

    Ok(())
}
```

Once all retries are used, the message is handled as failed: the [failure callbacks](#being-notified-of-failed-messages) are called, and the message is sent to the dead letter queue, stops the consumer, or is skipped, depending on the configuration. Retries also end early when the consumer is asked to stop, for instance by a termination signal. Messages that can't be deserialized are not retried, as decoding them again would fail the same way.

Some failures will never succeed no matter how many times the handler is called, such as a validation error or a database constraint violation. To retry only some of them, use the `retry_failed_messages_when` method. Its closure receives the `HandlerError`, and the message is retried only when the closure returns `true`. The `is` method of the error tells the type of the original error, even when it went through a `laravel::Error`:

```rust
use laravel::time::ToSpan;
use laravel_kafka::{self as kafka, ConsumerMessage, HandlerError};

let consumer = kafka::consumer(["orders"])
    .with_group_id("orders-group")
    .retry_failed_messages_when(3, 1.seconds(), |error: &HandlerError| error.is::<std::io::Error>())
    .with_handler(|message: ConsumerMessage| async move {
        // Store the order...
    })
    .build()?;
```

The closure is called after each failed attempt. When it returns `false`, the remaining retries are skipped and the message is handled as failed right away. The attribute has no option for it, so a consumer struct calls `retry_failed_messages_when` in its [`configure` function](class-structure.md#configuring-the-consumer-builder).

To wait longer before each retry, pass a list of backoffs instead. Each retry waits for the value at its position, and the last value is used for the remaining retries:

```rust
use laravel::time::ToSpan;
use laravel_kafka::{self as kafka, ConsumerMessage};

let consumer = kafka::consumer(["orders"])
    .retry_failed_messages(5, [1.seconds(), 5.seconds(), 10.seconds()])
    .with_handler(|message: ConsumerMessage| async move {
        // Store the order...
    })
    .build()?;
```

The consumer waits during the backoff, so no other message is consumed while a message is being retried. Keep the total time spent retrying a message (the number of retries multiplied by the backoff, plus the time the handler takes) well below the `max.poll.interval.ms` consumer option, 5 minutes by default. A consumer that does not poll Kafka within that interval is removed from the consumer group. Longer outages are better handled by a dead letter queue or by letting the consumer stop.

## Sending failed messages to a dead letter queue

When a dead letter queue is configured with `with_dlq`, `with_dlq_topic` or the `dlq = "orders-dlq"` option, failed messages are published to the dead letter queue topic before their offsets are committed, and the consumer moves on to the next message instead of stopping. See [configuring a dead letter queue](configuring-consumer-options.md#configuring-a-dead-letter-queue) for details.

A consumer declared with `#[consumer]` names the dead letter queue topic with the `dlq` option, as in `#[consumer(topics = ["orders"], dlq = "orders-dlq")]`, or calls `with_dlq()` from the `configure` function of a consumer struct to name it after the first topic. A blank topic is rejected: the attribute doesn't compile with `dlq = ""`, and `with_dlq_topic` and `ConsumerOptions::dlq_topic` make `build` return `Error::InvalidArgument`.

## Skipping failed messages

If losing a failed message is acceptable, use the `skip_failed_messages` method, or the `skip_failed_messages` option of a `#[consumer]` function. The consumer then commits the offset of the failed message and moves on to the next one, so **the failed message is not consumed again**:

```rust
use laravel_kafka::{self as kafka, ConsumerMessage};

let consumer = kafka::consumer(["page-views"])
    .with_group_id("analytics")
    .skip_failed_messages()
    .with_handler(|message: ConsumerMessage| async move {
        // Store the page view...
    })
    .build()?;
```

A `laravel_kafka::events::MessageSkipped` event is dispatched for every skipped message, with the message and the error that made it fail, so you can monitor them:

```rust
use laravel::event::{Event, listener};
use laravel_kafka::events::MessageSkipped;

#[listener]
async fn log_skipped_message(event: Event<MessageSkipped>) {
    tracing::warn!(
        topic = event.message.topic_name(),
        offset = event.message.offset(),
        error = %event.error,
        "Kafka message skipped"
    );
}
```

When a dead letter queue is also configured, failed messages are sent to it instead of being skipped.

Skipping is useful when a failure is permanent, like a message that can not be deserialized, which would stop the consumer every time it is restarted. A failure that is temporary, like a database or a cache that is down, is better handled by stopping the consumer, because the message can succeed once the consumer is restarted. To skip only some failures, use the `skip_failed_messages_when` method. Its closure receives the error that made the message fail, and the message is skipped only when the closure returns `true`:

```rust
use laravel_kafka::{self as kafka, ConsumerMessage, Error, HandlerError};

let consumer = kafka::consumer(["orders"])
    .with_group_id("orders-group")
    .skip_failed_messages_when(|error: &HandlerError| {
        matches!(error.downcast_ref::<Error>(), Some(Error::Deserialization(_)))
    })
    .with_handler(|message: ConsumerMessage| async move {
        // Store the order...
    })
    .build()?;
```

When the closure returns `false`, the consumer stops, as it would without `skip_failed_messages`. The closure is called once per failed message, after its retries are used. It receives the error returned while processing the message, not an error returned by a failure callback, and it is not called when the message is sent to a dead letter queue.

[Consumer structs](class-structure.md#consumer-structs) decide it with their `should_skip_failed_message` function, which receives the error the same way, and is passed to `skip_failed_messages_when`. Without it, failed messages are not skipped:

```rust
use laravel_kafka::{ConsumerMessage, Error, HandlerError, consumer};

pub struct StoreOrder;

#[consumer(topics = ["orders"])]
impl StoreOrder {
    async fn handle(message: ConsumerMessage) -> laravel::Result<()> {
        // Store the order...

        Ok(())
    }

    fn should_skip_failed_message(error: &HandlerError) -> bool {
        matches!(error.downcast_ref::<Error>(), Some(Error::Deserialization(_)))
    }
}
```

Return `true` to skip every failed message, like `skip_failed_messages()`. Consumer structs don't take the `skip_failed_messages` option of the attribute, so the function is the one place that decides it.

## Being notified of failed messages

To run some code when a message is handled as failed, once its tries are used, add a `failed` function to a [consumer struct](class-structure.md#consumer-structs):

```rust
use laravel_kafka::{ConsumerMessage, HandlerError};

async fn failed(message: &ConsumerMessage, error: &HandlerError) {
    tracing::error!(offset = message.offset(), %error, "Couldn't store the order");
}
```

A [handler type](message-handlers.md#handler-types) implements the `failed` method of the `Handler` trait instead. When building a consumer yourself, use the `on_message_failed` method of the consumer builder:

```rust
use laravel_kafka::{self as kafka, ConsumerMessage, HandlerError};

let consumer = kafka::consumer(["orders"])
    .on_message_failed(|message: &ConsumerMessage, error: &HandlerError| {
        // ...
    })
    .with_handler(|message: ConsumerMessage| async move {
        // Store the order...
    })
    .build()?;
```

The callbacks run before the message is sent to the dead letter queue, skipped, or stops the consumer, and they can't change what happens to it. An error returned by the `failed` function is reported with the same context as the failed message, and the message is handled as usual.

To be notified of the failed messages of every consumer, listen to the `MessageFailed` [event](../advanced-usage/events.md), which is dispatched right before the failure callbacks are called. The `RetryingMessage` event is dispatched before each retry.

Messages of [queued consumers](queueable-handlers.md) are retried and failed by the queue worker instead. Their jobs deliver the messages the handler publishes the same way, so a message Kafka does not deliver fails the job.
