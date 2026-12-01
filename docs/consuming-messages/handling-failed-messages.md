---
title: Handling failed messages
weight: 6
---

A message fails when its handler returns an error, or when the deserializer can't decode it. The consumer logs the error through its `Logger`. Inside an application, the default logger reports it through the application's error handler, the way failed jobs are reported, and logs retries as warnings. Outside an application, it writes to `tracing` under the `laravel_kafka` target. See [custom loggers](/advanced-usage/custom-loggers) to change this.

The consumer then calls the `failed` hook of the [consumer struct](/consuming-messages/creating-consumer#consumer-structs), or the `failed` method of the [handler type](/consuming-messages/message-handlers#handler-types). By default, `failed` returns the error again. Consumer functions and closures always use this default. What happens to the message next depends on how the consumer is configured.

If `failed` returns `Ok(())` instead, the message counts as handled: its offset is committed, and it is neither sent to the dead letter queue nor does it stop the consumer. If `failed` returns a different error, that error is logged too, and it is the one described in the dead letter queue headers.

## Default behavior

Without a dead letter queue, the consumer moves on to the next message and the offset of the failed message is committed. **The failed message is not consumed again**, so the default behavior is at most once delivery for messages whose handler fails.

This is not limited to auto commit mode. Kafka does not acknowledge messages individually: a committed offset is the position a consumer group resumes from in a partition. Skipping the commit of a failed message is not enough to consume it again, because committing any later message of the same partition moves that position past it. With auto commit enabled, librdkafka also commits the offset of every fetched message in the background, whether the handler succeeded or not.

Failed messages can be retried before they are handled as failed. After that, there are two ways to keep them from being lost: sending them to a dead letter queue, or stopping the consumer.

## Retrying failed messages

Failures caused by a temporary problem, such as a dependency that is briefly unavailable, can be retried. Declare the number of retries with the `retries` option, and the time to wait before each retry with `backoff`:

```rust no_run
use laravel_kafka::{ConsumerMessage, consumer};

#[consumer(topics = ["orders"], group_id = "orders-group", dlq, retries = 3, backoff = 1.seconds())]
pub async fn store_order(message: ConsumerMessage) -> laravel::Result<()> {
    Ok(())
}

fn main() {}
```

For a consumer built in code, use the `retry_failed_messages` method. It receives the number of retries and the time to wait before each retry, in milliseconds:

```rust no_run
use laravel_kafka::{self as kafka, ConsumerMessage};

async fn store_order(message: ConsumerMessage) -> laravel::Result<()> {
    Ok(())
}

async fn example() -> laravel_kafka::Result<()> {
    kafka::consumer(["orders"])
        .with_consumer_group_id("orders-group")
        .retry_failed_messages(3, 1000)
        .with_dlq()
        .with_handler(store_order)
        .build()?
        .consume()
        .await
}
```

When the handler fails, it is called again with the same message, up to the given number of times. Middlewares run again on every attempt. Once all retries are used, the message is handled as failed: the `failed` method is called, and the message is sent to the dead letter queue, stops the consumer, or is skipped, depending on the configuration. Retries also end early when the consumer is asked to stop, for instance by a termination signal. Messages that can't be deserialized are not retried, as decoding them again would fail the same way.

Some failures will never succeed no matter how many times the handler is called, such as a validation error or a database constraint violation. To retry only some of them, build the consumer in code and use `retry_failed_messages_when`. The attribute has no option for it. Its closure receives the `HandlerError`, and the message is retried only when it returns `true`. `HandlerError::is` tells you the type of the original error, even when it went through a `laravel::Error`:

```rust no_run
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
        .with_consumer_group_id("orders-group")
        .retry_failed_messages_when(3, 1000, |error: &HandlerError| error.is::<ServiceUnavailable>())
        .with_handler(reserve_stock);
}
```

The closure is called after each failed attempt. When it returns `false`, the remaining retries are skipped and the message is handled as failed right away.

The consumer waits during the backoff, so no other message is consumed while a message is being retried. Keep the total time spent retrying a message (the number of retries multiplied by the backoff, plus the time the handler takes) well below the `max.poll.interval.ms` consumer option, 5 minutes by default. A consumer that does not poll Kafka within that interval is removed from the consumer group. Longer outages are better handled by a dead letter queue or by stopping the consumer.

The package also has a `RetryableHandler`, which wraps a handler type and retries it with an exponential backoff (six retries starting at one second, by default). Prefer `retry_failed_messages`, which is aware of stop requests and of the retry condition.

## Sending failed messages to a dead letter queue

When a dead letter queue is configured, with the `dlq` option or with the `with_dlq` and `with_dlq_topic` methods, failed messages are published to the dead letter queue topic before their offsets are committed, and the consumer moves on to the next message. Inside a Laravel application, a `MessageSentToDlq` event is dispatched for each of them. See [configuring a dead letter queue](/consuming-messages/configuring-consumer-options) for details.

## Stopping the consumer on failure

If a failed message must be processed before any later message of the same partition, add the `stop_on_failure` option:

```rust no_run
use laravel_kafka::{ConsumerMessage, consumer};

#[consumer(topics = ["orders"], group_id = "orders-group", stop_on_failure)]
pub async fn store_order(message: ConsumerMessage) -> laravel::Result<()> {
    Ok(())
}

fn main() {}
```

For a consumer built in code, call `stop_on_failure`:

```rust no_run
use laravel_kafka::{self as kafka, ConsumerMessage};

async fn store_order(message: ConsumerMessage) -> laravel::Result<()> {
    Ok(())
}

async fn example() -> laravel_kafka::Result<()> {
    kafka::consumer(["orders"])
        .with_consumer_group_id("orders-group")
        .stop_on_failure(true)
        .with_handler(store_order)
        .build()?
        .consume()
        .await
}
```

When a message fails and there is no dead letter queue, the consumer is closed, leaving the consumer group, and `consume` returns `Error::StoppedOnFailure`, which makes the `kafka:consume` command fail. It holds the topic, partition and offset of the failed message, and the original error as `source`:

```rust no_run
use laravel_kafka::{self as kafka, ConsumerMessage, Error};

async fn store_order(message: ConsumerMessage) -> laravel::Result<()> {
    Ok(())
}

async fn example() -> laravel_kafka::Result<()> {
    let result = kafka::consumer(["orders"])
        .stop_on_failure(true)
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

The offset of the failed message is not committed, so the next consumer of its partition starts from the failed message. This works both in auto commit mode, where the offsets of the messages processed before the failure are committed when the consumer is closed, and in manual commit mode.

The consumer process is expected to exit, and to be restarted by a process monitor such as Supervisor. Keep in mind that messages are delivered at least once: a message can be processed again after a restart, so handlers should be idempotent. A message that always fails stops the consumer every time it is consumed, blocking its partition until the cause is fixed. Make sure your process monitor keeps restarting the consumer. Supervisor, for instance, considers a process that exits within `startsecs` seconds of starting as a failed start, and gives up after `startretries` failed starts. Finally, when a dead letter queue is also configured, failed messages are sent to it and the consumer does not stop. Stopping only happens for failures that can not be sent anywhere else.

Stopping the consumer is useful when a failure is temporary, like a database or a cache that is down, because the message can succeed once the consumer is restarted. A failure that is not temporary, like a message that can not be deserialized, would stop the consumer every time it is restarted. To stop only for some failures, build the consumer in code and use `stop_on_failure_when`. Its closure receives the error that made the message fail, and the consumer stops only when it returns `true`:

```rust no_run
use laravel_kafka::{self as kafka, ConsumerMessage, Error, HandlerError};

async fn store_order(message: ConsumerMessage) -> laravel::Result<()> {
    Ok(())
}

fn example() {
    let builder = kafka::consumer(["orders"])
        .with_consumer_group_id("orders-group")
        // Stop for every failure, except messages that can't be decoded.
        .stop_on_failure_when(|error: &HandlerError| {
            !matches!(error.downcast_ref::<Error>(), Some(Error::Deserialization(_)))
        })
        .with_handler(store_order);
}
```

When the closure returns `false`, the failed message is skipped, as it would be without `stop_on_failure`, and the consumer moves on to the next message. The closure receives the error returned while processing the message, not an error returned by the `failed` method, and it is not called when the message is sent to a dead letter queue.

With auto commit enabled, both stopping on failure and retrying failed messages set the `enable.auto.offset.store` option to `false`, and the consumer stores the offset of each message only after it is processed. This is what keeps librdkafka from committing the offset of a failed message in the background.

`retry_failed_messages_when` and `stop_on_failure_when` have no attribute option, so run a consumer that uses them from [your own command](/consuming-messages/class-structure#writing-your-own-consumer-command).

Messages of [queued consumers](/consuming-messages/queueable-handlers) are handled by a queue worker, which retries and fails them as jobs instead.
