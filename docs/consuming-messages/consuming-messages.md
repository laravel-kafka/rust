---
title: Consuming messages
weight: 8
---

After configuring the consumer, call the `build` method to create it, and then the async `consume` method to start consuming messages:

```rust no_run
use laravel_kafka::{self as kafka, ConsumerMessage};

async fn handle(message: ConsumerMessage) {
    // Handle the message.
}

async fn example() -> laravel_kafka::Result<()> {
    let consumer = kafka::consumer(["topic"]).with_handler(handle).build()?;

    consumer.consume().await
}
```

`build` returns an error when the configuration is invalid, for instance an empty topic name, a dead letter queue without any topic to name it after, or a rebalance callback combined with the partition callbacks it replaces.

The consumer handles one message at a time. `consume` runs until the consumer is stopped, either by a [signal](/advanced-usage/graceful-shutdown), by the [handler](/advanced-usage/stopping-a-consumer), by one of the limits set with `stop_after_messages`, `stop_after_seconds` or `stop_when_empty`, by the [restart signal](/advanced-usage/running-consumers-in-production), or when a message [fails](/consuming-messages/handling-failed-messages) and there is no dead letter queue. In every case, it finishes the message it is handling first. It returns `Ok(())` when the consumer stopped normally, and an error when a message failed, or when Kafka returned an error the consumer can't recover from. Either way, the consumer is closed when `consume` returns, which commits the stored offsets in auto commit mode and leaves the consumer group right away.

Inside a Laravel application, a `ConsumerStarting` event is dispatched when the consumer starts, and a `ConsumerStopped` event when it stops. Its `reason` field is a `StopReason`, telling why the consumer stopped: `Requested`, `Signal`, `Restart`, `Empty`, `MessageLimit`, `TimeLimit` or `Failed`. See [events](/advanced-usage/events) for the other events.

Consumers declared with `#[consumer]` are run with the `laravel kafka:consume` command instead, see [consumer functions and structs](/consuming-messages/class-structure).

### Stopping the consumer from anywhere

The `Consumer` is cheap to clone, and every clone controls the same consumer. Call `stop_consuming` on any clone to stop it, from a handler or from another task:

```rust no_run
use laravel_kafka::{self as kafka, Consumer, ConsumerMessage};

async fn handle(message: ConsumerMessage, consumer: Consumer) {
    if message.header("last") == Some("true") {
        consumer.stop_consuming();
    }
}

async fn example() -> laravel_kafka::Result<()> {
    kafka::consumer(["orders"]).with_handler(handle).build()?.consume().await
}
```

### Stopping on your own signal

To stop the consumer when something else happens, use `consume_until`. It consumes like `consume`, and stops once the given future completes, after the message being handled. While it runs this way, the consumer doesn't listen for termination signals itself:

```rust no_run
use laravel_kafka::{self as kafka, ConsumerMessage};
use tokio::sync::oneshot;

async fn handle(message: ConsumerMessage) {
    // Handle the message.
}

async fn example(stop: oneshot::Receiver<()>) -> laravel_kafka::Result<()> {
    kafka::consumer(["orders"])
        .with_handler(handle)
        .build()?
        .consume_until(async move {
            let _ = stop.await;
        })
        .await
}
```

Inside a console command, give the consumer the console's shutdown signal instead, so Ctrl+C and `SIGTERM` stop it through the console's signal traps. See [writing your own consumer command](/consuming-messages/class-structure#writing-your-own-consumer-command).
