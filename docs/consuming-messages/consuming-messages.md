---
title: Consuming messages
weight: 8
---

Consumers declared with `#[consumer]` are built and consumed for you by the [`kafka:consume` command](/consuming-messages/class-structure). This page covers consumers built in code. Once the consumer builder is configured, call `build` to create the consumer. It returns an error if the configuration is invalid, for instance an empty topic name, or a dead letter queue without topics:

```rust no_run
use laravel_kafka::{self as kafka, ConsumerMessage};

async fn handle(message: ConsumerMessage) {
    // Handle the message.
}

fn example() -> laravel_kafka::Result<()> {
    let consumer = kafka::consumer(["orders"]).with_handler(handle).build()?;

    Ok(())
}
```

### Consuming the kafka messages

After building the consumer, call the `consume` method to consume the messages. It is async, and returns once the consumer stops:

```rust no_run
use laravel_kafka::{self as kafka, ConsumerMessage};

async fn handle(message: ConsumerMessage) {
    // Handle the message.
}

async fn example() -> laravel_kafka::Result<()> {
    let consumer = kafka::consumer(["orders"]).with_handler(handle).build()?;

    consumer.consume().await
}
```

The consumer handles one message at a time. It stops, and `consume` returns `Ok(())`, when it receives `SIGTERM`, `SIGINT` or `SIGQUIT` (Ctrl+C on Windows), when the max messages or max time limit is reached (see [configuring consumer options](/consuming-messages/configuring-consumer-options)), when the [restart signal](/advanced-usage/graceful-shutdown) changes, or when it is asked to stop. In every case, it finishes the message it is handling first. It returns an error when Kafka returns an error the consumer can't recover from, when a commit fails, or when a message fails and the consumer [stops on failure](/consuming-messages/handling-failed-messages#stopping-the-consumer-on-failure).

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

Inside a console command, give the consumer the console's shutdown signal instead, so Ctrl+C and `SIGTERM` stop it through the console's signal traps. See [consumer commands](/consuming-messages/class-structure#writing-your-own-consumer-command).

### Consumer events

Inside a Laravel application, the consumer dispatches events through the application's event dispatcher. They live in the `laravel_kafka::events` module:

| Event | Dispatched |
|---|---|
| `StartedConsumingMessage` | When a message is received, before it is deserialized and handled. |
| `MessageConsumed` | After a message is handled successfully. |
| `MessageSentToDlq` | After a failed message is sent to the dead letter queue. |

Listen for them like any other event:

```rust no_run
use std::process::ExitCode;

use laravel::Application;
use laravel::event::Event;
use laravel_kafka::KafkaServiceProvider;
use laravel_kafka::events::MessageConsumed;

async fn record_consumed_message(event: Event<MessageConsumed>) {
    tracing::info!(
        topic = event.message.topic_name(),
        offset = event.message.offset(),
        "Consumed a message"
    );
}

fn main() -> ExitCode {
    Application::configure()
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new());
        })
        .with_events(|events, _| {
            events.listen(record_consumed_message);
        })
        .run()
}
```

A failing listener is logged, and does not fail the message. Events are not dispatched outside a Laravel application. The [Kafka fake](/testing/fake) dispatches them too, so tests can check them with `laravel::event::fake()`.
