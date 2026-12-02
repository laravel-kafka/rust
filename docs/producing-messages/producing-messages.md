---
title: Producing messages
weight: 1
---

To publish your messages to Kafka, import the crate as `kafka` and call its `publish` function, passing the topic the message should be published to:

```rust no_run
use laravel_kafka as kafka;
use serde_json::json;

async fn example() -> laravel_kafka::Result<()> {
    kafka::publish("topic-name")
        .with_body(json!({ "order_id": 1 }))
        .send()
        .await?;

    Ok(())
}
```

This function returns a `PendingMessage`, which you can use to configure the message before sending it. The following pages describe its methods.

Inside a Laravel application that registers the `KafkaServiceProvider`, the crate's functions use the application's `Factory`, built from the application's configuration and services, so `publish` uses the default connection of the `KafkaConfig` section. Outside an application, they use a global factory configured from the process environment. See [installation and setup](/installation-and-setup).

### Asynchronous publishing

Messages are published asynchronously by default. Calling `send` queues the message on the producer, which delivers it in the background, so your request handlers don't wait for Kafka to acknowledge each message.

Every connection has a single producer, created the first time you publish a message and shared by every message published through that connection. Inside an application, queued messages are flushed, which means the application waits until Kafka acknowledged them, at four moments.

The first is after each queued job is processed, so messages published by a job are delivered before the queue worker picks the next one. The second is every second while the HTTP server, a queue worker or `kafka:consume` runs, and once more when they shut down: the provider registers a tick, and ticks also run in your own commands declared with `with_ticks`. The third is before a consumer stores or commits the offset of a message, so messages published while handling it are delivered before it is committed, and are not lost if the consumer crashes in between. The last is when you call `kafka::flush()`, which waits until every message published through every connection is delivered.

A one off command that doesn't run the ticks, or a program that doesn't use the framework, must call `kafka::flush()` before it returns, or publish with `publish_sync` (described below), so the queued messages are delivered:

```rust no_run
use laravel_kafka as kafka;
use serde_json::json;

async fn publish_orders() -> laravel_kafka::Result<()> {
    for id in 1..=100 {
        kafka::publish("orders")
            .with_body(json!({ "id": id }))
            .send()
            .await?;
    }

    kafka::flush().await?;

    Ok(())
}
```

`kafka::flush()` returns the first error of the flush. When the package flushes after a job, on a tick or before a consumer stores an offset, there is nothing to return the error to, so it is reported to your exception handler instead. Either way, a failed flush dispatches the `CouldNotPublishMessage` event.

A successful flush means every queued message was handled, not that every message was delivered. A message can still fail on its own, for instance when its topic does not exist or it is not acknowledged within the `message.timeout.ms` producer option. For each of those, a `MessageDeliveryFailed` event is dispatched, with the topic, partition, key, payload, error and id of the message:

```rust no_run
use laravel::Application;
use laravel::event::Event;
use laravel::foundation::ApplicationBuilder;
use laravel_kafka::KafkaServiceProvider;
use laravel_kafka::events::MessageDeliveryFailed;

pub async fn log_delivery_failure(event: Event<MessageDeliveryFailed>) {
    tracing::error!(
        topic = %event.topic,
        id = ?event.message_identifier,
        error = %event.error,
        "Kafka message not delivered"
    );
}

pub fn configure() -> ApplicationBuilder {
    Application::configure()
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new());
        })
        .with_events(|events, _| {
            events.listen(log_delivery_failure);
        })
}
```

### Synchronous publishing

If you need to know that a message was delivered before moving on, use the `publish_sync` function. The message is flushed as soon as it is sent, and `send` returns `Error::CouldNotPublishMessage` if it could not be delivered:

```rust no_run
use laravel_kafka as kafka;
use serde_json::json;

async fn example() -> laravel_kafka::Result<()> {
    kafka::publish_sync("topic-name")
        .with_body(json!({ "order_id": 1 }))
        .send()
        .await?;

    Ok(())
}
```

### Publishing using another connection

Both functions use the default connection. To publish to another Kafka cluster, use the `connection` function. The connection has the same `publish` and `publish_sync` methods:

```rust no_run
use laravel_kafka as kafka;
use serde_json::json;

async fn example() -> laravel_kafka::Result<()> {
    kafka::connection("analytics")
        .publish("page-views")
        .with_body(json!({ "path": "/" }))
        .send()
        .await?;

    Ok(())
}
```

See the [connections](/advanced-usage/connections) documentation to learn how to configure connections.

### Using the factory

Handlers, commands and routes can also take the factory as `Inject<Factory>`. It's the same factory `kafka::publish` uses, so pick the one you prefer:

```rust no_run
use laravel::container::Inject;
use laravel_kafka::Factory;
use serde_json::json;

async fn ship_order(factory: Inject<Factory>) -> laravel::Result<()> {
    factory
        .publish("orders-shipped")
        .with_body(json!({ "id": 1 }))
        .send()
        .await?;

    Ok(())
}
```
