---
title: Producing messages
weight: 1
---

To publish your messages to Kafka, use the `publish` function of the crate, imported as `kafka`, passing the topic the message should be published to:

```rust
use laravel_kafka as kafka;
use serde_json::json;

kafka::publish("topic-name")
    .with_body(json!({ "order_id": 1 }))
    .send()
    .await?;
```

This function returns a `laravel_kafka::PendingMessage` instance, which you can use to configure the message before sending it. Inside a Laravel application, it uses the `Factory` of the application, which handlers, commands and routes can also take as `Inject<Factory>`. Outside an application, it uses a global factory configured from the process environment, see [installation and setup](../installation-and-setup.md#using-the-package-without-the-framework).

```+parse
<x-sponsors.request-sponsor/>
```

### Asynchronous publishing

Messages are published asynchronously by default. Calling `send` queues the message on the producer, which delivers it in the background, so your request handlers don't wait for Kafka to acknowledge each message.

Every connection has a single producer, created the first time you publish a message and shared by every message published through that connection. Queued messages are flushed, which means the application waits until Kafka acknowledged them, at the following moments:

- Every second while the HTTP server, a queue worker or `kafka:consume` runs, and once more when they shut down. Your own commands declared with `with_ticks` flush every second as well.
- After each queued job is processed, so messages published by a job are delivered before the queue worker picks the next one.
- Before a consumer stores or commits the offset of a message, so messages published while handling it are delivered before it is committed, and are not lost if the consumer crashes in between. When one of the messages the handler published can't be delivered, the consumed message fails instead of being committed, see [handling failed messages](../consuming-messages/handling-failed-messages.md#messages-published-by-the-handler).
- When you call `kafka::flush()`, which waits until every message published through every connection is delivered.

A one off command that doesn't run the ticks, or a program that doesn't use the framework, must call `kafka::flush()` before it returns, or publish with [`publish_sync`](#synchronous-publishing):

```rust
use laravel_kafka as kafka;

kafka::flush().await?;
```

`kafka::flush()` returns the first error of the flush. When the package flushes after a job, on a tick or before a consumer stores an offset, there is nothing left to return the error to, so it is reported to your exception handler instead. Either way, the `laravel_kafka::events::CouldNotPublishMessage` event is dispatched as well.

Outside of consumers, a successful flush means every queued message was handled, not that every message was delivered. A message can still fail on its own, for instance when its topic does not exist or it is not acknowledged within the `message.timeout.ms` producer option. For each of those, a `laravel_kafka::events::MessageDeliveryFailed` event is dispatched, with the topic, partition, key, payload, error and id of the message:

```rust
use laravel::event::{Event, listener};
use laravel_kafka::events::MessageDeliveryFailed;

#[listener]
pub async fn log_delivery_failure(event: Event<MessageDeliveryFailed>) {
    tracing::error!(
        topic = %event.topic,
        id = ?event.message_identifier,
        error = %event.error,
        "Kafka message not delivered"
    );
}
```

### Synchronous publishing

If you need to know that a message was delivered before moving on, use the `publish_sync` function. The message is flushed as soon as it is sent, and `send` returns an `Error::CouldNotPublishMessage` error if it could not be delivered:

```rust
use laravel_kafka as kafka;
use serde_json::json;

kafka::publish_sync("topic-name")
    .with_body(json!({ "order_id": 1 }))
    .send()
    .await?;
```

### Publishing using another connection

Both functions use the default connection. To publish to another Kafka cluster, use the `connection` function, which returns a connection with the same `publish` and `publish_sync` methods:

```rust
use laravel_kafka as kafka;
use serde_json::json;

kafka::connection("analytics")
    .publish("page-views")
    .with_body(json!({ "path": "/" }))
    .send()
    .await?;
```

See the [connections](../advanced-usage/connections.md) documentation to learn how to configure connections.
