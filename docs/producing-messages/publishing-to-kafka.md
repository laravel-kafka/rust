---
title: Publishing to kafka
weight: 5
---

After configuring all your message options, use the `send` method to send the message to Kafka. It consumes the pending message:

```rust no_run
use laravel_kafka as kafka;
use serde_json::json;

async fn example() -> laravel_kafka::Result<()> {
    kafka::publish("topic")
        .with_key("kafka-key")
        .with_headers([("header-key", "header-value")])
        .with_body(json!({ "key": "value" }))
        .send()
        .await?;

    Ok(())
}
```

The `publish` function queues the message, and it is delivered in the background. If you need to wait until the message is delivered, use `publish_sync` instead:

```rust no_run
use laravel_kafka as kafka;
use serde_json::json;

async fn example() -> laravel_kafka::Result<()> {
    kafka::publish_sync("topic")
        .with_key("kafka-key")
        .with_body(json!({ "key": "value" }))
        .send()
        .await?;

    Ok(())
}
```

You can also wait for every queued message to be delivered at any moment by calling `kafka::flush()`. See [producing messages](/producing-messages/producing-messages#asynchronous-publishing) for when the package flushes the queued messages for you.

`send` returns a `laravel_kafka::Result<()>`. A message started with `publish_sync` returns `Error::CouldNotPublishMessage` when it can not be delivered, with the librdkafka error code when there is one. Inside a Laravel handler, command or route, `?` converts the error into a `laravel::Error`:

```rust no_run
use laravel_kafka as kafka;
use serde_json::json;

async fn place_order() -> laravel::Result<&'static str> {
    kafka::publish_sync("orders")
        .with_body(json!({ "id": 1 }))
        .send()
        .await?;

    Ok("placed")
}
```

To publish many messages through a producer you hold, see [sending multiple messages with the same producer](/advanced-usage/sending-multiple-messages-with-the-same-producer).

Inside a Laravel application, producers dispatch the `PublishingMessage` and `MessagePublished` events through the application's event dispatcher when a message is queued, `MessageDelivered` or `MessageDeliveryFailed` once Kafka reports its delivery, and `CouldNotPublishMessage` when a flush fails. Listen for them like any other event, with `with_events` (see [events](/advanced-usage/events) for every event the package dispatches):

```rust no_run
use std::process::ExitCode;

use laravel::Application;
use laravel::event::Event;
use laravel_kafka::KafkaServiceProvider;
use laravel_kafka::events::MessagePublished;

async fn audit(event: Event<MessagePublished>) {
    println!("Published a message on {:?}", event.message.topic_name());
}

fn main() -> ExitCode {
    Application::configure()
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new());
        })
        .with_events(|events, _| {
            events.listen(audit);
        })
        .run()
}
```

Events are not dispatched outside a Laravel application. While Kafka is [faked](/testing/fake), `PublishingMessage` and `MessagePublished` are still dispatched, so you can assert them with `laravel::event::fake()`. The delivery events are not, as nothing is delivered.
