---
title: Publishing to kafka
weight: 5
---

After configuring all your message options, use the `send` method to send the message to Kafka. It consumes the builder, and returns once the message is delivered:

```rust no_run
use laravel_kafka as kafka;

async fn example() -> laravel_kafka::Result<()> {
    let producer = kafka::publish()
        .on_topic("topic")
        .with_config_options([("acks", "all")])
        .with_kafka_key("kafka-key")
        .with_headers([("header-key", "header-value")]);

    producer.send().await?;

    Ok(())
}
```

`send` returns a `laravel_kafka::Result<()>`. When the message can not be delivered, it returns `Error::CouldNotPublishMessage`, with the librdkafka error code when there is one. Inside a Laravel handler, command or route, `?` converts the error into a `laravel::Error`:

```rust no_run
use laravel_kafka as kafka;

async fn place_order() -> laravel::Result<&'static str> {
    kafka::publish()
        .on_topic("orders")
        .with_body_key("id", 1)
        .send()
        .await?;

    Ok("placed")
}
```

If you want to send multiple messages, consider using the [async producer](/producing-messages/producing-messages#the-async-producer) instead, or [building a producer](/advanced-usage/sending-multiple-messages-with-the-same-producer) and reusing it. The default `send` method is recommended for low throughput systems only, as it creates a producer and waits for the delivery of every message it sends.

Inside a Laravel application, producers dispatch the `PublishingMessage` and `MessagePublished` events through the application's event dispatcher, and `CouldNotPublishMessage` when a message can not be delivered. Listen for them like any other event, with `with_events` (see [events](/advanced-usage/events) for every event the package dispatches):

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

Events are not dispatched outside a Laravel application. They are dispatched while Kafka is [faked](/testing/fake), so you can assert them with `laravel::event::fake()`.
