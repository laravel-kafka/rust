---
title: Events
weight: 10
---

The package dispatches events while it produces and consumes messages. They are dispatched through the Laravel event dispatcher, so you listen for them like any other event of your application. The events live in the `laravel_kafka::events` module:

| Event | Dispatched | Fields |
|---|---|---|
| `PublishingMessage` | Before a message is published. | `message: Message` |
| `MessagePublished` | After a message is handed to librdkafka, before its delivery is confirmed. | `message: Message` |
| `CouldNotPublishMessage` | When a message could not be delivered. | `error_code: Option<i32>`, `message: String` |
| `StartedConsumingMessage` | When a message is received, before it is deserialized and handled. | `message: ConsumerMessage` |
| `MessageConsumed` | After a message is handled successfully. | `message: ConsumerMessage` |
| `MessageSentToDlq` | After a failed message is sent to the dead letter queue. | `payload`, `key`, `headers`, `error: Option<HandlerError>`, `message_identifier: Option<String>` |

The message of `MessagePublished` carries the message identifier header the producer added (`laravel-kafka::message-id` by default). The `message` of `CouldNotPublishMessage` is the error message, not the Kafka message.

### Listening for events

A listener is an async function taking the event as `laravel::event::Event<T>`, which dereferences to the event. Register it with `with_events`:

```rust no_run
use std::process::ExitCode;

use laravel::Application;
use laravel::event::Event;
use laravel_kafka::KafkaServiceProvider;
use laravel_kafka::events::{MessagePublished, MessageSentToDlq};

async fn audit(event: Event<MessagePublished>) {
    println!("Published a message on {:?}", event.message.topic_name());
}

async fn alert(event: Event<MessageSentToDlq>) -> laravel::Result<()> {
    let error = event.error.as_ref().map(|error| error.message()).unwrap_or_default();

    tracing::warn!(id = event.message_identifier, error, "A message was sent to the dead letter queue");

    Ok(())
}

fn main() -> ExitCode {
    Application::configure()
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new());
        })
        .with_events(|events, _| {
            events.listen(audit).listen(alert);
        })
        .run()
}
```

Like other listeners, they may take `Inject<T>` services and `Section<T>` config sections after the event, and you can tag them with `#[listener]` instead of registering them by hand.

Listeners run before the producer or consumer continues, so a slow listener slows down your producers and consumers. A failing listener is logged under the `laravel_kafka` target, and does not fail the message being published or consumed.

Events are only dispatched inside a Laravel application, such as in a console command, a request, or `Application::scope`. Producers and consumers used outside an application work the same, without dispatching events.

### Testing events

Assert the events with the framework's event fake:

```rust no_run
use laravel::Application;
use laravel_kafka::events::MessagePublished;
use laravel_kafka::{Kafka, KafkaServiceProvider};

async fn publish_order() -> laravel_kafka::Result<()> {
    Kafka::publish().on_topic("orders").with_body_key("id", 1).send().await
}

async fn example() {
    let app = Application::configure()
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new());
        })
        .create();

    app.scope(async || {
        let events = laravel::event::fake();

        publish_order().await.unwrap();

        events
            .assert_dispatched_times::<MessagePublished>(1)
            .assert_dispatched_where::<MessagePublished>(|event| event.message.topic_name() == Some("orders"));
    })
    .await;
}
```

`Kafka::fake()` dispatches `PublishingMessage`, `MessagePublished`, `StartedConsumingMessage` and `MessageConsumed` too, so you can combine both fakes. `CouldNotPublishMessage` and `MessageSentToDlq` need a real (or [mock](https://docs.rs/rdkafka/latest/rdkafka/mocking/index.html)) cluster, because the fake never fails to deliver and has no dead letter queue.
