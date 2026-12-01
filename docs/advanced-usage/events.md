---
title: Events
weight: 10
---

The package dispatches events while it produces and consumes messages. They derive the framework's `laravel::event::Event` and go through the application's event dispatcher, so you listen for them like any other event of your application. The events live in the `laravel_kafka::events` module:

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

A listener is an async function marked with `#[listener]`, whose first argument is `Event<T>`. It dereferences to the event. Laravel discovers the listeners of your `app` crate when the application boots, so there is nothing to register:

```rust no_run
use laravel::event::{Event, listener};
use laravel_kafka::events::{MessagePublished, MessageSentToDlq};

#[listener]
pub async fn audit_published_message(event: Event<MessagePublished>) {
    tracing::info!(topic = event.message.topic_name(), "Published a Kafka message");
}

#[listener]
pub async fn alert_dead_letter(event: Event<MessageSentToDlq>) -> laravel::Result<()> {
    let error = event.error.as_ref().map(|error| error.message()).unwrap_or_default();

    tracing::warn!(id = event.message_identifier, error, "A message was sent to the dead letter queue");

    Ok(())
}

fn main() {}
```

Like other listeners, they may take `Inject<T>` services and `Section<T>` config sections after the event. To register a listener without `#[listener]`, such as one defined in another crate, call `events.listen` in `with_events`:

```rust no_run
// src/app.rs
use laravel::Application;
use laravel::event::Event;
use laravel::foundation::ApplicationBuilder;
use laravel_kafka::KafkaServiceProvider;
use laravel_kafka::events::MessageConsumed;

async fn count_consumed(event: Event<MessageConsumed>) {
    tracing::debug!(offset = event.message.offset(), "Consumed a Kafka message");
}

pub fn configure() -> ApplicationBuilder {
    Application::configure()
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new());
        })
        .with_events(|events, _config| {
            events.listen(count_consumed);
        })
}
```

Listeners run before the producer or consumer continues, so a slow listener slows down your producers and consumers. A failing listener is logged under the `laravel_kafka` target, and does not fail the message being published or consumed.

Events are only dispatched inside a Laravel application, such as in a console command, a request or a test. Producers and consumers used outside an application work the same, without dispatching events.

### Testing events

Assert the events with the framework's event fake. `kafka::fake()` dispatches `PublishingMessage`, `MessagePublished`, `StartedConsumingMessage` and `MessageConsumed` like real producers and consumers do, so you can combine both fakes:

```rust no_run
use laravel::event;
use laravel::testing::prelude::*;
use laravel_kafka::events::MessagePublished;
use laravel_kafka::{self as kafka, KafkaServiceProvider};

fn create() -> Application {
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new());
        })
        .create()
}

#[laravel::test(app = create)]
async fn publishing_an_order_dispatches_an_event() {
    let events = event::fake();
    let _kafka = kafka::fake();

    kafka::publish()
        .on_topic("orders")
        .with_body_key("id", 1)
        .send()
        .await
        .unwrap();

    events
        .assert_dispatched_times::<MessagePublished>(1)
        .assert_dispatched_where::<MessagePublished>(|event| event.message.topic_name() == Some("orders"));
}

fn main() {}
```

In your application, the `create` function lives in `src/testing.rs`, and builds the application you ship. `CouldNotPublishMessage` and `MessageSentToDlq` need a real (or [mock](https://docs.rs/rdkafka/latest/rdkafka/mocking/index.html)) cluster, because the Kafka fake never fails to deliver and has no dead letter queue.
