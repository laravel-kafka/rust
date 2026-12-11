---
title: Kafka fake
weight: 1
---

When testing your application, you usually don't want to publish or consume real Kafka messages. Calling `kafka::fake()` fakes Kafka, so no message leaves your application, and you can make assertions about the messages it published:

```rust
use laravel::testing::prelude::*;

#[laravel::test]
async fn orders_are_published() -> laravel::Result<()> {
    let kafka = kafka::fake();

    kafka::publish("orders").with_body(json!({ "product": "book" })).send().await?;

    kafka.assert_published_on_where("orders", |message| message.body()["product"] == "book");

    Ok(())
}
```

```+parse
<x-sponsors.request-sponsor/>
```

Like the fakes of the framework, `kafka::fake()` returns a guard: the `KafkaFake` handle keeps the fake active until it's dropped, usually at the end of the test, so there is nothing to restore. Bind it to a variable, as in `let kafka = kafka::fake();`, rather than discarding it with `let _ = ...`, which would end the fake right away. Each assertion returns the handle, so you can chain them, and panics with a descriptive message when it fails. Faking Kafka again while a fake is active starts a new, empty fake, and the outer fake is active again once the inner handle is dropped.

The fake replaces every [connection](../advanced-usage/connections.md), so messages published with `publish`, `publish_sync`, through `kafka::connection("name")` or through the producer of a connection are all recorded, and connections that are not configured can be used without a configuration. The middlewares and configuration callbacks registered on the `KafkaServiceProvider` are kept, so faked consumers go through them like real ones. [Transactions](../producing-messages/configuring-producers.md#transactions) run their closure and record its messages, and the [consumer lag](../advanced-usage/consumer-lag.md) is an empty list, as faked connections don't connect to Kafka.

The following assertions are available:

- [`assert_published`](assert-published.md): a message was published.
- [`assert_published_on`](assert-published-on.md): a message was published on a topic.
- [`assert_published_times`](assert-published-times.md): a number of messages were published.
- [`assert_published_on_times`](assert-published-on-times.md): a number of messages were published on a topic.
- [`assert_not_published_where`](assert-not-published.md): a message was not published.
- [`assert_nothing_published_on`](assert-not-published.md): no message was published on a topic.
- [`assert_nothing_published`](assert-nothing-published.md): no message was published.

Messages that faked consumers send to their [dead letter queue](mocking-your-kafka-consumer.md#failed-messages) are recorded too, so `kafka.assert_published_on("orders-dlq")` passes when a consumer of the `orders` topic sends a failed message there.

Most of them have a `_message` variant, which takes the expected message, and a `_where` variant, which takes a callback receiving each published message and returning whether it matches. When comparing messages, their body, key and headers are compared, and their [ids](../producing-messages/configuring-message-payload.md#message-ids) are ignored, since every message gets its own.

To test consumers, including [consumer classes](../consuming-messages/class-structure.md), see [mocking your kafka consumer](mocking-your-kafka-consumer.md).

### Faking Kafka in an application test

When a test takes an `Application`, `kafka::fake()` fakes Kafka for that application. HTTP requests, console commands and scopes of the same application share the fake, and separate applications never do, so tests running in parallel never see each other's messages. Outside an application, such as in a plain `#[tokio::test]`, the fake belongs to the current thread.

In your application, `#[laravel::test]` builds the application with `app::testing::create`. This example declares its own `create` function, with a command publishing an order:

```rust
use laravel::console::clap;
use laravel::testing::prelude::*;
use laravel_kafka::KafkaServiceProvider;

/// Publish an order on the orders topic.
#[derive(clap::Parser)]
#[command(name = "orders:publish")]
struct PublishOrder {
    id: u64,
}

#[laravel::console::command]
impl PublishOrder {
    async fn handle(self) -> laravel::Result<()> {
        kafka::publish_sync("orders").with_body(json!({ "id": self.id })).send().await?;

        Ok(())
    }
}

fn create() -> Application {
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new());
        })
        .with_commands(|commands, _| {
            commands.add::<PublishOrder>();
        })
        .create()
}

#[laravel::test(app = create)]
async fn the_command_publishes_the_order(app: Application) {
    let kafka = kafka::fake();

    app.command("orders:publish 42").await.assert_successful();

    kafka.assert_published_on_where("orders", |message| message.body()["id"] == 42);
}
```

The fake still dispatches the publishing and consuming [events](../advanced-usage/events.md) of the package, except the publishing events of dead letters, which the real dead letter queue producer doesn't dispatch either, so `laravel::event::fake()` works together with it:

```rust
use laravel_kafka::events::MessagePublished;

let events = laravel::event::fake();

events.assert_dispatched_where::<MessagePublished>(|event| event.message.body()["id"] == 1);
```

The fake replaces the connection to Kafka, so serializers, librdkafka options and configuration callbacks are not used, and the delivery events (`MessageDelivered` and `MessageDeliveryFailed`) are not dispatched. Transactions run their closure without a Kafka transaction, but the connection still needs a `transactional.id` in its configuration, and like a real connection, a faked connection with a `transactional.id` returns `Error::TransactionRequired` for messages published outside a transaction. To test those, run your tests against a Kafka cluster, such as the one in the [example docker-compose file](../example-docker-compose.md).
