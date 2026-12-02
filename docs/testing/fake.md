---
title: Kafka fake
weight: 1
---

When testing your application, you usually don't want to publish or consume real Kafka messages. Calling `kafka::fake()` fakes Kafka, so no message leaves your application, and you can make assertions about the messages it published:

```rust no_run
use laravel::testing::prelude::*;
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
async fn orders_are_published(app: Application) {
    let kafka = kafka::fake();

    app.post("/orders").await.assert_redirect();

    kafka.assert_published_on_where("orders", |message| message.body()["product"] == "book");
}

fn main() {}
```

Like the framework's own fakes, `kafka::fake()` returns a guard: the `KafkaFake` handle keeps the fake active until it's dropped. Bind it to a variable, such as `let kafka = kafka::fake();`, rather than discarding it with `let _ = ...`, which would end the fake right away. The handle performs the assertions. Each assertion returns the handle, so you can chain them, and panics with a descriptive message when it fails.

The fake replaces every connection, so messages published with `publish`, `publish_sync`, through `kafka::connection("name")` or through the producer of a connection are all recorded, as soon as they are sent. Connections that are not configured can be used without a configuration. Consumers handle the messages you give the fake instead of connecting to the brokers (see [mocking your kafka consumer](/testing/mocking-your-kafka-consumer)), and the middlewares and configuration callbacks registered on the `KafkaServiceProvider` are kept, so faked consumers go through them like real ones.

The following assertions are available:

| Assertion | Asserts that |
|---|---|
| [`assert_published`](/testing/assert-published) | a message was published |
| [`assert_published_on`](/testing/assert-published-on) | a message was published on a topic |
| [`assert_published_times`](/testing/assert-published-times) | a number of messages were published |
| [`assert_published_on_times`](/testing/assert-published-on-times) | a number of messages were published on a topic |
| [`assert_not_published_where`](/testing/assert-not-published) | a message was not published |
| [`assert_nothing_published_on`](/testing/assert-not-published) | no message was published on a topic |
| [`assert_nothing_published`](/testing/assert-nothing-published) | no message was published |

Most of them have a `_message` variant, which takes the expected message, and a `_where` variant, which takes a callback receiving each published message and returning whether it matches. When comparing messages, their body, key and headers are compared, and their [ids](/producing-messages/configuring-message-payload#message-ids) are ignored, since every message gets its own. If you need the messages themselves, `published_messages()` returns them in the order they were published.

### Faking Kafka in an application test

Write your tests as the framework does, with `#[laravel::test]` and the `laravel::testing::prelude`. A test that takes an `Application` runs inside a fresh application of its own, and `kafka::fake()` fakes Kafka for that application.

In an application, `#[laravel::test]` already builds the application with `app::testing::create`, which registers the provider through `src/app.rs`, so you can leave out `app = create`. The examples of these pages build a small application of their own so they are complete.

The fake belongs to the application. HTTP requests, console commands and scopes of the same application share it, and separate applications never do, so tests running in parallel never see each other's messages. That means the fake also covers the code your test reaches through the application, such as a route or a console command:

```rust no_run
use laravel::console::clap;
use laravel::testing::prelude::*;
use laravel_kafka::{self as kafka, KafkaServiceProvider};

/// Publish an order on the orders topic.
#[derive(clap::Parser)]
#[command(name = "orders:publish")]
struct PublishOrder {
    /// The order id.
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

fn main() {}
```

To change a variable for some tests, such as the brokers, write another factory that chains `with_env` or `with_envs`, and name it in the attribute:

```rust no_run
use laravel::foundation::ApplicationBuilder;
use laravel::testing::prelude::*;
use laravel_kafka::{self as kafka, KafkaServiceProvider};

fn configure() -> ApplicationBuilder {
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new());
        })
}

fn with_other_brokers() -> Application {
    configure().with_env("KAFKA_BROKERS", "kafka-1:9092").create()
}

#[laravel::test(app = with_other_brokers)]
async fn the_brokers_come_from_the_environment() {
    assert_eq!(kafka::default_connection().config().brokers, "kafka-1:9092");
}

fn main() {}
```

If you are writing a package that uses Laravel Kafka, the "Testing packages" section of the framework's package development guide applies: put `configure` and `create` in `tests/common/mod.rs`, declare `mod common;` in each test file, and use `#[laravel::test(app = common::create)]`.

### Nested fakes

Faking Kafka again while a fake is active starts a new, empty fake. Once the inner handle is dropped, the outer fake is active again:

```rust no_run
use laravel_kafka as kafka;

#[tokio::test]
async fn nested_fakes_restore_the_outer_one() {
    let outer = kafka::fake();

    {
        let inner = kafka::fake();
        kafka::publish("orders").send().await.unwrap();
        inner.assert_published_on("orders");
    }

    kafka::publish("payments").send().await.unwrap();

    outer
        .assert_published_on("payments")
        .assert_nothing_published_on("orders");
}
```

There is nothing to restore by hand: the fake ends when its last handle is dropped, usually at the end of the test.

### Faking Kafka without an application

Code that doesn't run inside a Laravel application can be tested with a plain `#[tokio::test]`. Outside an application, the fake belongs to the current thread. `#[tokio::test]` runs its tasks on the test thread, so tasks spawned by the code under test are faked as well:

```rust no_run
use laravel_kafka as kafka;
use serde_json::json;

#[tokio::test]
async fn it_publishes_the_order() {
    let kafka = kafka::fake();

    kafka::publish("orders").with_body(json!({ "id": 1 })).send().await.unwrap();

    kafka.assert_published();
}
```

### Faking events too

The fake still dispatches the package's publishing and consuming [events](/advanced-usage/events), so `laravel::event::fake()` works together with it:

```rust no_run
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
async fn publishing_dispatches_the_event(_app: Application) {
    let events = laravel::event::fake();
    let kafka = kafka::fake();

    kafka::publish("orders").with_body(json!({ "id": 1 })).send().await.unwrap();

    kafka.assert_published_on("orders");
    events.assert_dispatched_where::<MessagePublished>(|event| event.message.body()["id"] == 1);
}

fn main() {}
```

### What the fake does not do

The fake replaces the connection to Kafka, so serializers, librdkafka options and configuration callbacks are not used, and the delivery events (`MessageDelivered` and `MessageDeliveryFailed`) are not dispatched. Transactions run their closure without a Kafka transaction, but the connection still needs a `transactional.id` in its configuration. To test those, run your test against a Kafka cluster, such as the one in the [example docker-compose file](/example-docker-compose).
