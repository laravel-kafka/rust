---
title: Kafka fake
weight: 1
---

When testing your application, you may wish to "mock" certain aspects of the app, so they are not actually executed during a given test. This package provides a fake for the Kafka producers and consumers out of the box, so your tests don't need a Kafka cluster.

Call `Kafka::fake()` to fake Kafka. From then on, published messages are recorded instead of being sent, and consumers handle the messages you give them instead of connecting to the brokers (see [mocking your kafka consumer](/testing/mocking-your-kafka-consumer)). `fake` returns a `KafkaFake`, which performs assertions over the published messages, such as `assert_published`, `assert_published_on` and `assert_nothing_published`. The `Kafka` facade has the same assertions as static methods, which forward to the current fake.

### Faking Kafka in an application

Inside a Laravel application, the fake belongs to the application, like the framework's own fakes. HTTP requests, console commands and scopes of the same application share it, and separate applications never do, so tests running in parallel don't see each other's messages. Run your test in a scope of the application:

```rust no_run
use laravel::Application;
use laravel_kafka::{Kafka, KafkaServiceProvider};

fn application() -> Application {
    Application::configure()
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new());
        })
        .create()
}

#[tokio::test]
async fn it_publishes_the_order() {
    application()
        .scope(async || {
            let fake = Kafka::fake();

            Kafka::publish()
                .on_topic("orders")
                .with_body_key("id", 1)
                .send()
                .await
                .unwrap();

            fake.assert_published_on("orders");
        })
        .await;
}
```

The framework's `#[laravel::test]` attribute does the same. A test that takes an `Application` argument runs in a scope of a fresh application, created by `app::testing::create` by default (see the framework testing docs), or by the factory you name with `app = ...`:

```rust no_run
use laravel::Application;
use laravel_kafka::{Kafka, KafkaServiceProvider};

fn application() -> Application {
    Application::configure()
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new());
        })
        .create()
}

#[laravel::test(app = application)]
async fn it_publishes_the_order(_app: Application) -> laravel::Result<()> {
    let fake = Kafka::fake();

    Kafka::publish().on_topic("orders").with_body_key("id", 1).send().await?;

    fake.assert_published_on("orders");

    Ok(())
}
```

Because the fake belongs to the application, it also covers the code your test calls through the application, such as a route or a console command:

```rust no_run
use laravel::Application;
use laravel::console::clap;
use laravel::testing::MakesConsoleRequests;
use laravel_kafka::{Kafka, KafkaServiceProvider};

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
        Kafka::publish().on_topic("orders").with_body_key("id", self.id).send().await?;

        Ok(())
    }
}

fn application() -> Application {
    Application::configure()
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new());
        })
        .with_commands(|commands, _| {
            commands.add::<PublishOrder>();
        })
        .create()
}

#[tokio::test]
async fn the_command_publishes_the_order() {
    let app = application();
    let fake = app.scope(async || Kafka::fake()).await;

    app.command("orders:publish 42").await.assert_successful();

    fake.assert_published_on_matching("orders", |message| message.body()["id"] == 42);
}
```

Call `Kafka::restore()` in a scope of the application to stop faking Kafka.

### Faking Kafka without an application

Outside an application, the fake is installed for the current thread. `#[tokio::test]` runs its tasks on the test thread, so tasks spawned by the code under test are faked as well:

```rust no_run
use laravel_kafka::Kafka;

#[tokio::test]
async fn it_publishes_the_order() {
    let fake = Kafka::fake();

    Kafka::publish().on_topic("orders").with_body_key("id", 1).send().await.unwrap();

    fake.assert_published();

    Kafka::restore();
}
```

### What the fake does not do

The fake replaces the connection to Kafka, so serializers, delivery reports and librdkafka options are not used. The package still dispatches its publishing and consuming [events](/advanced-usage/events), so `laravel::event::fake()` can assert them. To test the rest, run your test against a Kafka cluster, such as the one in the [example docker-compose file](/example-docker-compose).
