# Laravel Kafka for Rust

Produce and consume Kafka messages in [Laravel for Rust](https://laravel.com/rust) applications, with the fluent API of the [Laravel Kafka](https://github.com/mateusjunges/laravel-kafka) PHP package. The package is built on [rdkafka](https://crates.io/crates/rdkafka), so it talks to Kafka through librdkafka.

## Installation

```bash
cargo add laravel-kafka
```

The package needs Rust 1.99 or newer and a C toolchain to build librdkafka. Enable the `avro` feature for Avro messages with a Confluent compatible schema registry, and `ssl` to connect to brokers over TLS.

Add the service provider to your application. It reads the `KAFKA_*` variables of your environment (`.env` included), binds the services producers and consumers use, and registers the `kafka:consume` and `kafka:restart-consumers` commands:

```rust no_run
use std::process::ExitCode;

use laravel::Application;
use laravel_kafka::KafkaServiceProvider;

fn main() -> ExitCode {
    Application::configure()
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new());
        })
        .run()
}
```

## Producing messages

```rust no_run
use laravel_kafka::Kafka;

async fn publish_order(id: u64) -> laravel_kafka::Result<()> {
    Kafka::publish()
        .on_topic("orders")
        .with_kafka_key(id.to_string())
        .with_headers([("source", "checkout")])
        .with_body_key("id", id)
        .send()
        .await
}
```

## Consuming messages

Handlers are async functions that take the message, followed by services from the container (`Inject<T>`), config sections (`Section<T>`) or the `Consumer`. Register a handler under a name, and run it with the `kafka:consume` command:

```rust no_run
use std::process::ExitCode;

use laravel::Application;
use laravel::container::Inject;
use laravel_kafka::{ConsumerMessage, KafkaServiceProvider};

pub struct Orders;

impl Orders {
    async fn store(&self, order: &serde_json::Value) -> laravel::Result<()> {
        Ok(())
    }
}

async fn store_order(message: ConsumerMessage, orders: Inject<Orders>) -> laravel::Result<()> {
    orders.store(message.body()).await
}

fn main() -> ExitCode {
    Application::configure()
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new().consumer("orders", store_order));
        })
        .with_services(|services| {
            services.instance(Orders);
        })
        .run()
}
```

```bash
cargo run -- kafka:consume --topics=orders --consumer=orders --groupId=orders
```

The command handles each message in a fresh application context, the way queue workers handle jobs, and stops cleanly on Ctrl+C and `SIGTERM`. Run `kafka:restart-consumers` after a deploy to stop every running consumer once it finishes its current message.

You can also build consumers yourself, with dead letter queues, retries, middlewares, manual commits and the other options of the PHP package:

```rust no_run
use laravel_kafka::{ConsumerMessage, Kafka};

async fn print_order(message: ConsumerMessage) {
    println!("Received order {}", message.body()["id"]);
}

async fn consume() -> laravel_kafka::Result<()> {
    Kafka::consumer(["orders"])
        .with_consumer_group_id("orders")
        .with_dlq()
        .retry_failed_messages(3, 1000)
        .with_handler(print_order)
        .build()?
        .consume()
        .await
}
```

## Testing

`Kafka::fake()` records published messages instead of sending them, and feeds consumers the messages you give it. Inside an application, the fake belongs to the application, so requests and commands under test share it:

```rust no_run
use laravel::Application;
use laravel_kafka::{Kafka, KafkaServiceProvider};

#[tokio::test]
async fn it_publishes_the_order() {
    let app = Application::configure()
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new());
        })
        .create();

    app.scope(async || {
        let fake = Kafka::fake();

        Kafka::publish().on_topic("orders").with_body_key("id", 1).send().await.unwrap();

        fake.assert_published_on_times("orders", 1);
    })
    .await;
}
```

The package events, such as `MessagePublished` and `MessageConsumed`, go through the application's event dispatcher, so `laravel::event::fake()` asserts them.

## Documentation

The [documentation](docs) covers every feature, and lists the differences with the PHP package.

## Running the tests

```bash
cargo test --all-features
```

Most tests run against the mock cluster of librdkafka, in process. The tests in `tests/live.rs` need a real broker and schema registry, and are skipped unless `LARAVEL_KAFKA_TEST_BROKERS` is set:

```bash
docker compose up -d
LARAVEL_KAFKA_TEST_BROKERS=localhost:9092 \
LARAVEL_KAFKA_TEST_SCHEMA_REGISTRY=http://localhost:8081 \
cargo test --all-features --test live
```

## License

The MIT License (MIT). See [LICENSE](LICENSE) for more information.
