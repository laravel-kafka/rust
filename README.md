# Laravel Kafka for Rust

Produce and consume Kafka messages in [Laravel for Rust](https://laravel.com/rust) applications, with the fluent API of the [Laravel Kafka](https://github.com/mateusjunges/laravel-kafka) PHP package. The package is built on [rdkafka](https://crates.io/crates/rdkafka), so it talks to Kafka through librdkafka.

## Installation

```bash
cargo add laravel-kafka
```

The package needs Rust 1.99 or newer and a C toolchain to build librdkafka. Enable the `avro` feature for Avro messages with a Confluent compatible schema registry, and `ssl` to connect to brokers over TLS.

Register the service provider in `src/app.rs`. It reads the `KAFKA_*` variables of your environment (`.env` included), binds the services producers and consumers use, discovers your consumers, and registers the `kafka:consume`, `kafka:consumers` and `kafka:restart-consumers` commands:

```rust no_run
use laravel::Application;
use laravel::foundation::ApplicationBuilder;
use laravel_kafka::KafkaServiceProvider;

pub fn configure() -> ApplicationBuilder {
    Application::configure().with_providers(|providers| {
        providers.add(KafkaServiceProvider::new());
    })
}
```

## Producing messages

```rust no_run
use laravel_kafka as kafka;

pub async fn publish_order(id: u64) -> laravel_kafka::Result<()> {
    kafka::publish()
        .on_topic("orders")
        .with_kafka_key(id.to_string())
        .with_headers([("source", "checkout")])
        .with_body_key("id", id)
        .send()
        .await
}
```

## Consuming messages

A consumer is an async function marked with `#[consumer]`. Like a listener or a job, it takes the message, followed by services (`Inject<T>`), config sections (`Section<T>`) or the `Consumer`, and Laravel discovers it in your `app` crate:

```rust no_run
use laravel::container::Inject;
use laravel::time::ToSpan;
use laravel_kafka::{ConsumerMessage, consumer};

pub struct Orders;

impl Orders {
    async fn store(&self, order: &serde_json::Value) -> laravel::Result<()> {
        Ok(())
    }
}

#[consumer(topics = ["orders"], group_id = "orders", dlq, retries = 3, backoff = 1.seconds())]
pub async fn store_order(message: ConsumerMessage, orders: Inject<Orders>) -> laravel::Result<()> {
    orders.store(message.body()).await
}

fn main() {}
```

Run it with the `kafka:consume` command, which takes the options of the PHP command:

```bash
cargo run -- kafka:consume --consumer=store_order
```

The command handles each message in a fresh application context, the way queue workers handle jobs, and stops cleanly on Ctrl+C and `SIGTERM`. Run `kafka:restart-consumers` after a deploy to stop every running consumer once it finishes its current message.

Slow work can run on your queue instead: `#[consumer(topics = ["orders"], queued, queue = "kafka")]` pushes a job for each message, and a queue worker runs the consumer.

You can also build consumers in code, with the other options of the PHP package, such as middlewares and manual commits:

```rust no_run
use laravel_kafka::{self as kafka, ConsumerMessage};

async fn print_order(message: ConsumerMessage) {
    println!("Received order {}", message.body()["id"]);
}

pub async fn consume() -> laravel_kafka::Result<()> {
    kafka::consumer(["orders"])
        .with_consumer_group_id("orders")
        .with_dlq()
        .with_handler(print_order)
        .build()?
        .consume()
        .await
}
```

## Testing

`kafka::fake()` records published messages instead of sending them, and feeds consumers the messages you give it, until its handle is dropped. Inside an application, the fake belongs to the application, so requests and commands under test share it:

```rust no_run
use laravel::testing::prelude::*;
use laravel_kafka::{self as kafka, ConsumerMessage, KafkaServiceProvider};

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

    kafka
        .assert_published_on("orders")
        .assert_published_times(1);
}

#[laravel::test(app = create)]
async fn orders_are_consumed(app: Application) {
    let kafka = kafka::fake();
    kafka.should_receive_message(ConsumerMessage::new("orders").with_body(json!({ "id": 1 })));

    app.command("kafka:consume --consumer=store_order")
        .await
        .assert_successful();
}

fn main() {}
```

The package events, such as `MessagePublished` and `MessageConsumed`, go through the application's event dispatcher, so `laravel::event::fake()` asserts them.

## Documentation

The [documentation](docs) covers every feature, and lists the differences with the PHP package.

## Running the tests

```bash
cargo test --features avro
```

Most tests run against the mock cluster of librdkafka, in process. The tests in `tests/live.rs` need a real broker and schema registry, and are skipped unless `LARAVEL_KAFKA_TEST_BROKERS` is set:

```bash
docker compose up -d
LARAVEL_KAFKA_TEST_BROKERS=localhost:9092 \
LARAVEL_KAFKA_TEST_SCHEMA_REGISTRY=http://localhost:8081 \
cargo test --features avro --test live
```

## License

The MIT License (MIT). See [LICENSE](LICENSE) for more information.
