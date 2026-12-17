# Laravel Kafka for Rust

Produce and consume Kafka messages in [Laravel for Rust](https://laravel.com/rust) applications, with the fluent API of the [Laravel Kafka](https://github.com/mateusjunges/laravel-kafka) PHP package v3. The package is built on [rdkafka](https://crates.io/crates/rdkafka), so it talks to Kafka through librdkafka.

## Installation

```bash
cargo add laravel-kafka-rs
```

The crate is published as `laravel-kafka-rs`, but you import it as `laravel_kafka`, like `use laravel_kafka as kafka;`.

The package needs Rust 1.99 or newer and a C toolchain to build librdkafka. Enable the `avro` feature for Avro messages with a Confluent compatible schema registry, and `ssl` to connect to brokers over TLS.

Register the service provider in `src/app.rs`. It reads the `KAFKA_*` variables of your environment (`.env` included) into a `default` connection, binds the services producers and consumers use, discovers your consumers, and registers the `kafka:consume`, `kafka:consumers` and `kafka:restart` commands:

```rust
use laravel::Application;
use laravel_kafka::KafkaServiceProvider;

Application::configure()
    .with_providers(|providers| {
        providers.add(KafkaServiceProvider::new());
    })
```

More connections, each one pointing to a Kafka cluster, are added in `with_config`:

```rust
use laravel::Application;
use laravel_kafka::{ConnectionConfig, KafkaConfig};

Application::configure().with_config(|config, _env| {
    config
        .section_mut::<KafkaConfig>()
        .add_connection("analytics", ConnectionConfig::new("analytics-kafka:9092"));
})
```

## Producing messages

`kafka::publish` takes the topic, and `send` queues the message on the producer of the connection, which delivers it in the background:

```rust
use laravel_kafka as kafka;
use serde_json::json;

let id = 42;

kafka::publish("orders")
    .with_key(id.to_string())
    .with_headers([("source", "checkout")])
    .with_body(json!({ "id": id, "status": "paid" }))
    .send()
    .await?;
```

Queued messages are flushed after each queued job, every second while the server, queue workers and consumers run, when they shut down, before a consumer stores the offset of a message, and when you call `kafka::flush()`. In a one off command, call `kafka::flush().await?` before returning, or publish with `kafka::publish_sync`, which waits for the delivery of the message. Publish through another connection with `kafka::connection("analytics").publish("page-views")`.

## Consuming messages

A consumer is an async function marked with `#[consumer]`. Like a listener or a job, it takes the message, followed by services (`Inject<T>`), config sections (`Section<T>`) or the `Consumer`, and Laravel discovers it in your `app` crate:

```rust
use laravel::container::Inject;
use laravel_kafka::{ConsumerMessage, consumer};

pub struct Orders;

impl Orders {
    async fn store(&self, order: &serde_json::Value) -> laravel::Result<()> {
        // Store the order...

        Ok(())
    }
}

#[consumer(topics = ["orders"], group = "orders", dlq = "orders-dlq", tries = 4, backoff = [1.seconds(), 5.seconds()])]
pub async fn store_order(message: ConsumerMessage, orders: Inject<Orders>) -> laravel::Result<()> {
    orders.store(message.body()).await
}
```

Run it by its name with the `kafka:consume` command:

```bash
laravel kafka:consume store_order
```

The command handles each message in a fresh application context, the way queue workers handle jobs, and stops cleanly on Ctrl+C and `SIGTERM`. It also takes `--max-messages`, `--max-time` and `--stop-when-empty`. Run `kafka:restart` after a deploy to stop every running consumer once it finishes its current message, or `kafka:restart store_order` to restart only that one.

A message that still fails after its retries goes to the dead letter queue when the consumer has one. Without one, the consumer stops, and the message is consumed again once it is restarted. Add `skip_failed_messages` to skip failed messages instead, or a `should_skip_failed_message` function to a consumer struct to decide per error.

Slow work can run on your queue instead: `#[consumer(topics = ["orders"], queued, queue = "kafka")]` pushes a job for each message, and a queue worker runs the consumer.

You can also build consumers in code, with the other options of the PHP package, such as middlewares, manual commits and callbacks:

```rust
use laravel_kafka::{self as kafka, ConsumerMessage};

kafka::consumer(["orders"])
    .with_group_id("orders")
    .with_dlq()
    .with_handler(|message: ConsumerMessage| async move {
        println!("Received order {}", message.body()["id"]);
    })
    .build()?
    .consume()
    .await?;
```

`kafka::consumer_for("store_order")` returns the builder of a `#[consumer]`, with its options applied, so you can run it from your own code.

## Testing

`kafka::fake()` fakes every connection until its handle is dropped. Published messages are recorded instead of being sent, and consumers handle the messages you give the fake, going through retries, the failure callback, the dead letter queue and stopping on failure like real ones. Inside an application, the fake belongs to the application, so requests and commands under test share it:

```rust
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
        .assert_published_times(1)
        .assert_nothing_published_on("payments");
}

#[laravel::test(app = create)]
async fn orders_are_consumed(app: Application) {
    let kafka = kafka::fake();
    kafka.should_receive_message(ConsumerMessage::new("orders").with_body(json!({ "id": 1 })));

    app.command("kafka:consume store_order")
        .await
        .assert_successful();
}
```

The assertions ignore the id every message gets. The package events, such as `MessagePublished` and `MessageConsumed`, go through the application's event dispatcher, so `laravel::event::fake()` asserts them.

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

## Benchmarking the consumer

Run `cargo bench --bench consumer` to compare a consumer on a fresh connection with one whose producer has finished publishing. The benchmark replays the same small JSON messages with and without Laravel event dispatch. It reports the median throughput of five runs, timing 20,000 messages per run after 1,000 warmup messages.

It uses the mock cluster by default. Set `LARAVEL_KAFKA_TEST_BROKERS=localhost:9092` to run against the local test broker instead. The benchmark creates new topics and requires automatic topic creation on that broker.

## License

The MIT License (MIT). See [LICENSE](LICENSE) for more information.
