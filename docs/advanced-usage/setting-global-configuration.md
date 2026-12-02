---
title: Setting global configurations
weight: 8
---

Configuration shared by every producer and consumer of a Kafka cluster belongs to its connection, in the `KafkaConfig` config section. See the [connections](/advanced-usage/connections) documentation for the available settings, and how to change them in `with_config`.

The services producers and consumers use are bound in the container as trait objects: `Arc<dyn MessageSerializer>`, `Arc<dyn MessageDeserializer>`, `Arc<dyn Logger>` and `Arc<dyn RestartSignalStore>`. Replace one by binding your own implementation in `with_services`, as shown in [replacing the default serializer](/advanced-usage/replacing-default-serializer) and [custom loggers](/advanced-usage/custom-loggers).

`KafkaServiceProvider` builds a `Factory` from the configuration and these services. `kafka::publish`, `kafka::consumer` and the other functions of the crate use it while your code runs inside the application. Handlers, consumers, commands and routes can also take it as `Inject<Factory>`, and the configuration as `Section<KafkaConfig>`:

```rust no_run
use laravel::container::Inject;
use laravel_kafka::{ConsumerMessage, Factory, consumer};

#[consumer(topics = ["orders"])]
pub async fn audit_order(message: ConsumerMessage, kafka: Inject<Factory>) -> laravel::Result<()> {
    kafka.publish("orders-audit").with_body(message.body()).send().await?;

    Ok(())
}

fn main() {}
```

Any code running inside the application reads the configuration with `kafka::config()`.

### Configuring every consumer

To apply the same configuration to every consumer, register a callback with the `configure_consumers_using` method of `KafkaServiceProvider`, in `src/app.rs`. It receives the builder of each consumer when it is created, on any connection, and returns it:

```rust no_run
// src/app.rs
use laravel::Application;
use laravel::foundation::ApplicationBuilder;
use laravel_kafka::{Consumer, KafkaServiceProvider};

pub fn configure() -> ApplicationBuilder {
    Application::configure().with_providers(|providers| {
        providers.add(KafkaServiceProvider::new().configure_consumers_using(|builder| {
            builder
                .with_option("statistics.interval.ms", 10000)
                .before_consuming(|consumer: &Consumer| {
                    // Runs before each message is consumed, by every consumer...
                    let _ = consumer.name();
                })
        }));
    })
}
```

The callback runs when the builder is created, before each consumer is configured, so the configuration of each consumer takes precedence. It applies to the consumers run by `kafka:consume`, the ones built with `kafka::consumer_for`, and the ones built with `kafka::consumer` or `Connection::consumer`, and it is kept while Kafka is [faked](/testing/fake). To add [middlewares](/advanced-usage/middlewares) to every consumer, use the `consumer_middleware` method instead.

### Outside a Laravel application

Without an application, the functions of the crate use a global factory, built from the process environment with `KafkaConfig::from_process_env()` the first time it is used. Replace its configuration with `kafka::configure`:

```rust no_run
use laravel_kafka::{self as kafka, KafkaConfig};

fn main() {
    let mut config = KafkaConfig::from_process_env();
    config.connection_mut("default").brokers = "kafka-1:9092".into();

    kafka::configure(config);
}
```

To replace services as well, or configure every consumer, build a `Factory` and swap it in:

```rust no_run
use laravel_kafka::serializers::RawSerializer;
use laravel_kafka::{self as kafka, Factory, KafkaConfig};

fn main() {
    let factory = Factory::new(KafkaConfig::from_process_env())
        .with_serializer(RawSerializer)
        .configure_consumers_using(|builder| builder.with_option("statistics.interval.ms", 10000));

    kafka::swap(factory);
}
```

### Settings shared by some messages

If you publish the same kind of message in many places, the PHP package suggests a `Kafka` macro to define it once. In Rust, write a function that returns a preconfigured `PendingMessage`:

```rust no_run
use laravel_kafka::{self as kafka, PendingMessage};
use serde_json::json;

fn order_shipped(order_id: u64) -> PendingMessage {
    kafka::publish("orders")
        .with_key(order_id.to_string())
        .with_header("event", "order-shipped")
}

async fn ship_order(order_id: u64) -> laravel_kafka::Result<()> {
    order_shipped(order_id).with_body(json!({ "id": order_id })).send().await
}
```

Every call to `order_shipped` applies the settings you defined, and the caller can still change any of them. A function returning a `ConsumerBuilder` works the same way for consumers.
