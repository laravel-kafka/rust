---
title: Setting global configurations
weight: 8
---

The settings every producer and consumer starts from live in the `KafkaConfig` config section (see [installation and setup](/installation-and-setup) for its fields), and the services they use (serializer, deserializer, logger, restart signal store and queue adapter) are shared by all of them.

### Inside a Laravel application

`KafkaConfig` derives the framework's `Section`, and `KafkaServiceProvider` reads it from the application's environment, `.env` included, with the same variables as the PHP package. So most settings belong in your `.env` file:

```bash
KAFKA_BROKERS=kafka-1:9092,kafka-2:9092
KAFKA_CONSUMER_GROUP_ID=orders
KAFKA_OFFSET_RESET=earliest
```

To set them in code, change the section in `with_config`. The callback runs after the providers read their sections, so it overrides the environment:

```rust no_run
// src/app.rs
use laravel::Application;
use laravel::foundation::ApplicationBuilder;
use laravel_kafka::{KafkaConfig, KafkaServiceProvider};

pub fn configure() -> ApplicationBuilder {
    Application::configure()
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new());
        })
        .with_config(|config, _env| {
            let kafka = config.section_mut::<KafkaConfig>();

            kafka.brokers = "kafka-1:9092,kafka-2:9092".into();
            kafka.compression = "lz4".into();
            kafka.flush_retries = 5;
        })
}
```

In tests, change the environment instead, with `with_env` or `with_envs` on the builder your tests create the application from, such as `.with_env("KAFKA_BROKERS", "localhost:9092")`.

The services are bound in the container as trait objects: `Arc<dyn MessageSerializer>`, `Arc<dyn MessageDeserializer>`, `Arc<dyn Logger>`, `Arc<dyn RestartSignalStore>` and `Arc<dyn QueueAdapter>`. Replace one by binding your own implementation in `with_services`, as shown in [replacing the default serializer](/advanced-usage/replacing-default-serializer) and [custom loggers](/advanced-usage/custom-loggers).

The provider builds a `Factory` from the configuration and these services. `kafka::publish()`, `kafka::consumer(..)` and the other functions of the crate use it while your code runs inside the application. Handlers, consumers, commands and routes can also take it as `Inject<Factory>`, and the configuration as `Section<KafkaConfig>`:

```rust no_run
use laravel::container::Inject;
use laravel_kafka::{ConsumerMessage, Factory, consumer};

#[consumer(topics = ["orders"])]
pub async fn audit_order(message: ConsumerMessage, kafka: Inject<Factory>) -> laravel::Result<()> {
    kafka
        .publish()
        .on_topic("orders-audit")
        .with_body(message.body())
        .send()
        .await?;

    Ok(())
}

fn main() {}
```

Any code running inside the application reads the configuration with `kafka::config()`.

### Outside a Laravel application

Without an application, the functions of the crate use a global factory, built from the process environment with `KafkaConfig::from_process_env()` the first time it is used. Replace its configuration with `kafka::configure`:

```rust no_run
use laravel_kafka::{self as kafka, KafkaConfig};

fn main() {
    kafka::configure(KafkaConfig {
        brokers: "kafka-1:9092".into(),
        consumer_group_id: "orders".into(),
        ..KafkaConfig::from_process_env()
    });
}
```

To replace services as well, build a `Factory` and swap it in:

```rust no_run
use laravel_kafka::serializers::RawSerializer;
use laravel_kafka::{self as kafka, Factory, KafkaConfig};

fn main() {
    let factory = Factory::new(KafkaConfig {
        brokers: "kafka-1:9092".into(),
        ..KafkaConfig::from_process_env()
    })
    .with_serializer(RawSerializer);

    kafka::swap(factory);
}
```

### Settings shared by some producers or consumers

Builder options, such as librdkafka options, topics or SASL settings, are not part of the global configuration. The PHP package suggests a `Kafka` macro to reuse them. In Rust, write a function that returns a preconfigured builder:

```rust no_run
use laravel_kafka::{self as kafka, ProducerBuilder};

fn my_producer() -> ProducerBuilder {
    kafka::publish_on("kafka-1:9092")
        .on_topic("my-awesome-topic")
        .with_config_option("linger.ms", 5)
}

async fn publish_order() -> laravel_kafka::Result<()> {
    my_producer().with_body_key("id", 1).send().await
}
```

Every call to `my_producer()` applies the settings you defined, and the caller can still change any of them.
