---
title: Setting global configurations
weight: 8
---

The settings every producer and consumer starts from live in the `KafkaConfig` struct (see [installation and setup](/installation-and-setup) for its fields), and the services they use (serializer, deserializer, logger, restart signal store and queue adapter) are shared by all of them.

### Inside a Laravel application

`KafkaServiceProvider` sets the `KafkaConfig` section from the application's environment, `.env` included, so most settings belong in your `.env` file:

```bash
KAFKA_BROKERS=kafka-1:9092,kafka-2:9092
KAFKA_CONSUMER_GROUP_ID=orders
KAFKA_OFFSET_RESET=earliest
```

To set them in code, change the section with `with_config`. The callback runs after the providers set their defaults, so it overrides the environment:

```rust no_run
use std::process::ExitCode;

use laravel::Application;
use laravel_kafka::{KafkaConfig, KafkaServiceProvider};

fn main() -> ExitCode {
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
        .run()
}
```

The services are bound in the container as trait objects: `Arc<dyn MessageSerializer>`, `Arc<dyn MessageDeserializer>`, `Arc<dyn Logger>`, `Arc<dyn RestartSignalStore>` and `Arc<dyn QueueAdapter>`. Replace one by binding your own implementation with `with_services`, as shown in [replacing the default serializer](/advanced-usage/replacing-default-serializer) and [custom loggers](/advanced-usage/custom-loggers).

The provider builds a `Factory` from the configuration and these services. The `Kafka` facade uses it while your code runs inside the application, and you can inject it in handlers, commands and routes as `Inject<Factory>`:

```rust no_run
use laravel::container::Inject;
use laravel_kafka::{ConsumerMessage, Factory};

async fn forward_order(message: ConsumerMessage, kafka: Inject<Factory>) -> laravel::Result<()> {
    kafka
        .publish()
        .on_topic("orders-audit")
        .with_body(message.body())
        .send()
        .await?;

    Ok(())
}
```

Handlers also read the configuration as `Section<KafkaConfig>`, and any code inside the application with `Kafka::config()`.

### Outside a Laravel application

Without an application, the `Kafka` facade uses a global factory built from the process environment the first time it is used. Replace its configuration with `Kafka::configure`:

```rust no_run
use laravel_kafka::{Kafka, KafkaConfig};

fn main() {
    Kafka::configure(KafkaConfig {
        brokers: "kafka-1:9092".into(),
        consumer_group_id: "orders".into(),
        ..KafkaConfig::from_env()
    });
}
```

To replace services as well, build a `Factory` and swap it in:

```rust no_run
use laravel_kafka::serializers::RawSerializer;
use laravel_kafka::{Factory, Kafka, KafkaConfig};

fn main() {
    let factory = Factory::new(KafkaConfig {
        brokers: "kafka-1:9092".into(),
        ..KafkaConfig::from_env()
    })
    .with_serializer(RawSerializer);

    Kafka::swap(factory);
}
```

### Settings shared by some producers or consumers

Builder options, such as librdkafka options, topics or SASL settings, are not part of the global configuration. The PHP package suggests a `Kafka` macro to reuse them. In Rust, write a function that returns a preconfigured builder:

```rust no_run
use laravel_kafka::{Kafka, ProducerBuilder};

fn my_producer() -> ProducerBuilder {
    Kafka::publish_on("kafka-1:9092")
        .on_topic("my-awesome-topic")
        .with_config_option("linger.ms", 5)
}

async fn example() -> laravel_kafka::Result<()> {
    my_producer().with_body_key("id", 1).send().await
}
```

Every call to `my_producer()` applies the settings you defined, and the caller can still change any of them.
