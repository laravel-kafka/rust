---
title: Installation and Setup
weight: 3
---

You can install this package using cargo. Applications built with [Laravel for Rust](https://crates.io/crates/laravel-rust) import the framework as `laravel`, so add it under that name if your application doesn't have it yet:

```bash
cargo add laravel-kafka
cargo add laravel-rust --rename laravel
```

Message bodies are [serde_json](https://crates.io/crates/serde_json) values, so you will probably want `serde` and `serde_json` as well. If you use the package outside a Laravel application, or write tests with `#[tokio::test]`, add tokio too:

```bash
cargo add serde --features derive
cargo add serde_json
cargo add tokio --features full
```

### Cargo features

Every feature is opt in:

| Feature | Description |
|---|---|
| `avro` | Avro serialization with a Confluent compatible schema registry. See [custom serializers](/producing-messages/custom-serializers). |
| `ssl` | Build librdkafka with SSL support, using the OpenSSL installed on your system. |
| `ssl-vendored` | Build librdkafka with SSL support, compiling OpenSSL from source. |
| `gssapi` | Build librdkafka with SASL GSSAPI (Kerberos) support. |
| `zstd` | Build librdkafka with zstd compression support. |
| `cmake-build` | Build librdkafka with CMake. |
| `dynamic-linking` | Link against the librdkafka installed on your system instead of building it. |

All features but `avro` are forwarded to the rdkafka crate as is. For example, to use Avro and connect to a cluster over SSL:

```bash
cargo add laravel-kafka --features avro,ssl
```

### Registering the service provider

Add the `KafkaServiceProvider` to your application:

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

The provider reads the `KafkaConfig` configuration section, binds the services producers and consumers use (the serializer, the deserializer, the logger, the restart signal store and the queue adapter), binds the `Factory` that creates producers and consumers, and registers the `kafka:consume` and `kafka:restart-consumers` commands. From then on, `Kafka::publish()`, `Kafka::consumer()` and the other facade methods use the application's factory. Handlers, routes and commands can also take the factory as `Inject<Factory>`.

The `kafka:consume` command runs consumers you register by name on the provider, with `KafkaServiceProvider::new().consumer("orders", store_order)`. See [consuming messages](/consuming-messages/class-structure) for the details.

### Configuration

There is no configuration file to publish. The provider builds the `KafkaConfig` section from the application environment, `.env` file included, reading the same variables as the `config/kafka.php` file of the PHP package, so your existing `.env` values keep working.

These are the fields of `KafkaConfig`, the environment variable each one is read from, and its default value:

| Field | Environment variable | Default |
|---|---|---|
| `brokers` | `KAFKA_BROKERS` | `localhost:9092` |
| `consumer_group_id` | `KAFKA_CONSUMER_GROUP_ID` | `group` |
| `consumer_timeout_ms` | `KAFKA_CONSUMER_DEFAULT_TIMEOUT` | `2000` |
| `offset_reset` | `KAFKA_OFFSET_RESET` | `latest` |
| `auto_commit` | `KAFKA_AUTO_COMMIT` | `true` |
| `sleep_on_error` | `KAFKA_ERROR_SLEEP` | `5` |
| `partition` | `KAFKA_PARTITION` | `0` |
| `compression` | `KAFKA_COMPRESSION_TYPE` | `snappy` |
| `debug` | `KAFKA_DEBUG` | `false` |
| `security_protocol` | `KAFKA_SECURITY_PROTOCOL` | `PLAINTEXT` |
| `sasl.mechanisms` | `KAFKA_MECHANISMS` | `PLAINTEXT` |
| `sasl.username` | `KAFKA_USERNAME` | none |
| `sasl.password` | `KAFKA_PASSWORD` | none |
| `message_id_key` | `MESSAGE_ID_KEY` | `laravel-kafka::message-id` |
| `restart_signal_path` | `KAFKA_RESTART_SIGNAL_PATH` | `storage/framework/cache/laravel-kafka-consumer-restart` |
| `flush_retry_sleep_in_ms` | none | `100` |
| `flush_retries` | none | `10` |
| `flush_timeout_in_ms` | none | `1000` |

A few notes about these values:

The `offset_reset` field accepts `latest`, `earliest` or `none`, and is used as the `auto.offset.reset` option of every consumer. The `compression` field accepts `none`, `gzip`, `lz4`, `snappy` or `zstd` (the last one needs the `zstd` feature), and is used as the `compression.codec` of every producer.

Boolean variables accept `true`, `1`, `on` and `yes`, or `false`, `0`, `off` and `no`. Numbers that can not be parsed fall back to the default value.

The `security_protocol` and `sasl` fields are used by the `kafka:consume` command. Producers and consumers you build yourself use `PLAINTEXT` unless you call `with_sasl` or `with_security_protocol` on the builder (see [SASL authentication](/advanced-usage/sasl-authentication)).

The `sleep_on_error`, `partition` and `debug` fields are read for parity with `config/kafka.php`, but no producer or consumer uses them yet. To enable librdkafka debug logs, use `with_debug_enabled(true)` on the producer builder.

The `cache_driver` option of the PHP package does not exist here. Inside an application, the consumer restart signal is stored in the application's default cache store, under the same key as the PHP package (`laravel-kafka:consumer:restart`). Use a cache store every server shares, such as `database` or `redis`, so every consumer receives the signal. The `restart_signal_path` file is only used outside an application.

### Changing the configuration in code

To change the configuration in code, edit the section in `with_config`. It runs after the provider read the environment, so your values win:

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
            kafka.consumer_group_id = "my-app".into();
        })
        .run()
}
```

To read the configuration, take the section as `Section<KafkaConfig>` in a handler, route or command, or call `Kafka::config()`:

```rust no_run
use laravel::config::Section;
use laravel_kafka::KafkaConfig;

async fn brokers(config: Section<KafkaConfig>) -> String {
    config.brokers.clone()
}
```

### Replacing the services

The services are bound in the container as trait objects: `Arc<dyn MessageSerializer>`, `Arc<dyn MessageDeserializer>`, `Arc<dyn Logger>`, `Arc<dyn RestartSignalStore>` and `Arc<dyn QueueAdapter>`. Bind your own implementation in `with_services` to replace one, and the application's factory uses it:

```rust no_run
use std::process::ExitCode;
use std::sync::Arc;

use laravel::Application;
use laravel_kafka::KafkaServiceProvider;
use laravel_kafka::serializers::{MessageDeserializer, RawDeserializer};

fn main() -> ExitCode {
    Application::configure()
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new());
        })
        .with_services(|services| {
            services.instance_as(Arc::new(RawDeserializer) as Arc<dyn MessageDeserializer>);
        })
        .run()
}
```

See [setting global configurations](/advanced-usage/setting-global-configuration) for more.

### Using the package without the framework

Outside a Laravel application, the `Kafka` facade uses a global factory, built from the process environment the first time you use it. It reads the same variables, but it does not load a `.env` file, so use a crate such as [dotenvy](https://crates.io/crates/dotenvy) if you keep your settings in one.

To configure it in code, give the facade your configuration before producing or consuming any message:

```rust no_run
use laravel_kafka::{Kafka, KafkaConfig};

#[tokio::main]
async fn main() -> laravel_kafka::Result<()> {
    Kafka::configure(KafkaConfig {
        brokers: "kafka-1:9092,kafka-2:9092".into(),
        consumer_group_id: "my-app".into(),
        offset_reset: "earliest".into(),
        ..KafkaConfig::from_env()
    });

    Kafka::publish().on_topic("orders").with_body_key("id", 1).send().await?;

    Ok(())
}
```

`Kafka::configure` replaces the global factory with one using your configuration and the default services. To replace the services too, build a `Factory` and give it to `Kafka::swap`:

```rust no_run
use laravel_kafka::serializers::RawSerializer;
use laravel_kafka::{Factory, Kafka, KafkaConfig};

fn main() {
    let factory = Factory::new(KafkaConfig::from_env()).with_serializer(RawSerializer);

    Kafka::swap(factory);
}
```

Neither method changes the factory of a Laravel application. Inside an application, the facade always uses the application's factory.
