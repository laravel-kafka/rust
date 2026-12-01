---
title: Installation and Setup
weight: 3
---

From your application's root directory, add the package with cargo:

```bash
cargo add laravel-kafka
```

The package depends on `laravel-rust` with its default features disabled, and Cargo merges the features it needs with your application's, so you don't need to enable anything on the framework.

Message bodies are [serde_json](https://crates.io/crates/serde_json) values, so you will probably want `serde` and `serde_json` as well. If you use the package outside a Laravel application, or write tests with `#[tokio::test]`, add tokio too:

```bash
cargo add serde --features derive
cargo add serde_json
cargo add tokio --features full
```

### Cargo features

Every feature is opt in, and none of them is needed to use the package in a Laravel application:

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

Register the `KafkaServiceProvider` in the `configure` function of `src/app.rs`:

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

The provider reads the `KafkaConfig` section from the environment, binds the services producers and consumers use (the serializer, the deserializer, the logger, the restart signal store and the queue adapter), and binds the `Factory` that creates producers and consumers. From then on, `kafka::publish()`, `kafka::consumer()` and the other functions of the crate use the application's factory. Handlers, routes and commands can also take the factory as `Inject<Factory>`.

The provider also discovers the `#[consumer]` functions of your `app` crate, like Laravel discovers listeners and jobs, and registers three commands. `kafka:consume --consumer=<name>` runs one of them, `kafka:consumers` lists them, and `kafka:restart-consumers` asks the running consumers to restart:

```rust no_run
use laravel_kafka::{ConsumerMessage, consumer};

#[consumer(topics = ["orders"], group_id = "orders")]
pub async fn store_order(message: ConsumerMessage) -> laravel::Result<()> {
    println!("Storing order {}", message.body()["id"]);

    Ok(())
}

fn main() {}
```

```bash
laravel kafka:consumers
laravel kafka:consume --consumer=store_order
```

These pages run commands with the framework's `laravel` CLI. Without it, run them with `cargo run -- kafka:consume --consumer=store_order`.

If your application's library crate isn't named `app`, or a package of yours declares consumers, add its crate with `KafkaServiceProvider::new().discover("crate_name")`. See [consuming messages](/consuming-messages/class-structure) for the consumer options.

### Configuration

There is no configuration file to publish. `KafkaConfig` is a configuration section (it derives the framework's `Section`), and the provider reads it from the application environment, `.env` file included. It reads the same variables as the `config/kafka.php` file of the PHP package, so your existing `.env` values keep working.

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

Boolean variables accept `true`, `1`, `on` and `yes`, or `false`, `0`, `off` and `no`. Like any configuration section, a value that doesn't parse, such as `KAFKA_AUTO_COMMIT=maybe`, stops the application from starting, and the error names the variable.

The `security_protocol` and `sasl` fields are used by the `kafka:consume` command. Producers and consumers you build yourself use `PLAINTEXT` unless you call `with_sasl` or `with_security_protocol` on the builder (see [SASL authentication](/advanced-usage/sasl-authentication)).

The `sleep_on_error`, `partition` and `debug` fields are read for parity with `config/kafka.php`, but no producer or consumer uses them yet. To enable librdkafka debug logs, use `with_debug_enabled(true)` on the producer builder.

The `cache_driver` option of the PHP package does not exist here. Inside an application, the consumer restart signal is stored in the application's default cache store, under the same key as the PHP package (`laravel-kafka:consumer:restart`). Use a cache store every server shares, such as `database` or `redis`, so every consumer receives the signal. The `restart_signal_path` file is only used outside an application.

### Changing the configuration in code

To change the configuration in code, edit the section in `with_config`. It runs after the provider read the environment, so your values win:

```rust no_run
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
            kafka.consumer_group_id = "my-app".into();
        })
}
```

To read the configuration, take the section as `Section<KafkaConfig>` in a handler, route, command or consumer, or call `kafka::config()`:

```rust no_run
use laravel::config::Section;
use laravel_kafka::{self as kafka, KafkaConfig};

pub async fn brokers(config: Section<KafkaConfig>) -> String {
    config.brokers.clone()
}

pub fn consumer_group_id() -> String {
    kafka::config().consumer_group_id
}
```

### Replacing the services

The services are bound in the container as trait objects: `Arc<dyn MessageSerializer>`, `Arc<dyn MessageDeserializer>`, `Arc<dyn Logger>`, `Arc<dyn RestartSignalStore>` and `Arc<dyn QueueAdapter>`. The default logger reports failed messages through the application's error handler, the way failed jobs are reported, and the default restart signal store uses the application's cache. Bind your own implementation in `with_services` to replace one, and the application's factory uses it:

```rust no_run
use std::sync::Arc;

use laravel::Application;
use laravel::foundation::ApplicationBuilder;
use laravel_kafka::KafkaServiceProvider;
use laravel_kafka::serializers::{MessageDeserializer, RawDeserializer};

pub fn configure() -> ApplicationBuilder {
    Application::configure()
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new());
        })
        .with_services(|services| {
            services.instance_as(Arc::new(RawDeserializer) as Arc<dyn MessageDeserializer>);
        })
}
```

See [setting global configurations](/advanced-usage/setting-global-configuration) for more.

### Using the package without the framework

Outside a Laravel application, the crate's functions use a global factory, built with `KafkaConfig::from_process_env()` the first time you use it. It reads the same variables, but it does not load a `.env` file, so use a crate such as [dotenvy](https://crates.io/crates/dotenvy) if you keep your settings in one. Handlers can't inject services there, because there is no container.

To configure it in code, call `kafka::configure` before producing or consuming any message:

```rust no_run
use laravel_kafka::{self as kafka, KafkaConfig};

#[tokio::main]
async fn main() -> laravel_kafka::Result<()> {
    kafka::configure(KafkaConfig {
        brokers: "kafka-1:9092,kafka-2:9092".into(),
        consumer_group_id: "my-app".into(),
        offset_reset: "earliest".into(),
        ..KafkaConfig::from_process_env()
    });

    kafka::publish().on_topic("orders").with_body_key("id", 1).send().await?;

    Ok(())
}
```

`kafka::configure` replaces the global factory with one using your configuration and the default services. To replace the services too, build a `Factory` and give it to `kafka::swap`:

```rust no_run
use laravel_kafka::serializers::RawSerializer;
use laravel_kafka::{self as kafka, Factory, KafkaConfig};

fn main() {
    let factory = Factory::new(KafkaConfig::from_process_env()).with_serializer(RawSerializer);

    kafka::swap(factory);
}
```

Neither function changes the factory of a Laravel application. Inside an application, the crate's functions always use the application's factory, so configure it with `with_config` and `with_services` instead.
