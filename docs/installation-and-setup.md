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

The provider reads the `KafkaConfig` section from the environment, binds the services producers and consumers use (the serializer, the deserializer, the logger and the restart signal store), and binds the `Factory` that holds the connections. From then on, `kafka::publish`, `kafka::consumer` and the other functions of the crate use the application's factory. Handlers, routes and commands can also take the factory as `Inject<Factory>`.

The provider also flushes the messages you publish: after each queued job, every second while the server, queue workers and consumers run, and once more when they shut down. See [producing messages](/producing-messages/producing-messages) for the details.

It discovers the `#[consumer]` functions of your `app` crate, like Laravel discovers listeners and jobs, and registers three commands. `kafka:consume <name>` runs one of them, `kafka:consumers` lists them with their connection, group and topics, and `kafka:restart-consumers` asks the running consumers to restart:

```rust no_run
use laravel_kafka::{ConsumerMessage, consumer};

#[consumer(topics = ["orders"], group = "orders")]
pub async fn store_order(message: ConsumerMessage) -> laravel::Result<()> {
    println!("Storing order {}", message.body()["id"]);

    Ok(())
}

fn main() {}
```

```bash
laravel kafka:consumers
laravel kafka:consume store_order
laravel kafka:consume store_order --max-messages=100 --max-time=3600
laravel kafka:restart-consumers
```

`kafka:consume` takes the name of the consumer, and optionally `--max-messages`, `--max-time` (in seconds) and `--stop-when-empty`. `kafka:restart-consumers` restarts every consumer, or only the ones named after it, as in `kafka:restart-consumers store_order`. These pages run commands with the framework's `laravel` CLI. Without it, run them with `cargo run -- kafka:consume store_order`.

If your application's library crate isn't named `app`, or a package of yours declares consumers, add its crate with `KafkaServiceProvider::new().discover("crate_name")`. See [consumer classes](/consuming-messages/class-structure) for the consumer options. The provider also takes middlewares and configuration callbacks applied to every consumer, with `consumer_middleware` and `configure_consumers_using` (see [middlewares](/advanced-usage/middlewares)).

### Configuration

There is no configuration file to publish. `KafkaConfig` is the configuration section of the package, the equivalent of the `config/kafka.php` file, and the provider reads it from the application environment, `.env` file included.

Like in the PHP package, the configuration defines named connections, each one pointing to a Kafka cluster. The provider creates a connection named `default` from the same environment variables as the PHP package, so your existing `.env` values keep working. These are the fields of `KafkaConfig`:

| Field | Environment variable | Default |
|---|---|---|
| `default` | `KAFKA_CONNECTION` | `default` |
| `connections` | none | the `default` connection |
| `message_id_key` | `MESSAGE_ID_KEY` | `laravel-kafka::message-id` |
| `restart_signal_path` | `KAFKA_RESTART_SIGNAL_PATH` | `storage/framework/cache/laravel-kafka-consumer-restart` |

`default` names the connection used when none is given, such as by `kafka::publish` and `kafka::consumer`. Each connection is a `ConnectionConfig`, and these are the fields of the `default` connection:

| Field | Environment variable | Default |
|---|---|---|
| `brokers` | `KAFKA_BROKERS` | `localhost:9092` |
| `security_protocol` | `KAFKA_SECURITY_PROTOCOL` | `PLAINTEXT` |
| `sasl` | `KAFKA_USERNAME`, `KAFKA_PASSWORD` and `KAFKA_MECHANISMS` | none, and `PLAIN` for the mechanism |
| `options` | `KAFKA_DEBUG` sets `debug` to `all` | none |
| `producer.flush_timeout_ms` | none | `1000` |
| `producer.flush_retries` | none | `10` |
| `producer.flush_retry_sleep_ms` | none | `100` |
| `producer.options` | `KAFKA_COMPRESSION_TYPE` sets `compression.codec` | `compression.codec` set to `snappy` |
| `producer.serializer` | none | the serializer bound in the container |
| `consumer.group_id` | `KAFKA_CONSUMER_GROUP_ID` | the slug of `APP_NAME`, or `laravel` |
| `consumer.auto_commit` | `KAFKA_AUTO_COMMIT` | `true` |
| `consumer.timeout_ms` | `KAFKA_CONSUMER_DEFAULT_TIMEOUT` | `2000` |
| `consumer.options` | `KAFKA_OFFSET_RESET` sets `auto.offset.reset` | `auto.offset.reset` set to `latest` |
| `consumer.deserializer` | none | the deserializer bound in the container |

A few notes about these values:

The `options` of a connection are librdkafka options applied to both its producer and its consumers, while `producer.options` and `consumer.options` apply to one side only. You can check all available options in the [librdkafka documentation](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md). Options that only apply to consumers are removed from the producer configuration, so librdkafka does not reject it.

SASL is used whenever `KAFKA_USERNAME` is set. The security protocol then keeps the encryption of the connection: `SASL_SSL` when `security_protocol` is `SSL` or `SASL_SSL`, and `SASL_PLAINTEXT` otherwise. See [SASL authentication](/advanced-usage/sasl-authentication).

The default consumer group is named after your application, so applications consuming from the same cluster don't join each other's group by accident: with `APP_NAME="Acme Shop"`, it is `acme-shop`.

`auto.offset.reset` accepts `latest`, `earliest` or `none`, and defines where a consumer group starts reading when it has no committed offset. `KAFKA_COMPRESSION_TYPE` accepts `none`, `gzip`, `lz4`, `snappy` or `zstd` (the last one needs the `zstd` feature).

Boolean variables accept `true`, `1`, `on` and `yes`, or `false`, `0`, `off` and `no`. A boolean, number or security protocol that doesn't parse is ignored, and the default value is used instead.

The `cache_driver` option of the PHP package does not exist here. Inside an application, the consumer restart signal is stored in the application's default cache store, under the same key as the PHP package (`laravel-kafka:consumer:restart`). Use a cache store every server shares, such as `database` or `redis`, so every consumer receives the signal. The `restart_signal_path` file is only used outside an application.

### Adding connections and changing the configuration in code

To add a connection or change a setting, edit the section in `with_config`. It runs after the provider read the environment, so your values win. `connection_mut` returns a connection to change, and `add_connection` adds one, built with `ConnectionConfig::new` and its `with_*` methods:

```rust no_run
use laravel::Application;
use laravel::foundation::ApplicationBuilder;
use laravel_kafka::{ConnectionConfig, KafkaConfig, KafkaServiceProvider, Sasl, SaslMechanism, SecurityProtocol};

pub fn configure() -> ApplicationBuilder {
    Application::configure()
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new());
        })
        .with_config(|config, env| {
            let kafka = config.section_mut::<KafkaConfig>();

            kafka.connection_mut("default").brokers = "kafka-1:9092,kafka-2:9092".into();

            kafka.add_connection(
                "analytics",
                ConnectionConfig::new("analytics-kafka:9092")
                    .with_security_protocol(SecurityProtocol::Ssl)
                    .with_sasl(Sasl::new(
                        "analytics",
                        env.get::<String>("ANALYTICS_KAFKA_PASSWORD").unwrap_or_default(),
                        SaslMechanism::ScramSha512,
                    ))
                    .with_group_id("my-app")
                    .with_option("client.id", "my-app")
                    .with_producer_option("linger.ms", 5)
                    .with_consumer_option("auto.offset.reset", "earliest"),
            );
        })
}
```

`ConnectionConfig::new` starts from the same defaults as the `default` connection, without reading the environment, so its consumer group is `laravel` until you call `with_group_id`. The `with_serializer` and `with_deserializer` methods set the serializer and deserializer of a single connection.

Then use a connection by its name, with `kafka::connection("analytics")`. It has the same `publish`, `publish_sync` and `consumer` methods as the crate's functions:

```rust no_run
use laravel_kafka as kafka;
use serde_json::json;

pub async fn track_page_view() -> laravel_kafka::Result<()> {
    kafka::connection("analytics")
        .publish("page-views")
        .with_body(json!({ "path": "/" }))
        .send()
        .await
}
```

Every connection has a single producer, created the first time a message is published through it, and shared by every message published through it. Asking for a connection that is not configured panics, unless Kafka is [faked](/testing/fake). See [connections](/advanced-usage/connections) for more.

To read the configuration, take the section as `Section<KafkaConfig>` in a handler, route, command or consumer, or call `kafka::config()`:

```rust no_run
use laravel::config::Section;
use laravel_kafka::{self as kafka, KafkaConfig};

pub async fn brokers(config: Section<KafkaConfig>) -> String {
    config
        .default_connection()
        .map(|connection| connection.brokers.clone())
        .unwrap_or_default()
}

pub fn consumer_group_id() -> String {
    kafka::default_connection().config().consumer.group_id.clone()
}
```

### Replacing the services

The services are bound in the container as trait objects: `Arc<dyn MessageSerializer>`, `Arc<dyn MessageDeserializer>`, `Arc<dyn Logger>` and `Arc<dyn RestartSignalStore>`. The default logger logs consumer errors with tracing, while the consumer reports failed messages through the application's error handler, the way failed jobs are reported, and the default restart signal store uses the application's cache. Bind your own implementation in `with_services` to replace one, and the application's factory uses it:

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

The serializer and deserializer of a connection, set with `with_serializer` and `with_deserializer`, take precedence over the ones bound in the container. See [setting global configurations](/advanced-usage/setting-global-configuration) for more.

### Using the package without the framework

Outside a Laravel application, the crate's functions use a global factory, built with `KafkaConfig::from_process_env()` the first time you use it. It reads the same variables, but it does not load a `.env` file, so use a crate such as [dotenvy](https://crates.io/crates/dotenvy) if you keep your settings in one. Handlers can't inject services there, because there is no container.

To configure it in code, call `kafka::configure` before producing or consuming any message. As nothing flushes the queued messages outside an application, call `kafka::flush()` before your program exits, or publish with `kafka::publish_sync`:

```rust no_run
use laravel_kafka::{self as kafka, ConnectionConfig, KafkaConfig};
use serde_json::json;

#[tokio::main]
async fn main() -> laravel_kafka::Result<()> {
    let mut config = KafkaConfig::from_process_env();
    config.connection_mut("default").brokers = "kafka-1:9092,kafka-2:9092".into();
    config.add_connection("analytics", ConnectionConfig::new("analytics-kafka:9092"));

    kafka::configure(config);

    kafka::publish("orders").with_body(json!({ "id": 1 })).send().await?;

    kafka::flush().await?;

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
