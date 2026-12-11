---
title: Installation and Setup
weight: 3
---

You can install this package using cargo:

```bash
cargo add laravel-kafka-rs
```

The crate is published as `laravel-kafka-rs`, but you import it as `laravel_kafka`, like `use laravel_kafka as kafka;`.

Message bodies are [serde_json](https://crates.io/crates/serde_json) values, so you will probably want `serde` and `serde_json` as well:

```bash
cargo add serde --features derive
cargo add serde_json
```

Then register the `KafkaServiceProvider` in the `configure` function of your `src/app.rs` file. It binds the services producers and consumers use, discovers the [consumers](consuming-messages/class-structure.md) of your `app` crate, flushes the messages you publish, and registers the `kafka:consume`, `kafka:consumers` and `kafka:restart-consumers` commands:

```rust
use laravel::Application;
use laravel_kafka::KafkaServiceProvider;

Application::configure()
    .with_providers(|providers| {
        providers.add(KafkaServiceProvider::new());
    })
```

The package works with its default configuration, reading the brokers and credentials from environment variables such as `KAFKA_BROKERS`, `.env` file included. There is no configuration file to publish: the configuration is the `KafkaConfig` section, and to customize it, for instance to add [connections](advanced-usage/connections.md), change it in `with_config`. It runs after the provider reads the environment, so your values win:

```rust
use laravel::Application;
use laravel_kafka::{ConnectionConfig, KafkaConfig, KafkaServiceProvider};

Application::configure()
    .with_providers(|providers| {
        providers.add(KafkaServiceProvider::new());
    })
    .with_config(|config, _env| {
        let kafka = config.section_mut::<KafkaConfig>();

        kafka.connection_mut("default").brokers = "kafka-1:9092,kafka-2:9092".into();

        kafka.add_connection("analytics", ConnectionConfig::new("analytics-kafka:9092"));
    })
```

```+parse
<x-sponsors.request-sponsor/>
```

This is the default configuration. Each entry of `connections` points to a Kafka cluster, see the [connections](advanced-usage/connections.md) documentation for details.

| Field | Environment variable | Default |
| --- | --- | --- |
| `default` | `KAFKA_CONNECTION` | `default` |
| `connections` | | the `default` connection |
| `message_id_key` | `KAFKA_MESSAGE_ID_KEY` | `laravel-kafka::message-id` |
| `cache_store` | `KAFKA_CACHE_STORE` | none, the default cache store of the application |
| `restart_signal_path` | `KAFKA_RESTART_SIGNAL_PATH` | `storage/framework/cache/laravel-kafka-consumer-restart` |

`default` names the connection used when none is specified, for example by `kafka::publish` or `kafka::consumer`. Each connection is a `ConnectionConfig`, and these are the fields of the `default` one:

| Field | Environment variable | Default |
| --- | --- | --- |
| `brokers` | `KAFKA_BROKERS` | `localhost:9092` |
| `security_protocol` | `KAFKA_SECURITY_PROTOCOL` | `PLAINTEXT` |
| `sasl` | `KAFKA_USERNAME`, `KAFKA_PASSWORD` and `KAFKA_MECHANISM` | none, with `PLAIN` as the mechanism |
| `options` | `KAFKA_DEBUG` sets `debug` to `all` | none |
| `producer.flush_timeout_ms` | | `1000` |
| `producer.flush_retries` | | `10` |
| `producer.flush_retry_sleep_ms` | | `100` |
| `producer.transaction_timeout_ms` | | `30000` |
| `producer.options` | `KAFKA_COMPRESSION_TYPE` sets `compression.codec` | `compression.codec` set to `snappy` |
| `producer.serializer` | | the serializer bound in the container |
| `consumer.group_id` | `KAFKA_CONSUMER_GROUP_ID` | the slug of `APP_NAME`, or `laravel` |
| `consumer.auto_commit` | `KAFKA_AUTO_COMMIT` | `true` |
| `consumer.timeout_ms` | `KAFKA_CONSUMER_DEFAULT_TIMEOUT` | `2000` |
| `consumer.options` | `KAFKA_OFFSET_RESET` sets `auto.offset.reset` | `auto.offset.reset` set to `latest` |
| `consumer.deserializer` | | the deserializer bound in the container |

The `options` of a connection are [librdkafka options](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md) applied to both producers and consumers, while `producer.options` and `consumer.options` apply to one side only. Options that only apply to consumers are removed from the producer configuration, so librdkafka does not reject it.

SASL is used when `KAFKA_USERNAME` is set, with `SASL_SSL` when the security protocol is `SSL` or `SASL_SSL`, and `SASL_PLAINTEXT` otherwise. See [SASL authentication](advanced-usage/sasl-authentication.md).

The default consumer group is named after your application, so applications consuming from the same cluster don't join each other's group by accident: with `APP_NAME="Acme Shop"`, it is `acme-shop`. `auto.offset.reset` defines where a consumer group starts reading when it has no committed offset: `latest`, `earliest` or `none`. `KAFKA_COMPRESSION_TYPE` accepts `none`, `gzip`, `lz4`, `snappy` or `zstd` (the last one needs the `zstd` feature).

Boolean variables accept `true`, `1`, `on` and `yes`, or `false`, `0`, `off` and `no`. A boolean, number or security protocol that doesn't parse is ignored, and the default value is used instead.

Inside an application, the signal sent by `kafka:restart-consumers` is stored in the cache store named by `cache_store`, or in the default cache store of the application when it is not set. Consumers and the command must share it, so use a store every server shares, such as `database` or `redis`. The application does not start when `KAFKA_CACHE_STORE` names a store the cache configuration does not define. The `restart_signal_path` file is only used outside an application.

`ConnectionConfig::new` starts from the same defaults as the `default` connection, without reading the environment, so its consumer group is `laravel` until you call `with_group_id`. To read the configuration, take the section as `Section<KafkaConfig>` in a handler, route, command or consumer, or call `kafka::config()`.

The serializer, the deserializer and the restart signal store are bound in the container as `Arc<dyn MessageSerializer>`, `Arc<dyn MessageDeserializer>` and `Arc<dyn RestartSignalStore>`, and you can bind your own in `with_services`. See [setting global configuration](advanced-usage/setting-global-configuration.md).

### Cargo features

Every feature is opt in, and none of them is needed to use the package in a Laravel application:

| Feature | Description |
| --- | --- |
| `avro` | Avro serialization with a Confluent compatible schema registry. See [custom serializers](producing-messages/custom-serializers.md). |
| `ssl` | Build librdkafka with SSL support, using the OpenSSL installed on your system. |
| `ssl-vendored` | Build librdkafka with SSL support, compiling OpenSSL from source. |
| `gssapi` | Build librdkafka with SASL GSSAPI (Kerberos) support. |
| `zstd` | Build librdkafka with zstd compression support. |
| `cmake-build` | Build librdkafka with CMake. |
| `dynamic-linking` | Link against the librdkafka installed on your system instead of building it. It must then be available at runtime on every machine running your application. |

Every feature but `avro` is forwarded to the rdkafka crate as is:

```bash
cargo add laravel-kafka-rs --features avro,ssl
```

### Using the package without the framework

Outside a Laravel application, the crate's functions use a global factory, built with `KafkaConfig::from_process_env()` the first time you use it. It reads the same environment variables, but does not load a `.env` file, and handlers can't inject services, as there is no container. Run your code on a [tokio](https://tokio.rs) runtime, for example with `#[tokio::main]`.

To configure it in code, call `kafka::configure` before producing or consuming any message. As nothing flushes the queued messages outside an application, call `kafka::flush()` before your program exits, or publish with `kafka::publish_sync`:

```rust
use laravel_kafka::{self as kafka, ConnectionConfig, KafkaConfig};
use serde_json::json;

let mut config = KafkaConfig::from_process_env();
config.add_connection("analytics", ConnectionConfig::new("analytics-kafka:9092"));

kafka::configure(config);

kafka::publish("orders").with_body(json!({ "id": 1 })).send().await?;

kafka::flush().await?;
```

To replace the services too, build a `Factory` and give it to `kafka::swap`. Neither function changes the factory of a Laravel application, which you configure with `with_config` and `with_services` instead.
