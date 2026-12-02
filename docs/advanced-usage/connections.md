---
title: Connections
weight: 1
---

A connection holds everything needed to talk to a Kafka cluster: the brokers, the authentication settings and the librdkafka options used by producers and consumers. Connections live in the `connections` field of the `KafkaConfig` config section, and its `default` field names the one used when you don't specify one.

The `default` connection reads the same environment variables as the PHP package, so an application talking to a single cluster only needs its `.env` file:

```ini
KAFKA_CONNECTION=default
KAFKA_BROKERS=kafka-1:9092,kafka-2:9092
KAFKA_SECURITY_PROTOCOL=PLAINTEXT
KAFKA_CONSUMER_GROUP_ID=orders
```

To add more connections, or change a setting in code, change the section in `with_config`. The callback runs after the providers read their sections from the environment, which it receives as its second argument:

```rust no_run
// src/app.rs
use laravel::Application;
use laravel::foundation::ApplicationBuilder;
use laravel_kafka::{ConnectionConfig, KafkaConfig, KafkaServiceProvider, Sasl, SaslMechanism, SecurityProtocol};

pub fn configure() -> ApplicationBuilder {
    Application::configure()
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new());
        })
        .with_config(|config, env| {
            let username = env.get::<String>("KAFKA_ANALYTICS_USERNAME").unwrap_or_default();
            let password = env.get::<String>("KAFKA_ANALYTICS_PASSWORD").unwrap_or_default();
            let brokers = env.get::<String>("KAFKA_ANALYTICS_BROKERS").unwrap_or_default();

            config.section_mut::<KafkaConfig>().add_connection(
                "analytics",
                ConnectionConfig::new(brokers)
                    .with_security_protocol(SecurityProtocol::SaslSsl)
                    .with_sasl(Sasl::new(username, password, SaslMechanism::ScramSha512))
                    .with_producer_option("enable.idempotence", true)
                    .with_group_id("analytics"),
            );
        })
}
```

`ConnectionConfig::new` starts from the same defaults as the PHP package. Change an existing connection with `connection_mut`, such as `config.section_mut::<KafkaConfig>().connection_mut("default").brokers = "kafka:9092".into()`.

Outside a Laravel application, build the configuration yourself and give it to `kafka::configure`:

```rust no_run
use laravel_kafka::{self as kafka, ConnectionConfig, KafkaConfig};

fn main() {
    let mut config = KafkaConfig::from_process_env();
    config.add_connection("analytics", ConnectionConfig::new("analytics-kafka:9092"));

    kafka::configure(config);
}
```

### Using a connection

`kafka::publish`, `kafka::publish_sync` and `kafka::consumer` use the default connection. To use another one, call the same methods on the connection returned by `kafka::connection`:

```rust no_run
use laravel_kafka::{self as kafka, ConsumerMessage};
use serde_json::json;

async fn print_page_view(message: ConsumerMessage) {
    println!("{}", message.body());
}

async fn track_page_views() -> laravel_kafka::Result<()> {
    let analytics = kafka::connection("analytics");

    analytics.publish("page-views").with_body(json!({ "path": "/" })).send().await?;

    analytics
        .consumer(["page-views"])
        .with_handler(print_page_view)
        .build()?
        .consume()
        .await
}
```

`kafka::default_connection()` returns the default connection. Connections are created on first use and then shared, and `kafka::connection` panics when the connection is not configured, unless Kafka is [faked](/testing/fake).

[Consumers declared with `#[consumer]`](/consuming-messages/class-structure) use the connection given by their `connection` option, or the default connection:

```rust no_run
use laravel_kafka::{ConsumerMessage, consumer};

#[consumer(topics = ["page-views"], connection = "analytics")]
pub async fn record_page_view(message: ConsumerMessage) -> laravel::Result<()> {
    println!("{}", message.body());

    Ok(())
}

fn main() {}
```

### Configuration reference

| Field | Description |
| --- | --- |
| `brokers` | A comma separated list of brokers. |
| `security_protocol` | The security protocol: `SecurityProtocol::Plaintext`, `Ssl`, `SaslPlaintext` or `SaslSsl`. |
| `sasl` | The SASL credentials, see [SASL authentication](/advanced-usage/sasl-authentication). When they are set, the `SASL_SSL` protocol is used when `security_protocol` is `Ssl` or `SaslSsl`, and `SASL_PLAINTEXT` otherwise. |
| `options` | librdkafka options applied to both producers and consumers. |
| `producer.options` | librdkafka options applied only to the producer. |
| `producer.serializer` | The serializer of the published messages. Defaults to the `MessageSerializer` bound in the container, the JSON serializer. |
| `producer.flush_timeout_ms` | How long a flush waits for queued messages to be delivered. |
| `producer.flush_retries` | How many times a flush is retried before giving up. |
| `producer.flush_retry_sleep_ms` | How long to wait between flush retries. |
| `consumer.group_id` | The default consumer group. |
| `consumer.auto_commit` | Whether consumers commit offsets automatically after handling each message. |
| `consumer.timeout_ms` | How long the consumer waits for a message before polling again. |
| `consumer.options` | librdkafka options applied only to consumers. |
| `consumer.deserializer` | The deserializer of the consumed messages. Defaults to the `MessageDeserializer` bound in the container, the JSON deserializer. |

`ConnectionConfig` has a method for most fields: `with_security_protocol`, `with_sasl`, `with_option`, `with_producer_option`, `with_consumer_option`, `with_group_id`, `with_serializer` and `with_deserializer`.

The `default` connection reads its fields from these environment variables:

| Variable | Field | Default |
| --- | --- | --- |
| `KAFKA_BROKERS` | `brokers` | `localhost:9092` |
| `KAFKA_SECURITY_PROTOCOL` | `security_protocol` | `PLAINTEXT` |
| `KAFKA_USERNAME`, `KAFKA_PASSWORD`, `KAFKA_MECHANISMS` | `sasl` | No SASL. The mechanism defaults to `PLAIN`. |
| `KAFKA_DEBUG` | `options`, setting `debug` to `all` | `false` |
| `KAFKA_COMPRESSION_TYPE` | `producer.options`, setting `compression.codec` | `snappy` |
| `KAFKA_CONSUMER_GROUP_ID` | `consumer.group_id` | The slug of `APP_NAME` |
| `KAFKA_AUTO_COMMIT` | `consumer.auto_commit` | `true` |
| `KAFKA_CONSUMER_DEFAULT_TIMEOUT` | `consumer.timeout_ms` | `2000` |
| `KAFKA_OFFSET_RESET` | `consumer.options`, setting `auto.offset.reset` | `latest` |

The consumer builder methods, such as `with_sasl`, `with_option`, `with_group_id` and `with_auto_commit`, can still be used to override the configuration of the connection for a single consumer.
