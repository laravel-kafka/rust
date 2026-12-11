---
title: Connections
weight: 1
---

A connection holds everything needed to talk to a Kafka cluster: the brokers, the authentication settings and the librdkafka options used by producers and consumers. Connections are defined in the `connections` field of the `KafkaConfig` config section, and its `default` field defines which one is used when you don't specify one.

The `default` connection is read from your `.env` file. To add more connections, change the section in the `with_config` callback of your `src/app.rs` file, which receives the environment as its second argument:

```rust
use laravel::Application;
use laravel_kafka::{ConnectionConfig, KafkaConfig, Sasl, SaslMechanism, SecurityProtocol};

Application::configure()
    .with_config(|config, env| {
        let brokers = env.get::<String>("KAFKA_ANALYTICS_BROKERS").unwrap_or_default();
        let username = env.get::<String>("KAFKA_ANALYTICS_USERNAME").unwrap_or_default();
        let password = env.get::<String>("KAFKA_ANALYTICS_PASSWORD").unwrap_or_default();

        config.section_mut::<KafkaConfig>().add_connection(
            "analytics",
            ConnectionConfig::new(brokers)
                .with_security_protocol(SecurityProtocol::SaslSsl)
                .with_sasl(Sasl::new(username, password, SaslMechanism::ScramSha512))
                .with_producer_option("enable.idempotence", true)
                .with_group_id("analytics"),
        );
    });
```

```+parse
<x-sponsors.request-sponsor/>
```

`ConnectionConfig::new` starts from the same defaults as the `default` connection. To change an existing connection, use `connection_mut`, such as `config.section_mut::<KafkaConfig>().connection_mut("default")`. Outside a Laravel application, build the configuration with `KafkaConfig::from_process_env()` and give it to `kafka::configure`.

### Using a connection

The `kafka::publish`, `kafka::publish_sync` and `kafka::consumer` functions use the default connection. To use another one, call them on the connection returned by `kafka::connection`:

```rust
use laravel_kafka::{self as kafka, ConsumerMessage};
use serde_json::json;

kafka::connection("analytics").publish("page-views").with_body(json!({ "path": "/" })).send().await?;

kafka::connection("analytics")
    .consumer(["page-views"])
    .with_handler(async |message: ConsumerMessage| {
        // Record the page view...
    })
    .build()?
    .consume()
    .await?;
```

`kafka::default_connection()` returns the default connection. Connections are created on first use and then shared, and `kafka::connection` panics when the connection is not configured, unless Kafka is [faked](../testing/fake.md).

[Consumers declared with `#[consumer]`](../consuming-messages/class-structure.md) use the connection given by their `connection` option, or the default connection.

### Configuration reference

| Field | Description |
| --- | --- |
| `brokers` | A comma separated list of brokers. |
| `security_protocol` | The security protocol: `SecurityProtocol::Plaintext`, `Ssl`, `SaslPlaintext` or `SaslSsl`. |
| `sasl` | The SASL credentials, see [SASL authentication](sasl-authentication.md). SASL is used when they are set, with the `SASL_SSL` protocol when `security_protocol` is `Ssl` or `SaslSsl`, and `SASL_PLAINTEXT` otherwise. |
| `options` | librdkafka options applied to both producers and consumers. |
| `producer.options` | librdkafka options applied only to the producer. |
| `producer.serializer` | The serializer of the published messages. Defaults to the `MessageSerializer` bound in the container, the JSON serializer. |
| `producer.flush_timeout_ms` | How long to wait for queued messages to be delivered when flushing the producer. |
| `producer.flush_retries` | How many times to retry flushing before giving up. |
| `producer.flush_retry_sleep_ms` | How long to wait between flush retries. |
| `producer.transaction_timeout_ms` | How long to wait for Kafka when initializing, committing or aborting a transaction. Defaults to 30 seconds, and must be at least 1 millisecond. |
| `consumer.group_id` | The default consumer group id. |
| `consumer.auto_commit` | Whether offsets are committed automatically. The offset of each message is stored once it is handled, and librdkafka commits the stored offsets in the background. |
| `consumer.timeout_ms` | How long the consumer waits for a message before polling again. |
| `consumer.options` | librdkafka options applied only to consumers. |
| `consumer.deserializer` | The deserializer of the consumed messages. Defaults to the `MessageDeserializer` bound in the container, the JSON deserializer. |

`ConnectionConfig` has a method for most fields: `with_security_protocol`, `with_sasl`, `with_option`, `with_producer_option`, `with_consumer_option`, `with_group_id`, `with_transaction_timeout`, `with_serializer` and `with_deserializer`.

The `default` connection reads its fields from these environment variables:

| Variable | Field | Default |
| --- | --- | --- |
| `KAFKA_BROKERS` | `brokers` | `localhost:9092` |
| `KAFKA_SECURITY_PROTOCOL` | `security_protocol` | `PLAINTEXT` |
| `KAFKA_USERNAME`, `KAFKA_PASSWORD`, `KAFKA_MECHANISM` | `sasl` | No SASL. The mechanism defaults to `PLAIN`. |
| `KAFKA_DEBUG` | `options`, setting `debug` to `all` | `false` |
| `KAFKA_COMPRESSION_TYPE` | `producer.options`, setting `compression.codec` | `snappy` |
| `KAFKA_CONSUMER_GROUP_ID` | `consumer.group_id` | The slug of `APP_NAME` |
| `KAFKA_AUTO_COMMIT` | `consumer.auto_commit` | `true` |
| `KAFKA_CONSUMER_DEFAULT_TIMEOUT` | `consumer.timeout_ms` | `2000` |
| `KAFKA_OFFSET_RESET` | `consumer.options`, setting `auto.offset.reset` | `latest` |

The consumer builder methods, such as `with_sasl`, `with_option` and `with_auto_commit`, can still be used to override the connection configuration for a single consumer.
