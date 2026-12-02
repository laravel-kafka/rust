---
title: Configuring your kafka producer
weight: 2
---

Each connection has a single producer, shared by every message published through that connection. The producer is configured in the connection configuration, the `ConnectionConfig` of the `KafkaConfig` section (see [installation and setup](/installation-and-setup#configuration)).

### Defining configuration options

The `producer.options` of a connection accept any librdkafka option. You can check all available options [here][rdkafka_config]. Options in the `options` of the connection are applied to both producers and consumers. Set them with `with_producer_option` and `with_option` when you add a connection, or change the fields of an existing one in `with_config`:

```rust no_run
use laravel::Application;
use laravel::foundation::ApplicationBuilder;
use laravel_kafka::{ConnectionConfig, KafkaConfig, KafkaServiceProvider};

pub fn configure() -> ApplicationBuilder {
    Application::configure()
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new());
        })
        .with_config(|config, _env| {
            let kafka = config.section_mut::<KafkaConfig>();

            let default = kafka.connection_mut("default");
            default.options.insert("client.id".into(), "my-application".into());
            default.producer.options.insert("enable.idempotence".into(), "true".into());

            kafka.add_connection(
                "analytics",
                ConnectionConfig::new("analytics-kafka:9092")
                    .with_option("client.id", "my-application")
                    .with_producer_option("compression.codec", "lz4")
                    .with_producer_option("linger.ms", 5),
            );
        })
}
```

The producer starts from the brokers and the security settings of the connection, then applies the `options` of the connection and its `producer.options` on top. Options that only apply to consumers, such as `auto.offset.reset` or `enable.auto.commit`, are removed, so librdkafka does not reject the configuration.

To enable debug mode while developing your application, set `KAFKA_DEBUG=true`, which sets the `debug` option of the `default` connection to `all`, or set the option yourself with `with_option("debug", "all")`.

### Flushing

The `flush_timeout_ms`, `flush_retries` and `flush_retry_sleep_ms` fields of the `producer` settings define how long to wait for queued messages to be delivered when flushing the producer, and how many times to retry before giving up. By default, each attempt waits 1000 milliseconds, and the flush is tried 10 times, 100 milliseconds apart, before it fails with `Error::CouldNotPublishMessage`:

```rust no_run
use laravel_kafka::{ConnectionConfig, KafkaConfig};

fn configure_flushing(kafka: &mut KafkaConfig) {
    let mut connection = ConnectionConfig::new("kafka:9092");
    connection.producer.flush_timeout_ms = 500;
    connection.producer.flush_retries = 3;

    kafka.add_connection("payments", connection);
}
```

To find out about messages that could not be delivered, listen to the `MessageDeliveryFailed` [event](/advanced-usage/events). To be notified of the delivery of every message, register a delivery report callback on the connection with `on_delivery_report`.

### Configuration callbacks

librdkafka configuration callbacks, such as the delivery report, error, log and statistics callbacks, are registered on the connection, with `on_delivery_report`, `on_error`, `on_log` and `on_statistics`. Because the producer is created the first time a message is published, register them before publishing any message, once the application booted, for example in the `boot` method of a service provider registered after the `KafkaServiceProvider`:

```rust no_run
use laravel_kafka::{self as kafka, DeliveryReport};

pub fn register_kafka_callbacks() {
    kafka::default_connection()
        .on_delivery_report(|report: &DeliveryReport| match &report.error {
            Some(error) => tracing::error!(topic = %report.topic, %error, "Kafka message not delivered"),
            None => tracing::debug!(partition = report.partition, offset = report.offset, "Kafka message delivered"),
        })
        .on_error(|error, reason| tracing::error!(%error, reason, "Kafka error"))
        .on_log(|level, facility, message| tracing::debug!(?level, facility, message, "librdkafka"));
}
```

Delivery failures are also dispatched as `MessageDeliveryFailed` events, so you usually don't need a delivery report callback to find out about them. Errors and statistics are dispatched as the `KafkaErrorOccurred` and `StatisticsReported` events as well.

Callbacks registered on a connection are applied to its producer and to the consumers created using it. Registering a callback after the connection's producer was created panics, because librdkafka can't change the configuration of an existing producer.

### Transactions

Transactions deliver a group of messages all together, or not at all. To use them, set a `transactional.id` in the producer options of a dedicated connection. Every message published through that connection must then be published inside a transaction:

```rust no_run
use laravel_kafka::{ConnectionConfig, KafkaConfig};

fn add_payments_connection(kafka: &mut KafkaConfig) {
    kafka.add_connection(
        "payments",
        ConnectionConfig::new("kafka:9092")
            .with_producer_option("transactional.id", format!("payments-{}", std::process::id())),
    );
}
```

Then, publish the messages inside the `transaction` method of the connection. It takes the number of attempts, and an async closure receiving the connection:

```rust no_run
use laravel_kafka as kafka;
use serde_json::json;

async fn charge_order() -> laravel_kafka::Result<()> {
    kafka::connection("payments")
        .transaction(3, async |connection| {
            connection
                .publish("ledger")
                .with_body(json!({ "order_id": 1, "amount": 100 }))
                .send()
                .await?;

            connection
                .publish("invoices")
                .with_body(json!({ "order_id": 1 }))
                .send()
                .await?;

            Ok::<_, laravel_kafka::Error>(())
        })
        .await
}
```

The transaction is committed once the closure returns, and the value it returns is returned by `transaction`. If the closure returns an error, the transaction is aborted, none of its messages are delivered, and the error is returned. The closure may return any error type that implements `From<laravel_kafka::Error>`, such as `laravel::Error`. A connection without a `transactional.id` returns `Error::InvalidArgument`.

Kafka reports some transaction errors as temporary. When committing fails with a retriable error, the commit is retried, and when Kafka requires the transaction to be aborted, it is aborted and the closure runs again. Both happen up to the given number of attempts.

As the closure may run more than once, avoid side effects in it other than publishing messages. The producer of the connection runs one transaction at a time, so don't run transactions concurrently on the same connection. Kafka allows a single producer at a time for each `transactional.id`: when a producer starts a transaction, older producers using the same id are fenced off and their transactions fail. Every process publishing transactions, such as each server or queue worker, must therefore use its own id, which is why the example includes the process id.

[rdkafka_config]:https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md
