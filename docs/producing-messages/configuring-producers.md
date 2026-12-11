---
title: Configuring your kafka producer
weight: 2
---

Each connection has a single producer, shared by every message published through that connection. The producer is configured in the connection configuration, the `ConnectionConfig` of the `KafkaConfig` section, see [installation and setup](../installation-and-setup.md).

```+parse
<x-sponsors.request-sponsor/>
```

### Defining configuration options

The `producer.options` of a connection accept any librdkafka option. You can check all available options [here][rdkafka_config]. Options defined in the `options` of the connection are applied to both producers and consumers. Change them in the `with_config` method of your `src/app.rs` file, on an existing connection, or with `with_option` and `with_producer_option` when you add one:

```rust
use laravel::Application;
use laravel_kafka::{ConnectionConfig, KafkaConfig};

Application::configure().with_config(|config, _env| {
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
```

The producer starts from the brokers and the security settings of the connection, then applies the `options` of the connection and its `producer.options` on top. Options that only apply to consumers, such as `auto.offset.reset` or `enable.auto.commit`, are removed, so librdkafka does not reject the configuration.

To enable the librdkafka debug logs while developing your application, set the `KAFKA_DEBUG` environment variable, which sets the `debug` option of the `default` connection to `all`, for its producer and its consumers. The PHP package doesn't read this variable. You can also set the option yourself, with `with_option("debug", "all")` for the whole connection, or `with_producer_option("debug", "all")` for the producer only:

```ini
KAFKA_DEBUG=true
```

### Flushing

The `flush_timeout_ms`, `flush_retries` and `flush_retry_sleep_ms` fields of the `producer` settings define how long to wait for queued messages to be delivered when flushing the producer, and how many times to retry before giving up. By default, each attempt waits 1000 milliseconds, and the flush is tried 10 times, 100 milliseconds apart, before it fails with `Error::CouldNotPublishMessage`.

Queued messages that could not be delivered are reported to your exception handler, and dispatched as `MessageDeliveryFailed` [events](../advanced-usage/events.md), see [asynchronous publishing](producing-messages.md#asynchronous-publishing). To be notified of the delivery of every message, register a delivery report callback on the connection with `on_delivery_report`. The callback runs on the polling thread of the producer as soon as Kafka reports each delivery, so it must return quickly: deliveries are not reported while it runs. With the `delivery.report.only.error` producer option, only failed deliveries are reported to the callback and dispatched as events.

### Configuration callbacks

librdkafka configuration callbacks, such as the delivery report, error, log and statistics callbacks, are registered on the connection, with `on_delivery_report`, `on_error`, `on_log` and `on_statistics`. Because the producer is created the first time a message is published, register them before publishing any message, for example in the `boot` method of a service provider registered after the `KafkaServiceProvider`:

```rust
use laravel_kafka as kafka;

kafka::default_connection()
    .on_error(|error, reason| tracing::error!(%error, reason, "Kafka error"))
    .on_log(|level, facility, message| tracing::debug!(?level, facility, message, "librdkafka"));
```

Delivery failures are also dispatched as `laravel_kafka::events::MessageDeliveryFailed` events, so you usually don't need a delivery report callback to find out about them. Errors and statistics are dispatched as the `KafkaErrorOccurred` and `StatisticsReported` events as well.

Callbacks registered on a connection are applied to its producer and to the consumers created using it. Registering a callback after the connection's producer was created panics, because librdkafka can't change the configuration of an existing producer.

### Transactions

Transactions deliver a group of messages all together, or not at all. To use them, set a `transactional.id` in the producer options of a dedicated connection. Every message published through that connection must then be published inside a transaction:

```rust
use laravel::Application;
use laravel_kafka::{ConnectionConfig, KafkaConfig};

Application::configure().with_config(|config, _env| {
    config.section_mut::<KafkaConfig>().add_connection(
        "payments",
        ConnectionConfig::new("kafka:9092")
            .with_producer_option("transactional.id", format!("payments-{}", std::process::id())),
    );
})
```

Then, publish the messages inside the `transaction` method of the connection. It takes the number of attempts, and an async closure receiving the connection:

```rust
use laravel_kafka as kafka;
use serde_json::json;

kafka::connection("payments")
    .transaction(3, async |connection| {
        connection.publish("ledger").with_body(json!({ "order_id": 1, "amount": 100 })).send().await?;
        connection.publish("invoices").with_body(json!({ "order_id": 1 })).send().await?;

        Ok::<_, kafka::Error>(())
    })
    .await?;
```

The transaction is committed once the closure returns, and the value returned by the closure is returned by `transaction`. If the closure returns an error, the transaction is aborted, none of its messages are delivered, and the error is returned. The closure may return any error type that implements `From<laravel_kafka::Error>`, such as `laravel::Error`. A connection without a `transactional.id` returns `Error::InvalidArgument`.

When the transactional connection is the default one, `kafka::transaction` runs the transaction on it, like `DB::transaction` does for databases. The closure still receives the connection:

```rust
use laravel_kafka as kafka;
use serde_json::json;

kafka::transaction(3, async |connection| {
    connection.publish("ledger").with_body(json!({ "order_id": 1, "amount": 100 })).send().await?;

    Ok::<_, kafka::Error>(())
})
.await?;
```

The `Factory` has the same `transaction` method, for code receiving it as `Inject<Factory>`.

Kafka only accepts messages from a producer with a `transactional.id` inside a transaction, so publishing through such a connection outside the closure of `transaction` returns `Error::TransactionRequired`, before the `PublishingMessage` event is dispatched. Faked connections behave the same way. Use a separate connection without a `transactional.id` for the messages you publish outside transactions. A `transactional.id` that is empty or only whitespace, for instance from an environment variable that is not set, leaves the connection without transactions.

Kafka reports some transaction errors as temporary. When beginning, committing or aborting the transaction fails with a retriable error, such as the transaction coordinator still loading on a new cluster, it is retried, and when Kafka requires the transaction to be aborted, it is aborted and the closure runs again. Both happen up to the given number of attempts.

Initializing transactions, which happens before the first one, and committing or aborting a transaction wait for the transaction coordinator of the cluster, and for a commit, for its messages to be delivered. Each of these calls waits for up to 30 seconds by default, and a timeout is retried like the other retriable errors, so a transaction can block for several times that long on an unreachable cluster. Keep this in mind for HTTP requests and queued jobs with their own timeouts. You can change how long to wait with the `with_transaction_timeout` method of the connection, which sets the `transaction_timeout_ms` field of its `producer` settings:

```rust
use std::time::Duration;

use laravel_kafka::ConnectionConfig;

ConnectionConfig::new("kafka:9092")
    .with_transaction_timeout(Duration::from_secs(60))
    .with_producer_option("transactional.id", format!("payments-{}", std::process::id()));
```

The timeout must be at least 1 millisecond: with a `transaction_timeout_ms` of 0, getting the producer of the connection, and so publishing or running a transaction, returns `Error::InvalidArgument`. The `begin_transaction`, `commit_transaction` and `abort_transaction` methods of the producer take an `Option<Duration>`, where `None` uses the timeout of the connection.

When a commit times out on every attempt, `transaction` returns `Error::TransactionShouldBeRetried`, but the commit may still succeed in the background, so running the transaction again could publish its messages twice. librdkafka rejects any other transaction call on that producer until the commit ends, so the connection replaces its producer, without aborting the transaction, and Kafka completes or aborts the pending transaction once the new producer initializes its transactions. An abort that times out on every attempt replaces the producer as well.

As the closure may run more than once, avoid side effects in it other than publishing messages. The producer of the connection runs one transaction at a time, so transactions can't be nested, nor run concurrently on the same connection: calling `transaction` while another transaction is running on the connection returns `Error::InvalidArgument`. Kafka allows a single producer at a time for each `transactional.id`: when a producer starts a transaction, older producers using the same id are fenced off and their transactions fail. Every process publishing transactions, such as each server or queue worker, must therefore use its own id, which is why the example includes the process id.

Some errors are fatal, such as a producer being fenced off: `transaction` returns them without aborting the transaction, usually as `Error::TransactionFatal`, as the producer can't be used anymore. The connection then discards that producer, so the next message or transaction on it uses a new one. Other transaction errors that Kafka neither asks to retry nor to abort are returned as `Error::Kafka`, and the producer is kept.

[rdkafka_config]:https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md
