---
title: Configuring your kafka producer
weight: 2
---

The producer builder, returned by the `publish` call, gives you a series of methods which you can use to configure your Kafka producer options.

### Defining configuration options

The `with_config_option` method sets a librdkafka option. You can check all available options [here][rdkafka_config]. This method sets one option per call. To set several options at once, use `with_config_options`, which takes any iterator of name and value pairs. Values can be anything that implements `ToString`:

```rust no_run
use laravel_kafka as kafka;

async fn example() -> laravel_kafka::Result<()> {
    kafka::publish()
        .on_topic("topic")
        .with_config_option("linger.ms", 5)
        .with_config_options([
            ("acks", "all"),
            ("enable.idempotence", "true"),
        ])
        .send()
        .await?;

    Ok(())
}
```

The producer starts from `bootstrap.servers` and `metadata.broker.list` (the brokers of the builder) and `compression.codec` (the `compression` field of `KafkaConfig`), then applies your options on top. Options that only apply to consumers, such as `auto.offset.reset` or `enable.auto.commit`, are removed, so librdkafka does not reject the configuration.

While you are developing your application, you can enable the librdkafka debug logs with the `with_debug_enabled` method. Unlike the PHP method, it always takes a boolean. To disable debug mode, use `with_debug_enabled(false)` or `with_debug_disabled()`:

```rust no_run
use laravel_kafka as kafka;

async fn example() -> laravel_kafka::Result<()> {
    kafka::publish()
        .on_topic("topic")
        .with_debug_enabled(true) // To enable debug mode
        .with_debug_disabled() // To disable debug mode
        .with_debug_enabled(false) // Also to disable debug mode
        .send()
        .await?;

    Ok(())
}
```

### Waiting for the delivery

When the producer sends a message, it waits for librdkafka to report its delivery. Each attempt waits for `flush_timeout_in_ms` milliseconds (1000 by default), and the producer tries `flush_retries` times (10 by default) before it fails with `Error::CouldNotPublishMessage`. Both defaults come from `KafkaConfig`, and you can change them per producer:

```rust no_run
use laravel_kafka as kafka;

async fn example() -> laravel_kafka::Result<()> {
    kafka::publish()
        .on_topic("topic")
        .with_flush_retries(3)
        .with_flush_timeout(500)
        .with_body_key("id", 1)
        .send()
        .await?;

    Ok(())
}
```

### Configuration callbacks

The builder also takes the librdkafka callbacks as closures. `with_dr_msg_cb` receives the delivery report of each message, and `with_error_cb`, `with_log_cb` and `with_stats_cb` receive the client errors, logs and statistics:

```rust no_run
use laravel_kafka::{self as kafka, DeliveryReport};

async fn example() -> laravel_kafka::Result<()> {
    kafka::publish()
        .on_topic("topic")
        .with_dr_msg_cb(|report: &DeliveryReport| {
            match &report.error {
                Some(error) => eprintln!("Could not deliver the message: {error}"),
                None => println!("Delivered to partition {} at offset {}", report.partition, report.offset),
            }
        })
        .with_error_cb(|error, reason| eprintln!("Kafka error: {error} ({reason})"))
        .with_body_key("id", 1)
        .send()
        .await?;

    Ok(())
}
```

To authenticate with SASL, use `with_sasl`, described in [SASL authentication](/advanced-usage/sasl-authentication).

[rdkafka_config]:https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md
