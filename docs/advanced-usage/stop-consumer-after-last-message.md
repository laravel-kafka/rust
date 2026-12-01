---
title: Stop consumer after last messages
weight: 6
---

Stopping consumers after the last received message is useful if you want to consume all messages of a topic and stop your consumer when the last message arrives.

You can do it by calling the `stop_after_last_message` method when you build a consumer in code with `kafka::consumer(..)`:

```rust no_run
use laravel_kafka::{self as kafka, ConsumerMessage};

async fn print_order(message: ConsumerMessage) {
    println!("{}", message.body());
}

async fn consume_all_orders() -> laravel_kafka::Result<()> {
    kafka::consumer(["orders"])
        .with_consumer_group_id("orders")
        .stop_after_last_message(true)
        .with_handler(print_order)
        .build()?
        .consume()
        .await
}
```

When consuming a topic with multiple partitions, the consumer stops only after all assigned partitions have been fully read. Reaching the end of a single partition does not stop the consumer while other partitions still have messages to be processed.

For the consumer to detect the end of a partition as soon as it is reached, set the `enable.partition.eof` option to `true`. Without it, the consumer stops only when no message is received within the consumer timeout (the `consumer_timeout_ms` setting, `KAFKA_CONSUMER_DEFAULT_TIMEOUT`).

```rust no_run
use laravel_kafka::{self as kafka, ConsumerMessage};

async fn print_order(message: ConsumerMessage) {
    println!("{}", message.body());
}

async fn consume_all_orders() -> laravel_kafka::Result<()> {
    kafka::consumer(["orders"])
        .with_consumer_group_id("orders")
        .with_option("enable.partition.eof", true)
        .stop_after_last_message(true)
        .with_handler(print_order)
        .build()?
        .consume()
        .await
}
```

Timeouts received before the consumer has any partition assigned are ignored, because joining a consumer group may take longer than the consumer timeout. This means a consumer that never gets a partition assigned (for example, when the group has more consumers than the topic has partitions) keeps waiting for one. If that can happen in your setup, use `with_max_time` to limit how long the consumer runs.

The `kafka:consume` command has no option to stop after the last message. It can stop after a number of messages with `--maxMessage`, or after a number of seconds with `--maxTime`.
