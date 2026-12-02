---
title: Stop consumer when there are no messages left
weight: 6
---

Stopping consumers after the last received message is useful if you want to consume all messages of a topic and stop your consumer when the last message arrives.

You can do it by calling the `stop_when_empty` method when you build a consumer in code. [Consumers declared with `#[consumer]`](/consuming-messages/class-structure) can use the `--stop-when-empty` option of the `kafka:consume` command instead:

```rust no_run
use laravel_kafka::{self as kafka, ConsumerMessage};

async fn print_order(message: ConsumerMessage) {
    println!("{}", message.body());
}

async fn consume_all_orders() -> laravel_kafka::Result<()> {
    kafka::consumer(["orders"])
        .with_group_id("orders")
        .stop_when_empty()
        .with_handler(print_order)
        .build()?
        .consume()
        .await
}
```

```bash
laravel kafka:consume store_order --stop-when-empty
```

The consumer stops with the `StopReason::Empty` reason, which the `ConsumerStopped` [event](/advanced-usage/events) carries.

When consuming a topic with multiple partitions, the consumer stops only after all assigned partitions have been fully read. Reaching the end of a single partition does not stop the consumer while other partitions still have messages to be processed.

For the consumer to detect the end of a partition as soon as it is reached, set the `enable.partition.eof` option to `true`. Without it, the consumer stops only when no message is received within the consumer timeout (the `consumer.timeout_ms` setting of the [connection](/advanced-usage/connections), `KAFKA_CONSUMER_DEFAULT_TIMEOUT`).

```rust no_run
use laravel_kafka::{self as kafka, ConsumerMessage};

async fn print_order(message: ConsumerMessage) {
    println!("{}", message.body());
}

async fn consume_all_orders() -> laravel_kafka::Result<()> {
    kafka::consumer(["orders"])
        .with_group_id("orders")
        .with_option("enable.partition.eof", true)
        .stop_when_empty()
        .with_handler(print_order)
        .build()?
        .consume()
        .await
}
```

Timeouts received before the consumer has any partition assigned are ignored, because joining a consumer group may take longer than the consumer timeout. This means a consumer that never gets a partition assigned (for example, when the group has more consumers than the topic has partitions) keeps waiting for one. If that can happen in your setup, use `stop_after_seconds` (or the `--max-time` option of the `kafka:consume` command) to limit how long the consumer runs.

A [faked consumer](/testing/mocking-your-kafka-consumer) stops once it handled every message given to the fake, with the same `StopReason::Empty` reason.
