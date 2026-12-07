---
title: Stop consumer when there are no messages left
weight: 6
---

Stopping consumers after the last received message is useful if you want to consume all messages from a given
topic and stop your consumer when the last message arrives.

You can do it by adding a call to the `stop_when_empty` method when creating your consumer. [Consumers declared with `#[consumer]`](../consuming-messages/class-structure.md) can use the `--stop-when-empty` option of the `kafka:consume` command instead.

```rust
use laravel_kafka::{self as kafka, ConsumerMessage};

let consumer = kafka::consumer(["topic"])
    .with_group_id("group")
    .stop_when_empty()
    .with_handler(async |message: ConsumerMessage| {
        // Handle the message...
    })
    .build()?;

consumer.consume().await?;
```

When consuming a topic with multiple partitions, the consumer stops only after all assigned partitions have been fully read. Reaching the end of a single partition does not stop the consumer while other partitions still have messages to be processed.

For the consumer to detect the end of a partition as soon as it is reached, the `enable.partition.eof` option must be set to `true` in the consumer options. Without it, the consumer stops only when no message is received within the consumer timeout (defined by the `consumer.timeout_ms` field of the connection configuration).

```rust
use laravel_kafka::{self as kafka, ConsumerMessage};

let consumer = kafka::consumer(["topic"])
    .with_group_id("group")
    .with_option("enable.partition.eof", true)
    .stop_when_empty()
    .with_handler(async |message: ConsumerMessage| {
        // Handle the message...
    })
    .build()?;
```

Timeouts received before the consumer has any partition assigned are ignored, because joining a consumer group may take longer than the consumer timeout. This means a consumer that never gets a partition assigned (for example, when the group has more consumers than the topic has partitions) keeps waiting for one. If that can happen in your setup, use `stop_after_seconds` (or the `--max-time` option of the `kafka:consume` command) to limit how long the consumer runs.

```+parse
<x-sponsors.request-sponsor/>
```
