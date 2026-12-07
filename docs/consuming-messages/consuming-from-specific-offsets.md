---
title: Consuming messages from specific offsets
weight: 3
---

Kafka clients allows you to implement your own partition assignment strategies for consumers, and you can also consume messages from specific offsets.

If you have a topic with multiple consumers and want to assign a consumer to a specific partition offset, you can
use the `assign_partitions` method of the consumer builder, setting the offset with the `with_offset` method of the `TopicPartition`:

```rust
use laravel_kafka::{self as kafka, Offset, TopicPartition};

let partition = 1; // The partition number you want to assign.
let offset = 0; // The offset you want to start consuming messages from.

let consumer = kafka::create_consumer().assign_partitions([
    TopicPartition::new("your-topic-name", partition).with_offset(Offset::Offset(offset)),
]);
```

```+parse
<x-sponsors.request-sponsor/>
```

The offset is one of the variants of the `Offset` enum:

- `Offset::Beginning`: the first message of the partition.
- `Offset::End`: only the messages produced after the consumer starts.
- `Offset::Stored`: the offset committed by the consumer group.
- `Offset::Offset(n)`: the message at offset `n`.
- `Offset::OffsetTail(n)`: `n` messages before the end of the partition.

A `TopicPartition` created without `with_offset` has the `Offset::Invalid` offset, which lets librdkafka use the committed offset, or the `auto.offset.reset` policy when there is none.

## Dynamic Offset Assignment

If you need to assign offsets dynamically based on partition assignments (useful when you don't know partition numbers in advance), you can use the `resolve_offsets_using` method:

```rust
use laravel_kafka::{self as kafka, ConsumerMessage, Offset, TopicPartition};

let consumer = kafka::consumer(["your-topic-name"])
    .with_group_id("your-group")
    .resolve_offsets_using(|partitions: Vec<TopicPartition>| {
        partitions
            .into_iter()
            // Set different offsets based on partition or other logic
            .map(|partition| match partition.partition() {
                0 => partition.with_offset(Offset::Beginning), // Start from beginning
                _ => partition.with_offset(Offset::End), // Start from end
            })
            .collect()
    })
    .with_handler(|message: ConsumerMessage| async move {
        // Handle message
    });
```

For more information about partition discovery and advanced offset management, see the [Partition Discovery documentation](partition-discovery.md).
