---
title: Consuming messages from specific offsets
weight: 3
---

Kafka clients allow you to implement your own partition assignment strategies for consumers, and you can also consume messages from specific offsets.

To start consuming a partition from a given offset, assign the partition with `assign_partitions`, and set the offset on the `TopicPartition` with `with_offset`:

```rust no_run
use laravel_kafka::{self as kafka, Offset, TopicPartition};

fn example() {
    let partition = 1; // The partition number you want to assign.
    let offset = 0; // The offset you want to start consuming messages from.

    let builder = kafka::create_consumer().assign_partitions([
        TopicPartition::new("your-topic-name", partition).with_offset(Offset::Offset(offset)),
    ]);
}
```

The `Offset` enum replaces the `RD_KAFKA_OFFSET_*` constants of the PHP extension:

| Variant | Meaning |
|---|---|
| `Offset::Beginning` | The first message of the partition (`RD_KAFKA_OFFSET_BEGINNING`). |
| `Offset::End` | Only messages produced after the consumer starts (`RD_KAFKA_OFFSET_END`). |
| `Offset::Stored` | The offset committed by the consumer group (`RD_KAFKA_OFFSET_STORED`). |
| `Offset::Offset(n)` | The message at offset `n`. |
| `Offset::OffsetTail(n)` | `n` messages before the end of the partition. |

A `TopicPartition` created without `with_offset` has the `Offset::Invalid` offset, which lets librdkafka pick the committed offset, or the `auto.offset.reset` policy when there is none.

## Dynamic offset assignment

If you need to set offsets based on the partitions Kafka assigns to the consumer (useful when you don't know the partition numbers in advance), use the `assign_partitions_with_offsets` method. The closure receives the assigned partitions, and returns them with the offsets to start from:

```rust no_run
use laravel_kafka::{self as kafka, ConsumerMessage, Offset, TopicPartition};

async fn handle(message: ConsumerMessage) {
    // Handle the message.
}

async fn example() -> laravel_kafka::Result<()> {
    kafka::consumer(["your-topic-name"])
        .with_consumer_group_id("your-group")
        .assign_partitions_with_offsets(|partitions: Vec<TopicPartition>| {
            partitions
                .into_iter()
                .map(|partition| match partition.partition() {
                    0 => partition.with_offset(Offset::Beginning),
                    _ => partition.with_offset(Offset::End),
                })
                .collect()
        })
        .with_handler(handle)
        .build()?
        .consume()
        .await
}
```

For more information about partition discovery and advanced offset management, see the [partition discovery documentation](/consuming-messages/partition-discovery).
