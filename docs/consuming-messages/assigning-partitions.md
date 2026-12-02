---
title: Assigning consumers to a topic partition
weight: 3
---

Kafka clients allow you to implement your own partition assignment strategies for consumers.

If you have a topic with multiple consumers and want to assign a consumer to a specific partition of a topic, use the `assign_partitions` method of the consumer builder:

```rust no_run
use laravel_kafka::{self as kafka, TopicPartition};

fn example() {
    let partition = 1; // The partition number you want to assign.

    let builder = kafka::create_consumer()
        .assign_partitions([TopicPartition::new("your-topic-name", partition)]);
}
```

The `assign_partitions` method accepts anything that iterates over `TopicPartition` values. You can assign multiple partitions to the same consumer by adding more entries:

```rust no_run
use laravel_kafka::{self as kafka, TopicPartition};

fn example() {
    let builder = kafka::create_consumer().assign_partitions([
        TopicPartition::new("your-topic-name", 1),
        TopicPartition::new("your-topic-name", 2),
        TopicPartition::new("your-topic-name", 3),
    ]);
}
```

Assigned partitions take precedence over subscriptions. When a consumer has both, it consumes the assigned partitions only, and Kafka does not rebalance them between the members of the consumer group. If you don't want the consumer to use a group at all, call `without_consumer_group`. Kafka stores committed offsets per group, so a consumer without a group can't commit. Use it with `with_manual_commit` (and don't call `commit`), and give the partitions an explicit starting offset (see [consuming from specific offsets](/consuming-messages/consuming-from-specific-offsets)):

```rust no_run
use laravel_kafka::{self as kafka, Offset, TopicPartition};

fn example() {
    let builder = kafka::create_consumer()
        .without_consumer_group()
        .with_manual_commit()
        .assign_partitions([TopicPartition::new("your-topic-name", 0).with_offset(Offset::Beginning)]);
}
```

## Dynamic partition discovery

If you don't know the partition numbers in advance, which is common when using consumer groups, subscribe to the topics and let Kafka assign the partitions. The `on_partitions_assigned` callback tells you which partitions the consumer received:

```rust no_run
use laravel_kafka::{self as kafka, Consumer, ConsumerMessage, TopicPartition};

async fn handle(message: ConsumerMessage) {
    // Handle the message.
}

async fn example() -> laravel_kafka::Result<()> {
    kafka::consumer(["your-topic-name"])
        .with_group_id("your-group")
        .on_partitions_assigned(|partitions: &[TopicPartition], _consumer: &Consumer| {
            println!("Assigned {} partitions", partitions.len());

            for partition in partitions {
                println!("Partition: {}", partition.partition());
            }
        })
        .with_handler(handle)
        .build()?
        .consume()
        .await
}
```

For more advanced partition discovery and dynamic offset assignment, see the [partition discovery documentation](/consuming-messages/partition-discovery).
