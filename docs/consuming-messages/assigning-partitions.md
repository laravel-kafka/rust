---
title: Assigning consumers to a topic partition
weight: 3
---

Kafka clients allows you to implement your own partition assignment strategies for consumers.

```+parse
<x-sponsors.request-sponsor/>
```

If you have a topic with multiple consumers and want to assign a consumer to a specific partition topic, you can
use the `assign_partitions` method of the consumer builder:

```rust
use laravel_kafka::{self as kafka, TopicPartition};

let partition = 1; // The partition number you want to assign

let consumer = kafka::create_consumer()
    .assign_partitions([TopicPartition::new("your-topic-name", partition)]);
```

The `assign_partitions` method accepts anything that iterates over `TopicPartition` values. You can assign multiple partitions to the same consumer
by adding more entries:

```rust
use laravel_kafka::{self as kafka, TopicPartition};

let consumer = kafka::create_consumer().assign_partitions([
    TopicPartition::new("your-topic-name", 1),
    TopicPartition::new("your-topic-name", 2),
    TopicPartition::new("your-topic-name", 3),
]);
```

Assigned partitions take precedence over subscriptions, and Kafka does not rebalance them between the members of the consumer group. To leave the consumer group out, use the `without_consumer_group` method. Kafka stores committed offsets per group, so such a consumer can't commit: use it with `with_auto_commit(false)` (without calling `commit`), and give each partition a [starting offset](consuming-from-specific-offsets.md):

```rust
use laravel_kafka::{self as kafka, Offset, TopicPartition};

let consumer = kafka::create_consumer()
    .without_consumer_group()
    .with_auto_commit(false)
    .assign_partitions([TopicPartition::new("your-topic-name", 0).with_offset(Offset::Beginning)]);
```

## Dynamic Partition Discovery

If you don't know the partition numbers in advance (which is common when using consumer groups), you can use the partition discovery features:

```rust
use laravel_kafka::{self as kafka, Consumer, ConsumerMessage, TopicPartition};

let consumer = kafka::consumer(["your-topic-name"])
    .with_group_id("your-group")
    .on_partitions_assigned(|partitions: &[TopicPartition], consumer: &Consumer| {
        println!("Assigned {} partitions", partitions.len());

        for partition in partitions {
            println!("Partition: {}", partition.partition());
        }
    })
    .with_handler(|message: ConsumerMessage| async move {
        // Handle message
    });
```

For more advanced partition discovery and dynamic offset assignment, see the [Partition Discovery documentation](partition-discovery.md).
