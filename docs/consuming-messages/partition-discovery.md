---
title: Partition Discovery and Dynamic Assignment
weight: 4
---

The Laravel Kafka package provides several methods to discover and work with partition assignments dynamically, which is especially useful when you need to set specific offsets but don't know the partition numbers in advance.

```+parse
<x-sponsors.request-sponsor/>
```

## Getting Assigned Partitions

While consuming, you can retrieve the current partition assignment from the consumer, which is passed to handlers and to the `before_consuming` and `after_consuming` callbacks:

```rust
use laravel_kafka::{self as kafka, Consumer, ConsumerMessage};

let consumer = kafka::consumer(["my-topic"])
    .with_group_id("my-group")
    .with_handler(|message: ConsumerMessage, consumer: Consumer| async move {
        // Returns a Vec of TopicPartition values
        for partition in consumer.assigned_partitions() {
            tracing::debug!("Topic: {}, Partition: {}", partition.topic(), partition.partition());
        }
    })
    .build()?;

consumer.consume().await?;
```

**Note:** `assigned_partitions()` returns an empty `Vec` before the consumer starts consuming, until the broker assigns partitions to it, and after it stops consuming. To react to assignments when they happen, use the callbacks described below.

## Partition Assignment Callbacks

You can set a callback that gets executed whenever partitions are assigned to your consumer:

```rust
use laravel_kafka::{self as kafka, Consumer, ConsumerMessage, TopicPartition};

let consumer = kafka::consumer(["my-topic"])
    .with_group_id("my-group")
    .on_partitions_assigned(|partitions: &[TopicPartition], consumer: &Consumer| {
        println!("Assigned {} partitions:", partitions.len());

        for partition in partitions {
            println!("Topic: {}, Partition: {}", partition.topic(), partition.partition());
        }
    })
    .with_handler(|message: ConsumerMessage| async move {
        // Handle message
    });
```

This callback is particularly useful for:
- Logging partition assignments for debugging
- Initializing partition specific resources
- Tracking partition assignment changes during rebalancing

To run code when partitions are taken away from your consumer, use the `on_partitions_revoked` method. Its callback runs before the partitions are removed from the assignment, so a consumer using [manual commits](../advanced-usage/manual-commit.md) can still commit the offsets of the messages it processed. Both callbacks receive the consumer as their second argument. They are synchronous, so they can't await the `commit` method of the consumer. Commit with the underlying `rdkafka` consumer instead, which the `kafka_consumer` method returns while the consumer is consuming:

```rust
use laravel_kafka::rdkafka::consumer::{CommitMode, Consumer as _};
use laravel_kafka::{self as kafka, Consumer, ConsumerMessage, TopicPartition};

let consumer = kafka::consumer(["my-topic"])
    .with_group_id("my-group")
    .with_auto_commit(false)
    .on_partitions_revoked(|partitions: &[TopicPartition], consumer: &Consumer| {
        if let Some(kafka) = consumer.kafka_consumer()
            && let Err(error) = kafka.commit_consumer_state(CommitMode::Sync)
        {
            tracing::error!(%error, "Couldn't commit before the partitions were revoked");
        }
    })
    .with_handler(|message: ConsumerMessage| async move {
        // Handle message
    });
```

Each builder holds a single assignment callback and a single revocation callback, so calling either method again replaces the previous callback. Inside a Laravel application, every assignment and revocation also dispatches the `PartitionsAssigned` and `PartitionsRevoked` [events](../advanced-usage/events.md).

## Dynamic Partition Assignment with Offsets

The most powerful feature is the ability to dynamically assign offsets based on discovered partitions:

```rust
use laravel_kafka::{self as kafka, ConsumerMessage, Offset, TopicPartition};

let consumer = kafka::consumer(["my-topic"])
    .with_group_id("my-group")
    .resolve_offsets_using(|partitions: Vec<TopicPartition>| {
        partitions
            .into_iter()
            .map(|partition| {
                // Set different offset strategies based on partition
                let offset = match partition.partition() {
                    // Start from the beginning for partition 0
                    0 => Offset::Beginning,
                    // Start from the end for partition 1
                    1 => Offset::End,
                    // Start from a specific offset for other partitions
                    _ => Offset::Offset(1000),
                };

                partition.with_offset(offset)
            })
            .collect()
    })
    .with_handler(|message: ConsumerMessage| async move {
        // Handle message
    });
```

## Practical Examples

### Resume from Stored Offsets

The callbacks are synchronous closures that run while librdkafka rebalances the group, so they can't await anything. Load what they need before the consumer starts, and share it with the handler. Here, the offsets are kept in the application cache, and the handler updates both the cache and the copy the closure reads on the next rebalance:

```rust
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use laravel_kafka::{self as kafka, ConsumerMessage, Offset, TopicPartition};

// Get the stored offsets from the cache
let stored: HashMap<i32, i64> = laravel::cache::get("kafka_offsets_user_events").await?.unwrap_or_default();
let offsets = Arc::new(Mutex::new(stored));
let handled = offsets.clone();

let consumer = kafka::consumer(["user-events"])
    .with_group_id("analytics-group")
    .resolve_offsets_using(move |partitions: Vec<TopicPartition>| {
        let offsets = offsets.lock().unwrap();

        partitions
            .into_iter()
            .map(|partition| {
                let offset = offsets
                    .get(&partition.partition())
                    .map(|offset| Offset::Offset(*offset))
                    .unwrap_or(Offset::Stored);

                tracing::info!(partition = partition.partition(), ?offset, "Resuming the partition");

                partition.with_offset(offset)
            })
            .collect()
    })
    .with_handler(move |message: ConsumerMessage| {
        let offsets = handled.clone();

        async move {
            // Handle message

            // Store current offset
            let snapshot = {
                let mut offsets = offsets.lock().unwrap();
                offsets.insert(message.partition(), message.offset() + 1);
                offsets.clone()
            };

            laravel::cache::put("kafka_offsets_user_events", snapshot, Duration::from_secs(30 * 24 * 60 * 60)).await
        }
    });
```

Partitions without a stored offset use `Offset::Stored`, the offset committed by the consumer group.

### Partition-Specific Processing

```rust
use laravel_kafka::{self as kafka, Consumer, ConsumerMessage, TopicPartition};

let consumer = kafka::consumer(["orders"])
    .with_group_id("order-processor")
    .on_partitions_assigned(|partitions: &[TopicPartition], consumer: &Consumer| {
        // Initialize partition specific resources
        for partition in partitions {
            let partition_id = partition.partition();

            // Each partition might handle different regions

            tracing::info!("Initialized processor for region partition {partition_id}");
        }
    })
    .with_handler(|message: ConsumerMessage| async move {
        let partition_id = message.partition();

        // Process the order for the region of the partition
    });
```

## Manual Assignment

When you know the partitions to consume in advance, assign them with the `assign_partitions` method instead. Each partition can have its own starting offset:

```rust
use laravel_kafka::{self as kafka, ConsumerMessage, Offset, TopicPartition};

let consumer = kafka::create_consumer()
    .assign_partitions([
        TopicPartition::new("my-topic", 0).with_offset(Offset::Offset(100)), // Start from offset 100
        TopicPartition::new("my-topic", 1).with_offset(Offset::End), // Start from end
    ])
    .with_handler(|message: ConsumerMessage| async move {
        // Handle message
    });
```

Manually assigned partitions are not rebalanced, so neither the partition callbacks nor the offsets closure run for them.

## Replacing the Partition Assignment

The `on_rebalance` method sets a rebalance callback, which replaces the default partition assignment. It receives the `rdkafka` consumer and a `RebalanceEvent`, and must assign or revoke the partitions itself:

```rust
use laravel_kafka::rdkafka::TopicPartitionList;
use laravel_kafka::rdkafka::consumer::{BaseConsumer, Consumer as _};
use laravel_kafka::{self as kafka, KafkaContext, RebalanceEvent};

let consumer = kafka::consumer(["my-topic"])
    .with_group_id("my-group")
    .on_rebalance(|consumer: &BaseConsumer<KafkaContext>, event: &RebalanceEvent| {
        let result = match event {
            RebalanceEvent::Assign(partitions) => {
                let mut list = TopicPartitionList::new();

                for partition in partitions {
                    list.add_partition(partition.topic(), partition.partition());
                }

                consumer.assign(&list)
            }
            RebalanceEvent::Revoke(_) => consumer.unassign(),
            RebalanceEvent::Error(error) => {
                tracing::error!(%error, "The rebalance failed");
                consumer.unassign()
            }
        };

        if let Err(error) = result {
            tracing::error!(%error, "Couldn't change the partition assignment");
        }
    });
```

This example uses the eager protocol. With the cooperative sticky strategy, use `incremental_assign` and `incremental_unassign` instead. The `PartitionsAssigned` and `PartitionsRevoked` events are still dispatched.

## Important Notes

1. **Timing**: Partition assignments happen during consumer group rebalancing, which occurs when consumers join or leave the group.

2. **Consumer Groups**: If you're using consumer groups, partition assignments are managed by Kafka's partition assignment strategy. Manual assignments override consumer group behavior.

3. **Rebalancing**: When using `on_partitions_assigned()`, `on_partitions_revoked()` or `resolve_offsets_using()`, your callbacks will be called every time a rebalance occurs. They can be used together, in any order: the partitions are assigned with the offsets returned by `resolve_offsets_using()`, and then passed to the `on_partitions_assigned()` callback. They rely on the default partition assignment, which `on_rebalance()` replaces, so they can't be combined with it: the `build` method returns an error when they are. With the cooperative sticky [rebalance strategy](consumer-groups.md#partition-assignment-strategies), partitions are added to and removed from the assignment one rebalance at a time, so the callbacks receive only the partitions that were just assigned or revoked.

4. **Error Handling**: Always handle potential errors in your callbacks, and don't let them panic, as that can disrupt the rebalancing process.

5. **Performance**: Partition assignment callbacks should be fast, as they block the rebalancing process.

This partition discovery functionality solves the common problem of needing to know partition numbers before consumption starts, making it much easier to implement features like offset management, partition aware processing, and resumable consumers.
