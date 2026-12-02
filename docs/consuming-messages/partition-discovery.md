---
title: Partition Discovery and Dynamic Assignment
weight: 4
---

The package provides several methods to discover and work with partition assignments dynamically. This is especially useful when you need to set specific offsets but don't know the partition numbers in advance.

## Getting assigned partitions

While consuming, you can read the current partition assignment from the consumer, which is passed to handlers and to the `before_consuming` and `after_consuming` callbacks:

```rust no_run
use laravel_kafka::{self as kafka, Consumer, ConsumerMessage};

async fn handle(message: ConsumerMessage, consumer: Consumer) {
    for partition in consumer.assigned_partitions() {
        tracing::debug!("Topic: {}, Partition: {}", partition.topic(), partition.partition());
    }
}

async fn example() -> laravel_kafka::Result<()> {
    kafka::consumer(["my-topic"])
        .with_group_id("my-group")
        .with_handler(handle)
        .build()?
        .consume()
        .await
}
```

`assigned_partitions` returns an empty `Vec` before the consumer starts consuming, until the broker assigns partitions to it, and after it stops consuming. To react to assignments when they happen, use the callbacks described below.

## Partition assignment callbacks

You can set a callback that runs whenever partitions are assigned to your consumer. It receives the assigned partitions and the consumer:

```rust no_run
use laravel_kafka::{self as kafka, Consumer, ConsumerMessage, TopicPartition};

async fn handle(message: ConsumerMessage) {
    // Handle the message.
}

async fn example() -> laravel_kafka::Result<()> {
    kafka::consumer(["my-topic"])
        .with_group_id("my-group")
        .on_partitions_assigned(|partitions: &[TopicPartition], _consumer: &Consumer| {
            println!("Assigned {} partitions:", partitions.len());

            for partition in partitions {
                println!("Topic: {}, Partition: {}", partition.topic(), partition.partition());
            }
        })
        .with_handler(handle)
        .build()?
        .consume()
        .await
}
```

This callback is particularly useful for logging partition assignments while debugging, initializing partition specific resources, and tracking assignment changes during rebalancing.

To run code when partitions are taken away from your consumer, use the `on_partitions_revoked` method. Its callback runs before the partitions are removed from the assignment, so a consumer using [manual commits](/advanced-usage/manual-commit) can still commit the offsets of the messages it processed. The callbacks are synchronous, so they can't await `Consumer::commit`. Commit with the underlying `rdkafka` consumer instead, which `kafka_consumer` returns while the consumer is consuming:

```rust no_run
use laravel_kafka::rdkafka::consumer::{CommitMode, Consumer as _};
use laravel_kafka::{self as kafka, Consumer, ConsumerMessage, TopicPartition};

async fn handle(message: ConsumerMessage) {
    // Handle the message.
}

fn example() {
    let builder = kafka::consumer(["my-topic"])
        .with_group_id("my-group")
        .with_manual_commit()
        .on_partitions_revoked(|_partitions: &[TopicPartition], consumer: &Consumer| {
            if let Some(kafka) = consumer.kafka_consumer()
                && let Err(error) = kafka.commit_consumer_state(CommitMode::Sync)
            {
                tracing::error!(%error, "Couldn't commit before the partitions were revoked");
            }
        })
        .with_handler(handle);
}
```

Each builder holds a single assignment callback and a single revocation callback, so calling either method again replaces the previous callback. Inside a Laravel application, every assignment and revocation also dispatches the `PartitionsAssigned` and `PartitionsRevoked` [events](/advanced-usage/events), which any number of listeners can receive.

## Dynamic partition assignment with offsets

The most powerful feature is choosing the offsets of the partitions Kafka assigns to the consumer. The closure given to `resolve_offsets_using` receives the assigned partitions, and returns the partitions to assign, with their offsets:

```rust no_run
use laravel_kafka::{self as kafka, ConsumerMessage, Offset, TopicPartition};

async fn handle(message: ConsumerMessage) {
    // Handle the message.
}

async fn example() -> laravel_kafka::Result<()> {
    kafka::consumer(["my-topic"])
        .with_group_id("my-group")
        .resolve_offsets_using(|partitions: Vec<TopicPartition>| {
            partitions
                .into_iter()
                .map(|partition| {
                    let offset = match partition.partition() {
                        // Start from the beginning for partition 0.
                        0 => Offset::Beginning,
                        // Start from the end for partition 1.
                        1 => Offset::End,
                        // Start from a specific offset for the other partitions.
                        _ => Offset::Offset(1000),
                    };

                    partition.with_offset(offset)
                })
                .collect()
        })
        .with_handler(handle)
        .build()?
        .consume()
        .await
}
```

## Practical examples

### Resume from stored offsets

The callbacks are synchronous closures that run while librdkafka rebalances the group, so they can't await anything. Load what they need before the consumer starts, and share it with the handler. In this console command, the offsets are kept in the application's cache, and the handler updates both the cache and the shared copy that the closure reads on the next rebalance:

```rust no_run
use std::collections::HashMap;
use std::process::ExitCode;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use laravel::Application;
use laravel::console::{Console, command};
use laravel_kafka::{self as kafka, ConsumerMessage, KafkaServiceProvider, Offset, TopicPartition};

const OFFSETS: &str = "kafka_offsets_user_events";

/// Consume the user events, resuming from the offsets stored in the cache.
#[command("analytics:consume", long_running)]
async fn consume_user_events(console: &mut Console) -> laravel::Result<()> {
    let stored: HashMap<i32, i64> = laravel::cache::get(OFFSETS).await?.unwrap_or_default();
    let offsets = Arc::new(Mutex::new(stored));
    let shutdown = console.trap_shutdown()?;

    let assigned = offsets.clone();
    let handled = offsets.clone();

    kafka::consumer(["user-events"])
        .with_group_id("analytics-group")
        .resolve_offsets_using(move |partitions: Vec<TopicPartition>| {
            let offsets = assigned.lock().unwrap();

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
                // Handle the message, then store the offset of the next one.
                let snapshot = {
                    let mut offsets = offsets.lock().unwrap();
                    offsets.insert(message.partition(), message.offset() + 1);
                    offsets.clone()
                };

                laravel::cache::put(OFFSETS, snapshot, Duration::from_secs(30 * 24 * 60 * 60)).await?;

                Ok(())
            }
        })
        .without_signal_handling()
        .build()?
        .consume_until(async move { shutdown.wait().await })
        .await?;

    Ok(())
}

fn main() -> ExitCode {
    Application::configure()
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new());
        })
        .with_commands(|commands, _| {
            commands.add::<consume_user_events>();
        })
        .run()
}
```

Partitions without a stored offset use `Offset::Stored`, the offset committed by the consumer group. See [writing your own consumer command](/consuming-messages/class-structure#writing-your-own-consumer-command) for how a command like this one runs a consumer.

### Partition specific processing

```rust no_run
use laravel_kafka::{self as kafka, Consumer, ConsumerMessage, TopicPartition};

fn initialize_region_processor(partition: i32) {
    // Each partition might handle a different region.
}

async fn process_order_for_region(message: ConsumerMessage) {
    let region = message.partition();
    // Process the order for the region.
}

async fn example() -> laravel_kafka::Result<()> {
    kafka::consumer(["orders"])
        .with_group_id("order-processor")
        .on_partitions_assigned(|partitions: &[TopicPartition], _consumer: &Consumer| {
            for partition in partitions {
                initialize_region_processor(partition.partition());
                tracing::info!("Initialized the processor for region partition {}", partition.partition());
            }
        })
        .with_handler(process_order_for_region)
        .build()?
        .consume()
        .await
}
```

## Manual assignment

When you know the partitions to consume in advance, assign them with the `assign_partitions` method instead. Each partition can have its own starting offset:

```rust no_run
use laravel_kafka::{self as kafka, ConsumerMessage, Offset, TopicPartition};

async fn handle(message: ConsumerMessage) {
    // Handle the message.
}

async fn example() -> laravel_kafka::Result<()> {
    kafka::create_consumer()
        .assign_partitions([
            // Start from offset 100.
            TopicPartition::new("my-topic", 0).with_offset(Offset::Offset(100)),
            // Start from the end.
            TopicPartition::new("my-topic", 1).with_offset(Offset::End),
        ])
        .with_handler(handle)
        .build()?
        .consume()
        .await
}
```

Manually assigned partitions are not rebalanced, so neither the partition callbacks nor the offsets closure run for them.

## Replacing the partition assignment

The `on_rebalance` method sets a rebalance callback, which replaces the default partition assignment. It receives the `rdkafka` consumer and a `RebalanceEvent`, and must assign or revoke the partitions itself:

```rust no_run
use laravel_kafka::rdkafka::TopicPartitionList;
use laravel_kafka::rdkafka::consumer::{BaseConsumer, Consumer as _};
use laravel_kafka::{self as kafka, KafkaContext, RebalanceEvent};

fn example() {
    let builder = kafka::consumer(["my-topic"])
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
}
```

This example uses the eager protocol. With the `cooperative-sticky` strategy, use `incremental_assign` and `incremental_unassign` instead. The rebalance callback can't be combined with `on_partitions_assigned`, `on_partitions_revoked` or `resolve_offsets_using`, which rely on the default partition assignment: `build` returns an error when they are used together. The `PartitionsAssigned` and `PartitionsRevoked` events are still dispatched.

## Important notes

Partition assignments happen during consumer group rebalancing, which occurs when consumers join or leave the group. When you use consumer groups, the assignment is managed by the [partition assignment strategy](/consuming-messages/consumer-groups#partition-assignment-strategies). Manual assignments override the consumer group behavior.

`on_partitions_assigned`, `on_partitions_revoked` and `resolve_offsets_using` run every time a rebalance occurs. They can be used together, in any order: the partitions are assigned with the offsets returned by `resolve_offsets_using`, and then passed to the `on_partitions_assigned` callback. With the cooperative sticky strategy, partitions are added to and removed from the assignment one rebalance at a time, so the callbacks receive only the partitions that were just assigned or revoked.

The callbacks block the rebalance while they run, so keep them fast, and don't let them panic: handle errors in place and log them instead.

This removes the need to know partition numbers before consumption starts, which makes features like offset management, partition aware processing and resumable consumers much easier to build.
