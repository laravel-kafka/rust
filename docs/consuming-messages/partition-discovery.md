---
title: Partition Discovery and Dynamic Assignment
weight: 4
---

The package provides several methods to discover and work with partition assignments dynamically. This is especially useful when you need to set specific offsets but don't know the partition numbers in advance.

## Getting assigned partitions

A running consumer returns its current partition assignment from `assigned_partitions`. Handlers receive the consumer as an argument, so this is the easiest place to read it:

```rust no_run
use laravel_kafka::{self as kafka, Consumer, ConsumerMessage};

async fn handle(message: ConsumerMessage, consumer: Consumer) {
    for partition in consumer.assigned_partitions() {
        println!("Topic: {}, Partition: {}", partition.topic(), partition.partition());
    }
}

async fn example() -> laravel_kafka::Result<()> {
    kafka::consumer(["my-topic"])
        .with_consumer_group_id("my-group")
        .with_handler(handle)
        .build()?
        .consume()
        .await
}
```

`assigned_partitions` returns an empty `Vec` until the consumer is consuming and the broker has assigned partitions to it, and again once it stops. The `Consumer` is cheap to clone, and every clone controls the same consumer, so you can also keep a clone and read the assignment from another task, or from a `before_consuming` or `after_consuming` callback.

## Partition assignment callbacks

You can set a callback that runs whenever partitions are assigned to your consumer:

```rust no_run
use laravel_kafka::{self as kafka, ConsumerMessage, TopicPartition};

async fn handle(message: ConsumerMessage) {
    // Handle the message.
}

async fn example() -> laravel_kafka::Result<()> {
    kafka::consumer(["my-topic"])
        .with_consumer_group_id("my-group")
        .with_partition_assignment_callback(|partitions: &[TopicPartition]| {
            println!("Assigned {} partitions:", partitions.len());

            for partition in partitions {
                println!("- Topic: {}, Partition: {}", partition.topic(), partition.partition());
            }
        })
        .with_handler(handle)
        .build()?
        .consume()
        .await
}
```

This callback is particularly useful for logging partition assignments while debugging, initializing partition specific resources, and tracking assignment changes during rebalancing. It runs after the partitions are assigned.

To also know when partitions are revoked, use `with_rebalance_cb`. It runs before partitions are assigned or revoked, and when a rebalance fails:

```rust no_run
use laravel_kafka::{self as kafka, RebalanceEvent};

fn example() {
    let builder = kafka::consumer(["my-topic"])
        .with_consumer_group_id("my-group")
        .with_rebalance_cb(|event: &RebalanceEvent| match event {
            RebalanceEvent::Assign(partitions) => println!("Assigning {} partitions", partitions.len()),
            RebalanceEvent::Revoke(partitions) => println!("Revoking {} partitions", partitions.len()),
            RebalanceEvent::Error(error) => eprintln!("The rebalance failed: {error}"),
        });
}
```

## Dynamic partition assignment with offsets

The most powerful feature is choosing the offsets of the partitions Kafka assigns to the consumer. The closure given to `assign_partitions_with_offsets` receives the assigned partitions, and returns the partitions to assign, with their offsets:

```rust no_run
use laravel_kafka::{self as kafka, ConsumerMessage, Offset, TopicPartition};

async fn handle(message: ConsumerMessage) {
    // Handle the message.
}

async fn example() -> laravel_kafka::Result<()> {
    kafka::consumer(["my-topic"])
        .with_consumer_group_id("my-group")
        .assign_partitions_with_offsets(|partitions: Vec<TopicPartition>| {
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

When both callbacks are set, the partition assignment callback receives the partitions with the offsets you returned.

## Practical examples

### Resume from stored offsets

The callbacks are synchronous closures that run while librdkafka rebalances the group, so they can't await anything. Load what they need before the consumer starts, and share it with the handler. In this console command, the offsets are kept in the application's cache, and the handler updates both the cache and the shared copy that the callback reads on the next rebalance:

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
        .with_consumer_group_id("analytics-group")
        .assign_partitions_with_offsets(move |partitions: Vec<TopicPartition>| {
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

Partitions without a stored offset use `Offset::Stored`, the offset committed by the consumer group. See [consumer commands](/consuming-messages/class-structure) for how to register a command like this one.

### Partition specific processing

```rust no_run
use laravel_kafka::{self as kafka, ConsumerMessage, TopicPartition};

fn initialize_region_processor(partition: i32) {
    // Each partition might handle a different region.
}

async fn process_order_for_region(message: ConsumerMessage) {
    let region = message.partition();
    // Process the order for the region.
}

async fn example() -> laravel_kafka::Result<()> {
    kafka::consumer(["orders"])
        .with_consumer_group_id("order-processor")
        .with_partition_assignment_callback(|partitions: &[TopicPartition]| {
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

## Combining with manual assignment

You can also assign partitions yourself, and still read the assignment while consuming:

```rust no_run
use laravel_kafka::{self as kafka, Consumer, ConsumerMessage, Offset, TopicPartition};

async fn handle(message: ConsumerMessage, consumer: Consumer) {
    let partitions = consumer.assigned_partitions();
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

Manually assigned partitions are not rebalanced, so neither the partition assignment callback nor the offsets closure run for them.

## Important notes

Partition assignments happen during consumer group rebalancing, which occurs when consumers join or leave the group. When you use consumer groups, the assignment is managed by the [partition assignment strategy](/consuming-messages/consumer-groups). Manual assignments override the consumer group behavior.

The partition assignment callback, the offsets closure and the rebalance callback run every time a rebalance occurs. They block the rebalance while they run, so keep them fast, and don't let them panic: handle errors in place and log them instead.

This removes the need to know partition numbers before consumption starts, which makes features like offset management, partition aware processing and resumable consumers much easier to build.
