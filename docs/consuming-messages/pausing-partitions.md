---
title: Pausing partitions
weight: 9
---

A consumer can stop fetching messages from some of its partitions for a while, without leaving its consumer group, for instance when a service its handler depends on is unavailable. Call the `pause` method of the consumer passed to handlers and callbacks, and `resume` to fetch messages again:

```rust no_run
use laravel_kafka::{self as kafka, Consumer, ConsumerMessage};

fn payment_gateway_is_down() -> bool {
    false
}

async fn handle(message: ConsumerMessage) {
    // Handle the order.
}

fn example() -> laravel_kafka::Result<()> {
    let consumer = kafka::consumer(["orders"])
        .before_consuming(|consumer: &Consumer| {
            let result = if payment_gateway_is_down() {
                consumer.pause(None)
            } else {
                consumer.resume(None)
            };

            if let Err(error) = result {
                tracing::warn!(%error, "Couldn't pause or resume the orders");
            }
        })
        .with_handler(handle)
        .build()?;

    Ok(())
}
```

Given `None`, both methods apply to every partition assigned to the consumer. To pause or resume only some partitions, pass them as a slice of `TopicPartition`:

```rust no_run
use laravel_kafka::{Consumer, TopicPartition};

fn pause_first_partition(consumer: &Consumer) -> laravel_kafka::Result<()> {
    consumer.pause(Some(&[TopicPartition::new("orders", 0)]))
}
```

A paused consumer keeps polling Kafka, waiting up to the consumer timeout for messages each time, so it stays in its consumer group and keeps running its `before_consuming` and `after_consuming` callbacks, which can resume it. Keep in mind that a consumer built with `stop_when_empty` stops once a poll receives nothing within the consumer timeout, so it stops when every partition is paused.

Partitions can only be paused while the consumer is consuming: otherwise, `pause` and `resume` return an error. Pausing does not survive rebalances: a partition that is revoked and assigned again, to this or another consumer, is no longer paused. Use the `on_partitions_assigned` [callback](/consuming-messages/partition-discovery#partition-assignment-callbacks) to pause partitions again after a rebalance when needed. While Kafka is [faked](/testing/fake), pausing and resuming do nothing.
