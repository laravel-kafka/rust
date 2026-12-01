---
title: Manual Commit
weight: 5
---

Manual commit gives you complete control over when message offsets are committed to Kafka. This provides stronger processing guarantees than auto commit.

By default, consumers use auto commit, which commits the offset of each message after your handler runs, even when it fails (see [handling failed messages](/consuming-messages/handling-failed-messages)). With manual commit, you decide when each message is committed. That allows at least once delivery (messages are committed only after they are processed), custom commit strategies such as batch or conditional commits, and asynchronous commits for better throughput.

### Enabling manual commit

Add the `manual_commit` option to your consumer, and take the `Consumer` as an argument of your handler:

```rust no_run
use laravel_kafka::{Consumer, ConsumerMessage, consumer};

#[consumer(topics = ["orders"], group_id = "orders", manual_commit)]
pub async fn store_order(message: ConsumerMessage, consumer: Consumer) -> laravel::Result<()> {
    println!("{}", message.body());

    consumer.commit(&message).await?;

    Ok(())
}

fn main() {}
```

For a consumer built in code, call `with_manual_commit()` on the builder:

```rust no_run
use laravel_kafka::{self as kafka, Consumer, ConsumerMessage};

async fn store_order(message: ConsumerMessage, consumer: Consumer) -> laravel::Result<()> {
    consumer.commit(&message).await?;

    Ok(())
}

async fn consume_orders() -> laravel_kafka::Result<()> {
    kafka::consumer(["orders"])
        .with_manual_commit()
        .with_handler(store_order)
        .build()?
        .consume()
        .await
}
```

### Commit methods

The `Consumer` given to your handler has two commit methods. `commit` waits until the commit completes, and `commit_async` returns without waiting for it. Both accept anything that converts into `CommitOffsets`:

```rust no_run
use laravel_kafka::{CommitOffsets, Consumer, ConsumerMessage, Offset, TopicPartition};

async fn handle(message: ConsumerMessage, consumer: Consumer) -> laravel::Result<()> {
    // Commit the offset of a message.
    consumer.commit(&message).await?;

    // Commit the offsets of the current assignment.
    consumer.commit(CommitOffsets::Current).await?;

    // Commit the given partition offsets.
    consumer
        .commit(vec![
            TopicPartition::new("orders", 0).with_offset(Offset::Offset(42)),
            TopicPartition::new("orders", 1).with_offset(Offset::Offset(10)),
        ])
        .await?;

    // The same, without waiting for the commit to complete.
    consumer.commit_async(&message).await?;
    consumer.commit_async(CommitOffsets::Current).await?;

    Ok(())
}
```

Committing a message commits the offset of the next message of its partition, so the committed message is not consumed again. Partition offsets are committed as given, so they must be the offset of the next message to consume.

Commits go through the consumer's [committer](/advanced-usage/custom-committers), so failed commits are retried when they fail with retryable errors. Commits without new offsets are ignored, and other commit errors are logged with the `COMMIT_ERROR` prefix and returned. Committing from a consumer that is not consuming returns an error.

### Error handling

Not committing a failed message is not enough to consume it again. Offsets are committed per partition, so committing any later message of the same partition also moves past the failed one. If the consumer moves on after a failure, the failed message is lost unless it is sent to a dead letter queue.

To process a failed message again, return the error from your handler. With `retries`, the handler is called again after the `backoff`. With `stop_on_failure`, the consumer stops without committing the offset of the failed message, and the next consumer of its partition starts from it:

```rust no_run
use laravel::time::ToSpan;
use laravel_kafka::{Consumer, ConsumerMessage, consumer};

async fn process_order(message: &ConsumerMessage) -> laravel::Result<()> {
    println!("Processing order {}", message.body()["id"]);
    Ok(())
}

#[consumer(topics = ["orders"], manual_commit, retries = 3, backoff = 1.seconds(), stop_on_failure)]
pub async fn store_order(message: ConsumerMessage, consumer: Consumer) -> laravel::Result<()> {
    process_order(&message).await?;

    // Not reached when processing fails, so the offset is not committed.
    consumer.commit(&message).await?;

    Ok(())
}

fn main() {}
```

See [handling failed messages](/consuming-messages/handling-failed-messages) for details.

### Dead letter queue

Manual commit works with dead letter queues. When the handler returns an error, the message is sent to the dead letter queue, and its offset is committed by the consumer:

```rust no_run
use laravel_kafka::{Consumer, ConsumerMessage, consumer};

#[consumer(topics = ["orders"], manual_commit, dlq = "orders-dlq")]
pub async fn store_order(message: ConsumerMessage, consumer: Consumer) -> laravel::Result<()> {
    if message.body()["id"].is_null() {
        // Not committed here. The message is sent to the orders-dlq topic.
        return Err(laravel::Error::msg("The order has no id"));
    }

    consumer.commit(&message).await?;

    Ok(())
}

fn main() {}
```

### Batch commits

Committing every message is the slowest option. Since committing a message also commits every earlier message of its partition, you can commit once every few messages instead. The consumer counts the messages it consumed:

```rust no_run
use laravel_kafka::{Consumer, ConsumerMessage, consumer};

#[consumer(topics = ["orders"], manual_commit)]
pub async fn store_order(message: ConsumerMessage, consumer: Consumer) -> laravel::Result<()> {
    println!("{}", message.body());

    if consumer.consumed_messages_count() % 100 == 0 {
        consumer.commit_async(&message).await?;
    }

    Ok(())
}

fn main() {}
```

Keep in mind that with several partitions, a message only commits its own partition, and that uncommitted messages are consumed again after a restart or a rebalance.

### Migrating from auto commit

A consumer using auto commit, the default:

```rust no_run
use laravel_kafka::{ConsumerMessage, consumer};

#[consumer(topics = ["orders"])]
pub async fn store_order(message: ConsumerMessage) -> laravel::Result<()> {
    println!("{}", message.body());

    Ok(())
}

fn main() {}
```

The same consumer, committing manually:

```rust no_run
use laravel_kafka::{Consumer, ConsumerMessage, consumer};

#[consumer(topics = ["orders"], manual_commit)]
pub async fn store_order(message: ConsumerMessage, consumer: Consumer) -> laravel::Result<()> {
    println!("{}", message.body());

    consumer.commit(&message).await?;

    Ok(())
}

fn main() {}
```

### Best practices

Commit only after a message is fully processed. Use `commit_async` unless you need to know the commit completed. Return the errors of messages that failed to process, and use a dead letter queue or `stop_on_failure` so they are not skipped. Manual commit gives you at least once delivery, so make your processing idempotent: a message may be handled more than once.

### Troubleshooting

If messages are processed again and again, check that your handler commits after processing, and that errors do not skip the commit of messages that were processed. If throughput is low, use `commit_async` and commit in batches. If commits fail, check the connection to the brokers, the permissions of the consumer group, and the `COMMIT_ERROR` reports of your logs.
