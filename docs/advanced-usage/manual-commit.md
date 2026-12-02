---
title: Manual Commit
weight: 5
---

By default, consumers use auto commit mode. The offset of each message is stored after your handler processes it, and librdkafka commits the stored offsets in the background every `auto.commit.interval.ms`, 5 seconds by default, and when the consumer stops. Failed messages are never committed unless they are sent to a dead letter queue or [skipped on purpose](/consuming-messages/handling-failed-messages), so auto commit already gives you at least once delivery.

If the consumer process crashes, the messages processed since the last background commit are consumed again. To make that window shorter, lower the interval:

```rust no_run
use laravel_kafka::{self as kafka, ConsumerBuilder};

fn orders_consumer() -> ConsumerBuilder {
    kafka::consumer(["orders"]).with_option("auto.commit.interval.ms", 1000)
}
```

With manual commit, the handler decides when offsets are committed. Use it when auto commit does not fit, for instance to commit a message only after work that completes outside the handler, to commit only after a group of messages was processed, or to wait for each commit to be acknowledged before handling the next message.

### Enabling manual commit

Call `with_manual_commit()` when you build your consumer, and commit from your handler through the `Consumer` it receives:

```rust no_run
use laravel_kafka::{self as kafka, Consumer, ConsumerMessage};

async fn process_order(order: &serde_json::Value) -> laravel::Result<()> {
    Ok(())
}

async fn store_order(message: ConsumerMessage, consumer: Consumer) -> laravel::Result<()> {
    process_order(message.body()).await?;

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

For a consumer declared with `#[consumer]`, call `with_manual_commit()` in the `configure` function of a [consumer struct](/consuming-messages/class-structure):

```rust no_run
use laravel_kafka::{Consumer, ConsumerBuilder, ConsumerMessage, consumer};

pub struct StoreOrder;

#[consumer(topics = ["orders"])]
impl StoreOrder {
    async fn handle(message: ConsumerMessage, consumer: Consumer) -> laravel::Result<()> {
        println!("{}", message.body());

        consumer.commit(&message).await?;

        Ok(())
    }

    fn configure(builder: ConsumerBuilder) -> ConsumerBuilder {
        builder.with_manual_commit()
    }
}

fn main() {}
```

To disable auto commit for every consumer of a [connection](/advanced-usage/connections), set its `consumer.auto_commit` field to `false`, or `KAFKA_AUTO_COMMIT=false` for the default connection.

If `process_order` returns an error, the commit is not reached. The message is then handled as failed: it is [retried](/consuming-messages/handling-failed-messages) if the consumer retries failed messages, and then sent to the dead letter queue, skipped, or stops the consumer.

Always return the error of a failed message from your handler. Ignoring it makes the consumer move on as if the message was processed, and the next commit of the same partition moves past it, so the message is lost.

### Commit methods

The consumer given to handlers has two commit methods. `commit` waits until Kafka acknowledged the commit, and `commit_async` returns right away. Both accept anything that converts into `CommitOffsets`:

```rust no_run
use laravel_kafka::{CommitOffsets, Consumer, ConsumerMessage, Offset, TopicPartition};

async fn handle(message: ConsumerMessage, consumer: Consumer) -> laravel::Result<()> {
    // Commit the offsets of the current assignment.
    consumer.commit(CommitOffsets::Current).await?;

    // Commit the offset of a message.
    consumer.commit(&message).await?;

    // Commit the offsets of specific partitions.
    consumer
        .commit(vec![
            TopicPartition::new("orders", 0).with_offset(Offset::Offset(42)),
            TopicPartition::new("orders", 1).with_offset(Offset::Offset(10)),
        ])
        .await?;

    // The same, without waiting for Kafka to acknowledge the commit.
    consumer.commit_async(&message).await?;

    Ok(())
}
```

Committing a message commits the offset right after it, so the committed message is not consumed again. Partition offsets are committed as given, so they must be the offset of the next message to consume.

Asynchronous commits don't return the errors Kafka reports later. Listen to the `OffsetCommitFailed` [event](/advanced-usage/events), or register a callback with `on_offset_commit`, to find out about failures.

Messages published while handling a message are flushed before each commit, so they are delivered before the consumed message is committed. Commits go through the consumer's [committer](/advanced-usage/custom-committers). A commit without any new offset is ignored, and committing from a consumer that is not consuming returns an error.

### Committing groups of messages

Kafka commits offsets per partition, so committing a message also commits every message before it in the same partition. To commit less often, process every message as it arrives and commit every few messages. The consumer counts the messages it consumed:

```rust no_run
use laravel_kafka::{self as kafka, CommitOffsets, Consumer, ConsumerMessage};

async fn record_page_view(message: ConsumerMessage, consumer: Consumer) -> laravel::Result<()> {
    println!("{}", message.body());

    if consumer.consumed_messages_count() % 100 == 0 {
        consumer.commit_async(CommitOffsets::Current).await?;
    }

    Ok(())
}

async fn consume_page_views() -> laravel_kafka::Result<()> {
    kafka::consumer(["page-views"])
        .with_manual_commit()
        .with_handler(record_page_view)
        .build()?
        .consume()
        .await
}
```

Committing `CommitOffsets::Current` commits the offsets of every assigned partition, up to the last message the consumer received, not only the partition of the last message. With manual commit, nothing is committed when the consumer stops unless you do it, so the messages handled since the last commit are consumed again after a restart or a rebalance.

### Dead letter queues

Manual commit works with [dead letter queues](/consuming-messages/configuring-consumer-options). A message whose handler fails, once its retries are used, is sent to the dead letter queue, and the consumer moves on to the next message. The consumer doesn't commit it for you: the next commit of the same partition moves past it. A message sent to the dead letter queue right before the consumer stops is consumed again, and sent to the dead letter queue again, after a restart.

```rust no_run
use laravel::time::ToSpan;
use laravel_kafka::{self as kafka, Consumer, ConsumerBuilder, ConsumerMessage};

async fn store_order(message: ConsumerMessage, consumer: Consumer) -> laravel::Result<()> {
    if message.body()["id"].is_null() {
        return Err(laravel::Error::msg("The order has no id"));
    }

    consumer.commit(&message).await?;

    Ok(())
}

fn orders_consumer() -> ConsumerBuilder {
    kafka::consumer(["orders"])
        .with_manual_commit()
        .retry_failed_messages(3, 1.seconds())
        .with_dlq_topic("orders-dlq")
        .with_handler(store_order)
}
```

### Troubleshooting

**Messages are consumed again after a restart:** the handler did not commit them before the consumer stopped. Make sure every code path that finishes processing a message commits it, or commits a later message of the same partition.

**Failed messages are not consumed again:** the handler ignored the error instead of returning it, and a later commit moved past the message.

**Commits are slow:** use `commit_async`, or commit groups of messages instead of every message.
