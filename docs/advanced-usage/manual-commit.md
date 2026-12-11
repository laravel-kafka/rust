---
title: Manual Commit
weight: 5
---

By default, consumers use auto commit mode. The offset of each message is stored after your handler processes it, and librdkafka commits the stored offsets in the background every `auto.commit.interval.ms`, 5 seconds by default, and when the consumer stops. Failed messages are never committed unless they are sent to a dead letter queue or [skipped on purpose](../consuming-messages/handling-failed-messages.md), so auto commit already gives you at least once delivery.

```+parse
<x-sponsors.request-sponsor/>
```

If the consumer process crashes, the messages processed since the last background commit are consumed again. To make that window shorter, lower the interval:

```rust
use laravel_kafka as kafka;

let consumer = kafka::consumer(["orders"])
    .with_option("auto.commit.interval.ms", 1000);
```

With manual commit, the handler decides when offsets are committed. Use it when auto commit does not fit, for instance to:

- Commit a message only after work that completes outside the handler, such as a batch written to a database.
- Commit only after a group of messages was processed.
- Wait for each commit to be acknowledged before handling the next message.

## Enabling manual commit

Call `with_auto_commit(false)` when creating your consumer, and commit from your handler through the consumer it receives:

```rust
use laravel_kafka::{self as kafka, Consumer, ConsumerMessage};

let consumer = kafka::consumer(["orders"])
    .with_auto_commit(false)
    .with_handler(async |message: ConsumerMessage, consumer: Consumer| -> laravel::Result<()> {
        // Process the order...

        consumer.commit(&message).await?;

        Ok(())
    })
    .build()?;

consumer.consume().await?;
```

For a consumer declared with `#[consumer]`, call `with_auto_commit(false)` in the `configure` function of a [consumer struct](../consuming-messages/class-structure.md). To disable auto commit for every consumer of a [connection](connections.md), set its `consumer.auto_commit` field to `false` (`KAFKA_AUTO_COMMIT=false` for the default connection).

If processing the order returns an error, the commit is not reached. The message is then handled as failed: it is [retried](../consuming-messages/handling-failed-messages.md) if the consumer retries failed messages, and then sent to the dead letter queue, skipped, or stops the consumer.

Always return the error of a failed message from your handler. Ignoring it makes the consumer move on as if the message was processed, and the next commit of the same partition moves past it, so the message is lost.

## Commit methods

The consumer passed to handlers has two commit methods. `commit` waits until Kafka acknowledged the commit, and `commit_async` returns right away:

```rust
use laravel_kafka::{CommitOffsets, Consumer, ConsumerMessage, Offset, TopicPartition};

async fn store_order(message: ConsumerMessage, consumer: Consumer) -> laravel::Result<()> {
    // Commit the offsets of the current assignment
    consumer.commit(CommitOffsets::Current).await?;

    // Commit the offset of a message
    consumer.commit(&message).await?;

    // Commit the offsets of specific partitions
    consumer
        .commit(vec![
            TopicPartition::new("orders", 0).with_offset(Offset::Offset(42)),
            TopicPartition::new("orders", 1).with_offset(Offset::Offset(10)),
        ])
        .await?;

    // Same, without waiting for Kafka to acknowledge the commit
    consumer.commit_async(&message).await?;

    Ok(())
}
```

Both methods accept:

- `CommitOffsets::Current`, to commit the offsets of the current assignment.
- A `ConsumerMessage`, to commit the offset right after that message.
- A `Vec` of `TopicPartition`, to commit specific offsets. They are committed as given, so they must be the offset of the next message to consume.

Asynchronous commits don't return the errors Kafka reports later. Listen to the `OffsetCommitFailed` [event](events.md), or register an [offset commit callback](../consuming-messages/configuring-consumer-options.md#configuration-callbacks) with `on_offset_commit`, to find out about failures.

Messages published while handling a message are flushed before each commit, so they are delivered before the consumed message is committed. When Kafka does not deliver one of the messages the handler published, the commit returns an `Error::MessageNotDelivered` without committing, and the message fails even when the handler ignores the error, see [messages published by the handler](../consuming-messages/handling-failed-messages.md#messages-published-by-the-handler). Commits go through the [committer](custom-committers.md) of the consumer. A commit without any new offset is ignored, and committing from a consumer that is not consuming returns an error.

## Committing groups of messages

Kafka commits offsets per partition, so committing a message also commits every message before it in the same partition. To commit less often, process every message as it arrives and commit every few messages:

```rust
use laravel_kafka::{self as kafka, CommitOffsets, Consumer, ConsumerMessage};

let consumer = kafka::consumer(["page-views"])
    .with_auto_commit(false)
    .with_handler(async |message: ConsumerMessage, consumer: Consumer| -> laravel::Result<()> {
        // Record the page view...

        if consumer.consumed_messages_count() % 100 == 0 {
            consumer.commit_async(CommitOffsets::Current).await?;
        }

        Ok(())
    })
    .build()?;

consumer.consume().await?;
```

Committing `CommitOffsets::Current` commits the offsets of every assigned partition, up to the last message the consumer received, not only the partition of the last message. With manual commit, nothing is committed when the consumer stops unless you do it, so the messages handled since the last commit are consumed again after a restart or a rebalance.

## Dead letter queues

Manual commit works with [dead letter queues](../consuming-messages/configuring-consumer-options.md#configuring-a-dead-letter-queue). A message whose handler fails, once its retries are used, is sent to the dead letter queue, and the consumer moves on to the next message. The consumer doesn't commit it for you: the next commit of the same partition moves past it, so a message sent to the dead letter queue right before the consumer stops is consumed again, and sent to the dead letter queue again, after a restart.

```rust
use laravel::time::ToSpan;
use laravel_kafka::{self as kafka, Consumer, ConsumerMessage};

let consumer = kafka::consumer(["orders"])
    .with_auto_commit(false)
    .retry_failed_messages(3, 1.seconds())
    .with_dlq_topic("orders-dlq")
    .with_handler(async |message: ConsumerMessage, consumer: Consumer| -> laravel::Result<()> {
        // Process the order...

        consumer.commit(&message).await?;

        Ok(())
    });
```

## Troubleshooting

**Messages are consumed again after a restart:** the handler did not commit them before the consumer stopped. Make sure every code path that finishes processing a message commits it, or commits a later message of the same partition.

**Failed messages are not consumed again:** the handler ignored the error instead of returning it, and a later commit moved past the message.

**Commits are slow:** use `commit_async`, or commit groups of messages instead of every message.
