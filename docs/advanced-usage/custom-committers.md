---
title: Custom Committers
weight: 4
---

In auto commit mode, the consumer stores the offset of each message after it is processed, and librdkafka commits the stored offsets in the background. Committers are used when handlers commit offsets themselves, by calling the `commit` or `commit_async` methods of the consumer, usually in [manual commit](/advanced-usage/manual-commit) mode.

The `Committer` trait has two async methods:

| Method | Called when |
| --- | --- |
| `commit(offsets)` | A handler calls `consumer.commit(..)`. |
| `commit_async(offsets)` | A handler calls `consumer.commit_async(..)`. |

Both receive what the handler passed to the consumer, as a `CommitOffsets`: `Current`, to commit the offsets of the current assignment, `Message`, to commit the offset right after a message, or `Partitions`, to commit the given `TopicPartition` offsets.

### Usage example

The following committer retries synchronous commits while the consumer group is rebalancing. It delegates the actual commits to `KafkaCommitter`, the default committer, which commits with librdkafka:

```rust no_run
use std::time::Duration;

use laravel_kafka::consumer::committer::KafkaCommitter;
use laravel_kafka::rdkafka::error::RDKafkaErrorCode;
use laravel_kafka::{CommitOffsets, Committer, async_trait};

struct RetryingCommitter {
    committer: KafkaCommitter,
}

#[async_trait]
impl Committer for RetryingCommitter {
    async fn commit(&self, offsets: &CommitOffsets) -> laravel_kafka::Result<()> {
        let mut retries = 0;

        loop {
            match self.committer.commit(offsets).await {
                Err(error)
                    if retries < 3 && error.kafka_error_code() == Some(RDKafkaErrorCode::RebalanceInProgress) =>
                {
                    retries += 1;
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                result => return result,
            }
        }
    }

    async fn commit_async(&self, offsets: &CommitOffsets) -> laravel_kafka::Result<()> {
        self.committer.commit_async(offsets).await
    }
}
```

To use it, write a committer factory, a type implementing the `CommitterFactory` trait, and give it to the consumer with `using_committer_factory`. The factory receives the underlying `rdkafka` consumer (`KafkaConsumer` is a `StreamConsumer` using the package's client context) and the consumer settings, each time the consumer starts consuming:

```rust no_run
use std::sync::Arc;

use laravel_kafka::consumer::committer::{KafkaCommitter, KafkaConsumer};
use laravel_kafka::{self as kafka, CommitOffsets, Committer, CommitterFactory, Consumer, ConsumerConfig, ConsumerMessage, async_trait};

struct RetryingCommitter {
    committer: KafkaCommitter,
}

#[async_trait]
impl Committer for RetryingCommitter {
    async fn commit(&self, offsets: &CommitOffsets) -> laravel_kafka::Result<()> {
        self.committer.commit(offsets).await
    }

    async fn commit_async(&self, offsets: &CommitOffsets) -> laravel_kafka::Result<()> {
        self.committer.commit_async(offsets).await
    }
}

struct RetryingCommitterFactory;

impl CommitterFactory for RetryingCommitterFactory {
    fn make(&self, consumer: Arc<KafkaConsumer>, _config: &ConsumerConfig) -> Arc<dyn Committer> {
        Arc::new(RetryingCommitter {
            committer: KafkaCommitter::new(consumer),
        })
    }
}

async fn store_order(message: ConsumerMessage, consumer: Consumer) -> laravel::Result<()> {
    // Store the order...

    consumer.commit(&message).await?;

    Ok(())
}

async fn consume_orders() -> laravel_kafka::Result<()> {
    kafka::consumer(["orders"])
        .with_manual_commit()
        .using_committer_factory(RetryingCommitterFactory)
        .with_handler(store_order)
        .build()?
        .consume()
        .await
}
```

For a consumer declared with `#[consumer]`, call `using_committer_factory` in the `configure` function of a [consumer struct](/consuming-messages/class-structure).

Before calling the committer, the consumer flushes the messages published while handling the message, so they are delivered before the consumed message is committed. A commit failing because there is no offset to commit is not an error, and other errors are returned to the handler.

Committers are only used when consuming from Kafka. [Faked consumers](/testing/mocking-your-kafka-consumer) never commit.
