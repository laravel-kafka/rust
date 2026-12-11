---
title: Custom Committers
weight: 4
---

In auto commit mode, the consumer stores the offset of each message after it is processed, and librdkafka commits the stored offsets in the background. Committers are used when handlers commit offsets themselves, by calling the `commit` or `commit_async` methods of the consumer, usually in [manual commit](manual-commit.md) mode.

```+parse
<x-sponsors.request-sponsor/>
```

The `laravel_kafka::Committer` trait has two async methods:

- `commit(&self, offsets: &CommitOffsets) -> Result<()>`, used for synchronous commits.
- `commit_async(&self, offsets: &CommitOffsets) -> Result<()>`, used for asynchronous commits.

Both receive what the handler passed to the consumer, as a `CommitOffsets`: `CommitOffsets::Current`, to commit the offsets of the current assignment, `CommitOffsets::Message`, to commit the offset right after a message, or `CommitOffsets::Partitions`, to commit the offsets of a list of `TopicPartition`.

### Usage example

The following committer retries synchronous commits while the consumer group is rebalancing. It delegates the commits to `KafkaCommitter`, the default committer, which commits with librdkafka. To use it, create a committer factory, which is a type that implements the `laravel_kafka::CommitterFactory` trait, and pass it to the consumer:

```rust
use std::sync::Arc;
use std::time::Duration;

use laravel_kafka::consumer::committer::{KafkaCommitter, KafkaConsumer};
use laravel_kafka::rdkafka::error::RDKafkaErrorCode;
use laravel_kafka::{self as kafka, CommitOffsets, Committer, CommitterFactory, Consumer, ConsumerConfig, ConsumerMessage, async_trait};

struct RetryingCommitter {
    committer: KafkaCommitter,
}

#[async_trait]
impl Committer for RetryingCommitter {
    async fn commit(&self, offsets: &CommitOffsets) -> laravel_kafka::Result<()> {
        let mut attempts = 0;

        loop {
            match self.committer.commit(offsets).await {
                Err(error) if attempts < 3 && error.kafka_error_code() == Some(RDKafkaErrorCode::RebalanceInProgress) => {
                    attempts += 1;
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

struct RetryingCommitterFactory;

impl CommitterFactory for RetryingCommitterFactory {
    fn make(&self, consumer: Arc<KafkaConsumer>, config: &ConsumerConfig) -> Arc<dyn Committer> {
        Arc::new(RetryingCommitter { committer: KafkaCommitter::new(consumer) })
    }
}

let consumer = kafka::consumer(["orders"])
    .with_auto_commit(false)
    .with_committer_factory(RetryingCommitterFactory)
    .with_handler(async |message: ConsumerMessage, consumer: Consumer| -> laravel::Result<()> {
        // ...
        consumer.commit(&message).await?;

        Ok(())
    })
    .build()?;
```

The factory receives the underlying `rdkafka` consumer and the consumer settings, each time the consumer starts consuming. For a consumer declared with `#[consumer]`, call `with_committer_factory` in the `configure` function of a [consumer struct](../consuming-messages/class-structure.md).

Before calling the committer, the consumer flushes the messages published while handling the message, so they are delivered before the consumed message is committed. A commit failing because there is no offset to commit is not an error. [Faked consumers](../testing/mocking-your-kafka-consumer.md) never commit.
