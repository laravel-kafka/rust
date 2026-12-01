---
title: Custom Committers
weight: 4
---

A committer decides when and how a consumer commits offsets. By default, consumers use the committer made by `DefaultCommitterFactory`, which commits after every message, or once every batch of messages set with the `commit` option of `#[consumer]` (`with_commit_batch_size` on a builder), and retries commits that fail with retryable errors.

To use your own committer, implement the `Committer` trait, and a `CommitterFactory` that creates it for each consumer. Give the factory to a consumer you build in code with `kafka::consumer(..)`, through `using_committer_factory`:

```rust no_run
use std::sync::Arc;

use laravel_kafka::consumer::committer::{KafkaCommitter, KafkaConsumer};
use laravel_kafka::support::MessageCounter;
use laravel_kafka::{self as kafka, CommitOffsets, Committer, CommitterFactory, ConsumerConfig, ConsumerMessage, async_trait};

struct MyCommitter;

#[async_trait]
impl Committer for MyCommitter {
    async fn commit_message(&self, message: &ConsumerMessage, success: bool) -> laravel_kafka::Result<()> {
        Ok(())
    }

    async fn commit_dlq(&self, message: &ConsumerMessage) -> laravel_kafka::Result<()> {
        Ok(())
    }

    async fn commit(&self, offsets: &CommitOffsets) -> laravel_kafka::Result<()> {
        Ok(())
    }

    async fn commit_async(&self, offsets: &CommitOffsets) -> laravel_kafka::Result<()> {
        Ok(())
    }
}

struct MyCommitterFactory;

impl CommitterFactory for MyCommitterFactory {
    fn make(
        &self,
        consumer: Arc<KafkaConsumer>,
        config: &ConsumerConfig,
        counter: Arc<MessageCounter>,
    ) -> Arc<dyn Committer> {
        Arc::new(MyCommitter)
    }
}

fn main() {
    let builder = kafka::consumer(["orders"]).using_committer_factory(MyCommitterFactory);
}
```

The factory receives the underlying `rdkafka` consumer (`KafkaConsumer` is a `StreamConsumer` using the package's client context), the consumer settings, and the counter of consumed messages. It is called each time the consumer starts consuming.

### Manual commit support

The `Committer` trait handles automatic and manual commits:

| Method | Called |
|---|---|
| `commit_message(message, success)` | After each message is handled, when auto commit is enabled. |
| `commit_dlq(message)` | After a failed message is sent to the dead letter queue. |
| `commit(offsets)` | When a handler calls `consumer.commit(..)`. |
| `commit_async(offsets)` | When a handler calls `consumer.commit_async(..)`. |

Since manual commits made with `consumer.commit` and `consumer.commit_async` also go through your committer, every commit of the consumer behaves the same way. `CommitOffsets` is either `Current` (the offsets of the current assignment), `Message` (a single message) or `Partitions` (a list of `TopicPartition`).

### Usage example

The `success` argument of `commit_message` is `true` for messages handled without errors, and for messages whose failure was handled by the handler's `failed` method. The following committer only commits successful messages, and delegates the actual commits to `KafkaCommitter`, which commits with librdkafka.

Note that skipping the commit of a failed message does not make it be consumed again. The next successful message of the same partition commits an offset past the failed one, and with auto commit enabled librdkafka also commits the offsets of fetched messages in the background. To consume failed messages again, see [handling failed messages](/consuming-messages/handling-failed-messages).

```rust no_run
use laravel_kafka::consumer::committer::KafkaCommitter;
use laravel_kafka::{CommitOffsets, Committer, ConsumerMessage, async_trait};

struct SuccessCommitter {
    committer: KafkaCommitter,
}

#[async_trait]
impl Committer for SuccessCommitter {
    async fn commit_message(&self, message: &ConsumerMessage, success: bool) -> laravel_kafka::Result<()> {
        if !success {
            return Ok(());
        }

        self.committer.commit_message(message, success).await
    }

    async fn commit_dlq(&self, message: &ConsumerMessage) -> laravel_kafka::Result<()> {
        self.committer.commit_dlq(message).await
    }

    async fn commit(&self, offsets: &CommitOffsets) -> laravel_kafka::Result<()> {
        self.committer.commit(offsets).await
    }

    async fn commit_async(&self, offsets: &CommitOffsets) -> laravel_kafka::Result<()> {
        self.committer.commit_async(offsets).await
    }
}
```

The committers of the `committer` module can be composed. `RetryableCommitter` retries commits failing with retryable errors, with an exponential backoff, and `BatchCommitter` commits once every few messages. This factory wraps the committer above with both, like the default factory does, and the consumer uses it through `using_committer_factory`:

```rust no_run
use std::sync::Arc;

use laravel_kafka::consumer::committer::{BatchCommitter, KafkaCommitter, KafkaConsumer, RetryableCommitter};
use laravel_kafka::support::{MessageCounter, NativeSleeper};
use laravel_kafka::{self as kafka, CommitOffsets, Committer, CommitterFactory, ConsumerConfig, ConsumerMessage, async_trait};

struct SuccessCommitter {
    committer: KafkaCommitter,
}

#[async_trait]
impl Committer for SuccessCommitter {
    async fn commit_message(&self, message: &ConsumerMessage, success: bool) -> laravel_kafka::Result<()> {
        match success {
            true => self.committer.commit_message(message, success).await,
            false => Ok(()),
        }
    }

    async fn commit_dlq(&self, message: &ConsumerMessage) -> laravel_kafka::Result<()> {
        self.committer.commit_dlq(message).await
    }

    async fn commit(&self, offsets: &CommitOffsets) -> laravel_kafka::Result<()> {
        self.committer.commit(offsets).await
    }

    async fn commit_async(&self, offsets: &CommitOffsets) -> laravel_kafka::Result<()> {
        self.committer.commit_async(offsets).await
    }
}

struct SuccessCommitterFactory;

impl CommitterFactory for SuccessCommitterFactory {
    fn make(
        &self,
        consumer: Arc<KafkaConsumer>,
        config: &ConsumerConfig,
        counter: Arc<MessageCounter>,
    ) -> Arc<dyn Committer> {
        let committer = SuccessCommitter {
            committer: KafkaCommitter::new(consumer),
        };

        Arc::new(BatchCommitter::new(
            RetryableCommitter::new(committer, NativeSleeper, config.max_commit_retries()),
            counter,
            config.commit(),
        ))
    }
}

async fn consume_orders() -> laravel_kafka::Result<()> {
    kafka::consumer(["orders"])
        .using_committer_factory(SuccessCommitterFactory)
        .with_handler(async |message: ConsumerMessage| {
            println!("{}", message.body());
        })
        .build()?
        .consume()
        .await
}
```

Committers are only used when consuming from Kafka. Consumers built while Kafka is faked never commit.
