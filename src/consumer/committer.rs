//! Committers commit the offsets a handler asks to commit, with `commit` and `commit_async`.
//!
//! With auto commit, the consumer stores the offset of each message once it is processed, and
//! librdkafka commits the stored offsets in the background, every `auto.commit.interval.ms`, and
//! when the consumer stops. Committers are only used for the commits made by handlers.

use std::sync::Arc;

use async_trait::async_trait;
use rdkafka::consumer::{CommitMode, Consumer as _, StreamConsumer};
use rdkafka::{Offset, TopicPartitionList};

use crate::consumer::ConsumerConfig;
use crate::context::KafkaContext;
use crate::error::Result;
use crate::message::{ConsumerMessage, TopicPartition};

/// The `rdkafka` consumer used by the package.
pub type KafkaConsumer = StreamConsumer<KafkaContext>;

/// The offsets to commit.
#[derive(Clone, Debug, PartialEq)]
pub enum CommitOffsets {
    /// The offsets of the current assignment.
    Current,
    /// The offset of a single message.
    Message(Box<ConsumerMessage>),
    /// The given partition offsets.
    Partitions(Vec<TopicPartition>),
}

impl From<&ConsumerMessage> for CommitOffsets {
    fn from(message: &ConsumerMessage) -> Self {
        CommitOffsets::Message(Box::new(message.clone()))
    }
}

impl From<ConsumerMessage> for CommitOffsets {
    fn from(message: ConsumerMessage) -> Self {
        CommitOffsets::Message(Box::new(message))
    }
}

impl From<Vec<TopicPartition>> for CommitOffsets {
    fn from(partitions: Vec<TopicPartition>) -> Self {
        CommitOffsets::Partitions(partitions)
    }
}

impl From<&[TopicPartition]> for CommitOffsets {
    fn from(partitions: &[TopicPartition]) -> Self {
        CommitOffsets::Partitions(partitions.to_vec())
    }
}

/// Commits the offsets a handler asks to commit.
#[async_trait]
pub trait Committer: Send + Sync + 'static {
    /// Commit offsets synchronously.
    async fn commit(&self, offsets: &CommitOffsets) -> Result<()>;

    /// Commit offsets asynchronously.
    async fn commit_async(&self, offsets: &CommitOffsets) -> Result<()>;
}

/// Creates the committer of a consumer.
pub trait CommitterFactory: Send + Sync + 'static {
    fn make(&self, consumer: Arc<KafkaConsumer>, config: &ConsumerConfig) -> Arc<dyn Committer>;
}

/// Commits offsets with librdkafka.
#[derive(Clone, Copy, Debug, Default)]
pub struct DefaultCommitterFactory;

impl CommitterFactory for DefaultCommitterFactory {
    fn make(&self, consumer: Arc<KafkaConsumer>, _config: &ConsumerConfig) -> Arc<dyn Committer> {
        Arc::new(KafkaCommitter::new(consumer))
    }
}

/// Commits offsets with librdkafka.
pub struct KafkaCommitter {
    consumer: Arc<KafkaConsumer>,
}

impl KafkaCommitter {
    pub fn new(consumer: Arc<KafkaConsumer>) -> Self {
        Self { consumer }
    }

    fn commit_with_mode(&self, offsets: &CommitOffsets, mode: CommitMode) -> Result<()> {
        match offsets {
            CommitOffsets::Current => self.consumer.commit_consumer_state(mode)?,
            CommitOffsets::Message(message) => self.consumer.commit(&next_offset(message)?, mode)?,
            CommitOffsets::Partitions(partitions) => {
                self.consumer.commit(&TopicPartition::to_list(partitions)?, mode)?
            }
        }

        Ok(())
    }
}

/// The offset committed for a message is the offset of the next message to consume.
fn next_offset(message: &ConsumerMessage) -> Result<TopicPartitionList> {
    let mut tpl = TopicPartitionList::with_capacity(1);
    tpl.add_partition_offset(
        message.topic_name(),
        message.partition(),
        Offset::Offset(message.offset() + 1),
    )?;

    Ok(tpl)
}

#[async_trait]
impl Committer for KafkaCommitter {
    async fn commit(&self, offsets: &CommitOffsets) -> Result<()> {
        self.commit_with_mode(offsets, CommitMode::Sync)
    }

    async fn commit_async(&self, offsets: &CommitOffsets) -> Result<()> {
        self.commit_with_mode(offsets, CommitMode::Async)
    }
}

/// Never commits.
#[derive(Clone, Copy, Debug, Default)]
pub struct VoidCommitter;

#[async_trait]
impl Committer for VoidCommitter {
    async fn commit(&self, _offsets: &CommitOffsets) -> Result<()> {
        Ok(())
    }

    async fn commit_async(&self, _offsets: &CommitOffsets) -> Result<()> {
        Ok(())
    }
}
