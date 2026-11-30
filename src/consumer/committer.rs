//! Committers decide when and how consumed offsets are committed.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use rdkafka::consumer::{CommitMode, Consumer as _, StreamConsumer};
use rdkafka::error::RDKafkaErrorCode;
use rdkafka::{Offset, TopicPartitionList};

use crate::consumer::ConsumerConfig;
use crate::context::KafkaContext;
use crate::error::Result;
use crate::message::{ConsumerMessage, TopicPartition};
use crate::support::{MessageCounter, NativeSleeper, Retryable, Sleeper};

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

impl CommitOffsets {
    pub(crate) fn message(&self) -> Option<&ConsumerMessage> {
        match self {
            CommitOffsets::Message(message) => Some(message),
            _ => None,
        }
    }
}

/// Commits consumed offsets.
#[async_trait]
pub trait Committer: Send + Sync + 'static {
    /// Commit a message after it was handled. `success` is false when the handler failed.
    async fn commit_message(&self, message: &ConsumerMessage, success: bool) -> Result<()>;

    /// Commit a message sent to the dead letter queue.
    async fn commit_dlq(&self, message: &ConsumerMessage) -> Result<()>;

    /// Commit offsets synchronously.
    async fn commit(&self, offsets: &CommitOffsets) -> Result<()>;

    /// Commit offsets asynchronously.
    async fn commit_async(&self, offsets: &CommitOffsets) -> Result<()>;
}

/// Creates the committer of a consumer.
pub trait CommitterFactory: Send + Sync + 'static {
    fn make(
        &self,
        consumer: Arc<KafkaConsumer>,
        config: &ConsumerConfig,
        counter: Arc<MessageCounter>,
    ) -> Arc<dyn Committer>;
}

/// Commits messages in batches, retrying commits that fail with retryable errors.
#[derive(Clone, Copy, Debug, Default)]
pub struct DefaultCommitterFactory;

impl CommitterFactory for DefaultCommitterFactory {
    fn make(
        &self,
        consumer: Arc<KafkaConsumer>,
        config: &ConsumerConfig,
        counter: Arc<MessageCounter>,
    ) -> Arc<dyn Committer> {
        Arc::new(BatchCommitter::new(
            RetryableCommitter::new(
                KafkaCommitter::new(consumer),
                NativeSleeper,
                config.max_commit_retries(),
            ),
            counter,
            config.commit(),
        ))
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
    async fn commit_message(&self, message: &ConsumerMessage, _success: bool) -> Result<()> {
        self.consumer.commit(&next_offset(message)?, CommitMode::Sync)?;
        Ok(())
    }

    async fn commit_dlq(&self, message: &ConsumerMessage) -> Result<()> {
        self.consumer.commit(&next_offset(message)?, CommitMode::Sync)?;
        Ok(())
    }

    async fn commit(&self, offsets: &CommitOffsets) -> Result<()> {
        self.commit_with_mode(offsets, CommitMode::Sync)
    }

    async fn commit_async(&self, offsets: &CommitOffsets) -> Result<()> {
        self.commit_with_mode(offsets, CommitMode::Async)
    }
}

const RETRYABLE_COMMIT_ERRORS: &[RDKafkaErrorCode] = &[
    RDKafkaErrorCode::IllegalGeneration,
    RDKafkaErrorCode::RequestTimedOut,
    RDKafkaErrorCode::RebalanceInProgress,
];

/// Retries commits that fail with retryable errors, with an exponential backoff.
pub struct RetryableCommitter<C> {
    committer: C,
    sleeper: Box<dyn Sleeper>,
    maximum_retries: u32,
}

impl<C: Committer> RetryableCommitter<C> {
    pub fn new(committer: C, sleeper: impl Sleeper, maximum_retries: u32) -> Self {
        Self {
            committer,
            sleeper: Box::new(sleeper),
            maximum_retries,
        }
    }

    fn retryable(&self) -> Retryable<'_> {
        Retryable::new(&*self.sleeper, self.maximum_retries, Some(RETRYABLE_COMMIT_ERRORS))
    }
}

#[async_trait]
impl<C: Committer> Committer for RetryableCommitter<C> {
    async fn commit_message(&self, message: &ConsumerMessage, success: bool) -> Result<()> {
        self.retryable()
            .retry(|| self.committer.commit_message(message, success))
            .await
    }

    async fn commit_dlq(&self, message: &ConsumerMessage) -> Result<()> {
        self.retryable().retry(|| self.committer.commit_dlq(message)).await
    }

    async fn commit(&self, offsets: &CommitOffsets) -> Result<()> {
        self.retryable().retry(|| self.committer.commit(offsets)).await
    }

    async fn commit_async(&self, offsets: &CommitOffsets) -> Result<()> {
        self.retryable().retry(|| self.committer.commit_async(offsets)).await
    }
}

/// Commits once every `batch_size` messages, and when the max messages limit is reached.
pub struct BatchCommitter<C> {
    committer: C,
    counter: Arc<MessageCounter>,
    batch_size: usize,
    commits: AtomicUsize,
}

impl<C: Committer> BatchCommitter<C> {
    pub fn new(committer: C, counter: Arc<MessageCounter>, batch_size: usize) -> Self {
        Self {
            committer,
            counter,
            batch_size,
            commits: AtomicUsize::new(0),
        }
    }
}

#[async_trait]
impl<C: Committer> Committer for BatchCommitter<C> {
    async fn commit_message(&self, message: &ConsumerMessage, success: bool) -> Result<()> {
        let commits = self.commits.fetch_add(1, Ordering::SeqCst) + 1;

        if self.counter.max_messages_limit_reached() || commits >= self.batch_size {
            self.committer.commit_message(message, success).await?;
            self.commits.store(0, Ordering::SeqCst);
        }

        Ok(())
    }

    async fn commit_dlq(&self, message: &ConsumerMessage) -> Result<()> {
        self.committer.commit_dlq(message).await?;
        self.commits.store(0, Ordering::SeqCst);
        Ok(())
    }

    async fn commit(&self, offsets: &CommitOffsets) -> Result<()> {
        self.committer.commit(offsets).await
    }

    async fn commit_async(&self, offsets: &CommitOffsets) -> Result<()> {
        self.committer.commit_async(offsets).await
    }
}

/// Never commits.
#[derive(Clone, Copy, Debug, Default)]
pub struct VoidCommitter;

#[async_trait]
impl Committer for VoidCommitter {
    async fn commit_message(&self, _message: &ConsumerMessage, _success: bool) -> Result<()> {
        Ok(())
    }

    async fn commit_dlq(&self, _message: &ConsumerMessage) -> Result<()> {
        Ok(())
    }

    async fn commit(&self, _offsets: &CommitOffsets) -> Result<()> {
        Ok(())
    }

    async fn commit_async(&self, _offsets: &CommitOffsets) -> Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::Error;
    use std::sync::Mutex;
    use std::time::Duration;

    #[derive(Default, Clone)]
    struct RecordingCommitter {
        commits: Arc<Mutex<Vec<i64>>>,
        failures: Arc<Mutex<Vec<Error>>>,
    }

    #[async_trait]
    impl Committer for RecordingCommitter {
        async fn commit_message(&self, message: &ConsumerMessage, _success: bool) -> Result<()> {
            if let Some(error) = self.failures.lock().unwrap().pop() {
                return Err(error);
            }

            self.commits.lock().unwrap().push(message.offset());
            Ok(())
        }

        async fn commit_dlq(&self, message: &ConsumerMessage) -> Result<()> {
            self.commits.lock().unwrap().push(message.offset());
            Ok(())
        }

        async fn commit(&self, _offsets: &CommitOffsets) -> Result<()> {
            Ok(())
        }

        async fn commit_async(&self, _offsets: &CommitOffsets) -> Result<()> {
            Ok(())
        }
    }

    struct NoSleep;

    #[async_trait]
    impl Sleeper for NoSleep {
        async fn sleep(&self, _duration: Duration) {}
    }

    fn message(offset: i64) -> ConsumerMessage {
        ConsumerMessage::new("topic").with_offset(offset)
    }

    #[tokio::test]
    async fn the_batch_committer_commits_every_batch_size_messages() {
        let recording = RecordingCommitter::default();
        let committer = BatchCommitter::new(recording.clone(), Arc::new(MessageCounter::new(-1)), 3);

        for offset in 0..7 {
            committer.commit_message(&message(offset), true).await.unwrap();
        }

        assert_eq!(*recording.commits.lock().unwrap(), vec![2, 5]);
    }

    #[tokio::test]
    async fn the_batch_committer_commits_when_the_max_messages_limit_is_reached() {
        let recording = RecordingCommitter::default();
        let counter = Arc::new(MessageCounter::new(2));
        let committer = BatchCommitter::new(recording.clone(), counter.clone(), 10);

        counter.add();
        committer.commit_message(&message(0), true).await.unwrap();
        counter.add();
        committer.commit_message(&message(1), true).await.unwrap();

        assert_eq!(*recording.commits.lock().unwrap(), vec![1]);
    }

    #[tokio::test]
    async fn the_retryable_committer_retries_retryable_errors() {
        let recording = RecordingCommitter::default();
        recording
            .failures
            .lock()
            .unwrap()
            .push(Error::Kafka(rdkafka::error::KafkaError::ConsumerCommit(
                RDKafkaErrorCode::RebalanceInProgress,
            )));
        let committer = RetryableCommitter::new(recording.clone(), NoSleep, 6);

        committer.commit_message(&message(4), true).await.unwrap();

        assert_eq!(*recording.commits.lock().unwrap(), vec![4]);
    }

    #[tokio::test]
    async fn the_retryable_committer_does_not_retry_other_errors() {
        let recording = RecordingCommitter::default();
        recording
            .failures
            .lock()
            .unwrap()
            .push(Error::Kafka(rdkafka::error::KafkaError::ConsumerCommit(
                RDKafkaErrorCode::UnknownMemberId,
            )));
        let committer = RetryableCommitter::new(recording.clone(), NoSleep, 6);

        assert!(committer.commit_message(&message(4), true).await.is_err());
        assert!(recording.commits.lock().unwrap().is_empty());
    }
}
