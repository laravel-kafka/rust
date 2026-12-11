//! Events dispatched while producing and consuming messages.
//!
//! The events are dispatched through the application's event dispatcher, so listen for them
//! like any other event, and assert them with [`laravel::event::fake`]:
//!
//! ```
//! use laravel::Application;
//! use laravel::event::Event;
//! use laravel_kafka::events::MessagePublished;
//!
//! async fn audit(event: Event<MessagePublished>) {
//!     println!("Published a message on {:?}", event.message.topic_name());
//! }
//!
//! let app = Application::configure()
//!     .with_providers(|providers| {
//!         providers.add(laravel_kafka::KafkaServiceProvider::new());
//!     })
//!     .with_events(|events, _| {
//!         events.listen(audit);
//!     })
//!     .create();
//! ```
//!
//! Events are not dispatched outside a Laravel application.

use std::any::Any;
use std::fmt::Debug;

use crate::consumer::{Consumer, StopReason};
use crate::error::HandlerError;
use crate::message::{ConsumerMessage, Headers, Message, TopicPartition};

/// An event dispatched by the package.
pub trait Event: Any + Debug + Send + Sync {
    /// The event name, like the class name of the PHP event.
    fn name(&self) -> &'static str;

    fn as_any(&self) -> &dyn Any;
}

macro_rules! event {
    ($type:ident, $name:literal) => {
        impl Event for $type {
            fn name(&self) -> &'static str {
                $name
            }

            fn as_any(&self) -> &dyn Any {
                self
            }
        }
    };
}

/// Dispatched before a message is published.
#[derive(Clone, Debug, laravel::event::Event)]
pub struct PublishingMessage {
    pub message: Message,
    /// The name of the connection publishing the message.
    pub connection: String,
}

/// Dispatched after a message is queued on the producer of its connection.
#[derive(Clone, Debug, laravel::event::Event)]
pub struct MessagePublished {
    pub message: Message,
    /// The name of the connection publishing the message.
    pub connection: String,
}

/// Dispatched when flushing the producer of a connection failed, because queued messages
/// could not be delivered in time.
#[derive(Clone, Debug, laravel::event::Event)]
pub struct PublishingFailed {
    pub error_code: Option<i32>,
    /// The message of the error publishing failed with.
    pub error: String,
    /// The name of the connection that could not publish.
    pub connection: String,
}

/// Dispatched when Kafka acknowledged a published message.
#[derive(Clone, Debug, laravel::event::Event)]
pub struct MessageDelivered {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub key: Option<Vec<u8>>,
    pub message_identifier: Option<String>,
    pub connection: String,
}

/// Dispatched when a published message could not be delivered to Kafka, for instance because its
/// topic does not exist or it was not acknowledged within `message.timeout.ms`. A message queued
/// by [`publish`](crate::publish()) is also reported to the application's error handler as a
/// [`MessageNotDelivered`](crate::error::MessageNotDelivered) error once it is flushed, unless
/// its failure is returned, by [`publish_sync`](crate::publish_sync()) or by a consumer whose
/// handler published it.
#[derive(Clone, Debug, laravel::event::Event)]
pub struct MessageDeliveryFailed {
    pub topic: String,
    pub partition: Option<i32>,
    pub key: Option<Vec<u8>>,
    pub payload: Option<Vec<u8>>,
    pub headers: Headers,
    pub error_code: Option<i32>,
    pub error: String,
    pub message_identifier: Option<String>,
    pub connection: String,
}

/// Dispatched when a consumer starts consuming, before it connects to Kafka.
#[derive(Clone, Debug, laravel::event::Event)]
pub struct ConsumerStarting {
    pub consumer: Consumer,
}

/// Dispatched when a consumer stopped consuming and left its consumer group, whether it stopped
/// normally or because of an error, which `consume()` returns right after this event.
#[derive(Clone, Debug, laravel::event::Event)]
pub struct ConsumerStopped {
    pub consumer: Consumer,
    /// Why the consumer stopped.
    pub reason: StopReason,
    /// The message of the error that stopped the consumer, with [`StopReason::Failed`].
    pub error: Option<String>,
}

/// Dispatched when a message was received, before it is deserialized and handled. The message
/// has its raw body.
#[derive(Clone, Debug, laravel::event::Event)]
pub struct ConsumingMessage {
    pub message: ConsumerMessage,
    pub consumer: Consumer,
}

/// Dispatched when the handler processed a message. The message holds the number of the
/// attempt that succeeded.
#[derive(Clone, Debug, laravel::event::Event)]
pub struct MessageConsumed {
    pub message: ConsumerMessage,
    pub consumer: Consumer,
}

/// Dispatched when the handler failed and the message will be retried, after the backoff. The
/// message holds the number of the attempt that failed.
#[derive(Clone, Debug, laravel::event::Event)]
pub struct RetryingMessage {
    pub message: ConsumerMessage,
    pub error: HandlerError,
    pub consumer: Consumer,
}

/// Dispatched when a message is handled as failed, once its retries are used, before it is sent
/// to the dead letter queue, skipped, or stops the consumer. A message that can't be
/// deserialized fails right away, with its raw body.
#[derive(Clone, Debug, laravel::event::Event)]
pub struct MessageFailed {
    pub message: ConsumerMessage,
    pub error: HandlerError,
    pub consumer: Consumer,
}

/// Dispatched when a message fails, there is no dead letter queue, and the consumer skips it.
#[derive(Clone, Debug, laravel::event::Event)]
pub struct MessageSkipped {
    pub message: ConsumerMessage,
    pub error: HandlerError,
    pub consumer: Consumer,
}

/// Dispatched when a failed message was sent to the dead letter queue. The message is the one the
/// handler last received, with the topic, partition and offset it was consumed from, while the
/// payload, key and headers are the ones published to the dead letter queue.
#[derive(Clone, Debug, laravel::event::Event)]
pub struct MessageSentToDlq {
    /// The consumed message.
    pub message: ConsumerMessage,
    /// The error that made the message fail.
    pub error: HandlerError,
    /// The dead letter queue topic.
    pub topic: String,
    pub payload: Option<Vec<u8>>,
    pub key: Option<Vec<u8>>,
    /// The headers published to the dead letter queue, with the
    /// [`DeadLetterHeaders`](crate::DeadLetterHeaders) describing where the message came from and
    /// why it failed. The headers of the consumed message are available through `message`.
    pub headers: Headers,
    pub consumer: Consumer,
    pub(crate) message_identifier: String,
}

impl MessageSentToDlq {
    /// The identifier of the consumed message.
    pub fn message_identifier(&self) -> &str {
        &self.message_identifier
    }
}

/// Dispatched when partitions are assigned to a consumer, on a consumer group rebalance. With
/// cooperative rebalancing, the partitions are added to the ones the consumer already had.
#[derive(Clone, Debug, laravel::event::Event)]
pub struct PartitionsAssigned {
    pub consumer: Consumer,
    pub partitions: Vec<TopicPartition>,
}

/// Dispatched when partitions are revoked from a consumer, on a consumer group rebalance. With
/// cooperative rebalancing, the consumer keeps the partitions that were not revoked.
#[derive(Clone, Debug, laravel::event::Event)]
pub struct PartitionsRevoked {
    pub consumer: Consumer,
    pub partitions: Vec<TopicPartition>,
}

/// Dispatched when a consumer committed offsets, either in the background with auto commit, or
/// through `commit` and `commit_async`. The offset of each partition is the offset of the next
/// message to consume.
#[derive(Clone, Debug, laravel::event::Event)]
pub struct OffsetsCommitted {
    pub consumer: Consumer,
    pub partitions: Vec<TopicPartition>,
}

/// Dispatched when a consumer could not commit offsets, either in the background with auto
/// commit, or through `commit` and `commit_async`.
#[derive(Clone, Debug, laravel::event::Event)]
pub struct OffsetCommitFailed {
    pub consumer: Consumer,
    pub partitions: Vec<TopicPartition>,
    pub error_code: Option<i32>,
    pub error: String,
}

/// Dispatched when librdkafka reports the statistics of a consumer, every
/// `statistics.interval.ms`, which is disabled by default.
#[derive(Clone, Debug, laravel::event::Event)]
pub struct StatisticsReported {
    pub statistics: rdkafka::Statistics,
    pub connection: String,
    /// The consumer that reported the statistics, or `None` when the producer of the
    /// connection reported them.
    pub consumer: Option<Consumer>,
}

/// Dispatched when librdkafka reports an error of a consumer or a producer that is not tied to a
/// message, such as brokers that can't be reached. librdkafka recovers from most of them by itself.
#[derive(Clone, Debug, laravel::event::Event)]
pub struct KafkaErrorOccurred {
    pub error_code: Option<i32>,
    /// The description of the error, as librdkafka reports it.
    pub error: String,
    pub connection: String,
    /// The consumer that reported the error, or `None` when the producer of the connection
    /// reported it.
    pub consumer: Option<Consumer>,
}

event!(PublishingMessage, "Junges\\Kafka\\Events\\PublishingMessage");
event!(MessagePublished, "Junges\\Kafka\\Events\\MessagePublished");
event!(PublishingFailed, "Junges\\Kafka\\Events\\PublishingFailed");
event!(MessageDelivered, "Junges\\Kafka\\Events\\MessageDelivered");
event!(MessageDeliveryFailed, "Junges\\Kafka\\Events\\MessageDeliveryFailed");
event!(ConsumerStarting, "Junges\\Kafka\\Events\\ConsumerStarting");
event!(ConsumerStopped, "Junges\\Kafka\\Events\\ConsumerStopped");
event!(ConsumingMessage, "Junges\\Kafka\\Events\\ConsumingMessage");
event!(MessageConsumed, "Junges\\Kafka\\Events\\MessageConsumed");
event!(RetryingMessage, "Junges\\Kafka\\Events\\RetryingMessage");
event!(MessageFailed, "Junges\\Kafka\\Events\\MessageFailed");
event!(MessageSkipped, "Junges\\Kafka\\Events\\MessageSkipped");
event!(MessageSentToDlq, "Junges\\Kafka\\Events\\MessageSentToDlq");
event!(PartitionsAssigned, "Junges\\Kafka\\Events\\PartitionsAssigned");
event!(PartitionsRevoked, "Junges\\Kafka\\Events\\PartitionsRevoked");
event!(OffsetsCommitted, "Junges\\Kafka\\Events\\OffsetsCommitted");
event!(OffsetCommitFailed, "Junges\\Kafka\\Events\\OffsetCommitFailed");
event!(StatisticsReported, "Junges\\Kafka\\Events\\StatisticsReported");
event!(KafkaErrorOccurred, "Junges\\Kafka\\Events\\KafkaErrorOccurred");

/// Dispatch an event to the application's listeners.
///
/// Events are dispatched through [`laravel::event::dispatch`], so they are only dispatched
/// inside a Laravel application. A failing listener is logged, and does not fail the message.
pub(crate) async fn dispatch<E: Event + Clone>(event: E) {
    if laravel::context::Context::current().is_none() {
        return;
    }

    let name = event.name();

    if let Err(error) = laravel::event::dispatch(event).await {
        tracing::error!(target: "laravel_kafka", event = name, error = %format!("{error:#}"), "A Kafka event listener failed");
    }
}

/// Dispatch an event from a librdkafka callback, which can't wait for the listeners: the
/// dispatch runs on the given runtime, in the given application context.
pub(crate) fn dispatch_from_callback<E: Event + Clone>(
    runtime: &tokio::runtime::Handle,
    context: &laravel::context::Context,
    event: E,
) {
    let context = context.clone();

    runtime.spawn(context.scope(dispatch(event)));
}
