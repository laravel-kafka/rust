//! Consuming messages.

mod builder;
pub mod committer;
mod config;
mod dead_letter;
mod handler;
pub(crate) mod registry;

use std::collections::{HashMap, HashSet};
use std::ffi::CString;
use std::fmt;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock, Weak};
use std::time::Duration;

use rdkafka::consumer::Consumer as _;
use rdkafka::error::{KafkaError, KafkaResult, RDKafkaErrorCode};
use rdkafka::message::BorrowedMessage;
use rdkafka::producer::{FutureProducer, FutureRecord};
use tokio::sync::Notify;

pub use builder::ConsumerBuilder;
pub use committer::{CommitOffsets, Committer, CommitterFactory, DefaultCommitterFactory, KafkaConsumer};
pub use config::{Backoff, ConsumerConfig};
pub use dead_letter::DeadLetterHeaders;
pub use handler::{Handler, HandlerArgument, HandlerFn, HandlerOutput, Middleware, Next, QueueOptions};
pub use registry::{ConfigureConsumer, ConsumerOptions, ConsumerRegistry, RegisteredConsumer};

use crate::config::client_config;
use crate::connection::Connection;
use crate::context::{ConfigCallbacks, ConsumerEvents, KafkaContext};
use crate::error::{Error, HandlerError, Result};
use crate::events::{
    ConsumerStarting, ConsumerStopped, ConsumingMessage, KafkaErrorOccurred, MessageConsumed, MessageFailed,
    MessageSentToDlq, MessageSkipped, OffsetCommitFailed, OffsetsCommitted, PartitionsAssigned, PartitionsRevoked,
    RetryingMessage, StatisticsReported,
};
use crate::factory::Services;
use crate::message::{ConsumerMessage, Message, Offset, TopicPartition, owned_headers};
use crate::producer::{HandlingAttempt, Undelivered};
use crate::serializers::MessageDeserializer;
use crate::support::{
    AtomicTimestamp, FailureContext, MessageCounter, NativeSleeper, Retryable, Timer, report_failure,
};
use crate::testing::KafkaFake;
use handler::Pipeline;

/// Errors received from Kafka that do not stop the consumer.
const IGNORABLE_CONSUMER_ERRORS: &[RDKafkaErrorCode] = &[
    RDKafkaErrorCode::PartitionEOF,
    RDKafkaErrorCode::BrokerTransportFailure,
    RDKafkaErrorCode::RequestTimedOut,
    RDKafkaErrorCode::OperationTimedOut,
    RDKafkaErrorCode::UnknownTopicOrPartition,
];

/// Errors which make the consumer fetch again. Only fetching is retried, never handling, so a
/// timeout while handling a message doesn't skip it.
const TIMEOUT_ERRORS: &[RDKafkaErrorCode] = &[RDKafkaErrorCode::RequestTimedOut];

/// How many times fetching a message is retried when Kafka times out.
const FETCH_RETRIES: u32 = 6;

type ConsumerCallback = Arc<dyn Fn(&Consumer) + Send + Sync>;
type PartitionsCallback = Arc<dyn Fn(&[TopicPartition], &Consumer) + Send + Sync>;

#[derive(Clone, Default)]
pub(crate) struct ConsumerHooks {
    pub(crate) before: Vec<ConsumerCallback>,
    pub(crate) after: Vec<ConsumerCallback>,
    pub(crate) on_stop: Option<Arc<dyn Fn() + Send + Sync>>,
    pub(crate) partitions_assigned: Option<PartitionsCallback>,
    pub(crate) partitions_revoked: Option<PartitionsCallback>,
}

/// Why a consumer stopped consuming.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum StopReason {
    /// The consumer was asked to stop, with [`Consumer::stop_consuming`].
    Requested,
    /// The process received a termination signal.
    Signal,
    /// Consumers were asked to restart, with the `kafka:restart` command.
    Restart,
    /// There were no messages left in the assigned partitions, with
    /// [`ConsumerBuilder::stop_when_empty`].
    Empty,
    /// The consumer handled the number of messages given to
    /// [`ConsumerBuilder::stop_after_messages`].
    MessageLimit,
    /// The consumer ran for the number of seconds given to
    /// [`ConsumerBuilder::stop_after_seconds`].
    TimeLimit,
    /// An error was returned while consuming, for instance by a failed message.
    Failed,
}

impl StopReason {
    /// The name of the reason, like the PHP package: `requested`, `signal`, `restart`, `empty`,
    /// `message-limit`, `time-limit` or `failed`.
    pub fn as_str(&self) -> &'static str {
        match self {
            StopReason::Requested => "requested",
            StopReason::Signal => "signal",
            StopReason::Restart => "restart",
            StopReason::Empty => "empty",
            StopReason::MessageLimit => "message-limit",
            StopReason::TimeLimit => "time-limit",
            StopReason::Failed => "failed",
        }
    }
}

impl StopReason {
    /// Why the consumer stopped, in words, as the `kafka:consume` command writes it.
    pub fn description(&self) -> &'static str {
        match self {
            StopReason::Requested => "Stop requested",
            StopReason::Signal => "Received stop signal",
            StopReason::Restart => "Received restart signal",
            StopReason::Empty => "No messages left",
            StopReason::MessageLimit => "Maximum messages reached",
            StopReason::TimeLimit => "Maximum run time reached",
            StopReason::Failed => "Consuming failed",
        }
    }
}

impl fmt::Display for StopReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

pub(crate) enum Backend {
    Kafka,
    /// A faked consumer, handling the given messages and recording its dead letters in the fake.
    Fake {
        messages: Vec<ConsumerMessage>,
        fake: KafkaFake,
    },
    Detached,
}

struct RunState {
    consumer: Arc<KafkaConsumer>,
    producer: Option<FutureProducer<KafkaContext>>,
    committer: Arc<dyn Committer>,
}

struct Inner {
    config: ConsumerConfig,
    callbacks: ConfigCallbacks,
    pipeline: Arc<Pipeline>,
    deserializer: Arc<dyn MessageDeserializer>,
    committer_factory: Arc<dyn CommitterFactory>,
    services: Option<Arc<Services>>,
    connection: Option<Connection>,
    hooks: ConsumerHooks,
    handle_signals: bool,
    application: Option<laravel::Application>,
    backend: Backend,
    counter: Arc<MessageCounter>,
    stop_requested: AtomicBool,
    stop_reason: Mutex<Option<StopReason>>,
    stop_notify: Notify,
    last_restart: AtomicTimestamp,
    state: RwLock<Option<Arc<RunState>>>,
    /// The partitions paused with [`Consumer::pause`], which a consumer stopping when empty
    /// treats as read up to their end. librdkafka does not expose whether a partition is paused.
    paused: Mutex<HashSet<(String, i32)>>,
    /// The offsets the assigned partitions start from, as given to `assign_partitions` or
    /// returned by the offset resolver, for a consumer stopping when empty to know where a
    /// partition it has not fetched from yet starts.
    starts: Mutex<HashMap<(String, i32), Offset>>,
}

/// A Kafka consumer. Build one with [`crate::consumer()`].
///
/// Consumers are cheap to clone, and every clone controls the same consumer. Handlers receive
/// a clone, which they can use to commit offsets, pause partitions or stop consuming.
#[derive(Clone)]
pub struct Consumer {
    inner: Arc<Inner>,
}

impl fmt::Debug for Consumer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Consumer")
            .field("name", &self.name())
            .field("connection", &self.connection_name())
            .field("group_id", &self.group_id())
            .field("topics", &self.topics())
            .finish_non_exhaustive()
    }
}

impl Consumer {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        config: ConsumerConfig,
        callbacks: ConfigCallbacks,
        pipeline: Arc<Pipeline>,
        deserializer: Arc<dyn MessageDeserializer>,
        committer_factory: Option<Arc<dyn CommitterFactory>>,
        services: Arc<Services>,
        connection: Connection,
        hooks: ConsumerHooks,
        handle_signals: bool,
        application: Option<laravel::Application>,
        backend: Backend,
    ) -> Self {
        let counter = Arc::new(MessageCounter::new(config.max_messages));

        Self {
            inner: Arc::new(Inner {
                config,
                callbacks,
                pipeline,
                deserializer,
                committer_factory: committer_factory.unwrap_or_else(|| Arc::new(DefaultCommitterFactory)),
                services: Some(services),
                connection: Some(connection),
                hooks,
                handle_signals,
                application,
                backend,
                counter,
                stop_requested: AtomicBool::new(false),
                stop_reason: Mutex::new(None),
                stop_notify: Notify::new(),
                last_restart: AtomicTimestamp::default(),
                state: RwLock::new(None),
                paused: Mutex::new(HashSet::new()),
                starts: Mutex::new(HashMap::new()),
            }),
        }
    }

    /// A consumer that is not connected to Kafka, given to queued consumers.
    /// Committing, pausing and stopping do nothing.
    pub fn detached() -> Self {
        Self {
            inner: Arc::new(Inner {
                config: ConsumerConfig::new("default", &crate::ConnectionConfig::new("localhost:9092")),
                callbacks: ConfigCallbacks::default(),
                pipeline: Arc::new(Pipeline {
                    handler: Arc::new(handler::NoopHandler),
                    middlewares: Vec::new(),
                    on_failure: Vec::new(),
                }),
                deserializer: Arc::new(crate::serializers::JsonDeserializer),
                committer_factory: Arc::new(DefaultCommitterFactory),
                services: None,
                connection: None,
                hooks: ConsumerHooks::default(),
                handle_signals: false,
                application: None,
                backend: Backend::Detached,
                counter: Arc::new(MessageCounter::new(None)),
                stop_requested: AtomicBool::new(false),
                stop_reason: Mutex::new(None),
                stop_notify: Notify::new(),
                last_restart: AtomicTimestamp::default(),
                state: RwLock::new(None),
                paused: Mutex::new(HashSet::new()),
                starts: Mutex::new(HashMap::new()),
            }),
        }
    }

    /// The consumer settings.
    pub fn config(&self) -> &ConsumerConfig {
        &self.inner.config
    }

    /// The name of this consumer, which identifies it in events and when restarting it.
    pub fn name(&self) -> String {
        self.inner.config.name()
    }

    /// Whether both consumers are clones of the same consumer.
    pub(crate) fn same_as(&self, other: &Consumer) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
    }

    /// The name of the connection this consumer consumes from.
    pub fn connection_name(&self) -> &str {
        self.inner.config.connection_name()
    }

    /// The consumer group of this consumer.
    pub fn group_id(&self) -> Option<&str> {
        self.inner.config.group_id()
    }

    /// The topics this consumer subscribes to.
    pub fn topics(&self) -> &[String] {
        self.inner.config.topics()
    }

    fn services(&self) -> Arc<Services> {
        self.inner
            .services
            .clone()
            .unwrap_or_else(|| crate::factory().services().clone())
    }

    /// Consume messages until the consumer is stopped, the message or time limit is reached,
    /// it is asked to restart, or a message fails without a dead letter queue and is not
    /// skipped. The consumer is closed whenever this returns, which commits the stored
    /// offsets, when auto commit is enabled, and leaves the consumer group right away.
    pub async fn consume(&self) -> Result<()> {
        self.consume_with(self.inner.handle_signals).await
    }

    /// Consume messages like [`Consumer::consume`], and stop consuming once `signal` completes,
    /// after the message being handled.
    ///
    /// The consumer doesn't listen for termination signals itself while it runs this way, so
    /// give it the console's shutdown, as the `kafka:consume` command does:
    ///
    /// ```no_run
    /// # async fn example(console: &mut laravel::console::Console, consumer: laravel_kafka::Consumer) -> laravel::Result<()> {
    /// let shutdown = console.trap_shutdown()?;
    ///
    /// consumer.consume_until(async move { shutdown.wait().await }).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn consume_until(&self, signal: impl Future<Output = ()>) -> Result<()> {
        let stop = async {
            signal.await;
            self.request_stop(StopReason::Signal);
            std::future::pending::<()>().await;
        };

        tokio::select! {
            result = self.consume_with(false) => result,
            () = stop => unreachable!("the stop future never completes"),
        }
    }

    async fn consume_with(&self, handle_signals: bool) -> Result<()> {
        self.cancel_stop_consume();
        self.inner.counter.reset();

        crate::events::dispatch(ConsumerStarting { consumer: self.clone() }).await;

        let result = match &self.inner.backend {
            Backend::Kafka => self.consume_from_kafka(handle_signals).await,
            Backend::Fake { messages, .. } => self.consume_fake(messages).await,
            Backend::Detached => Err(Error::Consumer {
                message: "A detached consumer can not consume messages.".into(),
                code: None,
            }),
        };

        // A consumer connected to Kafka runs the callback itself, before it closes.
        if result.is_ok() && !matches!(self.inner.backend, Backend::Kafka) {
            self.run_stop_callback();
        }

        let reason = match &result {
            Ok(()) => self.stop_reason().unwrap_or(StopReason::Requested),
            Err(_) => StopReason::Failed,
        };

        crate::events::dispatch(ConsumerStopped {
            consumer: self.clone(),
            reason,
            error: result.as_ref().err().map(ToString::to_string),
        })
        .await;

        result
    }

    /// Ask the consumer to stop. It stops after the message being handled.
    pub fn stop_consuming(&self) {
        self.request_stop(StopReason::Requested);
    }

    /// Stop consuming once the current message is processed. The first reason to stop is kept.
    fn request_stop(&self, reason: StopReason) {
        self.inner
            .stop_reason
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_or_insert(reason);
        self.inner.stop_requested.store(true, Ordering::SeqCst);
        self.inner.stop_notify.notify_waiters();
    }

    /// Cancel a stop requested with [`Consumer::stop_consuming`].
    pub fn cancel_stop_consume(&self) {
        self.inner.stop_requested.store(false, Ordering::SeqCst);
        *self.inner.stop_reason.lock().unwrap_or_else(PoisonError::into_inner) = None;
    }

    fn stop_requested(&self) -> bool {
        self.inner.stop_requested.load(Ordering::SeqCst)
    }

    fn stop_reason(&self) -> Option<StopReason> {
        *self.inner.stop_reason.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The number of messages handled since [`Consumer::consume`] was last called.
    pub fn consumed_messages_count(&self) -> u64 {
        self.inner.counter.messages_counted()
    }

    /// Commit offsets synchronously. Use with [`ConsumerBuilder::with_auto_commit`]`(false)`.
    ///
    /// Messages published while handling the message are delivered first. When Kafka does not
    /// deliver one of the messages the handler published, the commit returns an
    /// [`Error::MessageNotDelivered`] without committing, and the message fails even when the
    /// handler ignores the error. When they are still queued after the flush timeout, it returns
    /// an [`Error::CouldNotPublishMessage`] instead.
    ///
    /// ```no_run
    /// # use laravel_kafka::{Consumer, ConsumerMessage, CommitOffsets};
    /// # async fn handle(message: ConsumerMessage, consumer: Consumer) -> laravel_kafka::Result<()> {
    /// consumer.commit(&message).await?;
    /// consumer.commit(CommitOffsets::Current).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn commit(&self, offsets: impl Into<CommitOffsets>) -> Result<()> {
        self.commit_with(offsets.into(), false).await
    }

    /// Commit offsets asynchronously. Like [`Consumer::commit`], the messages published while
    /// handling the message are delivered first.
    pub async fn commit_async(&self, offsets: impl Into<CommitOffsets>) -> Result<()> {
        self.commit_with(offsets.into(), true).await
    }

    /// Messages published by the handler are delivered before committing, and a commit without
    /// any offset to commit is not an error. Other errors are returned to the handler without
    /// being reported here: one it does not handle fails the message, which is reported.
    async fn commit_with(&self, offsets: CommitOffsets, asynchronously: bool) -> Result<()> {
        let Some(state) = self.state() else {
            return match self.inner.backend {
                Backend::Kafka => Err(Error::Consumer {
                    message: "The consumer is not consuming, so offsets can not be committed.".into(),
                    code: None,
                }),
                _ => Ok(()),
            };
        };

        // The messages the handler published are delivered first, and a commit called while
        // handling a message fails when Kafka did not deliver one of them.
        if let Some(attempt) = HandlingAttempt::current() {
            match attempt.deliver().await {
                Err(Undelivered::NotFlushed(error) | Undelivered::Failed(error)) => return Err(error),
                Ok(()) => {}
            }
        }

        self.flush_producers().await;

        let result = if asynchronously {
            state.committer.commit_async(&offsets).await
        } else {
            state.committer.commit(&offsets).await
        };

        match result {
            Err(error) if !error.has_code(RDKafkaErrorCode::NoOffset) => Err(error),
            _ => Ok(()),
        }
    }

    /// Stop fetching messages from the given partitions, or from every assigned partition when
    /// `None`, until they are resumed. Partitions are resumed when they are revoked, and a
    /// partition assigned again on a rebalance is not paused.
    pub fn pause(&self, partitions: Option<&[TopicPartition]>) -> Result<()> {
        self.with_partitions(partitions, |consumer, list| consumer.pause(list), true)
    }

    /// Resume fetching messages from the given paused partitions, or from every assigned
    /// partition when `None`.
    pub fn resume(&self, partitions: Option<&[TopicPartition]>) -> Result<()> {
        self.with_partitions(partitions, |consumer, list| consumer.resume(list), false)
    }

    fn with_partitions(
        &self,
        partitions: Option<&[TopicPartition]>,
        action: impl FnOnce(&KafkaConsumer, &rdkafka::TopicPartitionList) -> KafkaResult<()>,
        paused: bool,
    ) -> Result<()> {
        // Faked and detached consumers have no partitions to pause or resume.
        if !matches!(self.inner.backend, Backend::Kafka) {
            return Ok(());
        }

        let Some(state) = self.state() else {
            return Err(Error::InvalidArgument(
                "Partitions can only be paused or resumed while the consumer is consuming.".into(),
            ));
        };

        let list = match partitions {
            Some(partitions) => TopicPartition::to_list(partitions)?,
            None => state.consumer.assignment()?,
        };

        action(&state.consumer, &list)?;

        let mut tracked = self.inner.paused.lock().unwrap_or_else(PoisonError::into_inner);
        for element in list.elements() {
            let partition = (element.topic().to_owned(), element.partition());

            if paused {
                tracked.insert(partition);
            } else {
                tracked.remove(&partition);
            }
        }

        Ok(())
    }

    /// The partitions currently assigned to this consumer. Empty once `consume` returns.
    pub fn assigned_partitions(&self) -> Vec<TopicPartition> {
        self.state()
            .and_then(|state| state.consumer.assignment().ok())
            .map(|tpl| TopicPartition::list_from(&tpl))
            .unwrap_or_default()
    }

    /// The underlying `rdkafka` consumer, while consuming.
    pub fn kafka_consumer(&self) -> Option<Arc<KafkaConsumer>> {
        self.state().map(|state| state.consumer.clone())
    }

    fn state(&self) -> Option<Arc<RunState>> {
        self.inner
            .state
            .read()
            .expect("the consumer state lock is poisoned")
            .clone()
    }

    fn set_state(&self, state: Option<Arc<RunState>>) {
        *self.inner.state.write().expect("the consumer state lock is poisoned") = state;
    }

    fn run_before_callbacks(&self) {
        for callback in &self.inner.hooks.before {
            callback(self);
        }
    }

    fn run_after_callbacks(&self) {
        for callback in &self.inner.hooks.after {
            callback(self);
        }
    }

    /// Consume the messages given to the fake, in order. Once there are no messages left, the
    /// faked consumer stops as if it had no messages left in its partitions.
    async fn consume_fake(&self, messages: &[ConsumerMessage]) -> Result<()> {
        for message in messages {
            if self.inner.counter.max_messages_limit_reached() || self.stop_requested() {
                break;
            }

            self.run_before_callbacks();
            self.inner.counter.add();

            crate::events::dispatch(ConsumingMessage {
                message: message.clone(),
                consumer: self.clone(),
            })
            .await;

            self.process_message(message.clone(), None).await?;

            self.run_after_callbacks();
        }

        let reason = if self.inner.counter.max_messages_limit_reached() {
            StopReason::MessageLimit
        } else {
            StopReason::Empty
        };
        self.inner
            .stop_reason
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_or_insert(reason);

        Ok(())
    }

    async fn consume_from_kafka(&self, handle_signals: bool) -> Result<()> {
        let services = self.services();
        let config = &self.inner.config;
        let stop_timer = match config.max_time {
            None => Timer::infinite(),
            Some(seconds) => Timer::start(Duration::from_secs(seconds)),
        };

        self.inner.last_restart.set(self.last_restart(&services).await);
        self.inner.paused.lock().unwrap_or_else(PoisonError::into_inner).clear();
        *self.inner.starts.lock().unwrap_or_else(PoisonError::into_inner) = config
            .partition_assignment()
            .iter()
            .map(|partition| {
                (
                    (partition.topic().to_owned(), partition.partition()),
                    partition.offset(),
                )
            })
            .collect();
        let mut restart_timer = Timer::start(config.restart_interval);

        let _signals = SignalListener::start(self, handle_signals);

        let events = Arc::new(ConsumerSignals {
            consumer: Arc::downgrade(&self.inner),
            runtime: tokio::runtime::Handle::current(),
            context: laravel::context::Context::current(),
        });
        let consumer: KafkaConsumer = client_config(&config.consumer_options())
            .create_with_context(KafkaContext::for_consumer(self.inner.callbacks.clone(), events))?;
        let consumer = Arc::new(consumer);

        // The producer is only needed to forward failed messages to the dead letter queue, and
        // creating one opens broker connections of its own, so it is created only when needed.
        let producer = match config.should_send_to_dlq() {
            true => Some(
                client_config(&config.producer_options()).create_with_context::<_, FutureProducer<KafkaContext>>(
                    KafkaContext::new(ConfigCallbacks::default()),
                )?,
            ),
            false => None,
        };

        let committer = self.inner.committer_factory.make(consumer.clone(), config);

        // Partition assignments have precedence over topic subscriptions.
        if config.should_assign_topic_partitions() {
            consumer.assign(&TopicPartition::to_list(config.partition_assignment())?)?;
        } else {
            let topics: Vec<&str> = config.topics().iter().map(String::as_str).collect();
            consumer.subscribe(&topics)?;
        }

        let state = Arc::new(RunState {
            consumer,
            producer,
            committer,
        });
        self.set_state(Some(state.clone()));

        let result: Result<()> = async {
            let retryable = Retryable::new(&NativeSleeper, FETCH_RETRIES, Some(TIMEOUT_ERRORS));

            loop {
                self.run_before_callbacks();

                if let Some(message) = retryable.retry(|| self.receive(&state)).await? {
                    self.inner.counter.add();
                    self.execute_message(&services, &state, &message).await?;
                }

                self.run_after_callbacks();

                // A backlogged consumer and an idle producer can both be ready on every poll.
                // Give shutdown signals and other tasks a turn when Tokio's budget runs out.
                tokio::task::consume_budget().await;

                if restart_timer.is_timed_out() {
                    restart_timer = Timer::start(config.restart_interval);

                    if self.inner.last_restart.get() != self.last_restart(&services).await {
                        self.request_stop(StopReason::Restart);
                    }
                }

                if self.inner.counter.max_messages_limit_reached() || stop_timer.is_timed_out() || self.stop_requested()
                {
                    break;
                }
            }

            let reason = if self.inner.counter.max_messages_limit_reached() {
                StopReason::MessageLimit
            } else {
                StopReason::TimeLimit
            };
            self.inner
                .stop_reason
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .get_or_insert(reason);

            // The callback runs while the consumer is still open, so it can commit offsets.
            self.run_stop_callback();

            Ok(())
        }
        .await;

        // Dropping the consumer closes it, committing the stored offsets and leaving the group.
        self.set_state(None);
        drop(state);

        result
    }

    fn run_stop_callback(&self) {
        if let Some(callback) = &self.inner.hooks.on_stop {
            callback();
        }
    }

    /// Run the middlewares and the handler, in a fresh application context when the consumer
    /// was given an application.
    async fn run_pipeline(&self, message: ConsumerMessage) -> std::result::Result<(), HandlerError> {
        match &self.inner.application {
            Some(application) => {
                application
                    .scope(async || self.inner.pipeline.run(message, self.clone()).await)
                    .await
            }
            None => self.inner.pipeline.run(message, self.clone()).await,
        }
    }

    /// The last time this consumer, or every consumer, was asked to restart.
    async fn last_restart(&self, services: &Services) -> i64 {
        match services.restart.last_restart_of(&self.name()).await {
            Ok(time) => time,
            Err(error) => {
                tracing::warn!(target: "laravel_kafka", %error, "Unable to read the consumer restart signal");
                self.inner.last_restart.get()
            }
        }
    }

    /// Where the assigned partitions start, before the consumer fetched from them.
    fn start_offsets(&self) -> StartOffsets {
        // A rebalance callback assigns the partitions itself, from offsets the consumer never sees.
        if self.inner.callbacks.rebalance.is_some() && !self.inner.config.should_assign_topic_partitions() {
            return StartOffsets::Unknown;
        }

        StartOffsets::Known(self.inner.starts.lock().unwrap_or_else(PoisonError::into_inner).clone())
    }

    /// Fetch the next message. `None` when no message was received, or the consumer was asked
    /// to stop while waiting.
    async fn receive<'a>(&self, state: &'a RunState) -> Result<Option<BorrowedMessage<'a>>> {
        let notified = self.inner.stop_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        if self.stop_requested() {
            return Ok(None);
        }

        let timeout = Duration::from_millis(self.inner.config.timeout_ms);

        let received = tokio::select! {
            result = tokio::time::timeout(timeout, state.consumer.recv()) => match result {
                Ok(received) => received,
                Err(_) => Err(KafkaError::MessageConsumption(RDKafkaErrorCode::OperationTimedOut)),
            },
            _ = &mut notified => return Ok(None),
        };

        match received {
            Ok(message) => Ok(Some(message)),
            Err(error) => self.handle_consumer_error(state, error).await.map(|()| None),
        }
    }

    async fn handle_consumer_error(&self, state: &RunState, error: KafkaError) -> Result<()> {
        let code = match &error {
            KafkaError::PartitionEOF(_) => Some(RDKafkaErrorCode::PartitionEOF),
            error => error.rdkafka_error_code(),
        };

        if self.inner.config.stop_when_empty {
            // Joining a consumer group, and then looking up where each partition starts, may take
            // longer than the consumer timeout, so a timeout before partitions are assigned, or
            // before their first fetch, does not mean there are no messages left.
            let empty = match code {
                Some(RDKafkaErrorCode::PartitionEOF | RDKafkaErrorCode::OperationTimedOut) => {
                    let consumer = state.consumer.clone();
                    let options = self.inner.config.consumer_options();
                    let offset_reset = options.get("auto.offset.reset").cloned();
                    // librdkafka reads committed messages only by default.
                    let read_committed = options.get("isolation.level").map(String::as_str) != Some("read_uncommitted");
                    let timeout = Duration::from_millis(self.inner.config.timeout_ms).max(Duration::from_secs(5));
                    let paused = self.inner.paused.lock().unwrap_or_else(PoisonError::into_inner).clone();
                    let starts = self.start_offsets();
                    let timed_out = code == Some(RDKafkaErrorCode::OperationTimedOut);

                    tokio::task::spawn_blocking(move || {
                        all_assigned_partitions_reached_eof(
                            &consumer,
                            &paused,
                            &starts,
                            offset_reset.as_deref(),
                            read_committed,
                            timed_out,
                            timeout,
                        )
                    })
                    .await
                    .unwrap_or(false)
                }
                _ => false,
            };

            if empty {
                self.request_stop(StopReason::Empty);
            }
        }

        if code
            .map(|code| IGNORABLE_CONSUMER_ERRORS.contains(&code))
            .unwrap_or(false)
        {
            return Ok(());
        }

        Err(Error::Consumer {
            message: error.to_string(),
            code,
        })
    }

    async fn execute_message(
        &self,
        services: &Services,
        state: &RunState,
        kafka_message: &BorrowedMessage<'_>,
    ) -> Result<()> {
        let message = ConsumerMessage::from_kafka(kafka_message, &services.config.message_id_key);

        // Listeners are told that a message was received, before it is deserialized and handled.
        crate::events::dispatch(ConsumingMessage {
            message: message.clone(),
            consumer: self.clone(),
        })
        .await;

        match self.inner.deserializer.deserialize(message.clone()).await {
            Ok(deserialized) => self.process_message(deserialized, Some(state)).await?,
            // A message that can't be deserialized fails without reaching the handler.
            Err(error) => {
                self.handle_failed_message(message, HandlerError::new(error), Some(state))
                    .await?
            }
        }

        self.flush_producers().await;
        self.store_offset_if_required(state, kafka_message)
    }

    /// Handle the message, calling the handler again while it fails and has retries left,
    /// waiting for the backoff between attempts and updating the attempt number.
    /// Retries stop early when the consumer is asked to stop consuming, or when the
    /// error does not match the retry condition. A message that still fails is sent to the dead
    /// letter queue, skipped, or stops the consumer.
    async fn process_message(&self, mut message: ConsumerMessage, state: Option<&RunState>) -> Result<()> {
        let config = &self.inner.config;
        let mut attempt = 1;

        loop {
            message = message.with_attempts(attempt);

            let error = match self.run_attempt(&message).await? {
                Ok(()) => {
                    crate::events::dispatch(MessageConsumed {
                        message,
                        consumer: self.clone(),
                    })
                    .await;

                    return Ok(());
                }
                Err(error) => error,
            };

            if attempt > config.failed_message_retries
                || self.stop_requested()
                || !config.should_retry_failed_message(&error)
            {
                // The failed message is the one the handler last received.
                return self.handle_failed_message(message, error, state).await;
            }

            crate::events::dispatch(RetryingMessage {
                message: message.clone(),
                error,
                consumer: self.clone(),
            })
            .await;

            let backoff = config.failed_message_retry_backoff.before_retry(attempt);

            if !backoff.is_zero() {
                tokio::time::sleep(backoff).await;
            }

            attempt += 1;
        }
    }

    /// Run the pipeline for one attempt. Delivering the messages the handler publishes is part
    /// of handling a message: when Kafka does not deliver one of them, the attempt fails as if
    /// the handler had returned the [`Error::MessageNotDelivered`], so the message is retried,
    /// sent to the dead letter queue, skipped or stops the consumer, instead of being committed
    /// while its output is lost.
    ///
    /// Only the messages published by the task running the handler are checked, see [`HandlingAttempt`].
    /// When they are still queued after the flush timeout of their connection, the problem lies
    /// with Kafka rather than with the message, and the next message would fail the same way, so
    /// the consumer stops without committing it, instead of retrying it or handling it as failed.
    async fn run_attempt(&self, message: &ConsumerMessage) -> Result<std::result::Result<(), HandlerError>> {
        let attempt = Arc::new(HandlingAttempt::default());

        if let Err(error) = attempt.run(self.run_pipeline(message.clone())).await {
            return Ok(Err(error));
        }

        match attempt.deliver().await {
            Ok(()) => Ok(Ok(())),
            Err(Undelivered::Failed(error)) => Ok(Err(HandlerError::new(error))),
            Err(Undelivered::NotFlushed(error)) => Err(Error::StoppedOnFailure {
                topic: message.topic_name().to_owned(),
                partition: message.partition(),
                offset: message.offset(),
                source: HandlerError::new(error),
                reported: false,
            }),
        }
    }

    /// The failure callbacks can't change what happens to the failed message, so their errors
    /// are reported instead of stopping the consumer. Without a dead letter queue, the consumer
    /// stops and the offset of the failed message is not stored, so it is consumed again once a
    /// consumer resumes from its partition. Skipping the message must be explicitly enabled.
    async fn handle_failed_message(
        &self,
        message: ConsumerMessage,
        error: HandlerError,
        state: Option<&RunState>,
    ) -> Result<()> {
        let name = self.name();
        let context = FailureContext {
            consumer: &name,
            connection: Some(self.connection_name()),
            group: self.group_id(),
            message: &message,
        };

        let reported = report_failure(error.clone(), &context);

        crate::events::dispatch(MessageFailed {
            message: message.clone(),
            error: error.clone(),
            consumer: self.clone(),
        })
        .await;

        self.inner.pipeline.failed(&error, &context).await;

        if self.inner.config.should_send_to_dlq() {
            return self.send_to_dead_letter_queue(message, error, state).await;
        }

        if self.inner.config.should_skip_failed_message(&error) {
            crate::events::dispatch(MessageSkipped {
                message,
                error,
                consumer: self.clone(),
            })
            .await;

            return Ok(());
        }

        Err(Error::StoppedOnFailure {
            topic: message.topic_name().to_owned(),
            partition: message.partition(),
            offset: message.offset(),
            source: error,
            reported,
        })
    }

    /// Send a failed message to the dead letter queue, with its original payload, key and
    /// headers, and the [`DeadLetterHeaders`] describing the failure. It waits for the delivery,
    /// so the offset of the message is only stored once the dead letter queue has it.
    ///
    /// Faked consumers record the dead letter in the fake like any published message, with the
    /// decoded body and key of the consumed message rather than its payload. Like the real dead
    /// letter queue producer, which publishes outside the producer of the connection, this is
    /// never transactional and dispatches no publishing events.
    async fn send_to_dead_letter_queue(
        &self,
        message: ConsumerMessage,
        error: HandlerError,
        state: Option<&RunState>,
    ) -> Result<()> {
        let topic = self.inner.config.dlq().unwrap_or_default().to_owned();
        let headers =
            DeadLetterHeaders::build(&message, &error, self.group_id(), crate::support::current_time_millis());
        let key = message
            .raw_key()
            .map(<[u8]>::to_vec)
            .or_else(|| message.key().map(key_bytes));
        let payload = message.payload().map(<[u8]>::to_vec).or_else(|| match message.body() {
            serde_json::Value::Null => None,
            serde_json::Value::String(body) => Some(body.clone().into_bytes()),
            body => Some(body.to_string().into_bytes()),
        });

        if let Some(producer) = state.and_then(|state| state.producer.as_ref()) {
            let mut record: FutureRecord<'_, [u8], [u8]> = FutureRecord::to(&topic).headers(owned_headers(&headers));

            if let Some(payload) = payload.as_deref() {
                record = record.payload(payload);
            }

            if let Some(key) = key.as_deref() {
                record = record.key(key);
            }

            producer
                .send(record, self.inner.config.dlq_timeout)
                .await
                .map_err(|(error, _)| Error::CouldNotPublishMessage {
                    message: error.to_string(),
                    code: error.rdkafka_error_code(),
                })?;
        }

        if let Backend::Fake { fake, .. } = &self.inner.backend {
            let mut dead_letter = Message::create(topic.clone())
                .with_body(message.body())
                .with_headers(headers.clone());

            if let Some(key) = message.key() {
                dead_letter = dead_letter.with_key(key.clone());
            }

            fake.record_published(dead_letter);
        }

        let message_identifier = message
            .header(&self.services().config.message_id_key)
            .unwrap_or_default()
            .to_owned();

        crate::events::dispatch(MessageSentToDlq {
            message,
            error,
            topic,
            payload,
            key,
            headers,
            consumer: self.clone(),
            message_identifier,
        })
        .await;

        Ok(())
    }

    /// Messages published while handling a message are only queued. Flushing them before the
    /// offset is stored, or committed by the handler, makes sure they are delivered before the
    /// consumed message is committed. The attempt already checked the messages the handler
    /// published, so a failure here belongs to messages published elsewhere, such as by a
    /// failure callback or by another task. The flush reports the messages Kafka did not
    /// deliver, and a flush that failed is reported here, instead of stopping the consumer.
    async fn flush_producers(&self) {
        if let Err(error) = crate::factory().flush().await {
            crate::support::report(&error);
        }

        if let Some(connection) = &self.inner.connection
            && let Err(error) = connection.flush().await
        {
            crate::support::report(&error);
        }
    }

    /// Store the offset of a processed message. librdkafka commits the stored offsets in the
    /// background, every `auto.commit.interval.ms`, and when the consumer is closed.
    fn store_offset_if_required(&self, state: &RunState, message: &BorrowedMessage<'_>) -> Result<()> {
        if !self.inner.config.should_store_offsets_after_processing() {
            return Ok(());
        }

        match state.consumer.store_offset_from_message(message) {
            // The partition was revoked while the message was processed. Its new owner
            // resumes from the last committed offset, so there is nothing to store.
            Err(error) if error.rdkafka_error_code() == Some(RDKafkaErrorCode::State) => Ok(()),
            Err(error) => Err(error.into()),
            Ok(()) => Ok(()),
        }
    }
}

fn key_bytes(key: &serde_json::Value) -> Vec<u8> {
    match key {
        serde_json::Value::String(key) => key.clone().into_bytes(),
        key => key.to_string().into_bytes(),
    }
}

/// Calls the partition callbacks of a consumer and dispatches its events when librdkafka
/// reports a rebalance, a commit, statistics or an error. librdkafka calls it outside the task
/// consuming, so the events are dispatched on the runtime, in the context the consumer started
/// consuming in.
struct ConsumerSignals {
    consumer: Weak<Inner>,
    runtime: tokio::runtime::Handle,
    context: Option<laravel::context::Context>,
}

impl ConsumerSignals {
    fn consumer(&self) -> Option<Consumer> {
        self.consumer.upgrade().map(|inner| Consumer { inner })
    }

    fn dispatch<E: crate::events::Event + Clone>(&self, event: E) {
        if let Some(context) = &self.context {
            crate::events::dispatch_from_callback(&self.runtime, context, event);
        }
    }
}

impl ConsumerEvents for ConsumerSignals {
    fn partitions_assigned(&self, partitions: &[TopicPartition], default_assignment: bool) {
        let Some(consumer) = self.consumer() else {
            return;
        };

        if default_assignment {
            let mut starts = consumer.inner.starts.lock().unwrap_or_else(PoisonError::into_inner);
            for partition in partitions {
                starts.insert(
                    (partition.topic().to_owned(), partition.partition()),
                    partition.offset(),
                );
            }
        }

        if default_assignment && let Some(callback) = &consumer.inner.hooks.partitions_assigned {
            callback(partitions, &consumer);
        }

        self.dispatch(PartitionsAssigned {
            consumer,
            partitions: partitions.to_vec(),
        });
    }

    fn partitions_revoking(&self, partitions: &[TopicPartition]) {
        if let Some(consumer) = self.consumer()
            && let Some(callback) = &consumer.inner.hooks.partitions_revoked
        {
            callback(partitions, &consumer);
        }
    }

    fn partitions_revoked(&self, partitions: &[TopicPartition]) {
        if let Some(consumer) = self.consumer() {
            // librdkafka resumes revoked partitions, so they are no longer paused.
            let mut paused = consumer.inner.paused.lock().unwrap_or_else(PoisonError::into_inner);
            for partition in partitions {
                paused.remove(&(partition.topic().to_owned(), partition.partition()));
            }
            drop(paused);

            let mut starts = consumer.inner.starts.lock().unwrap_or_else(PoisonError::into_inner);
            for partition in partitions {
                starts.remove(&(partition.topic().to_owned(), partition.partition()));
            }
            drop(starts);

            self.dispatch(PartitionsRevoked {
                consumer,
                partitions: partitions.to_vec(),
            });
        }
    }

    fn offsets_committed(&self, result: &KafkaResult<()>, partitions: &[TopicPartition]) {
        let Some(consumer) = self.consumer() else {
            return;
        };

        match result {
            Ok(()) => self.dispatch(OffsetsCommitted {
                consumer,
                partitions: partitions.to_vec(),
            }),
            // There is nothing to commit when no message was processed since the last commit.
            Err(error) if error.rdkafka_error_code() == Some(RDKafkaErrorCode::NoOffset) => {}
            Err(error) => self.dispatch(OffsetCommitFailed {
                consumer,
                partitions: partitions.to_vec(),
                error_code: error.rdkafka_error_code().map(|code| code as i32),
                error: error.to_string(),
            }),
        }
    }

    fn statistics(&self, statistics: &rdkafka::Statistics) {
        if let Some(consumer) = self.consumer() {
            self.dispatch(StatisticsReported {
                statistics: statistics.clone(),
                connection: consumer.connection_name().to_owned(),
                consumer: Some(consumer),
            });
        }
    }

    fn error(&self, error: &KafkaError, reason: &str) {
        if let Some(consumer) = self.consumer() {
            self.dispatch(KafkaErrorOccurred {
                error_code: error.rdkafka_error_code().map(|code| code as i32),
                error: reason.to_owned(),
                connection: consumer.connection_name().to_owned(),
                consumer: Some(consumer),
            });
        }
    }
}

/// Whether every assigned partition was read up to its high watermark. It blocks while it asks
/// the brokers for offsets, so it runs on a blocking thread.
///
/// librdkafka reports the end of a partition with its number only, so the position of every
/// assigned partition is compared with its high watermark. A partition the consumer has not
/// fetched from yet has no position: it starts from its committed offset, or from where
/// `auto.offset.reset` points when nothing was committed, so that offset is compared instead.
/// Without this, a consumer whose first fetch is slower than its timeout would stop before
/// reading the messages already waiting in its partitions. Paused partitions fetch nothing, so
/// they count as read, and a consumer whose partitions are all paused stops. Reading committed
/// messages only, the end of a partition is its last stable offset instead of its high watermark.
fn all_assigned_partitions_reached_eof(
    consumer: &KafkaConsumer,
    paused: &HashSet<(String, i32)>,
    starts: &StartOffsets,
    offset_reset: Option<&str>,
    read_committed: bool,
    timed_out: bool,
    timeout: Duration,
) -> bool {
    let Ok(positions) = consumer.position() else {
        return false;
    };

    let elements = positions.elements();

    if elements.is_empty() {
        return false;
    }

    let mut committed: Option<Option<rdkafka::TopicPartitionList>> = None;

    elements.iter().all(|element| {
        let (topic, partition) = (element.topic(), element.partition());

        if paused.contains(&(topic.to_owned(), partition)) {
            return true;
        }

        // Reading committed messages only, a consumer stops at the last stable offset, which is
        // below the high watermark while a transaction is open. librdkafka caches the high
        // watermark only, but the watermarks it fetches respect the isolation level, so they are
        // fetched when the cached one isn't reached yet.
        if let rdkafka::Offset::Offset(position) = element.offset()
            && let Some(high) = cached_high_watermark(consumer, topic, partition)
            && (position >= high || !read_committed)
        {
            return position >= high;
        }

        let Ok((low, high)) = consumer.fetch_watermarks(topic, partition, timeout) else {
            return false;
        };

        let assigned = match starts {
            StartOffsets::Known(starts) => starts.get(&(topic.to_owned(), partition)).copied(),
            // Where the partition starts is unknown until it is fetched from, so a timeout stops
            // the consumer, as it does when nothing is left to fetch.
            StartOffsets::Unknown if !matches!(element.offset(), rdkafka::Offset::Offset(_)) => return timed_out,
            StartOffsets::Unknown => None,
        }
        .unwrap_or(Offset::Stored);

        // Where librdkafka starts a partition without a valid offset to start from.
        let reset = || match offset_reset.unwrap_or("latest") {
            "earliest" | "smallest" | "beginning" => Some(low),
            "latest" | "largest" | "end" => Some(high),
            _ => None,
        };

        let fetched = matches!(element.offset(), rdkafka::Offset::Offset(_));

        let next = match (element.offset(), assigned) {
            (rdkafka::Offset::Offset(position), _) => position,
            (_, Offset::Beginning) => low,
            (_, Offset::End) => high,
            (_, Offset::Offset(offset)) => offset,
            (_, Offset::OffsetTail(count)) => (high - count).max(low),
            (_, Offset::Stored | Offset::Invalid) => {
                // A failed lookup says nothing about the committed offset, so the partition is
                // not considered read until the next check.
                let Some(committed) = committed.get_or_insert_with(|| consumer.committed(timeout).ok()) else {
                    return false;
                };

                match committed
                    .find_partition(topic, partition)
                    .map(|element| element.offset())
                {
                    Some(rdkafka::Offset::Offset(offset)) => offset,
                    Some(_) => match reset() {
                        Some(offset) => offset,
                        None => return false,
                    },
                    None => return false,
                }
            }
        };

        // An offset outside the log, deleted by retention or past its end, is out of range, so
        // librdkafka starts the partition where `auto.offset.reset` points instead.
        let next = match next {
            next if fetched || (low..=high).contains(&next) => next,
            _ => match reset() {
                Some(offset) => offset,
                None => return false,
            },
        };

        next >= high
    })
}

/// Where the assigned partitions start reading, before their first fetch.
enum StartOffsets {
    /// The offsets given to `assign_partitions` or returned by the offset resolver. A partition
    /// without one, or with `Stored` or `Invalid`, starts from the committed offset of the group,
    /// or from where `auto.offset.reset` points without one.
    Known(HashMap<(String, i32), Offset>),
    /// A rebalance callback assigned the partitions.
    Unknown,
}

fn cached_high_watermark(consumer: &KafkaConsumer, topic: &str, partition: i32) -> Option<i64> {
    let topic = CString::new(topic).ok()?;
    let mut low: i64 = -1;
    let mut high: i64 = -1;

    // SAFETY: the client pointer is valid while the consumer is alive, the topic is a valid
    // C string, and librdkafka only writes the two offsets.
    let error = unsafe {
        rdkafka::bindings::rd_kafka_get_watermark_offsets(
            consumer.client().native_ptr(),
            topic.as_ptr(),
            partition,
            &mut low,
            &mut high,
        )
    };

    (error == rdkafka::types::RDKafkaRespErr::RD_KAFKA_RESP_ERR_NO_ERROR && high >= 0).then_some(high)
}

/// Stops the consumer on termination signals while it is consuming.
///
/// Signal handlers registered with tokio stay registered for the lifetime of the process,
/// so once a consumer ran, the process no longer exits on SIGINT by default.
struct SignalListener(Option<tokio::task::JoinHandle<()>>);

impl SignalListener {
    fn start(consumer: &Consumer, handle_signals: bool) -> Self {
        if !handle_signals {
            return Self(None);
        }

        let consumer = consumer.clone();

        Self(Some(tokio::spawn(async move {
            wait_for_termination().await;
            consumer.request_stop(StopReason::Signal);
        })))
    }
}

impl Drop for SignalListener {
    fn drop(&mut self) {
        if let Some(task) = self.0.take() {
            task.abort();
        }
    }
}

#[cfg(unix)]
async fn wait_for_termination() {
    use tokio::signal::unix::{SignalKind, signal};

    let (Ok(mut terminate), Ok(mut interrupt), Ok(mut quit)) = (
        signal(SignalKind::terminate()),
        signal(SignalKind::interrupt()),
        signal(SignalKind::quit()),
    ) else {
        return std::future::pending().await;
    };

    tokio::select! {
        _ = terminate.recv() => {}
        _ = interrupt.recv() => {}
        _ = quit.recv() => {}
    }
}

#[cfg(not(unix))]
async fn wait_for_termination() {
    if tokio::signal::ctrl_c().await.is_err() {
        std::future::pending::<()>().await;
    }
}
