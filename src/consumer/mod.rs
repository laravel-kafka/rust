//! Consuming messages.

mod builder;
pub mod committer;
mod config;
mod handler;
pub(crate) mod registry;

use std::ffi::CString;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use rdkafka::consumer::Consumer as _;
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::OwnedMessage;
use rdkafka::producer::{FutureProducer, FutureRecord};
use tokio::sync::Notify;

pub use builder::ConsumerBuilder;
pub use committer::{CommitOffsets, Committer, CommitterFactory, DefaultCommitterFactory, KafkaConsumer};
pub use config::ConsumerConfig;
pub use handler::{
    DefaultRetryStrategy, Handler, HandlerArgument, HandlerFn, HandlerOutput, Middleware, Next, QueueAdapter,
    QueueOptions, QueuedMessage, RetryStrategy, RetryableHandler, TokioQueue,
};
pub use registry::{ConsumerOptions, ConsumerRegistry, RegisteredConsumer};

use crate::config::client_config;
use crate::context::{ConfigCallbacks, KafkaContext};
use crate::error::{Error, HandlerError, Result};
use crate::events::{MessageConsumed, MessageSentToDlq, StartedConsumingMessage};
use crate::factory::Services;
use crate::message::{ConsumerMessage, Headers, TopicPartition, owned_headers};
use crate::serializers::MessageDeserializer;
use crate::support::{AtomicTimestamp, MessageCounter, NativeSleeper, Retryable, Timer};
use handler::Pipeline;

/// Errors received from Kafka that do not stop the consumer.
const IGNORABLE_CONSUMER_ERRORS: &[RDKafkaErrorCode] = &[
    RDKafkaErrorCode::PartitionEOF,
    RDKafkaErrorCode::BrokerTransportFailure,
    RDKafkaErrorCode::RequestTimedOut,
    RDKafkaErrorCode::OperationTimedOut,
    RDKafkaErrorCode::UnknownTopicOrPartition,
];

/// Errors which make the consumer try to consume again.
const TIMEOUT_ERRORS: &[RDKafkaErrorCode] = &[RDKafkaErrorCode::RequestTimedOut];

type ConsumerCallback = Arc<dyn Fn(&Consumer) + Send + Sync>;

#[derive(Clone, Default)]
pub(crate) struct ConsumerHooks {
    pub(crate) before: Vec<ConsumerCallback>,
    pub(crate) after: Vec<ConsumerCallback>,
    pub(crate) on_stop: Option<Arc<dyn Fn() + Send + Sync>>,
}

pub(crate) enum Backend {
    Kafka,
    Fake(Vec<ConsumerMessage>),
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
    hooks: ConsumerHooks,
    handle_signals: bool,
    application: Option<laravel::Application>,
    backend: Backend,
    counter: Arc<MessageCounter>,
    stop_requested: AtomicBool,
    stop_notify: Notify,
    last_restart: AtomicTimestamp,
    state: RwLock<Option<Arc<RunState>>>,
}

/// A Kafka consumer. Build one with [`crate::consumer()`].
///
/// Consumers are cheap to clone, and every clone controls the same consumer. Handlers receive
/// a clone, which they can use to commit offsets or to stop consuming.
#[derive(Clone)]
pub struct Consumer {
    inner: Arc<Inner>,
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
                hooks,
                handle_signals,
                application,
                backend,
                counter,
                stop_requested: AtomicBool::new(false),
                stop_notify: Notify::new(),
                last_restart: AtomicTimestamp::default(),
                state: RwLock::new(None),
            }),
        }
    }

    /// A consumer that is not connected to Kafka, given to queued handlers.
    /// Committing and stopping do nothing.
    pub fn detached() -> Self {
        Self {
            inner: Arc::new(Inner {
                config: ConsumerConfig::new("default", &crate::ConnectionConfig::new("localhost:9092")),
                callbacks: ConfigCallbacks::default(),
                pipeline: Arc::new(Pipeline {
                    handler: Arc::new(handler::NoopHandler),
                    middlewares: Vec::new(),
                }),
                deserializer: Arc::new(crate::serializers::JsonDeserializer),
                committer_factory: Arc::new(DefaultCommitterFactory),
                services: None,
                hooks: ConsumerHooks::default(),
                handle_signals: false,
                application: None,
                backend: Backend::Detached,
                counter: Arc::new(MessageCounter::new(-1)),
                stop_requested: AtomicBool::new(false),
                stop_notify: Notify::new(),
                last_restart: AtomicTimestamp::default(),
                state: RwLock::new(None),
            }),
        }
    }

    /// The consumer settings.
    pub fn config(&self) -> &ConsumerConfig {
        &self.inner.config
    }

    fn services(&self) -> Arc<Services> {
        self.inner
            .services
            .clone()
            .unwrap_or_else(|| crate::factory().services().clone())
    }

    pub(crate) fn queue_adapter(&self) -> Arc<dyn QueueAdapter> {
        self.services().queue.clone()
    }

    /// Consume messages until the consumer is stopped, the max messages or max time limit is
    /// reached, or a message fails and `stop_on_failure` is enabled.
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
            self.stop_consuming();
            std::future::pending::<()>().await;
        };

        tokio::select! {
            result = self.consume_with(false) => result,
            () = stop => unreachable!("the stop future never completes"),
        }
    }

    async fn consume_with(&self, handle_signals: bool) -> Result<()> {
        match &self.inner.backend {
            Backend::Kafka => self.consume_from_kafka(handle_signals).await,
            Backend::Fake(messages) => self.consume_fake(messages).await,
            Backend::Detached => Err(Error::Consumer {
                message: "A detached consumer can not consume messages.".into(),
                code: None,
            }),
        }
    }

    /// Ask the consumer to stop. It stops after the message being handled.
    pub fn stop_consuming(&self) {
        self.inner.stop_requested.store(true, Ordering::SeqCst);
        self.inner.stop_notify.notify_waiters();
    }

    /// Cancel a stop requested with [`Consumer::stop_consuming`].
    pub fn cancel_stop_consume(&self) {
        self.inner.stop_requested.store(false, Ordering::SeqCst);
    }

    fn stop_requested(&self) -> bool {
        self.inner.stop_requested.load(Ordering::SeqCst)
    }

    /// The number of messages consumed by this consumer.
    pub fn consumed_messages_count(&self) -> u64 {
        self.inner.counter.messages_counted()
    }

    /// Commit offsets synchronously. Use with [`ConsumerBuilder::with_manual_commit`].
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

    /// Commit offsets asynchronously.
    pub async fn commit_async(&self, offsets: impl Into<CommitOffsets>) -> Result<()> {
        self.commit_with(offsets.into(), true).await
    }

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

        let result = if asynchronously {
            state.committer.commit_async(&offsets).await
        } else {
            state.committer.commit(&offsets).await
        };

        match result {
            Err(error) if !error.has_code(RDKafkaErrorCode::NoOffset) => {
                self.services()
                    .logger
                    .error(offsets.message(), Some(&error), "COMMIT_ERROR");
                Err(error)
            }
            _ => Ok(()),
        }
    }

    /// The partitions currently assigned to this consumer.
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

    async fn consume_fake(&self, messages: &[ConsumerMessage]) -> Result<()> {
        for message in messages {
            if self.inner.counter.max_messages_limit_reached() || self.stop_requested() {
                break;
            }

            crate::events::dispatch(StartedConsumingMessage {
                message: message.clone(),
            })
            .await;
            self.run_pipeline(message.clone()).await.map_err(Error::Handler)?;
            self.inner.counter.add();
            crate::events::dispatch(MessageConsumed {
                message: message.clone(),
            })
            .await;
        }

        self.run_stop_consuming_callback();

        Ok(())
    }

    async fn consume_from_kafka(&self, handle_signals: bool) -> Result<()> {
        self.cancel_stop_consume();

        let services = self.services();
        let config = &self.inner.config;
        let stop_timer = match config.max_time {
            0 => Timer::infinite(),
            seconds => Timer::start(Duration::from_secs(seconds)),
        };

        self.inner.last_restart.set(self.last_restart(&services).await);
        let mut restart_timer = Timer::start(config.restart_interval);

        let _signals = SignalListener::start(self, handle_signals);

        let consumer: KafkaConsumer = client_config(&config.consumer_options())
            .create_with_context(KafkaContext::new(self.inner.callbacks.clone()))?;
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

        let committer = self
            .inner
            .committer_factory
            .make(consumer.clone(), config, self.inner.counter.clone());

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
            let retryable = Retryable::new(&NativeSleeper, 6, Some(TIMEOUT_ERRORS));

            loop {
                for callback in &self.inner.hooks.before {
                    callback(self);
                }

                retryable.retry(|| self.do_consume(&services, &state)).await?;

                for callback in &self.inner.hooks.after {
                    callback(self);
                }

                if restart_timer.is_timed_out() {
                    restart_timer = Timer::start(config.restart_interval);

                    if self.inner.last_restart.get() != self.last_restart(&services).await {
                        self.stop_consuming();
                    }
                }

                if self.inner.counter.max_messages_limit_reached() || stop_timer.is_timed_out() || self.stop_requested()
                {
                    break;
                }
            }

            Ok(())
        }
        .await;

        // Dropping the consumer closes it, committing the stored offsets and leaving the group.
        self.set_state(None);
        drop(state);

        result?;

        self.run_stop_consuming_callback();

        Ok(())
    }

    /// Run the middlewares and the handler, in a fresh application context when the consumer
    /// was given an application.
    async fn run_pipeline(&self, message: ConsumerMessage) -> std::result::Result<(), HandlerError> {
        match &self.inner.application {
            Some(application) => {
                application
                    .scope(async || self.inner.pipeline.handle(message, self.clone()).await)
                    .await
            }
            None => self.inner.pipeline.handle(message, self.clone()).await,
        }
    }

    fn run_stop_consuming_callback(&self) {
        if let Some(callback) = &self.inner.hooks.on_stop {
            callback();
        }
    }

    async fn last_restart(&self, services: &Services) -> i64 {
        match services.restart.last_restart().await {
            Ok(time) => time,
            Err(error) => {
                tracing::warn!(target: "laravel_kafka", %error, "Unable to read the consumer restart signal");
                self.inner.last_restart.get()
            }
        }
    }

    async fn do_consume(&self, services: &Services, state: &RunState) -> Result<()> {
        let notified = self.inner.stop_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        if self.stop_requested() {
            return Ok(());
        }

        let timeout = Duration::from_millis(self.inner.config.timeout_ms);

        let received: std::result::Result<OwnedMessage, KafkaError> = tokio::select! {
            result = tokio::time::timeout(timeout, state.consumer.recv()) => match result {
                Ok(Ok(message)) => Ok(message.detach()),
                Ok(Err(error)) => Err(error),
                Err(_) => Err(KafkaError::MessageConsumption(RDKafkaErrorCode::OperationTimedOut)),
            },
            _ = &mut notified => return Ok(()),
        };

        match received {
            Ok(message) => {
                self.inner.counter.add();
                self.execute_message(services, state, &message).await
            }
            Err(error) => self.handle_consumer_error(services, state, error),
        }
    }

    fn handle_consumer_error(&self, services: &Services, state: &RunState, error: KafkaError) -> Result<()> {
        let code = match &error {
            KafkaError::PartitionEOF(_) => Some(RDKafkaErrorCode::PartitionEOF),
            error => error.rdkafka_error_code(),
        };

        if self.inner.config.stop_after_last_message {
            let should_stop = match code {
                Some(RDKafkaErrorCode::PartitionEOF) => all_assigned_partitions_reached_eof(&state.consumer),
                // Joining a consumer group may take longer than the consumer timeout, so a timeout
                // before partitions are assigned does not mean there are no messages left.
                Some(RDKafkaErrorCode::OperationTimedOut) => has_assigned_partitions(&state.consumer),
                _ => false,
            };

            if should_stop {
                self.stop_consuming();
            }
        }

        if code
            .map(|code| IGNORABLE_CONSUMER_ERRORS.contains(&code))
            .unwrap_or(false)
        {
            return Ok(());
        }

        services.logger.error(None, Some(&error), "CONSUMER");

        Err(Error::Consumer {
            message: error.to_string(),
            code,
        })
    }

    async fn execute_message(&self, services: &Services, state: &RunState, kafka_message: &OwnedMessage) -> Result<()> {
        let config = &self.inner.config;
        let message = ConsumerMessage::from_kafka(kafka_message, &services.config.message_id_key);

        // Listeners are told that a message was received, before it is deserialized and handled.
        crate::events::dispatch(StartedConsumingMessage {
            message: message.clone(),
        })
        .await;

        let outcome = self.handle_message(services, message.clone()).await;

        let success = match outcome {
            Ok(()) => true,
            Err(error) => {
                services.logger.error(Some(&message), Some(&error), "ERROR");

                let success = self.handle_failure(services, state, &message, &error).await?;

                // Without a dead letter queue, the offset of the failed message is left uncommitted,
                // so it is consumed again once a consumer resumes from this partition. Dropping the
                // consumer commits the offsets stored so far and leaves the group right away.
                if !success && config.should_stop_on_failure(&error) {
                    return Err(Error::StoppedOnFailure {
                        topic: message.topic_name().to_owned(),
                        partition: message.partition(),
                        offset: message.offset(),
                        source: error,
                    });
                }

                success
            }
        };

        if success && config.should_store_offsets_after_processing() {
            match state
                .consumer
                .store_offset(message.topic_name(), message.partition(), message.offset())
            {
                // The partition was revoked while the message was processed. Its new owner
                // resumes from the last committed offset, so there is nothing to store.
                Err(error) if error.rdkafka_error_code() == Some(RDKafkaErrorCode::State) => {}
                Err(error) => return Err(error.into()),
                Ok(()) => {}
            }
        }

        if config.is_auto_commit()
            && let Err(error) = state.committer.commit_message(&message, success).await
            && !error.has_code(RDKafkaErrorCode::NoOffset)
        {
            services.logger.error(Some(&message), Some(&error), "AUTO_COMMIT");
            return Err(error);
        }

        Ok(())
    }

    /// Deserialize and handle the message, retrying the handler when it fails and retries are
    /// configured. Retries stop early when the consumer is asked to stop, or when the error
    /// does not match the retry condition.
    async fn handle_message(
        &self,
        services: &Services,
        message: ConsumerMessage,
    ) -> std::result::Result<(), HandlerError> {
        let config = &self.inner.config;
        let message = self.inner.deserializer.deserialize(message).await?;
        let attempts = config.failed_message_retries() + 1;
        let mut attempt = 1;

        loop {
            match self.run_pipeline(message.clone()).await {
                Ok(()) => break,
                Err(error) => {
                    if attempt >= attempts || self.stop_requested() || !config.should_retry_failed_message(&error) {
                        return Err(error);
                    }

                    services.logger.error(Some(&message), Some(&error), "RETRY");

                    if !config.failed_message_retry_backoff().is_zero() {
                        tokio::time::sleep(config.failed_message_retry_backoff()).await;
                    }

                    attempt += 1;
                }
            }
        }

        crate::events::dispatch(MessageConsumed { message }).await;

        Ok(())
    }

    /// Give the handler a chance to handle the failure, and send the message to the dead
    /// letter queue when it fails again. Returns whether the message was handled.
    async fn handle_failure(
        &self,
        services: &Services,
        state: &RunState,
        message: &ConsumerMessage,
        error: &HandlerError,
    ) -> Result<bool> {
        let handler = &self.inner.pipeline.handler;

        let failure = match handler.failed(message, error).await {
            Ok(()) => return Ok(true),
            Err(failure) => failure,
        };

        if !failure.same_as(error) {
            services
                .logger
                .error(Some(message), Some(&failure), "HANDLER_EXCEPTION");
        }

        let (Some(dlq), Some(producer)) = (self.inner.config.dlq(), state.producer.as_ref()) else {
            return Ok(false);
        };

        let key = handler.producer_key(message);
        let headers = dlq_headers(message, &failure);

        let mut record: FutureRecord<'_, [u8], [u8]> = FutureRecord::to(dlq).headers(owned_headers(&headers));

        if let Some(payload) = message.payload() {
            record = record.payload(payload);
        }

        if let Some(key) = key.as_deref() {
            record = record.key(key);
        }

        producer
            .send(record, Duration::from_secs(12))
            .await
            .map_err(|(error, _)| Error::Kafka(error))?;

        crate::events::dispatch(MessageSentToDlq {
            payload: message.payload().map(<[u8]>::to_vec),
            key,
            headers: message.headers().clone(),
            error: Some(failure),
            message_identifier: message
                .message_identifier(&services.config.message_id_key)
                .ok()
                .map(str::to_owned),
        })
        .await;

        state.committer.commit_dlq(message).await?;

        Ok(true)
    }
}

fn dlq_headers(message: &ConsumerMessage, error: &HandlerError) -> Headers {
    let mut headers = message.headers().clone();
    headers.insert("kafka_throwable_message".into(), error.message());
    headers.insert("kafka_throwable_code".into(), error.code().to_string());
    headers.insert("kafka_throwable_class_name".into(), error.type_name().to_owned());

    for (key, value) in error.context() {
        headers.insert(key.clone(), value.clone());
    }

    headers
}

fn has_assigned_partitions(consumer: &KafkaConsumer) -> bool {
    consumer.assignment().map(|tpl| tpl.count() > 0).unwrap_or(false)
}

/// Whether every assigned partition was read up to its high watermark.
///
/// librdkafka reports the end of a partition with its number only, so the position of every
/// assigned partition is compared with the high watermark cached by the consumer.
fn all_assigned_partitions_reached_eof(consumer: &KafkaConsumer) -> bool {
    let Ok(positions) = consumer.position() else {
        return false;
    };

    let elements = positions.elements();

    if elements.is_empty() {
        return false;
    }

    elements.iter().all(|element| {
        let rdkafka::Offset::Offset(position) = element.offset() else {
            return false;
        };

        cached_high_watermark(consumer, element.topic(), element.partition())
            .map(|high| position >= high)
            .unwrap_or(false)
    })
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
            consumer.stop_consuming();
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
