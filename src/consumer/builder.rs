use std::future::Future;
use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Duration;

use crate::config::{RebalanceStrategy, Sasl};
use crate::connection::Connection;
use crate::consumer::committer::CommitterFactory;
use crate::consumer::config::{ConsumerConfig, StopOnFailure};
use crate::consumer::handler::{
    ClosureMiddleware, FnHandler, Handler, HandlerFn, Middleware, Next, NoopHandler, Pipeline,
};
use crate::consumer::{Backend, Consumer, ConsumerHooks};
use crate::context::{ConfigCallbacks, config_callbacks};
use crate::error::{Error, HandlerError, HandlerResult, Result};
use crate::factory::Services;
use crate::message::{ConsumerMessage, TopicPartition};
use crate::serializers::MessageDeserializer;
use crate::support::Conditionable;
use crate::testing::KafkaFake;

/// Builds a consumer. Create one with [`crate::consumer()`].
///
/// ```no_run
/// use laravel_kafka::{self as kafka, ConsumerMessage, Consumer};
///
/// # async fn run() -> laravel_kafka::Result<()> {
/// let consumer = kafka::consumer(["orders"])
///     .with_consumer_group_id("orders-group")
///     .with_auto_commit(true)
///     .with_handler(async |message: ConsumerMessage| {
///         println!("{}", message.body());
///     })
///     .build()?;
///
/// consumer.consume().await?;
/// # Ok(())
/// # }
/// ```
pub struct ConsumerBuilder {
    services: Arc<Services>,
    config: ConsumerConfig,
    handler: Arc<dyn Handler>,
    middlewares: Vec<Arc<dyn Middleware>>,
    deserializer: Arc<dyn MessageDeserializer>,
    committer_factory: Option<Arc<dyn CommitterFactory>>,
    hooks: ConsumerHooks,
    pub(crate) callbacks: ConfigCallbacks,
    handle_signals: bool,
    application: Option<laravel::Application>,
    fake: Option<KafkaFake>,
    error: Option<Error>,
}

config_callbacks!(ConsumerBuilder);

impl Conditionable for ConsumerBuilder {}

impl ConsumerBuilder {
    pub(crate) fn new<I, S>(connection: &Connection, topics: I, fake: Option<KafkaFake>) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let services = connection.services().clone();
        let config = ConsumerConfig::new(connection.name(), connection.config());
        let deserializer = connection
            .config()
            .consumer
            .deserializer
            .clone()
            .unwrap_or_else(|| services.deserializer.clone());

        // The librdkafka callbacks of the connection apply to its consumers too, except the
        // delivery reports, which only producers send.
        let mut callbacks = connection.callbacks();
        callbacks.delivery_report = None;

        Self {
            services,
            config,
            handler: Arc::new(NoopHandler),
            middlewares: Vec::new(),
            deserializer,
            committer_factory: None,
            hooks: ConsumerHooks::default(),
            callbacks,
            handle_signals: true,
            application: None,
            fake,
            error: None,
        }
        .subscribe(topics)
    }

    /// Subscribe to the given topics. Topics already subscribed are ignored.
    pub fn subscribe<I, S>(mut self, topics: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        for topic in topics {
            let topic = topic.into();

            if topic.is_empty() {
                self.error
                    .get_or_insert(Error::InvalidArgument("The topic name should not be empty.".into()));
                continue;
            }

            if !self.config.topics.contains(&topic) {
                self.config.topics.push(topic);
            }
        }

        self
    }

    /// Set the brokers to consume from.
    pub fn with_brokers(mut self, brokers: impl Into<String>) -> Self {
        self.config.brokers = brokers.into();
        self
    }

    /// Set the consumer group id.
    pub fn with_consumer_group_id(mut self, group_id: impl Into<String>) -> Self {
        self.config.group_id = Some(group_id.into());
        self
    }

    /// Consume without a consumer group. Only possible with assigned partitions.
    pub fn without_consumer_group(mut self) -> Self {
        self.config.group_id = None;
        self
    }

    /// Commit once every `size` messages.
    pub fn with_commit_batch_size(mut self, size: usize) -> Self {
        self.config.commit = size.max(1);
        self
    }

    /// Handle messages with an async function or closure.
    ///
    /// The handler takes the message, then any of the [`Consumer`], services from the
    /// container as `Inject<T>`, and config sections as `Section<T>`. See [`HandlerFn`].
    ///
    /// ```
    /// use laravel::container::Inject;
    /// use laravel_kafka::{self as kafka, Consumer, ConsumerMessage};
    ///
    /// pub struct Orders;
    ///
    /// async fn store_order(message: ConsumerMessage, orders: Inject<Orders>, consumer: Consumer) -> laravel::Result<()> {
    ///     if message.body()["stop"] == true {
    ///         consumer.stop_consuming();
    ///     }
    ///
    ///     Ok(())
    /// }
    ///
    /// let builder = kafka::consumer(["orders"]).with_handler(store_order);
    /// ```
    pub fn with_handler<Args: 'static>(mut self, handler: impl HandlerFn<Args>) -> Self {
        self.handler = Arc::new(FnHandler(handler, PhantomData));
        self
    }

    /// Handle messages with a type implementing [`Handler`].
    pub fn using_handler(mut self, handler: impl Handler) -> Self {
        self.handler = Arc::new(handler);
        self
    }

    /// Handle messages with a shared handler.
    pub fn using_shared_handler(mut self, handler: Arc<dyn Handler>) -> Self {
        self.handler = handler;
        self
    }

    /// Replace the deserializer of the factory.
    pub fn using_deserializer(mut self, deserializer: impl MessageDeserializer) -> Self {
        self.deserializer = Arc::new(deserializer);
        self
    }

    /// Use a shared deserializer.
    pub fn using_shared_deserializer(mut self, deserializer: Arc<dyn MessageDeserializer>) -> Self {
        self.deserializer = deserializer;
        self
    }

    /// Replace the default committer factory.
    pub fn using_committer_factory(mut self, factory: impl CommitterFactory) -> Self {
        self.committer_factory = Some(Arc::new(factory));
        self
    }

    /// Stop consuming after the given number of messages.
    pub fn with_max_messages(mut self, max_messages: i64) -> Self {
        self.config.max_messages = max_messages;
        self
    }

    /// Stop consuming after the given number of seconds. Zero consumes forever.
    pub fn with_max_time(mut self, seconds: u64) -> Self {
        self.config.max_time = seconds;
        self
    }

    /// The number of times a failed commit is retried.
    pub fn with_max_commit_retries(mut self, max_commit_retries: u32) -> Self {
        self.config.max_commit_retries = max_commit_retries;
        self
    }

    /// Send failed messages to a dead letter queue named after the first subscribed topic,
    /// with the `-dlq` suffix.
    pub fn with_dlq(mut self) -> Self {
        match self.config.topics.first() {
            Some(topic) => self.config.dlq = Some(format!("{topic}-dlq")),
            None => {
                self.error.get_or_insert(Error::DlqWithoutTopics);
            }
        }

        self
    }

    /// Send failed messages to the given dead letter queue.
    pub fn with_dlq_topic(mut self, topic: impl Into<String>) -> Self {
        if self.config.topics.is_empty() {
            self.error.get_or_insert(Error::DlqWithoutTopics);
        }

        self.config.dlq = Some(topic.into());
        self
    }

    /// Authenticate this consumer with SASL, using the given credentials instead of the ones of
    /// the connection. Unless the credentials set a security protocol, the encryption of the
    /// connection is kept: `SASL_SSL` when it uses `SSL` or `SASL_SSL`, and `SASL_PLAINTEXT`
    /// otherwise. To use another security protocol for a single consumer, set the
    /// `security.protocol` option with `with_option`.
    pub fn with_sasl(mut self, sasl: Sasl) -> Self {
        self.config.sasl = Some(sasl);
        self
    }

    /// Add a middleware closure.
    ///
    /// ```
    /// use laravel_kafka::{self as kafka, ConsumerMessage, Next};
    ///
    /// let builder = kafka::consumer(["orders"]).with_middleware(|message: ConsumerMessage, next: Next| async move {
    ///     println!("Before handling offset {}", message.offset());
    ///     next.run(message).await
    /// });
    /// ```
    pub fn with_middleware<F, Fut>(mut self, middleware: F) -> Self
    where
        F: Fn(ConsumerMessage, Next) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = HandlerResult> + Send + 'static,
    {
        self.middlewares.push(Arc::new(ClosureMiddleware(middleware)));
        self
    }

    /// Add a middleware implementing [`Middleware`].
    pub fn using_middleware(mut self, middleware: impl Middleware) -> Self {
        self.middlewares.push(Arc::new(middleware));
        self
    }

    /// Enable or disable auto commit.
    pub fn with_auto_commit(mut self, auto_commit: bool) -> Self {
        self.config.auto_commit = auto_commit;
        self
    }

    /// Disable auto commit. Commit messages with [`Consumer::commit`].
    pub fn with_manual_commit(self) -> Self {
        self.with_auto_commit(false)
    }

    /// Set the partition assignment strategy.
    pub fn with_rebalance_strategy(self, strategy: RebalanceStrategy) -> Self {
        self.with_option("partition.assignment.strategy", strategy.as_str())
    }

    /// Set librdkafka options.
    pub fn with_options<I, K, V>(mut self, options: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: ToString,
    {
        for (key, value) in options {
            self = self.with_option(key, value);
        }

        self
    }

    /// Set a librdkafka option.
    pub fn with_option(mut self, name: impl Into<String>, value: impl ToString) -> Self {
        self.config.custom_options.insert(name.into(), value.to_string());
        self
    }

    /// Stop consuming once every assigned partition is drained. Set the
    /// `enable.partition.eof` option to stop as soon as the end is reached. Without it, the
    /// consumer stops when no message is received within the consumer timeout.
    pub fn stop_after_last_message(mut self, stop_after_last_message: bool) -> Self {
        self.config.stop_after_last_message = stop_after_last_message;
        self
    }

    /// Stop consuming when a message fails. The offset of the failed message is not committed,
    /// so it is consumed again once a consumer resumes from its partition.
    pub fn stop_on_failure(mut self, stop_on_failure: bool) -> Self {
        self.config.stop_on_failure = if stop_on_failure {
            StopOnFailure::Always
        } else {
            StopOnFailure::Never
        };
        self
    }

    /// Stop consuming when a message fails with an error matching the predicate.
    pub fn stop_on_failure_when<F>(mut self, predicate: F) -> Self
    where
        F: Fn(&HandlerError) -> bool + Send + Sync + 'static,
    {
        self.config.stop_on_failure = StopOnFailure::When(Arc::new(predicate));
        self
    }

    /// Retry failed messages the given number of times, waiting `backoff_in_ms` between attempts.
    pub fn retry_failed_messages(mut self, times: u32, backoff_in_ms: u64) -> Self {
        self.config.failed_message_retries = times;
        self.config.failed_message_retry_backoff = Duration::from_millis(backoff_in_ms);
        self.config.failed_message_retry_when = None;
        self
    }

    /// Retry failed messages only when the error matches the predicate.
    pub fn retry_failed_messages_when<F>(mut self, times: u32, backoff_in_ms: u64, when: F) -> Self
    where
        F: Fn(&HandlerError) -> bool + Send + Sync + 'static,
    {
        self = self.retry_failed_messages(times, backoff_in_ms);
        self.config.failed_message_retry_when = Some(Arc::new(when));
        self
    }

    /// Run a callback before each consume attempt.
    pub fn before_consuming<F>(mut self, callback: F) -> Self
    where
        F: Fn(&Consumer) + Send + Sync + 'static,
    {
        self.hooks.before.push(Arc::new(callback));
        self
    }

    /// Run a callback after each consume attempt.
    pub fn after_consuming<F>(mut self, callback: F) -> Self
    where
        F: Fn(&Consumer) + Send + Sync + 'static,
    {
        self.hooks.after.push(Arc::new(callback));
        self
    }

    /// Consume from the given partitions instead of subscribing to topics.
    pub fn assign_partitions(mut self, partitions: impl IntoIterator<Item = TopicPartition>) -> Self {
        self.config.partition_assignment = partitions.into_iter().collect();
        self
    }

    /// Run a callback when the consumer stops consuming.
    pub fn on_stop_consuming<F>(mut self, callback: F) -> Self
    where
        F: Fn() + Send + Sync + 'static,
    {
        self.hooks.on_stop = Some(Arc::new(callback));
        self
    }

    /// Run a callback with the partitions assigned to the consumer after each rebalance.
    pub fn with_partition_assignment_callback<F>(mut self, callback: F) -> Self
    where
        F: Fn(&[TopicPartition]) + Send + Sync + 'static,
    {
        self.callbacks.partition_assignment = Some(Arc::new(callback));
        self
    }

    /// Choose the offsets of the partitions assigned to the consumer.
    ///
    /// ```
    /// use laravel_kafka::{self as kafka, Offset, TopicPartition};
    ///
    /// let builder = kafka::consumer(["orders"]).assign_partitions_with_offsets(|partitions: Vec<TopicPartition>| {
    ///     partitions.into_iter().map(|partition| partition.with_offset(Offset::Beginning)).collect()
    /// });
    /// ```
    pub fn assign_partitions_with_offsets<F>(mut self, provider: F) -> Self
    where
        F: Fn(Vec<TopicPartition>) -> Vec<TopicPartition> + Send + Sync + 'static,
    {
        self.callbacks.offset_provider = Some(Arc::new(provider));
        self
    }

    /// Do not stop consuming on SIGTERM, SIGINT and SIGQUIT.
    ///
    /// Inside a console command, stop the consumer with the console's signal traps instead:
    ///
    /// ```no_run
    /// use laravel::console::{Console, command};
    /// use laravel_kafka::{self as kafka, ConsumerMessage};
    ///
    /// async fn print_order(message: ConsumerMessage) {
    ///     println!("{}", message.body());
    /// }
    ///
    /// /// Consume the orders topic until stopped.
    /// #[command("orders:consume", long_running)]
    /// async fn consume_orders(console: &mut Console) -> laravel::Result<()> {
    ///     let shutdown = console.trap_shutdown()?;
    ///
    ///     kafka::consumer(["orders"])
    ///         .with_handler(print_order)
    ///         .without_signal_handling()
    ///         .build()?
    ///         .consume_until(async move { shutdown.wait().await })
    ///         .await?;
    ///
    ///     Ok(())
    /// }
    /// # fn main() {}
    /// ```
    pub fn without_signal_handling(mut self) -> Self {
        self.handle_signals = false;
        self
    }

    /// Handle each message in a fresh context of the application, as the framework's queue
    /// workers handle each job.
    ///
    /// Values memoized with [`laravel::once`] and values added to the context while handling
    /// a message are dropped once the message is handled, so they never leak to the next
    /// message. The `kafka:consume` command does this. Without it, messages are handled in
    /// the context that consumes them.
    pub fn with_application(mut self, application: &laravel::Application) -> Self {
        self.application = Some(application.clone());
        self
    }

    /// Build the consumer.
    pub fn build(self) -> Result<Consumer> {
        if let Some(error) = self.error {
            return Err(error);
        }

        let backend = match &self.fake {
            Some(fake) => Backend::Fake(fake.messages_to_consume()),
            None => Backend::Kafka,
        };

        Ok(Consumer::new(
            self.config,
            self.callbacks,
            Arc::new(Pipeline {
                handler: self.handler,
                middlewares: self.middlewares,
            }),
            self.deserializer,
            self.committer_factory,
            self.services,
            self.hooks,
            self.handle_signals,
            self.application,
            backend,
        ))
    }
}
