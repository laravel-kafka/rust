use std::sync::Arc;

use rdkafka::consumer::BaseConsumer;

use crate::config::{RebalanceStrategy, Sasl};
use crate::connection::Connection;
use crate::consumer::committer::CommitterFactory;
use crate::consumer::config::{Backoff, ConsumerConfig, SkipFailedMessages};
use crate::consumer::handler::{FailureCallback, Handler, HandlerFn, Middleware, NoopHandler, Pipeline};
use crate::consumer::{Backend, Consumer, ConsumerHooks};
use crate::context::{ConfigCallbacks, KafkaContext, RebalanceEvent};
use crate::error::{Error, HandlerError, Result};
use crate::factory::Services;
use crate::message::{ConsumerMessage, TopicPartition};
use crate::serializers::MessageDeserializer;
use crate::support::Conditionable;
use crate::testing::KafkaFake;

/// The dead letter queue of a consumer, resolved when it is built.
#[derive(Clone, Debug)]
enum Dlq {
    /// The first subscribed topic, or the topic of the first assigned partition, with `-dlq`.
    Default,
    Topic(String),
}

/// Builds a consumer. Create one with [`crate::consumer()`].
///
/// The order of the methods doesn't matter, as long as `build` is called last.
///
/// ```no_run
/// use laravel_kafka::{self as kafka, ConsumerMessage, Consumer};
///
/// # async fn run() -> laravel_kafka::Result<()> {
/// let consumer = kafka::consumer(["orders"])
///     .with_group_id("orders-group")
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
    connection: Connection,
    config: ConsumerConfig,
    handler: Arc<dyn Handler>,
    middlewares: Vec<Arc<dyn Middleware>>,
    on_failure: Vec<FailureCallback>,
    deserializer: Arc<dyn MessageDeserializer>,
    committer_factory: Option<Arc<dyn CommitterFactory>>,
    hooks: ConsumerHooks,
    callbacks: ConfigCallbacks,
    dlq: Option<Dlq>,
    handle_signals: bool,
    application: Option<laravel::Application>,
    fake: Option<KafkaFake>,
    error: Option<Error>,
}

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
        // The middlewares registered for every consumer run before the consumer's own.
        let middlewares = services.consumer_middleware.clone();

        Self {
            services,
            connection: connection.clone(),
            config,
            handler: Arc::new(NoopHandler),
            middlewares,
            on_failure: Vec::new(),
            deserializer,
            committer_factory: None,
            hooks: ConsumerHooks::default(),
            callbacks,
            dlq: None,
            handle_signals: true,
            application: None,
            fake,
            error: None,
        }
        .subscribe(topics)
    }

    /// Set the name of the consumer, which identifies it in events and when restarting it with
    /// `kafka:restart`. Consumers without a name are named after their topics.
    pub fn with_name(mut self, name: impl Into<String>) -> Self {
        self.config.name = Some(name.into());
        self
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

    /// Consume from the given brokers, instead of the brokers of the connection.
    pub fn with_brokers(mut self, brokers: impl Into<String>) -> Self {
        self.config.brokers = brokers.into();
        self
    }

    /// Set the consumer group, instead of the group of the connection.
    pub fn with_group_id(mut self, group_id: impl Into<String>) -> Self {
        self.config.group_id = Some(group_id.into());
        self
    }

    /// Consume without a consumer group. Only possible with assigned partitions.
    pub fn without_consumer_group(mut self) -> Self {
        self.config.group_id = None;
        self
    }

    /// Handle messages with an async function or closure, or a type implementing [`Handler`].
    ///
    /// A handler function takes the message, then any of the [`Consumer`], services from the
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
        self.handler = handler.into_handler();
        self
    }

    /// Handle messages with a shared handler.
    pub fn with_shared_handler(mut self, handler: Arc<dyn Handler>) -> Self {
        self.handler = handler;
        self
    }

    /// Replace the deserializer of the connection.
    pub fn with_deserializer(mut self, deserializer: impl MessageDeserializer) -> Self {
        self.deserializer = Arc::new(deserializer);
        self
    }

    /// Use a shared deserializer.
    pub fn with_shared_deserializer(mut self, deserializer: Arc<dyn MessageDeserializer>) -> Self {
        self.deserializer = deserializer;
        self
    }

    /// Replace the default committer factory, used by `commit` and `commit_async`.
    pub fn with_committer_factory(mut self, factory: impl CommitterFactory) -> Self {
        self.committer_factory = Some(Arc::new(factory));
        self
    }

    /// Stop consuming after handling the given number of messages. The messages are counted
    /// again each time [`Consumer::consume`] is called.
    ///
    /// The limit must be at least 1: [`ConsumerBuilder::build`] returns
    /// [`Error::InvalidArgument`] for 0.
    pub fn stop_after_messages(mut self, messages: u64) -> Self {
        if messages < 1 {
            self.error.get_or_insert(Error::InvalidArgument(format!(
                "The consumer can only stop after at least 1 message, [{messages}] given."
            )));
            return self;
        }

        self.config.max_messages = Some(messages);
        self
    }

    /// Stop consuming after the given number of seconds, counted from each call to
    /// [`Consumer::consume`].
    ///
    /// The limit must be at least 1: [`ConsumerBuilder::build`] returns
    /// [`Error::InvalidArgument`] for 0.
    pub fn stop_after_seconds(mut self, seconds: u64) -> Self {
        if seconds < 1 {
            self.error.get_or_insert(Error::InvalidArgument(format!(
                "The consumer can only stop after at least 1 second, [{seconds}] given."
            )));
            return self;
        }

        self.config.max_time = Some(seconds);
        self
    }

    /// Stop consuming once there are no messages left in the assigned partitions. Set the
    /// `enable.partition.eof` option to stop as soon as the end is reached. Without it, the
    /// consumer stops when no message is received within the consumer timeout.
    pub fn stop_when_empty(mut self) -> Self {
        self.config.stop_when_empty = true;
        self
    }

    /// Send failed messages to a dead letter queue named after the first subscribed topic, or
    /// the topic of the first assigned partition, with the `-dlq` suffix. It is named when the
    /// consumer is built, so it may be called before subscribing.
    pub fn with_dlq(mut self) -> Self {
        self.dlq = Some(Dlq::Default);
        self
    }

    /// Send failed messages to the given dead letter queue.
    ///
    /// The topic can't be blank: [`ConsumerBuilder::build`] returns [`Error::InvalidArgument`]
    /// for an empty topic, or one made of whitespace. Call [`with_dlq`](Self::with_dlq) to
    /// name the dead letter queue after the first subscribed topic instead.
    pub fn with_dlq_topic(mut self, topic: impl Into<String>) -> Self {
        let topic = topic.into();

        if topic.trim().is_empty() {
            self.error.get_or_insert(Error::InvalidArgument(
                "The dead letter queue topic can not be blank. Call with_dlq() to name it after the first consumed \
                 topic."
                    .into(),
            ));
            return self;
        }

        self.dlq = Some(Dlq::Topic(topic));
        self
    }

    /// Make [`ConsumerBuilder::build`] fail with [`Error::InvalidArgument`], unless an earlier
    /// argument already makes it fail.
    pub(crate) fn invalid_argument(mut self, message: String) -> Self {
        self.error.get_or_insert(Error::InvalidArgument(message));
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

    /// Add a middleware: a type implementing [`Middleware`], or an async closure taking the
    /// message and the [`Next`](crate::Next) step of the pipeline. Middlewares run in the order they are
    /// added, before the handler. Call it once for each middleware.
    ///
    /// ```
    /// use laravel_kafka::{self as kafka, ConsumerMessage, HandlerResult, Middleware, Next};
    ///
    /// struct LogMessages;
    ///
    /// #[laravel_kafka::async_trait]
    /// impl Middleware for LogMessages {
    ///     async fn handle(&self, message: ConsumerMessage, next: Next) -> HandlerResult {
    ///         println!("Consuming offset {}", message.offset());
    ///         next.run(message).await
    ///     }
    /// }
    ///
    /// let builder = kafka::consumer(["orders"])
    ///     .with_middleware(LogMessages)
    ///     .with_middleware(|message: ConsumerMessage, next: Next| async move {
    ///         println!("Before handling offset {}", message.offset());
    ///         next.run(message).await
    ///     });
    /// ```
    pub fn with_middleware(mut self, middleware: impl Middleware) -> Self {
        self.middlewares.push(Arc::new(middleware));
        self
    }

    /// Add a shared middleware.
    pub fn with_shared_middleware(mut self, middleware: Arc<dyn Middleware>) -> Self {
        self.middlewares.push(middleware);
        self
    }

    /// Enable or disable auto commit, overriding the `consumer.auto_commit` field of the
    /// connection. Without auto commit, the handler commits the messages with
    /// [`Consumer::commit`].
    pub fn with_auto_commit(mut self, auto_commit: bool) -> Self {
        self.config.auto_commit = auto_commit;
        self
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

    /// Skip the messages that fail when there is no dead letter queue, storing their offsets.
    /// By default, the consumer stops without storing the offset of the failed message, so it
    /// is consumed again once the consumer is restarted.
    pub fn skip_failed_messages(mut self) -> Self {
        self.config.skip_failed_messages = SkipFailedMessages::Always;
        self
    }

    /// Skip the failed messages whose error matches the predicate, when there is no dead letter
    /// queue. Other failed messages stop the consumer.
    pub fn skip_failed_messages_when<F>(mut self, predicate: F) -> Self
    where
        F: Fn(&HandlerError) -> bool + Send + Sync + 'static,
    {
        self.config.skip_failed_messages = SkipFailedMessages::When(Arc::new(predicate));
        self
    }

    /// Call the handler of a failed message again, up to the given number of times, before
    /// handling it as failed. The backoff is the time to wait before each retry: one duration,
    /// or a list with one duration per retry, whose last value is used for the remaining
    /// retries.
    ///
    /// ```
    /// use laravel::time::ToSpan;
    /// use laravel_kafka as kafka;
    ///
    /// let builder = kafka::consumer(["orders"]).retry_failed_messages(3, [1.seconds(), 5.seconds(), 10.seconds()]);
    /// ```
    pub fn retry_failed_messages(mut self, times: u32, backoff: impl Into<Backoff>) -> Self {
        self.config.failed_message_retries = times;
        self.config.failed_message_retry_backoff = backoff.into();
        self.config.failed_message_retry_when = None;
        self
    }

    /// Retry failed messages like [`retry_failed_messages`](Self::retry_failed_messages), only
    /// while the error of each failed attempt matches the predicate.
    pub fn retry_failed_messages_when<F>(mut self, times: u32, backoff: impl Into<Backoff>, when: F) -> Self
    where
        F: Fn(&HandlerError) -> bool + Send + Sync + 'static,
    {
        self = self.retry_failed_messages(times, backoff);
        self.config.failed_message_retry_when = Some(Arc::new(when));
        self
    }

    /// Run a callback before each iteration of the consume loop, whether it receives a message
    /// or not. A consumer connected to Kafka runs an iteration each time it waits for a message,
    /// up to the consumer timeout, and a faked consumer runs one for each message given to the
    /// fake.
    pub fn before_consuming<F>(mut self, callback: F) -> Self
    where
        F: Fn(&Consumer) + Send + Sync + 'static,
    {
        self.hooks.before.push(Arc::new(callback));
        self
    }

    /// Run a callback after each iteration of the consume loop, whether it received a message
    /// or not, see [`before_consuming`](Self::before_consuming). It doesn't run when the
    /// iteration stops the consumer with an error, such as a failed message without a dead
    /// letter queue.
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

    /// Run a callback when the consumer stops consuming normally, before it closes and leaves its
    /// consumer group.
    pub fn on_stop_consuming<F>(mut self, callback: F) -> Self
    where
        F: Fn() + Send + Sync + 'static,
    {
        self.hooks.on_stop = Some(Arc::new(callback));
        self
    }

    /// Run a callback when a message is handled as failed, once its retries are used, before
    /// it is sent to the dead letter queue, skipped, or stops the consumer. It can't change
    /// what happens to the message.
    pub fn on_message_failed<F>(mut self, callback: F) -> Self
    where
        F: Fn(&ConsumerMessage, &HandlerError) + Send + Sync + 'static,
    {
        self.on_failure.push(Arc::new(callback));
        self
    }

    /// Run a callback with the partitions assigned to the consumer, and the consumer, on every
    /// rebalance.
    pub fn on_partitions_assigned<F>(mut self, callback: F) -> Self
    where
        F: Fn(&[TopicPartition], &Consumer) + Send + Sync + 'static,
    {
        self.hooks.partitions_assigned = Some(Arc::new(callback));
        self
    }

    /// Run a callback with the partitions revoked from the consumer, and the consumer, on every
    /// rebalance. It runs before the partitions are removed from the assignment, so offsets
    /// can still be committed.
    pub fn on_partitions_revoked<F>(mut self, callback: F) -> Self
    where
        F: Fn(&[TopicPartition], &Consumer) + Send + Sync + 'static,
    {
        self.hooks.partitions_revoked = Some(Arc::new(callback));
        self
    }

    /// Choose the offsets the consumer starts reading the assigned partitions from, on every
    /// rebalance. The partitions are assigned with the returned offsets, then given to
    /// [`on_partitions_assigned`](Self::on_partitions_assigned).
    ///
    /// ```
    /// use laravel_kafka::{self as kafka, Offset, TopicPartition};
    ///
    /// let builder = kafka::consumer(["orders"]).resolve_offsets_using(|partitions: Vec<TopicPartition>| {
    ///     partitions.into_iter().map(|partition| partition.with_offset(Offset::Beginning)).collect()
    /// });
    /// ```
    pub fn resolve_offsets_using<F>(mut self, resolver: F) -> Self
    where
        F: Fn(Vec<TopicPartition>) -> Vec<TopicPartition> + Send + Sync + 'static,
    {
        self.callbacks.offset_resolver = Some(Arc::new(resolver));
        self
    }

    /// Set a callback for the errors reported by librdkafka.
    pub fn on_error<F>(mut self, callback: F) -> Self
    where
        F: Fn(&rdkafka::error::KafkaError, &str) + Send + Sync + 'static,
    {
        self.callbacks.error = Some(Arc::new(callback));
        self
    }

    /// Set a callback for the log messages of librdkafka, which replaces the default tracing logs.
    pub fn on_log<F>(mut self, callback: F) -> Self
    where
        F: Fn(rdkafka::config::RDKafkaLogLevel, &str, &str) + Send + Sync + 'static,
    {
        self.callbacks.log = Some(Arc::new(callback));
        self
    }

    /// Set a callback for the statistics emitted by librdkafka every `statistics.interval.ms`.
    pub fn on_statistics<F>(mut self, callback: F) -> Self
    where
        F: Fn(&rdkafka::Statistics) + Send + Sync + 'static,
    {
        self.callbacks.stats = Some(Arc::new(callback));
        self
    }

    /// Set a callback for consumer group rebalances, which replaces the default partition
    /// assignment: it receives the `rdkafka` consumer, and must assign or revoke the partitions
    /// itself. It can't be combined with
    /// [`on_partitions_assigned`](Self::on_partitions_assigned),
    /// [`on_partitions_revoked`](Self::on_partitions_revoked) or
    /// [`resolve_offsets_using`](Self::resolve_offsets_using).
    pub fn on_rebalance<F>(mut self, callback: F) -> Self
    where
        F: Fn(&BaseConsumer<KafkaContext>, &RebalanceEvent) + Send + Sync + 'static,
    {
        self.callbacks.rebalance = Some(Arc::new(callback));
        self
    }

    /// Set a callback for the result of offset commits.
    pub fn on_offset_commit<F>(mut self, callback: F) -> Self
    where
        F: Fn(&rdkafka::error::KafkaResult<()>, &[TopicPartition]) + Send + Sync + 'static,
    {
        self.callbacks.offset_commit = Some(Arc::new(callback));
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
    /// Values memoized with [`laravel::once`](fn@laravel::once) and values added to the context while handling
    /// a message are dropped once the message is handled, so they never leak to the next
    /// message. The `kafka:consume` command does this. Without it, messages are handled in
    /// the context that consumes them.
    pub fn with_application(mut self, application: &laravel::Application) -> Self {
        self.application = Some(application.clone());
        self
    }

    /// The dead letter queue topic: the given one, or the first subscribed topic, or the topic
    /// of the first assigned partition, with the `-dlq` suffix.
    fn resolve_dlq(&self) -> Result<Option<String>> {
        match &self.dlq {
            None => Ok(None),
            Some(Dlq::Topic(topic)) => Ok(Some(topic.clone())),
            Some(Dlq::Default) => self
                .config
                .topics
                .first()
                .map(String::as_str)
                .or_else(|| self.config.partition_assignment.first().map(TopicPartition::topic))
                .map(|topic| Some(format!("{topic}-dlq")))
                .ok_or(Error::DlqWithoutTopics),
        }
    }

    /// The consumer assigns partitions itself on every rebalance, calling the partition
    /// callbacks, unless a rebalance callback replaces the default assignment, so they can't be
    /// combined.
    fn check_callbacks(&self) -> Result<()> {
        let uses_partition_callbacks = self.hooks.partitions_assigned.is_some()
            || self.hooks.partitions_revoked.is_some()
            || self.callbacks.offset_resolver.is_some();

        if uses_partition_callbacks && self.callbacks.rebalance.is_some() {
            return Err(Error::InvalidArgument(
                "A rebalance callback can not be combined with on_partitions_assigned(), on_partitions_revoked() \
                 or resolve_offsets_using(), which rely on the default partition assignment."
                    .into(),
            ));
        }

        Ok(())
    }

    /// Build the consumer.
    pub fn build(mut self) -> Result<Consumer> {
        if let Some(error) = self.error.take() {
            return Err(error);
        }

        self.check_callbacks()?;
        self.config.dlq = self.resolve_dlq()?;

        let backend = match &self.fake {
            Some(fake) => Backend::Fake {
                messages: with_message_ids(fake.messages_to_consume(), &self.services.config.message_id_key),
                fake: fake.clone(),
            },
            None => Backend::Kafka,
        };

        Ok(Consumer::new(
            self.config,
            self.callbacks,
            Arc::new(Pipeline {
                handler: self.handler,
                middlewares: self.middlewares,
                on_failure: self.on_failure,
            }),
            self.deserializer,
            self.committer_factory,
            self.services,
            self.connection,
            self.hooks,
            self.handle_signals,
            self.application,
            backend,
        ))
    }
}

/// Like a real consumer, give each faked message without an id a new one, so handlers can
/// rely on it. The ids are given once, when the consumer is built, so a message keeps its id
/// across retries, the dead letter queue and repeated calls to `consume()`.
fn with_message_ids(messages: Vec<ConsumerMessage>, message_id_key: &str) -> Vec<ConsumerMessage> {
    messages
        .into_iter()
        .map(|message| match message.header(message_id_key) {
            Some(_) => message,
            None => message.with_header(message_id_key, uuid::Uuid::new_v4()),
        })
        .collect()
}
