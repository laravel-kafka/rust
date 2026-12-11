//! The named consumers of an application, which the `kafka:consume` command runs.

use std::marker::PhantomData;
use std::sync::Arc;

use indexmap::IndexMap;

use crate::consumer::config::SkipFailedMessages;
use crate::consumer::handler::{FnHandler, Handler, HandlerFn, QueueOptions};
use crate::consumer::{Backoff, ConsumerBuilder};
use crate::error::HandlerError;
use crate::factory::Factory;
use crate::queue::PushToQueue;

/// A callback that configures a consumer builder, for everything the options don't cover.
pub type ConfigureConsumer = Arc<dyn Fn(ConsumerBuilder) -> ConsumerBuilder + Send + Sync>;

/// The settings a named consumer declares, the equivalent of the methods of a v3 consumer class.
///
/// `#[consumer(..)]` builds them from its options, and [`ConsumerOptions::configure`] gives
/// access to the consumer builder for everything else.
///
/// ```
/// use laravel::time::ToSpan;
/// use laravel_kafka::ConsumerOptions;
///
/// let options = ConsumerOptions::new()
///     .topics(["orders"])
///     .group("orders")
///     .dlq_topic("orders-dlq")
///     .tries(4)
///     .backoff([1.seconds(), 5.seconds()])
///     .configure(|builder| builder.with_auto_commit(false));
/// ```
#[derive(Clone)]
pub struct ConsumerOptions {
    pub(crate) topics: Vec<String>,
    pub(crate) connection: Option<String>,
    pub(crate) group: Option<String>,
    pub(crate) dlq: Option<String>,
    pub(crate) tries: u32,
    pub(crate) backoff: Backoff,
    pub(crate) skip_failed_messages: SkipFailedMessages,
    pub(crate) queued: Option<QueueOptions>,
    pub(crate) configure: Option<ConfigureConsumer>,
}

impl Default for ConsumerOptions {
    fn default() -> Self {
        Self {
            topics: Vec::new(),
            connection: None,
            group: None,
            dlq: None,
            tries: 1,
            backoff: Backoff::none(),
            skip_failed_messages: SkipFailedMessages::Never,
            queued: None,
            configure: None,
        }
    }
}

impl std::fmt::Debug for ConsumerOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConsumerOptions")
            .field("topics", &self.topics)
            .field("connection", &self.connection)
            .field("group", &self.group)
            .field("dlq", &self.dlq)
            .field("tries", &self.tries)
            .field("backoff", &self.backoff)
            .field("skip_failed_messages", &self.skip_failed_messages)
            .field("queued", &self.queued)
            .field("configure", &self.configure.is_some())
            .finish()
    }
}

impl ConsumerOptions {
    pub fn new() -> Self {
        Self::default()
    }

    /// The topics to subscribe to.
    pub fn topics<I, S>(mut self, topics: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.topics = topics.into_iter().map(Into::into).collect();
        self
    }

    /// The Kafka connection to consume from, instead of the default connection.
    pub fn connection(mut self, connection: impl Into<String>) -> Self {
        self.connection = Some(connection.into());
        self
    }

    /// The consumer group, instead of the group of the connection.
    pub fn group(mut self, group: impl Into<String>) -> Self {
        self.group = Some(group.into());
        self
    }

    /// Send failed messages to the given dead letter queue topic, once all their tries fail.
    ///
    /// The topic can't be blank: building the consumer returns
    /// [`Error::InvalidArgument`](crate::Error::InvalidArgument) for an empty topic, or one made
    /// of whitespace. To name the dead letter queue after the first topic, followed by `-dlq`,
    /// call [`ConsumerBuilder::with_dlq`] from [`configure`](Self::configure) instead.
    pub fn dlq_topic(mut self, topic: impl Into<String>) -> Self {
        self.dlq = Some(topic.into());
        self
    }

    /// How many times a message may be handled before it is handled as failed, including the
    /// first attempt, like the tries of a queued job. Defaults to 1, which doesn't retry failed
    /// messages. The attempt number is available through [`ConsumerMessage::attempts`], so the
    /// last attempt is the one where it equals `tries`.
    ///
    /// Unlike a job, it must be at least 1, as a message retried forever would block its
    /// partition: building the consumer returns
    /// [`Error::InvalidArgument`](crate::Error::InvalidArgument) for 0.
    ///
    /// [`ConsumerMessage::attempts`]: crate::ConsumerMessage::attempts
    pub fn tries(mut self, tries: u32) -> Self {
        self.tries = tries;
        self
    }

    /// How long to wait before each retry of a failed message, such as `1.seconds()`, or a list
    /// with one duration per retry, such as `[1.seconds(), 5.seconds()]`, whose last duration
    /// repeats.
    pub fn backoff(mut self, backoff: impl Into<Backoff>) -> Self {
        self.backoff = backoff.into();
        self
    }

    /// Skip failed messages when there is no dead letter queue, instead of stopping the consumer.
    pub fn skip_failed_messages(mut self) -> Self {
        self.skip_failed_messages = SkipFailedMessages::Always;
        self
    }

    /// Skip the failed messages whose error matches the predicate when there is no dead letter
    /// queue. Other failed messages stop the consumer. The predicate is called once per failed
    /// message, after its last try, and not when the message goes to a dead letter queue.
    ///
    /// The `should_skip_failed_message` function of a consumer struct is passed here.
    pub fn skip_failed_messages_when<F>(mut self, predicate: F) -> Self
    where
        F: Fn(&HandlerError) -> bool + Send + Sync + 'static,
    {
        self.skip_failed_messages = SkipFailedMessages::When(Arc::new(predicate));
        self
    }

    /// Handle each message on the application's queue instead of in the consumer, like a
    /// queued listener. The consumer pushes a [`HandleMessage`](crate::queue::HandleMessage)
    /// job, and a queue worker runs the handler, with the consumer's tries and backoff.
    pub fn queued(mut self) -> Self {
        self.queued.get_or_insert_with(QueueOptions::new);
        self
    }

    /// Push the queued messages to the given queue connection, such as `redis`.
    pub fn queue_connection(mut self, connection: impl Into<String>) -> Self {
        let queued = self.queued.take().unwrap_or_default();
        self.queued = Some(queued.on_connection(connection));
        self
    }

    /// Push the queued messages to the given queue, such as `kafka`.
    pub fn queue(mut self, queue: impl Into<String>) -> Self {
        let queued = self.queued.take().unwrap_or_default();
        self.queued = Some(queued.on_queue(queue));
        self
    }

    /// Configure the consumer builder, for everything the other options don't cover, such as
    /// middlewares, manual commits or callbacks. It runs after the other options are applied.
    pub fn configure<F>(mut self, configure: F) -> Self
    where
        F: Fn(ConsumerBuilder) -> ConsumerBuilder + Send + Sync + 'static,
    {
        self.configure = Some(Arc::new(configure));
        self
    }

    /// Whether the consumer handles its messages on the queue.
    pub fn is_queued(&self) -> bool {
        self.queued.is_some()
    }

    /// The topics the consumer subscribes to.
    pub fn subscribed_topics(&self) -> &[String] {
        &self.topics
    }

    /// The connection the consumer declares, if any.
    pub fn connection_name(&self) -> Option<&str> {
        self.connection.as_deref()
    }

    /// The consumer group the consumer declares, if any.
    pub fn consumer_group(&self) -> Option<&str> {
        self.group.as_deref()
    }

    /// Whether the consumer declares a `configure` callback.
    pub fn is_configured(&self) -> bool {
        self.configure.is_some()
    }

    /// Apply the options to a consumer builder.
    pub fn apply(&self, mut builder: ConsumerBuilder) -> ConsumerBuilder {
        if let Some(group) = &self.group {
            builder = builder.with_group_id(group.clone());
        }

        if let Some(topic) = &self.dlq {
            builder = builder.with_dlq_topic(topic.clone());
        }

        match self.tries {
            0 => {
                builder = builder.invalid_argument(
                    "The consumer must try each message at least once, [0] given. Messages can't be retried \
                     forever, as they block their partition."
                        .into(),
                );
            }
            1 => {}
            tries => builder = builder.retry_failed_messages(tries - 1, self.backoff.clone()),
        }

        builder = match &self.skip_failed_messages {
            SkipFailedMessages::Never => builder,
            SkipFailedMessages::Always => builder.skip_failed_messages(),
            SkipFailedMessages::When(predicate) => {
                let predicate = predicate.clone();
                builder.skip_failed_messages_when(move |error| predicate(error))
            }
        };

        match &self.configure {
            Some(configure) => configure(builder),
            None => builder,
        }
    }
}

/// A consumer registered under a name.
#[derive(Clone)]
pub struct RegisteredConsumer {
    name: String,
    path: String,
    handler: Arc<dyn Handler>,
    options: ConsumerOptions,
}

impl RegisteredConsumer {
    /// The name `kafka:consume <name>` runs it with.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The path of the function or type that handles the messages.
    pub fn path(&self) -> &str {
        &self.path
    }

    /// The handler of the messages.
    pub fn handler(&self) -> Arc<dyn Handler> {
        self.handler.clone()
    }

    /// The handler the consumer runs: the handler itself, or one that pushes each message to
    /// the queue when the consumer is [queued](ConsumerOptions::queued).
    pub fn runner(&self) -> Arc<dyn Handler> {
        match &self.options.queued {
            Some(queue) => Arc::new(PushToQueue {
                consumer: self.name.clone(),
                queue: queue.clone(),
            }),
            None => self.handler.clone(),
        }
    }

    pub fn options(&self) -> &ConsumerOptions {
        &self.options
    }

    /// Build this consumer with the given factory: its connection, topics, group, handler,
    /// failure handling and `configure` callback, after the factory's global middlewares and
    /// consumer configuration callbacks.
    #[track_caller]
    pub fn to_builder(&self, factory: &Factory) -> ConsumerBuilder {
        let connection = match &self.options.connection {
            Some(name) => factory.connection(name),
            None => factory.default_connection(),
        };

        let builder = connection
            .consumer(self.options.topics.clone())
            .with_name(self.name.clone())
            .with_shared_handler(self.runner());

        self.options.apply(builder)
    }
}

/// The named consumers available to the `kafka:consume` command and [`crate::consumer_for`].
///
/// [`KafkaServiceProvider`](crate::KafkaServiceProvider) discovers the `#[consumer]`
/// functions of the application's `app` crate, and binds the registry in the container.
#[derive(Clone, Default)]
pub struct ConsumerRegistry {
    consumers: IndexMap<String, RegisteredConsumer>,
    conflicts: Vec<String>,
    discovered: Vec<String>,
}

impl ConsumerRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a handler function under a name. See [`HandlerFn`].
    pub fn add<Args: 'static>(
        &mut self,
        name: impl Into<String>,
        handler: impl HandlerFn<Args>,
        options: ConsumerOptions,
    ) -> &mut Self {
        let path = std::any::type_name_of_val(&handler).to_owned();

        self.insert(name.into(), path, Arc::new(FnHandler(handler, PhantomData)), options)
    }

    /// Register a [`Handler`] under a name.
    pub fn add_handler<H: Handler>(
        &mut self,
        name: impl Into<String>,
        handler: H,
        options: ConsumerOptions,
    ) -> &mut Self {
        let path = std::any::type_name::<H>().to_owned();

        self.insert(name.into(), path, Arc::new(handler), options)
    }

    fn insert(&mut self, name: String, path: String, handler: Arc<dyn Handler>, options: ConsumerOptions) -> &mut Self {
        if let Some(existing) = self.consumers.get(&name)
            && existing.path != path
        {
            self.conflicts.push(format!(
                "the Kafka consumer `{name}` is registered by both `{}` and `{path}`",
                existing.path
            ));
        }

        self.consumers.insert(
            name.clone(),
            RegisteredConsumer {
                name,
                path,
                handler,
                options,
            },
        );

        self
    }

    /// Register every `#[consumer]` of the named crate, such as `env!("CARGO_CRATE_NAME")`.
    pub fn discover(&mut self, crate_name: &str) -> &mut Self {
        if self.discovered.iter().any(|discovered| discovered == crate_name) {
            return self;
        }

        self.discovered.push(crate_name.to_owned());

        let mut registrations: Vec<_> = inventory::iter::<__ConsumerRegistration>
            .into_iter()
            .filter(|registration| registration.crate_name == crate_name)
            .collect();
        registrations.sort_unstable_by_key(|registration| (registration.path)());

        for registration in registrations {
            (registration.register)(self);
        }

        self
    }

    /// The consumer registered as `name`.
    pub fn get(&self, name: &str) -> Option<&RegisteredConsumer> {
        self.consumers.get(name)
    }

    /// The registered consumers, in registration order.
    pub fn consumers(&self) -> impl Iterator<Item = &RegisteredConsumer> {
        self.consumers.values()
    }

    /// The names registered by two different handlers, which stop the application from booting.
    pub(crate) fn conflicts(&self) -> &[String] {
        &self.conflicts
    }
}

/// A consumer that `#[consumer]` registers for discovery.
#[doc(hidden)]
pub struct __ConsumerRegistration {
    pub crate_name: &'static str,
    pub path: fn() -> &'static str,
    pub register: fn(&mut ConsumerRegistry),
}

inventory::collect!(__ConsumerRegistration);
