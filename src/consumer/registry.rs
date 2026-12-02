//! The named consumers of an application, which the `kafka:consume` command runs.

use std::marker::PhantomData;
use std::sync::Arc;

use indexmap::IndexMap;

use crate::consumer::handler::{FnHandler, Handler, HandlerFn, QueueOptions};
use crate::consumer::{Backoff, ConsumerBuilder};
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
///     .dlq()
///     .retries(3)
///     .backoff([1.seconds(), 5.seconds()])
///     .configure(|builder| builder.with_manual_commit());
/// ```
#[derive(Clone, Default)]
pub struct ConsumerOptions {
    pub(crate) topics: Vec<String>,
    pub(crate) connection: Option<String>,
    pub(crate) group: Option<String>,
    pub(crate) dlq: Option<Dlq>,
    pub(crate) retries: u32,
    pub(crate) backoff: Backoff,
    pub(crate) skip_failed_messages: bool,
    pub(crate) queued: Option<QueueOptions>,
    pub(crate) configure: Option<ConfigureConsumer>,
}

impl std::fmt::Debug for ConsumerOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConsumerOptions")
            .field("topics", &self.topics)
            .field("connection", &self.connection)
            .field("group", &self.group)
            .field("dlq", &self.dlq)
            .field("retries", &self.retries)
            .field("backoff", &self.backoff)
            .field("skip_failed_messages", &self.skip_failed_messages)
            .field("queued", &self.queued)
            .field("configure", &self.configure.is_some())
            .finish()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Dlq {
    /// The first subscribed topic with a `-dlq` suffix.
    Default,
    Topic(String),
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

    /// Send failed messages to the dead letter queue named after the first topic, with a
    /// `-dlq` suffix.
    pub fn dlq(mut self) -> Self {
        self.dlq = Some(Dlq::Default);
        self
    }

    /// Send failed messages to the given dead letter queue topic.
    pub fn dlq_topic(mut self, topic: impl Into<String>) -> Self {
        self.dlq = Some(Dlq::Topic(topic.into()));
        self
    }

    /// Retry a failed message up to `times` times before it is handled as failed.
    pub fn retries(mut self, times: u32) -> Self {
        self.retries = times;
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
        self.skip_failed_messages = true;
        self
    }

    /// Handle each message on the application's queue instead of in the consumer, like a
    /// queued listener. The consumer pushes a [`HandleMessage`](crate::queue::HandleMessage)
    /// job, and a queue worker runs the handler, with the consumer's retries and backoff.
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

        builder = match &self.dlq {
            Some(Dlq::Default) => builder.with_dlq(),
            Some(Dlq::Topic(topic)) => builder.with_dlq_topic(topic.clone()),
            None => builder,
        };

        if self.retries > 0 {
            builder = builder.retry_failed_messages(self.retries, self.backoff.clone());
        }

        if self.skip_failed_messages {
            builder = builder.skip_failed_messages();
        }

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
            .using_shared_handler(self.runner());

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
