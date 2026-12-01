//! The named consumers of an application, which the `kafka:consume` command runs.

use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Duration;

use indexmap::IndexMap;
use laravel::time::ExactDuration;

use crate::consumer::ConsumerBuilder;
use crate::consumer::handler::{FnHandler, Handler, HandlerFn, QueueOptions};
use crate::queue::PushToQueue;
use crate::serializers::MessageDeserializer;

/// The settings a named consumer declares, applied when it runs.
///
/// `#[consumer(..)]` builds them from its options. Each one can be replaced from the command
/// line of `kafka:consume`.
///
/// ```
/// use laravel::time::ToSpan;
/// use laravel_kafka::ConsumerOptions;
///
/// let options = ConsumerOptions::new()
///     .topics(["orders"])
///     .group_id("orders")
///     .dlq()
///     .retries(3)
///     .backoff(1.seconds());
/// ```
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ConsumerOptions {
    pub(crate) topics: Vec<String>,
    pub(crate) group_id: Option<String>,
    pub(crate) dlq: Option<Dlq>,
    pub(crate) commit: Option<usize>,
    pub(crate) retries: u32,
    pub(crate) backoff: Duration,
    pub(crate) stop_on_failure: bool,
    pub(crate) manual_commit: bool,
    pub(crate) queued: Option<QueueOptions>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Dlq {
    /// The topic of the consumed message with a `-dlq` suffix.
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

    /// The consumer group id.
    pub fn group_id(mut self, group_id: impl Into<String>) -> Self {
        self.group_id = Some(group_id.into());
        self
    }

    /// Send failed messages to the dead letter queue of their topic.
    pub fn dlq(mut self) -> Self {
        self.dlq = Some(Dlq::Default);
        self
    }

    /// Send failed messages to the given dead letter queue topic.
    pub fn dlq_topic(mut self, topic: impl Into<String>) -> Self {
        self.dlq = Some(Dlq::Topic(topic.into()));
        self
    }

    /// Commit offsets every `size` messages.
    pub fn commit(mut self, size: usize) -> Self {
        self.commit = Some(size);
        self
    }

    /// Retry a failed message up to `times` times before it fails.
    pub fn retries(mut self, times: u32) -> Self {
        self.retries = times;
        self
    }

    /// How long to wait before retrying a failed message, such as `1.seconds()`.
    pub fn backoff(mut self, backoff: impl Into<ExactDuration>) -> Self {
        self.backoff = backoff.into().into();
        self
    }

    /// Stop consuming when a message fails.
    pub fn stop_on_failure(mut self) -> Self {
        self.stop_on_failure = true;
        self
    }

    /// Commit offsets from the handler, which takes the `Consumer` to call `commit`.
    pub fn manual_commit(mut self) -> Self {
        self.manual_commit = true;
        self
    }

    /// Handle each message on the application's queue instead of in the consumer, like a
    /// queued listener. The consumer pushes a [`HandleMessage`](crate::queue::HandleMessage) job, and a queue worker runs
    /// the handler, with the consumer's retries and backoff.
    pub fn queued(mut self) -> Self {
        self.queued.get_or_insert_with(QueueOptions::new);
        self
    }

    /// Push the queued messages to the given queue connection, such as `redis`.
    pub fn connection(mut self, connection: impl Into<String>) -> Self {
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

    /// Whether the consumer handles its messages on the queue.
    pub fn is_queued(&self) -> bool {
        self.queued.is_some()
    }

    /// The topics the consumer subscribes to.
    pub fn subscribed_topics(&self) -> &[String] {
        &self.topics
    }

    /// The consumer group id, if the consumer declares one.
    pub fn consumer_group_id(&self) -> Option<&str> {
        self.group_id.as_deref()
    }

    /// Apply the options to a consumer builder.
    pub fn apply(&self, mut builder: ConsumerBuilder) -> ConsumerBuilder {
        if let Some(group_id) = &self.group_id {
            builder = builder.with_consumer_group_id(group_id.clone());
        }

        if let Some(size) = self.commit {
            builder = builder.with_commit_batch_size(size);
        }

        builder = match &self.dlq {
            Some(Dlq::Default) => builder.with_dlq(),
            Some(Dlq::Topic(topic)) => builder.with_dlq_topic(topic.clone()),
            None => builder,
        };

        if self.retries > 0 {
            builder = builder.retry_failed_messages(self.retries, self.backoff.as_millis() as u64);
        }

        if self.stop_on_failure {
            builder = builder.stop_on_failure(true);
        }

        if self.manual_commit {
            builder = builder.with_manual_commit();
        }

        builder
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
    /// The name `kafka:consume --consumer=<name>` runs it with.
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
}

/// The named consumers and deserializers available to the `kafka:consume` command.
///
/// [`KafkaServiceProvider`](crate::KafkaServiceProvider) discovers the `#[consumer]`
/// functions of the application's `app` crate, and binds the registry in the container.
#[derive(Clone, Default)]
pub struct ConsumerRegistry {
    consumers: IndexMap<String, RegisteredConsumer>,
    deserializers: IndexMap<String, Arc<dyn MessageDeserializer>>,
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

    /// Register a deserializer, used with `--deserializer=<name>`.
    pub fn deserializer(&mut self, name: impl Into<String>, deserializer: impl MessageDeserializer) -> &mut Self {
        self.deserializers.insert(name.into(), Arc::new(deserializer));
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

    /// The deserializer registered as `name`.
    pub fn get_deserializer(&self, name: &str) -> Option<Arc<dyn MessageDeserializer>> {
        self.deserializers.get(name).cloned()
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
