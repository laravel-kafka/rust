//! The factory behind the crate's functions, such as [`crate::publish()`], and the services it uses.

use std::sync::Arc;

use tokio::sync::Mutex;

use crate::config::KafkaConfig;
use crate::consumer::{ConsumerBuilder, QueueAdapter, TokioQueue};
use crate::error::Result;
use crate::logger::{Logger, TracingLogger};
use crate::producer::{Producer, ProducerBuilder};
use crate::restart::{FileRestartSignalStore, RestartSignalStore};
use crate::serializers::{JsonDeserializer, JsonSerializer, MessageDeserializer, MessageSerializer};
use crate::testing;

/// The services shared by producers and consumers, the equivalent of the container bindings
/// of the PHP package.
#[derive(Clone)]
pub(crate) struct Services {
    pub(crate) config: Arc<KafkaConfig>,
    pub(crate) serializer: Arc<dyn MessageSerializer>,
    pub(crate) deserializer: Arc<dyn MessageDeserializer>,
    pub(crate) logger: Arc<dyn Logger>,
    pub(crate) restart: Arc<dyn RestartSignalStore>,
    pub(crate) queue: Arc<dyn QueueAdapter>,
}

impl Services {
    pub(crate) fn new(config: KafkaConfig) -> Self {
        let restart = Arc::new(FileRestartSignalStore::new(config.restart_signal_path.clone()));

        Self {
            config: Arc::new(config),
            serializer: Arc::new(JsonSerializer),
            deserializer: Arc::new(JsonDeserializer),
            logger: Arc::new(TracingLogger),
            restart,
            queue: Arc::new(TokioQueue),
        }
    }
}

/// Creates producers and consumers.
///
/// Inside a Laravel application, [`KafkaServiceProvider`](crate::KafkaServiceProvider) binds
/// a factory built from the application's configuration and services, which handlers and
/// commands can take as `Inject<Factory>`, and [`crate::publish()`] and the other functions use it.
/// Outside an application, they use a global factory, which can
/// be replaced with [`crate::swap`].
///
/// ```
/// use laravel_kafka::{Factory, KafkaConfig};
/// use laravel_kafka::serializers::RawSerializer;
///
/// let factory = Factory::new(KafkaConfig {
///     brokers: "kafka:9092".into(),
///     ..KafkaConfig::default()
/// })
/// .with_serializer(RawSerializer);
///
/// laravel_kafka::swap(factory);
/// ```
#[derive(Clone)]
pub struct Factory {
    services: Arc<Services>,
    async_producer: Arc<Mutex<Option<Producer>>>,
}

impl Factory {
    pub fn new(config: KafkaConfig) -> Self {
        Self {
            services: Arc::new(Services::new(config)),
            async_producer: Arc::new(Mutex::new(None)),
        }
    }

    /// A factory configured from the process environment, for use outside a Laravel application.
    pub fn from_process_env() -> Self {
        Self::new(KafkaConfig::from_process_env())
    }

    fn map_services(mut self, callback: impl FnOnce(&mut Services)) -> Self {
        callback(Arc::make_mut(&mut self.services));
        self
    }

    /// Replace the default JSON serializer.
    pub fn with_serializer(self, serializer: impl MessageSerializer) -> Self {
        self.with_shared_serializer(Arc::new(serializer))
    }

    /// Replace the default JSON serializer with a shared serializer.
    pub fn with_shared_serializer(self, serializer: Arc<dyn MessageSerializer>) -> Self {
        self.map_services(|services| services.serializer = serializer)
    }

    /// Replace the default JSON deserializer.
    pub fn with_deserializer(self, deserializer: impl MessageDeserializer) -> Self {
        self.with_shared_deserializer(Arc::new(deserializer))
    }

    /// Replace the default JSON deserializer with a shared deserializer.
    pub fn with_shared_deserializer(self, deserializer: Arc<dyn MessageDeserializer>) -> Self {
        self.map_services(|services| services.deserializer = deserializer)
    }

    /// Replace the default tracing logger.
    pub fn with_logger(self, logger: impl Logger) -> Self {
        self.with_shared_logger(Arc::new(logger))
    }

    /// Replace the default tracing logger with a shared logger.
    pub fn with_shared_logger(self, logger: Arc<dyn Logger>) -> Self {
        self.map_services(|services| services.logger = logger)
    }

    /// Replace the store of the consumer restart signal.
    pub fn with_restart_signal_store(self, store: impl RestartSignalStore) -> Self {
        self.with_shared_restart_signal_store(Arc::new(store))
    }

    /// Replace the store of the consumer restart signal with a shared store.
    pub fn with_shared_restart_signal_store(self, store: Arc<dyn RestartSignalStore>) -> Self {
        self.map_services(|services| services.restart = store)
    }

    /// Replace the adapter used to dispatch queued handlers.
    pub fn with_queue_adapter(self, queue: impl QueueAdapter) -> Self {
        self.with_shared_queue_adapter(Arc::new(queue))
    }

    /// Replace the adapter used to dispatch queued handlers with a shared adapter.
    pub fn with_shared_queue_adapter(self, queue: Arc<dyn QueueAdapter>) -> Self {
        self.map_services(|services| services.queue = queue)
    }

    pub fn config(&self) -> &KafkaConfig {
        &self.services.config
    }

    pub(crate) fn services(&self) -> &Arc<Services> {
        &self.services
    }

    /// The store of the consumer restart signal.
    pub fn restart_signal_store(&self) -> Arc<dyn RestartSignalStore> {
        self.services.restart.clone()
    }

    /// Start building a message to publish on the default brokers.
    pub fn publish(&self) -> ProducerBuilder {
        self.publish_on(self.services.config.brokers.clone())
    }

    /// Start building a message to publish on the given brokers.
    pub fn publish_on(&self, brokers: impl Into<String>) -> ProducerBuilder {
        ProducerBuilder::new(self.services.clone(), brokers.into(), None, testing::current_fake())
    }

    /// Start building a message to publish with the async producer.
    ///
    /// The async producer is created once per factory and reused, so messages are batched by
    /// librdkafka. Sending a message does not wait for its delivery. Call [`Factory::flush`]
    /// before your application exits, or let the producer flush when it is dropped.
    pub fn async_publish(&self) -> ProducerBuilder {
        ProducerBuilder::new(
            self.services.clone(),
            self.services.config.brokers.clone(),
            Some(self.async_producer.clone()),
            testing::current_fake(),
        )
    }

    /// An alias of [`Factory::async_publish`].
    pub fn publish_async(&self) -> ProducerBuilder {
        self.async_publish()
    }

    /// Start building a consumer for the given topics.
    pub fn consumer<I, S>(&self, topics: I) -> ConsumerBuilder
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        ConsumerBuilder::new(self.services.clone(), topics, testing::current_fake())
    }

    /// Start building a consumer without topics. Use `subscribe` or `assign_partitions` to add them.
    pub fn create_consumer(&self) -> ConsumerBuilder {
        self.consumer(Vec::<String>::new())
    }

    /// A new factory with the same configuration and services, and without an async producer.
    pub fn fresh(&self) -> Self {
        Self {
            services: self.services.clone(),
            async_producer: Arc::new(Mutex::new(None)),
        }
    }

    /// Wait for the delivery of the messages sent with the async producer.
    pub async fn flush(&self) -> Result<()> {
        let producer = self.async_producer.lock().await.clone();

        match producer {
            Some(producer) => producer.flush().await,
            None => Ok(()),
        }
    }
}
