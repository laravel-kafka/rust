//! The factory behind the crate's functions, such as [`crate::publish()`], and the services it uses.

use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use indexmap::IndexMap;

use crate::config::{ConnectionConfig, KafkaConfig};
use crate::connection::{Connection, PartitionLag};
use crate::consumer::registry::ConfigureConsumer;
use crate::consumer::{ConsumerBuilder, ConsumerRegistry, Middleware};
use crate::error::{Error, Result};
use crate::producer::PendingMessage;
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
    pub(crate) restart: Arc<dyn RestartSignalStore>,
    /// The middlewares every consumer goes through, before its own.
    pub(crate) consumer_middleware: Vec<Arc<dyn Middleware>>,
    /// The callbacks configuring every consumer, when its builder is created.
    pub(crate) configure_consumers: Vec<ConfigureConsumer>,
    /// The named consumers, which [`Factory::consumer_for`] builds.
    pub(crate) consumers: ConsumerRegistry,
}

impl Services {
    pub(crate) fn new(config: KafkaConfig) -> Self {
        let restart = Arc::new(FileRestartSignalStore::new(config.restart_signal_path.clone()));

        Self {
            config: Arc::new(config),
            serializer: Arc::new(JsonSerializer),
            deserializer: Arc::new(JsonDeserializer),
            restart,
            consumer_middleware: Vec::new(),
            configure_consumers: Vec::new(),
            consumers: ConsumerRegistry::default(),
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
/// let mut config = KafkaConfig::default();
/// config.connection_mut("default").brokers = "kafka:9092".into();
///
/// laravel_kafka::swap(Factory::new(config).with_serializer(RawSerializer));
/// ```
#[derive(Clone)]
pub struct Factory {
    services: Arc<Services>,
    connections: Arc<Mutex<IndexMap<String, Connection>>>,
}

impl Factory {
    pub fn new(config: KafkaConfig) -> Self {
        Self {
            services: Arc::new(Services::new(config)),
            connections: Arc::default(),
        }
    }

    /// A factory configured from the process environment, for use outside a Laravel application.
    pub fn from_process_env() -> Self {
        Self::new(KafkaConfig::from_process_env())
    }

    fn map_services(mut self, callback: impl FnOnce(&mut Services)) -> Self {
        callback(Arc::make_mut(&mut self.services));
        // Connections created before use the previous services, so they are created again.
        self.connections = Arc::default();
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

    /// Replace the store of the consumer restart signal.
    pub fn with_restart_signal_store(self, store: impl RestartSignalStore) -> Self {
        self.with_shared_restart_signal_store(Arc::new(store))
    }

    /// Replace the store of the consumer restart signal with a shared store.
    pub fn with_shared_restart_signal_store(self, store: Arc<dyn RestartSignalStore>) -> Self {
        self.map_services(|services| services.restart = store)
    }

    /// Add a middleware every consumer goes through, before its own middlewares. Inside a
    /// Laravel application, register it with
    /// [`KafkaServiceProvider::consumer_middleware`](crate::KafkaServiceProvider::consumer_middleware).
    pub fn with_consumer_middleware(self, middleware: impl Middleware) -> Self {
        self.with_shared_consumer_middleware(Arc::new(middleware))
    }

    /// Add a shared middleware every consumer goes through, before its own middlewares.
    pub fn with_shared_consumer_middleware(self, middleware: Arc<dyn Middleware>) -> Self {
        self.map_services(|services| services.consumer_middleware.push(middleware))
    }

    /// Add a callback configuring every consumer, when its builder is created. Inside a Laravel
    /// application, register it with
    /// [`KafkaServiceProvider::configure_consumers_using`](crate::KafkaServiceProvider::configure_consumers_using).
    pub fn configure_consumers_using<F>(self, callback: F) -> Self
    where
        F: Fn(ConsumerBuilder) -> ConsumerBuilder + Send + Sync + 'static,
    {
        self.with_shared_consumer_configuration(Arc::new(callback))
    }

    /// Add a shared callback configuring every consumer, when its builder is created.
    pub fn with_shared_consumer_configuration(self, callback: ConfigureConsumer) -> Self {
        self.map_services(|services| services.configure_consumers.push(callback))
    }

    /// Use the given named consumers, which [`Factory::consumer_for`] builds.
    pub fn with_consumers(self, consumers: ConsumerRegistry) -> Self {
        self.map_services(|services| services.consumers = consumers)
    }

    /// The named consumers.
    pub fn consumers(&self) -> &ConsumerRegistry {
        &self.services.consumers
    }

    /// Build the consumer registered as `name`, such as a [`#[consumer]`](macro@crate::consumer)
    /// function, with its connection, topics, group, handler, failure handling and `configure`
    /// callback. Chain more builder methods before calling `build`.
    ///
    /// # Errors
    ///
    /// Fails when no consumer is registered as `name`.
    #[track_caller]
    pub fn consumer_for(&self, name: &str) -> Result<ConsumerBuilder> {
        match self.services.consumers.get(name) {
            Some(consumer) => Ok(consumer.to_builder(self)),
            None => Err(Error::InvalidArgument(format!(
                "The consumer [{name}] is not registered."
            ))),
        }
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

    /// The name of the default connection.
    pub fn default_connection_name(&self) -> &str {
        &self.services.config.default
    }

    /// The connection with the given name. Connections are created on first use, and then shared.
    ///
    /// # Panics
    ///
    /// Panics when the connection is not configured, unless Kafka is faked: fakes accept
    /// connections that are not configured, so tests don't need a Kafka configuration.
    #[track_caller]
    pub fn connection(&self, name: &str) -> Connection {
        let mut connections = self.connections.lock().unwrap_or_else(PoisonError::into_inner);

        if let Some(connection) = connections.get(name) {
            return connection.clone();
        }

        let config = match self.services.config.connection(name) {
            Some(config) => config.clone(),
            None if testing::current_fake().is_some() => ConnectionConfig::new("localhost:9092"),
            None => panic!("The Kafka connection [{name}] is not configured."),
        };

        let connection = Connection::new(name, config, self.services.clone());
        connections.insert(name.to_owned(), connection.clone());

        connection
    }

    /// The default connection.
    #[track_caller]
    pub fn default_connection(&self) -> Connection {
        self.connection(&self.services.config.default.clone())
    }

    /// Start a message published on the given topic of the default connection, queued on its
    /// producer when sent.
    #[track_caller]
    pub fn publish(&self, topic: impl Into<String>) -> PendingMessage {
        self.default_connection().publish(topic)
    }

    /// Start a message published on the given topic of the default connection, flushed as soon
    /// as it is sent.
    #[track_caller]
    pub fn publish_sync(&self, topic: impl Into<String>) -> PendingMessage {
        self.default_connection().publish_sync(topic)
    }

    /// Start building a consumer of the given topics, using the default connection.
    #[track_caller]
    pub fn consumer<I, S>(&self, topics: I) -> ConsumerBuilder
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.default_connection().consumer(topics)
    }

    /// Start building a consumer without topics. Use `subscribe` or `assign_partitions` to add them.
    #[track_caller]
    pub fn create_consumer(&self) -> ConsumerBuilder {
        self.consumer(Vec::<String>::new())
    }

    /// Run the callback in a transaction of the default connection, so the messages it publishes
    /// through that connection are delivered all together, or not at all. The callback receives
    /// the default connection. See [`Connection::transaction`].
    pub async fn transaction<T, E, F, Fut>(&self, attempts: u32, callback: F) -> std::result::Result<T, E>
    where
        F: Fn(Connection) -> Fut,
        Fut: Future<Output = std::result::Result<T, E>>,
        E: From<Error>,
    {
        self.default_connection().transaction(attempts, callback).await
    }

    /// How far behind a consumer group is on the given topics of the default connection, for
    /// each of their partitions. See [`Connection::lag`].
    pub async fn lag<I, S>(
        &self,
        group_id: impl Into<String>,
        topics: I,
        timeout: Duration,
    ) -> Result<Vec<PartitionLag>>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.default_connection().lag(group_id, topics, timeout).await
    }

    /// Wait until every message published through the connections of this factory is delivered.
    ///
    /// Every connection is flushed, even when one of them fails, and each message Kafka did not
    /// deliver is reported to the application's error handler as a
    /// [`MessageNotDelivered`](crate::error::MessageNotDelivered) error, see [`Producer::flush`](crate::Producer::flush).
    /// Only the first flush that failed, such as one that timed out, is returned.
    pub async fn flush(&self) -> Result<()> {
        let connections: Vec<Connection> = self
            .connections
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .cloned()
            .collect();
        let mut failure = None;

        for connection in connections {
            if let Err(error) = connection.flush().await {
                failure.get_or_insert(error);
            }
        }

        failure.map_or(Ok(()), Err)
    }
}
