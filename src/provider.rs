//! The service provider that adds Kafka to a Laravel application.

use std::sync::{Arc, Mutex, OnceLock, PoisonError};

use async_trait::async_trait;
use laravel::config::cache::StoreConfig;
use laravel::config::{Config, Env};
use laravel::container::{Container, Inject, Registrar};
use laravel::event::Event;
use laravel::foundation::ServiceProvider;
use laravel::queue::events::JobProcessed;
use laravel::time::ToSpan;

use crate::config::KafkaConfig;
use crate::console::{Consume, ConsumeCommands, Consumers, RestartConsumers};
use crate::consumer::{
    ConfigureConsumer, ConsumerBuilder, ConsumerOptions, ConsumerRegistry, Handler, HandlerFn, Middleware,
};
use crate::error::Result;
use crate::factory::Factory;
use crate::restart::{RestartSignalStore, restart_cache_key};
use crate::serializers::{JsonDeserializer, JsonSerializer, MessageDeserializer, MessageSerializer};
use crate::testing::Fakes;

/// Adds Kafka to a Laravel application.
///
/// The provider reads the [`KafkaConfig`] section from the environment, binds the services
/// producers and consumers use, discovers the [`#[consumer]`](macro@crate::consumer) functions
/// of the application's `app` crate, and registers the `kafka:consume`, `kafka:consumers` and
/// `kafka:restart-consumers` commands. Register it in `src/app.rs`:
///
/// ```
/// use laravel::Application;
/// use laravel_kafka::KafkaServiceProvider;
///
/// Application::configure()
///     .with_providers(|providers| {
///         providers.add(KafkaServiceProvider::new());
///     });
/// ```
///
/// The services are bound as trait objects, so the application replaces one in
/// `with_services`:
///
/// ```
/// use std::sync::Arc;
/// use laravel_kafka::serializers::{MessageDeserializer, RawDeserializer};
///
/// laravel::Application::configure()
///     .with_providers(|providers| {
///         providers.add(laravel_kafka::KafkaServiceProvider::new());
///     })
///     .with_services(|services| {
///         services.instance_as(Arc::new(RawDeserializer) as Arc<dyn MessageDeserializer>);
///     });
/// ```
#[derive(Clone)]
pub struct KafkaServiceProvider {
    consumers: ConsumerRegistry,
    crates: Vec<String>,
    middleware: Vec<Arc<dyn Middleware>>,
    configure: Vec<ConfigureConsumer>,
}

impl Default for KafkaServiceProvider {
    fn default() -> Self {
        Self {
            consumers: ConsumerRegistry::default(),
            crates: vec!["app".to_owned()],
            middleware: Vec::new(),
            configure: Vec::new(),
        }
    }
}

impl KafkaServiceProvider {
    /// Create the provider. It discovers the consumers of the `app` crate.
    pub fn new() -> Self {
        Self::default()
    }

    /// Discover the `#[consumer]` functions of another crate too, such as a package's, or an
    /// application whose library crate isn't named `app`.
    pub fn discover(mut self, crate_name: impl Into<String>) -> Self {
        self.crates.push(crate_name.into());
        self
    }

    /// Register a handler function the `kafka:consume <name>` command runs, for a handler
    /// without `#[consumer]`, such as one defined in another crate.
    pub fn consumer<Args: 'static>(
        mut self,
        name: impl Into<String>,
        handler: impl HandlerFn<Args>,
        options: ConsumerOptions,
    ) -> Self {
        self.consumers.add(name, handler, options);
        self
    }

    /// Register a [`Handler`] the `kafka:consume <name>` command runs.
    pub fn handler(mut self, name: impl Into<String>, handler: impl Handler, options: ConsumerOptions) -> Self {
        self.consumers.add_handler(name, handler, options);
        self
    }

    /// Add a middleware every consumer goes through, on any connection, before the consumer's
    /// own middlewares: a type implementing [`Middleware`], or an async closure taking the message
    /// and the [`Next`](crate::Next) step. It applies to named consumers and to consumers built with
    /// [`crate::consumer()`], and stays while Kafka is faked.
    pub fn consumer_middleware(mut self, middleware: impl Middleware) -> Self {
        self.middleware.push(Arc::new(middleware));
        self
    }

    /// Add a callback configuring every consumer when its builder is created, on any connection,
    /// such as one setting librdkafka options shared by every consumer.
    pub fn configure_consumers_using<F>(mut self, callback: F) -> Self
    where
        F: Fn(ConsumerBuilder) -> ConsumerBuilder + Send + Sync + 'static,
    {
        self.configure.push(Arc::new(callback));
        self
    }
}

impl ServiceProvider for KafkaServiceProvider {
    fn config(&self, config: &mut Config, env: &Env) {
        config.set(KafkaConfig::from_env(env));
        config.set(Runtime::default());
    }

    fn register(&self, app: &mut Registrar) {
        app.singleton_as(|_| async { Ok(Arc::new(JsonSerializer) as Arc<dyn MessageSerializer>) });
        app.singleton_as(|_| async { Ok(Arc::new(JsonDeserializer) as Arc<dyn MessageDeserializer>) });
        app.singleton_as(|_| async { Ok(Arc::new(CacheRestartSignalStore) as Arc<dyn RestartSignalStore>) });

        let mut consumers = self.consumers.clone();
        for crate_name in &self.crates {
            consumers.discover(crate_name);
        }
        app.instance(consumers.clone());

        let middleware = self.middleware.clone();
        let configure = self.configure.clone();

        app.singleton(move |app: Container| {
            let consumers = consumers.clone();
            let middleware = middleware.clone();
            let configure = configure.clone();

            async move {
                let config = app.config().section::<KafkaConfig>().clone();

                let factory = Factory::new(config)
                    .with_shared_serializer(app.resolve::<dyn MessageSerializer>().await?)
                    .with_shared_deserializer(app.resolve::<dyn MessageDeserializer>().await?)
                    .with_shared_restart_signal_store(app.resolve::<dyn RestartSignalStore>().await?)
                    .with_consumers(consumers);

                let factory = middleware.into_iter().fold(factory, |factory, middleware| {
                    factory.with_shared_consumer_middleware(middleware)
                });

                Ok(configure.into_iter().fold(factory, |factory, configure| {
                    factory.with_shared_consumer_configuration(configure)
                }))
            }
        });

        app.commands()
            .add::<Consume>()
            .add::<Consumers>()
            .add::<RestartConsumers>();

        // Published messages are queued, so they are flushed after each queued job, and
        // regularly while the server, queue workers and consumers run, and when they shut down.
        app.events().listen(flush_after_job);
        app.ticks().every(1.seconds(), flush_producers).run_on_shutdown();

        // `kafka:consume` writes a line for each message from the package events.
        crate::console::listen(app.events());

        // The error handler passes only the errors it reports to its reporters, which tells the
        // consumer whether the failure that stops it was reported.
        app.errors().report_all(crate::support::record_report);
    }

    async fn boot(&self, app: &Container) -> laravel::Result<()> {
        let consumers = app.resolve::<ConsumerRegistry>().await?;

        if let Some(conflict) = consumers.conflicts().first() {
            return Err(laravel::Error::msg(conflict.clone()));
        }

        if let Some(store) = configured_cache_store(app.config())
            && !app.config().cache.stores.contains_key(&store)
        {
            return Err(laravel::Error::msg(undefined_cache_store(&store).to_string()));
        }

        let factory = app.resolve::<Factory>().await?;

        if let Some(runtime) = app.config().get::<Runtime>() {
            let _ = runtime.factory.set((*factory).clone());
        }

        Ok(())
    }
}

/// Flush the messages published while a queued job ran. The flush reports the messages Kafka
/// did not deliver, and a flush that failed is reported too, not returned, as the job itself
/// succeeded or failed already.
async fn flush_after_job(_job: Event<JobProcessed>, factory: Inject<Factory>) {
    if let Err(error) = factory.flush().await {
        laravel::report(error);
    }
}

/// Flush the messages published since the last tick. The flush reports the messages Kafka did
/// not deliver itself, so only a flush that failed, such as one that timed out, is returned, and
/// reported by the tick.
async fn flush_producers(factory: Inject<Factory>) -> laravel::Result<()> {
    factory.flush().await?;

    Ok(())
}

/// The state the package keeps for each application: its factory, its fake, and the
/// `kafka:consume` commands it runs.
///
/// It's stored as a config section, because a package can read the configuration of the
/// current application synchronously, while the container is only available asynchronously.
#[derive(Default)]
pub(crate) struct Runtime {
    factory: OnceLock<Factory>,
    fakes: Mutex<Fakes>,
    consume_commands: Arc<ConsumeCommands>,
}

impl Runtime {
    /// Run `callback` with the runtime of the current application, if Kafka is registered in it.
    pub(crate) fn with_current<T>(callback: impl FnOnce(&Runtime, &Config) -> T) -> Option<T> {
        laravel::context::Context::current()?;

        let config = laravel::config();

        config.get::<Runtime>().map(|runtime| callback(runtime, &config))
    }

    /// The factory of the current application.
    ///
    /// Until the application boots, the factory is built from its configuration with the
    /// default services.
    pub(crate) fn current_factory() -> Option<Factory> {
        Self::with_current(|runtime, config| match runtime.factory.get() {
            Some(factory) => factory.clone(),
            None => Factory::new(config.get::<KafkaConfig>().cloned().unwrap_or_default()),
        })
    }

    pub(crate) fn consume_commands(&self) -> Arc<ConsumeCommands> {
        self.consume_commands.clone()
    }

    pub(crate) fn with_fakes<T>(&self, callback: impl FnOnce(&mut Fakes) -> T) -> T {
        callback(&mut self.fakes.lock().unwrap_or_else(PoisonError::into_inner))
    }
}

/// Stores the restart signal in a cache store of the application, under the same key as the PHP
/// package. This is the default store inside a Laravel application.
///
/// The cache store is the `cache_store` field of [`KafkaConfig`], read from `KAFKA_CACHE_STORE`,
/// or the default cache store of the application when it is not set. Use a cache store every
/// server shares, such as `database` or `redis`, so every consumer receives the signal.
#[derive(Clone, Copy, Debug, Default)]
pub struct CacheRestartSignalStore;

/// How long the cache keeps the restart signal: ten years, as the framework's `queue:restart`.
const KEPT_FOR: std::time::Duration = std::time::Duration::from_secs(10 * 365 * 24 * 60 * 60);

impl CacheRestartSignalStore {
    /// The name of the cache store holding the signal: the `cache_store` field of
    /// [`KafkaConfig`], or the default cache store of the current application.
    ///
    /// # Panics
    ///
    /// Panics outside a Laravel application.
    pub fn store_name(&self) -> String {
        let config = laravel::config();

        configured_cache_store(&config).unwrap_or_else(|| config.cache.default.clone())
    }

    fn store(&self) -> Result<laravel::cache::Repository> {
        Ok(laravel::cache::store(&self.store_name())?)
    }
}

/// The cache store named by the `cache_store` field of [`KafkaConfig`], if any.
fn configured_cache_store(config: &Config) -> Option<String> {
    config.get::<KafkaConfig>().and_then(|kafka| kafka.cache_store.clone())
}

#[async_trait]
impl RestartSignalStore for CacheRestartSignalStore {
    async fn last_restart(&self, consumer: Option<&str>) -> Result<i64> {
        Ok(self
            .store()?
            .get::<i64>(&restart_cache_key(consumer))
            .await?
            .unwrap_or(0))
    }

    async fn signal_restart(&self, consumer: Option<&str>, time: i64) -> Result<()> {
        self.store()?.put(&restart_cache_key(consumer), time, KEPT_FOR).await?;

        Ok(())
    }

    /// The `memory` cache store only lives as long as the process that writes to it, so a signal
    /// sent from `kafka:restart-consumers` never reaches the running consumers. The `discard`
    /// store keeps nothing at all.
    fn reaches_other_processes(&self) -> Result<Option<String>> {
        let config = laravel::config();
        let configured = configured_cache_store(&config);
        let (name, store) = match &configured {
            Some(name) => (name.as_str(), "cache store"),
            None => (config.cache.default.as_str(), "default cache store"),
        };

        match config.cache.stores.get(name) {
            None => Err(undefined_cache_store(name)),
            Some(StoreConfig::Discard) => Err(crate::error::Error::Laravel(format!(
                "The {store} [{name}] keeps nothing, so no consumer would receive the restart signal. \
                 Set KAFKA_CACHE_STORE to a shared store, such as database or redis."
            ))),
            Some(StoreConfig::Memory) => Ok(Some(format!(
                "The {store} [{name}] only reaches this process, so running consumers will not receive the \
                 restart signal. Set KAFKA_CACHE_STORE to a shared store, such as database or redis."
            ))),
            _ => Ok(None),
        }
    }
}

fn undefined_cache_store(name: &str) -> crate::error::Error {
    crate::error::Error::Laravel(format!(
        "The cache store [{name}] set by KAFKA_CACHE_STORE is not defined in the cache configuration."
    ))
}
