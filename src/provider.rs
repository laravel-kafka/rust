//! The service provider that adds Kafka to a Laravel application.

use std::sync::{Arc, Mutex, OnceLock, PoisonError};

use async_trait::async_trait;
use laravel::config::{Config, Env};
use laravel::container::{Container, Registrar};
use laravel::foundation::ServiceProvider;

use crate::config::KafkaConfig;
use crate::console::{ConsumeCommand, ConsumerRegistry, RestartConsumersCommand};
use crate::consumer::{Handler, QueueAdapter, TokioQueue};
use crate::error::Result;
use crate::factory::Factory;
use crate::logger::{Logger, TracingLogger};
use crate::restart::{RESTART_CACHE_KEY, RestartSignalStore};
use crate::serializers::{JsonDeserializer, JsonSerializer, MessageDeserializer, MessageSerializer};
use crate::testing::KafkaFake;

/// Adds Kafka to a Laravel application.
///
/// The provider reads the [`KafkaConfig`] section from the environment, binds the services
/// that producers and consumers use, and registers the `kafka:consume` and
/// `kafka:restart-consumers` commands. Inside the application, [`Kafka`](crate::Kafka) uses
/// the application's configuration and services.
///
/// ```no_run
/// use std::process::ExitCode;
///
/// use laravel::Application;
/// use laravel_kafka::{ConsumerMessage, KafkaServiceProvider};
///
/// async fn store_order(message: ConsumerMessage) -> laravel::Result<()> {
///     println!("Storing order {}", message.body()["id"]);
///     Ok(())
/// }
///
/// fn main() -> ExitCode {
///     Application::configure()
///         .with_providers(|providers| {
///             providers.add(KafkaServiceProvider::new().consumer("orders", store_order));
///         })
///         .run()
/// }
/// ```
///
/// The services are bound as trait objects, so the application replaces one by binding its
/// own implementation:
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
#[derive(Clone, Default)]
pub struct KafkaServiceProvider {
    consumers: ConsumerRegistry,
}

impl KafkaServiceProvider {
    /// Create the provider.
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a handler function the `kafka:consume` command runs with `--consumer=<name>`.
    ///
    /// The handler takes the same arguments as the handlers given to
    /// [`ConsumerBuilder::with_handler`](crate::ConsumerBuilder::with_handler).
    pub fn consumer<Args: 'static>(mut self, name: impl Into<String>, handler: impl crate::HandlerFn<Args>) -> Self {
        self.consumers = self.consumers.handler_fn(name, handler);
        self
    }

    /// Register a [`Handler`] the `kafka:consume` command runs with `--consumer=<name>`.
    pub fn handler(mut self, name: impl Into<String>, handler: impl Handler) -> Self {
        self.consumers = self.consumers.handler(name, handler);
        self
    }

    /// Register a deserializer the `kafka:consume` command uses with `--deserializer=<name>`.
    pub fn deserializer(mut self, name: impl Into<String>, deserializer: impl MessageDeserializer) -> Self {
        self.consumers = self.consumers.deserializer(name, deserializer);
        self
    }
}

impl ServiceProvider for KafkaServiceProvider {
    fn config(&self, config: &mut Config, env: &Env) {
        config.set(KafkaConfig::from_laravel_env(env));
        config.set(Runtime::default());
    }

    fn register(&self, app: &mut Registrar) {
        app.singleton_as(|_| async { Ok(Arc::new(JsonSerializer) as Arc<dyn MessageSerializer>) });
        app.singleton_as(|_| async { Ok(Arc::new(JsonDeserializer) as Arc<dyn MessageDeserializer>) });
        app.singleton_as(|_| async { Ok(Arc::new(TracingLogger) as Arc<dyn Logger>) });
        app.singleton_as(|_| async { Ok(Arc::new(CacheRestartSignalStore) as Arc<dyn RestartSignalStore>) });
        app.singleton_as(|_| async { Ok(Arc::new(TokioQueue) as Arc<dyn QueueAdapter>) });
        app.instance(self.consumers.clone());

        app.singleton(|app: Container| async move {
            let config = app.config().section::<KafkaConfig>().clone();

            Ok(Factory::new(config)
                .with_shared_serializer(app.resolve::<dyn MessageSerializer>().await?)
                .with_shared_deserializer(app.resolve::<dyn MessageDeserializer>().await?)
                .with_shared_logger(app.resolve::<dyn Logger>().await?)
                .with_shared_restart_signal_store(app.resolve::<dyn RestartSignalStore>().await?)
                .with_shared_queue_adapter(app.resolve::<dyn QueueAdapter>().await?))
        });

        app.commands().add::<ConsumeCommand>().add::<RestartConsumersCommand>();
    }

    async fn boot(&self, app: &Container) -> laravel::Result<()> {
        let factory = app.resolve::<Factory>().await?;

        if let Some(runtime) = app.config().get::<Runtime>() {
            let _ = runtime.factory.set((*factory).clone());
        }

        Ok(())
    }
}

/// The state the package keeps for each application: its factory, and its fake.
///
/// It's stored as a config section, because a package can read the configuration of the
/// current application synchronously, while the container is only available asynchronously.
#[derive(Default)]
pub(crate) struct Runtime {
    factory: OnceLock<Factory>,
    fake: Mutex<Option<KafkaFake>>,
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

    pub(crate) fn fake(&self) -> Option<KafkaFake> {
        self.fake.lock().unwrap_or_else(PoisonError::into_inner).clone()
    }

    pub(crate) fn set_fake(&self, fake: Option<KafkaFake>) {
        *self.fake.lock().unwrap_or_else(PoisonError::into_inner) = fake;
    }
}

/// Stores the restart signal in the application's default cache store, under the same key as
/// the PHP package. This is the default store inside a Laravel application.
///
/// Use a cache store every server shares, such as `database` or `redis`, so every consumer
/// receives the signal.
#[derive(Clone, Copy, Debug, Default)]
pub struct CacheRestartSignalStore;

/// How long the cache keeps the restart signal: ten years, as the framework's `queue:restart`.
const KEPT_FOR: std::time::Duration = std::time::Duration::from_secs(10 * 365 * 24 * 60 * 60);

#[async_trait]
impl RestartSignalStore for CacheRestartSignalStore {
    async fn last_restart(&self) -> Result<i64> {
        Ok(laravel::cache::get::<i64>(RESTART_CACHE_KEY).await?.unwrap_or(0))
    }

    async fn signal_restart(&self, time: i64) -> Result<()> {
        laravel::cache::put(RESTART_CACHE_KEY, time, KEPT_FOR).await?;

        Ok(())
    }
}
