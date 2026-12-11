//! The functions that produce and consume messages with the current application's factory.

use std::sync::RwLock;

use crate::config::KafkaConfig;
use crate::connection::Connection;
use crate::consumer::ConsumerBuilder;
use crate::error::Result;
use crate::factory::Factory;
use crate::producer::PendingMessage;
use crate::provider::Runtime;

static GLOBAL: RwLock<Option<Factory>> = RwLock::new(None);

/// The factory of the current application.
///
/// Inside a Laravel application that registers
/// [`KafkaServiceProvider`](crate::KafkaServiceProvider), it's the factory the provider builds
/// from the application's configuration and services, which handlers may also take as
/// `Inject<Factory>`. Elsewhere, it's a global factory, configured from the process
/// environment the first time it's used, which [`swap`] and [`configure`] replace.
pub fn factory() -> Factory {
    if let Some(factory) = Runtime::current_factory() {
        return factory;
    }

    if let Some(factory) = GLOBAL.read().expect("the factory lock is poisoned").as_ref() {
        return factory.clone();
    }

    GLOBAL
        .write()
        .expect("the factory lock is poisoned")
        .get_or_insert_with(|| Factory::new(KafkaConfig::from_process_env()))
        .clone()
}

/// Replace the global factory, used outside a Laravel application.
///
/// Inside an application, bind your own services in `with_services` instead. See
/// [`KafkaServiceProvider`](crate::KafkaServiceProvider).
pub fn swap(factory: Factory) {
    *GLOBAL.write().expect("the factory lock is poisoned") = Some(factory);
}

/// Replace the global factory with one using the given configuration and the default
/// services, for use outside a Laravel application.
pub fn configure(config: KafkaConfig) {
    swap(Factory::new(config));
}

/// The configuration of the current factory.
pub fn config() -> KafkaConfig {
    factory().config().clone()
}

/// The header holding the message id: the one configured in the current application, or in
/// the global factory, or the default one.
pub(crate) fn message_id_key() -> String {
    if let Some(Some(key)) =
        Runtime::with_current(|_, config| config.get::<KafkaConfig>().map(|kafka| kafka.message_id_key.clone()))
    {
        return key;
    }

    if let Some(factory) = GLOBAL.read().expect("the factory lock is poisoned").as_ref() {
        return factory.config().message_id_key.clone();
    }

    crate::config::DEFAULT_MESSAGE_ID_KEY.to_owned()
}

/// The connection with the given name.
///
/// ```no_run
/// use laravel_kafka as kafka;
///
/// # async fn example() -> laravel_kafka::Result<()> {
/// kafka::connection("analytics").publish("page-views").with_body("/").send().await?;
/// # Ok(())
/// # }
/// ```
///
/// # Panics
///
/// Panics when the connection is not configured, unless Kafka is faked.
#[track_caller]
pub fn connection(name: &str) -> Connection {
    factory().connection(name)
}

/// The default connection, named by `KAFKA_CONNECTION`.
#[track_caller]
pub fn default_connection() -> Connection {
    factory().default_connection()
}

/// Start a message published on the given topic of the default connection.
///
/// The message is queued on the producer of the connection when sent, and delivered in the
/// background. Queued messages are flushed by [`flush`], after each queued job, before a
/// consumer stores or commits an offset, and when the application shuts down. Use
/// [`publish_sync`] to wait for the delivery of each message.
///
/// ```no_run
/// use laravel_kafka as kafka;
/// use serde_json::json;
///
/// # async fn example() -> laravel_kafka::Result<()> {
/// kafka::publish("orders")
///     .with_key("order-1")
///     .with_body(json!({"id": 1}))
///     .send()
///     .await?;
/// # Ok(())
/// # }
/// ```
#[track_caller]
pub fn publish(topic: impl Into<String>) -> PendingMessage {
    factory().publish(topic)
}

/// Start a message published on the given topic of the default connection, flushed as soon as
/// it is sent.
#[track_caller]
pub fn publish_sync(topic: impl Into<String>) -> PendingMessage {
    factory().publish_sync(topic)
}

/// Start building a consumer of the given topics, using the default connection.
///
/// ```no_run
/// use laravel_kafka::{self as kafka, ConsumerMessage};
///
/// async fn print_order(message: ConsumerMessage) {
///     println!("{}", message.body());
/// }
///
/// # async fn example() -> laravel_kafka::Result<()> {
/// kafka::consumer(["orders"])
///     .with_group_id("orders")
///     .with_handler(print_order)
///     .build()?
///     .consume()
///     .await?;
/// # Ok(())
/// # }
/// ```
#[track_caller]
pub fn consumer<I, S>(topics: I) -> ConsumerBuilder
where
    I: IntoIterator<Item = S>,
    S: Into<String>,
{
    factory().consumer(topics)
}

/// Build the consumer registered as `name`, such as a [`#[consumer]`](macro@crate::consumer)
/// function, the way `kafka:consume` runs it. Chain more builder methods before calling `build`.
///
/// ```no_run
/// use laravel_kafka as kafka;
///
/// # async fn example() -> laravel_kafka::Result<()> {
/// kafka::consumer_for("store_order")?
///     .stop_after_messages(100)
///     .build()?
///     .consume()
///     .await?;
/// # Ok(())
/// # }
/// ```
///
/// # Errors
///
/// Fails when no consumer is registered as `name`.
#[track_caller]
pub fn consumer_for(name: &str) -> Result<ConsumerBuilder> {
    factory().consumer_for(name)
}

/// Start building a consumer without topics. Use `subscribe` or `assign_partitions` to add them.
#[track_caller]
pub fn create_consumer() -> ConsumerBuilder {
    factory().create_consumer()
}

/// Wait until every message published through every connection is delivered.
///
/// Each message Kafka did not deliver is reported to the application's error handler as a
/// [`MessageNotDelivered`](crate::error::MessageNotDelivered) error, and only the first flush
/// that failed, such as one that timed out, is returned. See [`Factory::flush`].
pub async fn flush() -> Result<()> {
    factory().flush().await
}
