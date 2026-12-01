//! The functions that produce and consume messages with the current application's factory.

use std::sync::RwLock;

use crate::config::KafkaConfig;
use crate::consumer::ConsumerBuilder;
use crate::error::Result;
use crate::factory::Factory;
use crate::producer::ProducerBuilder;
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

/// Start building a message to publish on the default brokers.
///
/// ```no_run
/// use laravel_kafka as kafka;
///
/// # async fn example() -> laravel_kafka::Result<()> {
/// kafka::publish()
///     .on_topic("orders")
///     .with_kafka_key("order-1")
///     .with_body_key("id", 1)
///     .send()
///     .await?;
/// # Ok(())
/// # }
/// ```
pub fn publish() -> ProducerBuilder {
    factory().publish()
}

/// Start building a message to publish on the given brokers.
pub fn publish_on(brokers: impl Into<String>) -> ProducerBuilder {
    factory().publish_on(brokers)
}

/// Start building a message to publish with the shared async producer, which batches
/// messages and doesn't wait for their delivery. Call [`flush`] before the process exits.
pub fn async_publish() -> ProducerBuilder {
    factory().async_publish()
}

/// Start building a consumer for the given topics.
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
///     .with_consumer_group_id("orders")
///     .with_handler(print_order)
///     .build()?
///     .consume()
///     .await?;
/// # Ok(())
/// # }
/// ```
pub fn consumer<I, S>(topics: I) -> ConsumerBuilder
where
    I: IntoIterator<Item = S>,
    S: Into<String>,
{
    factory().consumer(topics)
}

/// Start building a consumer without topics. Use `subscribe` or `assign_partitions` to add them.
pub fn create_consumer() -> ConsumerBuilder {
    factory().create_consumer()
}

/// Wait for the delivery of the messages sent with the async producer.
pub async fn flush() -> Result<()> {
    factory().flush().await
}
