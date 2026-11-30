use std::sync::RwLock;

use crate::config::KafkaConfig;
use crate::consumer::ConsumerBuilder;
use crate::error::Result;
use crate::factory::Factory;
use crate::message::{ConsumerMessage, Message};
use crate::producer::ProducerBuilder;
use crate::provider::Runtime;
use crate::testing::{self, KafkaFake};

static FACTORY: RwLock<Option<Factory>> = RwLock::new(None);

/// The Kafka facade.
///
/// Inside a Laravel application that registers
/// [`KafkaServiceProvider`](crate::KafkaServiceProvider), it forwards calls to the
/// application's [`Factory`], built from the application's configuration and services.
/// Elsewhere, it forwards calls to a global factory, created from the process environment the
/// first time it is used, which [`Kafka::swap`] and [`Kafka::configure`] replace.
///
/// ```no_run
/// use laravel_kafka::{ConsumerMessage, Kafka};
///
/// async fn print_order(message: ConsumerMessage) {
///     println!("{}", message.body());
/// }
///
/// # async fn run() -> laravel_kafka::Result<()> {
/// Kafka::publish()
///     .on_topic("orders")
///     .with_body_key("id", 1)
///     .send()
///     .await?;
///
/// Kafka::consumer(["orders"])
///     .with_handler(print_order)
///     .build()?
///     .consume()
///     .await?;
/// # Ok(())
/// # }
/// ```
pub struct Kafka;

impl Kafka {
    /// The factory of the current application, or the global factory outside an application.
    pub fn factory() -> Factory {
        if let Some(factory) = Runtime::current_factory() {
            return factory;
        }

        if let Some(factory) = FACTORY.read().expect("the factory lock is poisoned").as_ref() {
            return factory.clone();
        }

        FACTORY
            .write()
            .expect("the factory lock is poisoned")
            .get_or_insert_with(Factory::from_env)
            .clone()
    }

    /// Replace the global factory, used outside a Laravel application.
    ///
    /// Inside an application, bind your own services in the container instead. See
    /// [`KafkaServiceProvider`](crate::KafkaServiceProvider).
    pub fn swap(factory: Factory) {
        *FACTORY.write().expect("the factory lock is poisoned") = Some(factory);
    }

    /// Replace the global factory with one using the given configuration and the default services.
    pub fn configure(config: KafkaConfig) {
        Self::swap(Factory::new(config));
    }

    /// The configuration of the global factory.
    pub fn config() -> KafkaConfig {
        Self::factory().config().clone()
    }

    /// Start building a message to publish on the default brokers.
    pub fn publish() -> ProducerBuilder {
        Self::factory().publish()
    }

    /// Start building a message to publish on the given brokers.
    pub fn publish_on(brokers: impl Into<String>) -> ProducerBuilder {
        Self::factory().publish_on(brokers)
    }

    /// Start building a message to publish with the shared async producer.
    pub fn async_publish() -> ProducerBuilder {
        Self::factory().async_publish()
    }

    /// An alias of [`Kafka::async_publish`].
    pub fn publish_async() -> ProducerBuilder {
        Self::async_publish()
    }

    /// Start building a consumer for the given topics.
    pub fn consumer<I, S>(topics: I) -> ConsumerBuilder
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self::factory().consumer(topics)
    }

    /// Start building a consumer without topics.
    pub fn create_consumer() -> ConsumerBuilder {
        Self::factory().create_consumer()
    }

    /// A fresh factory, with its own async producer.
    pub fn fresh() -> Factory {
        Self::factory().fresh()
    }

    /// Wait for the delivery of the messages sent with the async producer.
    pub async fn flush() -> Result<()> {
        Self::factory().flush().await
    }

    /// Fake Kafka. Published messages are recorded instead of being sent, and consumers handle
    /// the messages given to [`KafkaFake::should_receive_messages`].
    ///
    /// Inside a Laravel application, the fake belongs to the application. Outside an
    /// application, it belongs to the current thread.
    pub fn fake() -> KafkaFake {
        let fake = KafkaFake::new();
        testing::install(fake.clone());
        fake
    }

    /// Stop faking Kafka.
    pub fn restore() {
        testing::uninstall();
    }

    #[track_caller]
    fn current_fake() -> KafkaFake {
        testing::current_fake().expect("Kafka is not faked. Call Kafka::fake() first.")
    }

    /// Set the messages received by consumers built while Kafka is faked.
    #[track_caller]
    pub fn should_receive_messages(messages: impl IntoIterator<Item = ConsumerMessage>) {
        Self::current_fake().should_receive_messages(messages);
    }

    #[track_caller]
    pub fn assert_published() {
        Self::current_fake().assert_published();
    }

    #[track_caller]
    pub fn assert_published_message(expected: &Message) {
        Self::current_fake().assert_published_message(expected);
    }

    #[track_caller]
    pub fn assert_published_matching<F: Fn(&Message) -> bool>(callback: F) {
        Self::current_fake().assert_published_matching(callback);
    }

    #[track_caller]
    pub fn assert_published_times(times: usize) {
        Self::current_fake().assert_published_times(times);
    }

    #[track_caller]
    pub fn assert_published_on(topic: &str) {
        Self::current_fake().assert_published_on(topic);
    }

    #[track_caller]
    pub fn assert_published_on_matching<F: Fn(&Message) -> bool>(topic: &str, callback: F) {
        Self::current_fake().assert_published_on_matching(topic, callback);
    }

    #[track_caller]
    pub fn assert_published_on_times(topic: &str, times: usize) {
        Self::current_fake().assert_published_on_times(topic, times);
    }

    #[track_caller]
    pub fn assert_nothing_published() {
        Self::current_fake().assert_nothing_published();
    }
}
