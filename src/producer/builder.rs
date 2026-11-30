use std::sync::Arc;
use std::time::Duration;

use serde::Serialize;
use serde_json::Value;
use tokio::sync::Mutex;

use crate::config::{CONSUMER_ONLY_CONFIG_OPTIONS, Options, Sasl, client_config, merge_options, sasl_options};
use crate::context::{ConfigCallbacks, DeliveryReport, KafkaContext, config_callbacks};
use crate::error::Result;
use crate::factory::Services;
use crate::message::Message;
use crate::producer::{Producer, ProducerBackend, ProducerSettings};
use crate::serializers::MessageSerializer;
use crate::support::Conditionable;
use crate::testing::KafkaFake;

/// Builds a message and the producer that publishes it. Create one with [`crate::Kafka::publish`].
///
/// ```no_run
/// use laravel_kafka::Kafka;
///
/// # async fn run() -> laravel_kafka::Result<()> {
/// Kafka::publish()
///     .on_topic("orders")
///     .with_kafka_key("order-1")
///     .with_headers([("x-source", "checkout")])
///     .with_body_key("id", 1)
///     .with_body_key("total", 99.9)
///     .send()
///     .await?;
/// # Ok(())
/// # }
/// ```
pub struct ProducerBuilder {
    services: Arc<Services>,
    brokers: String,
    topic: String,
    options: Options,
    message: Message,
    serializer: Arc<dyn MessageSerializer>,
    sasl: Option<Sasl>,
    flush_retries: Option<u32>,
    flush_timeout_in_ms: Option<u64>,
    flush_callback: Option<super::FlushCallback>,
    pub(crate) callbacks: ConfigCallbacks,
    async_producer: Option<Arc<Mutex<Option<Producer>>>>,
    fake: Option<KafkaFake>,
}

config_callbacks!(ProducerBuilder);

impl Conditionable for ProducerBuilder {}

impl ProducerBuilder {
    pub(crate) fn new(
        services: Arc<Services>,
        brokers: String,
        async_producer: Option<Arc<Mutex<Option<Producer>>>>,
        fake: Option<KafkaFake>,
    ) -> Self {
        let serializer = services.serializer.clone();

        Self {
            services,
            brokers,
            topic: String::new(),
            options: Options::new(),
            message: Message::new(),
            serializer,
            sasl: None,
            flush_retries: None,
            flush_timeout_in_ms: None,
            flush_callback: None,
            callbacks: ConfigCallbacks::default(),
            async_producer,
            fake,
        }
    }

    /// Set the topic the message is published on.
    pub fn on_topic(mut self, topic: impl Into<String>) -> Self {
        self.topic = topic.into();
        self.message = self.message.on_topic(self.topic.clone());
        self
    }

    /// Set a librdkafka option.
    pub fn with_config_option(mut self, name: impl Into<String>, value: impl ToString) -> Self {
        self.options.insert(name.into(), value.to_string());
        self
    }

    /// Set librdkafka options.
    pub fn with_config_options<I, K, V>(mut self, options: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: ToString,
    {
        for (name, value) in options {
            self = self.with_config_option(name, value);
        }

        self
    }

    /// Set the transactional id, required to use transactions.
    pub fn with_transactional_id(self, transactional_id: impl Into<String>) -> Self {
        self.with_config_option("transactional.id", transactional_id.into())
    }

    /// Replace the message headers.
    pub fn with_headers<I, K, V>(mut self, headers: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: ToString,
    {
        self.message = self.message.with_headers(headers);
        self
    }

    /// Set a message header.
    pub fn with_header(mut self, key: impl Into<String>, value: impl ToString) -> Self {
        self.message = self.message.with_header(key, value);
        self
    }

    /// Set the Kafka message key.
    pub fn with_kafka_key(mut self, key: impl Into<Value>) -> Self {
        self.message = self.message.with_key(key);
        self
    }

    /// Set a key of the message body.
    pub fn with_body_key(mut self, key: impl Into<String>, value: impl Serialize) -> Self {
        self.message.set_body_key(key, value);
        self
    }

    /// Set the message body.
    pub fn with_body(mut self, body: impl Serialize) -> Self {
        self.message = self.message.with_body(body);
        self
    }

    /// Replace the message.
    pub fn with_message(mut self, message: Message) -> Self {
        self.message = message;
        self
    }

    /// Run a callback with the published messages after they are flushed.
    pub fn with_flush_callback<F>(mut self, callback: F) -> Self
    where
        F: Fn(&[Message]) + Send + Sync + 'static,
    {
        self.flush_callback = Some(Arc::new(callback));
        self
    }

    /// Run a callback with the delivery report of each message.
    pub fn with_dr_msg_cb<F>(mut self, callback: F) -> Self
    where
        F: Fn(&DeliveryReport) + Send + Sync + 'static,
    {
        self.callbacks.delivery_report = Some(Arc::new(callback));
        self
    }

    /// Authenticate with SASL.
    pub fn with_sasl(mut self, sasl: Sasl) -> Self {
        self.sasl = Some(sasl);
        self
    }

    /// The number of times the producer waits for the delivery of a message before failing.
    pub fn with_flush_retries(mut self, retries: u32) -> Self {
        self.flush_retries = Some(retries);
        self
    }

    /// How long the producer waits for the delivery of a message on each attempt.
    pub fn with_flush_timeout(mut self, timeout_in_ms: u64) -> Self {
        self.flush_timeout_in_ms = Some(timeout_in_ms);
        self
    }

    /// Replace the serializer of the factory.
    pub fn using_serializer(mut self, serializer: impl MessageSerializer) -> Self {
        self.serializer = Arc::new(serializer);
        self
    }

    /// Use a shared serializer.
    pub fn using_shared_serializer(mut self, serializer: Arc<dyn MessageSerializer>) -> Self {
        self.serializer = serializer;
        self
    }

    /// Enable or disable librdkafka debug logs.
    pub fn with_debug_enabled(mut self, enabled: bool) -> Self {
        if enabled {
            self.options.insert("log_level".into(), "7".into());
            self.options.insert("debug".into(), "all".into());
        } else {
            self.options.shift_remove("log_level");
            self.options.shift_remove("debug");
        }

        self
    }

    /// Disable librdkafka debug logs.
    pub fn with_debug_disabled(self) -> Self {
        self.with_debug_enabled(false)
    }

    /// The message that will be published.
    pub fn message(&self) -> &Message {
        &self.message
    }

    /// Publish the message. Unless the producer is async, this waits for its delivery.
    pub async fn send(self) -> Result<()> {
        let mut message = self.message.clone();
        message.set_topic_if_missing(&self.topic);

        let producer = self.build().await?;

        producer.produce(message).await
    }

    /// Build the producer, to publish several messages with the same connection.
    pub async fn build(self) -> Result<Producer> {
        let Some(cache) = self.async_producer.clone() else {
            return self.create_producer(false);
        };

        let mut cached = cache.lock().await;

        if let Some(producer) = cached.as_ref() {
            return Ok(producer.clone());
        }

        let producer = self.create_producer(true)?;
        *cached = Some(producer.clone());

        Ok(producer)
    }

    fn create_producer(self, async_mode: bool) -> Result<Producer> {
        let config = &self.services.config;

        let settings = ProducerSettings {
            serializer: self.serializer.clone(),
            services: self.services.clone(),
            async_mode,
            flush_retries: self.flush_retries.unwrap_or(config.flush_retries),
            flush_timeout: Duration::from_millis(self.flush_timeout_in_ms.unwrap_or(config.flush_timeout_in_ms)),
            flush_callback: self.flush_callback.clone(),
            delivery_report: self.callbacks.delivery_report.clone(),
        };

        if let Some(fake) = self.fake.clone() {
            return Ok(Producer::new(ProducerBackend::Fake(fake), settings));
        }

        let producer =
            client_config(&self.producer_options()).create_with_context(KafkaContext::new(self.callbacks))?;

        Ok(Producer::new(ProducerBackend::Kafka(producer), settings))
    }

    /// The librdkafka options of the producer.
    pub fn producer_options(&self) -> Options {
        let mut options = Options::new();
        options.insert("compression.codec".into(), self.services.config.compression.clone());
        options.insert("bootstrap.servers".into(), self.brokers.clone());
        options.insert("metadata.broker.list".into(), self.brokers.clone());

        let security_protocol = self.sasl.as_ref().map(|sasl| sasl.security_protocol());
        let sasl = sasl_options(security_protocol, self.sasl.as_ref());

        merge_options(&[&options, &self.options, &sasl], CONSUMER_ONLY_CONFIG_OPTIONS)
    }
}
