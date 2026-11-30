//! Producing messages.

mod builder;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::producer::{DeliveryFuture, FutureProducer, FutureRecord, Producer as _};
use tokio::sync::Mutex;

pub use builder::ProducerBuilder;

use crate::context::{DeliveryReport, KafkaContext};
use crate::error::{Error, Result};
use crate::events::{CouldNotPublishMessage, MessagePublished, PublishingMessage};
use crate::factory::Services;
use crate::message::{Message, owned_headers};
use crate::serializers::MessageSerializer;
use crate::testing::KafkaFake;

pub(crate) type FlushCallback = Arc<dyn Fn(&[Message]) + Send + Sync>;

pub(crate) enum ProducerBackend {
    Kafka(FutureProducer<KafkaContext>),
    Fake(KafkaFake),
}

pub(crate) struct ProducerSettings {
    pub(crate) serializer: Arc<dyn MessageSerializer>,
    pub(crate) services: Arc<Services>,
    pub(crate) async_mode: bool,
    pub(crate) flush_retries: u32,
    pub(crate) flush_timeout: Duration,
    pub(crate) flush_callback: Option<FlushCallback>,
    pub(crate) delivery_report: Option<crate::context::DeliveryReportCallback>,
}

#[derive(Default)]
struct Pending {
    deliveries: Vec<(DeliveryFuture, Message)>,
    messages: Vec<Message>,
}

struct Inner {
    backend: ProducerBackend,
    settings: ProducerSettings,
    pending: Mutex<Pending>,
    transaction_initialized: AtomicBool,
}

impl Drop for Inner {
    fn drop(&mut self) {
        if let (true, ProducerBackend::Kafka(producer)) = (self.settings.async_mode, &self.backend) {
            let timeout = self.settings.flush_timeout * self.settings.flush_retries.max(1);

            if let Err(error) = producer.flush(timeout) {
                tracing::error!(target: "laravel_kafka", %error, "Unable to flush the async producer");
            }
        }
    }
}

/// A Kafka producer. Build one with [`ProducerBuilder::build`], or send a single message
/// with [`ProducerBuilder::send`].
///
/// Producers are cheap to clone, and every clone uses the same connection.
#[derive(Clone)]
pub struct Producer {
    inner: Arc<Inner>,
}

impl Producer {
    pub(crate) fn new(backend: ProducerBackend, settings: ProducerSettings) -> Self {
        Self {
            inner: Arc::new(Inner {
                backend,
                settings,
                pending: Mutex::new(Pending::default()),
                transaction_initialized: AtomicBool::new(false),
            }),
        }
    }

    /// Publish a message. Unless the producer is async, this waits for the message to be delivered.
    pub async fn produce(&self, message: Message) -> Result<()> {
        let settings = &self.inner.settings;

        let producer = match &self.inner.backend {
            ProducerBackend::Fake(fake) => {
                crate::events::dispatch(PublishingMessage {
                    message: message.clone(),
                })
                .await;
                fake.record_published(message.clone());
                crate::events::dispatch(MessagePublished {
                    message: message.clone(),
                })
                .await;
                self.inner.pending.lock().await.messages.push(message);
                return self.flush().await;
            }
            ProducerBackend::Kafka(producer) => producer,
        };

        crate::events::dispatch(PublishingMessage {
            message: message.clone(),
        })
        .await;

        let topic = message
            .topic_name()
            .ok_or_else(|| Error::InvalidArgument("The message topic is not set. Use `on_topic` to set it.".into()))?
            .to_owned();

        // Every published message gets a new identifier, replacing any identifier already set.
        let mut message = message;
        message.headers_mut().insert(
            settings.services.config.message_id_key.clone(),
            uuid::Uuid::new_v4().to_string(),
        );

        let serialized = settings.serializer.serialize(&message).await?;

        let delivery = enqueue(
            producer,
            &topic,
            &message,
            serialized.key.as_deref(),
            serialized.payload.as_deref(),
        )
        .await?;

        crate::events::dispatch(MessagePublished {
            message: message.clone(),
        })
        .await;

        {
            let mut pending = self.inner.pending.lock().await;
            pending.deliveries.push((delivery, message.clone()));

            if settings.flush_callback.is_some() {
                pending.messages.push(message);
            }
        }

        if settings.async_mode {
            return Ok(());
        }

        self.flush().await
    }

    /// Wait for the delivery of the published messages, retrying when the flush times out.
    pub async fn flush(&self) -> Result<()> {
        let settings = &self.inner.settings;
        let pending = std::mem::take(&mut *self.inner.pending.lock().await);
        let delivery_report = settings.delivery_report.clone();

        for (delivery, message) in pending.deliveries {
            if let Err(error) = self
                .wait_for_delivery(delivery, &message, delivery_report.as_ref())
                .await
            {
                crate::events::dispatch(CouldNotPublishMessage {
                    error_code: error.kafka_error_code().map(|code| code as i32),
                    message: error.to_string(),
                })
                .await;

                return Err(error);
            }
        }

        if !pending.messages.is_empty()
            && let Some(callback) = &settings.flush_callback
        {
            callback(&pending.messages);
        }

        Ok(())
    }

    async fn wait_for_delivery(
        &self,
        mut delivery: DeliveryFuture,
        message: &Message,
        delivery_report: Option<&crate::context::DeliveryReportCallback>,
    ) -> Result<()> {
        let settings = &self.inner.settings;
        let sleep = Duration::from_millis(settings.services.config.flush_retry_sleep_in_ms);
        let attempts = settings.flush_retries.max(1);
        let topic = message.topic_name().unwrap_or_default().to_owned();

        for attempt in 1..=attempts {
            match tokio::time::timeout(settings.flush_timeout, &mut delivery).await {
                Ok(Ok(Ok(delivered))) => {
                    if let Some(callback) = delivery_report {
                        callback(&DeliveryReport {
                            topic,
                            partition: delivered.partition,
                            offset: delivered.offset,
                            error: None,
                        });
                    }

                    return Ok(());
                }
                Ok(Ok(Err((error, _)))) => {
                    if let Some(callback) = delivery_report {
                        callback(&DeliveryReport {
                            topic,
                            partition: message.partition().unwrap_or(-1),
                            offset: -1,
                            error: Some(error.to_string()),
                        });
                    }

                    return Err(could_not_publish(&error));
                }
                Ok(Err(_canceled)) => {
                    return Err(Error::CouldNotPublishMessage {
                        message: "The producer was closed before the message was delivered.".into(),
                        code: None,
                    });
                }
                Err(_elapsed) if attempt < attempts => tokio::time::sleep(sleep).await,
                Err(_elapsed) => {}
            }
        }

        Err(Error::CouldNotPublishMessage {
            message: RDKafkaErrorCode::OperationTimedOut.to_string(),
            code: Some(RDKafkaErrorCode::OperationTimedOut),
        })
    }

    /// Begin a transaction, initializing transactions on the first call. The producer must be
    /// built with [`ProducerBuilder::with_transactional_id`].
    pub async fn begin_transaction(&self, timeout: Duration) -> Result<()> {
        let ProducerBackend::Kafka(producer) = &self.inner.backend else {
            return Ok(());
        };

        let producer = producer.clone();
        let initialize = !self.inner.transaction_initialized.load(Ordering::SeqCst);

        let result = run_blocking(move || {
            if initialize {
                producer.init_transactions(timeout)?;
            }

            producer.begin_transaction()
        })
        .await;

        if result.is_ok() && initialize {
            self.inner.transaction_initialized.store(true, Ordering::SeqCst);
        }

        result.map_err(|error| self.transaction_error(error))
    }

    /// Commit the current transaction.
    pub async fn commit_transaction(&self, timeout: Duration) -> Result<()> {
        let ProducerBackend::Kafka(producer) = &self.inner.backend else {
            return Ok(());
        };

        let producer = producer.clone();

        run_blocking(move || producer.commit_transaction(timeout))
            .await
            .map_err(|error| self.transaction_error(error))
    }

    /// Abort the current transaction.
    pub async fn abort_transaction(&self, timeout: Duration) -> Result<()> {
        let ProducerBackend::Kafka(producer) = &self.inner.backend else {
            return Ok(());
        };

        let producer = producer.clone();

        run_blocking(move || producer.abort_transaction(timeout))
            .await
            .map_err(|error| self.transaction_error(error))
    }

    fn transaction_error(&self, error: KafkaError) -> Error {
        if let KafkaError::Transaction(transaction_error) = &error {
            if transaction_error.is_retriable() {
                return Error::TransactionShouldBeRetried(error);
            }

            if transaction_error.txn_requires_abort() {
                return Error::TransactionShouldBeAborted(error);
            }
        }

        self.inner.transaction_initialized.store(false, Ordering::SeqCst);

        Error::TransactionFatal(error)
    }

    /// The underlying `rdkafka` producer. `None` when Kafka is faked.
    pub fn kafka_producer(&self) -> Option<&FutureProducer<KafkaContext>> {
        match &self.inner.backend {
            ProducerBackend::Kafka(producer) => Some(producer),
            ProducerBackend::Fake(_) => None,
        }
    }
}

fn could_not_publish(error: &KafkaError) -> Error {
    Error::CouldNotPublishMessage {
        message: error.to_string(),
        code: error.rdkafka_error_code(),
    }
}

/// Enqueue a message, waiting while the producer queue is full, like the RD_KAFKA_MSG_F_BLOCK
/// flag used by the PHP package.
async fn enqueue(
    producer: &FutureProducer<KafkaContext>,
    topic: &str,
    message: &Message,
    key: Option<&[u8]>,
    payload: Option<&[u8]>,
) -> Result<DeliveryFuture> {
    let mut record: FutureRecord<'_, [u8], [u8]> = FutureRecord::to(topic).headers(owned_headers(message.headers()));

    if let Some(partition) = message.partition() {
        record = record.partition(partition);
    }

    if let Some(key) = key {
        record = record.key(key);
    }

    if let Some(payload) = payload {
        record = record.payload(payload);
    }

    loop {
        match producer.send_result(record) {
            Ok(delivery) => return Ok(delivery),
            Err((KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull), returned)) => {
                record = returned;
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Err((error, _)) => return Err(could_not_publish(&error)),
        }
    }
}

async fn run_blocking<T, F>(operation: F) -> std::result::Result<T, KafkaError>
where
    F: FnOnce() -> std::result::Result<T, KafkaError> + Send + 'static,
    T: Send + 'static,
{
    tokio::task::spawn_blocking(operation)
        .await
        .unwrap_or(Err(KafkaError::Canceled))
}
