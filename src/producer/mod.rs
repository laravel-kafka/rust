//! Publishing messages.

mod pending;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::producer::{DeliveryFuture, FutureProducer, FutureRecord, Producer as _};
use tokio::sync::Mutex;

pub use pending::PendingMessage;

use crate::config::ProducerSettings;
use crate::context::{DeliveryReport, DeliveryReportCallback, KafkaContext};
use crate::error::{Error, Result};
use crate::events::{
    CouldNotPublishMessage, MessageDelivered, MessageDeliveryFailed, MessagePublished, PublishingMessage,
};
use crate::message::{Message, owned_headers};
use crate::serializers::MessageSerializer;
use crate::testing::KafkaFake;

pub(crate) enum ProducerBackend {
    Kafka(FutureProducer<KafkaContext>),
    Fake(KafkaFake),
}

struct Inner {
    connection: String,
    backend: ProducerBackend,
    serializer: Arc<dyn MessageSerializer>,
    flush_timeout: Duration,
    flush_retries: u32,
    flush_retry_sleep: Duration,
    delivery_report: Option<DeliveryReportCallback>,
    pending: Mutex<Vec<(DeliveryFuture, Message)>>,
    transaction_initialized: AtomicBool,
}

impl Drop for Inner {
    /// Messages are usually flushed at the flush points of the application. This is a last
    /// resort for producers dropped with messages still queued.
    fn drop(&mut self) {
        if let ProducerBackend::Kafka(producer) = &self.backend
            && producer.in_flight_count() > 0
            && let Err(error) = producer.flush(self.flush_timeout * self.flush_retries.max(1))
        {
            tracing::error!(target: "laravel_kafka", connection = self.connection, %error, "Unable to flush the producer");
        }
    }
}

/// The producer of a connection. Every connection has a single producer, created on first use
/// and shared by every message published through it. Get it with
/// [`Connection::producer`](crate::Connection::producer).
///
/// Producers are cheap to clone, and every clone uses the same librdkafka producer.
#[derive(Clone)]
pub struct Producer {
    inner: Arc<Inner>,
}

impl Producer {
    pub(crate) fn new(
        connection: &str,
        backend: ProducerBackend,
        serializer: Arc<dyn MessageSerializer>,
        settings: &ProducerSettings,
        delivery_report: Option<DeliveryReportCallback>,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                connection: connection.to_owned(),
                backend,
                serializer,
                flush_timeout: Duration::from_millis(settings.flush_timeout_ms),
                flush_retries: settings.flush_retries,
                flush_retry_sleep: Duration::from_millis(settings.flush_retry_sleep_ms),
                delivery_report,
                pending: Mutex::new(Vec::new()),
                transaction_initialized: AtomicBool::new(false),
            }),
        }
    }

    /// The name of the connection of this producer.
    pub fn connection_name(&self) -> &str {
        &self.inner.connection
    }

    /// Queue a message on the producer. It is delivered in the background, and [`Producer::flush`]
    /// waits for its delivery. The serializer of the connection is used, unless one is given.
    pub async fn produce(&self, message: Message, serializer: Option<Arc<dyn MessageSerializer>>) -> Result<()> {
        let connection = self.inner.connection.clone();
        let topic = message
            .topic_name()
            .ok_or_else(|| {
                Error::InvalidArgument(
                    "The message can not be published without a topic. Use the `on_topic` method to set one.".into(),
                )
            })?
            .to_owned();

        crate::events::dispatch(PublishingMessage {
            message: message.clone(),
            connection: connection.clone(),
        })
        .await;

        match &self.inner.backend {
            ProducerBackend::Fake(fake) => fake.record_published(message.clone()),
            ProducerBackend::Kafka(producer) => {
                let serialized = serializer
                    .unwrap_or_else(|| self.inner.serializer.clone())
                    .serialize(&message)
                    .await?;

                let delivery = enqueue(
                    producer,
                    &topic,
                    &message,
                    serialized.key.as_deref(),
                    serialized.payload.as_deref(),
                )
                .await?;

                self.inner.pending.lock().await.push((delivery, message.clone()));
            }
        }

        crate::events::dispatch(MessagePublished { message, connection }).await;

        Ok(())
    }

    /// Wait until every queued message is delivered, retrying when the flush times out.
    ///
    /// The delivery of each message is dispatched as a [`MessageDelivered`] or a
    /// [`MessageDeliveryFailed`] event, and reported to the delivery report callback of the
    /// connection. The first failure is returned once every message is settled.
    pub async fn flush(&self) -> Result<()> {
        let pending = std::mem::take(&mut *self.inner.pending.lock().await);
        let mut failure = None;

        for (delivery, message) in pending {
            if let Err(error) = self.wait_for_delivery(delivery, &message).await {
                failure.get_or_insert(error);
            }
        }

        match failure {
            None => Ok(()),
            Some(error) => {
                crate::events::dispatch(CouldNotPublishMessage {
                    error_code: error.kafka_error_code().map(|code| code as i32),
                    message: error.to_string(),
                    connection: self.inner.connection.clone(),
                })
                .await;

                Err(error)
            }
        }
    }

    async fn wait_for_delivery(&self, mut delivery: DeliveryFuture, message: &Message) -> Result<()> {
        let inner = &self.inner;
        let topic = message.topic_name().unwrap_or_default().to_owned();
        let attempts = inner.flush_retries.max(1);

        for attempt in 1..=attempts {
            match tokio::time::timeout(inner.flush_timeout, &mut delivery).await {
                Ok(Ok(Ok(delivered))) => {
                    self.report(DeliveryReport {
                        topic: topic.clone(),
                        partition: delivered.partition,
                        offset: delivered.offset,
                        error: None,
                    });

                    crate::events::dispatch(MessageDelivered {
                        topic,
                        partition: delivered.partition,
                        offset: delivered.offset,
                        key: key_bytes(message),
                        message_identifier: message.message_id().map(str::to_owned),
                        connection: inner.connection.clone(),
                    })
                    .await;

                    return Ok(());
                }
                Ok(Ok(Err((error, _)))) => {
                    let error = could_not_publish(&error);
                    self.delivery_failed(message, &error).await;
                    return Err(error);
                }
                Ok(Err(_canceled)) => {
                    let error = Error::CouldNotPublishMessage {
                        message: "The producer was closed before the message was delivered.".into(),
                        code: None,
                    };
                    self.delivery_failed(message, &error).await;
                    return Err(error);
                }
                Err(_elapsed) if attempt < attempts => tokio::time::sleep(inner.flush_retry_sleep).await,
                Err(_elapsed) => {}
            }
        }

        let error = Error::CouldNotPublishMessage {
            message: RDKafkaErrorCode::OperationTimedOut.to_string(),
            code: Some(RDKafkaErrorCode::OperationTimedOut),
        };
        self.delivery_failed(message, &error).await;

        Err(error)
    }

    async fn delivery_failed(&self, message: &Message, error: &Error) {
        let topic = message.topic_name().unwrap_or_default().to_owned();

        self.report(DeliveryReport {
            topic: topic.clone(),
            partition: message.partition().unwrap_or(-1),
            offset: -1,
            error: Some(error.to_string()),
        });

        crate::events::dispatch(MessageDeliveryFailed {
            topic,
            partition: message.partition(),
            key: key_bytes(message),
            payload: serde_json::to_vec(message.body()).ok(),
            headers: message.headers().clone(),
            error_code: error.kafka_error_code().map(|code| code as i32),
            error: error.to_string(),
            message_identifier: message.message_id().map(str::to_owned),
            connection: self.inner.connection.clone(),
        })
        .await;
    }

    fn report(&self, report: DeliveryReport) {
        if let Some(callback) = &self.inner.delivery_report {
            callback(&report);
        }
    }

    /// Begin a transaction, initializing transactions on the first call. The connection must
    /// set a `transactional.id` in its producer options. Prefer
    /// [`Connection::transaction`](crate::Connection::transaction).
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

fn key_bytes(message: &Message) -> Option<Vec<u8>> {
    message.key().map(crate::serializers::encode_key)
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

pub(crate) async fn run_blocking<T, F>(operation: F) -> std::result::Result<T, KafkaError>
where
    F: FnOnce() -> std::result::Result<T, KafkaError> + Send + 'static,
    T: Send + 'static,
{
    tokio::task::spawn_blocking(operation)
        .await
        .unwrap_or(Err(KafkaError::Canceled))
}
