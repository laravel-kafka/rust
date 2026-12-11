//! Publishing messages.

mod deliveries;
mod pending;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::producer::{BaseRecord, Producer as _, ThreadedProducer};
use tokio::sync::oneshot;

pub(crate) use deliveries::Deliveries;
pub use deliveries::DeliveryOpaque;
pub use pending::PendingMessage;

use crate::config::ProducerSettings;
use crate::context::KafkaContext;
use crate::error::{Error, Result};
use crate::events::{CouldNotPublishMessage, MessagePublished, PublishingMessage};
use crate::message::{Message, owned_headers};
use crate::serializers::MessageSerializer;
use crate::testing::KafkaFake;

pub(crate) enum ProducerBackend {
    Kafka(Arc<ThreadedProducer<KafkaContext>>, Arc<Deliveries>),
    Fake(KafkaFake),
}

struct Inner {
    connection: String,
    backend: ProducerBackend,
    serializer: Arc<dyn MessageSerializer>,
    flush_timeout: Duration,
    flush_retries: u32,
    flush_retry_sleep: Duration,
    transaction_initialized: AtomicBool,
}

impl Drop for Inner {
    /// Messages are usually flushed at the flush points of the application. This is a last
    /// resort for producers dropped with messages still queued.
    fn drop(&mut self) {
        if let ProducerBackend::Kafka(producer, _) = &self.backend
            && producer.in_flight_count() > 0
            && let Err(error) = flush_queue(producer, self.flush_timeout * self.flush_retries.max(1))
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
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                connection: connection.to_owned(),
                backend,
                serializer,
                flush_timeout: Duration::from_millis(settings.flush_timeout_ms),
                flush_retries: settings.flush_retries,
                flush_retry_sleep: Duration::from_millis(settings.flush_retry_sleep_ms),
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
        self.queue(message, serializer, None).await
    }

    /// Publish a message and wait for its delivery, flushing the producer so it is sent right
    /// away. The delivery failure of this message is returned, while the failures of other
    /// queued messages are left for the next [`Producer::flush`].
    pub async fn produce_sync(&self, message: Message, serializer: Option<Arc<dyn MessageSerializer>>) -> Result<()> {
        let ProducerBackend::Kafka(_, deliveries) = &self.inner.backend else {
            return self.queue(message, serializer, None).await;
        };

        let (sender, mut delivery) = oneshot::channel();
        self.queue(message, serializer, Some(sender)).await?;

        let flushed = self.flush_queue().await;
        deliveries.settle().await;

        let result = match delivery.try_recv() {
            Ok(result) => result,
            Err(_) => Err(flushed.err().unwrap_or_else(timed_out)),
        };

        if let Err(error) = &result {
            self.could_not_publish(error).await;
        }

        result
    }

    async fn queue(
        &self,
        message: Message,
        serializer: Option<Arc<dyn MessageSerializer>>,
        waiter: Option<oneshot::Sender<Result<()>>>,
    ) -> Result<()> {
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
            ProducerBackend::Kafka(producer, deliveries) => {
                let serialized = serializer
                    .unwrap_or_else(|| self.inner.serializer.clone())
                    .serialize(&message)
                    .await?;

                let opaque = Box::new(DeliveryOpaque {
                    message_id: deliveries
                        .dispatches_events()
                        .then(|| message.message_id().map(str::to_owned))
                        .flatten(),
                    waiter,
                });

                enqueue(
                    producer,
                    &topic,
                    &message,
                    serialized.key.as_deref(),
                    serialized.payload.as_deref(),
                    opaque,
                )
                .await?;
            }
        }

        crate::events::dispatch(MessagePublished { message, connection }).await;

        Ok(())
    }

    /// Wait until every queued message is delivered, retrying when the flush times out.
    ///
    /// The delivery of each message is dispatched as a
    /// [`MessageDelivered`](crate::events::MessageDelivered) or a
    /// [`MessageDeliveryFailed`](crate::events::MessageDeliveryFailed) event, and reported to
    /// the delivery report callback of the connection, as soon as Kafka acknowledges it. Once
    /// every message is settled and its events dispatched, the first delivery failure since the
    /// last flush is returned.
    pub async fn flush(&self) -> Result<()> {
        let ProducerBackend::Kafka(_, deliveries) = &self.inner.backend else {
            return Ok(());
        };

        let flushed = self.flush_queue().await;
        deliveries.settle().await;

        match deliveries.take_failure().or(flushed.err()) {
            None => Ok(()),
            Some(error) => {
                self.could_not_publish(&error).await;
                Err(error)
            }
        }
    }

    /// Flush librdkafka's queue, retrying when the flush times out.
    async fn flush_queue(&self) -> Result<()> {
        let ProducerBackend::Kafka(producer, _) = &self.inner.backend else {
            return Ok(());
        };

        let attempts = self.inner.flush_retries.max(1);

        for attempt in 1..=attempts {
            let producer = producer.clone();
            let timeout = self.inner.flush_timeout;

            match run_blocking(move || flush_queue(&producer, timeout)).await {
                Ok(()) => return Ok(()),
                Err(KafkaError::Flush(RDKafkaErrorCode::OperationTimedOut)) if attempt < attempts => {
                    tokio::time::sleep(self.inner.flush_retry_sleep).await;
                }
                Err(KafkaError::Flush(RDKafkaErrorCode::OperationTimedOut)) => {}
                Err(error) => return Err(could_not_publish(&error)),
            }
        }

        Err(timed_out())
    }

    async fn could_not_publish(&self, error: &Error) {
        crate::events::dispatch(CouldNotPublishMessage {
            error_code: error.kafka_error_code().map(|code| code as i32),
            message: error.to_string(),
            connection: self.inner.connection.clone(),
        })
        .await;
    }

    /// Settle the deliveries of the messages a transaction abort purged, so their failures are
    /// not returned by the next flush.
    pub(crate) async fn discard_failures(&self) {
        if let ProducerBackend::Kafka(_, deliveries) = &self.inner.backend {
            let _ = self.flush_queue().await;
            deliveries.settle().await;
            deliveries.take_failure();
        }
    }

    /// Begin a transaction, initializing transactions on the first call. The connection must
    /// set a `transactional.id` in its producer options. Prefer
    /// [`Connection::transaction`](crate::Connection::transaction).
    pub async fn begin_transaction(&self, timeout: Duration) -> Result<()> {
        let ProducerBackend::Kafka(producer, _) = &self.inner.backend else {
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
        let ProducerBackend::Kafka(producer, _) = &self.inner.backend else {
            return Ok(());
        };

        let producer = producer.clone();

        // Flushing first sends the messages right away, instead of waiting for `linger.ms`.
        run_blocking(move || {
            flush_queue(&producer, timeout)?;
            producer.commit_transaction(timeout)
        })
        .await
        .map_err(|error| self.transaction_error(error))
    }

    /// Abort the current transaction.
    pub async fn abort_transaction(&self, timeout: Duration) -> Result<()> {
        let ProducerBackend::Kafka(producer, _) = &self.inner.backend else {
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
    pub fn kafka_producer(&self) -> Option<&ThreadedProducer<KafkaContext>> {
        match &self.inner.backend {
            ProducerBackend::Kafka(producer, _) => Some(producer),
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

fn timed_out() -> Error {
    Error::CouldNotPublishMessage {
        message: RDKafkaErrorCode::OperationTimedOut.to_string(),
        code: Some(RDKafkaErrorCode::OperationTimedOut),
    }
}

/// Wait until every queued message is delivered, and its delivery report handled.
///
/// librdkafka ignores `linger.ms` while flushing, so the messages are sent right away. The
/// producer reports deliveries as events, served by its polling thread, so `rd_kafka_flush`
/// only waits for the count of messages to reach zero, which happens once their delivery
/// reports are handled. The flush of rdkafka is not used, because it polls in slices of up to
/// 100ms that last until the slice ends.
fn flush_queue(producer: &ThreadedProducer<KafkaContext>, timeout: Duration) -> std::result::Result<(), KafkaError> {
    let timeout = i32::try_from(timeout.as_millis()).unwrap_or(i32::MAX);

    // SAFETY: the pointer is the live producer handle owned by `producer`.
    match unsafe { rdkafka::bindings::rd_kafka_flush(producer.client().native_ptr(), timeout) } {
        rdkafka::types::RDKafkaRespErr::RD_KAFKA_RESP_ERR_NO_ERROR => Ok(()),
        error => Err(KafkaError::Flush(error.into())),
    }
}

/// Enqueue a message, waiting while the producer queue is full, like the RD_KAFKA_MSG_F_BLOCK
/// flag used by the PHP package.
async fn enqueue(
    producer: &ThreadedProducer<KafkaContext>,
    topic: &str,
    message: &Message,
    key: Option<&[u8]>,
    payload: Option<&[u8]>,
    opaque: Box<DeliveryOpaque>,
) -> Result<()> {
    let mut record: BaseRecord<'_, [u8], [u8], Box<DeliveryOpaque>> =
        BaseRecord::with_opaque_to(topic, opaque).headers(owned_headers(message.headers()));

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
        match producer.send(record) {
            Ok(()) => return Ok(()),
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
