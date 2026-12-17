//! Publishing messages.

mod deliveries;
mod pending;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::producer::{BaseRecord, Producer as _, ThreadedProducer};
use tokio::sync::oneshot;

pub use deliveries::DeliveryOpaque;
pub(crate) use deliveries::{Deliveries, Delivery, HandlingAttempt, Undelivered};
pub use pending::PendingMessage;

use crate::config::ProducerSettings;
use crate::context::KafkaContext;
use crate::error::{Error, Result};
use crate::events::{MessagePublished, PublishingFailed, PublishingMessage};
use crate::message::{Message, owned_headers};
use crate::serializers::MessageSerializer;
use crate::testing::KafkaFake;

const FLUSH_SLICE: Duration = Duration::from_millis(10);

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
    /// How long transaction calls wait for Kafka, unless they are given a timeout.
    transaction_timeout: Duration,
    transaction_initialized: AtomicBool,
    /// Whether the producer has a `transactional.id`, so it only publishes inside transactions.
    transactional: bool,
    /// Whether a transaction was begun, and its commit or abort not started yet.
    in_transaction: Arc<AtomicBool>,
    fatal_error: AtomicBool,
}

impl Drop for Inner {
    /// Messages are usually flushed at the flush points of the application. This is a last
    /// resort for producers dropped with messages still queued.
    fn drop(&mut self) {
        // librdkafka can't deliver anything after a fatal error, so there is nothing to wait for.
        if let ProducerBackend::Kafka(producer, _) = &self.backend
            && !self.fatal_error.load(Ordering::SeqCst)
            && producer.client().fatal_error().is_none()
            && producer.in_flight_count() > 0
            && let Err(error) = flush_until(producer, self.flush_timeout * self.flush_retries.max(1), || false)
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
        transactional: bool,
    ) -> Self {
        let in_transaction = match &backend {
            ProducerBackend::Fake(fake) => fake.transaction_state(connection),
            ProducerBackend::Kafka(..) => Arc::default(),
        };

        Self {
            inner: Arc::new(Inner {
                connection: connection.to_owned(),
                backend,
                serializer,
                flush_timeout: Duration::from_millis(settings.flush_timeout_ms),
                flush_retries: settings.flush_retries,
                flush_retry_sleep: Duration::from_millis(settings.flush_retry_sleep_ms),
                transaction_timeout: Duration::from_millis(settings.transaction_timeout_ms),
                transaction_initialized: AtomicBool::new(false),
                transactional,
                in_transaction,
                fatal_error: AtomicBool::new(false),
            }),
        }
    }

    /// The name of the connection of this producer.
    pub fn connection_name(&self) -> &str {
        &self.inner.connection
    }

    /// Whether the producer hit a fatal error, such as being fenced off by a newer producer
    /// using the same `transactional.id`, after which librdkafka can't use it anymore. The
    /// connection then replaces it with a new producer, the next time
    /// [`Connection::producer`](crate::Connection::producer) is called.
    pub fn has_fatal_error(&self) -> bool {
        match &self.inner.backend {
            ProducerBackend::Kafka(producer, _) => {
                self.inner.fatal_error.load(Ordering::SeqCst) || producer.client().fatal_error().is_some()
            }
            ProducerBackend::Fake(_) => false,
        }
    }

    /// How long the transaction methods wait for Kafka when they are given no timeout: the
    /// `transaction_timeout_ms` of the producer settings of the connection.
    pub fn transaction_timeout(&self) -> Duration {
        self.inner.transaction_timeout
    }

    /// Whether both producers are clones of the same producer.
    pub(crate) fn same_as(&self, other: &Producer) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
    }

    #[cfg(test)]
    pub(crate) fn downgrade(&self) -> std::sync::Weak<impl Sized + use<>> {
        Arc::downgrade(&self.inner)
    }

    /// Queue a message on the producer. It is delivered in the background, and [`Producer::flush`]
    /// waits for its delivery. The serializer of the connection is used, unless one is given.
    ///
    /// A producer with a `transactional.id` returns [`Error::TransactionRequired`] outside of a
    /// transaction, as Kafka only accepts its messages inside one.
    pub async fn produce(&self, message: Message, serializer: Option<Arc<dyn MessageSerializer>>) -> Result<()> {
        self.queue(message, serializer, None).await
    }

    /// Publish a message and wait for its delivery, flushing the producer so it is sent right
    /// away instead of after `linger.ms`. This returns once Kafka acknowledged this message and
    /// its delivery events are dispatched, with the delivery failure of this message only, as an
    /// [`Error::MessageNotDelivered`], which is not reported. The failures of other queued
    /// messages are left for the next [`Producer::flush`].
    pub async fn produce_sync(&self, message: Message, serializer: Option<Arc<dyn MessageSerializer>>) -> Result<()> {
        let ProducerBackend::Kafka(_, deliveries) = &self.inner.backend else {
            return self.queue(message, serializer, None).await;
        };

        let (sender, receiver) = oneshot::channel();
        let mut delivery = PendingDelivery {
            receiver: Some(receiver),
            result: None,
            deliveries,
        };

        self.queue(message, serializer, Some(sender)).await?;

        let delivered = StopOnDrop(Arc::new(AtomicBool::new(false)));
        let stop = delivered.0.clone();

        let timeout = tokio::select! {
            () = delivery.wait() => None,
            flushed = self.flush_until(move || stop.load(Ordering::SeqCst)) => {
                delivery.try_take();
                flushed.err()
            }
        };

        drop(delivered);
        deliveries.settle(false).await;

        if let Some(Err(error)) = &delivery.result {
            self.publishing_failed(error).await;
        }

        match delivery.finish() {
            Some(result) => result,
            None => {
                let error = timeout.unwrap_or_else(timed_out);
                self.publishing_failed(&error).await;
                Err(error)
            }
        }
    }

    async fn queue(
        &self,
        message: Message,
        serializer: Option<Arc<dyn MessageSerializer>>,
        waiter: Option<oneshot::Sender<Delivery>>,
    ) -> Result<()> {
        // Checked before the publishing event, so no event claims the message is being published.
        if self.inner.transactional && !self.inner.in_transaction.load(Ordering::SeqCst) {
            return Err(Error::TransactionRequired {
                connection: self.inner.connection.clone(),
            });
        }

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

                // Messages published inside a transaction are not tracked by the attempt of a
                // consumer, as committing the transaction fails when one of them is not delivered.
                let attempt = match self.inner.transactional {
                    true => None,
                    false => HandlingAttempt::current().map(|attempt| attempt.track(self)),
                };

                let queued = enqueue(
                    producer,
                    deliveries,
                    &topic,
                    &message,
                    serialized.key.as_deref(),
                    serialized.payload.as_deref(),
                    waiter,
                    attempt,
                )
                .await;

                if let Err(error) = queued {
                    if error.has_code(RDKafkaErrorCode::Fatal) {
                        self.inner.fatal_error.store(true, Ordering::SeqCst);
                    }

                    return Err(error);
                }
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
    /// every message is settled and its events dispatched, each message Kafka did not deliver
    /// since the last flush is reported to the application's error handler as a
    /// [`MessageNotDelivered`](crate::error::MessageNotDelivered) error, or logged outside an
    /// application, once.
    ///
    /// Only a flush that failed, such as one that timed out while messages were still queued, is
    /// returned, as [`Error::CouldNotPublishMessage`]. A successful flush means every queued
    /// message was handled, not that every message was delivered.
    ///
    /// The delivery failures of messages published by a consumer's handler fail the consumed
    /// message instead, the failures of messages published with
    /// [`publish_sync`](crate::publish_sync()) are returned to their sender, and the failures of
    /// messages published in a transaction fail its commit, so none of them is reported.
    pub async fn flush(&self) -> Result<()> {
        let ProducerBackend::Kafka(_, deliveries) = &self.inner.backend else {
            return Ok(());
        };

        let (flushed, taken) = self.wait_for_deliveries(deliveries, true).await;

        for failure in taken.into_failures() {
            crate::support::report_undelivered(failure);
        }

        if let Err(error) = &flushed {
            self.publishing_failed(error).await;
        }

        flushed
    }

    /// Wait until every message queued so far is delivered, without taking the delivery
    /// failures left for the next flush to report, which may belong to other tasks. Only a flush that
    /// failed, such as one timing out, is returned. Consumers use it for the messages their
    /// handlers publish, whose failures are tracked by the attempt instead.
    pub(crate) async fn flush_tracked(&self) -> Result<()> {
        let ProducerBackend::Kafka(_, deliveries) = &self.inner.backend else {
            return Ok(());
        };

        let (flushed, _) = self.wait_for_deliveries(deliveries, false).await;

        if let Err(error) = &flushed {
            self.publishing_failed(error).await;
        }

        flushed
    }

    /// Wait for the messages queued so far, and for their delivery events, taking the delivery
    /// failures left for the next flush when asked.
    async fn wait_for_deliveries(
        &self,
        deliveries: &Arc<Deliveries>,
        take: bool,
    ) -> (Result<()>, deliveries::TakenFailures) {
        let flushed = match deliveries.begin_flush() {
            Some(generation) => {
                let pending = deliveries.clone();
                self.flush_until(move || pending.flushed(generation)).await
            }
            None => Ok(()),
        };

        // Even an idle producer can have delivery events or unreported failures.
        (flushed, deliveries.settle(take).await)
    }

    async fn flush_until(&self, done: impl Fn() -> bool + Clone + Send + 'static) -> Result<()> {
        let ProducerBackend::Kafka(producer, _) = &self.inner.backend else {
            return Ok(());
        };

        let attempts = self.inner.flush_retries.max(1);

        for attempt in 1..=attempts {
            let producer = producer.clone();
            let timeout = self.inner.flush_timeout;
            let done = done.clone();

            match run_blocking(move || flush_until(&producer, timeout, done)).await {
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

    async fn publishing_failed(&self, error: &Error) {
        crate::events::dispatch(PublishingFailed {
            error_code: error.kafka_error_code().map(|code| code as i32),
            error: error.to_string(),
            connection: self.inner.connection.clone(),
        })
        .await;
    }

    /// Begin a transaction, initializing transactions on the first call. The connection must
    /// set a `transactional.id` in its producer options. Prefer
    /// [`Connection::transaction`](crate::Connection::transaction). Messages can be published
    /// once the transaction began, until its commit or abort starts.
    ///
    /// The transaction methods return [`Error::TransactionShouldBeRetried`],
    /// [`Error::TransactionShouldBeAborted`] or [`Error::TransactionFatal`] as Kafka requires.
    /// Other errors, such as beginning a transaction while another one is running, are returned
    /// as [`Error::Kafka`], as the producer can still be used.
    ///
    /// Initializing transactions waits for the given timeout, or for the
    /// [transaction timeout](Producer::transaction_timeout) of the connection when it is `None`.
    /// Beginning a transaction itself doesn't wait for Kafka.
    pub async fn begin_transaction(&self, timeout: Option<Duration>) -> Result<()> {
        let ProducerBackend::Kafka(producer, _) = &self.inner.backend else {
            self.inner.in_transaction.store(true, Ordering::SeqCst);
            return Ok(());
        };

        if !self.inner.transaction_initialized.load(Ordering::SeqCst) {
            let producer = producer.clone();
            let timeout = timeout.unwrap_or(self.inner.transaction_timeout);

            run_blocking(move || producer.init_transactions(timeout))
                .await
                .map_err(|error| self.transaction_error(error))?;

            self.inner.transaction_initialized.store(true, Ordering::SeqCst);
        }

        let producer = producer.clone();

        run_blocking(move || producer.begin_transaction())
            .await
            .map_err(|error| self.transaction_error(error))?;

        self.inner.in_transaction.store(true, Ordering::SeqCst);

        Ok(())
    }

    /// Commit the current transaction, waiting for the given timeout, or for the
    /// [transaction timeout](Producer::transaction_timeout) of the connection when it is `None`.
    ///
    /// A commit that timed out returns [`Error::TransactionShouldBeRetried`], and keeps running
    /// in librdkafka, so it may still succeed. Call `commit_transaction` again to wait for its
    /// result: librdkafka rejects any other transaction call on this producer until then.
    pub async fn commit_transaction(&self, timeout: Option<Duration>) -> Result<()> {
        let timeout = timeout.unwrap_or(self.inner.transaction_timeout);

        // librdkafka stops accepting messages once the transaction is being committed or
        // aborted, even when that fails.
        self.inner.in_transaction.store(false, Ordering::SeqCst);

        let ProducerBackend::Kafka(producer, _) = &self.inner.backend else {
            return Ok(());
        };

        let producer = producer.clone();

        // Flushing first sends the messages right away, instead of waiting for `linger.ms`.
        run_blocking(move || {
            flush_until(&producer, timeout, || false)?;
            producer.commit_transaction(timeout)
        })
        .await
        .map_err(|error| self.transaction_error(error))
    }

    /// Abort the current transaction, waiting for the given timeout, or for the
    /// [transaction timeout](Producer::transaction_timeout) of the connection when it is `None`.
    /// Like a commit, an abort that timed out keeps running in librdkafka, until
    /// `abort_transaction` is called again.
    pub async fn abort_transaction(&self, timeout: Option<Duration>) -> Result<()> {
        let timeout = timeout.unwrap_or(self.inner.transaction_timeout);

        self.inner.in_transaction.store(false, Ordering::SeqCst);

        let ProducerBackend::Kafka(producer, _) = &self.inner.backend else {
            return Ok(());
        };

        let producer = producer.clone();

        run_blocking(move || producer.abort_transaction(timeout))
            .await
            .map_err(|error| self.transaction_error(error))
    }

    /// Errors that are neither retriable, nor require an abort, nor fatal are returned as they
    /// are, as the producer can still be used.
    fn transaction_error(&self, error: KafkaError) -> Error {
        let fatal = match &error {
            KafkaError::Transaction(transaction_error) if transaction_error.is_retriable() => {
                return Error::TransactionShouldBeRetried(error);
            }
            KafkaError::Transaction(transaction_error) if transaction_error.txn_requires_abort() => {
                return Error::TransactionShouldBeAborted(error);
            }
            KafkaError::Transaction(transaction_error) => transaction_error.is_fatal(),
            // Flushing before a commit fails with a fatal error, rather than a transaction error.
            _ => error.rdkafka_error_code() == Some(RDKafkaErrorCode::Fatal),
        };

        if !fatal {
            return Error::Kafka(error);
        }

        self.inner.fatal_error.store(true, Ordering::SeqCst);
        self.inner.transaction_initialized.store(false, Ordering::SeqCst);
        self.inner.in_transaction.store(false, Ordering::SeqCst);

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

/// The delivery of a message published synchronously. When the caller stops waiting, a failure
/// it did not return is kept for the next flush to report.
struct PendingDelivery<'a> {
    receiver: Option<oneshot::Receiver<Delivery>>,
    result: Option<Result<()>>,
    deliveries: &'a Deliveries,
}

impl PendingDelivery<'_> {
    /// Wait for the delivery report. The receiver is cancel safe, so this can lose a race.
    async fn wait(&mut self) {
        if let Some(receiver) = self.receiver.as_mut() {
            let result = match receiver.await {
                Ok(delivery) => delivery.map_err(Error::from),
                Err(_) => Err(not_reported()),
            };
            self.receiver = None;
            self.result = Some(result);
        }
    }

    fn try_take(&mut self) {
        if let Some(delivery) = self.receiver.as_mut().and_then(|receiver| receiver.try_recv().ok()) {
            self.receiver = None;
            self.result = Some(delivery.map_err(Error::from));
        }
    }

    fn finish(mut self) -> Option<Result<()>> {
        self.result.take()
    }
}

impl Drop for PendingDelivery<'_> {
    fn drop(&mut self) {
        if let Some(mut receiver) = self.receiver.take() {
            // Closing first makes a later delivery report record its failure itself.
            receiver.close();

            if let Ok(Err(failure)) = receiver.try_recv() {
                self.deliveries.record_failure(failure);
            }
        }

        if let Some(Err(Error::MessageNotDelivered(failure))) = self.result.take() {
            self.deliveries.record_failure(*failure);
        }
    }
}

struct Unsent<'a> {
    deliveries: &'a Deliveries,
    generation: Option<u64>,
}

impl Drop for Unsent<'_> {
    fn drop(&mut self) {
        self.deliveries.not_sent(self.generation.take());
    }
}

/// Stops the flush of a message published synchronously, once it is delivered or the caller
/// stops waiting.
struct StopOnDrop(Arc<AtomicBool>);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

fn could_not_publish(error: &KafkaError) -> Error {
    Error::CouldNotPublishMessage {
        message: error.to_string(),
        code: error.rdkafka_error_code(),
    }
}

fn not_reported() -> Error {
    Error::CouldNotPublishMessage {
        message: "The producer was closed before the message was delivered.".into(),
        code: None,
    }
}

fn timed_out() -> Error {
    Error::CouldNotPublishMessage {
        message: RDKafkaErrorCode::OperationTimedOut.to_string(),
        code: Some(RDKafkaErrorCode::OperationTimedOut),
    }
}

/// librdkafka ignores `linger.ms` while flushing, so the messages are sent right away. The
/// producer reports deliveries as events, served by its polling thread, so `rd_kafka_flush`
/// only waits for the count of messages to reach zero, which happens once their delivery
/// reports are handled. It waits in short slices, so the condition is checked while other
/// messages keep the count above zero. The flush of rdkafka is not used, because it polls in
/// slices of up to 100ms that last until the slice ends.
fn flush_until(
    producer: &ThreadedProducer<KafkaContext>,
    timeout: Duration,
    done: impl Fn() -> bool,
) -> std::result::Result<(), KafkaError> {
    let deadline = Instant::now() + timeout;

    loop {
        if done() {
            return Ok(());
        }

        let remaining = deadline.saturating_duration_since(Instant::now());

        if remaining.is_zero() {
            return Err(KafkaError::Flush(RDKafkaErrorCode::OperationTimedOut));
        }

        let slice = i32::try_from(remaining.min(FLUSH_SLICE).as_millis()).unwrap_or(i32::MAX);

        // SAFETY: the pointer is the live producer handle owned by `producer`.
        match unsafe { rdkafka::bindings::rd_kafka_flush(producer.client().native_ptr(), slice) } {
            rdkafka::types::RDKafkaRespErr::RD_KAFKA_RESP_ERR_NO_ERROR => return Ok(()),
            rdkafka::types::RDKafkaRespErr::RD_KAFKA_RESP_ERR__TIMED_OUT => {}
            error => return Err(KafkaError::Flush(error.into())),
        }
    }
}

/// Enqueue a message, waiting while the producer queue is full, like the RD_KAFKA_MSG_F_BLOCK
/// flag used by the PHP package.
#[allow(clippy::too_many_arguments)]
async fn enqueue(
    producer: &ThreadedProducer<KafkaContext>,
    deliveries: &Deliveries,
    topic: &str,
    message: &Message,
    key: Option<&[u8]>,
    payload: Option<&[u8]>,
    waiter: Option<oneshot::Sender<Delivery>>,
    attempt: Option<std::sync::Weak<deliveries::HandlingAttemptFailure>>,
) -> Result<()> {
    // The message counts as pending from here, until librdkafka accepts it and reports its
    // delivery. It stops counting when it is refused, or when the caller stops waiting while the
    // queue is full.
    let opaque = deliveries.opaque(message, waiter, attempt);
    let mut unsent = Unsent {
        deliveries,
        generation: opaque.generation(),
    };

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
            Ok(()) => {
                unsent.generation = None;
                return Ok(());
            }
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
