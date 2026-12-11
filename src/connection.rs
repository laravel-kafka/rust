//! Connections to Kafka clusters.

use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use rdkafka::consumer::{BaseConsumer, Consumer as _};
use rdkafka::topic_partition_list::{Offset as RdOffset, TopicPartitionList};

use crate::config::{ConnectionConfig, Options, client_config};
use crate::consumer::ConsumerBuilder;
use crate::context::{ConfigCallbacks, ConsumerEvents, DeliveryReport, KafkaContext};
use crate::error::{Error, Result};
use crate::events::{KafkaErrorOccurred, StatisticsReported};
use crate::factory::Services;
use crate::producer::{Deliveries, PendingMessage, Producer, ProducerBackend, run_blocking};
use crate::testing;

struct Inner {
    name: String,
    config: ConnectionConfig,
    services: Arc<Services>,
    callbacks: Mutex<ConfigCallbacks>,
    producer: Mutex<Option<Producer>>,
    in_transaction: AtomicBool,
}

/// A connection to a Kafka cluster, configured by a [`ConnectionConfig`]. Get one with
/// [`crate::connection()`], or [`crate::default_connection()`].
///
/// Every connection has a single producer, created on first use and shared by every message
/// published through it. Connections are cheap to clone, and every clone shares the producer.
///
/// ```no_run
/// use laravel_kafka as kafka;
///
/// # async fn run() -> laravel_kafka::Result<()> {
/// kafka::connection("analytics")
///     .publish("page-views")
///     .with_body(serde_json::json!({"path": "/"}))
///     .send()
///     .await?;
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct Connection {
    inner: Arc<Inner>,
}

/// How far behind a consumer group is on a partition.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PartitionLag {
    pub topic: String,
    pub partition: i32,
    /// The offset of the next message the group consumes, or `None` when the group never
    /// committed an offset for the partition.
    pub committed_offset: Option<i64>,
    /// The offset of the first message available in the partition.
    pub low_watermark: i64,
    /// The offset the next message published to the partition gets.
    pub high_watermark: i64,
    /// How many messages the group has not consumed yet, or `None` when it never committed an
    /// offset for the partition.
    pub lag: Option<i64>,
}

impl Connection {
    pub(crate) fn new(name: &str, config: ConnectionConfig, services: Arc<Services>) -> Self {
        Self {
            inner: Arc::new(Inner {
                name: name.to_owned(),
                config,
                services,
                callbacks: Mutex::new(ConfigCallbacks::default()),
                producer: Mutex::new(None),
                in_transaction: AtomicBool::new(false),
            }),
        }
    }

    /// The name of the connection.
    pub fn name(&self) -> &str {
        &self.inner.name
    }

    /// The configuration of the connection.
    pub fn config(&self) -> &ConnectionConfig {
        &self.inner.config
    }

    pub(crate) fn services(&self) -> &Arc<Services> {
        &self.inner.services
    }

    pub(crate) fn callbacks(&self) -> ConfigCallbacks {
        self.inner
            .callbacks
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Start a message that is queued on the producer of this connection when sent. Queued
    /// messages are flushed by [`crate::flush()`], after each queued job, before a consumer stores
    /// or commits an offset, and when the application shuts down.
    pub fn publish(&self, topic: impl Into<String>) -> PendingMessage {
        PendingMessage::new(self.clone(), Some(topic.into()), false)
    }

    /// Start a message that is flushed as soon as it is sent.
    pub fn publish_sync(&self, topic: impl Into<String>) -> PendingMessage {
        PendingMessage::new(self.clone(), Some(topic.into()), true)
    }

    /// Start building a consumer of the given topics, using this connection.
    pub fn consumer<I, S>(&self, topics: I) -> ConsumerBuilder
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let builder = ConsumerBuilder::new(self, topics, testing::current_fake());

        self.inner
            .services
            .configure_consumers
            .iter()
            .fold(builder, |builder, configure| configure(builder))
    }

    /// The producer of this connection. While Kafka is faked, a producer recording the
    /// messages in the fake.
    ///
    /// librdkafka can't use a producer after a fatal error, such as being fenced off by a newer
    /// producer using the same `transactional.id`, so a producer with a fatal error is replaced
    /// by a new one.
    ///
    /// Returns an [`Error::InvalidArgument`] when the `transaction_timeout_ms` of the producer
    /// settings is 0, as it must be at least 1 millisecond.
    pub fn producer(&self) -> Result<Producer> {
        let settings = &self.inner.config.producer;

        if settings.transaction_timeout_ms < 1 {
            return Err(Error::InvalidArgument(format!(
                "The transaction timeout of the Kafka connection [{}] must be at least 1 millisecond, [{}] given.",
                self.name(),
                settings.transaction_timeout_ms
            )));
        }

        let serializer = settings
            .serializer
            .clone()
            .unwrap_or_else(|| self.inner.services.serializer.clone());

        if let Some(fake) = testing::current_fake() {
            return Ok(Producer::new(
                &self.inner.name,
                ProducerBackend::Fake(fake),
                serializer,
                settings,
                self.inner.config.is_transactional(),
            ));
        }

        let mut producer = self.inner.producer.lock().unwrap_or_else(PoisonError::into_inner);

        match producer.take() {
            Some(current) if !current.has_fatal_error() => {
                *producer = Some(current.clone());
                return Ok(current);
            }
            Some(fenced) => {
                tracing::warn!(target: "laravel_kafka", connection = self.name(), "Replacing a Kafka producer after a fatal error");
                discard(fenced);
            }
            None => {}
        }

        let callbacks = self.callbacks();
        let mut options = self.inner.config.producer_client_options();

        // Every delivery must be reported, so the producer releases what it attached to each
        // message. Successful deliveries are then left out by the producer itself. An invalid
        // value is left for librdkafka to reject.
        let report_only_errors = options.get("delivery.report.only.error").is_some_and(|value| {
            ["true", "t", "1"]
                .iter()
                .any(|truthy| value.eq_ignore_ascii_case(truthy))
        });

        if report_only_errors {
            options.insert("delivery.report.only.error".into(), "false".into());
        }

        let deliveries = Arc::new(Deliveries::new(
            &self.inner.name,
            callbacks.delivery_report.clone(),
            report_only_errors,
            self.inner.config.is_transactional(),
        ));
        let context = match ProducerSignals::capture(&self.inner.name) {
            Some(signals) => KafkaContext::for_client(callbacks, Arc::new(signals)),
            None => KafkaContext::new(callbacks),
        };
        let kafka = client_config(&options).create_with_context(context.with_deliveries(deliveries.clone()))?;
        let created = Producer::new(
            &self.inner.name,
            ProducerBackend::Kafka(Arc::new(kafka), deliveries),
            serializer,
            settings,
            self.inner.config.is_transactional(),
        );

        *producer = Some(created.clone());

        Ok(created)
    }

    /// Stop using the given producer, when it is still the producer of this connection, so the
    /// next message or transaction uses a new one.
    fn discard_producer(&self, producer: &Producer) {
        let mut current = self.inner.producer.lock().unwrap_or_else(PoisonError::into_inner);

        if current.as_ref().is_some_and(|current| current.same_as(producer)) {
            tracing::warn!(target: "laravel_kafka", connection = self.name(), "Replacing a Kafka producer after a transaction timed out");
            discard(current.take().expect("the producer is set"));
        }
    }

    /// Wait until every message queued on this connection is delivered.
    pub async fn flush(&self) -> Result<()> {
        let producer = self
            .inner
            .producer
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();

        match producer {
            Some(producer) => producer.flush().await,
            None => Ok(()),
        }
    }

    /// Run the callback in a transaction, so the messages it publishes through this connection
    /// are delivered all together, or not at all.
    ///
    /// Retriable errors beginning, committing or aborting the transaction are retried, and when
    /// Kafka requires the transaction to be aborted, it is aborted and the callback runs again, up
    /// to the given number of attempts. When the callback fails, the transaction is aborted. After
    /// a fatal error, such as the producer being fenced off by a newer one using the same
    /// `transactional.id`, the error is returned without aborting, as the producer can't be used
    /// anymore, and the next message or transaction on this connection uses a new producer.
    ///
    /// Initializing transactions, before the first one, and committing or aborting a transaction
    /// wait for up to the `transaction_timeout_ms` of the producer settings, 30 seconds by
    /// default, and a timeout is retried like the other retriable errors. A transaction can
    /// therefore block for several times that long when the cluster is unreachable. When a commit
    /// times out on every attempt, it returns [`Error::TransactionShouldBeRetried`], but the commit
    /// may still succeed in the background, so running the transaction again could publish its
    /// messages twice. librdkafka rejects any other transaction call on that producer until the
    /// commit ends, so the connection replaces it, without aborting, and Kafka completes or
    /// aborts the pending transaction once the new producer initializes its transactions. An abort
    /// that times out on every attempt replaces the producer as well.
    ///
    /// The producer options of the connection must set a `transactional.id`. Transactions can't
    /// be nested, nor run concurrently on the same connection: calling this while another
    /// transaction is running on the connection returns an [`Error::InvalidArgument`].
    ///
    /// ```no_run
    /// use laravel_kafka as kafka;
    ///
    /// # async fn run() -> laravel_kafka::Result<()> {
    /// kafka::connection("payments")
    ///     .transaction(3, async |connection| {
    ///         connection.publish("ledger").with_body("debit").send().await?;
    ///         connection.publish("ledger").with_body("credit").send().await?;
    ///
    ///         Ok::<_, laravel_kafka::Error>(())
    ///     })
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn transaction<T, E, F, Fut>(&self, attempts: u32, callback: F) -> std::result::Result<T, E>
    where
        F: Fn(Connection) -> Fut,
        Fut: Future<Output = std::result::Result<T, E>>,
        E: From<Error>,
    {
        if !self.inner.config.is_transactional() {
            return Err(Error::InvalidArgument(format!(
                "Transactions require a [transactional.id] in the producer options of the [{}] Kafka connection.",
                self.name()
            ))
            .into());
        }

        let Some(_running) = RunningTransaction::start(&self.inner.in_transaction) else {
            return Err(Error::InvalidArgument(format!(
                "A transaction is already running on the [{}] Kafka connection.",
                self.name()
            ))
            .into());
        };

        self.run_transaction(&self.producer()?, attempts.max(1), callback).await
    }

    async fn run_transaction<T, E, F, Fut>(
        &self,
        producer: &Producer,
        attempts: u32,
        callback: F,
    ) -> std::result::Result<T, E>
    where
        F: Fn(Connection) -> Fut,
        Fut: Future<Output = std::result::Result<T, E>>,
        E: From<Error>,
    {
        for attempt in 1.. {
            // The first transaction also initializes the producer transactions, which fails with a
            // retriable error while the transaction coordinator is not available yet, for instance
            // on a new cluster.
            retrying(attempts, || producer.begin_transaction(None)).await?;

            let result = match callback(self.clone()).await {
                Ok(result) => result,
                Err(error) => {
                    // After a fatal error, there is no transaction left to abort.
                    if !producer.has_fatal_error() {
                        self.abort(producer, attempts).await;
                    }

                    return Err(error);
                }
            };

            match retrying(attempts, || producer.commit_transaction(None)).await {
                Ok(()) => {
                    // The commit delivered the messages, which settles the pending deliveries.
                    producer.flush().await?;
                    return Ok(result);
                }
                Err(error) if producer.has_fatal_error() => return Err(error.into()),
                // A commit that timed out on every attempt is still running in librdkafka, which
                // rejects anything else until it ends, and may still succeed. The producer is
                // replaced, and the new one makes Kafka complete or abort the pending transaction
                // when it initializes its transactions.
                Err(error @ Error::TransactionShouldBeRetried(_)) => {
                    self.discard_producer(producer);
                    return Err(error.into());
                }
                Err(error @ Error::TransactionShouldBeAborted(_)) if attempt < attempts => {
                    tracing::warn!(target: "laravel_kafka", connection = self.name(), %error, "Retrying an aborted Kafka transaction");
                    self.abort(producer, attempts).await;
                }
                Err(error) => {
                    self.abort(producer, attempts).await;
                    return Err(error.into());
                }
            }
        }

        unreachable!("the transaction loop returns")
    }

    /// Abort the transaction, retrying retriable errors, and reporting a failure to do so instead
    /// of hiding the error that caused it.
    async fn abort(&self, producer: &Producer, attempts: u32) {
        if let Err(error) = retrying(attempts, || producer.abort_transaction(None)).await {
            // Like a commit, an abort that timed out on every attempt is still running, so the
            // producer is replaced.
            if matches!(error, Error::TransactionShouldBeRetried(_)) {
                self.discard_producer(producer);
            }

            crate::support::report(&error);
        }
    }

    /// How far behind a consumer group is on the given topics, for each of their partitions,
    /// comparing the offsets committed by the group with the offsets the next messages
    /// published to each partition get. The consumer group is not joined, so its consumers are
    /// not rebalanced.
    ///
    /// While Kafka is faked, connections don't connect to Kafka, so consumer groups have no lag
    /// and this returns an empty list.
    pub async fn lag<I, S>(
        &self,
        group_id: impl Into<String>,
        topics: I,
        timeout: Duration,
    ) -> Result<Vec<PartitionLag>>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        if testing::current_fake().is_some() {
            return Ok(Vec::new());
        }

        let mut options: Options = self.inner.config.client_options();
        options.extend(self.inner.config.consumer.options.clone());
        options.insert("group.id".into(), group_id.into());
        options.insert("enable.auto.commit".into(), "false".into());
        options.retain(|key, _| !crate::config::PRODUCER_ONLY_CONFIG_OPTIONS.contains(&key.as_str()));

        let topics: Vec<String> = topics.into_iter().map(Into::into).collect();

        let lag = run_blocking(move || {
            let consumer: BaseConsumer = client_config(&options).create()?;
            let mut partitions = Vec::new();

            for topic in &topics {
                let metadata = consumer.fetch_metadata(Some(topic), timeout)?;

                for topic_metadata in metadata.topics() {
                    for partition in topic_metadata.partitions() {
                        partitions.push((topic.clone(), partition.id()));
                    }
                }
            }

            partitions.sort();

            if partitions.is_empty() {
                return Ok(Vec::new());
            }

            let mut list = TopicPartitionList::new();
            for (topic, partition) in &partitions {
                list.add_partition(topic, *partition);
            }

            let committed = consumer.committed_offsets(list, timeout)?;
            let mut lag = Vec::new();

            for (topic, partition) in partitions {
                let (low, high) = consumer.fetch_watermarks(&topic, partition, timeout)?;
                let committed_offset =
                    committed
                        .find_partition(&topic, partition)
                        .and_then(|element| match element.offset() {
                            RdOffset::Offset(offset) if offset >= 0 => Some(offset),
                            _ => None,
                        });

                lag.push(PartitionLag {
                    topic,
                    partition,
                    committed_offset,
                    low_watermark: low,
                    high_watermark: high,
                    lag: committed_offset.map(|committed| (high - committed).max(0)),
                });
            }

            Ok(lag)
        })
        .await?;

        Ok(lag)
    }

    /// Set a callback for the delivery report of each message published through this connection.
    ///
    /// # Panics
    ///
    /// Panics when the producer of the connection is already created, because librdkafka can't
    /// change its configuration afterwards. Register callbacks before publishing, such as in the
    /// `boot` method of a service provider.
    #[track_caller]
    pub fn on_delivery_report<F>(&self, callback: F) -> &Self
    where
        F: Fn(&DeliveryReport) + Send + Sync + 'static,
    {
        self.set_callback(|callbacks| callbacks.delivery_report = Some(Arc::new(callback)))
    }

    /// Set a callback for the errors reported by librdkafka, for the producer and the consumers
    /// of this connection.
    ///
    /// # Panics
    ///
    /// Panics when the producer of the connection is already created.
    #[track_caller]
    pub fn on_error<F>(&self, callback: F) -> &Self
    where
        F: Fn(&rdkafka::error::KafkaError, &str) + Send + Sync + 'static,
    {
        self.set_callback(|callbacks| callbacks.error = Some(Arc::new(callback)))
    }

    /// Set a callback for the log messages of librdkafka, which replaces the default tracing logs.
    ///
    /// # Panics
    ///
    /// Panics when the producer of the connection is already created.
    #[track_caller]
    pub fn on_log<F>(&self, callback: F) -> &Self
    where
        F: Fn(rdkafka::config::RDKafkaLogLevel, &str, &str) + Send + Sync + 'static,
    {
        self.set_callback(|callbacks| callbacks.log = Some(Arc::new(callback)))
    }

    /// Set a callback for the statistics emitted by librdkafka every `statistics.interval.ms`.
    ///
    /// # Panics
    ///
    /// Panics when the producer of the connection is already created.
    #[track_caller]
    pub fn on_statistics<F>(&self, callback: F) -> &Self
    where
        F: Fn(&rdkafka::Statistics) + Send + Sync + 'static,
    {
        self.set_callback(|callbacks| callbacks.stats = Some(Arc::new(callback)))
    }

    #[track_caller]
    fn set_callback(&self, set: impl FnOnce(&mut ConfigCallbacks)) -> &Self {
        if self
            .inner
            .producer
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_some()
        {
            panic!(
                "Configuration callbacks must be registered on the [{}] Kafka connection before its producer is created, \
                 when the first message is published. Register them in the boot method of a service provider.",
                self.name()
            );
        }

        set(&mut self.inner.callbacks.lock().unwrap_or_else(PoisonError::into_inner));

        self
    }
}

/// Marks a transaction as running on a connection, until dropped, even when the future running
/// the transaction is cancelled.
struct RunningTransaction<'a>(&'a AtomicBool);

impl<'a> RunningTransaction<'a> {
    fn start(running: &'a AtomicBool) -> Option<Self> {
        running
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .ok()
            .map(|_| Self(running))
    }
}

impl Drop for RunningTransaction<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::SeqCst);
    }
}

/// Run the operation, again while it fails with a retriable transaction error, up to the given
/// number of attempts.
async fn retrying<F, Fut>(attempts: u32, operation: F) -> Result<()>
where
    F: Fn() -> Fut,
    Fut: Future<Output = Result<()>>,
{
    let mut result = operation().await;

    for _ in 1..attempts {
        match result {
            Err(Error::TransactionShouldBeRetried(_)) => result = operation().await,
            _ => break,
        }
    }

    result
}

/// Drop a producer the connection replaced. Destroying a librdkafka producer joins its
/// threads, which blocks, so it is done on a blocking thread when running on a runtime. Clones
/// still in use keep the producer alive until they are dropped.
fn discard(producer: Producer) {
    match tokio::runtime::Handle::try_current() {
        Ok(runtime) => drop(runtime.spawn_blocking(move || drop(producer))),
        Err(_) => drop(producer),
    }
}

/// Dispatches the statistics and errors librdkafka reports for the producer of a connection.
/// librdkafka reports them outside the task publishing, so the events are dispatched on the
/// runtime, in the context the producer was created in.
struct ProducerSignals {
    connection: String,
    runtime: tokio::runtime::Handle,
    context: laravel::context::Context,
}

impl ProducerSignals {
    /// The signals of a producer created inside a Laravel application, on a tokio runtime.
    fn capture(connection: &str) -> Option<Self> {
        Some(Self {
            connection: connection.to_owned(),
            runtime: tokio::runtime::Handle::try_current().ok()?,
            context: laravel::context::Context::current()?,
        })
    }
}

impl ConsumerEvents for ProducerSignals {
    fn partitions_assigned(&self, _partitions: &[crate::message::TopicPartition], _default_assignment: bool) {}

    fn partitions_revoking(&self, _partitions: &[crate::message::TopicPartition]) {}

    fn partitions_revoked(&self, _partitions: &[crate::message::TopicPartition]) {}

    fn offsets_committed(
        &self,
        _result: &rdkafka::error::KafkaResult<()>,
        _partitions: &[crate::message::TopicPartition],
    ) {
    }

    fn statistics(&self, statistics: &rdkafka::Statistics) {
        crate::events::dispatch_from_callback(
            &self.runtime,
            &self.context,
            StatisticsReported {
                statistics: statistics.clone(),
                connection: self.connection.clone(),
                consumer: None,
            },
        );
    }

    fn error(&self, error: &rdkafka::error::KafkaError, reason: &str) {
        crate::events::dispatch_from_callback(
            &self.runtime,
            &self.context,
            KafkaErrorOccurred {
                error_code: error.rdkafka_error_code().map(|code| code as i32),
                reason: reason.to_owned(),
                connection: self.connection.clone(),
                consumer: None,
            },
        );
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Weak;

    use rdkafka::producer::Producer as _;

    use super::*;
    use crate::config::KafkaConfig;

    fn connection() -> Connection {
        let config = ConnectionConfig::new("localhost:1");

        Connection::new("default", config, Arc::new(Services::new(KafkaConfig::default())))
    }

    /// Raise a fatal error in librdkafka, like being fenced off by a newer producer.
    fn fence(producer: &Producer) {
        let kafka = producer.kafka_producer().unwrap();

        // SAFETY: the pointer is the live producer handle owned by `kafka`.
        let error = unsafe {
            rdkafka::bindings::rd_kafka_test_fatal_error(
                kafka.client().native_ptr(),
                rdkafka::types::RDKafkaRespErr::RD_KAFKA_RESP_ERR__FENCED,
                c"Fenced by a newer producer".as_ptr(),
            )
        };

        assert_eq!(error, rdkafka::types::RDKafkaRespErr::RD_KAFKA_RESP_ERR_NO_ERROR);
    }

    #[test]
    fn the_transaction_timeout_must_be_at_least_one_millisecond() {
        let config = ConnectionConfig::new("localhost:1").with_transaction_timeout(Duration::from_micros(500));
        let connection = Connection::new("default", config, Arc::new(Services::new(KafkaConfig::default())));

        let error = connection.producer().err().unwrap();
        assert!(matches!(error, Error::InvalidArgument(_)), "{error:?}");
        assert_eq!(
            error.to_string(),
            "The transaction timeout of the Kafka connection [default] must be at least 1 millisecond, [0] given."
        );
    }

    #[tokio::test]
    async fn the_producer_is_kept_until_it_hits_a_fatal_error() {
        let connection = connection();
        let producer = connection.producer().unwrap();

        assert!(!producer.has_fatal_error());
        assert!(Weak::ptr_eq(
            &producer.downgrade(),
            &connection.producer().unwrap().downgrade()
        ));

        fence(&producer);
        assert!(producer.has_fatal_error());

        let replaced = connection.producer().unwrap();
        assert!(!replaced.has_fatal_error());
        assert!(!Weak::ptr_eq(&producer.downgrade(), &replaced.downgrade()));
        assert!(Weak::ptr_eq(
            &replaced.downgrade(),
            &connection.producer().unwrap().downgrade()
        ));
    }

    #[tokio::test]
    async fn a_replaced_producer_is_freed_once_nothing_uses_it() {
        let connection = connection();
        let producer = connection.producer().unwrap();
        let freed = producer.downgrade();

        fence(&producer);
        drop(producer);
        connection.producer().unwrap();

        for _ in 0..200 {
            if freed.strong_count() == 0 {
                return;
            }

            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        panic!("The replaced producer was not freed.");
    }
}
