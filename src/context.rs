//! The librdkafka client context, which runs the configuration callbacks.

use std::sync::Arc;

use rdkafka::Statistics;
use rdkafka::client::ClientContext;
use rdkafka::config::RDKafkaLogLevel;
use rdkafka::consumer::{BaseConsumer, Consumer as _, ConsumerContext, RebalanceProtocol};
use rdkafka::error::{KafkaError, KafkaResult};
use rdkafka::producer::{DeliveryResult, ProducerContext};
use rdkafka::topic_partition_list::TopicPartitionList;
use rdkafka::types::RDKafkaRespErr;

use crate::message::TopicPartition;
use crate::producer::{Deliveries, DeliveryOpaque};

/// A rebalance of the consumer group, given to the callback registered with
/// [`ConsumerBuilder::on_rebalance`](crate::ConsumerBuilder::on_rebalance), which must assign or
/// revoke the partitions itself.
#[derive(Clone, Debug)]
pub enum RebalanceEvent {
    /// Partitions are assigned to this consumer.
    Assign(Vec<TopicPartition>),
    /// Partitions are revoked from this consumer.
    Revoke(Vec<TopicPartition>),
    /// The rebalance failed.
    Error(String),
}

/// The delivery report of a produced message.
#[derive(Clone, Debug)]
pub struct DeliveryReport {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub error: Option<String>,
}

pub(crate) type ErrorCallback = Arc<dyn Fn(&KafkaError, &str) + Send + Sync>;
pub(crate) type LogCallback = Arc<dyn Fn(RDKafkaLogLevel, &str, &str) + Send + Sync>;
pub(crate) type StatsCallback = Arc<dyn Fn(&Statistics) + Send + Sync>;
pub(crate) type OffsetCommitCallback = Arc<dyn Fn(&KafkaResult<()>, &[TopicPartition]) + Send + Sync>;
pub(crate) type RebalanceCallback = Arc<dyn Fn(&BaseConsumer<KafkaContext>, &RebalanceEvent) + Send + Sync>;
pub(crate) type OffsetResolver = Arc<dyn Fn(Vec<TopicPartition>) -> Vec<TopicPartition> + Send + Sync>;
pub(crate) type DeliveryReportCallback = Arc<dyn Fn(&DeliveryReport) + Send + Sync>;

/// The librdkafka callbacks registered on a connection or a consumer builder.
#[derive(Clone, Default)]
pub(crate) struct ConfigCallbacks {
    pub(crate) error: Option<ErrorCallback>,
    pub(crate) log: Option<LogCallback>,
    pub(crate) stats: Option<StatsCallback>,
    pub(crate) offset_commit: Option<OffsetCommitCallback>,
    pub(crate) rebalance: Option<RebalanceCallback>,
    pub(crate) offset_resolver: Option<OffsetResolver>,
    pub(crate) delivery_report: Option<DeliveryReportCallback>,
}

/// What a client does when librdkafka reports a rebalance, a commit, statistics or an error.
/// A consumer calls the partition callbacks of its builder and dispatches the events, and a
/// producer dispatches the statistics and error events.
pub(crate) trait ConsumerEvents: Send + Sync {
    /// Partitions were assigned. `default_assignment` is false when a rebalance callback
    /// assigned them instead of the consumer.
    fn partitions_assigned(&self, partitions: &[TopicPartition], default_assignment: bool);

    /// Partitions are about to be revoked, while offsets can still be committed.
    fn partitions_revoking(&self, partitions: &[TopicPartition]);

    /// Partitions were revoked.
    fn partitions_revoked(&self, partitions: &[TopicPartition]);

    fn offsets_committed(&self, result: &KafkaResult<()>, partitions: &[TopicPartition]);

    fn statistics(&self, statistics: &Statistics);

    fn error(&self, error: &KafkaError, reason: &str);
}

/// The client context used by every producer and consumer created by the package.
///
/// It is public so custom committers and rebalance callbacks can use the underlying `rdkafka`
/// consumer.
pub struct KafkaContext {
    callbacks: ConfigCallbacks,
    consumer: Option<Arc<dyn ConsumerEvents>>,
    deliveries: Option<Arc<Deliveries>>,
}

impl KafkaContext {
    pub(crate) fn new(callbacks: ConfigCallbacks) -> Self {
        Self {
            callbacks,
            consumer: None,
            deliveries: None,
        }
    }

    pub(crate) fn for_consumer(callbacks: ConfigCallbacks, consumer: Arc<dyn ConsumerEvents>) -> Self {
        Self {
            callbacks,
            consumer: Some(consumer),
            deliveries: None,
        }
    }

    /// The context of a producer, which reports its statistics and errors to `signals`.
    pub(crate) fn for_client(callbacks: ConfigCallbacks, signals: Arc<dyn ConsumerEvents>) -> Self {
        Self::for_consumer(callbacks, signals)
    }

    /// Report the deliveries of the messages produced with this context to `deliveries`.
    pub(crate) fn with_deliveries(mut self, deliveries: Arc<Deliveries>) -> Self {
        self.deliveries = Some(deliveries);
        self
    }
}

impl ClientContext for KafkaContext {
    fn log(&self, level: RDKafkaLogLevel, fac: &str, log_message: &str) {
        if let Some(callback) = &self.callbacks.log {
            callback(level, fac, log_message);
            return;
        }

        match level {
            RDKafkaLogLevel::Emerg | RDKafkaLogLevel::Alert | RDKafkaLogLevel::Critical | RDKafkaLogLevel::Error => {
                tracing::error!(target: "librdkafka", "{fac} {log_message}")
            }
            RDKafkaLogLevel::Warning => tracing::warn!(target: "librdkafka", "{fac} {log_message}"),
            RDKafkaLogLevel::Notice | RDKafkaLogLevel::Info => {
                tracing::info!(target: "librdkafka", "{fac} {log_message}")
            }
            RDKafkaLogLevel::Debug => tracing::debug!(target: "librdkafka", "{fac} {log_message}"),
        }
    }

    fn stats(&self, statistics: Statistics) {
        if let Some(callback) = &self.callbacks.stats {
            callback(&statistics);
        }

        if let Some(consumer) = &self.consumer {
            consumer.statistics(&statistics);
        }
    }

    fn error(&self, error: KafkaError, reason: &str) {
        match &self.callbacks.error {
            Some(callback) => callback(&error, reason),
            None => tracing::error!(target: "librdkafka", "librdkafka: {error}: {reason}"),
        }

        if let Some(consumer) = &self.consumer {
            consumer.error(&error, reason);
        }
    }
}

impl ConsumerContext for KafkaContext {
    /// A rebalance callback registered on the consumer replaces the default partition assignment.
    /// Otherwise, the offsets of the assigned partitions are resolved, and with cooperative
    /// rebalancing, partitions are added to and removed from the current assignment, instead of
    /// replacing the whole assignment.
    fn rebalance(&self, base_consumer: &BaseConsumer<Self>, err: RDKafkaRespErr, tpl: &mut TopicPartitionList) {
        let cooperative = matches!(base_consumer.rebalance_protocol(), RebalanceProtocol::Cooperative);

        match err {
            RDKafkaRespErr::RD_KAFKA_RESP_ERR__ASSIGN_PARTITIONS => {
                let mut partitions = TopicPartition::list_from(tpl);

                if let Some(callback) = &self.callbacks.rebalance {
                    callback(base_consumer, &RebalanceEvent::Assign(partitions.clone()));
                } else {
                    // The list given by librdkafka is not owned by this callback, so the
                    // partitions with the resolved offsets are assigned from a new list.
                    let mut resolved = None;

                    if let Some(resolver) = &self.callbacks.offset_resolver {
                        partitions = resolver(partitions);

                        match TopicPartition::to_list(&partitions) {
                            Ok(list) => resolved = Some(list),
                            Err(error) => {
                                tracing::error!(target: "laravel_kafka", "Invalid partition assignment: {error}")
                            }
                        }
                    }

                    let assignment: &TopicPartitionList = resolved.as_ref().unwrap_or(tpl);
                    let result = if cooperative {
                        base_consumer.incremental_assign(assignment)
                    } else {
                        base_consumer.assign(assignment)
                    };

                    if let Err(error) = result {
                        tracing::error!(target: "laravel_kafka", "Failed to assign partitions: {error}");
                    }
                }

                if let Some(consumer) = &self.consumer {
                    consumer.partitions_assigned(&partitions, self.callbacks.rebalance.is_none());
                }
            }
            RDKafkaRespErr::RD_KAFKA_RESP_ERR__REVOKE_PARTITIONS => {
                let partitions = TopicPartition::list_from(tpl);

                if let Some(callback) = &self.callbacks.rebalance {
                    callback(base_consumer, &RebalanceEvent::Revoke(partitions.clone()));
                } else {
                    if let Some(consumer) = &self.consumer {
                        consumer.partitions_revoking(&partitions);
                    }

                    let result = if cooperative {
                        base_consumer.incremental_unassign(tpl)
                    } else {
                        base_consumer.unassign()
                    };

                    if let Err(error) = result {
                        tracing::error!(target: "laravel_kafka", "Failed to revoke partitions: {error}");
                    }
                }

                if let Some(consumer) = &self.consumer {
                    consumer.partitions_revoked(&partitions);
                }
            }
            err => {
                let code: rdkafka::error::RDKafkaErrorCode = err.into();

                if let Some(callback) = &self.callbacks.rebalance {
                    callback(base_consumer, &RebalanceEvent::Error(code.to_string()));
                    return;
                }

                tracing::error!(target: "laravel_kafka", "Error rebalancing: {code}");

                if let Err(error) = base_consumer.unassign() {
                    tracing::error!(target: "laravel_kafka", "Failed to unassign partitions: {error}");
                }
            }
        }
    }

    fn commit_callback(&self, result: KafkaResult<()>, offsets: &TopicPartitionList) {
        let partitions = TopicPartition::list_from(offsets);

        if let Some(callback) = &self.callbacks.offset_commit {
            callback(&result, &partitions);
        }

        if let Some(consumer) = &self.consumer {
            consumer.offsets_committed(&result, &partitions);
        }
    }
}

impl ProducerContext for KafkaContext {
    type DeliveryOpaque = Box<DeliveryOpaque>;

    /// Runs on the polling thread of the producer, for every message it delivered or failed to.
    fn delivery(&self, delivery_result: &DeliveryResult<'_>, delivery_opaque: Self::DeliveryOpaque) {
        if let Some(deliveries) = &self.deliveries {
            deliveries.delivered(delivery_result, *delivery_opaque);
        }
    }
}
