//! The librdkafka client context, which runs the configuration callbacks.

use std::sync::Arc;

use rdkafka::Statistics;
use rdkafka::client::ClientContext;
use rdkafka::config::RDKafkaLogLevel;
use rdkafka::consumer::{BaseConsumer, Consumer as _, ConsumerContext, RebalanceProtocol};
use rdkafka::error::{KafkaError, KafkaResult};
use rdkafka::topic_partition_list::TopicPartitionList;
use rdkafka::types::RDKafkaRespErr;

use crate::message::TopicPartition;

/// A rebalance of the consumer group.
#[derive(Clone, Debug)]
pub enum RebalanceEvent {
    /// Partitions are about to be assigned to this consumer.
    Assign(Vec<TopicPartition>),
    /// Partitions are about to be revoked from this consumer.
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
pub(crate) type RebalanceCallback = Arc<dyn Fn(&RebalanceEvent) + Send + Sync>;
pub(crate) type PartitionsCallback = Arc<dyn Fn(&[TopicPartition]) + Send + Sync>;
pub(crate) type OffsetProvider = Arc<dyn Fn(Vec<TopicPartition>) -> Vec<TopicPartition> + Send + Sync>;
pub(crate) type DeliveryReportCallback = Arc<dyn Fn(&DeliveryReport) + Send + Sync>;

/// The callbacks set with the `with_*_cb` methods of the producer and consumer builders.
#[derive(Clone, Default)]
pub(crate) struct ConfigCallbacks {
    pub(crate) error: Option<ErrorCallback>,
    pub(crate) log: Option<LogCallback>,
    pub(crate) stats: Option<StatsCallback>,
    pub(crate) offset_commit: Option<OffsetCommitCallback>,
    pub(crate) rebalance: Option<RebalanceCallback>,
    pub(crate) partition_assignment: Option<PartitionsCallback>,
    pub(crate) offset_provider: Option<OffsetProvider>,
    pub(crate) delivery_report: Option<DeliveryReportCallback>,
}

/// The client context used by every producer and consumer created by the package.
///
/// It is public so custom committers can use the underlying `rdkafka` consumer.
pub struct KafkaContext {
    callbacks: ConfigCallbacks,
}

impl KafkaContext {
    pub(crate) fn new(callbacks: ConfigCallbacks) -> Self {
        Self { callbacks }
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
    }

    fn error(&self, error: KafkaError, reason: &str) {
        match &self.callbacks.error {
            Some(callback) => callback(&error, reason),
            None => tracing::error!(target: "librdkafka", "librdkafka: {error}: {reason}"),
        }
    }
}

impl ConsumerContext for KafkaContext {
    fn rebalance(&self, base_consumer: &BaseConsumer<Self>, err: RDKafkaRespErr, tpl: &mut TopicPartitionList) {
        let cooperative = matches!(base_consumer.rebalance_protocol(), RebalanceProtocol::Cooperative);

        match err {
            RDKafkaRespErr::RD_KAFKA_RESP_ERR__ASSIGN_PARTITIONS => {
                let mut partitions = TopicPartition::list_from(tpl);

                // The list given by librdkafka is not owned by this callback, so the
                // partitions with the provided offsets are assigned from a new list.
                let mut provided = None;

                if let Some(provider) = &self.callbacks.offset_provider {
                    partitions = provider(partitions);

                    match TopicPartition::to_list(&partitions) {
                        Ok(list) => provided = Some(list),
                        Err(error) => tracing::error!(target: "laravel_kafka", "Invalid partition assignment: {error}"),
                    }
                }

                if let Some(callback) = &self.callbacks.rebalance {
                    callback(&RebalanceEvent::Assign(partitions.clone()));
                }

                let assignment: &TopicPartitionList = provided.as_ref().unwrap_or(tpl);
                let result = if cooperative {
                    base_consumer.incremental_assign(assignment)
                } else {
                    base_consumer.assign(assignment)
                };

                if let Err(error) = result {
                    tracing::error!(target: "laravel_kafka", "Failed to assign partitions: {error}");
                }

                if let Some(callback) = &self.callbacks.partition_assignment {
                    callback(&partitions);
                }
            }
            RDKafkaRespErr::RD_KAFKA_RESP_ERR__REVOKE_PARTITIONS => {
                if let Some(callback) = &self.callbacks.rebalance {
                    callback(&RebalanceEvent::Revoke(TopicPartition::list_from(tpl)));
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
            err => {
                let code: rdkafka::error::RDKafkaErrorCode = err.into();

                if let Some(callback) = &self.callbacks.rebalance {
                    callback(&RebalanceEvent::Error(code.to_string()));
                }

                tracing::error!(target: "laravel_kafka", "Error rebalancing: {code}");

                if let Err(error) = base_consumer.unassign() {
                    tracing::error!(target: "laravel_kafka", "Failed to unassign partitions: {error}");
                }
            }
        }
    }

    fn commit_callback(&self, result: KafkaResult<()>, offsets: &TopicPartitionList) {
        if let Some(callback) = &self.callbacks.offset_commit {
            callback(&result, &TopicPartition::list_from(offsets));
        }
    }
}

/// Adds the `with_*_cb` configuration callback methods to a builder.
macro_rules! config_callbacks {
    ($builder:ty) => {
        impl $builder {
            /// Set the error callback.
            pub fn with_error_cb<F>(mut self, callback: F) -> Self
            where
                F: Fn(&rdkafka::error::KafkaError, &str) + Send + Sync + 'static,
            {
                self.callbacks.error = Some(std::sync::Arc::new(callback));
                self
            }

            /// Set the log callback, which replaces the default tracing logs of librdkafka.
            pub fn with_log_cb<F>(mut self, callback: F) -> Self
            where
                F: Fn(rdkafka::config::RDKafkaLogLevel, &str, &str) + Send + Sync + 'static,
            {
                self.callbacks.log = Some(std::sync::Arc::new(callback));
                self
            }

            /// Set the statistics callback. Statistics are emitted every `statistics.interval.ms`.
            pub fn with_stats_cb<F>(mut self, callback: F) -> Self
            where
                F: Fn(&rdkafka::Statistics) + Send + Sync + 'static,
            {
                self.callbacks.stats = Some(std::sync::Arc::new(callback));
                self
            }

            /// Set the offset commit callback, called after offsets are committed by consumer groups.
            pub fn with_offset_commit_cb<F>(mut self, callback: F) -> Self
            where
                F: Fn(&rdkafka::error::KafkaResult<()>, &[$crate::TopicPartition]) + Send + Sync + 'static,
            {
                self.callbacks.offset_commit = Some(std::sync::Arc::new(callback));
                self
            }

            /// Set the rebalance callback, called before partitions are assigned or revoked.
            pub fn with_rebalance_cb<F>(mut self, callback: F) -> Self
            where
                F: Fn(&$crate::RebalanceEvent) + Send + Sync + 'static,
            {
                self.callbacks.rebalance = Some(std::sync::Arc::new(callback));
                self
            }
        }
    };
}

pub(crate) use config_callbacks;
