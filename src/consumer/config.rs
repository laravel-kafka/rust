use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use crate::config::{
    CONSUMER_ONLY_CONFIG_OPTIONS, ConnectionConfig, Options, PRODUCER_ONLY_CONFIG_OPTIONS, Sasl, SecurityProtocol,
    merge_options, security_options,
};
use crate::error::HandlerError;
use crate::message::TopicPartition;

pub(crate) type ErrorPredicate = Arc<dyn Fn(&HandlerError) -> bool + Send + Sync>;

/// When a consumer stops after a message fails.
#[derive(Clone, Default)]
pub(crate) enum StopOnFailure {
    #[default]
    Never,
    Always,
    When(ErrorPredicate),
}

/// The settings of a consumer, built by the [`crate::ConsumerBuilder`].
#[derive(Clone)]
pub struct ConsumerConfig {
    pub(crate) connection: String,
    pub(crate) brokers: String,
    pub(crate) topics: Vec<String>,
    pub(crate) security_protocol: SecurityProtocol,
    pub(crate) commit: usize,
    pub(crate) group_id: Option<String>,
    pub(crate) sasl: Option<Sasl>,
    pub(crate) dlq: Option<String>,
    pub(crate) max_messages: i64,
    pub(crate) max_commit_retries: u32,
    pub(crate) auto_commit: bool,
    pub(crate) custom_options: Options,
    pub(crate) stop_after_last_message: bool,
    pub(crate) restart_interval: Duration,
    pub(crate) max_time: u64,
    pub(crate) partition_assignment: Vec<TopicPartition>,
    pub(crate) stop_on_failure: StopOnFailure,
    pub(crate) failed_message_retries: u32,
    pub(crate) failed_message_retry_backoff: Duration,
    pub(crate) failed_message_retry_when: Option<ErrorPredicate>,
    pub(crate) timeout_ms: u64,
    /// The options of the connection, applied before the options of the consumer.
    pub(crate) connection_options: Options,
    /// The producer options of the connection, used to send messages to the dead letter queue.
    pub(crate) connection_producer_options: Options,
}

impl fmt::Debug for ConsumerConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConsumerConfig")
            .field("brokers", &self.brokers)
            .field("topics", &self.topics)
            .field("group_id", &self.group_id)
            .field("commit", &self.commit)
            .field("dlq", &self.dlq)
            .field("max_messages", &self.max_messages)
            .field("max_time", &self.max_time)
            .field("auto_commit", &self.auto_commit)
            .finish_non_exhaustive()
    }
}

impl ConsumerConfig {
    pub(crate) fn new(name: &str, connection: &ConnectionConfig) -> Self {
        let mut connection_options = connection.options.clone();
        connection_options.extend(connection.consumer.options.clone());

        let mut connection_producer_options = connection.options.clone();
        connection_producer_options.extend(connection.producer.options.clone());

        Self {
            connection: name.to_owned(),
            brokers: connection.brokers.clone(),
            topics: Vec::new(),
            security_protocol: connection.security_protocol,
            commit: 1,
            group_id: Some(connection.consumer.group_id.clone()),
            sasl: connection.sasl.clone(),
            dlq: None,
            max_messages: -1,
            max_commit_retries: 6,
            auto_commit: connection.consumer.auto_commit,
            custom_options: Options::new(),
            stop_after_last_message: false,
            restart_interval: Duration::from_millis(1000),
            max_time: 0,
            partition_assignment: Vec::new(),
            stop_on_failure: StopOnFailure::Never,
            failed_message_retries: 0,
            failed_message_retry_backoff: Duration::ZERO,
            failed_message_retry_when: None,
            timeout_ms: connection.consumer.timeout_ms,
            connection_options,
            connection_producer_options,
        }
    }

    /// The name of the connection the consumer uses.
    pub fn connection_name(&self) -> &str {
        &self.connection
    }

    pub fn brokers(&self) -> &str {
        &self.brokers
    }

    pub fn topics(&self) -> &[String] {
        &self.topics
    }

    pub fn group_id(&self) -> Option<&str> {
        self.group_id.as_deref()
    }

    /// The commit batch size.
    pub fn commit(&self) -> usize {
        self.commit
    }

    pub fn max_commit_retries(&self) -> u32 {
        self.max_commit_retries
    }

    pub fn dlq(&self) -> Option<&str> {
        self.dlq.as_deref()
    }

    pub fn max_messages(&self) -> i64 {
        self.max_messages
    }

    /// The maximum time to consume, in seconds. Zero means forever.
    pub fn max_time(&self) -> u64 {
        self.max_time
    }

    pub fn is_auto_commit(&self) -> bool {
        self.auto_commit
    }

    pub fn should_stop_after_last_message(&self) -> bool {
        self.stop_after_last_message
    }

    pub fn partition_assignment(&self) -> &[TopicPartition] {
        &self.partition_assignment
    }

    pub fn failed_message_retries(&self) -> u32 {
        self.failed_message_retries
    }

    pub fn failed_message_retry_backoff(&self) -> Duration {
        self.failed_message_retry_backoff
    }

    pub(crate) fn should_send_to_dlq(&self) -> bool {
        self.dlq.is_some()
    }

    pub(crate) fn should_assign_topic_partitions(&self) -> bool {
        !self.partition_assignment.is_empty()
    }

    /// Whether the consumer must stop when a message fails with the given error.
    pub(crate) fn should_stop_on_failure(&self, error: &HandlerError) -> bool {
        match &self.stop_on_failure {
            StopOnFailure::Never => false,
            StopOnFailure::Always => true,
            StopOnFailure::When(predicate) => predicate(error),
        }
    }

    fn stop_on_failure_enabled(&self) -> bool {
        !matches!(self.stop_on_failure, StopOnFailure::Never)
    }

    /// Whether a message that failed with the given error must be retried.
    pub(crate) fn should_retry_failed_message(&self, error: &HandlerError) -> bool {
        self.failed_message_retry_when
            .as_ref()
            .map(|predicate| predicate(error))
            .unwrap_or(true)
    }

    /// Whether offsets are stored by the consumer after each message is processed,
    /// instead of being stored by librdkafka as soon as each message is fetched.
    pub(crate) fn should_store_offsets_after_processing(&self) -> bool {
        self.auto_commit && (self.stop_on_failure_enabled() || self.failed_message_retries > 0)
    }

    /// The librdkafka options of the consumer.
    pub fn consumer_options(&self) -> Options {
        let mut options = Options::new();
        options.insert("metadata.broker.list".into(), self.brokers.clone());
        options.insert("enable.auto.commit".into(), self.auto_commit.to_string());

        if let Some(group_id) = &self.group_id {
            options.insert("group.id".into(), group_id.clone());
        }

        options.insert("bootstrap.servers".into(), self.brokers.clone());

        // With auto commit enabled, librdkafka stores the offset of each message as soon as it is
        // fetched and commits it in the background, even when the handler fails. When failed messages
        // are retried or stop the consumer, offsets are stored only after the message is processed.
        let mut overrides = Options::new();

        if self.should_store_offsets_after_processing() {
            overrides.insert("enable.auto.offset.store".into(), "false".into());
        }

        let security = security_options(self.security_protocol, self.sasl.as_ref());

        merge_options(
            &[
                &options,
                &security,
                &self.connection_options,
                &self.custom_options,
                &overrides,
            ],
            PRODUCER_ONLY_CONFIG_OPTIONS,
        )
    }

    /// The librdkafka options of the producer used to send messages to the dead letter queue.
    pub fn producer_options(&self) -> Options {
        let mut options = Options::new();
        options.insert("bootstrap.servers".into(), self.brokers.clone());
        options.insert("metadata.broker.list".into(), self.brokers.clone());

        let security = security_options(self.security_protocol, self.sasl.as_ref());
        let mut producer_options = merge_options(
            &[
                &options,
                &security,
                &self.connection_producer_options,
                &self.custom_options,
            ],
            CONSUMER_ONLY_CONFIG_OPTIONS,
        );

        // Dead letter queue messages are not published in transactions.
        producer_options.shift_remove("transactional.id");
        producer_options
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn producer_only_options_are_removed_from_consumer_options() {
        let mut config = ConsumerConfig::new("default", &ConnectionConfig::new("localhost:9092"));
        config.custom_options.insert("linger.ms".into(), "5".into());
        config.custom_options.insert("session.timeout.ms".into(), "6000".into());

        let consumer = config.consumer_options();
        let producer = config.producer_options();

        assert!(!consumer.contains_key("linger.ms"));
        assert_eq!(consumer["session.timeout.ms"], "6000");
        assert!(!producer.contains_key("session.timeout.ms"));
        assert_eq!(producer["linger.ms"], "5");
    }

    #[test]
    fn offsets_are_stored_after_processing_when_retrying_or_stopping_on_failure() {
        let mut config = ConsumerConfig::new("default", &ConnectionConfig::new("localhost:9092"));
        assert!(!config.consumer_options().contains_key("enable.auto.offset.store"));

        config.failed_message_retries = 2;
        assert_eq!(config.consumer_options()["enable.auto.offset.store"], "false");

        config.auto_commit = false;
        assert!(!config.consumer_options().contains_key("enable.auto.offset.store"));
    }

    #[test]
    fn sasl_settings_override_the_security_protocol() {
        let mut config = ConsumerConfig::new("default", &ConnectionConfig::new("localhost:9092"));
        config.sasl = Some(Sasl::new("user", "pass", "PLAIN").with_security_protocol(SecurityProtocol::SaslSsl));

        let options = config.consumer_options();

        assert_eq!(options["security.protocol"], "SASL_SSL");
        assert_eq!(options["sasl.username"], "user");
    }
}
