use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use laravel::time::{ExactDuration, Span};

use crate::config::{
    CONSUMER_ONLY_CONFIG_OPTIONS, ConnectionConfig, Options, PRODUCER_ONLY_CONFIG_OPTIONS, Sasl, SecurityProtocol,
    merge_options, security_options,
};
use crate::error::HandlerError;
use crate::message::TopicPartition;

pub(crate) type ErrorPredicate = Arc<dyn Fn(&HandlerError) -> bool + Send + Sync>;

/// Whether a message that failed is skipped when there is no dead letter queue, instead of
/// stopping the consumer.
#[derive(Clone, Default)]
pub(crate) enum SkipFailedMessages {
    #[default]
    Never,
    Always,
    When(ErrorPredicate),
}

impl fmt::Debug for SkipFailedMessages {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            SkipFailedMessages::Never => "Never",
            SkipFailedMessages::Always => "Always",
            SkipFailedMessages::When(_) => "When(..)",
        })
    }
}

/// How long to wait before each retry of a failed message: one duration for every retry, or a
/// list with one duration per retry, whose last value is used for the remaining retries.
///
/// ```
/// use std::time::Duration;
/// use laravel::time::ToSpan;
/// use laravel_kafka::Backoff;
///
/// let every_retry = Backoff::from(Duration::from_secs(1));
/// let growing = Backoff::from([1.seconds(), 5.seconds(), 10.seconds()]);
///
/// assert_eq!(growing.before_retry(1), Duration::from_secs(1));
/// assert_eq!(growing.before_retry(4), Duration::from_secs(10));
/// ```
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Backoff(Vec<Duration>);

impl Backoff {
    /// No wait between retries.
    pub fn none() -> Self {
        Self::default()
    }

    /// The time to wait before the given retry, starting at 1.
    pub fn before_retry(&self, retry: u32) -> Duration {
        let index = (retry.max(1) - 1) as usize;

        self.0
            .get(index)
            .or_else(|| self.0.last())
            .copied()
            .unwrap_or(Duration::ZERO)
    }

    /// The durations of the backoff.
    pub fn durations(&self) -> &[Duration] {
        &self.0
    }
}

fn exact(duration: impl Into<ExactDuration>) -> Duration {
    duration.into().into()
}

impl From<Duration> for Backoff {
    fn from(duration: Duration) -> Self {
        Self(vec![duration])
    }
}

impl From<ExactDuration> for Backoff {
    fn from(duration: ExactDuration) -> Self {
        Self(vec![duration.into()])
    }
}

impl From<Span> for Backoff {
    fn from(span: Span) -> Self {
        Self(vec![exact(span)])
    }
}

impl<D: Into<ExactDuration>, const N: usize> From<[D; N]> for Backoff {
    fn from(durations: [D; N]) -> Self {
        Self(durations.into_iter().map(exact).collect())
    }
}

impl<D: Into<ExactDuration>> From<Vec<D>> for Backoff {
    fn from(durations: Vec<D>) -> Self {
        Self(durations.into_iter().map(exact).collect())
    }
}

/// The settings of a consumer, built by the [`crate::ConsumerBuilder`].
#[derive(Clone)]
pub struct ConsumerConfig {
    pub(crate) connection: String,
    pub(crate) name: Option<String>,
    pub(crate) brokers: String,
    pub(crate) topics: Vec<String>,
    pub(crate) security_protocol: SecurityProtocol,
    pub(crate) group_id: Option<String>,
    pub(crate) sasl: Option<Sasl>,
    pub(crate) dlq: Option<String>,
    pub(crate) max_messages: Option<u64>,
    pub(crate) auto_commit: bool,
    pub(crate) custom_options: Options,
    pub(crate) stop_when_empty: bool,
    pub(crate) restart_interval: Duration,
    pub(crate) max_time: Option<u64>,
    pub(crate) partition_assignment: Vec<TopicPartition>,
    pub(crate) skip_failed_messages: SkipFailedMessages,
    pub(crate) failed_message_retries: u32,
    pub(crate) failed_message_retry_backoff: Backoff,
    pub(crate) failed_message_retry_when: Option<ErrorPredicate>,
    pub(crate) timeout_ms: u64,
    /// How long publishing a failed message to the dead letter queue may take.
    pub(crate) dlq_timeout: Duration,
    /// The options of the connection, applied before the options of the consumer.
    pub(crate) connection_options: Options,
    /// The producer options of the connection, used to send messages to the dead letter queue.
    pub(crate) connection_producer_options: Options,
}

impl fmt::Debug for ConsumerConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConsumerConfig")
            .field("name", &self.name())
            .field("connection", &self.connection)
            .field("brokers", &self.brokers)
            .field("topics", &self.topics)
            .field("group_id", &self.group_id)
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

        let flush_timeout = Duration::from_millis(connection.producer.flush_timeout_ms);

        Self {
            connection: name.to_owned(),
            name: None,
            brokers: connection.brokers.clone(),
            topics: Vec::new(),
            security_protocol: connection.security_protocol,
            group_id: Some(connection.consumer.group_id.clone()),
            sasl: connection.sasl.clone(),
            dlq: None,
            max_messages: None,
            auto_commit: connection.consumer.auto_commit,
            custom_options: Options::new(),
            stop_when_empty: false,
            restart_interval: Duration::from_millis(1000),
            max_time: None,
            partition_assignment: Vec::new(),
            skip_failed_messages: SkipFailedMessages::Never,
            failed_message_retries: 0,
            failed_message_retry_backoff: Backoff::none(),
            failed_message_retry_when: None,
            timeout_ms: connection.consumer.timeout_ms,
            dlq_timeout: flush_timeout * connection.producer.flush_retries.max(1),
            connection_options,
            connection_producer_options,
        }
    }

    /// The name of the consumer, which identifies it in events and when restarting it.
    /// Consumers without a name are named after the topics they subscribe to, or the topics of
    /// the partitions assigned to them.
    pub fn name(&self) -> String {
        if let Some(name) = &self.name {
            return name.clone();
        }

        let mut topics: Vec<&str> = if self.topics.is_empty() {
            self.partition_assignment.iter().map(TopicPartition::topic).collect()
        } else {
            self.topics.iter().map(String::as_str).collect()
        };

        let mut seen = Vec::new();
        topics.retain(|topic| {
            let new = !seen.contains(topic);
            seen.push(*topic);
            new
        });

        topics.join(",")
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

    /// The dead letter queue topic, resolved when the consumer is built.
    pub fn dlq(&self) -> Option<&str> {
        self.dlq.as_deref()
    }

    /// How many messages the consumer handles before stopping, or `None` for no limit.
    pub fn max_messages(&self) -> Option<u64> {
        self.max_messages
    }

    /// The maximum time to consume, in seconds, or `None` to consume forever.
    pub fn max_time(&self) -> Option<u64> {
        self.max_time
    }

    pub fn is_auto_commit(&self) -> bool {
        self.auto_commit
    }

    /// Whether the consumer stops once there are no messages left in its partitions.
    pub fn should_stop_when_empty(&self) -> bool {
        self.stop_when_empty
    }

    pub fn partition_assignment(&self) -> &[TopicPartition] {
        &self.partition_assignment
    }

    pub fn failed_message_retries(&self) -> u32 {
        self.failed_message_retries
    }

    /// The time to wait before each retry of a failed message.
    pub fn failed_message_retry_backoff(&self) -> &Backoff {
        &self.failed_message_retry_backoff
    }

    pub(crate) fn should_send_to_dlq(&self) -> bool {
        self.dlq.is_some()
    }

    pub(crate) fn should_assign_topic_partitions(&self) -> bool {
        !self.partition_assignment.is_empty()
    }

    /// Whether a message that failed with the given error is skipped when there is no dead
    /// letter queue, instead of stopping the consumer.
    pub(crate) fn should_skip_failed_message(&self, error: &HandlerError) -> bool {
        match &self.skip_failed_messages {
            SkipFailedMessages::Never => false,
            SkipFailedMessages::Always => true,
            SkipFailedMessages::When(predicate) => predicate(error),
        }
    }

    /// Whether a message that failed with the given error must be retried.
    pub(crate) fn should_retry_failed_message(&self, error: &HandlerError) -> bool {
        self.failed_message_retry_when
            .as_ref()
            .map(|predicate| predicate(error))
            .unwrap_or(true)
    }

    /// With auto commit, the consumer stores the offset of each message after it is processed
    /// or skipped, and librdkafka commits the stored offsets in the background, instead of
    /// storing them as soon as messages are fetched.
    pub(crate) fn should_store_offsets_after_processing(&self) -> bool {
        self.auto_commit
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

        // By default, librdkafka stores the offset of each message as soon as it is fetched and
        // commits it in the background, even when the handler fails. With auto commit, offsets
        // are stored by the consumer instead, only after each message is processed or skipped.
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
        producer_options.shift_remove(crate::config::TRANSACTIONAL_ID);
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
    fn the_dead_letter_queue_producer_is_never_transactional() {
        let connection = ConnectionConfig::new("localhost:9092")
            .with_option("transactional.id", "app")
            .with_producer_option("transactional.id", "app");
        let mut config = ConsumerConfig::new("default", &connection);
        config.custom_options.insert("transactional.id".into(), "app".into());

        assert!(!config.producer_options().contains_key("transactional.id"));
    }

    #[test]
    fn offsets_are_stored_after_processing_whenever_auto_commit_is_enabled() {
        let mut config = ConsumerConfig::new("default", &ConnectionConfig::new("localhost:9092"));
        config
            .custom_options
            .insert("enable.auto.offset.store".into(), "true".into());
        assert_eq!(config.consumer_options()["enable.auto.offset.store"], "false");

        config.auto_commit = false;
        assert_eq!(config.consumer_options()["enable.auto.offset.store"], "true");
    }

    #[test]
    fn sasl_settings_override_the_security_protocol() {
        let mut config = ConsumerConfig::new("default", &ConnectionConfig::new("localhost:9092"));
        config.sasl = Some(Sasl::new("user", "pass", "PLAIN").with_security_protocol(SecurityProtocol::SaslSsl));

        let options = config.consumer_options();

        assert_eq!(options["security.protocol"], "SASL_SSL");
        assert_eq!(options["sasl.username"], "user");
    }

    #[test]
    fn consumers_without_a_name_are_named_after_their_topics() {
        let mut config = ConsumerConfig::new("default", &ConnectionConfig::new("localhost:9092"));
        config.topics = vec!["orders".into(), "payments".into()];
        assert_eq!(config.name(), "orders,payments");

        config.topics.clear();
        config.partition_assignment = vec![TopicPartition::new("refunds", 0), TopicPartition::new("refunds", 1)];
        assert_eq!(config.name(), "refunds");

        config.name = Some("billing".into());
        assert_eq!(config.name(), "billing");
    }

    #[test]
    fn backoff_lists_repeat_their_last_value() {
        let backoff = Backoff::from([Duration::from_millis(10), Duration::from_millis(20)]);

        assert_eq!(backoff.before_retry(1), Duration::from_millis(10));
        assert_eq!(backoff.before_retry(2), Duration::from_millis(20));
        assert_eq!(backoff.before_retry(3), Duration::from_millis(20));
        assert_eq!(Backoff::none().before_retry(1), Duration::ZERO);
    }
}
