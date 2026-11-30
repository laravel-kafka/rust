//! The package configuration, the equivalent of the `config/kafka.php` file.

use std::fmt;
use std::path::PathBuf;
use std::str::FromStr;

use indexmap::IndexMap;

use crate::error::Error;

/// The package configuration.
///
/// [`KafkaConfig::from_env`] reads the same environment variables as the `config/kafka.php`
/// file of the PHP package, so existing `.env` files keep working.
#[derive(Clone, Debug, PartialEq)]
pub struct KafkaConfig {
    /// Your Kafka brokers url. `KAFKA_BROKERS`.
    pub brokers: String,
    /// The default security protocol. `KAFKA_SECURITY_PROTOCOL`.
    pub security_protocol: String,
    /// The default SASL configuration. `KAFKA_MECHANISMS`, `KAFKA_USERNAME` and `KAFKA_PASSWORD`.
    pub sasl: SaslConfig,
    /// The default consumer group id. `KAFKA_CONSUMER_GROUP_ID`.
    pub consumer_group_id: String,
    /// How long, in milliseconds, the consumer waits for a message. `KAFKA_CONSUMER_DEFAULT_TIMEOUT`.
    pub consumer_timeout_ms: u64,
    /// The `auto.offset.reset` policy: `latest`, `earliest` or `none`. `KAFKA_OFFSET_RESET`.
    pub offset_reset: String,
    /// Whether consumers commit offsets automatically. `KAFKA_AUTO_COMMIT`.
    pub auto_commit: bool,
    /// Seconds to sleep on errors. `KAFKA_ERROR_SLEEP`.
    pub sleep_on_error: u64,
    /// The default partition. `KAFKA_PARTITION`.
    pub partition: i32,
    /// The compression codec: `none`, `gzip`, `lz4`, `snappy` or `zstd`. `KAFKA_COMPRESSION_TYPE`.
    pub compression: String,
    /// Whether debug is enabled. `KAFKA_DEBUG`.
    pub debug: bool,
    /// The time, in milliseconds, to sleep between flush retries.
    pub flush_retry_sleep_in_ms: u64,
    /// The number of times the producer retries a flush.
    pub flush_retries: u32,
    /// The flush timeout, in milliseconds.
    pub flush_timeout_in_ms: u64,
    /// Where the consumer restart signal is stored. `KAFKA_RESTART_SIGNAL_PATH`.
    ///
    /// Inside a Laravel application, the signal is stored in the default cache store, like the
    /// PHP package does. Outside an application, it is stored in this file.
    pub restart_signal_path: PathBuf,
    /// The header used to identify messages. `MESSAGE_ID_KEY`.
    pub message_id_key: String,
}

/// The default SASL configuration.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct SaslConfig {
    pub mechanisms: String,
    pub username: Option<String>,
    pub password: Option<String>,
}

impl Default for KafkaConfig {
    fn default() -> Self {
        Self {
            brokers: "localhost:9092".into(),
            security_protocol: "PLAINTEXT".into(),
            sasl: SaslConfig {
                mechanisms: "PLAINTEXT".into(),
                username: None,
                password: None,
            },
            consumer_group_id: "group".into(),
            consumer_timeout_ms: 2000,
            offset_reset: "latest".into(),
            auto_commit: true,
            sleep_on_error: 5,
            partition: 0,
            compression: "snappy".into(),
            debug: false,
            flush_retry_sleep_in_ms: 100,
            flush_retries: 10,
            flush_timeout_in_ms: 1000,
            restart_signal_path: PathBuf::from("storage/framework/cache/laravel-kafka-consumer-restart"),
            message_id_key: "laravel-kafka::message-id".into(),
        }
    }
}

impl KafkaConfig {
    /// Build the configuration from the process environment, using the defaults of
    /// `config/kafka.php`.
    ///
    /// Inside a Laravel application, [`KafkaServiceProvider`](crate::KafkaServiceProvider)
    /// reads the same variables from the application's environment, `.env` included.
    pub fn from_env() -> Self {
        Self::from_lookup(|key| std::env::var(key).ok())
    }

    /// Build the configuration from the environment of a Laravel application, `.env` included.
    pub fn from_laravel_env(env: &laravel::config::Env) -> Self {
        Self::from_lookup(|key| env.get::<String>(key))
    }

    /// Build the configuration from a function that returns the value of an environment variable.
    pub fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Self {
        let defaults = Self::default();
        let env = Lookup(lookup);

        Self {
            brokers: env.string("KAFKA_BROKERS", defaults.brokers),
            security_protocol: env.string("KAFKA_SECURITY_PROTOCOL", defaults.security_protocol),
            sasl: SaslConfig {
                mechanisms: env.string("KAFKA_MECHANISMS", defaults.sasl.mechanisms),
                username: env.get("KAFKA_USERNAME"),
                password: env.get("KAFKA_PASSWORD"),
            },
            consumer_group_id: env.string("KAFKA_CONSUMER_GROUP_ID", defaults.consumer_group_id),
            consumer_timeout_ms: env.parse("KAFKA_CONSUMER_DEFAULT_TIMEOUT", defaults.consumer_timeout_ms),
            offset_reset: env.string("KAFKA_OFFSET_RESET", defaults.offset_reset),
            auto_commit: env.bool("KAFKA_AUTO_COMMIT", defaults.auto_commit),
            sleep_on_error: env.parse("KAFKA_ERROR_SLEEP", defaults.sleep_on_error),
            partition: env.parse("KAFKA_PARTITION", defaults.partition),
            compression: env.string("KAFKA_COMPRESSION_TYPE", defaults.compression),
            debug: env.bool("KAFKA_DEBUG", defaults.debug),
            flush_retry_sleep_in_ms: defaults.flush_retry_sleep_in_ms,
            flush_retries: defaults.flush_retries,
            flush_timeout_in_ms: defaults.flush_timeout_in_ms,
            restart_signal_path: env
                .get("KAFKA_RESTART_SIGNAL_PATH")
                .map(PathBuf::from)
                .unwrap_or(defaults.restart_signal_path),
            message_id_key: env.string("MESSAGE_ID_KEY", defaults.message_id_key),
        }
    }
}

struct Lookup<F>(F);

impl<F: Fn(&str) -> Option<String>> Lookup<F> {
    fn get(&self, key: &str) -> Option<String> {
        (self.0)(key)
    }

    fn string(&self, key: &str, default: String) -> String {
        self.get(key).filter(|value| !value.is_empty()).unwrap_or(default)
    }

    fn parse<T: FromStr>(&self, key: &str, default: T) -> T {
        self.get(key).and_then(|value| value.parse().ok()).unwrap_or(default)
    }

    fn bool(&self, key: &str, default: bool) -> bool {
        match self.get(key).map(|value| value.to_lowercase()) {
            Some(value) if matches!(value.as_str(), "true" | "1" | "(true)" | "on" | "yes") => true,
            Some(value) if matches!(value.as_str(), "false" | "0" | "(false)" | "off" | "no") => false,
            _ => default,
        }
    }
}

/// SASL authentication settings.
///
/// ```
/// use laravel_kafka::Sasl;
///
/// let sasl = Sasl::new("username", "password", "SCRAM-SHA-512")
///     .with_security_protocol("SASL_SSL");
/// ```
#[derive(Clone, PartialEq, Eq)]
pub struct Sasl {
    username: String,
    password: String,
    mechanisms: String,
    security_protocol: String,
}

impl fmt::Debug for Sasl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Sasl")
            .field("username", &self.username)
            .field("password", &"********")
            .field("mechanisms", &self.mechanisms)
            .field("security_protocol", &self.security_protocol)
            .finish()
    }
}

impl Sasl {
    /// SASL settings using the `SASL_PLAINTEXT` security protocol.
    pub fn new(username: impl Into<String>, password: impl Into<String>, mechanisms: impl Into<String>) -> Self {
        Self {
            username: username.into(),
            password: password.into(),
            mechanisms: mechanisms.into(),
            security_protocol: SASL_PLAINTEXT.into(),
        }
    }

    pub fn with_security_protocol(mut self, security_protocol: impl Into<String>) -> Self {
        self.security_protocol = security_protocol.into();
        self
    }

    pub fn username(&self) -> &str {
        &self.username
    }

    pub fn password(&self) -> &str {
        &self.password
    }

    pub fn mechanisms(&self) -> &str {
        &self.mechanisms
    }

    pub fn security_protocol(&self) -> &str {
        &self.security_protocol
    }
}

pub(crate) const SASL_PLAINTEXT: &str = "SASL_PLAINTEXT";
pub(crate) const SASL_SSL: &str = "SASL_SSL";

/// The partition assignment strategies supported by librdkafka.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RebalanceStrategy {
    /// Assigns partitions on a per topic basis.
    Range,
    /// Assigns partitions to consumers in a round robin fashion.
    RoundRobin,
    /// Keeps the assignment as balanced as possible, preserving existing assignments.
    Sticky,
    /// The sticky assignor, with cooperative rebalancing.
    CooperativeSticky,
}

impl RebalanceStrategy {
    pub const ALL: [RebalanceStrategy; 4] = [
        RebalanceStrategy::Range,
        RebalanceStrategy::RoundRobin,
        RebalanceStrategy::Sticky,
        RebalanceStrategy::CooperativeSticky,
    ];

    pub fn as_str(&self) -> &'static str {
        match self {
            RebalanceStrategy::Range => "range",
            RebalanceStrategy::RoundRobin => "roundrobin",
            RebalanceStrategy::Sticky => "sticky",
            RebalanceStrategy::CooperativeSticky => "cooperative-sticky",
        }
    }
}

impl fmt::Display for RebalanceStrategy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for RebalanceStrategy {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::ALL
            .into_iter()
            .find(|strategy| strategy.as_str() == value)
            .ok_or_else(|| {
                let valid: Vec<&str> = Self::ALL.iter().map(|strategy| strategy.as_str()).collect();
                Error::InvalidArgument(format!(
                    "Invalid rebalance strategy [{value}]. Valid strategies are: {}",
                    valid.join(", ")
                ))
            })
    }
}

pub(crate) const PRODUCER_ONLY_CONFIG_OPTIONS: &[&str] = &[
    "transactional.id",
    "transaction.timeout.ms",
    "enable.idempotence",
    "enable.gapless.guarantee",
    "queue.buffering.max.messages",
    "queue.buffering.max.kbytes",
    "queue.buffering.max.ms",
    "linger.ms",
    "message.send.max.retries",
    "retries",
    "retry.backoff.ms",
    "queue.buffering.backpressure.threshold",
    "compression.codec",
    "compression.type",
    "batch.num.messages",
    "batch.size",
    "delivery.report.only.error",
    "dr_cb",
    "dr_msg_cb",
    "sticky.partitioning.linger.ms",
];

pub(crate) const CONSUMER_ONLY_CONFIG_OPTIONS: &[&str] = &[
    "partition.assignment.strategy",
    "session.timeout.ms",
    "heartbeat.interval.ms",
    "group.protocol.type",
    "coordinator.query.interval.ms",
    "max.poll.interval.ms",
    "enable.auto.commit",
    "auto.commit.interval.ms",
    "enable.auto.offset.store",
    "queued.min.messages",
    "queued.max.messages.kbytes",
    "fetch.wait.max.ms",
    "fetch.message.max.bytes",
    "max.partition.fetch.bytes",
    "fetch.max.bytes",
    "fetch.min.bytes",
    "fetch.error.backoff.ms",
    "offset.store.method",
    "isolation.level",
    "consume_cb",
    "rebalance_cb",
    "offset_commit_cb",
    "enable.partition.eof",
    "check.crcs",
    "allow.auto.create.topics",
    "auto.offset.reset",
];

pub(crate) type Options = IndexMap<String, String>;

/// The SASL options, used only when the security protocol is SASL_PLAINTEXT or SASL_SSL.
pub(crate) fn sasl_options(security_protocol: Option<&str>, sasl: Option<&Sasl>) -> Options {
    let using_sasl = security_protocol
        .map(|protocol| {
            let protocol = protocol.to_uppercase();
            protocol == SASL_PLAINTEXT || protocol == SASL_SSL
        })
        .unwrap_or(false);

    let mut options = Options::new();

    if let (true, Some(sasl)) = (using_sasl, sasl) {
        options.insert("sasl.username".into(), sasl.username.clone());
        options.insert("sasl.password".into(), sasl.password.clone());
        options.insert("sasl.mechanisms".into(), sasl.mechanisms.clone());
        options.insert("security.protocol".into(), sasl.security_protocol.clone());
    }

    options
}

/// Merge the given option maps in order, removing the options that do not apply.
pub(crate) fn merge_options(maps: &[&Options], excluded: &[&str]) -> Options {
    let mut options = Options::new();

    for map in maps {
        for (key, value) in map.iter() {
            options.insert(key.clone(), value.clone());
        }
    }

    options.retain(|key, _| !excluded.contains(&key.as_str()));
    options
}

pub(crate) fn client_config(options: &Options) -> rdkafka::ClientConfig {
    let mut config = rdkafka::ClientConfig::new();

    for (key, value) in options {
        config.set(key, value);
    }

    config
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn it_parses_rebalance_strategies() {
        assert_eq!(
            "roundrobin".parse::<RebalanceStrategy>().unwrap(),
            RebalanceStrategy::RoundRobin
        );

        let error = "invalid".parse::<RebalanceStrategy>().unwrap_err();
        assert_eq!(
            error.to_string(),
            "Invalid rebalance strategy [invalid]. Valid strategies are: range, roundrobin, sticky, cooperative-sticky"
        );
    }

    #[test]
    fn sasl_options_are_used_only_with_sasl_protocols() {
        let sasl = Sasl::new("user", "pass", "PLAIN");

        assert!(sasl_options(Some("PLAINTEXT"), Some(&sasl)).is_empty());
        assert_eq!(sasl_options(Some("sasl_ssl"), Some(&sasl)).len(), 4);
    }

    #[test]
    fn sasl_debug_output_hides_the_password() {
        let sasl = Sasl::new("user", "secret", "PLAIN");

        assert!(!format!("{sasl:?}").contains("secret"));
    }
}
