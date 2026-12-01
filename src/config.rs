//! The package configuration, the equivalent of the `config/kafka.php` file.

use std::fmt;
use std::path::PathBuf;
use std::str::FromStr;

use indexmap::IndexMap;
use laravel::config::{Env, Section};

use crate::error::Error;

/// The `kafka` configuration section, the equivalent of the `config/kafka.php` file.
///
/// It reads the same environment variables as the PHP package, so existing `.env` files keep
/// working. [`KafkaServiceProvider`](crate::KafkaServiceProvider) reads it from the
/// application's environment. Change a setting in code from `src/app.rs`:
///
/// ```
/// use laravel::Application;
/// use laravel_kafka::{KafkaConfig, KafkaServiceProvider};
///
/// Application::configure()
///     .with_providers(|providers| {
///         providers.add(KafkaServiceProvider::new());
///     })
///     .with_config(|config, _env| {
///         config.section_mut::<KafkaConfig>().brokers = "kafka-1:9092,kafka-2:9092".into();
///     });
/// ```
#[derive(Clone, Debug, PartialEq, Section)]
pub struct KafkaConfig {
    /// Your Kafka brokers url.
    #[env("KAFKA_BROKERS", default = "localhost:9092")]
    pub brokers: String,
    /// The default security protocol.
    #[env("KAFKA_SECURITY_PROTOCOL", default = "PLAINTEXT")]
    pub security_protocol: String,
    /// The default SASL configuration, read from `KAFKA_MECHANISMS`, `KAFKA_USERNAME` and
    /// `KAFKA_PASSWORD`.
    #[env(with = SaslConfig::from_env)]
    pub sasl: SaslConfig,
    /// The default consumer group id.
    #[env("KAFKA_CONSUMER_GROUP_ID", default = "group")]
    pub consumer_group_id: String,
    /// How long, in milliseconds, the consumer waits for a message.
    #[env("KAFKA_CONSUMER_DEFAULT_TIMEOUT", default = 2000)]
    pub consumer_timeout_ms: u64,
    /// The `auto.offset.reset` policy: `latest`, `earliest` or `none`.
    #[env("KAFKA_OFFSET_RESET", default = "latest")]
    pub offset_reset: String,
    /// Whether consumers commit offsets automatically.
    #[env("KAFKA_AUTO_COMMIT", default = true)]
    pub auto_commit: bool,
    /// Seconds to sleep on errors.
    #[env("KAFKA_ERROR_SLEEP", default = 5)]
    pub sleep_on_error: u64,
    /// The default partition.
    #[env("KAFKA_PARTITION", default = 0)]
    pub partition: i32,
    /// The compression codec: `none`, `gzip`, `lz4`, `snappy` or `zstd`.
    #[env("KAFKA_COMPRESSION_TYPE", default = "snappy")]
    pub compression: String,
    /// Whether debug is enabled.
    #[env("KAFKA_DEBUG", default = false)]
    pub debug: bool,
    /// The time, in milliseconds, to sleep between flush retries.
    #[section(default = 100)]
    pub flush_retry_sleep_in_ms: u64,
    /// The number of times the producer retries a flush.
    #[section(default = 10)]
    pub flush_retries: u32,
    /// The flush timeout, in milliseconds.
    #[section(default = 1000)]
    pub flush_timeout_in_ms: u64,
    /// Where the consumer restart signal is stored outside a Laravel application.
    ///
    /// Inside an application, the signal is stored in the default cache store, like the PHP
    /// package does.
    #[env(
        "KAFKA_RESTART_SIGNAL_PATH",
        default = "storage/framework/cache/laravel-kafka-consumer-restart"
    )]
    pub restart_signal_path: PathBuf,
    /// The header used to identify messages.
    #[env("MESSAGE_ID_KEY", default = "laravel-kafka::message-id")]
    pub message_id_key: String,
}

impl KafkaConfig {
    /// Read the configuration from the process environment, for use outside a Laravel
    /// application.
    pub fn from_process_env() -> Self {
        Self::from_env(&Env::from_process())
    }
}

/// The default SASL configuration.
#[derive(Clone, Debug, PartialEq)]
pub struct SaslConfig {
    pub mechanisms: String,
    pub username: Option<String>,
    pub password: Option<String>,
}

impl Default for SaslConfig {
    fn default() -> Self {
        Self {
            mechanisms: "PLAINTEXT".into(),
            username: None,
            password: None,
        }
    }
}

impl SaslConfig {
    fn from_env(env: &Env) -> Option<Self> {
        Some(Self {
            mechanisms: env
                .get::<String>("KAFKA_MECHANISMS")
                .filter(|mechanisms| !mechanisms.is_empty())
                .unwrap_or_else(|| Self::default().mechanisms),
            username: env.get("KAFKA_USERNAME"),
            password: env.get("KAFKA_PASSWORD"),
        })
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
