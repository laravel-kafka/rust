//! The package configuration, the equivalent of the `config/kafka.php` file.

use std::fmt;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use indexmap::IndexMap;
use laravel::config::Env;

use crate::error::Error;
use crate::serializers::{MessageDeserializer, MessageSerializer};

/// How long transactions wait for Kafka by default, in milliseconds.
pub(crate) const DEFAULT_TRANSACTION_TIMEOUT_MS: u64 = 30_000;

/// The default name of the header holding the message id.
pub const DEFAULT_MESSAGE_ID_KEY: &str = "laravel-kafka::message-id";

/// The `kafka` configuration section, the equivalent of the `config/kafka.php` file.
///
/// It defines named connections, each one pointing to a Kafka cluster. The `default`
/// connection reads the same environment variables as the PHP package. Add connections, or
/// change a setting, from `src/app.rs`:
///
/// ```
/// use laravel::Application;
/// use laravel_kafka::{ConnectionConfig, KafkaConfig, KafkaServiceProvider};
///
/// Application::configure()
///     .with_providers(|providers| {
///         providers.add(KafkaServiceProvider::new());
///     })
///     .with_config(|config, _env| {
///         let kafka = config.section_mut::<KafkaConfig>();
///
///         kafka.connection_mut("default").brokers = "kafka-1:9092,kafka-2:9092".into();
///         kafka.add_connection("analytics", ConnectionConfig::new("analytics-kafka:9092"));
///     });
/// ```
#[derive(Clone, Debug)]
pub struct KafkaConfig {
    /// The connection used when none is given, read from `KAFKA_CONNECTION`.
    pub default: String,
    /// The connections, by name.
    pub connections: IndexMap<String, ConnectionConfig>,
    /// The header used to store the message id, read from `KAFKA_MESSAGE_ID_KEY`.
    pub message_id_key: String,
    /// The cache store holding the consumer restart signal inside a Laravel application, read
    /// from `KAFKA_CACHE_STORE`. When `None`, the default cache store of the application is used.
    /// Consumers and `kafka:restart` must share it, so pick a store every server reaches, such
    /// as `database` or `redis`.
    pub cache_store: Option<String>,
    /// Where the consumer restart signal is stored outside a Laravel application, read from
    /// `KAFKA_RESTART_SIGNAL_PATH`. Inside an application, the signal is stored in the
    /// [`cache_store`](Self::cache_store), like the PHP package does.
    pub restart_signal_path: std::path::PathBuf,
}

impl Default for KafkaConfig {
    fn default() -> Self {
        Self::from_env(&Env::default())
    }
}

impl KafkaConfig {
    /// Read the configuration from the environment of a Laravel application.
    pub fn from_env(env: &Env) -> Self {
        let mut connections = IndexMap::new();
        connections.insert("default".to_owned(), ConnectionConfig::from_env(env));

        Self {
            default: string(env, "KAFKA_CONNECTION").unwrap_or_else(|| "default".into()),
            connections,
            message_id_key: string(env, "KAFKA_MESSAGE_ID_KEY").unwrap_or_else(|| DEFAULT_MESSAGE_ID_KEY.into()),
            cache_store: string(env, "KAFKA_CACHE_STORE"),
            restart_signal_path: string(env, "KAFKA_RESTART_SIGNAL_PATH")
                .unwrap_or_else(|| "storage/framework/cache/laravel-kafka-consumer-restart".into())
                .into(),
        }
    }

    /// Read the configuration from the process environment, for use outside a Laravel
    /// application.
    pub fn from_process_env() -> Self {
        Self::from_env(&Env::from_process())
    }

    /// Add a connection, or replace the connection with the same name.
    pub fn add_connection(&mut self, name: impl Into<String>, connection: ConnectionConfig) -> &mut Self {
        self.connections.insert(name.into(), connection);
        self
    }

    /// The connection with the given name.
    pub fn connection(&self, name: &str) -> Option<&ConnectionConfig> {
        self.connections.get(name)
    }

    /// The connection with the given name, to change its settings.
    ///
    /// # Panics
    ///
    /// Panics when there is no connection with that name.
    #[track_caller]
    pub fn connection_mut(&mut self, name: &str) -> &mut ConnectionConfig {
        self.connections
            .get_mut(name)
            .unwrap_or_else(|| panic!("The Kafka connection [{name}] is not configured."))
    }

    /// The default connection.
    pub fn default_connection(&self) -> Option<&ConnectionConfig> {
        self.connections.get(&self.default)
    }
}

fn string(env: &Env, key: &str) -> Option<String> {
    env.get::<String>(key).filter(|value| !value.is_empty())
}

/// A boolean variable, accepting the spellings of the PHP package. Any other value is recorded
/// as invalid, which stops the application from starting.
fn boolean(env: &Env, key: &str) -> Option<bool> {
    match string(env, key)?.to_lowercase().as_str() {
        "true" | "1" | "(true)" | "on" | "yes" => Some(true),
        "false" | "0" | "(false)" | "off" | "no" => Some(false),
        _ => env.get::<bool>(key),
    }
}

/// A variable parsed into `T`. An invalid value is recorded, which stops the application from
/// starting, instead of silently falling back to the default.
fn parsed<T>(env: &Env, key: &str) -> Option<T>
where
    T: FromStr,
    T::Err: fmt::Display,
{
    string(env, key)?;

    env.get::<T>(key)
}

/// The slug of the application name, the default consumer group.
fn slug(name: &str) -> String {
    let mut slug = String::new();

    for character in name.chars() {
        if character.is_alphanumeric() {
            slug.extend(character.to_lowercase());
        } else if !slug.is_empty() && !slug.ends_with('-') {
            slug.push('-');
        }
    }

    let slug = slug.trim_end_matches('-').to_owned();

    if slug.is_empty() { "laravel".into() } else { slug }
}

/// A connection to a Kafka cluster.
///
/// ```
/// use laravel_kafka::{ConnectionConfig, Sasl, SaslMechanism, SecurityProtocol};
///
/// let connection = ConnectionConfig::new("kafka-1:9092")
///     .with_security_protocol(SecurityProtocol::Ssl)
///     .with_sasl(Sasl::new("user", "secret", SaslMechanism::ScramSha512))
///     .with_option("client.id", "billing")
///     .with_producer_option("linger.ms", 5)
///     .with_consumer_option("auto.offset.reset", "earliest");
/// ```
#[derive(Clone)]
pub struct ConnectionConfig {
    /// The brokers, as a comma separated list.
    pub brokers: String,
    /// The security protocol. With SASL credentials, the SASL protocol keeping its encryption is used.
    pub security_protocol: SecurityProtocol,
    /// The SASL credentials, used when they are set.
    pub sasl: Option<Sasl>,
    /// librdkafka options applied to both producers and consumers.
    pub options: Options,
    /// The producer settings.
    pub producer: ProducerSettings,
    /// The consumer settings.
    pub consumer: ConsumerSettings,
}

impl fmt::Debug for ConnectionConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConnectionConfig")
            .field("brokers", &self.brokers)
            .field("security_protocol", &self.security_protocol)
            .field("sasl", &self.sasl)
            .field("options", &self.options)
            .field("producer", &self.producer)
            .field("consumer", &self.consumer)
            .finish()
    }
}

/// The producer settings of a connection.
#[derive(Clone)]
pub struct ProducerSettings {
    /// How long, in milliseconds, a flush waits for queued messages to be delivered.
    pub flush_timeout_ms: u64,
    /// How many times a flush is retried.
    pub flush_retries: u32,
    /// How long, in milliseconds, to wait between flush retries.
    pub flush_retry_sleep_ms: u64,
    /// How long, in milliseconds, to wait for Kafka when initializing, committing or aborting a
    /// transaction, on connections with a `transactional.id`. Defaults to 30 seconds, and must be
    /// at least 1 millisecond.
    pub transaction_timeout_ms: u64,
    /// librdkafka options applied only to the producer.
    pub options: Options,
    /// The serializer of the messages published through this connection, instead of the
    /// `MessageSerializer` bound in the container.
    pub serializer: Option<Arc<dyn MessageSerializer>>,
}

impl fmt::Debug for ProducerSettings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProducerSettings")
            .field("flush_timeout_ms", &self.flush_timeout_ms)
            .field("flush_retries", &self.flush_retries)
            .field("flush_retry_sleep_ms", &self.flush_retry_sleep_ms)
            .field("transaction_timeout_ms", &self.transaction_timeout_ms)
            .field("options", &self.options)
            .field("serializer", &self.serializer.is_some())
            .finish()
    }
}

/// The consumer settings of a connection.
#[derive(Clone)]
pub struct ConsumerSettings {
    /// The consumer group, `KAFKA_CONSUMER_GROUP_ID`, or the slug of `APP_NAME`.
    pub group_id: String,
    /// Whether offsets are committed automatically, `KAFKA_AUTO_COMMIT`. The offset of each
    /// message is stored once it is handled, and librdkafka commits the stored offsets in the
    /// background, every `auto.commit.interval.ms`.
    pub auto_commit: bool,
    /// How long, in milliseconds, a consumer waits for a message, `KAFKA_CONSUMER_DEFAULT_TIMEOUT`.
    pub timeout_ms: u64,
    /// librdkafka options applied only to consumers, such as `auto.offset.reset`.
    pub options: Options,
    /// The deserializer of the messages consumed through this connection, instead of the
    /// `MessageDeserializer` bound in the container.
    pub deserializer: Option<Arc<dyn MessageDeserializer>>,
}

impl fmt::Debug for ConsumerSettings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConsumerSettings")
            .field("group_id", &self.group_id)
            .field("auto_commit", &self.auto_commit)
            .field("timeout_ms", &self.timeout_ms)
            .field("options", &self.options)
            .field("deserializer", &self.deserializer.is_some())
            .finish()
    }
}

impl ConnectionConfig {
    /// A connection to the given brokers, with the default settings.
    pub fn new(brokers: impl Into<String>) -> Self {
        let mut producer_options = Options::new();
        producer_options.insert("compression.codec".into(), "snappy".into());

        let mut consumer_options = Options::new();
        consumer_options.insert("auto.offset.reset".into(), "latest".into());

        Self {
            brokers: brokers.into(),
            security_protocol: SecurityProtocol::Plaintext,
            sasl: None,
            options: Options::new(),
            producer: ProducerSettings {
                flush_timeout_ms: 1000,
                flush_retries: 10,
                flush_retry_sleep_ms: 100,
                transaction_timeout_ms: DEFAULT_TRANSACTION_TIMEOUT_MS,
                options: producer_options,
                serializer: None,
            },
            consumer: ConsumerSettings {
                group_id: "laravel".into(),
                auto_commit: true,
                timeout_ms: 2000,
                options: consumer_options,
                deserializer: None,
            },
        }
    }

    /// The `default` connection, read from the same environment variables as the PHP package,
    /// and from `KAFKA_DEBUG`, which only this package reads: when true, it sets the librdkafka
    /// `debug` option to `all`.
    pub fn from_env(env: &Env) -> Self {
        let mut connection = Self::new(string(env, "KAFKA_BROKERS").unwrap_or_else(|| "localhost:9092".into()));

        if let Some(protocol) = parsed::<SecurityProtocol>(env, "KAFKA_SECURITY_PROTOCOL") {
            connection.security_protocol = protocol;
        }

        if let Some(username) = string(env, "KAFKA_USERNAME") {
            connection.sasl = Some(Sasl::new(
                username,
                string(env, "KAFKA_PASSWORD").unwrap_or_default(),
                string(env, "KAFKA_MECHANISM").unwrap_or_else(|| "PLAIN".into()),
            ));
        }

        if boolean(env, "KAFKA_DEBUG") == Some(true) {
            connection.options.insert("debug".into(), "all".into());
        }

        if let Some(compression) = string(env, "KAFKA_COMPRESSION_TYPE") {
            connection
                .producer
                .options
                .insert("compression.codec".into(), compression);
        }

        connection.consumer.group_id = string(env, "KAFKA_CONSUMER_GROUP_ID")
            .unwrap_or_else(|| slug(&string(env, "APP_NAME").unwrap_or_else(|| "laravel".into())));

        if let Some(auto_commit) = boolean(env, "KAFKA_AUTO_COMMIT") {
            connection.consumer.auto_commit = auto_commit;
        }

        if let Some(timeout) = parsed::<u64>(env, "KAFKA_CONSUMER_DEFAULT_TIMEOUT") {
            connection.consumer.timeout_ms = timeout;
        }

        if let Some(offset_reset) = string(env, "KAFKA_OFFSET_RESET") {
            connection
                .consumer
                .options
                .insert("auto.offset.reset".into(), offset_reset);
        }

        connection
    }

    /// Set the security protocol.
    pub fn with_security_protocol(mut self, protocol: SecurityProtocol) -> Self {
        self.security_protocol = protocol;
        self
    }

    /// Authenticate with SASL.
    pub fn with_sasl(mut self, sasl: Sasl) -> Self {
        self.sasl = Some(sasl);
        self
    }

    /// Set a librdkafka option applied to both producers and consumers.
    pub fn with_option(mut self, name: impl Into<String>, value: impl ToString) -> Self {
        self.options.insert(name.into(), value.to_string());
        self
    }

    /// Set a librdkafka option applied only to the producer.
    pub fn with_producer_option(mut self, name: impl Into<String>, value: impl ToString) -> Self {
        self.producer.options.insert(name.into(), value.to_string());
        self
    }

    /// Set a librdkafka option applied only to consumers.
    pub fn with_consumer_option(mut self, name: impl Into<String>, value: impl ToString) -> Self {
        self.consumer.options.insert(name.into(), value.to_string());
        self
    }

    /// Set how long to wait for Kafka when initializing, committing or aborting a transaction,
    /// 30 seconds by default. They wait for the transaction coordinator of the cluster, and a
    /// commit also waits for its messages to be delivered, so allow for the latency of the
    /// cluster. The timeout is kept in milliseconds, and must be at least 1 millisecond.
    pub fn with_transaction_timeout(mut self, timeout: Duration) -> Self {
        self.producer.transaction_timeout_ms = u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX);
        self
    }

    /// Set the default consumer group.
    pub fn with_group_id(mut self, group_id: impl Into<String>) -> Self {
        self.consumer.group_id = group_id.into();
        self
    }

    /// Serialize the messages published through this connection with the given serializer.
    pub fn with_serializer(mut self, serializer: impl MessageSerializer) -> Self {
        self.producer.serializer = Some(Arc::new(serializer));
        self
    }

    /// Deserialize the messages consumed through this connection with the given deserializer.
    pub fn with_deserializer(mut self, deserializer: impl MessageDeserializer) -> Self {
        self.consumer.deserializer = Some(Arc::new(deserializer));
        self
    }

    /// The security protocol actually used: with SASL credentials, the SASL protocol keeping
    /// the configured encryption.
    pub fn resolved_security_protocol(&self) -> SecurityProtocol {
        match &self.sasl {
            Some(sasl) => sasl
                .security_protocol
                .unwrap_or_else(|| self.security_protocol.for_sasl()),
            None => self.security_protocol,
        }
    }

    /// Whether the producer of this connection has a `transactional.id`, in the `options` of the
    /// connection or in its producer options, so it only publishes messages inside transactions.
    /// A blank `transactional.id`, such as one read from an environment variable that is not
    /// set, is ignored.
    pub fn is_transactional(&self) -> bool {
        self.producer
            .options
            .get(TRANSACTIONAL_ID)
            .or_else(|| self.options.get(TRANSACTIONAL_ID))
            .is_some_and(|id| !id.trim().is_empty())
    }

    /// The connection options shared by producers and consumers: brokers, security and the
    /// `options` of the connection.
    pub(crate) fn client_options(&self) -> Options {
        let mut options = Options::new();
        options.insert("bootstrap.servers".into(), self.brokers.clone());
        options.insert("metadata.broker.list".into(), self.brokers.clone());
        options.extend(security_options(self.security_protocol, self.sasl.as_ref()));
        options.extend(self.options.clone());
        options
    }

    /// The librdkafka options of the producer of this connection.
    pub(crate) fn producer_client_options(&self) -> Options {
        let mut options = self.client_options();
        options.extend(self.producer.options.clone());
        options.retain(|key, _| !CONSUMER_ONLY_CONFIG_OPTIONS.contains(&key.as_str()));

        // librdkafka ignores an empty id, but trims a blank one into an empty id, which makes
        // the producer transactional.
        if !self.is_transactional() {
            options.shift_remove(TRANSACTIONAL_ID);
        }

        options
    }
}

/// The security options for the given protocol and SASL credentials.
pub(crate) fn security_options(protocol: SecurityProtocol, sasl: Option<&Sasl>) -> Options {
    let mut options = Options::new();

    match sasl {
        Some(sasl) => {
            let protocol = sasl.security_protocol.unwrap_or_else(|| protocol.for_sasl());
            options.insert("security.protocol".into(), protocol.as_str().into());
            options.insert("sasl.mechanisms".into(), sasl.mechanism.clone());
            options.insert("sasl.username".into(), sasl.username.clone());
            options.insert("sasl.password".into(), sasl.password.clone());
        }
        None => {
            options.insert("security.protocol".into(), protocol.as_str().into());
        }
    }

    options
}

/// The security protocols supported by librdkafka.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SecurityProtocol {
    /// No encryption and no authentication.
    #[default]
    Plaintext,
    /// TLS encryption, with optional TLS client authentication.
    Ssl,
    /// SASL authentication, without encryption.
    SaslPlaintext,
    /// SASL authentication over TLS encryption.
    SaslSsl,
}

impl SecurityProtocol {
    pub fn as_str(&self) -> &'static str {
        match self {
            SecurityProtocol::Plaintext => "PLAINTEXT",
            SecurityProtocol::Ssl => "SSL",
            SecurityProtocol::SaslPlaintext => "SASL_PLAINTEXT",
            SecurityProtocol::SaslSsl => "SASL_SSL",
        }
    }

    /// The SASL protocol to use instead of this one when authenticating with SASL. The
    /// encryption is kept, so adding SASL credentials never makes a client connect unencrypted.
    pub fn for_sasl(self) -> SecurityProtocol {
        match self {
            SecurityProtocol::Ssl | SecurityProtocol::SaslSsl => SecurityProtocol::SaslSsl,
            SecurityProtocol::Plaintext | SecurityProtocol::SaslPlaintext => SecurityProtocol::SaslPlaintext,
        }
    }
}

impl fmt::Display for SecurityProtocol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for SecurityProtocol {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.to_uppercase().as_str() {
            "PLAINTEXT" => Ok(SecurityProtocol::Plaintext),
            "SSL" => Ok(SecurityProtocol::Ssl),
            "SASL_PLAINTEXT" => Ok(SecurityProtocol::SaslPlaintext),
            "SASL_SSL" => Ok(SecurityProtocol::SaslSsl),
            _ => Err(Error::InvalidArgument(format!(
                "Invalid security protocol [{value}]. Valid protocols are: PLAINTEXT, SSL, SASL_PLAINTEXT, SASL_SSL"
            ))),
        }
    }
}

/// The SASL mechanisms supported by librdkafka.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SaslMechanism {
    /// A username and a password sent in clear text, so it should be used with `SASL_SSL`.
    Plain,
    /// A username and a password, with a salted challenge instead of the password.
    ScramSha256,
    /// A username and a password, with a salted challenge instead of the password.
    ScramSha512,
    /// Kerberos.
    Gssapi,
    /// OAuth 2.0 tokens.
    OAuthBearer,
}

impl SaslMechanism {
    pub fn as_str(&self) -> &'static str {
        match self {
            SaslMechanism::Plain => "PLAIN",
            SaslMechanism::ScramSha256 => "SCRAM-SHA-256",
            SaslMechanism::ScramSha512 => "SCRAM-SHA-512",
            SaslMechanism::Gssapi => "GSSAPI",
            SaslMechanism::OAuthBearer => "OAUTHBEARER",
        }
    }
}

impl From<SaslMechanism> for String {
    fn from(mechanism: SaslMechanism) -> Self {
        mechanism.as_str().to_owned()
    }
}

impl fmt::Display for SaslMechanism {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// SASL credentials.
///
/// ```
/// use laravel_kafka::{Sasl, SaslMechanism};
///
/// let sasl = Sasl::new("username", "password", SaslMechanism::ScramSha512);
/// ```
#[derive(Clone, PartialEq, Eq)]
pub struct Sasl {
    username: String,
    password: String,
    mechanism: String,
    security_protocol: Option<SecurityProtocol>,
}

impl fmt::Debug for Sasl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Sasl")
            .field("username", &self.username)
            .field("password", &"********")
            .field("mechanism", &self.mechanism)
            .field("security_protocol", &self.security_protocol)
            .finish()
    }
}

impl Sasl {
    /// SASL credentials. The security protocol keeps the encryption of the connection:
    /// `SASL_SSL` when it uses `SSL` or `SASL_SSL`, and `SASL_PLAINTEXT` otherwise.
    pub fn new(username: impl Into<String>, password: impl Into<String>, mechanism: impl Into<String>) -> Self {
        Self {
            username: username.into(),
            password: password.into(),
            mechanism: mechanism.into(),
            security_protocol: None,
        }
    }

    /// Use the given SASL security protocol instead of the one keeping the encryption of the connection.
    pub fn with_security_protocol(mut self, protocol: SecurityProtocol) -> Self {
        self.security_protocol = Some(protocol);
        self
    }

    pub fn username(&self) -> &str {
        &self.username
    }

    pub fn password(&self) -> &str {
        &self.password
    }

    pub fn mechanism(&self) -> &str {
        &self.mechanism
    }

    pub fn security_protocol(&self) -> Option<SecurityProtocol> {
        self.security_protocol
    }
}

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

pub(crate) const TRANSACTIONAL_ID: &str = "transactional.id";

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
    fn sasl_credentials_keep_the_encryption_of_the_connection() {
        let sasl = Sasl::new("user", "pass", SaslMechanism::Plain);

        let options = security_options(SecurityProtocol::Plaintext, Some(&sasl));
        assert_eq!(options["security.protocol"], "SASL_PLAINTEXT");
        assert_eq!(options["sasl.mechanisms"], "PLAIN");

        let options = security_options(SecurityProtocol::Ssl, Some(&sasl));
        assert_eq!(options["security.protocol"], "SASL_SSL");

        let options = security_options(SecurityProtocol::Ssl, None);
        assert_eq!(options["security.protocol"], "SSL");
        assert!(!options.contains_key("sasl.username"));
    }

    #[test]
    fn transactions_wait_30_seconds_for_kafka_by_default() {
        assert_eq!(
            ConnectionConfig::new("kafka:9092").producer.transaction_timeout_ms,
            30_000
        );
        assert_eq!(
            KafkaConfig::from_env(&Env::default())
                .default_connection()
                .unwrap()
                .producer
                .transaction_timeout_ms,
            30_000
        );

        let connection = ConnectionConfig::new("kafka:9092").with_transaction_timeout(Duration::from_secs(45));
        assert_eq!(connection.producer.transaction_timeout_ms, 45_000);
    }

    #[test]
    fn the_default_connection_reads_the_environment() {
        let env = Env::from_iter([
            ("KAFKA_BROKERS", "kafka:9092"),
            ("KAFKA_USERNAME", "user"),
            ("KAFKA_SECURITY_PROTOCOL", "SSL"),
            ("APP_NAME", "My Shop!"),
            ("KAFKA_OFFSET_RESET", "earliest"),
        ]);
        let config = KafkaConfig::from_env(&env);
        let connection = config.default_connection().unwrap();

        assert_eq!(connection.brokers, "kafka:9092");
        assert_eq!(connection.consumer.group_id, "my-shop");
        assert_eq!(connection.resolved_security_protocol(), SecurityProtocol::SaslSsl);
        assert_eq!(connection.consumer.options["auto.offset.reset"], "earliest");
        assert_eq!(connection.producer.options["compression.codec"], "snappy");
        assert_eq!(connection.sasl.as_ref().unwrap().mechanism(), "PLAIN");
        assert_eq!(config.message_id_key, DEFAULT_MESSAGE_ID_KEY);
        assert_eq!(config.cache_store, None);
    }

    #[test]
    fn every_variable_has_the_kafka_prefix() {
        let env = Env::from_iter([
            ("KAFKA_USERNAME", "user"),
            ("KAFKA_MECHANISM", "SCRAM-SHA-512"),
            ("KAFKA_MESSAGE_ID_KEY", "x-message-id"),
            ("KAFKA_CACHE_STORE", "redis"),
        ]);
        let config = KafkaConfig::from_env(&env);

        assert_eq!(
            config.default_connection().unwrap().sasl.as_ref().unwrap().mechanism(),
            "SCRAM-SHA-512"
        );
        assert_eq!(config.message_id_key, "x-message-id");
        assert_eq!(config.cache_store.as_deref(), Some("redis"));
    }

    #[test]
    fn the_previous_variable_names_are_no_longer_read() {
        let env = Env::from_iter([
            ("KAFKA_USERNAME", "user"),
            ("KAFKA_MECHANISMS", "SCRAM-SHA-512"),
            ("MESSAGE_ID_KEY", "x-message-id"),
            ("KAFKA_CACHE_DRIVER", "redis"),
        ]);
        let config = KafkaConfig::from_env(&env);

        assert_eq!(
            config.default_connection().unwrap().sasl.as_ref().unwrap().mechanism(),
            "PLAIN"
        );
        assert_eq!(config.message_id_key, DEFAULT_MESSAGE_ID_KEY);
        assert_eq!(config.cache_store, None);
    }

    #[test]
    fn connections_with_a_transactional_id_are_transactional() {
        let connection = ConnectionConfig::new("localhost:9092");
        assert!(!connection.is_transactional());

        assert!(
            connection
                .clone()
                .with_producer_option("transactional.id", "app")
                .is_transactional()
        );
        assert!(
            connection
                .clone()
                .with_option("transactional.id", "app")
                .is_transactional()
        );
        assert!(
            connection
                .clone()
                .with_option("transactional.id", "app")
                .producer_client_options()
                .contains_key("transactional.id")
        );
    }

    #[test]
    fn a_blank_transactional_id_does_not_make_the_connection_transactional() {
        for id in ["", "  "] {
            let connection = ConnectionConfig::new("localhost:9092").with_producer_option("transactional.id", id);

            assert!(!connection.is_transactional());
            assert!(!connection.producer_client_options().contains_key("transactional.id"));
        }

        // The producer options override the options of the connection.
        let connection = ConnectionConfig::new("localhost:9092")
            .with_option("transactional.id", "app")
            .with_producer_option("transactional.id", "");

        assert!(!connection.is_transactional());
        assert!(!connection.producer_client_options().contains_key("transactional.id"));
    }

    #[test]
    fn sasl_debug_output_hides_the_password() {
        let sasl = Sasl::new("user", "secret", SaslMechanism::Plain);

        assert!(!format!("{sasl:?}").contains("secret"));
    }
}
