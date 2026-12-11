//! Errors returned by the package, and the error type returned by message handlers.

use std::error::Error as StdError;
use std::fmt;
use std::sync::Arc;

use indexmap::IndexMap;
use rdkafka::error::{KafkaError, RDKafkaErrorCode};

/// A `Result` alias where the error defaults to [`Error`].
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// A boxed, thread safe error.
pub type BoxError = Box<dyn StdError + Send + Sync + 'static>;

/// The errors returned by producers, consumers and the facade.
#[derive(Debug)]
pub enum Error {
    /// An error returned by librdkafka.
    Kafka(KafkaError),
    /// The message could not be delivered to Kafka.
    CouldNotPublishMessage {
        message: String,
        code: Option<RDKafkaErrorCode>,
    },
    /// The consumer received an error from Kafka that can not be ignored.
    Consumer {
        message: String,
        code: Option<RDKafkaErrorCode>,
    },
    /// `with_dlq` was called before subscribing to any topic.
    DlqWithoutTopics,
    /// The consumer stopped because a message failed, there is no dead letter queue, and the
    /// message is not skipped. Its offset is not stored, so it is consumed again once a consumer
    /// resumes from its partition.
    StoppedOnFailure {
        topic: String,
        partition: i32,
        offset: i64,
        source: HandlerError,
    },
    /// The transaction failed, but it can be retried.
    TransactionShouldBeRetried(KafkaError),
    /// The transaction failed and must be aborted.
    TransactionShouldBeAborted(KafkaError),
    /// The transaction failed with a fatal error. The producer can not be used anymore, so its
    /// connection replaces it with a new one.
    TransactionFatal(KafkaError),
    /// A message was published through a connection with a `transactional.id` outside of a
    /// transaction. Kafka only accepts messages from such a producer inside a transaction, so
    /// they must be published in the closure of
    /// [`Connection::transaction`](crate::Connection::transaction).
    TransactionRequired { connection: String },
    /// The message could not be serialized.
    Serialization(String),
    /// The message could not be deserialized.
    Deserialization(String),
    /// The schema registry returned an error, or a schema mapping is missing.
    SchemaRegistry(String),
    /// An invalid argument was given to a builder.
    InvalidArgument(String),
    /// The message has no message identifier header.
    MessageIdNotSet,
    /// An I/O error, raised by the restart signal store.
    Io(std::io::Error),
    /// An error returned by Laravel, such as a cache error raised by the restart signal store.
    Laravel(String),
}

impl Error {
    /// The librdkafka error code of this error, if any.
    pub fn kafka_error_code(&self) -> Option<RDKafkaErrorCode> {
        match self {
            Error::Kafka(error)
            | Error::TransactionShouldBeRetried(error)
            | Error::TransactionShouldBeAborted(error)
            | Error::TransactionFatal(error) => error.rdkafka_error_code(),
            Error::CouldNotPublishMessage { code, .. } | Error::Consumer { code, .. } => *code,
            _ => None,
        }
    }

    pub(crate) fn has_code(&self, code: RDKafkaErrorCode) -> bool {
        self.kafka_error_code() == Some(code)
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Kafka(error) => write!(f, "{error}"),
            Error::CouldNotPublishMessage { message, .. } => {
                write!(
                    f,
                    "Your message could not be published. Flush returned with error: {message}"
                )
            }
            Error::Consumer { message, .. } => write!(f, "{message}"),
            Error::DlqWithoutTopics => {
                write!(f, "You must subscribe to a kafka topic before specifying the DLQ.")
            }
            Error::StoppedOnFailure {
                topic,
                partition,
                offset,
                ..
            } => write!(
                f,
                "Stopped consuming after the message at offset [{offset}] of topic [{topic}] partition [{partition}] failed, and its offset was not committed"
            ),
            Error::TransactionShouldBeRetried(error) => {
                write!(f, "This transaction failed, but can be retried. Reason: {error}")
            }
            Error::TransactionShouldBeAborted(error) => {
                write!(f, "This transaction should be aborted. Reason: {error}")
            }
            Error::TransactionFatal(error) => {
                write!(
                    f,
                    "This transaction failed with a fatal error, so its producer can not be used anymore. Reason: {error}"
                )
            }
            Error::TransactionRequired { connection } => write!(
                f,
                "The [{connection}] Kafka connection has a [transactional.id], so its messages can only be published inside a transaction. Publish them in the closure of kafka::connection(\"{connection}\").transaction()."
            ),
            Error::Serialization(message) => write!(f, "Unable to serialize the message: {message}"),
            Error::Deserialization(message) => write!(f, "Unable to deserialize the message: {message}"),
            Error::SchemaRegistry(message) => write!(f, "{message}"),
            Error::InvalidArgument(message) => write!(f, "{message}"),
            Error::MessageIdNotSet => write!(f, "The message identifier is not set."),
            Error::Io(error) => write!(f, "{error}"),
            Error::Laravel(message) => write!(f, "{message}"),
        }
    }
}

impl StdError for Error {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        match self {
            Error::Kafka(error)
            | Error::TransactionShouldBeRetried(error)
            | Error::TransactionShouldBeAborted(error)
            | Error::TransactionFatal(error) => Some(error),
            Error::StoppedOnFailure { source, .. } => Some(source.as_std_error()),
            Error::Io(error) => Some(error),
            _ => None,
        }
    }
}

impl From<KafkaError> for Error {
    fn from(error: KafkaError) -> Self {
        Error::Kafka(error)
    }
}

impl From<laravel::Error> for Error {
    fn from(error: laravel::Error) -> Self {
        Error::Laravel(format!("{error:#}"))
    }
}

impl From<std::io::Error> for Error {
    fn from(error: std::io::Error) -> Self {
        Error::Io(error)
    }
}

impl From<serde_json::Error> for Error {
    fn from(error: serde_json::Error) -> Self {
        Error::Serialization(error.to_string())
    }
}

/// The error returned by message handlers and middlewares.
///
/// Any error type can be turned into a `HandlerError` with the `?` operator, so handlers
/// can return the errors of the libraries they use. A `HandlerError` keeps the name of
/// the original error type, an error code and a context, which are added to the headers
/// of messages sent to the dead letter queue, like the throwable headers of the PHP package.
///
/// ```
/// use laravel_kafka::HandlerError;
///
/// let error = HandlerError::msg("The order could not be processed")
///     .with_code(42)
///     .with_context("order_id", "1234");
///
/// assert_eq!(error.code(), 42);
/// ```
#[derive(Clone)]
pub struct HandlerError(Arc<Repr>);

#[derive(Clone)]
struct Repr {
    inner: Arc<dyn StdError + Send + Sync + 'static>,
    type_name: &'static str,
    code: i64,
    context: IndexMap<String, String>,
    /// The Laravel error this error was created from, to downcast to the original error.
    laravel: Option<laravel::Error>,
}

#[derive(Debug)]
struct MessageError(String);

impl fmt::Display for MessageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl StdError for MessageError {}

impl HandlerError {
    /// Create an error from a message.
    pub fn msg(message: impl fmt::Display) -> Self {
        Self(Arc::new(Repr {
            inner: Arc::new(MessageError(message.to_string())),
            type_name: "HandlerError",
            code: 0,
            context: IndexMap::new(),
            laravel: None,
        }))
    }

    /// Create an error wrapping the given error.
    pub fn new<E>(error: E) -> Self
    where
        E: StdError + Send + Sync + 'static,
    {
        let code = match (&error as &dyn StdError).downcast_ref::<Error>() {
            Some(error) => error.kafka_error_code().map(|code| code as i64).unwrap_or(0),
            None => 0,
        };

        Self(Arc::new(Repr {
            inner: Arc::new(error),
            type_name: std::any::type_name::<E>(),
            code,
            context: IndexMap::new(),
            laravel: None,
        }))
    }

    /// Create an error from a boxed error.
    pub fn from_boxed(error: BoxError) -> Self {
        Self(Arc::new(Repr {
            inner: Arc::from(error),
            type_name: "BoxError",
            code: 0,
            context: IndexMap::new(),
            laravel: None,
        }))
    }

    /// Create an error from an error returned by Laravel.
    ///
    /// The error keeps the name of the original error type, and [`HandlerError::is`] and
    /// [`HandlerError::downcast_ref`] look through it. A `HandlerError` that was turned into a
    /// Laravel error comes back whole, with its code and context.
    pub fn from_laravel(error: laravel::Error) -> Self {
        if let Some(carried) = error.downcast_ref::<Carried>() {
            return carried.0.clone();
        }

        let type_name = error.type_name();
        let code = error
            .downcast_ref::<Error>()
            .and_then(Error::kafka_error_code)
            .map_or(0, |code| code as i64);
        let boxed: BoxError = error.clone().into();

        Self(Arc::new(Repr {
            inner: Arc::from(boxed),
            type_name,
            code,
            context: IndexMap::new(),
            laravel: Some(error),
        }))
    }

    /// Set the error code, sent as the `kafka_throwable_code` header to the dead letter queue.
    pub fn with_code(mut self, code: i64) -> Self {
        Arc::make_mut(&mut self.0).code = code;
        self
    }

    /// Add a context entry, sent as a header to the dead letter queue.
    pub fn with_context(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        let key = key.into();

        if !key.is_empty() {
            Arc::make_mut(&mut self.0).context.insert(key, value.into());
        }

        self
    }

    /// The error code.
    pub fn code(&self) -> i64 {
        self.0.code
    }

    /// The context of the error.
    pub fn context(&self) -> &IndexMap<String, String> {
        &self.0.context
    }

    /// The name of the type of the original error.
    pub fn type_name(&self) -> &'static str {
        self.0.type_name
    }

    /// The error message.
    pub fn message(&self) -> String {
        self.0.inner.to_string()
    }

    /// Returns a reference to the original error if it is of type `E`.
    pub fn downcast_ref<E: StdError + Send + Sync + 'static>(&self) -> Option<&E> {
        self.0
            .inner
            .downcast_ref::<E>()
            .or_else(|| self.0.laravel.as_ref()?.downcast_ref::<E>())
    }

    /// Returns true if the original error is of type `E`.
    pub fn is<E: StdError + Send + Sync + 'static>(&self) -> bool {
        self.downcast_ref::<E>().is_some()
    }

    /// The original error.
    pub fn as_std_error(&self) -> &(dyn StdError + Send + Sync + 'static) {
        &*self.0.inner
    }
}

impl fmt::Display for HandlerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0.inner, f)
    }
}

impl fmt::Debug for HandlerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HandlerError")
            .field("type", &self.0.type_name)
            .field("message", &self.0.inner.to_string())
            .field("code", &self.0.code)
            .field("context", &self.0.context)
            .finish()
    }
}

impl<E> From<E> for HandlerError
where
    E: StdError + Send + Sync + 'static,
{
    fn from(error: E) -> Self {
        HandlerError::new(error)
    }
}

/// A `HandlerError` inside a Laravel error, so handlers returning `laravel::Result<()>` can
/// return a `HandlerError` with `?`, and keep its code and context.
#[derive(Debug)]
struct Carried(HandlerError);

impl fmt::Display for Carried {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

impl StdError for Carried {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        self.0.0.inner.source()
    }
}

impl From<HandlerError> for laravel::Error {
    fn from(error: HandlerError) -> Self {
        laravel::Error::from(Carried(error))
    }
}

impl AsRef<dyn StdError + Send + Sync> for HandlerError {
    fn as_ref(&self) -> &(dyn StdError + Send + Sync + 'static) {
        self.as_std_error()
    }
}

/// The result returned by message handlers and middlewares.
pub type HandlerResult<T = ()> = std::result::Result<T, HandlerError>;
