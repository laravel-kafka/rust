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
    /// The message could not be published, for instance because flushing the producer timed out
    /// before Kafka acknowledged it.
    CouldNotPublishMessage {
        message: String,
        code: Option<RDKafkaErrorCode>,
    },
    /// Kafka did not deliver a published message, according to its delivery report. Returned by
    /// [`PendingMessage::send`](crate::PendingMessage::send) for a message published with
    /// [`publish_sync`](crate::publish_sync()), and by a consumer whose handler published the
    /// message. Messages queued by [`publish`](crate::publish()) are reported instead.
    MessageNotDelivered(Box<MessageNotDelivered>),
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
        /// Whether the consumer reported the failure to the application's error handler, so it
        /// must not be reported again. It is `false` when the reporting rules of the application,
        /// such as `dont_report`, skipped the error of the message, and when the messages its
        /// handler published were still queued after the flush timeout, which is not reported.
        /// The `kafka:consume` command reports this error only when it is `false`, so a stopped
        /// consumer always leaves one report.
        reported: bool,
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
            Error::MessageNotDelivered(failure) => failure.code,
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
            Error::MessageNotDelivered(failure) => write!(f, "{failure}"),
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

impl From<MessageNotDelivered> for Error {
    fn from(failure: MessageNotDelivered) -> Self {
        Error::MessageNotDelivered(Box::new(failure))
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

/// A published message Kafka did not deliver, for instance because its topic does not exist,
/// the application may not write to it, or it was not acknowledged within the
/// `message.timeout.ms` producer option.
///
/// The messages queued by [`publish`](crate::publish()) are delivered in the background, so when
/// Kafka does not deliver one, this error is reported to the application's error handler when
/// the producers are flushed. Stop reporting them with
/// `errors.dont_report::<MessageNotDelivered>()`. A message published with
/// [`publish_sync`](crate::publish_sync()), or by the handler of a consumer, returns it as
/// [`Error::MessageNotDelivered`] instead, and is not reported.
///
/// The payload of the message is left out, as it may hold personal data. The
/// [`MessageDeliveryFailed`](crate::events::MessageDeliveryFailed) event has it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MessageNotDelivered {
    /// The connection the message was published on.
    pub connection: String,
    /// The topic the message was published to.
    pub topic: String,
    /// The partition of the message, when it was assigned one.
    pub partition: Option<i32>,
    /// The key of the message.
    pub key: Option<Vec<u8>>,
    /// The identifier of the message, from its message identifier header, when it has one.
    pub message_id: Option<String>,
    /// The librdkafka error of its delivery report.
    pub code: Option<RDKafkaErrorCode>,
    /// Why the message was not delivered.
    pub error: String,
}

impl MessageNotDelivered {
    /// The connection, topic, partition, key, message id and error code of the message, to add
    /// to a log entry. The key is read as UTF-8, replacing invalid sequences.
    pub fn context(&self) -> IndexMap<String, String> {
        let mut context = IndexMap::new();
        context.insert("connection".to_owned(), self.connection.clone());
        context.insert("topic".to_owned(), self.topic.clone());

        if let Some(partition) = self.partition {
            context.insert("partition".to_owned(), partition.to_string());
        }

        if let Some(key) = &self.key {
            context.insert("key".to_owned(), String::from_utf8_lossy(key).into_owned());
        }

        if let Some(message_id) = &self.message_id {
            context.insert("message_id".to_owned(), message_id.clone());
        }

        if let Some(code) = self.code {
            context.insert("error_code".to_owned(), (code as i32).to_string());
        }

        context
    }
}

impl fmt::Display for MessageNotDelivered {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "Your message could not be published to [{}] on the [{}] connection. Delivery failed: {}",
            self.topic, self.connection, self.error
        )?;

        if let Some(message_id) = &self.message_id {
            write!(f, " (message id [{message_id}])")?;
        }

        Ok(())
    }
}

impl StdError for MessageNotDelivered {}

/// The error returned by message handlers and middlewares.
///
/// Any error type can be turned into a `HandlerError` with the `?` operator, so handlers
/// can return the errors of the libraries they use. A `HandlerError` keeps the name of
/// the original error type, an error code and a context, which are added to the headers
/// of messages sent to the dead letter queue, like the exception headers of the PHP package.
/// See [`DeadLetterHeaders`](crate::DeadLetterHeaders).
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

    /// Set the error code, sent as the
    /// [`laravel-kafka::exception-code`](crate::DeadLetterHeaders::EXCEPTION_CODE) header to the
    /// dead letter queue.
    pub fn with_code(mut self, code: i64) -> Self {
        Arc::make_mut(&mut self.0).code = code;
        self
    }

    /// Add a context entry, sent as a header to the dead letter queue. It overwrites a header of
    /// the consumed message with the same name, but not the
    /// [`DeadLetterHeaders`](crate::DeadLetterHeaders): an entry using one of their names is not
    /// sent. An entry with an empty key is ignored.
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

    /// The context of the error, sent as headers to the dead letter queue.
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

    /// The error to report: the Laravel error this error was created from, so the reporting
    /// rules of the application, such as `dont_report`, see its original type, or this error.
    pub(crate) fn to_report(&self) -> laravel::Error {
        match &self.0.laravel {
            Some(error) => error.clone(),
            None => laravel::Error::from(self.clone()),
        }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug)]
    struct InvalidOrder;

    impl fmt::Display for InvalidOrder {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("The order is invalid")
        }
    }

    impl StdError for InvalidOrder {}

    #[test]
    fn errors_returned_by_laravel_handlers_are_reported_with_their_original_type() {
        let error = HandlerError::from_laravel(InvalidOrder.into()).with_code(422);

        assert!(error.to_report().is::<InvalidOrder>());
    }

    #[test]
    fn other_errors_are_reported_whole() {
        let error = HandlerError::msg("The order is invalid").with_code(422);
        let reported = error.to_report();

        assert_eq!(reported.to_string(), "The order is invalid");
        assert_eq!(HandlerError::from_laravel(reported).code(), 422);
    }
}
