//! Helpers shared by producers and consumers.

use std::future::Future;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use rdkafka::error::RDKafkaErrorCode;

use crate::error::{Error, Result};

/// Conditionally call a builder method, like the `Conditionable` trait of Laravel.
///
/// ```
/// use laravel_kafka::{self as kafka, Conditionable};
///
/// let urgent = false;
/// let pending = kafka::publish("orders")
///     .when(urgent, |pending| pending.with_header("x-priority", "high"));
/// ```
pub trait Conditionable: Sized {
    /// Apply the callback when the condition is true.
    fn when(self, condition: bool, callback: impl FnOnce(Self) -> Self) -> Self {
        if condition { callback(self) } else { self }
    }

    /// Apply the callback when the condition is false.
    fn unless(self, condition: bool, callback: impl FnOnce(Self) -> Self) -> Self {
        self.when(!condition, callback)
    }
}

/// Sleeps between retries. Replace it in tests to avoid waiting.
#[async_trait]
pub trait Sleeper: Send + Sync + 'static {
    async fn sleep(&self, duration: Duration);
}

/// Sleeps with tokio.
#[derive(Clone, Copy, Debug, Default)]
pub struct NativeSleeper;

#[async_trait]
impl Sleeper for NativeSleeper {
    async fn sleep(&self, duration: Duration) {
        tokio::time::sleep(duration).await;
    }
}

/// Retries an operation when it fails with one of the retryable errors, doubling the
/// delay between attempts.
pub struct Retryable<'a> {
    sleeper: &'a dyn Sleeper,
    maximum_retries: u32,
    retryable_errors: Option<&'a [RDKafkaErrorCode]>,
}

impl<'a> Retryable<'a> {
    /// Retry only on the given error codes, or on any error when `retryable_errors` is `None`.
    pub fn new(
        sleeper: &'a dyn Sleeper,
        maximum_retries: u32,
        retryable_errors: Option<&'a [RDKafkaErrorCode]>,
    ) -> Self {
        Self {
            sleeper,
            maximum_retries,
            retryable_errors,
        }
    }

    pub async fn retry<T, F, Fut>(&self, operation: F) -> Result<T>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T>>,
    {
        self.retry_with(operation, Duration::from_secs(1), true).await
    }

    pub async fn retry_with<T, F, Fut>(
        &self,
        mut operation: F,
        initial_delay: Duration,
        exponentially: bool,
    ) -> Result<T>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T>>,
    {
        let mut retries = 0;
        let mut delay = initial_delay;

        loop {
            match operation().await {
                Ok(value) => return Ok(value),
                Err(error) if retries < self.maximum_retries && self.is_retryable(&error) => {
                    self.sleeper.sleep(delay).await;
                    retries += 1;

                    if exponentially {
                        delay *= 2;
                    }
                }
                Err(error) => return Err(error),
            }
        }
    }

    fn is_retryable(&self, error: &Error) -> bool {
        match self.retryable_errors {
            None => true,
            Some(codes) => error
                .kafka_error_code()
                .map(|code| codes.contains(&code))
                .unwrap_or(false),
        }
    }
}

/// Counts consumed messages.
#[derive(Debug)]
pub struct MessageCounter {
    max_messages: Option<u64>,
    count: AtomicU64,
}

impl MessageCounter {
    /// A counter reaching its limit after `max_messages` messages, or never when it is `None`.
    pub fn new(max_messages: Option<u64>) -> Self {
        Self {
            max_messages,
            count: AtomicU64::new(0),
        }
    }

    pub fn add(&self) {
        self.count.fetch_add(1, Ordering::SeqCst);
    }

    /// Count from zero again, when the consumer starts consuming.
    pub fn reset(&self) {
        self.count.store(0, Ordering::SeqCst);
    }

    pub fn messages_counted(&self) -> u64 {
        self.count.load(Ordering::SeqCst)
    }

    pub fn max_messages_limit_reached(&self) -> bool {
        self.max_messages.is_some_and(|max| self.messages_counted() >= max)
    }
}

/// A timer that times out after the given duration, or never.
#[derive(Debug)]
pub(crate) struct Timer {
    started: Instant,
    duration: Option<Duration>,
}

impl Timer {
    pub(crate) fn start(duration: Duration) -> Self {
        Self {
            started: Instant::now(),
            duration: Some(duration),
        }
    }

    pub(crate) fn infinite() -> Self {
        Self {
            started: Instant::now(),
            duration: None,
        }
    }

    pub(crate) fn is_timed_out(&self) -> bool {
        self.duration
            .map(|duration| self.started.elapsed() >= duration)
            .unwrap_or(false)
    }
}

/// The current time, in seconds since the epoch.
pub(crate) fn current_time() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_secs() as i64)
        .unwrap_or(0)
}

/// The current time, in milliseconds since the epoch. Inside an application it is the time of
/// its clock, so tests can travel to another time.
pub(crate) fn current_time_millis() -> i64 {
    if laravel::context::Context::current().is_some() {
        return laravel::now().timestamp().as_millisecond();
    }

    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}

/// A value that can be read and replaced atomically.
#[derive(Debug, Default)]
pub(crate) struct AtomicTimestamp(AtomicI64);

impl AtomicTimestamp {
    pub(crate) fn get(&self) -> i64 {
        self.0.load(Ordering::SeqCst)
    }

    pub(crate) fn set(&self, value: i64) {
        self.0.store(value, Ordering::SeqCst);
    }
}

/// Report an error through the application's error handler, or log it outside an application.
pub(crate) fn report(error: &dyn std::fmt::Display) {
    if laravel::context::Context::current().is_some() {
        laravel::report(laravel::Error::msg(error.to_string()));
    } else {
        tracing::error!(target: "laravel_kafka", "{error}");
    }
}

/// Report a message Kafka did not deliver through the application's error handler, keeping its
/// type so the application can filter it, or log it with its context outside an application.
pub(crate) fn report_undelivered(failure: crate::error::MessageNotDelivered) {
    if laravel::context::Context::current().is_some() {
        laravel::report(failure);
    } else {
        tracing::error!(
            target: "laravel_kafka",
            connection = failure.connection,
            topic = failure.topic,
            partition = failure.partition,
            key = failure.key.as_deref().map(|key| String::from_utf8_lossy(key).into_owned()),
            message_id = failure.message_id,
            error_code = failure.code.map(|code| code as i32),
            "{failure}"
        );
    }
}

/// Where a failed message was consumed: the context its failure is reported with. The payload of
/// the message is left out, as it may hold personal data.
pub(crate) struct FailureContext<'a> {
    pub(crate) consumer: &'a str,
    pub(crate) connection: Option<&'a str>,
    pub(crate) group: Option<&'a str>,
    pub(crate) message: &'a crate::message::ConsumerMessage,
}

/// Report the error of a failed message, or of a failure callback, through the application's
/// error handler, or log it outside an application. Each failure is reported once.
///
/// The error is reported as it was returned, so the application's reporting rules, such as
/// `dont_report`, still apply to it. The failed message is the context of a `kafka` span the
/// error is reported in, instead of being added to the error, so the log line of the report
/// carries the consumer, connection, group, topic, partition, offset and attempts. Outside an
/// application, they are the fields of the logged event.
///
/// Returns false when the reporting rules of the application skipped the error.
pub(crate) fn report_failure(error: crate::error::HandlerError, context: &FailureContext<'_>) -> bool {
    let message = context.message;

    if laravel::context::Context::current().is_some() {
        let span = tracing::error_span!(
            target: "laravel_kafka",
            "kafka",
            consumer = context.consumer,
            connection = context.connection,
            group = context.group,
            topic = message.topic_name(),
            partition = message.partition(),
            offset = message.offset(),
            attempts = message.attempts(),
        );
        let _entered = span.enter();

        report_checked(error.to_report())
    } else {
        tracing::error!(
            target: "laravel_kafka",
            consumer = context.consumer,
            connection = context.connection,
            group = context.group,
            topic = message.topic_name(),
            partition = message.partition(),
            offset = message.offset(),
            attempts = message.attempts(),
            "{error}"
        );

        true
    }
}

thread_local! {
    /// Whether the error being reported on this thread reached the reporters of the application,
    /// or `None` when no report is checked.
    static REPORTED: std::cell::Cell<Option<bool>> = const { std::cell::Cell::new(None) };
}

/// Registered by the service provider as a reporter of the application. The error handler only
/// passes the errors its reporting rules let through to its reporters, synchronously, on the
/// thread reporting them, which tells [`report_checked`] whether its error was reported.
pub(crate) fn record_report(_error: &laravel::Error) {
    REPORTED.with(|reported| {
        if reported.get().is_some() {
            reported.set(Some(true));
        }
    });
}

/// Report an error through the error handler of the current application, and return whether its
/// reporting rules let it through. The error handler of Laravel for Rust has no way to ask this
/// before reporting, so the reporter the service provider registers records it. Without the
/// service provider, the error is taken as reported.
fn report_checked(error: laravel::Error) -> bool {
    if crate::provider::Runtime::with_current(|_, _| ()).is_none() {
        laravel::report(error);

        return true;
    }

    let previous = REPORTED.replace(Some(false));
    laravel::report(error);

    REPORTED.replace(previous) == Some(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicU32;
    use std::sync::{Arc, Mutex};

    #[derive(Default)]
    pub(crate) struct FakeSleeper(pub Mutex<Vec<Duration>>);

    #[async_trait]
    impl Sleeper for FakeSleeper {
        async fn sleep(&self, duration: Duration) {
            self.0.lock().unwrap().push(duration);
        }
    }

    fn timed_out() -> Error {
        Error::Consumer {
            message: "timed out".into(),
            code: Some(RDKafkaErrorCode::RequestTimedOut),
        }
    }

    #[tokio::test]
    async fn it_retries_retryable_errors_with_exponential_backoff() {
        let sleeper = FakeSleeper::default();
        let attempts = Arc::new(AtomicU32::new(0));
        let codes = [RDKafkaErrorCode::RequestTimedOut];
        let retryable = Retryable::new(&sleeper, 3, Some(&codes));

        let result: Result<()> = retryable
            .retry(|| {
                let attempts = attempts.clone();
                async move {
                    attempts.fetch_add(1, Ordering::SeqCst);
                    Err(timed_out())
                }
            })
            .await;

        assert!(result.is_err());
        assert_eq!(attempts.load(Ordering::SeqCst), 4);
        assert_eq!(
            *sleeper.0.lock().unwrap(),
            vec![Duration::from_secs(1), Duration::from_secs(2), Duration::from_secs(4)]
        );
    }

    #[tokio::test]
    async fn it_does_not_retry_other_errors() {
        let sleeper = FakeSleeper::default();
        let codes = [RDKafkaErrorCode::RequestTimedOut];
        let retryable = Retryable::new(&sleeper, 3, Some(&codes));

        let result: Result<()> = retryable.retry(|| async { Err(Error::MessageIdNotSet) }).await;

        assert!(matches!(result, Err(Error::MessageIdNotSet)));
        assert!(sleeper.0.lock().unwrap().is_empty());
    }

    #[test]
    fn the_message_counter_limit_stays_reached_once_more_messages_are_counted() {
        let counter = MessageCounter::new(Some(2));
        counter.add();
        assert!(!counter.max_messages_limit_reached());
        counter.add();
        assert!(counter.max_messages_limit_reached());
        counter.add();
        assert!(counter.max_messages_limit_reached());
    }

    #[test]
    fn the_message_counter_has_no_limit_without_a_maximum() {
        let unlimited = MessageCounter::new(None);
        assert!(!unlimited.max_messages_limit_reached());
        unlimited.add();
        assert!(!unlimited.max_messages_limit_reached());
    }

    #[test]
    fn the_message_counter_can_be_reset() {
        let counter = MessageCounter::new(Some(1));
        counter.add();
        counter.reset();

        assert_eq!(counter.messages_counted(), 0);
        assert!(!counter.max_messages_limit_reached());
    }
}
