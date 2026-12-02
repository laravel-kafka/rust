//! Logging of consumer errors.

use std::fmt::Display;

use crate::message::ConsumerMessage;

/// Logs consumer errors. Inside a Laravel application, the default is [`ReportingLogger`]; outside
/// one, it is [`TracingLogger`].
pub trait Logger: Send + Sync + 'static {
    /// Log an error. The message is missing when the error happened before a message was received.
    fn error(&self, message: Option<&ConsumerMessage>, error: Option<&dyn Display>, prefix: &str);
}

/// Logs errors with the [`tracing`] crate, under the `laravel_kafka` target.
#[derive(Clone, Copy, Debug, Default)]
pub struct TracingLogger;

impl Logger for TracingLogger {
    fn error(&self, message: Option<&ConsumerMessage>, error: Option<&dyn Display>, prefix: &str) {
        let error = error.map(ToString::to_string);

        match message {
            Some(message) => tracing::error!(
                target: "laravel_kafka",
                topic = message.topic_name(),
                partition = message.partition(),
                offset = message.offset(),
                key = message.raw_key().map(|key| String::from_utf8_lossy(key).into_owned()),
                payload = message.payload().map(|payload| String::from_utf8_lossy(payload).into_owned()),
                error,
                "[{prefix}] Error to consume message"
            ),
            None => tracing::error!(target: "laravel_kafka", error, "[{prefix}] Error to consume message"),
        }
    }
}

/// Logs consumer errors with the [`tracing`] crate, like [`TracingLogger`], and retries as
/// warnings. Failed messages are also reported through the application's error handler by the
/// consumer itself, the way failed jobs are reported. This is the default logger of
/// [`KafkaServiceProvider`](crate::KafkaServiceProvider).
#[derive(Clone, Copy, Debug, Default)]
pub struct ReportingLogger;

impl Logger for ReportingLogger {
    fn error(&self, message: Option<&ConsumerMessage>, error: Option<&dyn Display>, prefix: &str) {
        if prefix != "RETRY" {
            return TracingLogger.error(message, error, prefix);
        }

        let error = error.map(ToString::to_string);

        match message {
            Some(message) => tracing::warn!(
                target: "laravel_kafka",
                topic = message.topic_name(),
                partition = message.partition(),
                offset = message.offset(),
                attempt = message.attempts(),
                error,
                "Retrying a failed Kafka message"
            ),
            None => tracing::warn!(target: "laravel_kafka", error, "Retrying a failed Kafka message"),
        }
    }
}
